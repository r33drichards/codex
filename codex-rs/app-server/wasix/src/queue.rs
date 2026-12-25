//! One bounded queue per durable thread. Each edit publishes a new version
//! on the same volume as the thread. The worker reserves an item just before
//! taking the turn lease. The immutable lease header decides whether the item
//! was consumed, even if the process dies before replying to the hub.
use crate::{
    error, input,
    journal::{self, Journal},
    storage::{Store, directory, read_record},
};
use anyhow::{Context, Result, bail, ensure};
use codex_protocol::ThreadId;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{fs, path::PathBuf};
use tokio::sync::mpsc;

const MAX_ITEMS: usize = 32;
const MAX_BYTES: usize = 1024 * 1024;

pub fn handles(method: &str) -> bool {
    matches!(
        method,
        "thread/queue/add"
            | "thread/queue/list"
            | "thread/queue/update"
            | "thread/queue/delete"
            | "thread/queue/reorder"
            | "thread/queue/start"
    )
}

fn changed(thread: ThreadId) -> Value {
    json!({"method":"thread/queue/changed","params":{"threadId":thread}})
}

fn warning(thread: ThreadId) -> Value {
    json!({"method":"warning","params":{"threadId":thread,
        "message":"Queued message could not start. Check the thread and model, then retry with thread/queue/start."}})
}

#[derive(Serialize, Deserialize)]
struct Reservation {
    item: String,
    slot: usize,
    turn: String,
}

/// Private hub-to-worker field. Include the full item's digest so concurrent
/// edits cannot make a queued start execute obsolete input or metadata.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Ticket([u8; 32]);

impl Ticket {
    fn digest(item: &Value) -> Result<[u8; 32]> {
        Ok(Sha256::digest(serde_json::to_vec(item)?).into())
    }

    pub(crate) fn reserve(
        &self,
        store: &Store,
        thread: ThreadId,
        slot: usize,
        turn: &str,
    ) -> Result<()> {
        let mut queue = Queue::new(thread, store.clone());
        // The hub already fenced abandoned reservations before dispatch.
        // A new reservation for this slot belongs to a racing worker. Let
        // that worker finish instead of sealing the slot against both.
        let pending = queue.refresh(false)?;
        ensure!(
            pending.is_none_or(|r| r.slot < slot),
            "competing queued turn"
        );
        for item in &queue.items {
            if Self::digest(item)? == self.0 {
                return queue.publish(Some(Reservation {
                    item: item["id"].as_str().context("invalid queue ID")?.to_owned(),
                    slot,
                    turn: turn.to_owned(),
                }));
            }
        }
        bail!("queued submission edited or consumed")
    }
}

pub struct Queue {
    thread: ThreadId,
    store: Store,
    generation: usize,
    interrupted: bool,
    items: Vec<Value>,
    pending: Option<(Value, Value)>,
}

impl Queue {
    pub fn new(thread: ThreadId, store: Store) -> Self {
        Self {
            thread,
            store,
            generation: 0,
            interrupted: false,
            items: vec![],
            pending: None,
        }
    }

    fn path(&self) -> PathBuf {
        self.store
            .root()
            .join("queues-v1")
            .join(self.thread.to_string())
    }

    fn refresh(&mut self, fence: bool) -> Result<Option<Reservation>> {
        directory(&self.store.root().join(self.thread.to_string()))?;
        let path = self.path();
        let generation = journal::latest(&path)?;
        if generation == 0 {
            ensure!(self.generation == 0, "missing queue");
            self.items.clear();
            return Ok(None);
        }
        let bytes = read_record(&path.join(generation.to_string()), MAX_BYTES + 4096)?;
        let (checksum, bytes) = bytes.split_at_checked(32).context("truncated queue")?;
        ensure!(&Sha256::digest(bytes)[..] == checksum, "corrupt queue");
        let (thread, number, interrupted, mut items, reservation): (
            ThreadId,
            usize,
            bool,
            Vec<Value>,
            Option<Reservation>,
        ) = serde_json::from_slice(bytes)?;
        ensure!(
            thread == self.thread && number == generation && items.len() <= MAX_ITEMS,
            "invalid queue"
        );
        let mut pending = reservation;
        if let Some(reserved) = pending.as_ref()
            && Journal::queued_turn_won(&self.store, thread, reserved.slot, &reserved.turn, fence)?
        {
            let index = items
                .iter()
                .position(|item| item["id"] == reserved.item)
                .context("missing reserved item")?;
            items.remove(index);
            pending = None;
        }
        self.generation = generation;
        self.items = items;
        self.interrupted = interrupted;
        Ok(pending)
    }

    fn publish(&self, reservation: Option<Reservation>) -> Result<()> {
        let path = self.path();
        if self.generation == 0 {
            fs::create_dir_all(&path)?;
        }
        directory(&path)?;
        directory(&self.store.root().join(self.thread.to_string()))?;
        let generation = self.generation + 1;
        let bytes = serde_json::to_vec(&(
            self.thread,
            generation,
            self.interrupted,
            &self.items,
            reservation,
        ))?;
        let mut record = Sha256::digest(&bytes).to_vec();
        record.extend(bytes);
        self.store
            .publish(&path.join(generation.to_string()), &record)?;
        // Keep a nonempty directory at every old version so a stale writer
        // can never publish over it. Reclamation is best effort after commit.
        if self.generation != 0 {
            let old = path.join(self.generation.to_string());
            if fs::File::create_new(old.join("retired")).is_ok() {
                let _ = fs::remove_file(old.join("record"));
            }
        }
        Ok(())
    }

    // Admission can fail before turn/started. A reservation belongs to the
    // originating worker and request only. Other replies and unsolicited
    // turns may arrive first, including while a request is in the inbox.
    pub fn observe(&mut self, msg: &Value) -> Option<Value> {
        let (key, request_id) = self.pending.as_ref()?;
        if msg.get("id") != Some(request_id) {
            return None;
        }
        if msg.get("error").is_some() {
            let notice = request_id.is_null().then(|| warning(self.thread));
            self.pending = None;
            return notice;
        }
        if msg["result"]["turn"]["id"].is_string() {
            self.items.retain(|item| item["id"] != *key);
            self.pending = None;
            return Some(changed(self.thread));
        }
        None
    }

    fn index(&self, key: &Value) -> Result<usize> {
        self.items
            .iter()
            .position(|item| item["id"] == *key)
            .context("unknown message")
    }

    fn edit(&mut self, method: &str, params: &Value) -> Result<(Value, bool)> {
        if method == "thread/queue/list" {
            let offset = match &params["cursor"] {
                Value::Null => 0,
                cursor => cursor
                    .as_str()
                    .context("invalid cursor")?
                    .parse::<usize>()?,
            }
            .min(self.items.len());
            let limit = match &params["limit"] {
                Value::Null => 25,
                n => u32::try_from(n.as_u64().context("invalid limit")?)?.clamp(1, 100) as usize,
            };
            let end = (offset + limit).min(self.items.len());
            let cursor = (end < self.items.len()).then(|| end.to_string());
            return Ok((
                json!({"data": &self.items[offset..end], "nextCursor":cursor}),
                false,
            ));
        }
        let key = &params["queuedSubmissionId"];
        match method {
            "thread/queue/add" | "thread/queue/update" => {
                let mut item = if method == "thread/queue/add" {
                    ensure!(self.items.len() < MAX_ITEMS, "queue full");
                    let client = params["clientUserMessageId"]
                        .as_str()
                        .context("missing client ID")?;
                    ensure!((1..=512).contains(&client.len()), "invalid client ID");
                    json!({"id":uuid::Uuid::new_v4(),"clientUserMessageId":client,
                        "responsesapiClientMetadata":null})
                } else {
                    self.items[self.index(key)?].clone()
                };
                item["input"] = Value::Array(input::parse(&params["input"])?.public);
                let metadata = &params["responsesapiClientMetadata"];
                if !metadata.is_null() {
                    let map = metadata.as_object().context("invalid metadata")?;
                    ensure!(map.values().all(Value::is_string), "invalid metadata");
                    if !map.is_empty() || method == "thread/queue/add" {
                        item["responsesapiClientMetadata"] = metadata.clone();
                    }
                }
                let size = self
                    .items
                    .iter()
                    .filter(|other| other["id"] != item["id"])
                    .map(|other| other.to_string().len())
                    .sum::<usize>();
                ensure!(
                    size + item.to_string().len() <= MAX_BYTES,
                    "queue too large"
                );
                if method == "thread/queue/add" {
                    self.items.push(item.clone());
                } else {
                    let index = self.index(key)?;
                    ensure!(
                        self.pending.as_ref().is_none_or(|p| p.0 != *key),
                        "message starting"
                    );
                    self.items[index] = item.clone();
                }
                Ok((json!({"queuedSubmission":item}), true))
            }
            "thread/queue/delete" => {
                ensure!(
                    key.is_string() && self.pending.is_none(),
                    "invalid deletion"
                );
                let deleted = if let Ok(index) = self.index(key) {
                    self.items.remove(index);
                    true
                } else {
                    false
                };
                Ok((json!({"deleted":deleted}), deleted))
            }
            "thread/queue/reorder" => {
                let ids = params["queuedSubmissionIds"]
                    .as_array()
                    .context("missing IDs")?;
                ensure!(
                    self.pending.is_none() && ids.len() == self.items.len(),
                    "invalid order"
                );
                let mut seen = vec![false; ids.len()];
                let mut ordered = Vec::with_capacity(ids.len());
                for key in ids {
                    let index = self.index(key)?;
                    ensure!(!seen[index], "duplicate ID");
                    seen[index] = true;
                    ordered.push(self.items[index].clone());
                }
                self.items = ordered;
                Ok((json!({}), true))
            }
            _ => bail!("unknown queue method"),
        }
    }

    fn start(&mut self, key: &Value, id: &Value, sender: &mpsc::Sender<String>) -> Result<()> {
        ensure!(self.pending.is_none(), "submission already starting");
        let index = if key.is_null() { 0 } else { self.index(key)? };
        let item = self.items.get(index).context("empty queue")?;
        // Let the thread's normal turn/start path handle provider choice,
        // approvals, recovery, thread ownership and interactive limits.
        let request = json!({"method":"turn/start","id":id,"params":{
            "_queueTicket": Ticket(Ticket::digest(item)?),
            "threadId":self.thread, "input":item["input"],
            "clientUserMessageId":item["clientUserMessageId"],
            "responsesapiClientMetadata":item["responsesapiClientMetadata"]
        }});
        sender
            .try_send(request.to_string())
            .map_err(|_| anyhow::anyhow!("thread busy or closing"))?;
        self.pending = Some((item["id"].clone(), id.clone()));
        Ok(())
    }

    fn dispatch(&mut self, sender: &mpsc::Sender<String>) -> Option<Value> {
        if self.pending.is_none()
            && !self.interrupted
            && !self.items.is_empty()
            && self.start(&Value::Null, &Value::Null, sender).is_err()
        {
            return Some(warning(self.thread));
        }
        None
    }

    pub fn completed(&mut self, status: &str, sender: &mpsc::Sender<String>) -> Option<Value> {
        if self.refresh(true).is_err() {
            return Some(warning(self.thread));
        }
        let interrupted = status == "interrupted";
        if self.interrupted != interrupted {
            self.interrupted = interrupted;
            if self.publish(None).is_err() {
                return Some(warning(self.thread));
            }
        }
        self.dispatch(sender)
    }

    pub fn request(
        &mut self,
        method: &str,
        params: &Value,
        id: &Value,
        busy: bool,
        sender: &mpsc::Sender<String>,
    ) -> Vec<Value> {
        // An enqueue can race a previous admission. Carry that reservation
        // forward unchanged rather than interrupting a worker about to claim it.
        let append = method == "thread/queue/add" && self.pending.is_some();
        let Ok(reservation) = self.refresh(!append && method != "thread/queue/list") else {
            return vec![error(id, -32000, "Cannot read queue. Refresh and retry.")];
        };
        if method == "thread/queue/start" {
            if busy
                || self
                    .start(&params["queuedSubmissionId"], id, sender)
                    .is_err()
            {
                return vec![error(id, -32602, "Cannot start queued submission")];
            }
            return vec![]; // The worker sends the turn/start response.
        }
        let Ok((result, mutated)) = self.edit(method, params) else {
            return vec![error(
                id,
                -32602,
                "Invalid queue operation or queue limit exceeded",
            )];
        };
        let mut messages = vec![json!({"id":id, "result":result})];
        if mutated {
            let carried = if append { reservation } else { None };
            if self.publish(carried).is_err() {
                return vec![error(
                    id,
                    -32000,
                    "Queue changed or unavailable. Refresh and retry.",
                )];
            }
            messages.push(changed(self.thread));
        }
        if method == "thread/queue/add" && !busy {
            messages.extend(self.dispatch(sender));
        }
        messages
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::tests::with_store;

    #[test]
    fn reservation_survives_failed_admission_and_consumes_once() -> Result<()> {
        with_store(|store, tid| {
            store.create(tid)?;
            let mut queue = Queue::new(tid, store.clone());
            let (tx, mut rx) = mpsc::channel(1);
            let p = json!({"input":[{"type":"text","text":"work"}],"clientUserMessageId":"client",
                      "responsesapiClientMetadata":{"source":"fixture"}});
            let (response, _) = queue.edit("thread/queue/add", &p)?;
            let key = &response["queuedSubmission"]["id"];
            queue.publish(None)?;
            assert!(queue.completed("completed", &tx).is_none());
            let req: Value = serde_json::from_str(&rx.try_recv()?)?;
            assert_eq!(req["method"], "turn/start");
            assert_eq!(req.get("id"), Some(&Value::Null));
            assert_eq!(req["params"]["threadId"], tid.to_string());
            assert_eq!(req["params"]["clientUserMessageId"], "client");
            assert_eq!(
                req["params"]["responsesapiClientMetadata"],
                p["responsesapiClientMetadata"]
            );
            assert!(queue.observe(&json!({"method":"turn/started"})).is_none());
            let delete = json!({"queuedSubmissionId":key});
            assert!(queue.edit("thread/queue/delete", &delete).is_err());
            let failed = error(&Value::Null, -32000, "failed");
            assert_eq!(queue.observe(&failed), Some(warning(tid)));
            assert_eq!(queue.items.len(), 1);
            queue.start(key, &json!(15), &tx)?;
            let req: Value = serde_json::from_str(&rx.try_recv()?)?;
            assert_eq!(req["id"], 15);
            assert!(
                queue
                    .observe(&json!({"id":14,"result":{"turn":{"id":"other"}}}))
                    .is_none()
            );
            let started = json!({"id":15,"result":{"turn":{"id":"turn-1"}}});
            assert_eq!(queue.observe(&started), Some(changed(tid)));
            assert!(queue.observe(&started).is_none());
            assert!(queue.items.is_empty());
            Ok(())
        })
    }

    #[test]
    fn full_inbox_rejects_start_without_losing_the_item() -> Result<()> {
        with_store(|store, tid| {
            store.create(tid)?;
            let mut queue = Queue::new(tid, store.clone());
            let (tx, mut rx) = mpsc::channel(1);
            tx.try_send("other".into())?;
            let params = json!({"input":[{"type":"text","text":"work"}],"clientUserMessageId":"c"});
            let messages = queue.request("thread/queue/add", &params, &json!(9), false, &tx);
            assert_eq!(messages.last(), Some(&warning(tid)));
            assert!(queue.pending.is_none());
            assert_eq!(queue.items.len(), 1);
            assert_eq!(rx.try_recv()?, "other");
            assert!(queue.completed("interrupted", &tx).is_none());
            assert!(rx.try_recv().is_err());
            queue.start(&Value::Null, &json!(10), &tx)?;
            assert!(rx.try_recv().is_ok());
            Ok(())
        })
    }

    fn admission() -> journal::Entry {
        journal::Entry {
            turn_id: uuid::Uuid::new_v4().to_string(),
            revision: 0,
            phase: journal::Phase::Running,
            lease_until: 1000,
            attempts: 0,
            admission_only: true, checkpointed: false,
        }
    }

    #[test]
    fn crash_on_either_side_of_admission_keeps_exactly_the_unstarted_items() -> Result<()> {
        with_store(|store, tid| {
            store.create(tid)?;
            let mut queue = Queue::new(tid, store.clone());
            for text in ["first", "second"] {
                let p = json!({"input":[{"type":"text","text":text}], "clientUserMessageId":text});
                queue.edit("thread/queue/add", &p)?;
            }
            queue.publish(None)?;
            let ticket = Ticket(Ticket::digest(&queue.items[0])?);

            // Crash before claiming the turn. A read still sees the item.
            let mut stale = Journal::open(store, tid)?;
            let attempt = admission();
            ticket.reserve(store, tid, stale.next_slot(), &attempt.turn_id)?;
            let mut resumed = Queue::new(tid, store.clone());
            resumed.refresh(false)?;
            assert_eq!(resumed.items, queue.items);

            // Starting again seals the vacant slot against the delayed writer.
            resumed.refresh(true)?;
            assert!(stale.write(attempt, Some(b"{}")).is_err());
            let mut journal = Journal::open(store, tid)?;
            let live = admission();
            ticket.reserve(store, tid, journal.next_slot(), &live.turn_id)?;
            journal.write(live, Some(b"{}"))?;

            // Crash after claiming but before acknowledging the start. Even
            // after recovery clears the lease, the item cannot start twice.
            journal.clear()?;
            let mut restarted = Queue::new(tid, store.clone());
            restarted.refresh(false)?;
            assert_eq!(restarted.items, queue.items[1..]);
            let other = admission();
            assert!(
                ticket
                    .reserve(store, tid, journal.next_slot(), &other.turn_id)
                    .is_err()
            );
            store.delete(tid, 0)?;
            assert!(!queue.path().try_exists()?);
            Ok(())
        })
    }

    #[test]
    fn appending_during_admission_preserves_the_winning_turn() -> Result<()> {
        with_store(|store, tid| {
            store.create(tid)?;
            let mut queue = Queue::new(tid, store.clone());
            let (tx, mut rx) = mpsc::channel(1);
            let add =
                |text| json!({"input":[{"type":"text","text":text}], "clientUserMessageId":text});
            queue.request("thread/queue/add", &add("first"), &json!(1), false, &tx);
            let req: Value = serde_json::from_str(&rx.try_recv()?)?;
            let ticket: Ticket = serde_json::from_value(req["params"]["_queueTicket"].clone())?;
            let mut journal = Journal::open(store, tid)?;
            let attempt = admission();
            ticket.reserve(store, tid, journal.next_slot(), &attempt.turn_id)?;
            assert!(
                ticket
                    .reserve(store, tid, journal.next_slot(), &admission().turn_id)
                    .is_err()
            );
            queue.request("thread/queue/add", &add("second"), &json!(2), false, &tx);
            journal.write(attempt, Some(b"{}"))?;
            let mut restored = Queue::new(tid, store.clone());
            restored.refresh(false)?;
            assert_eq!(restored.items.len(), 1);
            assert_eq!(restored.items[0]["clientUserMessageId"], "second");
            Ok(())
        })
    }

    #[test]
    fn concurrent_writes_and_stale_tickets_cannot_replace_an_edit() -> Result<()> {
        with_store(|store, tid| {
            store.create(tid)?;
            let mut queue = Queue::new(tid, store.clone());
            let p = json!({"input":[{"type":"text","text":"work"}], "clientUserMessageId":"c"});
            queue.edit("thread/queue/add", &p)?;
            queue.publish(None)?;
            let ticket = Ticket(Ticket::digest(&queue.items[0])?);
            let mut peer = Queue::new(tid, store.clone());
            peer.refresh(true)?;
            queue.refresh(true)?;
            let update = json!({"queuedSubmissionId":queue.items[0]["id"],
                "input":[{"type":"text","text":"new input"}]});
            queue.edit("thread/queue/update", &update)?;
            queue.publish(None)?;
            assert!(peer.publish(None).is_err());
            assert!(ticket.reserve(store, tid, 1, &admission().turn_id).is_err());
            peer.refresh(false)?;
            assert_eq!(peer.items, queue.items);
            Ok(())
        })
    }

    #[test]
    fn count_and_byte_limits_are_atomic() -> Result<()> {
        with_store(|store, tid| {
            store.create(tid)?;
            let mut queue = Queue::new(tid, store.clone());
            let mut item =
                json!({"input":[{"type":"text","text":"work"}],"clientUserMessageId":"client"});
            for _ in 0..MAX_ITEMS {
                queue.edit("thread/queue/add", &item)?;
            }
            assert!(queue.edit("thread/queue/add", &item).is_err());
            item["queuedSubmissionId"] = queue.items[0]["id"].clone();
            item["responsesapiClientMetadata"] = json!({"large":"x".repeat(MAX_BYTES)});
            assert!(queue.edit("thread/queue/update", &item).is_err());
            assert_eq!(queue.items.len(), MAX_ITEMS);
            assert!(queue.items[0]["responsesapiClientMetadata"].is_null());
            Ok(())
        })
    }
}
