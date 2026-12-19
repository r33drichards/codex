//! One bounded queue per loaded durable session. The owner serializes mutations
//! with turn admission. Unloading the session discards any unstarted messages.
use crate::{error, input};
use anyhow::{Context, Result, bail, ensure};
use codex_protocol::ThreadId;
use serde_json::{Value, json};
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

pub struct Queue {
    thread: ThreadId,
    interrupted: bool,
    items: Vec<Value>,
    pending: Option<(usize, Value)>,
}

impl Queue {
    pub fn new(thread: ThreadId) -> Self {
        Self {
            thread,
            interrupted: false,
            items: vec![],
            pending: None,
        }
    }

    // Admission can fail before turn/started. A reservation belongs to the
    // originating worker and request only. Other replies and unsolicited
    // turns may arrive first, including while a request is in the inbox.
    pub fn observe(&mut self, msg: &Value) -> Option<Value> {
        let (index, request_id) = self.pending.as_ref()?;
        if msg.get("id") != Some(request_id) {
            return None;
        }
        if msg.get("error").is_some() {
            let notice = request_id.is_null().then(|| warning(self.thread));
            self.pending = None;
            return notice;
        }
        if msg["result"]["turn"]["id"].is_string() {
            self.items.remove(*index);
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
                        self.pending.as_ref().is_none_or(|p| p.0 != index),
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
            "threadId":self.thread, "input":item["input"],
            "clientUserMessageId":item["clientUserMessageId"],
            "responsesapiClientMetadata":item["responsesapiClientMetadata"]
        }});
        sender
            .try_send(request.to_string())
            .map_err(|_| anyhow::anyhow!("thread busy or closing"))?;
        self.pending = Some((index, id.clone()));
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
        self.interrupted = status == "interrupted";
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

    #[test]
    fn reservation_survives_failed_admission_and_consumes_once() -> Result<()> {
        let tid = ThreadId::new();
        let mut queue = Queue::new(tid);
        let (tx, mut rx) = mpsc::channel(1);
        let p = json!({"input":[{"type":"text","text":"work"}],"clientUserMessageId":"client",
                      "responsesapiClientMetadata":{"source":"fixture"}});
        let (response, _) = queue.edit("thread/queue/add", &p)?;
        let key = &response["queuedSubmission"]["id"];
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
    }

    #[test]
    fn full_inbox_rejects_start_without_losing_the_item() -> Result<()> {
        let tid = ThreadId::new();
        let mut queue = Queue::new(tid);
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
    }

    #[test]
    fn count_and_byte_limits_are_atomic() -> Result<()> {
        let mut queue = Queue::new(ThreadId::new());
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
    }
}
