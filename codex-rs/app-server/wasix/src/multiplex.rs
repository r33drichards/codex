//! A connection owns one control loop and one bounded inbox per open thread.
//! While the turn loop borrows a thread, it reads only that thread's steering
//! and interruption requests. MCP sessions and approvals belong to the socket.
use crate::{
    Provider, error,
    mcp::{Mcp, elicitation::Broker},
    pipe::Conn,
    queue::Queue,
    send,
    storage::Store,
    thread::Thread,
};
use anyhow::{Context, Result, ensure};
use codex_protocol::ThreadId;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use tokio::sync::{mpsc, watch};

const MAX_THREADS: usize = 16;
pub enum Output {
    Message(ThreadId, Value),
    Close(u16, String),
    End(String, Option<Value>),
}

pub struct Worker {
    pub updates: watch::Receiver<Mcp>,
    pub experimental: bool,
    pub unsubscribe: Option<Value>,
}

struct Subscription {
    owner: String,
    pending: Option<Value>,
}

struct Inbox {
    sender: mpsc::Sender<String>,
    queue: Option<Queue>,
    durable: bool,
    // Do not enqueue requests behind an operation that can end the worker.
    // A failed archive or delete reopens the inbox when its reply arrives.
    closing: Option<Value>,
}

pub struct Hub {
    threads: BTreeMap<String, Inbox>,
    subscriptions: HashMap<String, Subscription>,
    active: HashSet<String>,
    excluded: HashSet<String>,
    tx: mpsc::Sender<Output>,
    rx: mpsc::Receiver<Output>,
    updates: Option<watch::Sender<Mcp>>,
}

impl Hub {
    pub fn new() -> Self {
        let (tx, rx) = mpsc::channel(32);
        Self {
            threads: BTreeMap::new(),
            subscriptions: HashMap::new(),
            active: HashSet::new(),
            excluded: HashSet::new(),
            tx,
            rx,
            updates: None,
        }
    }

    pub fn initialize(&mut self, params: &Value) -> Result<()> {
        let opt_out = &params["capabilities"]["optOutNotificationMethods"];
        if !opt_out.is_null() {
            self.excluded = serde_json::from_value(opt_out.clone())?;
        }
        Ok(())
    }

    pub fn publish(&mut self, m: &Mcp) {
        if let Some(tx) = &self.updates {
            tx.send_replace(m.clone());
        }
        self.subscriptions.clear();
    }

    pub fn contains(&self, thread: &Value) -> bool {
        thread
            .as_str()
            .is_some_and(|id| self.threads.contains_key(id))
    }

    pub fn set_status(&self, thread: &mut Value) {
        if let Some(id) = thread["id"].as_str() {
            thread["status"] = if self.active.contains(id) {
                json!({"type":"active", "activeFlags":[]})
            } else if self.threads.contains_key(id) {
                json!({"type":"idle"})
            } else {
                json!({"type":"notLoaded"})
            };
        }
    }

    pub fn has_threads(&self) -> bool {
        !self.threads.is_empty()
    }

    pub fn room(&self) -> bool {
        self.threads.len() < MAX_THREADS
    }

    pub fn queue_request(&mut self, method: &str, p: &Value, id: &Value) -> Vec<Value> {
        let target = p["threadId"].as_str().unwrap_or_default();
        let Some(Inbox {
            sender,
            queue: Some(queue),
            closing: None,
            ..
        }) = self.threads.get_mut(target)
        else {
            return vec![error(id, -32602, "Open the durable thread first")];
        };
        queue.request(method, p, id, self.active.contains(target), sender)
    }

    pub fn attach(
        &mut self,
        thread: Thread,
        m: &Mcp,
        provider: Provider,
        store: Option<Store>,
        broker: Broker,
        experimental: bool,
    ) {
        let id = thread.core.id.to_string();
        let queue = thread
            .store()
            .filter(|_| experimental)
            .map(|store| Queue::new(thread.core.id, store.clone()));
        let hooks = thread.core.hooks.clone();
        let updates = self
            .updates
            .get_or_insert_with(|| watch::channel(m.clone()).0)
            .subscribe();
        let (tx, incoming) = mpsc::channel(8);
        self.threads.insert(
            id.clone(),
            Inbox {
                sender: tx,
                queue,
                durable: thread.is_durable(),
                closing: None,
            },
        );
        let outgoing = self.tx.clone();
        let conn = Conn::Thread {
            thread_id: thread.core.id,
            unsubscribe: None,
            incoming,
            outgoing: outgoing.clone(),
        };
        tokio::spawn(async move {
            let mut active = Some(thread);
            let mut worker = Worker {
                updates,
                experimental,
                unsubscribe: None,
            };
            let result = crate::serve_requests(
                conn,
                &provider,
                store.as_ref(),
                &hooks,
                &mut active,
                broker,
                Some(&mut worker),
            )
            .await;
            if let Some(t) = active {
                let _ = hooks
                    .lifecycle
                    .session(t.core.id, t.effective_model())
                    .end()
                    .await;
            }
            if result.is_err() {
                let _ = outgoing
                    .send(Output::Close(1011, "Thread handler failed".into()))
                    .await;
            }
            let _ = outgoing.send(Output::End(id, worker.unsubscribe)).await;
        });
    }

    fn loaded(&self, p: &Value) -> Result<Value> {
        let limit = if p["limit"].is_null() {
            MAX_THREADS
        } else {
            let limit = p["limit"].as_u64().context("invalid page size")?;
            ensure!((1..=u32::MAX as u64).contains(&limit));
            limit as usize
        };
        let after = if p["cursor"].is_null() {
            ""
        } else {
            let cursor = p["cursor"].as_str().context("invalid cursor")?;
            ensure!(uuid::Uuid::parse_str(cursor)?.to_string() == cursor);
            cursor
        };
        let mut ids = self
            .threads
            .iter()
            .filter(|(id, inbox)| inbox.closing.is_none() && id.as_str() > after)
            .map(|(id, _)| id);
        let page: Vec<_> = ids.by_ref().take(limit).collect();
        let next = ids.next().and_then(|_| page.last());
        Ok(json!({"data":page,"nextCursor":next}))
    }

    // A slow thread cannot block control traffic or another thread's interrupt.
    pub async fn route(
        &mut self,
        ws: &mut Conn,
        id: &Value,
        method: &str,
        p: &Value,
        text: &str,
    ) -> Result<bool> {
        if method == "hooks/list"
            && !p["threadId"].is_null()
            && (!self.contains(&p["threadId"]) || p.get("cwds").is_some())
        {
            send(
                ws,
                error(id, -32602, "Expected one loaded thread without cwds"),
            )
            .await?;
            return Ok(true);
        }
        if method == "thread/loaded/list" {
            let reply = match self.loaded(p) {
                Ok(value) => json!({"id":id,"result":value}),
                Err(_) => error(id, -32602, "Invalid pagination"),
            };
            send(ws, reply).await?;
            return Ok(true);
        }
        let mut target = p["threadId"].as_str();
        let sub = p["subscriptionId"].as_str().unwrap_or_default();
        match method {
            "thread/start" | "thread/fork" => return Ok(false),
            // Durable reads use the last committed revision, even during a turn.
            _ if (crate::management::is_read(method) || method == "thread/attachment/list")
                && !target
                    .and_then(|id| self.threads.get(id))
                    .is_some_and(|inbox| !inbox.durable) =>
            {
                return Ok(false);
            }
            "mcpServer/event/stream/stop" => {
                target = self.subscriptions.get(sub).map(|s| s.owner.as_str())
            }
            "mcpServer/event/stream/start" | "mcpServer/tool/call" | "skills/scripts/run" => (),
            _ if method.starts_with("thread/")
                || method.starts_with("turn/")
                || method.starts_with("heartbeat/") =>
            {
                ()
            }
            _ => return Ok(false),
        }
        let Some((tid, inbox)) =
            target.and_then(|t| self.threads.get_mut(t).map(|inbox| (t, inbox)))
        else {
            if method == "thread/unsubscribe" {
                let reply = if target.is_some_and(|t| uuid::Uuid::parse_str(t).is_ok()) {
                    json!({"id":id,"result":{"status":"notLoaded"}})
                } else {
                    error(id, -32602, "Invalid thread ID")
                };
                send(ws, reply).await?;
                return Ok(true);
            }
            return Ok(false);
        };
        if method == "mcpServer/event/stream/start"
            && (self.subscriptions.contains_key(sub)
                || self.subscriptions.len() >= MAX_THREADS * 64
                || sub.is_empty()
                || sub.len() > 256
                || id.as_str().is_some_and(|s| s.len() > 256))
        {
            send(ws, error(id, -32602, "Invalid or duplicate subscription")).await?;
        } else if inbox.closing.is_some() || inbox.sender.try_send(text.to_owned()).is_err() {
            send(ws, error(id, -32000, "Thread busy or closing")).await?;
        } else if matches!(
            method,
            "thread/unsubscribe" | "thread/archive" | "thread/delete"
        ) {
            inbox.closing = Some(id.clone());
        } else if method == "mcpServer/event/stream/start" {
            self.subscriptions.insert(
                sub.to_owned(),
                Subscription {
                    owner: tid.to_owned(),
                    pending: Some(id.clone()),
                },
            );
        } else if method == "mcpServer/event/stream/stop" {
            self.subscriptions.remove(sub);
        }
        Ok(true)
    }

    pub async fn next(&mut self) -> Output {
        self.rx.recv().await.expect("hub owns sender")
    }
    pub async fn forward(&mut self, ws: &mut Conn, output: Output) -> Result<bool> {
        match output {
            Output::End(id, unsubscribe) => {
                self.threads.remove(&id);
                self.active.remove(&id);
                self.subscriptions.retain(|_, s| s.owner != id);
                // A client may immediately resume after receiving this reply.
                if let Some(request) = unsubscribe {
                    send(ws, json!({"id":request,"result":{"status":"unsubscribed"}})).await?;
                }
                self.notice(
                    ws,
                    json!({"method":"thread/closed","params":{"threadId":id}}),
                )
                .await?;
            }
            Output::Close(code, reason) => {
                ws.close(code, &reason).await?;
                return Ok(false);
            }
            Output::Message(source, message) => {
                let source = source.to_string();
                let changed = self
                    .threads
                    .get_mut(&source)
                    .and_then(|inbox| inbox.queue.as_mut())
                    .and_then(|queue| queue.observe(&message));
                if let Some(id) = message.get("id") {
                    if message.get("error").is_some()
                        && let Some(inbox) = self.threads.get_mut(&source)
                        && inbox.closing.as_ref() == Some(id)
                    {
                        inbox.closing = None;
                    }
                    self.subscriptions.retain(|_, s| {
                        if s.owner != source || s.pending.as_ref() != Some(id) {
                            return true;
                        }
                        s.pending = None;
                        message.get("error").is_none()
                    });
                } else if message["method"] == "mcpServer/event/stream/notification"
                    && message["params"]["notification"]["method"]
                        == "notifications/events/terminated"
                    && let Some(sub) = message["params"]["subscriptionId"].as_str()
                {
                    self.subscriptions.remove(sub);
                }
                let status = match message["method"].as_str() {
                    Some("turn/started") => Some(json!({"type":"active","activeFlags":[]})),
                    Some("turn/completed") => Some(json!({"type":"idle"})),
                    _ => None,
                };
                let thread = message["params"]["threadId"].clone();
                let completed = message["params"]["turn"]["status"]
                    .as_str()
                    .map(str::to_owned);
                // Internal queue requests have no client waiting for a reply.
                if message.get("id") != Some(&Value::Null) {
                    self.notice(ws, message).await?;
                }
                if let Some(notice) = changed {
                    self.notice(ws, notice).await?;
                }
                if let (Some(status), Some(id)) = (status, thread.as_str()) {
                    if status["type"] == "active" {
                        self.active.insert(id.to_owned());
                    } else {
                        self.active.remove(id);
                    }
                    self.notice(ws,json!({"method":"thread/status/changed","params":{"threadId":thread,"status":status}})).await?;
                    if status["type"] == "idle"
                        && let Some(Inbox {
                            sender,
                            queue: Some(queue),
                            closing: None,
                            ..
                        }) = self.threads.get_mut(&source)
                        && let Some(warning) =
                            queue.completed(completed.as_deref().unwrap_or_default(), sender)
                    {
                        self.notice(ws, warning).await?;
                    }
                }
            }
        }
        Ok(true)
    }
    pub async fn notice(&self, ws: &mut Conn, msg: Value) -> Result<()> {
        if msg.get("id").is_none()
            && msg["method"]
                .as_str()
                .is_some_and(|name| self.excluded.contains(name))
        {
            return Ok(());
        }
        send(ws, msg).await
    }
}
