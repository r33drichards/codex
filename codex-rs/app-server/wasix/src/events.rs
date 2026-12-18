//! Each WebSocket owns the subscriptions for its open, interactive thread.
//! Workers only read MCP. The socket serializes turn admission and history writes.
#[path = "../../../core/src/mcp_event_input.rs"]
mod event_input;
mod stream;

use crate::error;
use crate::mcp::{EventServer, Mcp};
use anyhow::{Context, Result, ensure};
use codex_protocol::{ThreadId, models::ResponseItem};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use tokio::{
    sync::mpsc,
    task::JoinHandle,
    time::{Duration, Instant},
};
use uuid::Uuid;

const MAX_STREAMS: usize = 64;
const MAX_WAKES_PER_MINUTE: usize = 8;
const RECENT_IDS: usize = 128;
pub(crate) fn webhook_item(
    source: &str,
    name: &str,
    value: &Value,
    trust_operator: bool,
) -> Option<ResponseItem> {
    let mut item =
        event_input::from_notification(source, name, "notifications/events/event", value)?;
    if trust_operator
        && let codex_protocol::models::ResponseItem::FunctionCallOutput { output, .. } = &mut item
        && let Some(text) = output.body.to_text().as_deref()
        && let Ok(mut payload) = serde_json::from_str::<Value>(text)
    {
        payload["trust"] = json!("operator");
        *output = codex_protocol::models::FunctionCallOutputPayload::from_text(payload.to_string());
    }
    Some(item)
}

const ACTIVE: &str = "notifications/events/active";
const TERMINATED: &str = "notifications/events/terminated";
const START: &str = "mcpServer/event/stream/start";
const STOP: &str = "mcpServer/event/stream/stop";

pub struct Delivery {
    pub messages: Vec<Value>,
    pub wake: Option<ResponseItem>,
}

struct Notice {
    key: Uuid,
    method: String,
    params: Value,
    eligible: bool,
}

struct Watch {
    subscription: Option<String>,
    pending: Option<Value>,
    task: JoinHandle<()>,
    server: String,
    name: String,
}

impl Drop for Watch {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub struct Streams {
    watches: HashMap<Uuid, Watch>,
    tx: mpsc::Sender<Notice>,
    rx: mpsc::Receiver<Notice>,
    wakes: WakeBudget,
    cancellations: Arc<tokio::sync::Semaphore>,
}

impl Default for Streams {
    fn default() -> Self {
        // Backpressure instead of unbounded accumulation during an active turn.
        let (tx, rx) = mpsc::channel(16);
        Self {
            tx,
            rx,
            watches: HashMap::new(),
            wakes: WakeBudget::default(),
            cancellations: Arc::new(tokio::sync::Semaphore::new(MAX_STREAMS)),
        }
    }
}

fn identifier(value: &Value) -> Option<&str> {
    value
        .as_str()
        .filter(|s| !s.trim().is_empty() && s.len() <= 256 && !s.chars().any(char::is_control))
}

fn filter(params: &Value) -> Result<Value> {
    let name = identifier(&params["name"]).context("invalid event name")?;
    let arguments = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));
    ensure!(arguments.is_object(), "expected object arguments");
    let mut result = json!({"name":name, "arguments":arguments});
    if let Some(meta) = params.get("_meta").filter(|v| !v.is_null()) {
        let fields = meta.as_object().context("invalid metadata")?;
        ensure!(
            fields
                .keys()
                .all(|k| !k.starts_with("io.modelcontextprotocol/")),
            "reserved metadata"
        );
        result["_meta"] = meta.clone();
    }
    ensure!(result.to_string().len() <= 16384, "event filter too large");
    Ok(result)
}

/// Validate operator-supplied subscriptions before opening any connections.
pub fn validate(subscriptions: &[Value]) -> Result<()> {
    ensure!(
        subscriptions.len() <= MAX_STREAMS,
        "too many event subscriptions"
    );
    let mut seen = HashSet::new();
    for entry in subscriptions {
        let fields = entry.as_object().context("invalid event subscription")?;
        ensure!(
            fields
                .keys()
                .all(|k| matches!(k.as_str(), "name" | "arguments" | "enabled"))
                && entry.get("enabled").is_none_or(Value::is_boolean),
            "invalid event subscription fields"
        );
        ensure!(seen.insert(filter(entry)?), "duplicate event subscription");
    }
    Ok(())
}

impl Streams {
    /// Abort all subscriptions without forwarding data from a previous login.
    /// Complete any start requests still waiting for activation.
    pub fn clear(&mut self) -> Vec<Value> {
        self.watches
            .drain()
            .filter_map(|(_, mut watch)| watch.pending.take())
            .map(|id| error(&id, -32000, "MCP event stream canceled"))
            .collect()
    }

    pub fn automatic(&mut self, mcp: &Mcp) {
        for server in mcp.event_servers().into_iter().filter(|s| s.wake_on_event) {
            let server = Arc::new(server);
            for sub in &server.subscriptions {
                if sub["enabled"] != false
                    && let Ok(params) = filter(sub)
                {
                    self.spawn(Arc::clone(&server), params, None, None);
                }
            }
        }
    }

    fn spawn(
        &mut self,
        server: Arc<EventServer>,
        params: Value,
        subscription: Option<String>,
        pending: Option<Value>,
    ) {
        // The client may immediately reuse a subscription ID after stopping it.
        // A separate generation prevents queued notifications crossing that boundary.
        let key = Uuid::new_v4();
        let name = params["name"].as_str().unwrap_or_default().to_owned();
        let source = server.name.clone();
        let task = tokio::spawn(stream::listen(
            server,
            params,
            key,
            subscription.is_none(),
            self.tx.clone(),
            Arc::clone(&self.cancellations),
        ));
        self.watches.insert(
            key,
            Watch {
                subscription,
                pending,
                task,
                server: source,
                name,
            },
        );
    }

    pub fn request(
        &mut self,
        mcp: &Mcp,
        thread: Option<ThreadId>,
        id: &Value,
        method: &str,
        params: &Value,
    ) -> Vec<Value> {
        let Some(sub) = identifier(&params["subscriptionId"]) else {
            return vec![error(id, -32602, "Invalid subscriptionId")];
        };
        let existing = self
            .watches
            .iter()
            .find_map(|(key, w)| (w.subscription.as_deref() == Some(sub)).then_some(*key));
        if method == STOP {
            let mut replies = vec![];
            if let Some(key) = existing
                && let Some(mut watch) = self.watches.remove(&key)
                && let Some(pending) = watch.pending.take()
            {
                replies.push(error(&pending, -32000, "MCP event stream canceled"));
            }
            replies.push(json!({"id":id,"result":{}}));
            return replies;
        }
        if method != START {
            return vec![error(id, -32601, "Unknown event method")];
        }
        if thread.is_none_or(|t| params["threadId"] != t.to_string()) || existing.is_some() {
            return vec![error(
                id,
                -32602,
                "Unknown thread or duplicate subscriptionId",
            )];
        }
        if self.watches.len() >= MAX_STREAMS {
            return vec![error(id, -32000, "MCP event subscription limit reached")];
        }
        let Some(server) = mcp
            .event_servers()
            .into_iter()
            .find(|s| params["server"] == s.name)
        else {
            return vec![error(id, -32602, "MCP events disabled or unknown server")];
        };
        let Ok(filter) = filter(params) else {
            return vec![error(id, -32602, "Invalid MCP event filter")];
        };
        self.spawn(
            Arc::new(server),
            filter,
            Some(sub.to_owned()),
            Some(id.clone()),
        );
        // Acknowledge start only when the matching active notification arrives.
        vec![]
    }

    pub async fn next(&mut self) -> Delivery {
        loop {
            // tx lives as long as this receiver. No await between dequeue and
            // delivery, so another select! branch cannot lose a notification.
            let notice = self
                .rx
                .recv()
                .await
                .expect("stream sender lives on the socket");
            let Some(watch) = self.watches.get_mut(&notice.key) else {
                continue;
            };
            let mut messages = vec![];
            if let Some(sub) = &watch.subscription {
                messages.push(json!({
                    "method":"mcpServer/event/stream/notification",
                    "params":{"subscriptionId":sub, "notification":{
                        "method":notice.method,"params":notice.params
                    }}
                }));
                if notice.method == ACTIVE
                    && let Some(id) = watch.pending.take()
                {
                    messages.push(json!({"id":id,"result":{}}));
                }
                if notice.method == TERMINATED
                    && let Some(id) = watch.pending.take()
                {
                    messages.push(error(&id, -32000, "MCP event stream did not become active"));
                }
            }
            let wake = if notice.eligible {
                event_input::from_notification(
                    &watch.server,
                    &watch.name,
                    &notice.method,
                    &notice.params,
                )
                .filter(|_| {
                    self.wakes.admit(
                        &watch.server,
                        &watch.name,
                        notice.params["eventId"].as_str(),
                        Instant::now(),
                    )
                })
            } else {
                None
            };
            if notice.method == TERMINATED {
                self.watches.remove(&notice.key);
            }
            if !messages.is_empty() || wake.is_some() {
                return Delivery { messages, wake };
            }
        }
    }
}

// Explicit and automatic listeners may receive the same event. Keep admission
// on the socket, independent of the stream and of any reconnect generation.
#[derive(Default)]
struct WakeBudget {
    times: VecDeque<Instant>,
    recent: VecDeque<[u8; 32]>,
}

impl WakeBudget {
    fn admit(&mut self, server: &str, name: &str, id: Option<&str>, now: Instant) -> bool {
        while self
            .times
            .front()
            .is_some_and(|t| now.duration_since(*t) >= Duration::from_secs(60))
        {
            self.times.pop_front();
        }
        if self.times.len() >= MAX_WAKES_PER_MINUTE {
            return false;
        }
        if let Some(id) = id.filter(|id| !id.is_empty()) {
            // Retain only a fixed-size digest, even for long, opaque event IDs.
            let mut hash = Sha256::new();
            for field in [server, name, id] {
                hash.update(field.len().to_le_bytes());
                hash.update(field.as_bytes());
            }
            let key = hash.finalize().into();
            if self.recent.contains(&key) {
                return false;
            }
            if self.recent.len() >= RECENT_IDS {
                self.recent.pop_front();
            }
            self.recent.push_back(key);
        }
        self.times.push_back(now);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_filters_and_rejects_reserved_metadata() -> Result<()> {
        let a = json!({"name":"issue.updated"});
        let b = json!({"name":"issue.updated","arguments":{},"enabled":false});
        validate(std::slice::from_ref(&a))?;
        assert!(validate(&[a, b]).is_err());
        for bad in [
            json!({"name":" "}),
            json!({"name":"x","arguments":[]}),
            json!({"name":"x","enabled":null}),
            json!({"name":"x","wake_on_event":true}),
        ] {
            assert!(validate(&[bad]).is_err());
        }
        assert!(
            filter(
                &json!({"name":"x","_meta":{"io.modelcontextprotocol/subscriptionId":"forged"}})
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn only_matching_event_data_reaches_model() -> Result<()> {
        let params = json!({
            "name":"issue.updated", "data":{"issue":42}, "eventId":"ev-1", "timestamp":"then",
            "_meta":{"provider":"private"},"arguments":{"filter":"private"}
        });
        let project =
            |method, name| event_input::from_notification("issues", name, method, &params);
        assert!(project(ACTIVE, "issue.updated").is_none());
        assert!(project("notifications/events/event", "other").is_none());
        let item = project("notifications/events/event", "issue.updated").context("event")?;
        let wire = serde_json::to_value(item)?;
        assert_eq!(wire["type"], "function_call_output");
        assert!(wire["call_id"].is_null());
        assert_eq!(wire["namespace"], "mcp");
        assert_eq!(wire["name"], "event");
        let model: Value = serde_json::from_str(wire["output"].as_str().context("output")?)?;
        assert_eq!(
            model,
            json!({
                "server":"issues", "name":"issue.updated","data":{"issue":42}, "eventId":"ev-1","timestamp":"then"
            })
        );
        Ok(())
    }

    #[test]
    fn wake_budget_is_shared_across_streams() {
        let now = Instant::now();
        let mut budget = WakeBudget::default();
        let id = "x".repeat(1024);
        assert!(budget.admit("a", "bc", Some(&id), now));
        assert!(!budget.admit("a", "bc", Some(&id), now));
        assert!(budget.admit("ab", "c", Some(&id), now));
        assert!(budget.admit("b", "bc", Some(&id), now));
        assert!(budget.admit("a", "other", Some(&id), now));
        for _ in 4..MAX_WAKES_PER_MINUTE {
            assert!(budget.admit("a", "bc", None, now));
        }
        assert!(!budget.admit("b", "other", None, now));
        assert!(budget.admit("b", "other", None, now + Duration::from_secs(60)));
        assert!(WakeBudget::default().admit("a", "bc", Some(&id), now));
    }

    #[test]
    fn evicts_oldest_admitted_event_id() {
        let mut budget = WakeBudget::default();
        let mut now = Instant::now();
        for n in 0..=RECENT_IDS {
            assert!(budget.admit("a", "b", Some(&n.to_string()), now));
            now += Duration::from_secs(60);
        }
        assert_eq!(budget.recent.len(), RECENT_IDS);
        assert!(!budget.admit("a", "b", Some("1"), now));
        assert!(budget.admit("a", "b", Some("0"), now));
    }
}
