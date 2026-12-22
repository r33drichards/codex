//! One approval channel per authenticated app-server connection. The WebSocket
//! loop owns the receiver. Tool calls retain only their originating gate.
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value as V, json};
use std::{
    collections::HashMap,
    env,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};

struct Policy {
    approvals: bool,
    elicitation: bool,
    timeout: Duration,
}

static POLICY: OnceLock<Policy> = OnceLock::new();

pub fn validate_config() -> Result<()> {
    let flag = |key| match env::var(key) {
        Err(env::VarError::NotPresent) => Ok(false),
        Ok(s) if s == "0" => Ok(false),
        Ok(s) if s == "1" => Ok(true),
        _ => bail!("{key} must be 0 or 1"),
    };
    let approvals = flag("CODEX_MCP_APPROVALS")?;
    let elicitation = flag("CODEX_MCP_ELICITATION")?;
    // Guest code must never be its own approving client.
    ensure!(
        !(approvals || elicitation) || !flag("CODEX_QUICKJS_PIPE")?,
        "MCP prompts require CODEX_QUICKJS_PIPE=0"
    );
    let seconds = match env::var("CODEX_MCP_APPROVAL_TIMEOUT_SECONDS") {
        Err(env::VarError::NotPresent) => 600,
        value => value?.parse::<u64>()?,
    };
    ensure!(
        (1..=3600).contains(&seconds),
        "MCP prompt timeout must be 1..=3600 seconds"
    );
    POLICY
        .set(Policy {
            approvals,
            elicitation,
            timeout: Duration::from_secs(seconds),
        })
        .map_err(|_| anyhow::anyhow!("MCP prompts already configured"))
}

pub(super) fn elicitation_enabled() -> bool {
    POLICY.get().is_some_and(|p| p.elicitation)
}

type Pending = Arc<Mutex<HashMap<String, oneshot::Sender<V>>>>;

#[derive(Clone)]
pub struct Broker {
    pending: Pending,
    tx: mpsc::Sender<V>,
    rx: Arc<tokio::sync::Mutex<mpsc::Receiver<V>>>,
}

impl Broker {
    pub fn new() -> Self {
        let (tx, rx) = mpsc::channel(32);
        Self {
            pending: Pending::default(),
            tx,
            rx: Arc::new(tokio::sync::Mutex::new(rx)),
        }
    }

    pub fn gate(&self, thread_id: &V, turn_id: Option<&str>) -> Gate {
        Gate {
            pending: self.pending.clone(),
            tx: self.tx.clone(),
            thread: thread_id.clone(),
            turn: turn_id.map(String::from),
        }
    }

    pub async fn next(&self) -> V {
        // self keeps a sender live while waiting.
        self.rx
            .lock()
            .await
            .recv()
            .await
            .expect("broker sender retained")
    }

    /// Ignore stale, duplicate and unrelated replies. A malformed reply with
    /// the right ID consumes the prompt and denies the action.
    pub fn resolve(&self, reply: &V) -> bool {
        if reply.get("method").is_some() || reply.get("id").is_none() {
            return false;
        }
        if let Some(id) = reply["id"].as_str()
            && let Some(sender) = self.pending.lock().expect("prompt lock").remove(id)
        {
            let result = if reply.get("error").is_none()
                && serde_json::to_vec(reply).is_ok_and(|v| v.len() <= 256 * 1024)
            {
                reply["result"].clone()
            } else {
                V::Null
            };
            let _ = sender.send(result);
        }
        true
    }
}

#[derive(Clone)]
pub struct Gate {
    pending: Pending,
    tx: mpsc::Sender<V>,
    thread: V,
    turn: Option<String>,
}

// Cancellation (including turn/interrupt) must also dismiss the client UI.
struct Prompt<'a> {
    gate: &'a Gate,
    id: String,
    resolved: Option<mpsc::Permit<'a, V>>,
}

impl Drop for Prompt<'_> {
    fn drop(&mut self) {
        self.gate
            .pending
            .lock()
            .expect("prompt lock")
            .remove(&self.id);
        if let Some(permit) = self.resolved.take() {
            permit.send(json!({"method":"serverRequest/resolved","params":{
                "threadId": self.gate.thread, "requestId": self.id
            }}));
        }
    }
}

impl Gate {
    async fn ask(&self, server: &str, mut params: V, timeout: Duration) -> Result<V> {
        params["serverName"] = json!(server);
        params["environmentId"] = V::Null;
        params["threadId"] = self.thread.clone();
        params["turnId"] = json!(self.turn);
        ensure!(
            serde_json::to_vec(&params)?.len() <= 256 * 1024,
            "MCP prompt too large"
        );

        let request = self.tx.try_reserve().context("MCP prompt queue full")?;
        let resolved = self.tx.try_reserve().context("MCP prompt queue full")?;
        let prompt = Prompt {
            gate: self,
            id: uuid::Uuid::new_v4().to_string(),
            resolved: Some(resolved),
        };
        let (tx, rx) = oneshot::channel();
        self.pending
            .lock()
            .expect("prompt lock")
            .insert(prompt.id.clone(), tx);
        request.send(
            json!({"id":prompt.id, "method":"mcpServer/elicitation/request","params":params}),
        );
        let result = tokio::time::timeout(timeout, rx).await??;
        ensure!(
            matches!(
                result["action"].as_str(),
                Some("accept" | "decline" | "cancel")
            ),
            "invalid MCP prompt reply"
        );
        Ok(result)
    }

    // Only relay form fields defined by the protocol. Remote metadata must
    // never be allowed to impersonate a host-generated approval.
    pub(super) async fn elicit(&self, server: &str, params: &V) -> Result<V> {
        let timeout = POLICY
            .get()
            .filter(|p| p.elicitation)
            .context("MCP elicitation disabled")?
            .timeout;
        let schema = &params["requestedSchema"];
        ensure!(
            params.get("mode").is_none_or(|mode| mode == "form")
                && schema["type"] == "object"
                && schema["properties"].is_object(),
            "expected MCP form"
        );
        let message = params["message"]
            .as_str()
            .context("missing MCP form message")?;
        let form = json!({"mode":"form","_meta":null,"message":message,"requestedSchema":schema});
        let response = self.ask(server, form, timeout).await?;
        let mut result = json!({"action":response["action"]});
        if response["action"] == "accept" {
            if let Some(content) = response["content"].as_object() {
                result["content"] = json!(content);
            } else {
                ensure!(response["content"].is_null(), "invalid MCP form content");
            }
        }
        Ok(result)
    }
}

pub(super) async fn approve(gate: Option<&Gate>, server: &str, tool: &str, args: &V) -> Result<()> {
    let Some(policy) = POLICY.get().filter(|p| p.approvals) else {
        return Ok(());
    };
    let gate = gate.context("MCP tool requires an interactive client")?;
    let params = json!({
        "mode":"form",
        "message":format!("Allow {server} to call {tool}?"),
        "requestedSchema":{"type":"object","properties":{}},
        "_meta":{"codex_approval_kind":"mcp_tool_call","tool_name":tool,"tool_params":args}
    });
    let response = gate.ask(server, params, policy.timeout).await?;
    ensure!(
        response["action"] == "accept"
            && (response["content"].is_null()
                || response["content"]
                    .as_object()
                    .is_some_and(|o| o.is_empty())),
        "MCP call denied"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn prompt_answers_are_scoped_to_one_socket_and_consumed_once() -> Result<()> {
        let broker = Broker::new();
        let gate = broker.gate(&json!("thread"), Some("turn"));
        let pending =
            tokio::spawn(async move { gate.ask("docs", json!({}), Duration::from_secs(5)).await });
        let request = broker.next().await;
        let id = &request["id"];
        assert_eq!(request["params"]["turnId"], "turn");
        assert!(!broker.resolve(&request));
        let accept = json!({"id":id,"result":{"action":"accept"}});
        assert!(Broker::new().resolve(&accept));
        assert!(broker.resolve(&json!({"id":id, "result":{"action":"decline"}})));
        assert!(broker.resolve(&accept));
        assert_eq!(pending.await??["action"], "decline");
        let notice = broker.next().await;
        assert_eq!(notice["method"], "serverRequest/resolved");
        assert_eq!(
            notice["params"],
            json!({"threadId":"thread","requestId":id})
        );
        assert!(broker.pending.lock().unwrap().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn timeout_and_cancellation_remove_pending_answers() {
        let broker = Broker::new();
        let gate = broker.gate(&json!("thread"), None);
        assert!(gate.ask("docs", json!({}), Duration::ZERO).await.is_err());
        let first = broker.next().await;
        assert_eq!(broker.next().await["params"]["requestId"], first["id"]);

        let pending =
            tokio::spawn(async move { gate.ask("docs", json!({}), Duration::from_secs(5)).await });
        let request = broker.next().await;
        pending.abort();
        assert!(pending.await.unwrap_err().is_cancelled());
        assert_eq!(broker.next().await["params"]["requestId"], request["id"]);
        assert!(broker.pending.lock().unwrap().is_empty());
    }
}
