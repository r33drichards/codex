//! Request-bound webhook turns with no tools. The durable thread is the receipt.
use crate::{events, millis, model::Provider, storage::Store, thread::Thread};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    body::Bytes,
    extract::DefaultBodyLimit,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use codex_core::{RemoteTools, TurnEvent};
use codex_hooks::Hooks;
use codex_protocol::ThreadId;
use ring::hmac;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{env, sync::Arc, time::Duration};
use tokio::sync::{Mutex, mpsc};
use uuid::Uuid;

const EVENT_NAME: &str = "message.created";
const MAX_BODY: usize = 32 * 1024;

struct NoTools;
impl RemoteTools for NoTools {
    fn definitions(&self) -> Vec<Value> {
        vec![]
    }
    fn resolve(&self, _: &str) -> Option<&str> {
        None
    }
    async fn call(&mut self, _: &str, _: Value) -> Result<Value> {
        anyhow::bail!("webhook turns cannot use tools")
    }
}

struct Receiver {
    store: Store,
    provider: Provider,
    hooks: Hooks,
    thread_id: ThreadId,
    chat: String,
    sender: String,
    key: hmac::Key,
    active: Mutex<()>,
}

fn field(value: &Value, limit: usize) -> Option<&str> {
    value.as_str().filter(|s| !s.is_empty() && s.len() <= limit)
}

fn authenticate<'a>(key: &hmac::Key, headers: &'a HeaderMap, raw: &[u8], now: u64) -> Option<&'a str> {
    let header = |name: &str| headers.get(name)?.to_str().ok();
    let id = header("webhook-id")?;
    let timestamp = header("webhook-timestamp")?;
    let subscription = header("x-mcp-subscription-id")?;
    if subscription.is_empty() || subscription.len() > 256 ||
        !subscription.bytes().all(|b| b.is_ascii_graphic()) {
        return None;
    }
    if id.is_empty() || id.len() > 256 || !id.bytes().all(|b| b.is_ascii_graphic()) ||
        timestamp.parse::<u64>().ok()?.abs_diff(now) > 300 {
        return None;
    }
    let mut signed = format!("{id}.{timestamp}.").into_bytes();
    signed.extend_from_slice(raw);
    let valid = header("webhook-signature")?.split_ascii_whitespace().take(8)
        .filter_map(|v| v.strip_prefix("v1,"))
        .filter_map(|v| STANDARD.decode(v).ok())
        .any(|v| hmac::verify(key, &signed, &v).is_ok());
    valid.then_some(id)
}

fn turn_id(chat: &str, message: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(b"codex:whatsapp:webhook:v1");
    hash.update((chat.len() as u64).to_be_bytes());
    hash.update(chat);
    hash.update(message);
    Uuid::from_bytes(hash.finalize()[..16].try_into().expect("16 digest bytes")).to_string()
}

pub(crate) fn configure(app: Router, store: Option<Store>, provider: Provider, hooks: Hooks) -> Result<Router> {
    let Some(secret) = env::var_os("CODEX_EVENTS_WEBHOOK_SECRET") else {
        return Ok(app);
    };
    let secret = secret.into_string().map_err(|_| anyhow::anyhow!("invalid webhook secret"))?;
    let decoded = secret.strip_prefix("whsec_")
        .and_then(|s| STANDARD.decode(s).ok())
        .filter(|s| s.len() >= 32)
        .context("configure a whsec_ webhook secret with at least 32 decoded bytes")?;
    let chat = env::var("CODEX_EVENTS_WEBHOOK_CHAT")?;
    let sender = env::var("CODEX_EVENTS_WEBHOOK_SENDER")?;
    ensure!(!chat.trim().is_empty() && !sender.trim().is_empty(), "empty webhook allowlist");
    let receiver = Arc::new(Receiver {
        key: hmac::Key::new(hmac::HMAC_SHA256, &decoded),
        store: store.context("webhook turns require CODEX_STATE_DIR")?,
        thread_id: ThreadId::from_string(&env::var("CODEX_EVENTS_WEBHOOK_THREAD")?)?,
        chat,
        sender,
        hooks,
        provider,
        active: Mutex::new(()),
    });
    Ok(app.route("/mcp-events/webhook", post(move |headers: HeaderMap, bytes: Bytes| async move {
        receiver.handle(headers, bytes).await
    }).layer(DefaultBodyLimit::max(MAX_BODY))))
}

impl Receiver {
    async fn handle(&self, headers: HeaderMap, bytes: Bytes) -> Response {
        let Some(id) = authenticate(&self.key, &headers, &bytes, millis() / 1000) else {
            return StatusCode::UNAUTHORIZED.into_response();
        };
        let Ok(event) = serde_json::from_slice::<Value>(&bytes) else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        if event["type"] == "verification" {
            return match field(&event["challenge"], 1024) {
                Some(challenge) => Json(json!({"challenge":challenge})).into_response(),
                None => StatusCode::BAD_REQUEST.into_response(),
            };
        }
        let data = &event["data"];
        if event["eventId"] != id || event["name"] != EVENT_NAME ||
            data["chat_id"] != self.chat.as_str() || data["sender_id"] != self.sender.as_str() {
            return StatusCode::FORBIDDEN.into_response();
        }
        let Some(message) = field(&data["message_id"], 256) else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        let Some(text) = field(&data["text"], 8192) else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        let Some(timestamp) = field(&event["timestamp"], 64) else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        let Ok(_active) = self.active.try_lock() else {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        };
        // Keep remote body fields out of routing, tool selection and privileges.
        let input = json!({
            "name":EVENT_NAME,"eventId":id,"timestamp":timestamp,
            "data":{"chat_id":self.chat,"sender_id":self.sender,"message_id":message,"text":text}
        });
        match tokio::time::timeout(Duration::from_secs(55), self.run(&turn_id(&self.chat, message), input)).await {
            Ok(Ok(())) => StatusCode::NO_CONTENT.into_response(),
            _ => StatusCode::SERVICE_UNAVAILABLE.into_response(),
        }
    }

    async fn run(&self, id: &str, input: Value) -> Result<()> {
        if self.store.load(self.thread_id)?.turns.iter().any(|t| t["id"] == id) {
            return Ok(());
        }
        let model = self.provider.client().await?;
        let (mut thread, _) = Thread::open(
            true,
            &json!({"threadId":self.thread_id,"excludeTurns":true}),
            Some(&self.store),
            &model.model,
            self.hooks.clone(),
        ).await?;
        // Recheck after opening so a replica that loaded the thread after a
        // competing commit cannot append the same receipt at the next revision.
        if self.store.load(self.thread_id)?.turns.iter().any(|t| t["id"] == id) {
            return Ok(());
        }
        thread.check_writable()?;
        let item = events::webhook_item(&input).context("invalid webhook event")?;
        let started = millis() / 1000;
        let mut tools = NoTools;
        let (tx, mut rx) = mpsc::channel(16);
        let run = thread.core.stage_event(id, &model, &mut tools, item, tx);
        let collect = async {
            let mut items = Vec::new();
            while let Some(evt) = rx.recv().await {
                if let TurnEvent::Completed(item) = evt {
                    items.push(item);
                }
            }
            items
        };
        let (staged, items) = tokio::join!(run, collect);
        let completed = json!({
            "id":id,"items":items,"status":"completed",
            "startedAt":started,"completedAt":millis()/1000
        });
        thread.commit(staged?, &completed).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn authentication_binds_id_timestamp_and_original_bytes() {
        let key = hmac::Key::new(hmac::HMAC_SHA256, &[42; 32]);
        let raw = br#"{"eventId":"ev"}"#;
        let mut headers = HeaderMap::new();
        headers.insert("x-mcp-subscription-id", "sub".parse().unwrap());
        headers.insert("webhook-id", "ev".parse().unwrap());
        headers.insert("webhook-timestamp", "1000".parse().unwrap());
        let signature = STANDARD.encode(hmac::sign(&key, br#"ev.1000.{"eventId":"ev"}"#));
        headers.insert("webhook-signature", format!("v1,{signature}").parse().unwrap());
        assert_eq!(authenticate(&key, &headers, raw, 1010), Some("ev"));
        assert_eq!(authenticate(&key, &headers, raw, 1301), None);
        assert_eq!(authenticate(&key, &headers, b"{}", 1010), None);
        headers.insert("webhook-id", "other".parse().unwrap());
        assert_eq!(authenticate(&key, &headers, raw, 1010), None);
    }

    #[test]
    fn receipt_is_stable_and_binds_both_message_and_chat() {
        assert_eq!(turn_id("chat", "id"), turn_id("chat", "id"));
        assert_ne!(turn_id("chat", "id"), turn_id("chat", "other"));
        assert_ne!(turn_id("chat", "id"), turn_id("other", "id"));
    }
}
