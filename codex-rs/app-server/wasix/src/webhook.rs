//! Request-bound webhook turns with no tools. The durable thread is the receipt.
use crate::{mcp::Mcp, events, millis, model::Provider, storage::Store, thread::Thread};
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
use codex_core::TurnEvent;
use codex_hooks::Hooks;
use codex_protocol::ThreadId;
use ring::hmac;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::{env, sync::Arc, time::Duration};
use tokio::sync::{Mutex, mpsc};
use uuid::Uuid;

const MAX_BODY: usize = 32 * 1024;

struct Receiver {
    store: Store,
    provider: Provider,
    hooks: Hooks,
    thread_id: ThreadId,
    name: String,
    source: String,
    filter: Map<String, Value>,
    dedupe_field: Option<String>,
    enable_tools: bool,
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

fn turn_id(subscription: &str, receipt: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(b"codex:mcp:webhook:v1");
    hash.update((subscription.len() as u64).to_be_bytes());
    hash.update(subscription);
    hash.update(receipt);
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
    let name = env::var("CODEX_EVENTS_WEBHOOK_NAME")?;
    let source = env::var("CODEX_EVENTS_WEBHOOK_SOURCE").unwrap_or_else(|_| "webhook".into());
    let filter: Map<String, Value> = serde_json::from_str(
        &env::var("CODEX_EVENTS_WEBHOOK_FILTER").unwrap_or_else(|_| "{}".into()),
    ).context("invalid webhook data filter")?;
    let dedupe_field = env::var("CODEX_EVENTS_WEBHOOK_DEDUPE_FIELD").ok();
    ensure!(!name.trim().is_empty() && name.len() <= 256 &&
        !source.trim().is_empty() && source.len() <= 256 &&
        dedupe_field.as_ref().is_none_or(|s| !s.is_empty() && s.len() <= 256),
        "invalid webhook event name, source, or dedupe field");
    let enable_tools = env::var("CODEX_EVENTS_WEBHOOK_ENABLE_TOOLS").as_deref() == Ok("1");
    let receiver = Arc::new(Receiver {
        key: hmac::Key::new(hmac::HMAC_SHA256, &decoded),
        store: store.context("webhook turns require CODEX_STATE_DIR")?,
        thread_id: ThreadId::from_string(&env::var("CODEX_EVENTS_WEBHOOK_THREAD")?)?,
        name,
        source,
        filter,
        dedupe_field,
        enable_tools,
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
        let Some(data) = event["data"].as_object() else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        if event["eventId"] != id || event["name"] != self.name.as_str() ||
            !self.filter.iter().all(|(key, value)| data.get(key) == Some(value)) {
            return StatusCode::FORBIDDEN.into_response();
        }
        let receipt = match &self.dedupe_field {
            Some(key) => match data.get(key).and_then(|v| field(v, 256)) {
                Some(value) => value,
                None => return StatusCode::BAD_REQUEST.into_response(),
            },
            None => id,
        };
        // The signature does not cover a subscription header, so it must not
        // affect the receipt key or permit replays under a different ID.
        let scope = json!([self.source, self.name, self.filter]).to_string();
        if field(&event["timestamp"], 64).is_none() {
            return StatusCode::BAD_REQUEST.into_response();
        }
        let Ok(_active) = self.active.try_lock() else {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        };
        // Only operator configuration sets routing, tool selection and privileges.
        let turn = turn_id(&scope, receipt);
        match tokio::time::timeout(Duration::from_secs(55), self.run(&turn, event)).await {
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
        let item = events::webhook_item(&self.source, &self.name, &input).context("invalid webhook event")?;
        let started = millis() / 1000;
        let mut tools = if self.enable_tools {
            Mcp::open(self.provider.http.clone()).await?
        } else {
            Mcp::empty()
        };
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
