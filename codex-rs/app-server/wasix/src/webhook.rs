//! Request-bound webhook turns with no tools. The durable thread is the receipt.
use crate::{events, mcp::Mcp, millis, model::Provider, storage::Store, thread::Thread};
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
    trust_operator: bool,
    operator_filter: Option<Map<String, Value>>,
    key: hmac::Key,
    active: Mutex<()>,
}

fn field(value: &Value, limit: usize) -> Option<&str> {
    value.as_str().filter(|s| !s.is_empty() && s.len() <= limit)
}

fn authenticate<'a>(
    key: &hmac::Key,
    headers: &'a HeaderMap,
    raw: &[u8],
    now: u64,
) -> Option<&'a str> {
    let header = |name: &str| headers.get(name)?.to_str().ok();
    let id = header("webhook-id")?;
    let timestamp = header("webhook-timestamp")?;
    let subscription = header("x-mcp-subscription-id")?;
    if subscription.is_empty()
        || subscription.len() > 256
        || !subscription.bytes().all(|b| b.is_ascii_graphic())
    {
        return None;
    }
    if id.is_empty()
        || id.len() > 256
        || !id.bytes().all(|b| b.is_ascii_graphic())
        || timestamp.parse::<u64>().ok()?.abs_diff(now) > 300
    {
        return None;
    }
    let mut signed = format!("{id}.{timestamp}.").into_bytes();
    signed.extend_from_slice(raw);
    let valid = header("webhook-signature")?
        .split_ascii_whitespace()
        .take(8)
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

struct SourceConfig {
    secret: String,
    name: String,
    source: String,
    filter: Map<String, Value>,
    dedupe_field: Option<String>,
    thread: String,
    enable_tools: bool,
    trust_operator: bool,
    operator_filter: Option<Map<String, Value>>,
}

fn parse_trust(value: Option<&str>) -> Result<bool> {
    match value {
        Some("operator") => Ok(true),
        Some("untrusted") | None => Ok(false),
        _ => anyhow::bail!("webhook trust must be operator or untrusted"),
    }
}

fn parse_sources(raw: &str) -> Result<Vec<SourceConfig>> {
    let entries: Vec<Value> = serde_json::from_str(raw).context("invalid CODEX_EVENTS_WEBHOOKS")?;
    ensure!(
        !entries.is_empty() && entries.len() <= 16,
        "invalid webhook source count"
    );
    entries
        .iter()
        .map(|entry| {
            let text = |key: &str| entry[key].as_str().map(str::to_owned);
            Ok(SourceConfig {
                secret: text("secret").context("webhook source secret")?,
                name: text("name").context("webhook source name")?,
                source: text("source").unwrap_or_else(|| "webhook".into()),
                filter: match &entry["filter"] {
                    Value::Null => Map::new(),
                    Value::Object(map) => map.clone(),
                    _ => anyhow::bail!("webhook source filter must be an object"),
                },
                dedupe_field: text("dedupeField"),
                thread: text("thread").context("webhook source thread")?,
                enable_tools: entry["enableTools"] == true,
                trust_operator: parse_trust(entry["trust"].as_str())?,
                operator_filter: match &entry["operatorFilter"] {
                    Value::Null => None,
                    Value::Object(map) if !map.is_empty() => Some(map.clone()),
                    _ => anyhow::bail!("webhook operatorFilter must be a nonempty object"),
                },
            })
        })
        .collect()
}

fn legacy_source() -> Result<Option<SourceConfig>> {
    let Some(secret) = env::var_os("CODEX_EVENTS_WEBHOOK_SECRET") else {
        return Ok(None);
    };
    Ok(Some(SourceConfig {
        secret: secret
            .into_string()
            .map_err(|_| anyhow::anyhow!("invalid webhook secret"))?,
        name: env::var("CODEX_EVENTS_WEBHOOK_NAME")?,
        source: env::var("CODEX_EVENTS_WEBHOOK_SOURCE").unwrap_or_else(|_| "webhook".into()),
        filter: serde_json::from_str(
            &env::var("CODEX_EVENTS_WEBHOOK_FILTER").unwrap_or_else(|_| "{}".into()),
        )
        .context("invalid webhook data filter")?,
        dedupe_field: env::var("CODEX_EVENTS_WEBHOOK_DEDUPE_FIELD").ok(),
        thread: env::var("CODEX_EVENTS_WEBHOOK_THREAD")?,
        enable_tools: env::var("CODEX_EVENTS_WEBHOOK_ENABLE_TOOLS").as_deref() == Ok("1"),
        trust_operator: parse_trust(env::var("CODEX_EVENTS_WEBHOOK_TRUST").ok().as_deref())?,
        operator_filter: match env::var("CODEX_EVENTS_WEBHOOK_OPERATOR_FILTER") {
            Ok(raw) => {
                let map: Map<String, Value> =
                    serde_json::from_str(&raw).context("invalid webhook operator filter")?;
                ensure!(!map.is_empty(), "webhook operator filter must be nonempty");
                Some(map)
            }
            Err(_) => None,
        },
    }))
}

pub(crate) fn configure(
    app: Router,
    store: Option<Store>,
    provider: Provider,
    hooks: Hooks,
) -> Result<Router> {
    let mut configs = Vec::new();
    if let Some(legacy) = legacy_source()? {
        configs.push(legacy);
    }
    if let Ok(raw) = env::var("CODEX_EVENTS_WEBHOOKS") {
        configs.extend(parse_sources(&raw)?);
    }
    if configs.is_empty() {
        return Ok(app);
    }
    let store = store.context("webhook turns require CODEX_STATE_DIR")?;
    let mut receivers = Vec::new();
    for config in configs {
        let decoded = config
            .secret
            .strip_prefix("whsec_")
            .and_then(|s| STANDARD.decode(s).ok())
            .filter(|s| s.len() >= 32)
            .context("configure a whsec_ webhook secret with at least 32 decoded bytes")?;
        ensure!(
            !config.name.trim().is_empty()
                && config.name.len() <= 256
                && !config.source.trim().is_empty()
                && config.source.len() <= 256
                && config
                    .dedupe_field
                    .as_ref()
                    .is_none_or(|s| !s.is_empty() && s.len() <= 256),
            "invalid webhook event name, source, or dedupe field"
        );
        receivers.push(Receiver {
            key: hmac::Key::new(hmac::HMAC_SHA256, &decoded),
            store: store.clone(),
            thread_id: ThreadId::from_string(&config.thread)?,
            name: config.name,
            source: config.source,
            filter: config.filter,
            dedupe_field: config.dedupe_field,
            enable_tools: config.enable_tools,
            trust_operator: config.trust_operator,
            operator_filter: config.operator_filter,
            hooks: hooks.clone(),
            provider: provider.clone(),
            active: Mutex::new(()),
        });
    }
    let receivers = Arc::new(receivers);
    Ok(app.route(
        "/mcp-events/webhook",
        post(move |headers: HeaderMap, bytes: Bytes| async move {
            // Each source authenticates independently; the first whose
            // secret, event name and filter all match owns the turn.
            let mut authenticated = false;
            for receiver in receivers.iter() {
                match receiver.handle(&headers, &bytes).await {
                    Some(response) => return response,
                    None => authenticated |= receiver.authenticated(&headers, &bytes),
                }
            }
            if authenticated {
                StatusCode::FORBIDDEN.into_response()
            } else {
                StatusCode::UNAUTHORIZED.into_response()
            }
        })
        .layer(DefaultBodyLimit::max(MAX_BODY)),
    ))
}

impl Receiver {
    /// Per-sender trust split: with an operator filter, only matching
    /// senders get operator framing; others wake as untrusted. Without
    /// one, the source-wide trust setting applies to every event.
    fn trust_for(&self, data: &Map<String, Value>) -> bool {
        match &self.operator_filter {
            Some(filter) => filter
                .iter()
                .all(|(key, value)| data.get(key) == Some(value)),
            None => self.trust_operator,
        }
    }

    fn authenticated(&self, headers: &HeaderMap, bytes: &[u8]) -> bool {
        authenticate(&self.key, headers, bytes, millis() / 1000).is_some()
    }

    /// `None` means this source does not own the request (bad signature,
    /// or name/filter mismatch); another configured source may.
    async fn handle(&self, headers: &HeaderMap, bytes: &[u8]) -> Option<Response> {
        let id = authenticate(&self.key, headers, bytes, millis() / 1000)?;
        let Ok(event) = serde_json::from_slice::<Value>(bytes) else {
            return Some(StatusCode::BAD_REQUEST.into_response());
        };
        if event["type"] == "verification" {
            return Some(match field(&event["challenge"], 1024) {
                Some(challenge) => Json(json!({"challenge":challenge})).into_response(),
                None => StatusCode::BAD_REQUEST.into_response(),
            });
        }
        let Some(data) = event["data"].as_object() else {
            return Some(StatusCode::BAD_REQUEST.into_response());
        };
        if event["eventId"] != id
            || event["name"] != self.name.as_str()
            || !self
                .filter
                .iter()
                .all(|(key, value)| data.get(key) == Some(value))
        {
            return None;
        }
        let trust = self.trust_for(data);
        let receipt = match &self.dedupe_field {
            Some(key) => match data.get(key).and_then(|v| field(v, 256)) {
                Some(value) => value,
                None => return Some(StatusCode::BAD_REQUEST.into_response()),
            },
            None => id,
        };
        // The signature does not cover a subscription header, so it must not
        // affect the receipt key or permit replays under a different ID.
        let scope = json!([self.source, self.name, self.filter]).to_string();
        if field(&event["timestamp"], 64).is_none() {
            return Some(StatusCode::BAD_REQUEST.into_response());
        }
        // Only operator configuration sets routing, tool selection and privileges.
        let turn = turn_id(&scope, receipt);
        // Claim durably before sampling: producer retries and concurrent
        // Edge replicas ack as duplicates instead of running a second turn
        // (whose tool side effects would precede the commit race).
        match self.store.claim_webhook(&turn, millis() / 1000, 120) {
            Ok(true) => {}
            Ok(false) => return Some(StatusCode::NO_CONTENT.into_response()),
            Err(_) => return Some(StatusCode::SERVICE_UNAVAILABLE.into_response()),
        }
        let Ok(_active) = self.active.try_lock() else {
            self.store.release_webhook_claim(&turn);
            return Some(StatusCode::SERVICE_UNAVAILABLE.into_response());
        };
        Some(
            match tokio::time::timeout(Duration::from_secs(55), self.run(&turn, event, trust)).await
            {
                Ok(Ok(())) => StatusCode::NO_CONTENT.into_response(),
                _ => {
                    // Failed or interrupted: release so a retry can run. On
                    // timeout the dropped future may still hold the claim in
                    // another replica; staleness bounds that.
                    self.store.release_webhook_claim(&turn);
                    StatusCode::SERVICE_UNAVAILABLE.into_response()
                }
            },
        )
    }

    async fn run(&self, id: &str, input: Value, trust_operator: bool) -> Result<()> {
        if self
            .store
            .load(self.thread_id)?
            .turns
            .iter()
            .any(|t| t["id"] == id)
        {
            return Ok(());
        }
        let model = self.provider.client().await?;
        let (mut thread, _) = Thread::open(
            true,
            &json!({"threadId":self.thread_id,"excludeTurns":true}),
            Some(&self.store),
            &model.model,
            self.hooks.clone(),
        )
        .await?;
        // Recheck after opening so a replica that loaded the thread after a
        // competing commit cannot append the same receipt at the next revision.
        if self
            .store
            .load(self.thread_id)?
            .turns
            .iter()
            .any(|t| t["id"] == id)
        {
            return Ok(());
        }
        crate::recovery::available(&thread)?;
        thread.check_writable()?;
        thread.core.set_trusted_events(trust_operator);
        let item = events::webhook_item(&self.source, &self.name, &input, trust_operator)
            .context("invalid webhook event")?;
        let started = chrono::Utc::now().timestamp();
        let mut tools = if self.enable_tools {
            Mcp::open(self.provider.http.clone()).await?
        } else {
            Mcp::empty()
        };
        tools.set_guard(crate::recovery::Guard::ordinary(&thread));
        tools.set_reasoning(crate::reasoning::Reasoning::new(thread.effort, started)?);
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
        crate::recovery::available(&thread)?;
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
        headers.insert(
            "webhook-signature",
            format!("v1,{signature}").parse().unwrap(),
        );
        assert_eq!(authenticate(&key, &headers, raw, 1010), Some("ev"));
        assert_eq!(authenticate(&key, &headers, raw, 1301), None);
        assert_eq!(authenticate(&key, &headers, b"{}", 1010), None);
        headers.insert("webhook-id", "other".parse().unwrap());
        assert_eq!(authenticate(&key, &headers, raw, 1010), None);
    }

    #[test]
    fn parses_multiple_webhook_sources() {
        let sources = parse_sources(
            r#"[{"secret":"whsec_x","name":"message.created","source":"irc","filter":{"channel_id":"irc.docker.#codex"},"dedupeField":"message_id","thread":"t1","enableTools":true,"trust":"operator"},{"secret":"whsec_y","name":"message.created","source":"whatsapp","thread":"t2"}]"#,
        )
        .unwrap();
        assert_eq!(sources.len(), 2);
        assert!(sources[0].trust_operator && sources[0].enable_tools);
        assert_eq!(sources[0].dedupe_field.as_deref(), Some("message_id"));
        assert!(!sources[1].trust_operator && !sources[1].enable_tools);
        assert!(
            parse_sources(r#"[{"secret":"s","name":"n","thread":"t","trust":"root"}]"#).is_err()
        );
        assert!(parse_sources("[]").is_err());
    }

    #[test]
    fn receipt_is_stable_and_binds_both_message_and_chat() {
        assert_eq!(turn_id("chat", "id"), turn_id("chat", "id"));
        assert_ne!(turn_id("chat", "id"), turn_id("chat", "other"));
        assert_ne!(turn_id("chat", "id"), turn_id("other", "id"));
    }
}
