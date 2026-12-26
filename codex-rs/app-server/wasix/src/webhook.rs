//! Webhook wake turns, acked early and run in the background.
//!
//! The producer is acked (204) as soon as the delivery is durably
//! claimed and its payload persisted as a job; the turn itself runs in
//! a background task. A synchronous ack forced every turn under the
//! producer's delivery timeout: longer turns failed, redelivery
//! restarted them from scratch, and repeated failures got the
//! subscription auto-suspended, losing messages. The durable thread
//! remains the receipt; the persisted job lets a sweep replay a turn
//! whose worker died after the ack.
use crate::events;
use crate::mcp::Mcp;
use crate::millis;
use crate::model::Provider;
use crate::storage::Store;
use crate::thread::Thread;
use crate::webhook_control;
use crate::webhook_progress::Notice;
use crate::webhook_progress::Progress;
use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::DefaultBodyLimit;
use axum::http::HeaderMap;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::response::Response;
use axum::routing::post;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use codex_core::SampleLimit;
use codex_core::TurnEvent;
use codex_hooks::Hooks;
use codex_protocol::ThreadId;
use ring::hmac;
use serde_json::Map;
use serde_json::Value;
use serde_json::json;
use sha2::Digest;
use sha2::Sha256;
use std::env;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::sync::mpsc;
use uuid::Uuid;

const MAX_BODY: usize = 32 * 1024;
/// A claim whose heartbeat is older than this may be taken over by the
/// sweep (the prior worker is presumed dead). Live workers touch their
/// claim every `CLAIM_HEARTBEAT`, queued or running.
const CLAIM_STALE_AFTER: u64 = 150;
const CLAIM_HEARTBEAT: Duration = Duration::from_secs(30);
const TURN_ATTEMPTS: u32 = 3;
/// Catalog-open attempts on their own budget: a cold-start timeout or
/// transient 401 (token-refresh race) must not burn turn attempts and
/// silently lose an acked message (2026-12-19 incident; TLA+ model
/// CodexWebhook.tla, NoSilentLoss / EventuallyResponds).
const CATALOG_OPEN_ATTEMPTS: u32 = 6;
/// Total spawns past queue admission before a job is
/// dead-lettered. A worker that keeps dying mid-turn must not
/// replay the same job forever (poison-pill crash loop).
const MAX_JOB_SPAWNS: u32 = 4;
const SWEEP_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Clone)]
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
    topic_instructions: bool,
    operator_filter: Option<Map<String, Value>>,
    key: Arc<hmac::Key>,
    active: Arc<Mutex<()>>,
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

/// Short hash of the receipt for logs: correlates retries without
/// logging message text, sender data, or the raw receipt id.
fn receipt_hash(receipt: &str) -> String {
    let digest = Sha256::digest(receipt.as_bytes());
    digest[..6].iter().map(|b| format!("{b:02x}")).collect()
}

/// Duplicates are always acked (204): committed, in flight, or queued,
/// the durable claim plus persisted job make this receiver responsible
/// for the turn. The old in-flight 503 made the producer redeliver
/// long turns until it auto-suspended the subscription.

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
    topic_instructions: bool,
    operator_filter: Option<Map<String, Value>>,
}

fn parse_trust(value: Option<&str>) -> Result<bool> {
    match value {
        Some("operator") => Ok(true),
        Some("untrusted") | None => Ok(false),
        _ => anyhow::bail!("webhook trust must be operator or untrusted"),
    }
}

/// Operator filter: keys are ANDed; a scalar value must match exactly,
/// an array value matches any one of its entries (so several operator
/// identities, e.g. two IRC nicks, can share one route). Values must
/// be nonempty strings, numbers, or booleans; empty arrays, nulls,
/// objects, and nested arrays are rejected at config time rather than
/// silently never matching (or matching everything).
fn parse_operator_filter(value: &Value) -> Result<Option<Map<String, Value>>> {
    let scalar = |v: &Value| match v {
        Value::String(text) => !text.trim().is_empty(),
        Value::Number(_) | Value::Bool(_) => true,
        _ => false,
    };
    match value {
        Value::Null => Ok(None),
        Value::Object(map) if !map.is_empty() => {
            for value in map.values() {
                let valid = match value {
                    Value::Array(items) => !items.is_empty() && items.iter().all(&scalar),
                    other => scalar(other),
                };
                ensure!(
                    valid,
                    "webhook operatorFilter values must be nonempty scalars or nonempty arrays of scalars"
                );
            }
            Ok(Some(map.clone()))
        }
        _ => anyhow::bail!("webhook operatorFilter must be a nonempty object"),
    }
}

fn operator_filter_matches(filter: &Map<String, Value>, data: &Map<String, Value>) -> bool {
    filter.iter().all(|(key, value)| match value {
        Value::Array(items) => data.get(key).is_some_and(|actual| items.contains(actual)),
        _ => data.get(key) == Some(value),
    })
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
                topic_instructions: entry["topicInstructions"] == true,
                operator_filter: parse_operator_filter(&entry["operatorFilter"])?,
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
        topic_instructions: env::var("CODEX_EVENTS_WEBHOOK_TOPIC_INSTRUCTIONS").as_deref() == Ok("1"),
        operator_filter: match env::var("CODEX_EVENTS_WEBHOOK_OPERATOR_FILTER") {
            Ok(raw) => parse_operator_filter(
                &serde_json::from_str(&raw).context("invalid webhook operator filter")?,
            )?,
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
            key: Arc::new(hmac::Key::new(hmac::HMAC_SHA256, &decoded)),
            store: store.clone(),
            thread_id: ThreadId::from_string(&config.thread)?,
            name: config.name,
            source: config.source,
            filter: config.filter,
            dedupe_field: config.dedupe_field,
            enable_tools: config.enable_tools,
            trust_operator: config.trust_operator,
            topic_instructions: config.topic_instructions,
            operator_filter: config.operator_filter,
            hooks: hooks.clone(),
            provider: provider.clone(),
            active: Arc::new(Mutex::new(())),
        });
    }
    // Replay sweep: a job acked by a worker that then died (redeploy,
    // scale-down, crash) is picked up here once its claim goes stale.
    for receiver in &receivers {
        let receiver = receiver.clone();
        tokio::spawn(async move {
            loop {
                receiver.sweep().await;
                tokio::time::sleep(SWEEP_INTERVAL).await;
            }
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

#[derive(Debug, PartialEq, Eq)]
enum SweepDecision {
    Replay,
    Delete,
    DeadLetter,
}

/// Pure sweep decision, deterministically testable over crash
/// points: stopped/committed jobs are deleted, jobs spawned too
/// many times dead-letter, everything else may replay (the claim
/// still arbitrates liveness).
/// Final disposition of a finished spawn: success/stopped deletes the
/// job; final failure dead-letters it (payload retained, visible in
/// webhook-dead-letter-v1) instead of silently deleting an acked
/// message that never got a reply.
#[derive(Debug, PartialEq)]
enum Disposition<'a> {
    Delete,
    DeadLetter(&'a str),
}
fn disposition(outcome: &Option<Result<(), String>>) -> Disposition<'_> {
    match outcome {
        Some(Err(reason)) => Disposition::DeadLetter(reason),
        _ => Disposition::Delete,
    }
}

#[derive(Debug)]
struct SpawnLimit;

impl std::fmt::Display for SpawnLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "webhook spawn limit: {MAX_JOB_SPAWNS} admitted spawns exhausted")
    }
}

impl std::error::Error for SpawnLimit {}

fn limit_reason(limit: SampleLimit) -> &'static str {
    match limit {
        SampleLimit::Context => "context_full",
        SampleLimit::UsageLimitReached { .. } => "usage_limit_reached",
        SampleLimit::RateLimit { .. } => "rate_limit_exceeded",
        SampleLimit::Authorization => "model_authorization",
        SampleLimit::Overloaded => "model_overloaded",
        SampleLimit::Quota => "quota_exceeded",
        SampleLimit::ProviderRejected { .. } => "provider_rejected",
    }
}

fn retry_contention(error: &anyhow::Error) -> bool {
    !error.is::<crate::recovery::UncertainWebhook>()
        && (error.is::<crate::recovery::TurnBusy>()
            || error.is::<crate::recovery::ResumePending>()
            || error.is::<crate::storage::StaleThread>())
}

// A dead letter removes the job, not the journal. Check the latter even
// on an empty sweep. The DLQ establishes routing, never completion.
fn idle_block(
    store: &Store,
    thread: ThreadId,
    scope: &str,
    claim: bool,
) -> Result<Option<(String, Notice)>> {
    use crate::journal::Journal;
    use crate::journal::Phase;
    let mut journal = Journal::open(store, thread)?;
    let Some(entry) = journal.active() else {
        return Ok(None);
    };
    if !entry.admission_only
        || entry.phase != Phase::Blocked
        || entry.lease_until > chrono::Utc::now().timestamp()
    {
        return Ok(None);
    }
    let turn = entry.turn_id.clone();
    let job = match store.read_webhook_job(&turn)? {
        Some(job) => job,
        None => {
            let path = store.root().join("webhook-dead-letter-v1").join(&turn);
            if !path.try_exists()? { return Ok(None); }
            serde_json::from_slice(&crate::storage::read_record(&path, 128 * 1024)?)?
        }
    };
    if job["scope"] != scope || job["threadId"] != thread.to_string() {
        return Ok(None);
    }
    // Avoid loading a huge unchanged thread once a minute. A new receipt
    // requires at least one committed revision after the original claim.
    let next = entry.revision.checked_add(1).context("invalid revision")?;
    let advanced = store.root().join(thread.to_string()).join(next.to_string()).try_exists()?;
    if webhook_control::superseded(store, &turn)?
        || (advanced
            && store
                .load_receipts(thread)?
                .0
                .iter()
                .any(|r| r == turn.as_str()))
    {
        if claim { journal.clear()?; }
        return Ok(Some((turn, Notice::Reconciled)));
    }
    if job["failureReason"] == "uncertain_tool_outcome"
        && !webhook_control::stall_marker(store, &turn)?.try_exists()?
    {
        // A sender crash or failed IRC call must not consume the warning.
        // This claim expires independently of the original delivery.
        if claim && !store.claim_webhook(&format!("stall-{turn}"), millis() / 1000, CLAIM_STALE_AFTER)? {
            return Ok(None);
        }
        return Ok(Some((turn, Notice::Stalled)));
    }
    Ok(None)
}

fn retire_probe(store: &Store, thread: ThreadId, turn: &str) -> Result<bool> {
    let mut journal = crate::journal::Journal::open(store, thread)?;
    if let Some(entry) = journal.active()
        && (!entry.admission_only || entry.turn_id != turn
            || entry.phase != crate::journal::Phase::Blocked)
    {
        return Ok(false);
    }
    // Tombstone before clearing so a crash cannot make the job runnable.
    webhook_control::retire_ack(store, turn)?;
    if journal.active().is_some() {
        journal.clear()?;
    }
    Ok(true)
}

/// Retire an uncertain turn without replaying it (verified
/// tombstone + dead letter in `webhook_control`), then clear only
/// its own admission fence so queued compound follow-ups proceed.
/// On retirement failure the fence stays Blocked: queued follow-ups
/// park behind it and the sweep retries, instead of the parent job
/// becoming runnable again with no record of why.
fn retire_uncertain_job(
    store: &Store,
    thread: ThreadId,
    turn: &str,
    detail: Option<&str>,
    error: Option<&anyhow::Error>,
) {
    if let Err(error) = webhook_control::retire_uncertain_job(store, turn, detail, error) {
        eprintln!(
            "webhook uncertain retirement failed receipt={}: {error:#}",
            receipt_hash(turn)
        );
        return;
    }
    let _ = crate::recovery::clear_terminal_admission(store, thread, turn);
}

/// Spawn exhaustion happens before progress starts, including on sweep.
/// Use the retained dead letter and the same confirmed delivery protocol
/// as uncertain outcomes, without requiring a live execution journal.
fn pending_dead_letter_notice(
    store: &Store,
    thread: ThreadId,
    scope: &str,
    claim: bool,
) -> Result<Option<(String, Notice)>> {
    let root = store.root().join("webhook-dead-letter-v1");
    let Ok(entries) = std::fs::read_dir(&root) else {
        return Ok(None);
    };
    let mut turns: Vec<String> = entries
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| entry.file_name().into_string().ok())
        .collect();
    turns.sort();
    for turn in turns {
        // The fifth persisted slot means admission refused execution.
        // Check one slot, not all 64, before parsing retained records.
        let uncertain = webhook_control::uncertain(store, &turn);
        if !uncertain
            && !store.root().join("webhook-spawns-v1").join(&turn)
                .join((MAX_JOB_SPAWNS + 1).to_string()).is_dir()
        {
            continue;
        }
        if webhook_control::stall_marker(store, &turn)?.try_exists()? {
            continue;
        }
        let Ok(bytes) = crate::storage::read_record(&root.join(&turn), 128 * 1024) else {
            continue;
        };
        let Ok(job) = serde_json::from_slice::<Value>(&bytes) else {
            continue;
        };
        let notice = match job["failureReason"].as_str() {
            Some("uncertain_tool_outcome") if uncertain => Notice::UncertainPending,
            Some("spawn_limit") => Notice::SpawnLimit,
            _ => continue,
        };
        if job["scope"] != scope
            || job["threadId"] != thread.to_string()
        {
            continue;
        }
        if claim
            && !store.claim_webhook(&format!("stall-{turn}"), millis() / 1000, CLAIM_STALE_AFTER)?
        {
            continue;
        }
        return Ok(Some((turn, notice)));
    }
    Ok(None)
}

fn queued_delivery(store: &Store, turn: &str) -> Result<bool> {
    Ok(store.read_webhook_job(turn)?.is_some_and(|job| job["queuedBehind"].is_string()))
}

fn queued_for_recovery(store: &Store, thread: ThreadId, turn: &str) -> Result<bool> {
    let Some(job) = store.read_webhook_job(turn)? else {
        return Ok(false);
    };
    if !job["queuedBehind"].is_string() {
        return Ok(false);
    };
    let journal = crate::journal::Journal::open(store, thread)?;
    Ok(journal.active().is_some_and(|entry| {
        entry.turn_id != turn
            && (entry.phase == crate::journal::Phase::Blocked || entry.checkpointed)
    }))
}

/// Wait between `TurnBusy` retries: exponential from 500ms, capped
/// at 30s per wait. The total wait is deliberately uncapped — a
/// legit long turn may run ~30min and queued messages must not be
/// dead-lettered for waiting on it. (A Blocked journal entry is not
/// contention and never reaches this: it is terminal.)
fn busy_backoff(waits: u32) -> Duration {
    Duration::from_millis((500u64 << waits.min(6)).min(30_000))
}

fn sweep_decision(stopped: bool, committed: bool, spawns: u32) -> SweepDecision {
    if stopped || committed {
        SweepDecision::Delete
    } else if spawns > MAX_JOB_SPAWNS {
        SweepDecision::DeadLetter
    } else {
        SweepDecision::Replay
    }
}

// Topic metadata belongs only to the current turn. Remove it from the event
// even on disabled routes so it cannot become trusted sender text in history.
fn take_topic(
    source: &str,
    name: &str,
    filter: &Map<String, Value>,
    enabled: bool,
    event: &mut Value,
) -> Option<String> {
    if source != "weechat" || name != "message.created" {
        return None;
    }
    let data = event.get_mut("data")?.as_object_mut()?;
    let Value::String(text) = data.remove("topic_instructions")? else {
        return None;
    };
    let channel = filter.get("channel_id")?.as_str()?;
    if !enabled
        || !crate::webhook_progress::is_channel(channel)
        || data.get("channel_id")?.as_str()? != channel
        || text.len() > 2048
        || text.trim().is_empty()
        || text.chars().any(char::is_control)
    {
        return None;
    }
    Some(text)
}

// A stop received on any replica uses the shared journal, not that
// replica's task list. Never cancel other deliveries from this route.
fn stop_active_delivery(
    store: &Store,
    thread_id: ThreadId,
    scope: &str,
    delivery: &str,
) -> Result<()> {
    let thread = thread_id.to_string();
    let target = match crate::recovery::active_turn(store, thread_id)? {
        Some(id)
            if store.read_webhook_job(&id)?.is_some_and(|job| {
                job["scope"] == scope && job["threadId"] == thread.as_str() && job["trust"] == true
            }) =>
        {
            Some(id)
        }
        _ => None,
    };
    webhook_control::stop_delivery(store, delivery, target.as_deref(), &[])
}

impl Receiver {
    /// Per-sender trust split: with an operator filter, only matching
    /// senders get operator framing; others wake as untrusted. Without
    /// one, the source-wide trust setting applies to every event.
    /// Channel topic instructions never affect this: trust comes only
    /// from operator configuration, not from channel-controlled text.
    fn trust_for(&self, data: &Map<String, Value>) -> bool {
        match &self.operator_filter {
            Some(filter) => operator_filter_matches(filter, data),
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
        let scope = self.scope();
        if field(&event["timestamp"], 64).is_none() {
            return Some(StatusCode::BAD_REQUEST.into_response());
        }
        // Only operator configuration sets routing, tool selection and privileges.
        let turn = turn_id(&scope, receipt);
        let hash = receipt_hash(receipt);
        if self.controls_allowed(trust)
            && data.get("text").and_then(Value::as_str).is_some_and(webhook_control::is_stop)
        {
            let status = match stop_active_delivery(&self.store, self.thread_id, &scope, &turn) {
                Ok(()) => StatusCode::NO_CONTENT,
                Err(_) => StatusCode::SERVICE_UNAVAILABLE,
            };
            return Some(status.into_response());
        }
        if webhook_control::stopped(&self.store, &turn) {
            return Some(StatusCode::NO_CONTENT.into_response());
        }
        // Committed duplicate: the durable thread already holds this turn.
        match self.committed(&turn) {
            Ok(true) => {
                println!(
                    "webhook duplicate-committed source={} receipt={hash}",
                    self.source
                );
                return Some(StatusCode::NO_CONTENT.into_response());
            }
            Ok(false) => {}
            Err(_) => return Some(StatusCode::SERVICE_UNAVAILABLE.into_response()),
        }
        // Claim durably before acking: producer retries and concurrent
        // Edge replicas must not run a second turn (whose tool side
        // effects would precede the commit race). A duplicate that loses
        // the claim is still acked — the claim owner (or, if it dies,
        // the sweep) is responsible for the persisted job.
        match self
            .store
            .claim_webhook(&turn, millis() / 1000, CLAIM_STALE_AFTER)
        {
            Ok(true) => {}
            Ok(false) => {
                println!(
                    "webhook duplicate-acked source={} receipt={hash}",
                    self.source
                );
                return Some(StatusCode::NO_CONTENT.into_response());
            }
            Err(_) => return Some(StatusCode::SERVICE_UNAVAILABLE.into_response()),
        }
        // Persist the job before the ack: after 204 the producer will
        // not redeliver, so the payload must survive this instance.
        // Only deliveries accepted during a live turn are its queue.
        // Never infer consumption from IRC output: the receipt is authoritative.
        let queued_behind = match crate::recovery::active_turn(&self.store, self.thread_id) {
            Ok(owner) => owner.filter(|owner| owner != &turn),
            Err(_) => {
                self.store.release_webhook_claim(&turn);
                return Some(StatusCode::SERVICE_UNAVAILABLE.into_response());
            }
        };
        let job = json!({
            "queuedBehind": queued_behind,
            "scope": scope,
            "threadId": self.thread_id.to_string(),
            "trust": trust,
            "acceptedAt": millis(),
            "event": event,
        });
        if self
            .store
            .save_webhook_job(&turn, job.to_string().as_bytes())
            .is_err()
        {
            self.store.release_webhook_claim(&turn);
            println!(
                "webhook job-save-failed source={} receipt={hash}",
                self.source
            );
            return Some(StatusCode::SERVICE_UNAVAILABLE.into_response());
        }
        println!("webhook acked source={} receipt={hash}", self.source);
        self.spawn_turn(turn, event, trust, hash);
        Some(StatusCode::NO_CONTENT.into_response())
    }

    fn scope(&self) -> String {
        json!([self.source, self.name, self.filter]).to_string()
    }

    fn controls_allowed(&self, trust: bool) -> bool {
        trust && self.operator_filter.is_some()
            && Progress::for_route(&self.source, &self.name, &self.filter, "000000000000").is_some()
    }

    fn follow_ups(
        &self,
        parent: &str,
        consumed: &[String],
    ) -> Result<Vec<(String, codex_protocol::models::ResponseItem)>> {
        let capacity = 8usize.saturating_sub(consumed.len());
        if capacity == 0 {
            return Ok(Vec::new());
        }
        let Some(job) = self.store.read_webhook_job(parent)? else {
            return Ok(Vec::new());
        };
        let scope = self.scope();
        let thread = self.thread_id.to_string();
        let accepted = job["acceptedAt"].as_u64().unwrap_or(0);
        let receipts = self.store.load_receipts(self.thread_id)?.0;
        let mut pending: Vec<_> = self.store.webhook_jobs().into_iter().filter_map(|(id, bytes)| {
            if id == parent || consumed.contains(&id)
                || receipts.iter().any(|receipt| receipt == id.as_str())
                || webhook_control::stopped(&self.store, &id) {
                return None;
            }
            let job: Value = serde_json::from_slice(&bytes).ok()?;
            if job["scope"] != scope.as_str() || job["threadId"] != thread.as_str()
                || job["trust"] != true || job["acceptedAt"].as_u64().unwrap_or(0) < accepted {
                return None;
            }
            let mut event = job["event"].clone();
            take_topic(&self.source, &self.name, &self.filter, false, &mut event);
            let item = events::webhook_item(&self.source, &self.name, &event, true)?;
            Some((job["acceptedAt"].as_u64().unwrap_or(0), id, item))
        }).collect();
        pending.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        Ok(pending.into_iter().take(capacity).map(|(_, id, item)| (id, item)).collect())
    }

    async fn wait_for_stop(&self, turn: &str) {
        let mut tick = tokio::time::interval(Duration::from_millis(250));
        loop {
            tick.tick().await;
            if webhook_control::interrupted(&self.store, turn) {
                return;
            }
        }
    }

    /// Run one claimed job in the background, serialized per receiver
    /// (turns share one durable thread). Retries transient failures
    /// with backoff; the claim heartbeat keeps the sweep from taking
    /// over a live worker. Final failure dead-letters the job — the
    /// producer was already acked, so this is logged loudly rather
    /// than retried forever or silently deleted.
    fn spawn_turn(&self, turn: String, event: Value, trust: bool, hash: String) {
        let receiver = self.clone();
        tokio::spawn(async move {
            let heartbeat = {
                let store = receiver.store.clone();
                let http = receiver.provider.http.clone();
                let turn = turn.clone();
                tokio::spawn(async move {
                    // Edge terminates/scales down idle instances even with a
                    // background turn running (observed 2026-12-18: signal
                    // ~20s after ack). A periodic self-request, when the
                    // operator configures CODEX_KEEPALIVE_URL to this app's
                    // public health URL, counts as traffic and keeps the
                    // instance alive until the turn finishes. The persisted
                    // job + sweep remain the fallback if it dies anyway.
                    let keepalive = env::var("CODEX_KEEPALIVE_URL")
                        .ok()
                        .filter(|url| url.starts_with("https://"));
                    loop {
                        tokio::time::sleep(CLAIM_HEARTBEAT).await;
                        store.touch_webhook_claim(&turn, millis() / 1000);
                        if let Some(url) = &keepalive {
                            let _ = http.get(url).send().await;
                        }
                    }
                })
            };
            let _active = receiver.active.lock().await;
            if webhook_control::uncertain(&receiver.store, &turn) {
                // Tombstoned uncertain outcome: reconcile the durable
                // record, never run the tools again. The pending
                // notice scan owns telling the channel.
                heartbeat.abort();
                retire_uncertain_job(&receiver.store, receiver.thread_id, &turn, None, None);
                receiver.store.release_webhook_claim(&turn);
                return;
            }
            if receiver.committed(&turn).unwrap_or(false) {
                heartbeat.abort();
                receiver.store.delete_webhook_job(&turn);
                receiver.store.release_webhook_claim(&turn);
                return;
            }
            // Do not spend the crash-loop budget while serialized behind
            // another worker. Reconcile expired owners before checking for
            // a blocked parent. The sweep picks parked jobs up after cancel.
            let admission =
                crate::recovery::precheck_admission(&receiver.store, receiver.thread_id, &turn);
            if admission
                .as_ref()
                .is_err_and(|e| e.is::<crate::recovery::TurnBusy>())
                || queued_for_recovery(&receiver.store, receiver.thread_id, &turn).unwrap_or(false)
            {
                heartbeat.abort();
                receiver.store.release_webhook_claim(&turn);
                return;
            }
            let mut counted = false;
            let controls = receiver.controls_allowed(trust);
            let mut failure_reason = "turn_failed";
            let mut retired_limit = None;
            let mut terminal_error = None;
            let mut progress = None;
            let mut attempt = 0;
            let mut busy_waits = 0;
            let outcome = loop {
                attempt += 1;
                println!("webhook stage=run source={} receipt={hash} attempt={attempt}", receiver.source);
                // The delivery was already acknowledged; do not impose a turn deadline here.
                let result = if controls {
                    if webhook_control::stopped(&receiver.store, &turn) {
                        break None;
                    }
                    tokio::select! {
                        biased;
                        result = receiver.run(&turn, event.clone(), trust, &hash, &mut progress, &mut counted) => result,
                        () = receiver.wait_for_stop(&turn) => break None,
                    }
                } else {
                    receiver
                        .run(
                            &turn,
                            event.clone(),
                            trust,
                            &hash,
                            &mut progress,
                            &mut counted,
                        )
                        .await
                };
                if let Err(error) = &result {
                    if error.is::<SpawnLimit>() {
                        failure_reason = "spawn_limit";
                        break Some(Err(format!("{error:#}")));
                    }
                    if !error.is::<crate::recovery::UncertainWebhook>()
                        && let Some(limit) = error.downcast_ref::<SampleLimit>()
                    {
                        failure_reason = limit_reason(*limit);
                        retired_limit = Some(*limit);
                        break Some(Err(format!("{error:#}")));
                    }
                }
                if result.as_ref().err().is_some_and(retry_contention) {
                    // A checkpointed turn that failed and will resume is
                    // not contention: log why, or the next dead letter
                    // is undiagnosable (2026-12-25, issue #134).
                    if let Err(error) = &result
                        && error.is::<crate::recovery::ResumePending>()
                    {
                        println!(
                            "webhook resume-pending source={} receipt={hash} error={error:#}",
                            receiver.source
                        );
                    }
                    // Contention is not an execution failure. Keep the durable
                    // delivery claimed while waiting, without burning retries.
                    // The admission pre-check in run() keeps these retries
                    // from reopening the MCP catalog each time.
                    attempt -= 1;
                    let wait = tokio::time::sleep(busy_backoff(busy_waits));
                    busy_waits += 1;
                    if controls {
                        tokio::select! {
                            () = wait => {},
                            () = receiver.wait_for_stop(&turn) => break None,
                        }
                    } else {
                        wait.await;
                    }
                    continue;
                }
                if result.as_ref().err().is_some_and(|e| e.is::<crate::recovery::BlockedTurn>()) {
                    // The parent can block after the initial check (including
                    // during busy backoff), or be cancelled before we handle
                    // the error. Use durable queue membership, not another
                    // snapshot of the current owner. The sweep retries it.
                    if queued_delivery(&receiver.store, &turn).unwrap_or(true)
                    {
                        heartbeat.abort();
                        receiver.store.release_webhook_claim(&turn);
                        return;
                    }
                    failure_reason = "blocked_admission";
                    // A Blocked journal entry never clears by waiting.
                    // Terminal: disposition dead-letters the job (never
                    // silently deletes it) instead of retrying forever.
                    break Some(Err(
                        "blocked: an earlier turn needs recovery cancel \
                         (thread/recovery/cancel); message dead-lettered"
                        .into()));
                }
                if result.as_ref().is_err_and(|e| e.is::<crate::recovery::UncertainWebhook>()) {
                    failure_reason = "uncertain_tool_outcome";
                    terminal_error = result.err();
                    break Some(Err(format!("{:#}", terminal_error.as_ref().unwrap())));
                }
                if result.is_err() && webhook_control::stopped(&receiver.store, &turn) {
                    break None;
                }
                match result {
                    Ok(()) => break Some(Ok(())),
                    Err(error) if attempt < TURN_ATTEMPTS => {
                        println!(
                            "webhook turn-retry source={} receipt={hash} attempt={attempt} error={error:#}",
                            receiver.source
                        );
                    }
                    Err(error) => {
                        let detail = format!("{error:#}");
                        terminal_error = Some(error);
                        break Some(Err(detail));
                    }
                }
                let backoff = tokio::time::sleep(Duration::from_secs(30 * attempt as u64));
                if controls {
                    tokio::select! {
                        () = backoff => {},
                        () = receiver.wait_for_stop(&turn) => break None,
                    }
                } else {
                    backoff.await;
                }
            };
            heartbeat.abort();
            let outcome = if !matches!(outcome, Some(Ok(()))) && receiver.committed(&turn).unwrap_or(false) {
                Some(Ok(()))
            } else {
                outcome
            };
            match disposition(&outcome) {
                // Sample limits are retired under the admission fence in run.
                Disposition::DeadLetter(_) if retired_limit.is_some() => {}
                Disposition::DeadLetter(detail) => {
                    println!(
                        "webhook dead-letter source={} receipt={hash} reason={failure_reason}",
                        receiver.source
                    );
                    if failure_reason == "uncertain_tool_outcome" {
                        // Tombstone before dead letter and fence clear
                        // (2026-12-23, issue #134): no crash, redelivery
                        // or sweep can replay the uncertain tools, and
                        // queued compound follow-ups are not wedged
                        // behind this turn's admission fence. Claim the
                        // pending notice so the sweep does not repeat
                        // the immediate Blocked notice below; if that
                        // delivery is never confirmed, the claim goes
                        // stale and the pending scan sends it instead.
                        let _ = receiver.store.claim_webhook(
                            &format!("stall-{turn}"),
                            millis() / 1000,
                            CLAIM_STALE_AFTER,
                        );
                        retire_uncertain_job(
                            &receiver.store,
                            receiver.thread_id,
                            &turn,
                            Some(detail),
                            terminal_error.as_ref(),
                        );
                    } else {
                        receiver.store.dead_letter_with_diagnostics(
                            &turn,
                            failure_reason,
                            Some(detail),
                            terminal_error.as_ref(),
                        );
                    }
                }
                Disposition::Delete => {
                    let _ = crate::recovery::clear_own_admission(
                        &receiver.store,
                        receiver.thread_id,
                        &turn,
                    );
                    receiver.store.delete_webhook_job(&turn);
                    receiver.store.release_webhook_claim(&turn);
                }
            }
            if let Some(progress) = progress {
                let notice = match &outcome {
                    Some(Ok(())) => Notice::Completed,
                    Some(Err(_)) if failure_reason == "context_full" => Notice::ContextFull,
                    Some(Err(_))
                        if matches!(
                            failure_reason,
                            "blocked_admission" | "uncertain_tool_outcome"
                        ) =>
                    {
                        Notice::Blocked
                    }
                    Some(Err(_)) => retired_limit.map(Notice::Limit).unwrap_or(Notice::Failed),
                    None => Notice::Stopped,
                };
                let _ = progress.send(notice);
            }
            match outcome {
                Some(Ok(())) => println!(
                    "webhook turn-completed source={} receipt={hash}",
                    receiver.source
                ),
                Some(Err(error)) => println!(
                    "webhook turn-failed source={} receipt={hash} error={error}",
                    receiver.source
                ),
                None => println!(
                    "webhook turn-stopped source={} receipt={hash}",
                    receiver.source
                ),
            }
        });
    }

    async fn check_idle_block(&self) -> Result<()> {
        let scope = self.scope();
        // Journal-driven stall first; then a retained dead letter
        // whose fence already cleared but whose notice was never
        // confirmed. Either way the notice is pending until the IRC
        // tool confirms delivery.
        let pending = |claim: bool| -> Result<Option<(String, Notice)>> {
            if let Some(found) = idle_block(&self.store, self.thread_id, &scope, claim)? {
                return Ok(Some(found));
            }
            pending_dead_letter_notice(&self.store, self.thread_id, &scope, claim)
        };
        let Some((turn, _)) = pending(false)? else {
            return Ok(());
        };
        let hash = receipt_hash(&turn);
        if Progress::for_route(&self.source, &self.name, &self.filter, &hash).is_none() {
            return Ok(());
        }
        let mcp = tokio::time::timeout(
            Duration::from_secs(10),
            Mcp::open(self.provider.http.clone()),
        )
        .await
        .context("idle recovery catalog timeout")??;
        // Discovery can race another replica. Re-evaluate the evidence
        // and use atomic publication to elect a single sender.
        if let Some((owner, notice)) = pending(true)?
            && let Some(route) = Progress::for_route(
                &self.source,
                &self.name,
                &self.filter,
                &receipt_hash(&owner),
            )
        {
            if matches!(notice, Notice::Stalled | Notice::UncertainPending | Notice::SpawnLimit) {
                let store = self.store.clone();
                route
                    .run_confirmed(mcp.progress_clone(), notice, move || {
                        if let Err(error) = webhook_control::confirm_stall(&store, &owner) {
                            eprintln!("webhook stall confirmation failed: {error:#}");
                        }
                    })
                    .await;
            } else {
                route.run_once(mcp.progress_clone(), notice).await;
            }
        }
        Ok(())
    }

    /// Replay persisted jobs for this source whose claim has gone stale
    /// (worker died after acking) or was never claimed. Jobs belonging
    /// to another source, already committed, or actively claimed are
    /// left alone; the claim arbitrates between replicas and sweeps.
    async fn sweep(&self) {
        if let Err(error) = self.check_idle_block().await {
            eprintln!("webhook idle recovery check failed: {error:#}");
        }
        // Prefer acceptance order within this sweep. Cross-replica claims
        // and live deliveries can still race; this is not a global FIFO.
        let mut jobs: Vec<_> = self.store.webhook_jobs().into_iter().filter_map(|(turn, bytes)| {
            let job = serde_json::from_slice::<Value>(&bytes).ok()?;
            Some((job["acceptedAt"].as_u64().unwrap_or_default(), turn, job))
        }).collect();
        jobs.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
        // One receipts load for the whole sweep, not one full record
        // scan per job (eight scans of a 103 MB thread, concurrent
        // with the head turn's own load, OOM-aborted the instance
        // 2026-12-26). Receipts are also cached per revision in the
        // store; this keeps the sweep correct even on a cold cache.
        let receipts = self
            .store
            .load_receipts(self.thread_id)
            .map(|(receipts, _)| receipts)
            .unwrap_or_default();
        for (_, turn, job) in jobs {
            if job["scope"] != self.scope().as_str() {
                continue;
            }
            if webhook_control::uncertain(&self.store, &turn) {
                // Crash between tombstone and dead letter, or a job
                // recreated by redelivery: reconcile, never replay.
                retire_uncertain_job(&self.store, self.thread_id, &turn, None, None);
                continue;
            }
            match sweep_decision(
                webhook_control::stopped(&self.store, &turn),
                receipts.iter().any(|r| r == turn.as_str()),
                if crate::recovery::has_terminal_checkpoint(&self.store, self.thread_id, &turn) {
                    0
                } else {
                    self.store.webhook_spawn_count(&turn)
                },
            ) {
                SweepDecision::Delete => {
                    self.store.delete_webhook_job(&turn);
                    continue;
                }
                SweepDecision::DeadLetter => {
                    println!("webhook dead-letter source={} receipt={}", self.source, receipt_hash(&turn));
                    self.store.dead_letter_webhook_job(&turn, "spawn_limit", None);
                    continue;
                }
                SweepDecision::Replay => {}
            }
            match self
                .store
                .claim_webhook(&turn, millis() / 1000, CLAIM_STALE_AFTER)
            {
                Ok(true) => {
                    let trust = job["trust"] == true;
                    let hash = receipt_hash(&turn);
                    println!("webhook sweep-replay source={} receipt={hash}", self.source);
                    self.spawn_turn(turn, job["event"].clone(), trust, hash);
                    // Spawn at most one replay per sweep. Turns are
                    // serialized on the active lock anyway; spawning
                    // the whole queue at once only stacked heartbeat
                    // tasks and concurrent thread loads behind the
                    // head turn. Remaining jobs stay persisted and
                    // claimed-or-stale for the next sweep, in
                    // acceptance order.
                    return;
                }
                Ok(false) => {}
                Err(_) => {}
            }
        }
    }

    fn committed(&self, turn: &str) -> Result<bool> {
        Ok(self
            .store
            .load_receipts(self.thread_id)?
            .0
            .iter()
            .any(|t| t == turn))
    }

    async fn run(
        &self,
        id: &str,
        mut input: Value,
        trust_operator: bool,
        hash: &str,
        progress: &mut Option<tokio::sync::oneshot::Sender<Notice>>,
        counted: &mut bool,
    ) -> Result<()> {
        if self.committed(id)? {
            return Ok(());
        }
        // Admission pre-check before opening the thread or catalog:
        // waiting on a live turn (TurnBusy) must not reopen the MCP
        // catalog on every retry. A Blocked entry falls through so
        // start_ordinary below can dead-letter with one notice.
        crate::recovery::precheck_admission(&self.store, self.thread_id, id)?;
        // Muse: open first so the turn uses the thread's effective
        // model (committed selection plus pending settings overlay).
        let (mut thread, _) = Thread::open(
            true,
            &json!({"threadId":self.thread_id,"excludeTurns":true}),
            Some(&self.store),
            &self.provider,
            self.hooks.clone(),
        )
        .await?;
        let provider = self.provider.for_turn()?;
        let model = provider.client_for(thread.effective_model()).await?;
        // Recheck after opening so a replica that loaded the thread after a
        // competing commit cannot append the same receipt at the next revision.
        if self.committed(id)? {
            return Ok(());
        }
        thread.check_writable()?;
        thread.core.set_trusted_events(trust_operator);
        if let Some(topic) = take_topic(
            &self.source,
            &self.name,
            &self.filter,
            self.topic_instructions,
            &mut input,
        ) {
            thread.core.append_channel_instructions(&topic);
        }
        let item = events::webhook_item(&self.source, &self.name, &input, trust_operator)
            .context("invalid webhook event")?;
        let started = chrono::Utc::now().timestamp();
        // Open the catalog once and share it with progress notices;
        // a second concurrent open collided with the turn (aborts).
        // enable_tools gates whether the model sees it at all.
        let mut progress_route = if progress.is_none() {
            Progress::for_route(&self.source, &self.name, &self.filter, hash)
        } else { None };
        println!("webhook stage=mcp-open source={} receipt={hash}", self.source);
        let shared = if self.enable_tools || progress_route.is_some() {
            // Retry catalog open with backoff on its own budget; each
            // open re-runs OAuth discovery/token fetch, so a transient
            // 401 refresh race or one slow server recovers here instead
            // of failing the whole turn.
            let mut catalog_attempt = 0;
            loop {
                catalog_attempt += 1;
                match Mcp::open(self.provider.http.clone()).await {
                    Ok(mcp) => break mcp,
                    Err(error) if catalog_attempt < CATALOG_OPEN_ATTEMPTS => {
                        println!(
                            "webhook catalog-open-retry source={} receipt={hash} attempt={catalog_attempt} error={error:#}",
                            self.source
                        );
                        tokio::time::sleep(Duration::from_secs(5 * catalog_attempt as u64)).await;
                    }
                    Err(error) => return Err(error),
                }
            }
        } else {
            Mcp::empty()
        };
        // Never retry an uncertain exec. A later answer can retire a
        // standalone probe even when admission would reject its own journal.
        if self.controls_allowed(trust_operator)
            && progress_route.is_some()
            && let Some(n) = input["data"]["text"].as_str().and_then(crate::webhook_ack::probe)
            && let Some(job) = self.store.read_webhook_job(id)?
            && job["scope"] == self.scope()
            && crate::webhook_ack::answered(
                &job,
                &receipt_hash(&self.scope()),
                n,
                &self.store.load(self.thread_id)?.turns,
            )
            && retire_probe(&self.store, self.thread_id, id)?
        {
            if let Some(route) = progress_route.take() {
                route.run_once(shared.progress_clone(), Notice::Superseded).await;
            }
            return Ok(());
        }
        let mut remote = if self.enable_tools { shared.clone() } else { Mcp::empty() };
        remote.set_reasoning(crate::reasoning::Reasoning::new(thread.effort, started)?);
        // Same local tool set as interactive/background turns (run_js,
        // Code Mode exec, agents, extensions, QuickJS pipe when opted
        // in); enable_tools only gates the remote MCP inventory. Passing
        // raw Mcp here left webhook turns with no QuickJS at all.
        let mut execution = crate::recovery::Execution::new(thread.effort, started)?;
        if let Err(error) = execution.start_checkpointed(
            &thread,
            &provider,
            id,
            started,
            &self.scope(),
            trust_operator,
        ) {
            if (error.is::<crate::recovery::BlockedTurn>()
                || error.is::<crate::recovery::UncertainWebhook>())
                && let Some(route) = progress_route.take()
            {
                // One blocked notice on the already-open shared
                // catalog, without Started and without setting
                // *progress (which would also emit Failed). The
                // error is terminal in spawn_turn: dead-letter.
                // Confirmed delivery suppresses the pending notice.
                let store = self.store.clone();
                let turn = id.to_owned();
                route
                    .run_confirmed(shared.progress_clone(), Notice::Blocked, move || {
                        if let Err(error) = webhook_control::confirm_stall(&store, &turn) {
                            eprintln!("webhook blocked confirmation failed: {error:#}");
                        }
                    })
                    .await;
            }
            return Err(error);
        }
        // A waiter may have opened the catalog before another replica
        // consumed or retired this receipt. Re-check under our own fence.
        if webhook_control::stopped(&self.store, id) || self.committed(id)? {
            return execution.finish();
        }
        if let Some(terminal) = execution.terminal() {
            // Commit-only resume: no model sample and no tool dispatch.
            if let Some(cells) = execution.cells() {
                thread.restore_code_mode(cells)?;
            }
            thread.effort = terminal.effort;
            thread.model = Some(terminal.model.clone());
            let progress = execution.progress().context("missing terminal progress")?;
            let staged = thread
                .core
                .restore_event_staged(id, item, progress, terminal.answer)?;
            let result = async {
                execution.before_commit(&thread)?;
                thread.commit(staged, &terminal.completed).await?;
                execution.finish()
            }
            .await;
            return match result {
                Err(error) if !self.committed(id).unwrap_or(false) => {
                    Err(error.context(crate::recovery::ResumePending))
                }
                result => result,
            };
        }
        if let Some(cells) = execution.cells() {
            thread.restore_code_mode(cells)?;
        }
        // Only charge an admitted execution, once across transient retries.
        if !*counted {
            let spawns = self.store.record_webhook_spawn(id)?;
            ensure!(spawns <= MAX_JOB_SPAWNS, SpawnLimit);
            *counted = true;
        }
        // Coalesce reconnects rather than blocking inference on IRC delivery.
        let (retry_tx, retry_rx) = mpsc::channel(1);
        if let Some(progress_route) = progress_route {
            let (done, terminal) = tokio::sync::oneshot::channel();
            let store = self.store.clone();
            let turn = id.to_owned();
            tokio::spawn(progress_route.run(
                shared.progress_clone(),
                terminal,
                retry_rx,
                move || {
                    if let Err(error) = webhook_control::confirm_stall(&store, &turn) {
                        eprintln!("webhook blocked confirmation failed: {error:#}");
                    }
                },
            ));
            *progress = Some(done);
        }
        let (tx, mut rx) = mpsc::channel(16);
        // On a failed stage the TurnProgress and its receipt list are
        // dropped. Keep exactly the deliveries handed into this model turn,
        // not every job that happened to queue behind it.
        let mut consumed_follow_ups = execution
            .progress()
            .map(|p| p.event_receipts())
            .unwrap_or_default();
        let seed_items = execution.progress().map(|p| p.public).unwrap_or_default();
        let (staged, items) = {
            let mut tools = crate::tools::Tools::new(
                &remote,
                &provider,
                &thread,
                &model.model,
                &mut execution,
            )?;
            if self.controls_allowed(trust_operator) {
                tools.set_follow_ups(|consumed| {
                    let batch = self.follow_ups(id, consumed)?;
                    consumed_follow_ups.extend(batch.iter().map(|(turn, _)| turn.clone()));
                    Ok(batch)
                });
            }
            let run = thread.core.stage_event(id, &model, &mut tools, item, tx);
            let collect = async {
                let mut items = seed_items;
                while let Some(evt) = rx.recv().await {
                    match evt {
                        TurnEvent::Completed(item) => items.push(item),
                        TurnEvent::Reconnecting(_) => {
                            let _ = retry_tx.try_send(());
                        }
                        TurnEvent::Checkpoint(ack) => {
                            let _ = ack.send(items.clone());
                        }
                        _ => {}
                    }
                }
                items
            };
            tokio::join!(run, collect)
        };
        let staged = match staged {
            Err(error) if error.is::<SampleLimit>() => {
                // Retire the durable job before releasing the fence. Never
                // retry completed tools, even if journal cleanup fails.
                let limit = error.downcast_ref::<SampleLimit>().context("missing sample limit")?;
                let retire = || -> Result<()> {
                    execution.before_commit(&thread)?;
                    let reason = limit_reason(*limit);
                    for child in &consumed_follow_ups {
                        webhook_control::retire_limited(
                            &self.store, child, reason,
                            &format!("consumed by {id} before {reason}; verify effects before resending"),
                        )?;
                    }
                    webhook_control::retire_limited(
                        &self.store,
                        id,
                        reason,
                        &format!("{error:#}"),
                    )?;
                    execution.finish()
                };
                if let Err(cause) = retire() {
                    // Fail closed: a partially published batch may have
                    // external effects. Never clear the lease on that path.
                    return Err(execution.uncertain(error.context(cause)));
                }
                return Err(error);
            }
            Err(error) if execution.checkpoint_safe() => {
                // Recorded tools will not replay; resume from the
                // inference-boundary checkpoint on the next attempt.
                return Err(error.context(crate::recovery::ResumePending));
            }
            Err(error) if execution.ordinary_effects_started() => {
                println!(
                    "webhook post-tool failure source={} receipt={hash} error={error:#}",
                    self.source
                );
                // The outcome is known to this process: the job
                // dead-letters with a notice below. Clear the journal
                // so a completed/replied turn cannot park the thread
                // and dead-letter the next message blocked_admission.
                // Only a process death mid-tools leaves a Blocked
                // journal, which admission auto-reconciles.
                let error = execution.uncertain(error);
                if let Err(cleanup) = execution.finish() {
                    return Err(error.context(cleanup));
                }
                return Err(error);
            }
            result => result?,
        };
        let completed = json!({
            "id":id,"items":items,"status":"completed",
            "webhookScope": receipt_hash(&self.scope()),
            "webhookFollowUpReceipts": &staged.event_receipts,
            "startedAt":started,"completedAt":millis()/1000
        });
        ensure!(
            !webhook_control::stopped(&self.store, id),
            "webhook turn stopped"
        );
        if let Err(error) = execution.record_terminal(
            staged.progress.clone(),
            crate::recovery::Terminal {
                completed: completed.clone(),
                answer: staged.answer().to_owned(),
                model: model.model.clone(),
                effort: thread.effort,
            },
        ) {
            eprintln!("webhook terminal checkpoint failed receipt={hash}: {error:#}");
        }
        let result = async {
            execution.before_commit(&thread)?;
            thread.commit(staged, &completed).await?;
            execution.finish()
        }.await;
        match result {
            Err(error) if execution.terminal().is_some() => {
                Err(error.context(crate::recovery::ResumePending))
            }
            Err(error) if execution.ordinary_effects_started() => {
                // As above: known outcome, dead-letter + notice, but
                // never park the thread behind this turn's journal.
                let error = execution.uncertain(error);
                match execution.finish() {
                    Ok(()) => Err(error),
                    Err(cleanup) => Err(error.context(cleanup)),
                }
            }
            result => result,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn busy_backoff_doubles_to_a_30s_cap_without_capping_total_wait() {
        let waits: Vec<u64> = (0..9).map(|n| busy_backoff(n).as_millis() as u64).collect();
        assert_eq!(
            waits,
            [500, 1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000, 30_000]
        );
        // Arbitrarily many waits stay capped per-wait, never overflow.
        assert_eq!(busy_backoff(u32::MAX), Duration::from_secs(30));
    }

    #[test]
    fn final_failure_dead_letters_never_silently_deletes() {
        // TLA+ NoSilentLoss: acked + final failure => dead-letter.
        assert_eq!(disposition(&Some(Err("401".into()))), Disposition::DeadLetter("401"));
        assert_eq!(disposition(&Some(Ok(()))), Disposition::Delete);
        assert_eq!(disposition(&None), Disposition::Delete);
    }

    #[test]
    fn stale_is_contention_only_before_uncertain_effects() {
        let stale = anyhow::Error::new(crate::storage::StaleThread);
        assert!(retry_contention(&stale));
        assert!(!retry_contention(&stale.context(crate::recovery::UncertainWebhook)));
    }

    #[test]
    fn sample_limits_are_distinct_from_untrusted_tool_text() {
        for (limit, reason) in [
            (SampleLimit::Context, "context_full"),
            (
                SampleLimit::UsageLimitReached { resets_at: None },
                "usage_limit_reached",
            ),
            (
                SampleLimit::RateLimit { retry_at: None },
                "rate_limit_exceeded",
            ),
        ] {
            let error = anyhow::Error::new(limit).context("sampling");
            assert_eq!(error.downcast_ref::<SampleLimit>().copied().map(limit_reason), Some(reason));
            assert!(!anyhow::anyhow!("{}", limit).is::<SampleLimit>());
        }
    }

    #[test]
    fn empty_sweep_warns_without_proof_and_clears_only_after_receipt() -> Result<()> {
        use crate::journal::Entry;
        use crate::journal::Journal;
        use crate::journal::Phase;
        use crate::storage::tests::completed;
        use crate::storage::tests::messages;
        use crate::storage::tests::with_store;
        with_store(|store, id| {
            store.create(id)?;
            let turn = turn_id("irc", "status");
            let job = json!({"scope":"irc","threadId":id.to_string(),"queuedBehind":null});
            store.save_webhook_job(&turn, job.to_string().as_bytes())?;
            Journal::open(store, id)?.write(
                Entry {
                    admission_only: true,
                    checkpointed: false,
                    turn_id: turn.clone(),
                    revision: 0,
                    phase: Phase::Blocked,
                    lease_until: 0,
                    attempts: 0,
                },
                Some(br#"{"lastTool":"exec"}"#),
            )?;
            store.dead_letter_webhook_job(&turn, "uncertain_tool_outcome", None);
            assert!(store.read_webhook_job(&turn)?.is_none());
            assert!(idle_block(store, id, "other", true)?.is_none());
            assert!(matches!(idle_block(store, id, "irc", true)?, Some((_, Notice::Stalled))));
            assert!(Journal::open(store, id)?.active().is_some());
            assert!(idle_block(store, id, "irc", true)?.is_none());
            // A failed attempt leaves no permanent marker. Simulate
            // claim expiry without sleeping through the takeover window.
            assert!(!webhook_control::stall_marker(store, &turn)?.try_exists()?);
            let claim = format!("stall-{turn}");
            store.release_webhook_claim(&claim);
            assert!(store.claim_webhook(&claim, 0, CLAIM_STALE_AFTER)?);
            assert!(matches!(idle_block(store, id, "irc", true)?, Some((_, Notice::Stalled))));
            webhook_control::confirm_stall(store, &turn)?;
            store.release_webhook_claim(&claim);
            assert!(idle_block(store, id, "irc", true)?.is_none());
            let mut answer = completed(1);
            answer["webhookFollowUpReceipts"] = json!([turn]);
            store.append(id, 0, &messages()?, &answer)?;
            assert!(matches!(idle_block(store, id, "irc", true)?, Some((_, Notice::Reconciled))));
            assert!(Journal::open(store, id)?.active().is_none());
            assert!(idle_block(store, id, "irc", true)?.is_none());
            Ok(())
        })
    }

    #[test]
    fn idle_sweep_preserves_live_and_persistent_blocks() -> Result<()> {
        use crate::journal::Entry;
        use crate::journal::Journal;
        use crate::journal::Phase;
        for (admission_only, lease_until) in [(false, 0), (true, i64::MAX)] {
            crate::storage::tests::with_store(|store, id| {
                store.create(id)?;
                let turn = turn_id("irc", "protected");
                let job = json!({"scope":"irc","threadId":id.to_string()});
                store.save_webhook_job(&turn, job.to_string().as_bytes())?;
                Journal::open(store, id)?.write(
                    Entry {
                        admission_only,
                        checkpointed: false,
                        turn_id: turn.clone(),
                        revision: 0,
                        phase: Phase::Blocked,
                        lease_until,
                        attempts: 0,
                    },
                    Some(b"{}"),
                )?;
                webhook_control::retire_ack(store, &turn)?;
                assert!(idle_block(store, id, "irc", true)?.is_none());
                assert!(Journal::open(store, id)?.active().is_some());
                Ok(())
            })?;
        }
        Ok(())
    }

    #[test]
    fn stale_probe_retires_own_uncertain_exec_without_replay() -> Result<()> {
        use crate::journal::Entry;
        use crate::journal::Journal;
        use crate::journal::Phase;
        crate::storage::tests::with_store(|store, id| {
            store.create(id)?;
            let turn = turn_id("irc", "probe");
            store.save_webhook_job(&turn, br#"{"queuedBehind":"parent"}"#)?;
            Journal::open(store, id)?.write(
                Entry {
                    admission_only: true,
                    checkpointed: false,
                    turn_id: turn.clone(),
                    revision: 0,
                    phase: Phase::Tools,
                    lease_until: chrono::Utc::now().timestamp() - 10800,
                    attempts: 0,
                },
                Some(br#"{"lastTool":"exec"}"#),
            )?;
            crate::recovery::precheck_admission(store, id, &turn)?;
            assert_eq!(Journal::open(store, id)?.active().unwrap().phase, Phase::Blocked);
            assert!(retire_probe(store, id, &turn)?);
            assert!(webhook_control::stopped(store, &turn));
            assert!(!webhook_control::interrupted(store, &turn));
            assert!(Journal::open(store, id)?.active().is_none());
            crate::recovery::precheck_admission(store, id, "next")
        })
    }

    #[test]
    fn uncertain_tombstone_retires_without_replay_or_wedging_compound() -> Result<()> {
        use crate::journal::Entry;
        use crate::journal::Journal;
        use crate::journal::Phase;
        crate::storage::tests::with_store(|store, id| {
            store.create(id)?;
            let turn = turn_id("irc", "compound-parent");
            let child = turn_id("irc", "compound-child");
            let job = json!({"scope":"irc","threadId":id.to_string(),"queuedBehind":null});
            store.save_webhook_job(&turn, job.to_string().as_bytes())?;
            let child_job = json!({"scope":"irc","threadId":id.to_string(),"queuedBehind":turn});
            store.save_webhook_job(&child, child_job.to_string().as_bytes())?;
            Journal::open(store, id)?.write(
                Entry {
                    admission_only: true,
                    checkpointed: false,
                    turn_id: turn.clone(),
                    revision: 0,
                    phase: Phase::Blocked,
                    lease_until: 0,
                    attempts: 0,
                },
                Some(br#"{"lastTool":"exec"}"#),
            )?;
            // Crash after tombstone, before dead letter: retire again.
            webhook_control::retire_uncertain(store, &turn)?;
            assert!(webhook_control::stopped(store, &turn));
            assert!(!webhook_control::interrupted(store, &turn));
            retire_uncertain_job(store, id, &turn, Some("uncertain"), None);
            assert!(store.has_webhook_dead_letter(&turn));
            assert!(store.read_webhook_job(&turn)?.is_none());
            assert!(Journal::open(store, id)?.active().is_none());
            // Compound follow-up is neither deleted nor wedged.
            assert!(store.read_webhook_job(&child)?.is_some());
            assert!(!queued_for_recovery(store, id, &child)?);
            crate::recovery::precheck_admission(store, id, &child)?;
            // Redelivered job beside the dead letter: deleted, not
            // dead-lettered twice (immutable record) or replayed.
            store.save_webhook_job(&turn, job.to_string().as_bytes())?;
            retire_uncertain_job(store, id, &turn, None, None);
            assert!(store.read_webhook_job(&turn)?.is_none());
            assert!(store.has_webhook_dead_letter(&turn));
            Ok(())
        })
    }

    #[test]
    fn child_precheck_retires_blocked_parent_before_clearing() -> Result<()> {
        use crate::journal::Entry;
        use crate::journal::Journal;
        use crate::journal::Phase;
        crate::storage::tests::with_store(|store, id| {
            store.create(id)?;
            let parent = turn_id("irc", "foreign-parent");
            let child = turn_id("irc", "foreign-child");
            let job = json!({"scope":"irc","threadId":id.to_string(),"queuedBehind":null});
            store.save_webhook_job(&parent, job.to_string().as_bytes())?;
            let child_job = json!({"scope":"irc","threadId":id.to_string(),"queuedBehind":parent});
            store.save_webhook_job(&child, child_job.to_string().as_bytes())?;
            Journal::open(store, id)?.write(
                Entry {
                    admission_only: true,
                    checkpointed: false,
                    turn_id: parent.clone(),
                    revision: 0,
                    phase: Phase::Blocked,
                    lease_until: 0,
                    attempts: 0,
                },
                Some(br#"{"lastTool":"exec","dispatchReturned":true}"#),
            )?;
            // The 2026-12-25 race: the parent never reached its own
            // terminal disposition, so there is no tombstone and no
            // dead letter when the child's pre-check runs. Clearing
            // the fence alone would leave the parent job runnable.
            assert!(!webhook_control::uncertain(store, &parent));
            assert!(!store.has_webhook_dead_letter(&parent));
            crate::recovery::precheck_admission(store, id, &child)?;
            // Parent retired first, then the fence cleared: the
            // sweep can never replay it, the record is retained,
            // and the pending notice scan owns telling the channel.
            assert!(webhook_control::uncertain(store, &parent));
            assert!(store.has_webhook_dead_letter(&parent));
            assert!(store.read_webhook_job(&parent)?.is_none());
            assert!(Journal::open(store, id)?.active().is_none());
            assert!(store.read_webhook_job(&child)?.is_some());
            let retained: Value = serde_json::from_slice(&crate::storage::read_record(
                &store.root().join("webhook-dead-letter-v1").join(&parent),
                128 * 1024,
            )?)?;
            assert_eq!(retained["failureReason"], "uncertain_tool_outcome");
            let detail = retained["failureDetail"].as_str().unwrap_or_default();
            assert!(detail.contains("foreign admission"), "{detail}");
            assert!(detail.contains("dispatch returned"), "{detail}");
            assert_eq!(
                pending_dead_letter_notice(store, id, "irc", false)?.map(|(turn, _)| turn),
                Some(parent)
            );
            // Idempotent: a later pre-check finds nothing to retire.
            crate::recovery::precheck_admission(store, id, &child)
        })
    }

    #[test]
    fn failed_parent_retirement_parks_child_behind_blocked_journal() -> Result<()> {
        use crate::journal::Entry;
        use crate::journal::Journal;
        use crate::journal::Phase;
        crate::storage::tests::with_store(|store, id| {
            store.create(id)?;
            let parent = turn_id("irc", "parked-parent");
            let child = turn_id("irc", "parked-child");
            let job = json!({"scope":"irc","threadId":id.to_string(),"queuedBehind":null});
            store.save_webhook_job(&parent, job.to_string().as_bytes())?;
            let child_job = json!({"scope":"irc","threadId":id.to_string(),"queuedBehind":parent});
            store.save_webhook_job(&child, child_job.to_string().as_bytes())?;
            Journal::open(store, id)?.write(
                Entry {
                    admission_only: true,
                    checkpointed: false,
                    turn_id: parent.clone(),
                    revision: 0,
                    phase: Phase::Blocked,
                    lease_until: 0,
                    attempts: 0,
                },
                Some(br#"{"lastTool":"exec"}"#),
            )?;
            // A dead-letter destination that cannot be published:
            // retirement must fail closed, leaving the journal
            // Blocked and the parent job retained, not cleared.
            let dead = store.root().join("webhook-dead-letter-v1");
            std::fs::create_dir_all(&dead)?;
            std::fs::write(dead.join(&parent), b"not a record")?;
            crate::recovery::precheck_admission(store, id, &child)?;
            assert!(webhook_control::uncertain(store, &parent));
            assert!(!store.has_webhook_dead_letter(&parent));
            assert!(store.read_webhook_job(&parent)?.is_some());
            assert_eq!(
                Journal::open(store, id)?.active().map(|e| e.phase),
                Some(Phase::Blocked)
            );
            assert!(queued_for_recovery(store, id, &child)?);
            // Once publication works again the retry retires the
            // parent and only then clears the fence.
            std::fs::remove_file(dead.join(&parent))?;
            crate::recovery::precheck_admission(store, id, &child)?;
            assert!(store.has_webhook_dead_letter(&parent));
            assert!(store.read_webhook_job(&parent)?.is_none());
            assert!(Journal::open(store, id)?.active().is_none());
            assert!(store.read_webhook_job(&child)?.is_some());
            Ok(())
        })
    }

    #[test]
    fn spawn_limit_notice_waits_for_confirmation() -> Result<()> {
        crate::storage::tests::with_store(|store, id| {
            store.create(id)?;
            let turn = turn_id("irc", "exhausted");
            let job = json!({"scope":"irc","threadId":id.to_string()});
            store.save_webhook_job(&turn, job.to_string().as_bytes())?;
            for n in 1..=MAX_JOB_SPAWNS + 1 {
                assert_eq!(store.record_webhook_spawn(&turn)?, n);
            }
            store.dead_letter_webhook_job(&turn, "spawn_limit", None);
            assert!(pending_dead_letter_notice(store, id, "other", true)?.is_none());
            let pending = || pending_dead_letter_notice(store, id, "irc", true);
            assert!(matches!(pending()?, Some((owner, Notice::SpawnLimit)) if owner == turn));
            assert!(pending()?.is_none());
            let claim = format!("stall-{turn}");
            store.release_webhook_claim(&claim);
            assert!(pending()?.is_some());
            webhook_control::confirm_stall(store, &turn)?;
            store.release_webhook_claim(&claim);
            assert!(pending()?.is_none());
            Ok(())
        })
    }

    #[test]
    fn pending_uncertain_notice_survives_fence_clear_until_confirmed() -> Result<()> {
        crate::storage::tests::with_store(|store, id| {
            store.create(id)?;
            let turn = turn_id("irc", "lost-notice");
            let job = json!({"scope":"irc","threadId":id.to_string(),"queuedBehind":null});
            store.save_webhook_job(&turn, job.to_string().as_bytes())?;
            retire_uncertain_job(store, id, &turn, Some("uncertain"), None);
            // No journal remains, yet the notice is still pending.
            assert_eq!(
                pending_dead_letter_notice(store, id, "irc", false)?.map(|(turn, _)| turn),
                Some(turn.clone())
            );
            assert!(pending_dead_letter_notice(store, id, "other", false)?.is_none());
            // One sender claims it; a second sweep cannot repeat it
            // while the claim is fresh, and confirmation ends it.
            assert_eq!(
                pending_dead_letter_notice(store, id, "irc", true)?.map(|(turn, _)| turn),
                Some(turn.clone())
            );
            assert!(pending_dead_letter_notice(store, id, "irc", true)?.is_none());
            webhook_control::confirm_stall(store, &turn)?;
            store.release_webhook_claim(&format!("stall-{turn}"));
            assert!(pending_dead_letter_notice(store, id, "irc", true)?.is_none());
            Ok(())
        })
    }

    #[test]
    fn queued_follow_ups_wait_across_blocked_owner_changes() -> Result<()> {
        use crate::journal::Entry;
        use crate::journal::Journal;
        use crate::journal::Phase;
        crate::storage::tests::with_store(|store, id| {
            store.create(id)?;
            let mut journal = Journal::open(store, id)?;
            let parent = turn_id("irc", "a");
            let child = turn_id("irc", "b");
            let later = turn_id("irc", "c");
            store.save_webhook_job(
                &child,
                &serde_json::to_vec(&json!({"queuedBehind":parent}))?,
            )?;
            store.save_webhook_job(&later, b"{}")?;
            journal.write(
                Entry {
                    admission_only: true,
                    checkpointed: false,
                    turn_id: parent,
                    revision: 0,
                    phase: Phase::Blocked,
                    lease_until: 0,
                    attempts: 0,
                },
                Some(b"{}"),
            )?;
            assert!(queued_for_recovery(store, id, &child)?);
            assert!(!queued_for_recovery(store, id, &later)?);
            journal.clear()?;
            assert!(!queued_for_recovery(store, id, &child)?);
            journal.write(
                Entry {
                    admission_only: true,
                    checkpointed: false,
                    turn_id: later.clone(),
                    revision: 0,
                    phase: Phase::Blocked,
                    lease_until: 0,
                    attempts: 0,
                },
                Some(b"{}"),
            )?;
            for _ in 0..=MAX_JOB_SPAWNS {
                assert!(queued_for_recovery(store, id, &child)?);
            }
            assert_eq!(store.webhook_spawn_count(&child), 0);
            journal.clear()?;
            // A late BlockedTurn from before cancellation must still park.
            assert!(queued_delivery(store, &child)?);
            assert!(!queued_delivery(store, &later)?);
            assert!(store.read_webhook_job(&child)?.is_some());
            Ok(())
        })
    }

    #[test]
    fn cross_worker_stop_keeps_queued_follow_up_and_duplicate_cannot_stop_it() -> Result<()> {
        use crate::journal::Entry;
        use crate::journal::Journal;
        use crate::journal::Phase;
        crate::storage::tests::with_store(|store, id| {
            store.create(id)?;
            let peer = Store::new(store.root().parent().unwrap().to_path_buf())?;
            let mut journal = Journal::open(store, id)?;
            let scope = "irc-test";
            let a = turn_id(scope, "a");
            let b = turn_id(scope, "b");
            let payload = json!({"scope":scope,"threadId":id.to_string(),"trust":true});
            let bytes = serde_json::to_vec(&payload)?;
            store.save_webhook_job(&a, &bytes)?;
            store.save_webhook_job(&b, &bytes)?;
            let mut owner = Entry {
                admission_only: true,
                checkpointed: false,
                turn_id: a.clone(),
                revision: 0,
                phase: Phase::Running,
                lease_until: chrono::Utc::now().timestamp() + 60,
                attempts: 0,
            };
            stop_active_delivery(&peer, id, scope, "idle-stop")?;
            assert!(!webhook_control::stopped(store, &a));
            assert!(!webhook_control::stopped(store, &b));
            journal.write(owner.clone(), Some(b"{}"))?;
            stop_active_delivery(&peer, id, scope, "idle-stop")?;
            assert!(!webhook_control::stopped(store, &a));

            stop_active_delivery(&peer, id, scope, "stop-1")?;
            assert!(webhook_control::stopped(store, &a));
            assert!(!webhook_control::stopped(store, &b));
            assert!(store.read_webhook_job(&b)?.is_some());

            owner.turn_id = b.clone();
            journal.clear()?;
            journal.write(owner, Some(b"{}"))?;
            stop_active_delivery(&peer, id, scope, "stop-1")?;
            assert!(!webhook_control::stopped(store, &b));
            assert!(store.read_webhook_job(&b)?.is_some());
            Ok(())
        })
    }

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
    fn webhook_topic_is_scoped_and_removed_from_history() {
        let sources = parse_sources(r#"[{"name":"message.created","source":"weechat",
            "secret":"s","thread":"t","filter":{"channel_id":"irc.test.#dev"},
            "topicInstructions":true}]"#,
        )
        .unwrap();
        let route = &sources[0];
        assert!(route.topic_instructions);
        assert!(!route.trust_operator);
        for (channel, enabled, topic, expected) in [
            ("irc.test.#dev", true, "Be concise", Some("Be concise")),
            ("irc.test.#ops", true, "Be concise", None),
            ("irc.test.#dev", false, "Be concise", None),
            ("irc.test.#dev", true, "  ", None),
            ("irc.test.#dev", true, "a\nb", None),
            ("irc.test.#dev", true, &"x".repeat(2049), None),
        ] {
            let mut event =
                json!({"data":{"channel_id":channel,"topic_instructions":topic,"text":"hi"}});
            let result = take_topic(
                &route.source,
                &route.name,
                &route.filter,
                enabled,
                &mut event,
            );
            assert_eq!(result.as_deref(), expected);
            assert_eq!(event["data"], json!({"channel_id":channel,"text":"hi"}));
        }
        let mut event = json!({"data":{"channel_id":"irc.test.#dev","topic_instructions":"Test"}});
        assert!(take_topic("other", &route.name, &route.filter, true, &mut event).is_none());
        assert!(take_topic("weechat", &route.name, &Map::new(), true, &mut event).is_none());
        assert!(take_topic("weechat", &route.name, &route.filter, true, &mut event).is_none());
    }

    #[test]
    fn parses_multiple_webhook_sources() {
        let sources = parse_sources(
            r#"[{"secret":"whsec_x","name":"message.created","source":"irc","filter":{"channel_id":"irc.example.#dev"},"dedupeField":"message_id","thread":"t1","enableTools":true,"trust":"operator"},{"secret":"whsec_y","name":"message.created","source":"whatsapp","thread":"t2"}]"#,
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
    fn operator_filter_array_matches_any_operator_identity() {
        // Several operator nicks on one route: array is any-of, keys
        // stay ANDed, scalar filters keep their exact-match meaning.
        let filter = parse_operator_filter(&json!({"nick": ["alice", "bob"]}))
            .unwrap()
            .unwrap();
        for (nick, expected) in [("alice", true), ("bob", true), ("mallory", false)] {
            let data = json!({"nick": nick}).as_object().unwrap().clone();
            assert_eq!(operator_filter_matches(&filter, &data), expected, "{nick}");
        }
        let data = json!({"channel_id": "irc.example.#dev"})
            .as_object()
            .unwrap()
            .clone();
        assert!(!operator_filter_matches(&filter, &data));
        let both = parse_operator_filter(
            &json!({"nick": ["alice", "bob"], "channel_id": "irc.example.#dev"}),
        )
        .unwrap()
        .unwrap();
        let wrong_channel = json!({"nick": "alice", "channel_id": "irc.example.#ops"})
            .as_object().unwrap().clone();
        assert!(!operator_filter_matches(&both, &wrong_channel));
        let scalar = parse_operator_filter(&json!({"nick": "alice"}))
            .unwrap()
            .unwrap();
        let alice = json!({"nick": "alice"}).as_object().unwrap().clone();
        let bob = json!({"nick": "bob"}).as_object().unwrap().clone();
        assert!(operator_filter_matches(&scalar, &alice));
        assert!(!operator_filter_matches(&scalar, &bob));
        assert!(parse_operator_filter(&Value::Null).unwrap().is_none());
        for invalid in [
            json!({}),
            json!({"nick": []}),
            json!({"nick": ["alice", ""]}),
            json!({"nick": [["alice"]]}),
            json!({"nick": null}),
            json!({"nick": {"any": "alice"}}),
            json!(["alice"]),
        ] {
            assert!(parse_operator_filter(&invalid).is_err(), "{invalid}");
        }
        // The multi-source config path accepts the array form too.
        let sources = parse_sources(
            r#"[{"secret":"s","name":"message.created","source":"weechat","thread":"t","filter":{"channel_id":"irc.example.#dev"},"topicInstructions":true,"operatorFilter":{"nick":["alice","bob"]}}]"#,
        )
        .unwrap();
        assert!(sources[0].topic_instructions);
        let data = json!({"nick": "bob"}).as_object().unwrap().clone();
        assert!(operator_filter_matches(
            sources[0].operator_filter.as_ref().unwrap(),
            &data
        ));
    }

    #[test]
    fn job_scope_round_trips_for_sweep_matching() {
        // The sweep matches persisted jobs to a receiver by scope string;
        // it must be stable for identical source/name/filter.
        let a = json!(["irc", "message.created", {"channel_id": "x"}]).to_string();
        let b = json!(["irc", "message.created", {"channel_id": "x"}]).to_string();
        assert_eq!(a, b);
        let job = json!({"scope": a, "trust": true, "event": {"name": "message.created"}});
        let parsed: Value = serde_json::from_slice(job.to_string().as_bytes()).unwrap();
        assert_eq!(parsed["scope"], a.as_str());
        assert_eq!(parsed["trust"], true);
    }

    #[test]
    fn receipt_hash_is_short_stable_and_opaque() {
        let hash = receipt_hash("message-123");
        assert_eq!(hash.len(), 12);
        assert_eq!(hash, receipt_hash("message-123"));
        assert_ne!(hash, receipt_hash("message-124"));
        assert!(!hash.contains("message"));
    }

    #[test]
    fn receipt_is_stable_and_binds_both_message_and_chat() {
        assert_eq!(turn_id("chat", "id"), turn_id("chat", "id"));
        assert_ne!(turn_id("chat", "id"), turn_id("chat", "other"));
        assert_ne!(turn_id("chat", "id"), turn_id("other", "id"));
    }

    #[test]
    fn sweep_decision_crash_point_matrix_is_deterministic() {
        // Seeded LCG over crash-point inputs (stopped, committed,
        // spawn count at death): invariants must hold for every seed.
        let mut state: u64 = 0x853c49e6748fea9b;
        let mut next = move || {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (state >> 33) as u32
        };
        for _ in 0..1024 {
            let stopped = next() % 2 == 0;
            let committed = next() % 2 == 0;
            let spawns = next() % 12;
            let decision = sweep_decision(stopped, committed, spawns);
            if stopped || committed {
                assert_eq!(decision, SweepDecision::Delete);
            } else if spawns > MAX_JOB_SPAWNS {
                assert_eq!(decision, SweepDecision::DeadLetter);
            } else {
                assert_eq!(decision, SweepDecision::Replay);
            }
            // Replay is bounded: repeated crash+replay reaches dead-letter.
            let mut count = spawns;
            let mut steps = 0;
            while sweep_decision(false, false, count) == SweepDecision::Replay {
                count += 1;
                steps += 1;
                assert!(steps <= MAX_JOB_SPAWNS + 1);
            }
        }
    }
}
