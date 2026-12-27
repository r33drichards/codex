//! Crash recovery for explicitly persistent, durable client turns.
//!
//! A safe checkpoint is the next inference request, never a pending tool call.
//! Each transition uses the same atomic publication protocol as committed turns.
//! An expired writer cannot dispatch a tool or commit after losing its lease.
mod mcp;

use crate::input;
use crate::journal::Entry;
use crate::journal::Journal;
use crate::journal::Phase;
use crate::mcp::Mcp;
use crate::model::Provider;
use crate::reasoning::Effort;
use crate::reasoning::Reasoning;
use crate::storage::Store;
use crate::thread::Thread;
use crate::turn;
use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use chrono::Utc;
use codex_core::TurnInput;
use codex_core::TurnProgress;
use codex_hooks::Hooks;
use codex_protocol::ThreadId;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use serde_json::json;
use sha2::Digest;
use sha2::Sha256;
use std::sync::Arc;
use std::sync::Mutex;
use tokio::time::Duration;
use tokio::time::sleep;
use tokio::time::timeout;
use uuid::Uuid;

const LEASE_SECS: i64 = 15;
/// Crash-loop budget for one checkpoint. A resumed turn that records
/// a new tool answer resets it (see `Fence::update_progress`): the
/// budget bounds repeated failure at the same checkpoint, not the
/// length of a long turn that keeps making progress. 2026-12-25
/// dead letter 111 burned all 3 attempts in under a minute when each
/// aborted resume failed immediately (issue #134), so resumable
/// drops also back off (`resume_backoff_secs`) instead of retrying
/// in seconds.
const MAX_RECOVERIES: u32 = 8;

/// Delay before a resumable checkpoint may be claimed again, by
/// recovery attempt: 30s doubling to a 480s cap. Transient provider
/// or catalog failures get minutes to clear instead of exhausting
/// the budget in one burst.
fn resume_backoff_secs(attempts: u32) -> i64 {
    30i64 << attempts.saturating_sub(1).min(4)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Original {
    #[serde(default)]
    options: crate::turn::Options,
    input: Vec<Value>,
    content_hash: [u8; 32],
    started: i64,
    login: Option<Uuid>,
    configuration: [u8; 32],
}

fn content_hash(input: &TurnInput) -> Result<[u8; 32]> {
    // A skill can change on disk even when its name and directory stay the same.
    Ok(Sha256::digest(serde_json::to_vec(&input.content)?).into())
}

// Do not redirect an unfinished task to a changed provider, owner or tool set.
// Only a digest of routing configuration is stored. Credentials are read anew.
fn configuration(provider: &Provider) -> [u8; 32] {
    let mut hash = Sha256::new();
    for name in [
        "OPENAI_MODEL",
        "CODEX_CHATGPT_LOGIN",
        "RESPONSES_URL",
        "OIDC_ISSUER",
        "OIDC_AUDIENCE",
        "OIDC_SUBJECT",
        "MCP_URL",
        "MCP_SERVERS",
        "MCP_TOOLS",
        "CODEX_SUBAGENTS",
        "CODEX_QUICKJS",
        "CODEX_CODE_MODE",
        "CODEX_EXTENSIONS_DIR",
        "CODEX_OPERATOR_INSTRUCTIONS",
    ] {
        hash.update(name);
        // An implicit default grants the same tools as an explicit opt-in.
        // A checkpoint created before the default changed must not silently
        // acquire additional capabilities on recovery.
        let value = match name {
            "CODEX_SUBAGENTS" => Some(if crate::agents::enabled() { "1" } else { "0" }.to_owned()),
            "CODEX_EXTENSIONS_DIR" if crate::extensions::mounted() => Some(
                std::env::var(name).unwrap_or_else(|_| crate::extensions::DEFAULT_DIR.to_owned()),
            ),
            _ => std::env::var(name).ok(),
        };
        if let Some(value) = value {
            hash.update([1]);
            hash.update(value.as_bytes());
        }
        hash.update([0]);
    }
    if crate::agents::persistent() {
        hash.update(b"CODEX_PERSISTENT_SUBAGENTS=1\0");
    }
    for key in [
        "CODEX_CODE_MODE_TIMEOUT_SECS",
        "CODEX_SUBAGENT_MAX_DEPTH",
        "CODEX_AVAILABLE_MODELS",
    ] {
        if let Ok(value) = std::env::var(key) {
            hash.update(key);
            hash.update([1]);
            hash.update(value.as_bytes());
            hash.update([0]);
        }
    }
    let routing = provider.routing_fingerprint();
    if !routing.is_empty() {
        hash.update(b"provider\0");
        hash.update(routing.as_bytes());
    }
    if std::env::var("CODEX_AGENT_SKILLS").as_deref() == Ok("1") {
        hash.update(b"agent-skills-v1");
    }
    crate::extensions::script_digest(&mut hash);
    hash.finalize().into()
}

async fn login(provider: &Provider) -> Result<Option<Uuid>> {
    match &provider.account {
        None => Ok(None),
        Some(a) => Ok(Some(a.current_login().await?.context("signed out")?)),
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OrdinaryMeta {
    pub scope: String,
    pub trust: bool,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Terminal {
    pub completed: Value,
    pub answer: String,
    pub model: String,
    pub effort: Option<Effort>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Saved {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ordinary: Option<OrdinaryMeta>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    terminal: Option<Terminal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_tool: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    dispatch_returned: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    batch: Option<mcp::Batch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    step: Option<mcp::Step>,
    original: Original,
    reasoning: Reasoning,
    progress: TurnProgress,
    cells: Option<Value>,
    submissions: usize,
}

#[derive(Clone)]
pub(crate) struct Fence(Arc<Mutex<Journal>>);

impl Fence {
    fn update(&self, phase: Option<Phase>, payload: Option<&[u8]>) -> Result<()> {
        self.update_inner(phase, payload, false)
    }

    /// Record durable progress past the recovered checkpoint (a tool
    /// answer recorded before the next dispatch). Resets the
    /// crash-loop budget: later failures are at a new checkpoint.
    pub(super) fn update_progress(
        &self,
        phase: Option<Phase>,
        payload: Option<&[u8]>,
    ) -> Result<()> {
        self.update_inner(phase, payload, true)
    }

    fn update_inner(
        &self,
        phase: Option<Phase>,
        payload: Option<&[u8]>,
        progress: bool,
    ) -> Result<()> {
        let mut journal = self.0.lock().map_err(|_| anyhow::anyhow!("journal lock"))?;
        journal.check_revision()?;
        let mut entry = journal.active().context("inactive recovery")?.clone();
        ensure!(
            entry.lease_until > Utc::now().timestamp(),
            "expired turn lease"
        );
        if let Some(p) = phase {
            entry.phase = p;
        }
        if progress {
            entry.attempts = 0;
        }
        entry.lease_until = Utc::now().timestamp() + LEASE_SECS;
        journal.write(entry, payload)
    }

    /// Compete with cancellation at the last possible boundary. A stale
    /// journal sequence loses the write; once we win, cancel rejects Tools.
    pub(crate) fn begin_publication(&self) -> Result<()> {
        self.update(Some(Phase::Tools), None)
    }

    pub(crate) fn clear(&self) -> Result<()> {
        self.0
            .lock()
            .map_err(|_| anyhow::anyhow!("journal lock"))?
            .clear()
    }
}

/// Recheck the durable writer at the actual RPC boundary, including calls
/// made later by a child agent or a cloned JavaScript delegate.
#[derive(Clone)]
pub(crate) enum Guard {
    Persistent(Fence),
    Ordinary(Store, ThreadId, usize),
}

impl Guard {
    pub(crate) fn ordinary(thread: &Thread) -> Option<Self> {
        Some(Self::Ordinary(
            thread.store()?.clone(),
            thread.core.id,
            thread.revision(),
        ))
    }

    pub(crate) fn check(&self) -> Result<()> {
        match self {
            Self::Persistent(fence) => {
                let journal = fence
                    .0
                    .lock()
                    .map_err(|_| anyhow::anyhow!("journal lock"))?;
                ensure!(
                    journal
                        .active()
                        .is_some_and(|e| e.lease_until > Utc::now().timestamp()),
                    "expired turn lease"
                );
                journal.check_tools()
            }
            Self::Ordinary(store, id, revision) => {
                ensure!(
                    Journal::open(store, *id)?.active().is_none(),
                    "pending recovery"
                );
                store.check_writable(*id, *revision, 0)
            }
        }
    }
}

struct Lease {
    fence: Fence,
    timer: tokio::task::JoinHandle<()>,
}

impl Lease {
    fn start(journal: Journal) -> Self {
        let fence = Fence(Arc::new(Mutex::new(journal)));
        let renew = fence.clone();
        let timer = tokio::spawn(async move {
            loop {
                sleep(Duration::from_secs(5)).await;
                if renew.update(None, None).is_err() {
                    break;
                }
            }
        });
        Self { fence, timer }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.timer.abort();
        self.fence.release_with(|| Utc::now().timestamp());
    }
}

impl Fence {
    fn release_with(&self, clock: impl FnOnce() -> i64) {
        // Explicit interrupts and committed turns already cleared their claim.
        // A dropped connection releases immediately. A killed process relies
        // on lease expiry. An ordinary webhook step whose pending call
        // outcome is unrecorded resumes with that call answered
        // `aborted`, never re-dispatched; other Tools-phase turns block.
        if let Ok(mut journal) = self.0.lock()
            && let Some(mut entry) = journal.active().cloned()
        {
            if entry.admission_only && !entry.checkpointed && entry.phase != Phase::Tools {
                let _ = journal.clear();
                return;
            }
            let resumable = entry.admission_only
                && entry.checkpointed
                && entry.attempts < MAX_RECOVERIES
                && saved_payload(&journal).is_some_and(|saved| saved.resumable_aborted());
            entry.phase = if resumable {
                Phase::Ready
            } else if entry.phase == Phase::Tools
                || (entry.attempts >= MAX_RECOVERIES && entry.phase != Phase::Committing)
            {
                Phase::Blocked
            } else if entry.phase == Phase::Committing {
                Phase::Committing
            } else {
                Phase::Ready
            };
            let now = clock();
            entry.lease_until = if resumable {
                // Back off before the next claim: an immediate retry
                // loop burned the whole recovery budget in under a
                // minute on dead letter 111 (issue #134).
                now + resume_backoff_secs(entry.attempts)
            } else {
                now + i64::from(entry.attempts) * 5
            };
            let _ = journal.write(entry, None);
        }
    }
}

/// Every durable turn claims the same journal slot. Persistent client turns
/// additionally keep enough state for checkpoint recovery.
pub(crate) struct Execution {
    pub(crate) options: turn::Options,
    reasoning: Reasoning,
    recovery: Option<(Lease, Saved)>,
    admission: Option<(Lease, Option<Saved>)>,
}

#[derive(Debug)]
pub(crate) struct TurnBusy;

impl std::fmt::Display for TurnBusy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("another turn already owns this thread")
    }
}
impl std::error::Error for TurnBusy {}

#[derive(Debug)]
pub(crate) struct ResumePending;
impl std::fmt::Display for ResumePending {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("checkpointed turn will resume without replaying recorded tools")
    }
}
impl std::error::Error for ResumePending {}

#[derive(Debug)]
pub(crate) struct UncertainWebhook;
impl std::fmt::Display for UncertainWebhook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("webhook tool outcome uncertain; check thread recovery")
    }
}
impl std::error::Error for UncertainWebhook {}

/// An earlier persistent turn is Blocked pending recovery cancel.
/// Unlike `TurnBusy` this never clears by waiting: retrying would
/// spin forever with no reply, no dead-letter and no notice
/// (2026-12-19 incident), so callers must treat it as terminal.
/// A Blocked admission-only (webhook) entry from another turn is
/// auto-reconciled at admission instead (see
/// `reconcile_for_admission`), which retires the parent job before
/// clearing: parking every later message behind it until a human
/// cancels the journal is the 2026-12-22 failure.
#[derive(Debug)]
pub(crate) struct BlockedTurn;
impl std::fmt::Display for BlockedTurn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(
            "an earlier turn is blocked pending recovery cancel; \
             cancel it with thread/recovery/cancel",
        )
    }
}
impl std::error::Error for BlockedTurn {}

/// How ordinary admission treats the reconciled journal entry:
/// no entry admits, a live entry is contention (`TurnBusy`, wait),
/// and a Blocked entry is terminal — `UncertainWebhook` for this
/// turn's own blocked record, `BlockedTurn` for another turn's.
fn admission(entry: Option<Entry>, turn_id: &str) -> Result<()> {
    match entry {
        Some(entry) if entry.checkpointed && entry.phase != Phase::Blocked => {
            if entry.turn_id == turn_id && entry.lease_until <= Utc::now().timestamp() {
                Ok(())
            } else {
                Err(TurnBusy.into())
            }
        }
        None => Ok(()),
        Some(entry) if entry.phase == Phase::Blocked && entry.turn_id == turn_id => {
            Err(UncertainWebhook.into())
        }
        Some(entry) if entry.phase == Phase::Blocked => Err(BlockedTurn.into()),
        Some(_) => Err(TurnBusy.into()),
    }
}

/// Reconcile, then auto-recover a foreign Blocked admission-only
/// entry: the turn that owned it is over (its lease expired or its
/// lease dropped in Tools phase), and clearing the journal replays
/// nothing — it only stops a completed/failed turn from
/// dead-lettering every later trusted message as blocked_admission.
/// But clearing alone is not enough: the parent job may not have
/// reached its own terminal disposition yet (a child pre-check can
/// win the race against the parent's dead-letter), and a cleared
/// fence would leave that job runnable by the sweep with no
/// tombstone and no dead letter — replaying uncertain tools or
/// silently losing the record (2026-12-25, issue #134). So the
/// parent is retired first, verified tombstone + dead letter, and
/// the fence clears only after that. If retirement fails the
/// entry stays Blocked: queued children park behind it
/// (`queued_for_recovery`) and the sweep retries, rather than the
/// parent becoming runnable again. The retained dead letter also
/// drives the pending uncertain notice, so the channel is told
/// even though the parent never dead-lettered itself.
/// Own Blocked entries stay `UncertainWebhook` (never replay tools)
/// and persistent Blocked entries stay `BlockedTurn` (their
/// checkpoint may still be an operator decision).
fn reconcile_for_admission(
    journal: &mut Journal,
    store: &Store,
    id: ThreadId,
    now: i64,
    turn_id: &str,
) -> Result<Option<Entry>> {
    let entry = reconcile(journal, store, id, now)?;
    if let Some(blocked) = &entry
        && blocked.phase == Phase::Blocked
        && blocked.admission_only
        && blocked.turn_id != turn_id
    {
        let detail = format!(
            "blocked journal on foreign admission; previous execution ended \
             without a recorded outcome; {}; retired before clearing the \
             admission fence",
            last_dispatch_detail(journal)
        );
        if let Err(error) = crate::webhook_control::retire_uncertain_job(
            store,
            &blocked.turn_id,
            Some(&detail),
            None,
        ) {
            eprintln!(
                "recovery auto-reconcile parked thread={id} blocked_turn={} \
                 admitting={turn_id}: {error:#}",
                blocked.turn_id
            );
            return Ok(entry);
        }
        eprintln!(
            "recovery auto-reconcile thread={id} blocked_turn={} last_tool={} admitting={turn_id}",
            blocked.turn_id,
            last_dispatch(journal)
        );
        journal.clear()?;
        return Ok(None);
    }
    Ok(entry)
}

/// Cheap admission check before opening the thread or MCP catalog,
/// so a queued delivery waiting on a live turn does not reopen the
/// catalog on every retry. Reconciles exactly as `start_ordinary`
/// does (same journal mutations); `start_ordinary` remains the
/// authoritative, race-safe claim. A Blocked entry falls through
/// (`Ok`) so the full path opens the catalog once, sends one
/// blocked notice and dead-letters instead of spinning here.
pub(crate) fn precheck_admission(store: &Store, id: ThreadId, turn_id: &str) -> Result<()> {
    let now = Utc::now().timestamp();
    let mut journal = Journal::open(store, id)?;
    match admission(
        reconcile_for_admission(&mut journal, store, id, now, turn_id)?,
        turn_id,
    ) {
        Err(error) if error.is::<BlockedTurn>() || error.is::<UncertainWebhook>() => Ok(()),
        result => result,
    }
}

/// Snapshot the active thread owner for out-of-band controls. The caller
/// must still verify that it is an authorized delivery for its own route.
pub(crate) fn active_turn(store: &Store, id: ThreadId) -> Result<Option<String>> {
    let journal = Journal::open(store, id)?;
    let now = Utc::now().timestamp();
    Ok(journal
        .active()
        .filter(|e| e.lease_until > now && e.phase != Phase::Blocked)
        .map(|e| e.turn_id.clone()))
}

// Admission-only turns do not need a resumable checkpoint. Keep just
// the last dispatch name across process loss, never arguments or results.
// Only identifiers, never arguments, call IDs, results or error text.
fn diagnostic_name(name: &str) -> String {
    name.chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(*c, '_' | '-' | '.' | ':'))
        .take(128)
        .collect()
}

fn boundary(stage: &str, server: Option<&str>, tool: Option<&str>) -> Value {
    json!({
        "stage":stage,
        "server":server.map(diagnostic_name),
        "lastTool":tool.map(diagnostic_name),
    })
}

fn last_boundary(journal: &Journal) -> Option<Value> {
    let data: Value = serde_json::from_slice(&journal.payload().ok()?).ok()?;
    let stage = match data["stage"].as_str()? {
        "intent" => "intent",
        "dispatchEntered" => "dispatchEntered",
        "returned" => "returned",
        "commit" => "commit",
        _ => return None,
    };
    Some(boundary(stage, data["server"].as_str(), data["lastTool"].as_str()))
}

fn last_dispatch(journal: &Journal) -> String {
    journal.payload().ok()
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .and_then(|data| {
            data["lastTool"]
                .as_str()
                .map(str::to_owned)
                .or_else(|| data["last_tool"].as_str().map(str::to_owned))
        })
        .unwrap_or_else(|| "unknown".into())
}
fn saved_payload(journal: &Journal) -> Option<Saved> {
    serde_json::from_slice(&journal.payload().ok()?).ok()
}
pub(crate) fn has_terminal_checkpoint(store: &Store, id: ThreadId, turn_id: &str) -> bool {
    Journal::open(store, id).is_ok_and(|journal| {
        journal
            .active()
            .is_some_and(|e| e.turn_id == turn_id && e.checkpointed && e.phase == Phase::Committing)
            && saved_payload(&journal).is_some_and(|s| s.terminal.is_some())
    })
}

// Whether the last recorded dispatch returned to this process. This
// is diagnostic only: the phase stays Tools and no path may replay
// or clear on it, because an ordinary turn has no progress
// checkpoint — replaying it would re-dispatch every earlier tool,
// returned or not. It only separates "died inside the last tool"
// from "last tool returned, turn never committed" in the dead
// letter, which is the answered-parent shape of issue #134.
fn last_dispatch_detail(journal: &Journal) -> String {
    let returned = journal.payload().ok()
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .is_some_and(|data| data["dispatchReturned"] == true || data["dispatch_returned"] == true);
    if returned {
        format!(
            "last tool={} (dispatch returned; turn uncommitted)",
            last_dispatch(journal)
        )
    } else {
        format!("last tool={}", last_dispatch(journal))
    }
}

impl Execution {
    pub(crate) fn new(effort: Option<Effort>, started: i64) -> Result<Self> {
        Ok(Self {
            options: Default::default(),
            reasoning: Reasoning::new(effort, started)?,
            recovery: None,
            admission: None,
        })
    }

    pub(crate) async fn start(
        &mut self,
        thread: &Thread,
        provider: &Provider,
        turn_id: &str,
        started: i64,
        input: &TurnInput,
    ) -> Result<()> {
        let Some(store) = thread.store() else {
            return Ok(());
        };
        if self.reasoning.effort() != Some(Effort::Persistent) {
            return Ok(());
        }
        let original = Original {
            options: self.options.clone(),
            input: input.public.clone(),
            content_hash: content_hash(input)?,
            started,
            login: login(provider).await?,
            configuration: configuration(provider),
        };
        let saved = Saved {
            ordinary: None,
            terminal: None,
            last_tool: None,
            dispatch_returned: false,
            batch: None,
            step: None,
            original,
            reasoning: self.reasoning.clone(),
            progress: TurnProgress::default(),
            cells: None,
            submissions: 0,
        };
        let mut journal = Journal::open(store, thread.core.id)?;
        ensure!(journal.active().is_none(), "pending turn");
        thread.check_writable()?;
        let entry = Entry {
            turn_id: turn_id.into(),
            revision: thread.revision(),
            phase: Phase::Running,
            attempts: 0,
            lease_until: Utc::now().timestamp() + LEASE_SECS,
            admission_only: false,
            checkpointed: false,
        };
        if let Some(ticket) = &self.options.queued {
            ticket.reserve(store, thread.core.id, journal.next_slot(), turn_id)?;
        }
        journal.write(entry, Some(&serde_json::to_vec(&saved)?))?;
        self.recovery = Some((Lease::start(journal), saved));
        Ok(())
    }

    pub(crate) fn start_ordinary(&mut self, thread: &Thread, turn_id: &str) -> Result<()> {
        self.start_admission(thread, turn_id, None)
    }

    /// Ordinary webhook turns checkpoint at inference boundaries like
    /// Persistent turns, without changing reasoning effort. The durable
    /// webhook job remains the producer; this journal is the progress.
    pub(crate) fn start_checkpointed(
        &mut self,
        thread: &Thread,
        provider: &Provider,
        turn_id: &str,
        started: i64,
        scope: &str,
        trust: bool,
    ) -> Result<()> {
        let saved = Saved {
            ordinary: Some(OrdinaryMeta {
                scope: scope.into(),
                trust,
            }),
            terminal: None,
            last_tool: None,
            dispatch_returned: false,
            batch: None,
            step: None,
            original: Original {
                options: self.options.clone(),
                input: vec![],
                content_hash: Sha256::digest(b"ordinary-webhook").into(),
                started,
                login: None,
                configuration: configuration(provider),
            },
            reasoning: self.reasoning.clone(),
            progress: TurnProgress::default(),
            cells: None,
            submissions: 0,
        };
        self.start_admission(thread, turn_id, Some((saved, provider)))
    }

    fn start_admission(
        &mut self,
        thread: &Thread,
        turn_id: &str,
        checkpoint: Option<(Saved, &Provider)>,
    ) -> Result<()> {
        let Some(store) = thread.store() else {
            return Ok(());
        };
        let now = Utc::now().timestamp();
        let mut journal = Journal::open(store, thread.core.id)?;
        let entry = reconcile_for_admission(&mut journal, store, thread.core.id, now, turn_id)?;
        // Resume own safe checkpoint instead of dead-lettering it.
        if let Some(existing) = &entry
            && existing.turn_id == turn_id
            && existing.checkpointed
            && existing.phase != Phase::Blocked
            && existing.lease_until <= now
        {
            let Some((fresh, provider)) = checkpoint else {
                return Err(UncertainWebhook.into());
            };
            let mut saved = saved_payload(&journal).context("corrupt ordinary checkpoint")?;
            let meta_ok = saved.ordinary.as_ref().is_some_and(|m| {
                fresh
                    .ordinary
                    .as_ref()
                    .is_some_and(|f| m.scope == f.scope && m.trust == f.trust)
            });
            if !meta_ok
                || saved.original.configuration != configuration(provider)
                || existing.revision != thread.revision()
                || (existing.attempts >= MAX_RECOVERIES && saved.terminal.is_none())
            {
                let mut blocked = existing.clone();
                blocked.phase = Phase::Blocked;
                journal.write(blocked, None)?;
                return Err(UncertainWebhook.into());
            }
            saved.apply_results()?;
            self.reasoning = saved.reasoning.clone();
            let mut claimed = existing.clone();
            claimed.phase = if saved.terminal.is_some() {
                Phase::Committing
            } else {
                Phase::Running
            };
            claimed.attempts += 1;
            claimed.lease_until = now + LEASE_SECS;
            journal.write(claimed, Some(&serde_json::to_vec(&saved)?))?;
            self.admission = Some((Lease::start(journal), Some(saved)));
            return Ok(());
        }
        admission(entry, turn_id).map_err(|error| {
            if error.is::<UncertainWebhook>() {
                error.context(format!(
                    "blocked journal on re-admission; previous execution ended without a recorded outcome; {}",
                    last_dispatch_detail(&journal)
                ))
            } else {
                error
            }
        })?;
        thread.check_writable()?;
        let (saved, payload) = match checkpoint {
            Some((saved, _)) => {
                let payload = serde_json::to_vec(&saved)?;
                (Some(saved), payload)
            }
            None => (None, b"{}".to_vec()),
        };
        let entry = Entry {
            turn_id: turn_id.into(),
            revision: thread.revision(),
            phase: Phase::Running,
            attempts: 0,
            lease_until: now + LEASE_SECS,
            admission_only: true,
            checkpointed: saved.is_some(),
        };
        if let Some(ticket) = &self.options.queued {
            ticket.reserve(store, thread.core.id, journal.next_slot(), turn_id)?;
        }
        if let Err(error) = journal.write(entry, Some(&payload)) {
            if Journal::open(store, thread.core.id)?.active().is_some() {
                return Err(TurnBusy.into());
            }
            return Err(error);
        }
        self.admission = Some((Lease::start(journal), saved));
        Ok(())
    }

    pub(crate) fn durable(&self) -> bool {
        self.recovery.is_some() || self.admission.as_ref().is_some_and(|(_, s)| s.is_some())
    }
    pub(crate) fn checkpoint(&mut self) -> Option<(&Lease, &mut Saved)> {
        if let Some((lease, saved)) = &mut self.recovery {
            return Some((lease, saved));
        }
        match &mut self.admission {
            Some((lease, Some(saved))) => Some((lease, saved)),
            _ => None,
        }
    }
    pub(crate) fn fence(&self) -> Option<Fence> {
        self.recovery
            .as_ref()
            .map(|(l, _)| l.fence.clone())
            .or_else(|| self.admission.as_ref().map(|(l, _)| l.fence.clone()))
    }
    pub(crate) fn guard(&self, thread: &Thread) -> Option<Guard> {
        self.fence()
            .map(Guard::Persistent)
            .or_else(|| Guard::ordinary(thread))
    }
    pub(crate) fn submissions(&self) -> usize {
        self.recovery.as_ref().map_or_else(
            || {
                self.admission
                    .as_ref()
                    .and_then(|(_, s)| s.as_ref())
                    .map_or(0, |s| s.submissions)
            },
            |(_, s)| s.submissions,
        )
    }
    pub(crate) fn progress(&self) -> Option<TurnProgress> {
        self.recovery
            .as_ref()
            .map(|(_, s)| s.progress.clone())
            .or_else(|| {
                self.admission
                    .as_ref()
                    .and_then(|(_, s)| s.as_ref())
                    .map(|s| s.progress.clone())
            })
    }
    pub(crate) fn cells(&self) -> Option<Value> {
        self.admission
            .as_ref()
            .and_then(|(_, s)| s.as_ref())
            .and_then(|s| s.cells.clone())
    }
    pub(crate) fn terminal(&self) -> Option<Terminal> {
        self.admission
            .as_ref()
            .and_then(|(_, s)| s.as_ref())
            .and_then(|s| s.terminal.clone())
    }
    pub(crate) fn record_terminal(
        &mut self,
        progress: TurnProgress,
        terminal: Terminal,
    ) -> Result<()> {
        let Some((lease, saved)) = self.checkpoint() else {
            return Ok(());
        };
        saved.progress = progress;
        saved.batch = None;
        saved.step = None;
        saved.terminal = Some(terminal);
        lease
            .fence
            .update(Some(Phase::Committing), Some(&serde_json::to_vec(saved)?))
    }
    pub(crate) fn checkpoint_safe(&self) -> bool {
        self.admission.as_ref().is_some_and(|(lease, saved)| {
            saved.as_ref().is_some_and(|saved| {
                lease.fence.0.lock().is_ok_and(|journal| {
                    journal.active().is_some_and(|e| {
                        matches!(e.phase, Phase::Running | Phase::Ready | Phase::Committing)
                            || (e.phase == Phase::Tools && saved.resumable_aborted())
                    })
                })
            })
        })
    }

    pub(crate) fn prepare(
        &mut self,
        prompt: &mut Value,
        progress: &TurnProgress,
        cells: Result<Option<Value>>,
        submissions: usize,
    ) -> Result<()> {
        self.reasoning.apply(prompt, Utc::now().timestamp())?;
        if let Some(schema) = &self.options.output_schema {
            prompt["text"] = json!({"format":{"type":"json_schema","strict":true,"name":"codex_output_schema","schema":schema}});
        }
        let reasoning = self.reasoning.clone();
        let Some((lease, saved)) = self.checkpoint() else {
            return Ok(());
        };
        saved.batch = None;
        saved.step = None;
        saved.terminal = None;
        let Ok(cells) = cells else {
            if saved.ordinary.is_some() {
                // Live cell/child: cell snapshot is stale, but saving
                // progress lets the next tool step checkpoint and
                // resume aborted instead of dead-lettering (issue #134).
                saved.submissions = submissions;
                saved.reasoning = reasoning;
                saved.progress = progress.clone();
                saved.dispatch_returned = false;
                return lease
                    .fence
                    .update(Some(Phase::Tools), Some(&serde_json::to_vec(saved)?));
            }
            return lease.fence.update(Some(Phase::Tools), None);
        };
        if let Some(snapshot) = cells {
            crate::storage::encode_snapshot(&snapshot)?;
            saved.cells = Some(snapshot);
        }
        saved.submissions = submissions;
        saved.reasoning = reasoning;
        saved.progress = progress.clone();
        saved.dispatch_returned = false;
        lease
            .fence
            .update(Some(Phase::Running), Some(&serde_json::to_vec(saved)?))
    }

    pub(crate) fn record_dispatch(&mut self, name: &str, server: Option<&str>) -> Result<()> {
        let name: String = name.chars().filter(|c| !c.is_control()).take(128).collect();
        if let Some((lease, saved)) = self.checkpoint() {
            if saved.ordinary.is_some() {
                saved.last_tool = Some(name);
                saved.dispatch_returned = false;
                return lease
                    .fence
                    .update(Some(Phase::Tools), Some(&serde_json::to_vec(saved)?));
            }
            return Ok(());
        }
        if let Some((lease, _)) = &self.admission {
            let data = serde_json::to_vec(&boundary("dispatchEntered", server, Some(&name)))?;
            lease.fence.update(Some(Phase::Tools), Some(&data))?;
        }
        Ok(())
    }

    pub(crate) fn record_dispatch_returned(&mut self, name: &str, server: Option<&str>) {
        let name: String = name.chars().filter(|c| !c.is_control()).take(128).collect();
        let result = if let Some((lease, saved)) = self.checkpoint() {
            if saved.ordinary.is_none() {
                return;
            }
            saved.last_tool = Some(name);
            saved.dispatch_returned = true;
            serde_json::to_vec(saved)
                .map_err(anyhow::Error::from)
                .and_then(|bytes| lease.fence.update(Some(Phase::Tools), Some(&bytes)))
        } else if let Some((lease, _)) = &self.admission {
            let mut data = boundary("returned", server, Some(&name));
            data["dispatchReturned"] = json!(true);
            serde_json::to_vec(&data)
                .map_err(anyhow::Error::from)
                .and_then(|bytes| lease.fence.update(Some(Phase::Tools), Some(&bytes)))
        } else {
            Ok(())
        };
        if let Err(error) = result {
            eprintln!("recovery dispatch-returned record failed: {error:#}");
        }
    }

    pub(crate) fn uncertain(&self, error: anyhow::Error) -> anyhow::Error {
        let detail = self
            .admission
            .as_ref()
            .and_then(|(lease, _)| lease.fence.0.lock().ok())
            .map(|journal| last_dispatch_detail(&journal))
            .unwrap_or_else(|| "last tool=unknown".into());
        error.context(detail).context(UncertainWebhook)
    }

    pub(crate) fn ordinary_effects_started(&self) -> bool {
        self.admission.as_ref().is_some_and(|(lease, _)| {
            lease.fence.0.lock().map_or(true, |journal| {
                journal
                    .active()
                    .is_some_and(|entry| entry.phase == Phase::Tools)
            })
        })
    }

    pub(crate) fn before_effects(&self) -> Result<()> {
        if let Some(fence) = self.fence() {
            fence.update(Some(Phase::Tools), None)?;
        }
        Ok(())
    }

    pub(crate) fn before_commit(&self, thread: &Thread) -> Result<()> {
        if self.fence().is_none() {
            available(thread)?;
        }
        // Terminal checkpoint already fences publication; do not move
        // Committing back to Tools or recovery would call it uncertain.
        if self.terminal().is_some() {
            return Ok(());
        }
        if let Some((lease, None)) = &self.admission {
            let data = serde_json::to_vec(&boundary("commit", None, None))?;
            return lease.fence.update(Some(Phase::Tools), Some(&data));
        }
        self.before_effects()
    }

    pub(crate) fn finish(&self) -> Result<()> {
        if let Some(fence) = self.fence() {
            fence.clear()?;
        }
        Ok(())
    }
}

/// A successful history publication wins even if the process dies before
/// clearing the recovery record. Other revision changes must never rebase work.
fn reconcile(
    journal: &mut Journal,
    store: &Store,
    id: ThreadId,
    now: i64,
) -> Result<Option<Entry>> {
    let Some(mut entry) = journal.active().cloned() else {
        return Ok(None);
    };
    if entry.lease_until > now {
        return Ok(Some(entry));
    }
    let (receipts, revision) = store.load_receipts(id)?;
    if receipts
        .iter()
        .any(|turn| turn == entry.turn_id.as_str())
    {
        journal.clear()?;
        return Ok(None);
    }
    // An ordinary webhook checkpoint whose pending call outcome was
    // never recorded resumes with that call answered `aborted`
    // (issue #134), as long as its durable job still exists, was not
    // tombstoned, the thread revision is unchanged, and the crash
    // budget is not exhausted. This also rescues a legacy Blocked
    // entry written before aborted recovery existed.
    let resumable = entry.admission_only
        && entry.checkpointed
        && entry.attempts < MAX_RECOVERIES
        && entry.revision == revision
        && saved_payload(journal).is_some_and(|saved| saved.resumable_aborted())
        && !crate::webhook_control::uncertain(store, &entry.turn_id)
        && store.read_webhook_job(&entry.turn_id)?.is_some();
    if resumable {
        if entry.phase != Phase::Ready {
            entry.phase = Phase::Ready;
            journal.write(entry.clone(), None)?;
        }
        return Ok(Some(entry));
    }
    if entry.phase == Phase::Blocked {
        return Ok(Some(entry));
    }
    let terminal =
        entry.checkpointed && saved_payload(journal).is_some_and(|saved| saved.terminal.is_some());
    if entry.revision != revision
        || entry.phase == Phase::Tools
        || (entry.attempts >= MAX_RECOVERIES && !terminal)
    {
        entry.phase = Phase::Blocked;
        journal.write(entry.clone(), None)?;
    }
    if entry.checkpointed && entry.phase != Phase::Blocked {
        if entry.phase == Phase::Running {
            entry.phase = Phase::Ready;
            journal.write(entry.clone(), None)?;
        }
        return Ok(Some(entry));
    }
    if entry.admission_only && entry.phase != Phase::Blocked {
        // Admission-only turns can be retried from their durable producer only
        // if no tool batch could have been in flight at lease expiry.
        journal.clear()?;
        return Ok(None);
    }
    Ok(Some(entry))
}

/// Clear this turn's own Blocked admission-only journal after its
/// terminal disposition (dead-letter + notice) has been recorded.
/// The entry is only an admission fence, not a checkpoint: clearing
/// it replays nothing and cannot undo tool effects, whose uncertain
/// outcome is exactly what the dead letter records. Leaving it was
/// the 2026-12-23 silent wedge: the answered resume turn
/// dead-lettered on re-admission at 01:41 EST, its job was deleted,
/// and with no later message to auto-reconcile a foreign block the
/// thread stayed Blocked for six hours. Foreign admission already
/// clears the same entry; own terminal disposition must too.
/// Persistent Blocked entries and live entries are never touched.
pub(crate) fn clear_own_admission(store: &Store, id: ThreadId, turn_id: &str) -> Result<bool> {
    let mut journal = Journal::open(store, id)?;
    if journal
        .active()
        .is_some_and(|e| e.admission_only && e.turn_id == turn_id)
    {
        journal.clear()?;
        return Ok(true);
    }
    Ok(false)
}
pub(crate) fn clear_terminal_admission(store: &Store, id: ThreadId, turn_id: &str) -> Result<bool> {
    let now = Utc::now().timestamp();
    let mut journal = Journal::open(store, id)?;
    let entry = reconcile(&mut journal, store, id, now)?;
    if let Some(blocked) = entry
        && blocked.phase == Phase::Blocked
        && blocked.admission_only
        && blocked.turn_id == turn_id
    {
        eprintln!(
            "recovery terminal-clear thread={id} blocked_turn={turn_id} last_tool={}",
            last_dispatch(&journal)
        );
        journal.clear()?;
        return Ok(true);
    }
    Ok(false)
}

/// Scan-side counterpart for a wedge whose terminal disposition
/// already happened in a process that then died before clearing
/// (or before this fix existed): a Blocked admission-only entry
/// whose webhook job is gone and whose dead letter is retained.
/// Nothing will ever replay or notice it again, so clear the fence
/// instead of parking the thread until an operator cancels it.
fn clear_orphaned_admission(store: &Store, id: ThreadId) -> Result<bool> {
    let now = Utc::now().timestamp();
    let mut journal = Journal::open(store, id)?;
    let entry = reconcile(&mut journal, store, id, now)?;
    if let Some(blocked) = entry
        && blocked.admission_only
        && store.read_webhook_job(&blocked.turn_id)?.is_none()
        && (store.has_webhook_dead_letter(&blocked.turn_id)
            || (blocked.checkpointed && blocked.phase != Phase::Blocked))
    {
        eprintln!(
            "recovery orphan-clear thread={id} blocked_turn={} last_tool={}",
            blocked.turn_id,
            last_dispatch(&journal)
        );
        journal.clear()?;
        return Ok(true);
    }
    Ok(false)
}

#[derive(Debug, thiserror::Error)]
#[error("pending recovery")]
pub(crate) struct PendingRecovery;

pub(crate) fn available(thread: &Thread) -> Result<()> {
    if let Some(store) = thread.store() {
        let journal = Journal::open(store, thread.core.id)?;
        ensure!(journal.active().is_none(), PendingRecovery);
    }
    Ok(())
}

pub(crate) fn manage(thread: &Thread, method: &str, params: &Value) -> Result<Value> {
    let id = thread.core.id;
    let store = thread.store().context("ephemeral")?;
    let mut journal = Journal::open(store, id)?;
    let now = Utc::now().timestamp();
    let entry = reconcile(&mut journal, store, id, now)?;
    if method == "thread/recovery/get" {
        ensure!(params == &json!({"threadId":id}), "invalid parameters");
        let current = entry.map(|e| {
            let status = match e.phase {
                Phase::Blocked => "blocked",
                Phase::Ready | Phase::Committing => "ready",
                _ => "running",
            };
            let mut view = json!({"turnId":e.turn_id,"status":status,"attempts":e.attempts});
            if e.admission_only && !e.checkpointed && let Some(detail) = last_boundary(&journal) {
                view["lastBoundary"] = detail;
            }
            if let Some(call) = mcp::pending_call(&journal, &e) {
                view["pendingCall"] = call;
            }
            view
        });
        return Ok(json!({"recovery":current}));
    }
    let entry = entry.context("no pending turn")?;
    if method == "thread/recovery/resolve" {
        return mcp::resolve(&mut journal, entry, id, params);
    }
    ensure!(
        method == "thread/recovery/cancel"
            && params == &json!({"threadId":id,"turnId":entry.turn_id}),
        "wrong turn"
    );
    // A remote worker may already be inside a tool or the final publication.
    ensure!(
        entry.phase != Phase::Tools,
        "turn is committing or running tools"
    );
    journal.clear()?;
    Ok(json!({}))
}

async fn recover(store: &Store, id: ThreadId, provider: &Provider, hooks: &Hooks) -> Result<()> {
    let mut journal = Journal::open(store, id)?;
    let now = Utc::now().timestamp();
    let Some(mut entry) = reconcile(&mut journal, store, id, now)? else {
        return Ok(());
    };
    if entry.admission_only || entry.phase == Phase::Blocked || entry.lease_until > now {
        return Ok(());
    }
    let mut saved: Saved = serde_json::from_slice(&journal.payload()?)?;
    let provider = &provider.for_turn()?;
    saved.apply_results()?;
    let input = input::parse(&Value::Array(saved.original.input.clone()));
    if saved.reasoning.effort() != Some(Effort::Persistent)
        || saved.original.configuration != configuration(provider)
        || login(provider).await.ok() != Some(saved.original.login)
        || input.as_ref().ok().and_then(|i| content_hash(i).ok())
            != Some(saved.original.content_hash)
    {
        entry.phase = Phase::Blocked;
        journal.write(entry, None)?;
        return Ok(());
    }
    entry.phase = Phase::Running;
    entry.lease_until = now + LEASE_SECS;
    entry.attempts += 1;
    journal.write(entry.clone(), None)?;
    let mut run = Execution {
        options: saved.original.options.clone(),
        reasoning: saved.reasoning.clone(),
        recovery: Some((Lease::start(journal), saved)),
        admission: None,
    };
    let (_, saved) = run.recovery.as_ref().context("missing checkpoint")?;
    let input = input?;
    let started = saved.original.started;
    let cells = saved.cells.clone();
    let mut mcp = Mcp::open(provider.http.clone()).await?;
    // Muse: recovery is not frozen to the interrupted turn's model;
    // it uses the thread's current effective model (committed plus
    // pending overlay), like webhook and heartbeat turns. The saved
    // configuration fingerprint still guards deployment changes.
    let (mut thread, _) = Thread::open(
        true,
        &json!({"threadId":id,"excludeTurns":true}),
        Some(store),
        provider,
        hooks.clone(),
    )
    .await?;
    let model = provider.client_for(thread.effective_model()).await?;
    let result = async {
        ensure!(thread.revision() == entry.revision, "revision changed");
        thread.check_writable()?;
        if let Some(cells) = cells {
            thread.restore_code_mode(cells)?;
        }
        thread.effort = Some(Effort::Persistent);
        turn::background(
            &mut thread,
            &model,
            &mut mcp,
            &entry.turn_id,
            started,
            turn::Background::Recovered(input),
            provider,
            &mut run,
        )
        .await
    }
    .await;
    let _ = hooks.lifecycle.session(id, &model.model).end().await;
    result
}

// A cold import, a warm instance and an authenticated scheduler tick all use
// the same claim protocol. Never create a new user turn just because time passed.
pub(crate) async fn scan(store: &Store, provider: &Provider, hooks: &Hooks) -> Result<()> {
    scan_principal(store, provider, hooks).await?;
    if let Some(account) = &provider.account
        && let Some(binding) = account
            .secondary_binding(provider, Some(store), false)
            .await?
        && let Some(secondary) = binding.store.as_ref()
    {
        scan_principal(secondary, &binding.provider, hooks).await?;
    }
    Ok(())
}

async fn scan_principal(store: &Store, provider: &Provider, hooks: &Hooks) -> Result<()> {
    let reader = store.clone();
    let ids = tokio::task::spawn_blocking(move || Journal::threads(&reader)).await??;
    for id in ids {
        // A terminally dead-lettered admission-only block with no job
        // left must not wedge the thread silently (2026-12-23).
        let _ = clear_orphaned_admission(store, id);
        // A busy peer, a bad record or a failed request on one thread must
        // not suppress independent work on other threads.
        let _ = timeout(
            Duration::from_secs(1800),
            recover(store, id, provider, hooks),
        )
        .await;
    }
    Ok(())
}

pub(crate) fn start_worker(store: Store, provider: Provider, hooks: Hooks) {
    tokio::spawn(async move {
        loop {
            if scan(&store, &provider, &hooks).await.is_err() {
                eprintln!("Persistent turn recovery scan failed");
            }
            sleep(Duration::from_secs(3)).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::tests::completed;
    use crate::storage::tests::messages;
    use crate::storage::tests::with_store;

    fn entry(phase: Phase) -> Entry {
        Entry {
            admission_only: false,
            checkpointed: false,
            turn_id: Uuid::from_u128(1).to_string(),
            revision: 0,
            phase,
            lease_until: 100,
            attempts: 0,
        }
    }

    #[test]
    fn resume_backoff_spreads_attempts_over_minutes() {
        // Dead letter 111 burned 3 attempts in under a minute.
        assert_eq!(
            (0..=8).map(resume_backoff_secs).collect::<Vec<_>>(),
            vec![30, 30, 60, 120, 240, 480, 480, 480, 480]
        );
        assert!(MAX_RECOVERIES >= 8);
    }

    #[test]
    fn admission_drop_shortens_lease_without_proving_dispatch() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            let mut journal = Journal::open(store, id)?;
            let mut tools = entry(Phase::Tools);
            tools.admission_only = true;
            tools.lease_until = 100 + LEASE_SECS;
            let intent = boundary("intent", Some("cal\nendar"), Some("send"));
            journal.write(tools.clone(), Some(&serde_json::to_vec(&intent)?))?;
            let fence = Fence(Arc::new(Mutex::new(journal)));
            fence.release_with(|| 102);
            let reopened = Journal::open(store, id)?;
            let blocked = reopened.active().context("missing turn")?;
            assert_eq!(blocked.phase, Phase::Blocked);
            assert_eq!(tools.lease_until - blocked.lease_until, 13);
            assert_eq!(last_boundary(&reopened), Some(json!({
                "stage":"intent","server":"calendar","lastTool":"send"
            })));
            assert!(mcp::pending_call(&reopened, blocked).is_none());
            Ok(())
        })
    }

    #[test]
    fn dispatch_survives_expired_tools_reconciliation() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            let mut journal = Journal::open(store, id)?;
            let mut tools = entry(Phase::Tools);
            tools.admission_only = true;
            journal.write(tools, Some(br#"{"lastTool":"example"}"#))?;
            let blocked = reconcile(&mut journal, store, id, 101)?.context("missing turn")?;
            assert_eq!(blocked.phase, Phase::Blocked);
            assert_eq!(last_dispatch(&Journal::open(store, id)?), "example");
            Ok(())
        })
    }

    #[test]
    fn ordinary_admission_is_visible_across_workers_and_conflicts() -> Result<()> {
        crate::storage::tests::with_store(|store, id| {
            store.create(id)?;
            let peer = Store::new(store.root().parent().unwrap().to_path_buf())?;
            let mut a = Journal::open(store, id)?;
            let mut b = Journal::open(&peer, id)?;
            let mut first = entry(Phase::Running);
            first.admission_only = true;
            first.lease_until = Utc::now().timestamp() + LEASE_SECS;
            a.write(first.clone(), Some(b"{}"))?;
            let mut second = first.clone();
            second.turn_id = uuid::Uuid::new_v4().to_string();
            assert!(b.write(second, Some(b"{}")).is_err());
            assert_eq!(active_turn(&peer, id)?, Some(first.turn_id));
            Ok(())
        })
    }

    #[test]
    fn ordinary_expired_sampling_releases_but_uncertain_tools_block() -> Result<()> {
        crate::storage::tests::with_store(|store, id| {
            store.create(id)?;
            let mut journal = Journal::open(store, id)?;
            let mut run = entry(Phase::Running);
            run.admission_only = true;
            run.lease_until = 100;
            journal.write(run.clone(), Some(b"{}"))?;
            assert!(reconcile(&mut journal, store, id, 101)?.is_none());

            run.phase = Phase::Tools;
            journal.write(run, Some(b"{}"))?;
            let blocked = reconcile(&mut journal, store, id, 101)?.context("lost active turn")?;
            assert_eq!(blocked.phase, Phase::Blocked);
            assert!(blocked.admission_only);
            Ok(())
        })
    }

    #[test]
    fn reclaim_checks_the_receipt_even_when_cleanup_was_interrupted() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            let mut journal = Journal::open(store, id)?;
            journal.write(entry(Phase::Tools), Some(b"checkpoint"))?;
            assert_eq!(
                reconcile(&mut journal, store, id, 99)?.unwrap().phase,
                Phase::Tools
            );
            assert_eq!(
                reconcile(&mut journal, store, id, 100)?.unwrap().phase,
                Phase::Blocked
            );
            store.append(id, 0, &messages()?, &completed(1))?;
            assert!(reconcile(&mut journal, store, id, 101)?.is_none());
            assert!(Journal::open(store, id)?.active().is_none());
            Ok(())
        })
    }

    #[test]
    fn peer_takeover_fences_nested_calls_and_changed_history_blocks_rebasing() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            let ordinary = Guard::Ordinary(store.clone(), id, 0);
            ordinary.check()?;
            let mut journal = Journal::open(store, id)?;
            // Guard checks use the real clock; reconcile below uses a
            // future `now` to simulate lease expiry deterministically.
            let mut active = entry(Phase::Tools);
            active.lease_until = Utc::now().timestamp() + LEASE_SECS;
            journal.write(active, Some(b"checkpoint"))?;
            let old = Fence(Arc::new(Mutex::new(journal)));
            let nested = Guard::Persistent(old.clone());
            nested.check()?;
            assert!(ordinary.check().is_err());
            let mut peer = Journal::open(store, id)?;
            reconcile(&mut peer, store, id, Utc::now().timestamp() + 1000)?;
            assert!(nested.check().is_err());
            assert!(old.update(Some(Phase::Tools), None).is_err());
            peer.clear()?;
            ordinary.check()?;
            let mut running = entry(Phase::Running);
            running.lease_until = Utc::now().timestamp() + LEASE_SECS;
            peer.write(running, Some(b"new turn"))?;
            store.append(id, 0, &messages()?, &completed(2))?;
            assert_eq!(
                reconcile(&mut peer, store, id, Utc::now().timestamp() + 1000)?
                    .unwrap()
                    .phase,
                Phase::Blocked
            );
            peer.clear()?;
            assert!(ordinary.check().is_err());
            Ok(())
        })
    }

    #[test]
    fn admission_distinguishes_blocked_other_live_other_and_own_blocked() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            let own = Uuid::from_u128(1).to_string();
            let mut journal = Journal::open(store, id)?;
            // The 2026-12-22 shape: a completed/replied webhook turn
            // left an expired Tools entry that reconciles to Blocked.
            // Admission for the next message auto-reconciles a foreign
            // admission-only Blocked journal instead of dead-lettering
            // that message blocked_admission; nothing is replayed.
            let mut tools = entry(Phase::Tools);
            tools.admission_only = true;
            journal.write(tools, Some(br#"{"lastTool":"exec"}"#))?;
            precheck_admission(store, id, "other-turn")?;
            assert!(Journal::open(store, id)?.active().is_none());

            // A persistent Blocked entry is still an operator
            // decision: terminal BlockedTurn for another turn (never
            // TurnBusy, which retries forever), and the pre-check
            // falls through so the full path can send one notice and
            // dead-letter. Own Blocked stays UncertainWebhook.
            let mut journal = Journal::open(store, id)?;
            journal.write(entry(Phase::Blocked), Some(b"checkpoint"))?;
            let blocked = reconcile(&mut journal, store, id, 101)?;
            assert_eq!(blocked.as_ref().map(|e| e.phase), Some(Phase::Blocked));
            assert!(
                admission(blocked.clone(), "other-turn")
                    .unwrap_err()
                    .is::<BlockedTurn>()
            );
            assert!(
                admission(blocked, &own)
                    .unwrap_err()
                    .is::<UncertainWebhook>()
            );
            precheck_admission(store, id, "other-turn")?;
            precheck_admission(store, id, &own)?;
            assert!(Journal::open(store, id)?.active().is_some());
            journal.clear()?;

            // A live entry owned by another turn is contention:
            // TurnBusy from both the pre-check (no catalog open) and
            // admission proper.
            let mut live = entry(Phase::Running);
            live.admission_only = true;
            live.lease_until = Utc::now().timestamp() + LEASE_SECS;
            journal.write(live, Some(b"{}"))?;
            assert!(
                precheck_admission(store, id, "other-turn")
                    .unwrap_err()
                    .is::<TurnBusy>()
            );
            let live = reconcile(&mut journal, store, id, Utc::now().timestamp())?;
            assert!(admission(live, "other-turn").unwrap_err().is::<TurnBusy>());
            journal.clear()?;

            // No entry admits through both.
            precheck_admission(store, id, "other-turn")?;
            assert!(admission(None, "other-turn").is_ok());
            Ok(())
        })
    }

    #[test]
    fn terminal_clear_only_own_blocked_admission() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            let own = Uuid::from_u128(1).to_string();
            let mut tools = entry(Phase::Tools);
            tools.admission_only = true;
            // Own Blocked admission-only entry: cleared, nothing replayed.
            Journal::open(store, id)?.write(tools.clone(), Some(br#"{"lastTool":"exec"}"#))?;
            assert!(clear_terminal_admission(store, id, &own)?);
            assert!(Journal::open(store, id)?.active().is_none());

            // Another turn's entry is not ours to clear here; foreign
            // admission reconciliation owns that path.
            Journal::open(store, id)?.write(tools.clone(), Some(b"{}"))?;
            assert!(!clear_terminal_admission(store, id, "other-turn")?);
            assert!(Journal::open(store, id)?.active().is_some());
            Journal::open(store, id)?.clear()?;

            // Persistent Blocked checkpoint: operator decision, kept.
            Journal::open(store, id)?.write(entry(Phase::Blocked), Some(b"checkpoint"))?;
            assert!(!clear_terminal_admission(store, id, &own)?);
            assert!(Journal::open(store, id)?.active().is_some());
            Journal::open(store, id)?.clear()?;

            // Live admission entry: never cleared.
            let mut live = entry(Phase::Tools);
            live.admission_only = true;
            live.lease_until = Utc::now().timestamp() + LEASE_SECS;
            Journal::open(store, id)?.write(live, Some(b"{}"))?;
            assert!(!clear_terminal_admission(store, id, &own)?);
            assert!(Journal::open(store, id)?.active().is_some());
            Ok(())
        })
    }

    #[test]
    fn checkpointed_ordinary_expiry_is_retained_and_parks_foreign_child() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            let own = Uuid::from_u128(1).to_string();
            let mut journal = Journal::open(store, id)?;
            let mut run = entry(Phase::Running);
            run.admission_only = true;
            run.checkpointed = true;
            journal.write(run, Some(b"checkpoint"))?;
            let retained = reconcile(&mut journal, store, id, 101)?.context("lost checkpoint")?;
            assert_eq!(retained.phase, Phase::Ready);
            assert!(admission(Some(retained.clone()), &own).is_ok());
            assert!(
                admission(Some(retained), "child")
                    .unwrap_err()
                    .is::<TurnBusy>()
            );
            Ok(())
        })
    }

    #[test]
    fn checkpointed_tools_still_block_as_uncertain() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            let mut journal = Journal::open(store, id)?;
            let mut run = entry(Phase::Tools);
            run.admission_only = true;
            run.checkpointed = true;
            journal.write(run, Some(b"checkpoint"))?;
            let blocked = reconcile(&mut journal, store, id, 101)?.context("lost turn")?;
            assert_eq!(blocked.phase, Phase::Blocked);
            Ok(())
        })
    }

    #[test]
    fn an_exhausted_lease_does_not_restart_again() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            let mut journal = Journal::open(store, id)?;
            let mut active = entry(Phase::Running);
            active.attempts = MAX_RECOVERIES;
            journal.write(active, Some(b"checkpoint"))?;
            assert_eq!(
                reconcile(&mut journal, store, id, 100)?.unwrap().phase,
                Phase::Blocked
            );
            Ok(())
        })
    }
}
