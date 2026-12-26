//! Immutable records on a shared volume. Publishing a nonempty directory is
//! atomic on filesystems with POSIX rename semantics, including a local Wasmer
//! volume. A conflicting writer cannot replace an already committed directory.
use crate::reasoning::Effort;
use anyhow::{Context, Result, ensure};
use codex_core::CodexThread;
use codex_protocol::models::ResponseItem;
use codex_protocol::{ThreadId, ToolName};
use serde_json::Value;
use serde_json::value::RawValue;
use sha1::{Digest, Sha1};
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

pub(crate) const MAX_TURNS: usize = 1024;
const MAX_ITEMS: usize = 32_768;
// Physical transcript bytes across all immutable deltas. Compaction
// bounds active model context, never these bytes, so a long-lived
// thread grows monotonically: at 16 MiB the huge #codex thread
// (revision 82) filled up and every completed turn was rejected at
// history publication ("thread storage limit reached", 2026-12-22).
// 256 MiB keeps the 1024-turn cap the binding limit for ordinary
// turns while still bounding a single thread's volume footprint.
pub(crate) const MAX_BYTES: usize = 256 * 1024 * 1024;
const CHECKSUM_BYTES: usize = 20;
// Shared by the Code Mode adapter and durable records, including object overhead.
pub(crate) const MAX_SNAPSHOT_KEYS: usize = 1024;
pub(crate) const MAX_SNAPSHOT_BYTES: usize = 256 * 1024;

#[derive(Clone)]
pub struct Store {
    root: PathBuf,
    // Serializes heavyweight thread loads (full display load and
    // execution load) across every clone of this store. Concurrent
    // loads of the huge #codex thread (103 MB of records) each
    // materialized tens of MB; together they exceeded the WASIX
    // memory ceiling and the allocator aborted the instance
    // (2026-12-26 OOM loop). One load at a time keeps peak bounded
    // by a single load. Never held across a nested load: load paths
    // only call read_delta/read_projection internally.
    load_gate: Arc<Mutex<()>>,
    // Receipts are immutable per (thread, revision): records never
    // change and every append/rollback publishes a new revision, so
    // a cached entry keyed by the latest revision is exact. This
    // stops every webhook sweep/turn from rescanning all records
    // just to check whether a receipt already committed.
    receipts_cache: Arc<Mutex<HashMap<ThreadId, (usize, Vec<Value>)>>>,
}

#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub(crate) struct ThreadInfo {
    pub name: Option<String>,
    #[serde(alias = "gitInfo")]
    pub git_info: Value,
    pub forked_from: Option<String>,
    pub project_id: Option<String>,
    pub project_revision: usize,
    pub side_chat: bool,
    #[serde(alias = "daybreakEnabled")]
    pub daybreak_enabled: Option<bool>,
    #[serde(alias = "readThrough")]
    pub read_through: usize,
    #[serde(alias = "markedUnread")]
    pub marked_unread: bool,
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Attachment {
    pub id: String,
    pub attachment_type: String,
    pub identity_key: String,
    pub payload: Value,
    pub created_at: i64,
}

#[derive(Default)]
pub struct Snapshot {
    pub(crate) attachments: Vec<Attachment>,
    pub(crate) paginated: bool,
    pub(crate) info: ThreadInfo,
    // Project / section metadata is projected only for app-server display reads.
    pub(crate) section: Value,
    pub(crate) section_entered_at: Option<u64>,
    pub(crate) attached_to: Option<ThreadId>,
    pub revision: usize,
    pub archived: bool,
    pub receipts: Vec<Value>,
    // Physical revision and active model item count for each retained turn.
    pub(crate) retained: Vec<(usize, usize)>,
    pub created_at: Option<u64>,
    pub history: Vec<ResponseItem>,
    pub turns: Vec<Value>,
    pub code_mode: Option<Value>,
    pub(crate) effort: Option<Effort>,
    pub(crate) model: Option<String>,
    pub(crate) settings_generation: u64,
    // True when loaded via load_execution: history/receipts/retained are
    // complete, but `turns` holds only a projected stub of the last live
    // turn (upstream model-context load). Display paths must use load().
    pub(crate) model_context_only: bool,
    pub(crate) last_answer: Option<String>,
    pub(crate) load_stats: Option<LoadStats>,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct LoadStats {
    pub revisions_scanned: usize,
    pub bytes_scanned: usize,
    pub bytes_fully_parsed: usize,
    pub checkpoint_revision: Option<usize>,
    pub duration_ms: u64,
}

// Cumulative serialized bytes and model item count before this revision.
type Checkpoint = (usize, usize);

// The thread header covers empty threads. Each turn can override its
// effort/model in the same atomic publication as its transcript and Code
// Mode snapshot. Muse: named fields serialize as a map so skipped
// optional fields stay unambiguous; the derived deserializer still reads
// legacy positional arrays ([id, created, effort?] /
// [bytes, items, effort?, generation?]).
#[derive(serde::Serialize, serde::Deserialize)]
struct ThreadHeader {
    id: String,
    created_at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    effort: Option<Effort>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    model: Option<String>,
    #[serde(default)]
    paginated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    forked_from: Option<ThreadId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    project_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fork_context: Option<ForkContext>,
}

// The inherited prefix is immutable and private to this child. It consumes
// the usual history budget without inventing a completed child turn.
#[derive(serde::Serialize, serde::Deserialize)]
struct ForkContext {
    checkpoint: Checkpoint,
    checksum: [u8; CHECKSUM_BYTES],
}

#[derive(serde::Serialize, serde::Deserialize)]
struct TurnMetadata {
    bytes: usize,
    items: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    effort: Option<Effort>,
    #[serde(default, skip_serializing_if = "is_zero")]
    settings_generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    model: Option<String>,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

// Preserve legacy six-field records. A changed private Code Mode snapshot
// shares the checksum and atomic rename. Parse it separately so the outer
// record does not consume one level of the runtime's JSON recursion limit.
#[derive(serde::Deserialize)]
struct Record(
    String,
    usize,
    TurnMetadata,
    Vec<ResponseItem>,
    Vec<Option<bool>>,
    Value,
    #[serde(default, deserialize_with = "deserialize_snapshot")] Option<Value>,
);

// Missing means unchanged. An explicit null would silently discard a write
// if deserialized directly as Option<Box<RawValue>>.
fn deserialize_snapshot<'de, D: serde::Deserializer<'de>>(
    de: D,
) -> Result<Option<Value>, D::Error> {
    let raw: &RawValue = serde::Deserialize::deserialize(de)?;
    decode_snapshot(raw.get())
        .map(Some)
        .map_err(serde::de::Error::custom)
}

fn has_reserved_key(value: &Value) -> bool {
    match value {
        Value::Object(map) => map.iter().any(|(key, value)| {
            matches!(
                key.as_str(),
                "$serde_json::private::RawValue" | "$serde_json::private::Number"
            ) || has_reserved_key(value)
        }),
        Value::Array(items) => items.iter().any(has_reserved_key),
        _ => false,
    }
}

fn decode_snapshot(raw: &str) -> Result<Value> {
    ensure!(
        raw.len() <= MAX_SNAPSHOT_BYTES,
        "oversized Code Mode snapshot"
    );
    let value: Value = serde_json::from_str(raw)?;
    // A private serde_json tag in first position can be interpreted before
    // the map is visible here. Compare the writer's exact encoding as well,
    // catching rewritten tags and duplicate keys even in nested objects.
    ensure!(
        value
            .as_object()
            .is_some_and(|map| map.len() <= MAX_SNAPSHOT_KEYS)
            && !has_reserved_key(&value)
            && serde_json::to_string(&value)? == raw,
        "invalid Code Mode snapshot"
    );
    Ok(value)
}

pub(crate) fn encode_snapshot(value: &Value) -> Result<Box<RawValue>> {
    let raw = serde_json::value::to_raw_value(value)?;
    ensure!(
        &decode_snapshot(raw.get())? == value,
        "unstable Code Mode snapshot"
    );
    Ok(raw)
}

struct Delta {
    before: Checkpoint,
    after: Checkpoint,
    effort: Option<Effort>,
    model: Option<String>,
    settings_generation: u64,
    items: Vec<ResponseItem>,
    turn: Value,
    code_mode: Option<Value>,
}

// Muse: upstream model-context projection. Turn execution needs only
// these fields from a stored turn; bulky public items (command output,
// MCP results) are skipped during deserialization, mirroring upstream's
// projection step in thread-store model_context loading.
#[derive(serde::Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
struct TurnProjection {
    id: Option<String>,
    retain: Option<u64>,
    archive: Option<bool>,
    active: Option<u64>,
    history_checkpoint: bool,
    answer: Option<String>,
    completed_at: Option<u64>,
    webhook_follow_up_receipts: Vec<Value>,
    attach: Option<Value>,
    detach: Option<Value>,
    thread_info: Option<Value>,
    properties: Option<Value>,
    items: Vec<ItemKind>,
}

#[derive(serde::Deserialize)]
struct ItemKind {
    #[serde(rename = "type")]
    kind: String,
}

impl TurnProjection {
    fn is_compaction(&self) -> bool {
        matches!(self.items.as_slice(), [item] if item.kind == "contextCompaction")
    }
    fn is_checkpoint(&self) -> bool {
        self.is_compaction() || self.history_checkpoint
    }
}

struct Projection {
    revision: usize,
    before: Checkpoint,
    after: Checkpoint,
    record_bytes: usize,
    effort: Option<Effort>,
    model: Option<String>,
    settings_generation: u64,
    has_code_mode: bool,
    turn: TurnProjection,
}

impl Snapshot {
    fn apply(&mut self, delta: Delta) {
        self.effort = delta.effort.or(self.effort);
        if delta.model.is_some() {
            self.model = delta.model;
        }
        self.settings_generation = self.settings_generation.max(delta.settings_generation);
        if delta.code_mode.is_some() {
            self.code_mode = delta.code_mode;
        }
        if is_compaction(&delta.turn) || is_history_checkpoint(&delta.turn) {
            // A checkpoint replaces the active model context only. Keep
            // the entire public transcript available to thread/resume.
            self.history = delta.items;
        } else {
            self.history.extend(delta.items);
        }
        self.last_answer = delta.turn["answer"].as_str().map(str::to_owned);
        self.turns.push(delta.turn);
    }
}
impl ThreadInfo {
    fn for_fork(&self, id: ThreadId) -> Self {
        Self {
            forked_from: Some(id.to_string()),
            project_id: self.project_id.clone(),
            name: self.name.clone(),
            git_info: self.git_info.clone(),
            daybreak_enabled: self.daybreak_enabled,
            ..Self::default()
        }
    }
}

#[derive(Debug)]
pub(crate) struct StaleThread;

impl std::fmt::Display for StaleThread {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("stale thread")
    }
}

impl std::error::Error for StaleThread {}

impl Store {
    /// Require the mount itself to exist. A typo must not create a new store
    /// in the ephemeral filesystem when persistence was requested.
    pub fn new(root: PathBuf) -> Result<Self> {
        ensure!(
            root.is_absolute(),
            "storage requires an absolute volume path"
        );
        directory(&root)?;
        let root = root.join("codex-threads-v1");
        fs::create_dir_all(&root)?;
        directory(&root)?;
        Ok(Self {
            root,
            load_gate: Arc::new(Mutex::new(())),
            receipts_cache: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    #[cfg(test)]
    pub fn create(&self, id: ThreadId) -> Result<()> {
        self.create_with_settings(id, None, None)
    }

    pub(crate) fn create_with_settings(
        &self,
        id: ThreadId,
        effort: Option<Effort>,
        model: Option<String>,
    ) -> Result<()> {
        self.create_with_mode(id, effort, model, false)
    }

    pub(crate) fn create_with_mode(
        &self,
        id: ThreadId,
        effort: Option<Effort>,
        model: Option<String>,
        paginated: bool,
    ) -> Result<()> {
        self.create_in_project(id, effort, model, paginated, None)
    }

    pub(crate) fn create_in_project(
        &self,
        id: ThreadId,
        effort: Option<Effort>,
        model: Option<String>,
        paginated: bool,
        project_id: Option<String>,
    ) -> Result<()> {
        let key = id.to_string();
        self.publish(
            &self.root.join(&key),
            &serde_json::to_vec(&ThreadHeader {
                id: key.clone(),
                created_at: crate::millis() / 1000,
                effort,
                model,
                paginated,
                forked_from: None,
                project_id,
                fork_context: None,
            })?,
        )
    }

    pub(crate) fn create_child(
        &self,
        id: ThreadId,
        model: String,
        history: &[ResponseItem],
    ) -> Result<()> {
        if history.is_empty() {
            return self.create_with_settings(id, None, Some(model));
        }
        let bytes = serde_json::to_vec(&(history, output_flags(history)))?;
        ensure!(
            bytes.len() < MAX_BYTES && history.len() <= MAX_ITEMS - 2,
            "fork context too large"
        );
        let header = ThreadHeader {
            id: id.to_string(),
            created_at: crate::millis() / 1000,
            model: Some(model),
            effort: None,
            paginated: false,
            project_id: None,
            forked_from: None,
            fork_context: Some(ForkContext {
                checkpoint: (bytes.len(), history.len()),
                checksum: Sha1::digest(&bytes).into(),
            }),
        };
        self.publish_with_context(
            &self.root.join(id.to_string()),
            &serde_json::to_vec(&header)?,
            Some(&bytes),
        )
    }

    pub fn load(&self, id: ThreadId) -> Result<Snapshot> {
        let _gate = self
            .load_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let (path, header) = self.thread_path(id)?;
        let (created_at, effort, model) = (header.created_at, header.effort, header.model);
        // Visit every slot through the highest one seen. A missing record or
        // gap must fail the resume, never silently truncate the conversation.
        let mut latest = 0;
        for (index, entry) in fs::read_dir(&path)?.enumerate() {
            ensure!(
                index <= MAX_TURNS + usize::from(header.fork_context.is_some()),
                "too many thread entries"
            );
            let name = entry?.file_name();
            if name == "record" || (name == "context" && header.fork_context.is_some()) {
                continue;
            }
            let revision = positive_id(name.to_str().context("invalid revision name")?)?;
            ensure!(revision <= MAX_TURNS, "invalid thread revision");
            latest = latest.max(revision);
        }
        // Two passes, like load_execution. Pass 1 streams projections
        // to find the live set (rollback applied) and the newest
        // checkpoint. Pass 2 fully parses live deltas only, applying
        // each before reading the next. The old single pass retained
        // every delta of the thread in memory at once; on the huge
        // #codex thread (103 MB of records) that retention, on top of
        // the public transcript, is what pushed full resumes past the
        // WASIX memory ceiling (2026-12-26).
        let mut projections: Vec<Projection> = Vec::with_capacity(latest);
        let mut expected_after: Option<Checkpoint> = None;
        for revision in (1..=latest).rev() {
            let proj = read_projection(&path, id, revision)?;
            if let Some(after) = expected_after {
                ensure!(proj.after == after, "inconsistent thread history");
            }
            expected_after = Some(proj.before);
            projections.push(proj);
        }
        let fork_checkpoint = header.fork_context.as_ref().map(|f| f.checkpoint);
        ensure!(
            expected_after.unwrap_or(fork_checkpoint.unwrap_or((0, 0)))
                == fork_checkpoint.unwrap_or((0, 0)),
            "inconsistent thread history"
        );
        projections.reverse();
        let mut snapshot = Snapshot {
            created_at: Some(created_at),
            paginated: header.paginated,
            info: ThreadInfo {
                forked_from: header.forked_from.map(|v| v.to_string()),
                project_id: header.project_id,
                ..Default::default()
            },
            effort,
            model,
            ..Snapshot::default()
        };
        let mut live: Vec<usize> = Vec::new();
        for (index, proj) in projections.iter().enumerate() {
            if let Some(keep) = proj.turn.retain {
                ensure!(keep <= live.len() as u64, "invalid rollback");
                live.truncate(keep as usize);
                snapshot.retained.truncate(keep as usize);
                ensure!(
                    proj.after.1 == live.last().map_or(0, |&i| projections[i].after.1),
                    "bad checkpoint"
                );
                snapshot.archived = proj.turn.archive.context("archive flag")?;
                if let Some(rows) = &proj.turn.attach {
                    snapshot
                        .attachments
                        .extend(serde_json::from_value::<Vec<Attachment>>(rows.clone())?);
                }
                if let Some(removed) = &proj.turn.detach {
                    snapshot.attachments.retain(|a| removed != &a.id);
                }
                if let Some(info) = proj
                    .turn
                    .thread_info
                    .as_ref()
                    .or(proj.turn.properties.as_ref())
                {
                    let mut next: ThreadInfo = serde_json::from_value(info.clone())?;
                    next.forked_from = next.forked_from.or(snapshot.info.forked_from.take());
                    snapshot.info = next;
                    ensure!(
                        snapshot.info.read_through <= proj.revision,
                        "invalid read receipt"
                    );
                }
            } else {
                ensure!(!snapshot.archived, "archived thread");
                snapshot.receipts.push(Value::String(
                    proj.turn.id.clone().context("missing turn ID")?,
                ));
                snapshot.receipts.extend(
                    proj.turn
                        .webhook_follow_up_receipts
                        .iter()
                        .filter(|v| v.is_string())
                        .cloned(),
                );
                snapshot.retained.push((proj.revision, proj.after.1));
                live.push(index);
            }
        }
        let checkpoint_at = live
            .iter()
            .rposition(|&i| projections[i].turn.is_checkpoint());
        if checkpoint_at.is_none()
            && let Some(prefix) = header.fork_context
        {
            let bytes = read_record(&path.join("context"), MAX_BYTES)?;
            ensure!(
                prefix.checksum[..] == Sha1::digest(&bytes)[..],
                "corrupt fork context"
            );
            let (mut history, flags): (Vec<ResponseItem>, Vec<Option<bool>>) =
                serde_json::from_slice(&bytes)?;
            restore_flags(&mut history, flags)?;
            ensure!(
                (bytes.len(), history.len()) == prefix.checkpoint,
                "invalid fork context"
            );
            snapshot.history = history;
        }
        for (position, &index) in live.iter().enumerate() {
            let proj = &projections[index];
            let mut delta = read_delta(&path, id, proj.revision, MAX_BYTES)?;
            ensure!(
                delta.before == proj.before && delta.after == proj.after,
                "inconsistent thread history"
            );
            snapshot.effort = delta.effort.or(snapshot.effort);
            if delta.model.is_some() {
                snapshot.model = delta.model.take();
            }
            snapshot.settings_generation =
                snapshot.settings_generation.max(delta.settings_generation);
            if delta.code_mode.is_some() {
                snapshot.code_mode = delta.code_mode.take();
            }
            snapshot.last_answer = delta.turn["answer"].as_str().map(str::to_owned);
            let items = std::mem::take(&mut delta.items);
            if checkpoint_at.is_some() && position < checkpoint_at.unwrap() {
                // Pre-checkpoint items never reach the model or the
                // transcript history; drop them unapplied.
            } else if is_compaction(&delta.turn) || is_history_checkpoint(&delta.turn) {
                snapshot.history = items;
            } else {
                snapshot.history.extend(items);
            }
            snapshot.turns.push(delta.turn);
        }
        snapshot.revision = latest;
        self.cache_receipts(id, latest, &snapshot.receipts);
        Ok(snapshot)
    }

    fn latest_revision(&self, path: &Path, header: &ThreadHeader) -> Result<usize> {
        let mut latest = 0;
        for (index, entry) in fs::read_dir(path)?.enumerate() {
            ensure!(
                index <= MAX_TURNS + usize::from(header.fork_context.is_some()),
                "too many thread entries"
            );
            let name = entry?.file_name();
            if name == "record" || (name == "context" && header.fork_context.is_some()) {
                continue;
            }
            let revision = positive_id(name.to_str().context("invalid revision name")?)?;
            ensure!(revision <= MAX_TURNS, "invalid thread revision");
            latest = latest.max(revision);
        }
        Ok(latest)
    }

    /// Upstream model-context load, adapted to revision deltas.
    ///
    /// Upstream resume reverse-scans the rollout and stops at the newest
    /// compaction checkpoint, returning only that checkpoint plus what
    /// follows; pre-checkpoint history is never parsed. Our records are
    /// per-revision deltas with fork-specific control records (rollback,
    /// archive, info, attachments) and receipts that upstream keeps in
    /// SQLite, so we reverse-scan a small projection of every revision
    /// (checksum and chain still validated, bulky items skipped), replay
    /// the projections to find the live set, then fully parse model items
    /// only from the latest live checkpoint onward. Full-fidelity load()
    /// remains for display, rollback, fork, and search paths.
    pub fn load_execution(&self, id: ThreadId) -> Result<Snapshot> {
        let _gate = self
            .load_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let started = std::time::Instant::now();
        let (path, header) = self.thread_path(id)?;
        let latest = self.latest_revision(&path, &header)?;
        let fork_checkpoint = header.fork_context.as_ref().map(|f| f.checkpoint);
        // Reverse scan, newest first, projections only.
        let mut projections: Vec<Projection> = Vec::with_capacity(latest);
        let mut bytes_scanned = 0usize;
        let mut expected_after: Option<Checkpoint> = None;
        for revision in (1..=latest).rev() {
            let proj = read_projection(&path, id, revision)?;
            if let Some(after) = expected_after {
                ensure!(proj.after == after, "inconsistent thread history");
            }
            expected_after = Some(proj.before);
            bytes_scanned += proj.record_bytes;
            projections.push(proj);
        }
        ensure!(
            expected_after.unwrap_or(fork_checkpoint.unwrap_or((0, 0)))
                == fork_checkpoint.unwrap_or((0, 0)),
            "inconsistent thread history"
        );
        projections.reverse();
        let mut snapshot = Snapshot {
            created_at: Some(header.created_at),
            paginated: header.paginated,
            info: ThreadInfo {
                forked_from: header.forked_from.map(|v| v.to_string()),
                project_id: header.project_id.clone(),
                ..Default::default()
            },
            effort: header.effort,
            model: header.model.clone(),
            model_context_only: true,
            ..Snapshot::default()
        };
        // Replay projections forward for live set and fork-specific state.
        let mut live: Vec<usize> = Vec::new(); // indices into projections
        let mut code_mode_revision: Option<usize> = None;
        for (index, proj) in projections.iter().enumerate() {
            if let Some(keep) = proj.turn.retain {
                ensure!(keep <= live.len() as u64, "invalid rollback");
                live.truncate(keep as usize);
                snapshot.retained.truncate(keep as usize);
                ensure!(
                    proj.after.1 == live.last().map_or(0, |&i| projections[i].after.1),
                    "bad checkpoint"
                );
                snapshot.archived = proj.turn.archive.context("archive flag")?;
                if let Some(rows) = &proj.turn.attach {
                    snapshot
                        .attachments
                        .extend(serde_json::from_value::<Vec<Attachment>>(rows.clone())?);
                }
                if let Some(removed) = &proj.turn.detach {
                    snapshot.attachments.retain(|a| removed != &a.id);
                }
                if let Some(info) = proj
                    .turn
                    .thread_info
                    .as_ref()
                    .or(proj.turn.properties.as_ref())
                {
                    let mut next: ThreadInfo = serde_json::from_value(info.clone())?;
                    next.forked_from = next.forked_from.or(snapshot.info.forked_from.take());
                    snapshot.info = next;
                    ensure!(
                        snapshot.info.read_through <= proj.revision,
                        "invalid read receipt"
                    );
                }
            } else {
                ensure!(!snapshot.archived, "archived thread");
                snapshot.receipts.push(Value::String(
                    proj.turn.id.clone().context("missing turn ID")?,
                ));
                snapshot.receipts.extend(
                    proj.turn
                        .webhook_follow_up_receipts
                        .iter()
                        .filter(|v| v.is_string())
                        .cloned(),
                );
                snapshot.retained.push((proj.revision, proj.after.1));
                live.push(index);
            }
        }
        // Settings/code-mode come from live deltas only, as in load().
        for &index in &live {
            let proj = &projections[index];
            if proj.effort.is_some() {
                snapshot.effort = proj.effort;
            }
            if proj.model.is_some() {
                snapshot.model = proj.model.clone();
            }
            snapshot.settings_generation =
                snapshot.settings_generation.max(proj.settings_generation);
            if proj.has_code_mode {
                code_mode_revision = Some(proj.revision);
            }
            snapshot.last_answer = proj.turn.answer.clone();
        }
        if let Some(&last) = live.last() {
            let proj = &projections[last];
            snapshot.turns = vec![serde_json::json!({
                "id": proj.turn.id, "status": "completed",
                "completedAt": proj.turn.completed_at,
                "answer": proj.turn.answer,
                "items": proj.turn.items.iter().map(|i| serde_json::json!({"type": i.kind})).collect::<Vec<_>>(),
            })];
        }
        // Stop at the newest live checkpoint: fully parse only from there.
        let checkpoint_at = live
            .iter()
            .rposition(|&i| projections[i].turn.is_checkpoint());
        let parse_from = checkpoint_at.unwrap_or(0);
        let mut bytes_fully_parsed = 0usize;
        if checkpoint_at.is_none() {
            if let Some(prefix) = &header.fork_context {
                let bytes = read_record(&path.join("context"), MAX_BYTES)?;
                ensure!(
                    prefix.checksum[..] == Sha1::digest(&bytes)[..],
                    "corrupt fork context"
                );
                let (mut history, flags): (Vec<ResponseItem>, Vec<Option<bool>>) =
                    serde_json::from_slice(&bytes)?;
                restore_flags(&mut history, flags)?;
                ensure!(
                    (bytes.len(), history.len()) == prefix.checkpoint,
                    "invalid fork context"
                );
                bytes_fully_parsed += bytes.len();
                snapshot.history = history;
            }
        }
        for (position, &index) in live.iter().enumerate().skip(parse_from) {
            let revision = projections[index].revision;
            let delta = read_delta(&path, id, revision, MAX_BYTES)?;
            bytes_fully_parsed += projections[index].record_bytes;
            if position == parse_from && checkpoint_at.is_some() {
                snapshot.history = delta.items;
            } else if is_compaction(&delta.turn) || is_history_checkpoint(&delta.turn) {
                snapshot.history = delta.items;
            } else {
                snapshot.history.extend(delta.items);
            }
            if delta.code_mode.is_some() {
                snapshot.code_mode = delta.code_mode;
            }
        }
        if snapshot.code_mode.is_none() {
            if let Some(revision) = code_mode_revision {
                // Latest live Code Mode snapshot predates the checkpoint.
                let delta = read_delta(&path, id, revision, MAX_BYTES)?;
                bytes_fully_parsed += projections[revision - 1].record_bytes;
                snapshot.code_mode = delta.code_mode;
            }
        }
        snapshot.revision = latest;
        let stats = LoadStats {
            revisions_scanned: latest,
            bytes_scanned,
            bytes_fully_parsed,
            checkpoint_revision: checkpoint_at.map(|at| projections[live[at]].revision),
            duration_ms: started.elapsed().as_millis() as u64,
        };
        println!(
            "thread load_execution id={id} revisions={} bytes_scanned={} bytes_parsed={} checkpoint={:?} duration_ms={}",
            stats.revisions_scanned,
            stats.bytes_scanned,
            stats.bytes_fully_parsed,
            stats.checkpoint_revision,
            stats.duration_ms
        );
        snapshot.load_stats = Some(stats);
        self.cache_receipts(id, latest, &snapshot.receipts);
        Ok(snapshot)
    }

    /// Receipts and revision only, via the projection scan. Webhook,
    /// scheduler, and recovery callers check this on every turn and must
    /// not pay a full-history parse for it.
    fn cache_receipts(&self, id: ThreadId, revision: usize, receipts: &[Value]) {
        if let Ok(mut cache) = self.receipts_cache.lock() {
            cache.insert(id, (revision, receipts.to_vec()));
        }
    }

    pub fn load_receipts(&self, id: ThreadId) -> Result<(Vec<Value>, usize)> {
        let (path, header) = self.thread_path(id)?;
        let latest = self.latest_revision(&path, &header)?;
        // A cached entry is exact only while every revision slot is
        // still present: a gap (deleted record) must fail like the
        // uncached scan, never serve receipts for a truncated thread.
        let slots = fs::read_dir(&path)?.count();
        let complete = slots == latest + 1 + usize::from(header.fork_context.is_some());
        if complete
            && let Ok(cache) = self.receipts_cache.lock()
            && let Some((revision, receipts)) = cache.get(&id)
            && *revision == latest
        {
            return Ok((receipts.clone(), latest));
        }
        let mut receipts = Vec::new();
        for revision in (1..=latest).rev() {
            let proj = read_projection(&path, id, revision)?;
            if proj.turn.retain.is_none() {
                receipts.extend(
                    proj.turn
                        .webhook_follow_up_receipts
                        .iter()
                        .filter(|v| v.is_string())
                        .cloned()
                        .rev(),
                );
                receipts.push(Value::String(proj.turn.id.context("missing turn ID")?));
            }
        }
        receipts.reverse();
        self.cache_receipts(id, latest, &receipts);
        Ok((receipts, latest))
    }

    // A metadata edit competes with turns and rollback for the same revision
    // without inserting a fake turn into the public or model transcript.
    pub(crate) fn save_info(
        &self,
        id: ThreadId,
        revision: usize,
        retained: &[(usize, usize)],
        info: &ThreadInfo,
    ) -> Result<()> {
        let control = serde_json::json!({
            "id": ThreadId::new(), "retain": retained.len(),
            "active": retained.last().map_or(0, |r| r.1), "archive": false, "threadInfo": info,
        });
        self.append(id, revision, &[], &control)
    }

    // A memory fork replays only the committed prefix. Model and effort
    // carry over, but pending settings belong to the source thread.
    pub(crate) fn ephemeral_fork(
        &self,
        id: ThreadId,
        source: &Snapshot,
        keep: usize,
    ) -> Result<Snapshot> {
        let (path, header) = self.thread_path(id)?;
        let mut branch = Snapshot {
            created_at: Some(crate::millis() / 1000),
            paginated: source.paginated,
            effort: header.effort,
            model: header.model,
            info: source.info.for_fork(id),
            ..Default::default()
        };
        for &(revision, count) in source.retained.get(..keep).context("invalid boundary")? {
            let delta = read_delta(&path, id, revision, MAX_BYTES)?;
            branch.revision += 1;
            branch.retained.push((branch.revision, count));
            branch.apply(delta);
        }
        branch.settings_generation = 0;
        Ok(branch)
    }

    // Replay only retained deltas when branching. Publish the entire new
    // directory at once so an interrupted fork never becomes visible.
    pub fn change(
        &self,
        id: ThreadId,
        snapshot: &Snapshot,
        keep: usize,
        archive: bool,
        fork: bool,
    ) -> Result<ThreadId> {
        ensure!(keep <= snapshot.turns.len(), "invalid boundary");
        let revisions = &snapshot.retained[..keep];
        if !fork {
            let active = revisions.last().map_or(0, |r| r.1);
            let control = serde_json::json!({"id":ThreadId::new(),"retain":keep,"active":active,"archive":archive});
            self.append(id, snapshot.revision, &[], &control)?;
            return Ok(id);
        }
        self.fork_thread(id, snapshot, keep, false)
    }

    pub(crate) fn fork_thread(
        &self,
        id: ThreadId,
        snapshot: &Snapshot,
        keep: usize,
        side_chat: bool,
    ) -> Result<ThreadId> {
        let (path, header) = self.thread_path(id)?;
        let (initial_effort, initial_model) = (header.effort, header.model);
        let revisions = snapshot.retained.get(..keep).context("bad fork boundary")?;
        let target = ThreadId::new();
        let stage = Store {
            root: self.root.join(format!(".fork-{target}")),
            load_gate: Arc::new(Mutex::new(())),
            receipts_cache: Arc::new(Mutex::new(HashMap::new())),
        };
        fs::create_dir(&stage.root)?;
        let result = (|| -> Result<()> {
            stage.create_with_mode(target, initial_effort, initial_model, snapshot.paginated)?;
            for (index, (revision, _)) in revisions.iter().copied().enumerate() {
                let d = read_delta(&path, id, revision, MAX_BYTES)?;
                // Replay the retained selection; pending overlays and
                // their generations do not cross a fork.
                stage.append_with_settings(
                    target,
                    index,
                    &d.items,
                    &d.turn,
                    d.code_mode.as_ref(),
                    d.effort,
                    0,
                    d.model,
                )?;
            }
            let mut info = snapshot.info.for_fork(id);
            info.side_chat = side_chat;
            let mut copy = snapshot.attachments.clone();
            for a in &mut copy {
                a.id = uuid::Uuid::now_v7().to_string();
                a.created_at = chrono::Utc::now().timestamp();
            }
            let control = serde_json::json!({"id":ThreadId::new(), "retain":keep,
                "active":revisions.last().map_or(0,|r|r.1), "archive":false, "threadInfo":info, "attach":copy});
            stage.append(target, keep, &[], &control)?;
            fs::rename(
                stage.root.join(target.to_string()),
                self.root.join(target.to_string()),
            )?;
            Ok(())
        })();
        let _ = fs::remove_dir_all(&stage.root);
        result?;
        Ok(target)
    }

    pub(crate) fn delete(&self, id: ThreadId, revision: usize) -> Result<()> {
        self.delete_group(&[(id, revision)])
    }

    // Fence each member with a rename. If a concurrent writer won any
    // revision, restore all previously staged threads before returning.
    pub(crate) fn delete_group(&self, members: &[(ThreadId, usize)]) -> Result<()> {
        let mut retired = Vec::new();
        let mut dependents = Vec::new();
        let result = (|| -> Result<()> {
            for &(id, revision) in members {
                let key = id.to_string();
                let path = self.root.join(&key);
                let stage = self.root.join(format!(".delete-{}", ThreadId::new()));
                fs::rename(&path, &stage)?;
                let next = stage.join((revision + 1).to_string());
                retired.push((path, stage));
                ensure!(!next.try_exists()?, "stale thread revision");
                for root in [
                    self.heartbeat_root(),
                    self.recovery_root(),
                    self.root.join("children"),
                    self.root.join("pending-settings-v1"),
                    self.root.join("queues-v1"),
                ] {
                    if root.try_exists()? {
                        directory(&root)?;
                        let child = root.join(&key);
                        if child.try_exists()? {
                            directory(&child)?;
                            dependents.push(child);
                        }
                    }
                }
            }
            Ok(())
        })();
        if let Err(err) = result {
            for (path, stage) in retired.iter().rev() {
                fs::rename(stage, path)?;
            }
            return Err(err);
        }
        for child in dependents {
            remove_tree(&child)?;
        }
        for (_, stage) in retired {
            remove_tree(&stage)?;
        }
        Ok(())
    }

    /// Store root (`<CODEX_STATE_DIR>/codex-threads-v1`), for db/query.
    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    pub fn ids(&self) -> Result<Vec<ThreadId>> {
        let mut ids = Vec::new();
        for entry in fs::read_dir(&self.root)? {
            let name = entry?.file_name();
            if let Some(name) = name.to_str()
                && let Ok(id) = ThreadId::from_string(name)
                && name == id.to_string()
            {
                ids.push(id);
            }
        }
        Ok(ids)
    }

    pub fn child_store(&self, parent: ThreadId) -> Result<Self> {
        let root = self.root.join("children").join(parent.to_string());
        fs::create_dir_all(&root)?;
        Self::new(root)
    }

    pub fn append(
        &self,
        id: ThreadId,
        expected_revision: usize,
        items: &[ResponseItem],
        turn: &Value,
    ) -> Result<()> {
        self.append_with_state(id, expected_revision, items, turn, None, None)
    }

    pub(crate) fn append_with_state(
        &self,
        id: ThreadId,
        expected_revision: usize,
        items: &[ResponseItem],
        turn: &Value,
        code_mode: Option<&Value>,
        effort: Option<Effort>,
    ) -> Result<()> {
        self.append_with_settings(
            id,
            expected_revision,
            items,
            turn,
            code_mode,
            effort,
            0,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn append_with_settings(
        &self,
        id: ThreadId,
        expected_revision: usize,
        items: &[ResponseItem],
        turn: &Value,
        code_mode: Option<&Value>,
        effort: Option<Effort>,
        settings_generation: u64,
        model: Option<String>,
    ) -> Result<()> {
        ensure!(expected_revision < MAX_TURNS, "thread turn limit reached");
        let (path, header) = self.thread_path(id)?;
        let revision = expected_revision + 1;
        let destination = path.join(revision.to_string());
        // One read of the prior turn suffices, regardless of thread length.
        let before = if expected_revision == 0 {
            header
                .fork_context
                .map_or((0, 0), |prefix| prefix.checkpoint)
        } else {
            let prior = read_delta(&path, id, expected_revision, MAX_BYTES)?;
            ensure!(
                prior.turn["archive"] != true
                    || turn["archive"] == false
                    || turn.get("attach").is_some()
                    || turn.get("detach").is_some(),
                "archived thread"
            );
            ensure!(turn["id"] != prior.turn["id"], "repeated turn ID");
            prior.after
        };
        validate(before, items, turn)?;
        let metadata = TurnMetadata {
            bytes: before.0,
            items: before.1,
            effort,
            settings_generation,
            model,
        };
        let success = output_flags(items);
        let mut bytes = vec![0; CHECKSUM_BYTES];
        if let Some(snapshot) = code_mode {
            ensure!(!is_compaction(turn), "unexpected compaction state");
            let snapshot = encode_snapshot(snapshot)?;
            serde_json::to_writer(
                &mut bytes,
                &(
                    id.to_string(),
                    revision,
                    metadata,
                    items,
                    success,
                    turn,
                    snapshot,
                ),
            )?;
        } else {
            serde_json::to_writer(
                &mut bytes,
                &(id.to_string(), revision, metadata, items, success, turn),
            )?;
        }
        ensure!(
            bytes.len() <= MAX_BYTES - before.0,
            "thread storage limit reached"
        );
        // Detect accidental corruption even if the modified JSON still parses.
        // This checksum is not an authentication mechanism.
        let (checksum, payload) = bytes.split_at_mut(CHECKSUM_BYTES);
        checksum.copy_from_slice(&Sha1::digest(payload));
        self.publish(&destination, &bytes)
    }

    /// Turn ID published at `revision`, if that slot is committed.
    /// Lets a retried history publication tell "already published"
    /// (a peer or an earlier attempt won) from a real failure.
    pub(crate) fn turn_id_at(&self, id: ThreadId, revision: usize) -> Option<String> {
        let path = self.root.join(id.to_string());
        if !path.join(revision.to_string()).try_exists().ok()? {
            return None;
        }
        read_delta(&path, id, revision, MAX_BYTES)
            .ok()
            .and_then(|delta| delta.turn["id"].as_str().map(str::to_owned))
    }

    fn thread_path(&self, id: ThreadId) -> Result<(PathBuf, ThreadHeader)> {
        let path = self.root.join(id.to_string());
        let record = read_record(&path, 1024)?;
        // An earlier WASIX fork encoded history mode and the parent in
        // a fourth tuple slot. Keep both that and legacy settings headers readable.
        let header: ThreadHeader = match serde_json::from_slice(&record) {
            Ok(header) => header,
            Err(_) => {
                let (id, created_at, effort, (paginated, forked_from)) =
                    serde_json::from_slice(&record)?;
                ThreadHeader {
                    id,
                    created_at,
                    effort,
                    paginated,
                    forked_from,
                    project_id: None,
                    fork_context: None,
                    model: None,
                }
            }
        };
        ensure!(header.id == id.to_string(), "wrong thread header");
        if let Some(prefix) = &header.fork_context {
            let (bytes, items) = prefix.checkpoint;
            ensure!(
                bytes < MAX_BYTES && items <= MAX_ITEMS - 2,
                "invalid fork checkpoint"
            );
        }
        Ok((path, header))
    }

    // A stale interactive client may have missed a revert or archive.
    // Never sample with the superseded context in that case.
    pub fn check_controls(&self, id: ThreadId, revision: usize) -> Result<()> {
        let path = self.root.join(id.to_string());
        directory(&path)?;
        for next in revision + 1..=MAX_TURNS {
            if !path.join(next.to_string()).try_exists()? {
                break;
            }
            let delta = read_delta(&path, id, next, MAX_BYTES)?;
            ensure!(delta.turn.get("retain").is_none(), "thread changed");
        }
        Ok(())
    }

    // Don't run unattended tools against a snapshot already known to be stale
    // or full. The commit still arbitrates changes made during inference.
    pub(crate) fn check_writable(&self, id: ThreadId, revision: usize, items: usize) -> Result<()> {
        ensure!(
            revision < MAX_TURNS && items <= MAX_ITEMS - 2,
            "thread full"
        );
        let path = self.root.join(id.to_string());
        directory(&path)?;
        ensure!(
            !path.join((revision + 1).to_string()).try_exists()?,
            StaleThread
        );
        Ok(())
    }

    /// Durably claim a webhook turn before sampling, so concurrent Edge
    /// replicas and producer retries cannot run it twice. A claim older
    /// than `stale_after` seconds may be taken over (the prior attempt is
    /// presumed dead); the committed turn remains the final receipt.
    pub(crate) fn claim_webhook(&self, turn_id: &str, now: u64, stale_after: u64) -> Result<bool> {
        ensure!(
            !turn_id.is_empty()
                && turn_id.len() <= 128
                && turn_id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-'),
            "invalid webhook claim id"
        );
        let root = self.root.join("webhook-claims-v1");
        fs::create_dir_all(&root)?;
        let destination = root.join(turn_id);
        if self.publish(&destination, &now.to_be_bytes()).is_ok() {
            return Ok(true);
        }
        let claimed_at = read_record(&destination, 16)
            .ok()
            .and_then(|bytes| <[u8; 8]>::try_from(bytes.as_slice()).ok())
            .map(u64::from_be_bytes);
        match claimed_at {
            Some(at) if now.saturating_sub(at) > stale_after => {
                let _ = fs::remove_dir_all(&destination);
                Ok(self.publish(&destination, &now.to_be_bytes()).is_ok())
            }
            _ => Ok(false),
        }
    }

    pub(crate) fn release_webhook_claim(&self, turn_id: &str) {
        let _ = fs::remove_dir_all(self.root.join("webhook-claims-v1").join(turn_id));
    }

    /// Refresh a claim's timestamp while its background turn is queued or
    /// running, so the stale-takeover window only fires for dead workers.
    pub(crate) fn touch_webhook_claim(&self, turn_id: &str, now: u64) {
        let path = self
            .root
            .join("webhook-claims-v1")
            .join(turn_id)
            .join("record");
        if let Ok(mut file) = fs::OpenOptions::new().write(true).open(&path) {
            let _ = file.write_all(&now.to_be_bytes());
            let _ = file.sync_all();
        }
    }

    /// Persist an accepted webhook job before acking the producer. The
    /// ack is early (the turn runs in the background), so the payload
    /// must survive the instance for a later sweep to replay it.
    pub(crate) fn save_webhook_job(&self, turn_id: &str, bytes: &[u8]) -> Result<()> {
        ensure!(
            !turn_id.is_empty()
                && turn_id.len() <= 128
                && turn_id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                && bytes.len() <= 64 * 1024,
            "invalid webhook job"
        );
        let root = self.root.join("webhook-jobs-v1");
        fs::create_dir_all(&root)?;
        // Already persisted (retry after a crash between save and ack).
        if root.join(turn_id).exists() {
            return Ok(());
        }
        self.publish(&root.join(turn_id), bytes)
    }

    pub(crate) fn read_webhook_job(&self, id: &str) -> Result<Option<Value>> {
        // Only UUIDs from the thread journal or the authenticated router.
        ensure!(
            uuid::Uuid::parse_str(id)?.to_string() == id,
            "invalid webhook job ID"
        );
        let path = self.root.join("webhook-jobs-v1").join(id);
        if !path.try_exists()? {
            return Ok(None);
        }
        match read_record(&path, 64 * 1024) {
            Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
            Err(_) if !path.try_exists()? => Ok(None), // job completed during the lookup
            Err(error) => Err(error),
        }
    }

    pub(crate) fn delete_webhook_job(&self, turn_id: &str) {
        let _ = fs::remove_dir_all(self.root.join("webhook-jobs-v1").join(turn_id));
    }

    /// All persisted webhook jobs as (turn_id, payload bytes). Unreadable
    /// entries are skipped; the claim arbitrates who may run each job.
    pub(crate) fn webhook_jobs(&self) -> Vec<(String, Vec<u8>)> {
        let root = self.root.join("webhook-jobs-v1");
        let Ok(entries) = fs::read_dir(&root) else {
            return Vec::new();
        };
        entries
            .filter_map(|entry| entry.ok())
            .filter_map(|entry| {
                let name = entry.file_name().into_string().ok()?;
                let bytes = read_record(&entry.path(), 64 * 1024).ok()?;
                Some((name, bytes))
            })
            .collect()
    }

    fn valid_turn_id(turn_id: &str) -> Result<()> {
        ensure!(
            !turn_id.is_empty()
                && turn_id.len() <= 128
                && turn_id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-'),
            "invalid webhook turn id"
        );
        Ok(())
    }

    /// Persisted count of how many times a webhook job has been
    /// spawned (initial delivery plus sweep replays). Each spawn
    /// publishes the next numbered slot; the rename arbitrates
    /// replicas, and the count survives instance death, so a
    /// crash-looping poison-pill job can be dead-lettered instead
    /// of replayed forever.
    pub(crate) fn record_webhook_spawn(&self, turn_id: &str) -> Result<u32> {
        Self::valid_turn_id(turn_id)?;
        let root = self.root.join("webhook-spawns-v1").join(turn_id);
        fs::create_dir_all(&root)?;
        for n in 1..=64u32 {
            if self
                .publish(&root.join(n.to_string()), &n.to_be_bytes())
                .is_ok()
            {
                return Ok(n);
            }
        }
        Ok(64)
    }

    pub(crate) fn webhook_spawn_count(&self, turn_id: &str) -> u32 {
        let root = self.root.join("webhook-spawns-v1").join(turn_id);
        (1..=64u32)
            .filter(|n| root.join(n.to_string()).is_dir())
            .max()
            .unwrap_or(0)
    }

    /// Move a job out of the replay set after terminal failure. The
    /// payload is retained under webhook-dead-letter-v1 for operator
    /// inspection, enriched with `failureReason` (a stable category:
    /// blocked_admission, uncertain_tool_outcome, context_full, turn_failed or
    /// spawn_limit), `failureDetail` (the full error chain, when the
    /// caller has one; capped so the record stays readable) and
    /// `failedAt`/`deadLetteredAt` (the same Unix-millisecond
    /// timestamp under both names). Spawn slots stay, so a redelivery
    /// of the same receipt dead-letters again instead of restarting
    /// the loop. The dead letter is published before the job is
    /// deleted; if publication fails the job is retained for the
    /// sweep instead of being silently lost.
    pub(crate) fn dead_letter_webhook_job(
        &self,
        turn_id: &str,
        reason: &str,
        detail: Option<&str>,
    ) {
        self.dead_letter_with_diagnostics(turn_id, reason, detail, None);
    }

    pub(crate) fn dead_letter_with_diagnostics(
        &self,
        turn_id: &str,
        reason: &str,
        detail: Option<&str>,
        failure: Option<&anyhow::Error>,
    ) {
        if Self::valid_turn_id(turn_id).is_err() {
            return;
        }
        let job = self.root.join("webhook-jobs-v1").join(turn_id);
        // Publish before deleting the only durable copy. A concurrent
        // publisher may already have won the immutable destination.
        let result = (|| -> Result<()> {
            let bytes = read_record(&job, 64 * 1024)?;
            // Preserve the original bytes if a legacy job cannot be enriched.
            let record = serde_json::from_slice::<Value>(&bytes)
                .ok()
                .filter(Value::is_object)
                .map(|mut record| {
                    let now = crate::millis();
                    record["failureReason"] = Value::from(reason);
                    if let Some(error) = failure
                        && let Some(stage) = error.downcast_ref::<codex_core::FailureStage>()
                    {
                        let (kind, status) = stage.classify(error);
                        record["failureStage"] = Value::from(stage.name());
                        record["failureKind"] = Value::from(kind);
                        if let Some(status) = status {
                            record["failureHttpStatus"] = Value::from(status);
                        }
                    }
                    if let Some(detail) = detail {
                        let mut end = detail.len().min(2048);
                        while !detail.is_char_boundary(end) {
                            end -= 1;
                        }
                        record["failureDetail"] = Value::from(&detail[..end]);
                    }
                    record["failedAt"] = Value::from(now);
                    record["deadLetteredAt"] = Value::from(now);
                    record
                });
            let payload = match &record {
                Some(record) => serde_json::to_vec(record)?,
                None => bytes,
            };
            let root = self.root.join("webhook-dead-letter-v1");
            fs::create_dir_all(&root)?;
            let destination = root.join(turn_id);
            if let Err(error) = self.publish(&destination, &payload) {
                // Recover a crash after publish but before job deletion:
                // an existing dead letter for the same job (modulo the
                // failure fields) means this job is already retained.
                let existing_bytes = read_record(&destination, 128 * 1024)?;
                let same = match (&record, serde_json::from_slice::<Value>(&existing_bytes)) {
                    (Some(record), Ok(mut existing)) if existing.is_object() => {
                        for field in [
                            "failureReason",
                            "failureDetail",
                            "failureStage",
                            "failureKind",
                            "failureHttpStatus",
                            "failedAt",
                            "deadLetteredAt",
                        ] {
                            match record.get(field) {
                                Some(value) => existing[field] = value.clone(),
                                None => {
                                    if let Some(fields) = existing.as_object_mut() {
                                        fields.remove(field);
                                    }
                                }
                            }
                        }
                        existing == *record
                    }
                    _ => existing_bytes == payload,
                };
                if !same {
                    return Err(error);
                }
            }
            self.delete_webhook_job(turn_id);
            Ok(())
        })();
        if let Err(error) = result {
            eprintln!("webhook dead-letter publication failed: {error:#}");
        }
        self.release_webhook_claim(turn_id);
    }

    pub(crate) fn has_webhook_dead_letter(&self, turn_id: &str) -> bool {
        Self::valid_turn_id(turn_id).is_ok()
            && self
                .root
                .join("webhook-dead-letter-v1")
                .join(turn_id)
                .is_dir()
    }

    pub(crate) fn heartbeat_root(&self) -> PathBuf {
        self.root.join("heartbeats-v1")
    }

    pub(crate) fn recovery_root(&self) -> PathBuf {
        self.root.join("recovery-v1")
    }

    /// Durable pending-settings overlay (thread/settings/update). Each
    /// update publishes the next numbered generation outside the thread
    /// directory; the rename arbitrates concurrent publishers. A turn
    /// commit records the consumed generation as a watermark, so a
    /// crash before cleanup cannot resurrect stale settings. Muse:
    /// v2 records carry model and/or effort keys, present-with-null
    /// meaning reset; v1 effort-only records still read.
    pub(crate) fn publish_pending_settings(
        &self,
        id: ThreadId,
        patch: &crate::settings::Patch,
    ) -> Result<u64> {
        ensure!(!patch.is_empty(), "empty pending settings");
        self.thread_path(id)?;
        let root = self.root.join("pending-settings-v1").join(id.to_string());
        fs::create_dir_all(&root)?;
        for generation in 1..=100_000u64 {
            let mut record = serde_json::json!({"version":2,"generation":generation});
            if let Some(model) = &patch.model {
                record["model"] = serde_json::json!(model);
            }
            if let Some(effort) = &patch.effort {
                record["effort"] = serde_json::json!(effort);
            }
            if self
                .publish(
                    &root.join(generation.to_string()),
                    &serde_json::to_vec(&record)?,
                )
                .is_ok()
            {
                return Ok(generation);
            }
        }
        anyhow::bail!("pending settings generation exhausted")
    }

    pub(crate) fn pending_settings(
        &self,
        id: ThreadId,
        consumed: u64,
    ) -> Result<Option<(u64, crate::settings::Patch)>> {
        let root = self.root.join("pending-settings-v1").join(id.to_string());
        if !root.try_exists()? {
            return Ok(None);
        }
        let mut latest = None;
        for entry in fs::read_dir(&root)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            let Ok(generation) = name.parse::<u64>() else {
                continue;
            };
            if generation <= consumed || name != generation.to_string() {
                continue;
            }
            if latest.as_ref().is_some_and(|(g, _)| *g >= generation) {
                continue;
            }
            let value: Value = serde_json::from_slice(&read_record(&entry.path(), 1024)?)?;
            ensure!(
                value["generation"] == generation,
                "corrupt pending settings"
            );
            let patch = match value["version"].as_u64() {
                Some(1) => {
                    let effort =
                        Effort::parse(&value["effort"])?.context("corrupt pending settings")?;
                    crate::settings::Patch {
                        model: None,
                        effort: Some(Some(effort)),
                    }
                }
                Some(2) => {
                    let fields = value.as_object().context("corrupt pending settings")?;
                    ensure!(
                        fields.keys().all(|key| matches!(
                            key.as_str(),
                            "version" | "generation" | "model" | "effort"
                        )),
                        "corrupt pending settings"
                    );
                    let model = match fields.get("model") {
                        None => None,
                        Some(Value::Null) => Some(None),
                        Some(value) => Some(Some(
                            value
                                .as_str()
                                .filter(|model| !model.trim().is_empty())
                                .context("corrupt pending settings")?
                                .to_owned(),
                        )),
                    };
                    let effort = match fields.get("effort") {
                        None => None,
                        Some(value) => Some(Effort::parse(value)?),
                    };
                    let patch = crate::settings::Patch { model, effort };
                    ensure!(!patch.is_empty(), "corrupt pending settings");
                    patch
                }
                _ => anyhow::bail!("corrupt pending settings"),
            };
            latest = Some((generation, patch));
        }
        Ok(latest)
    }

    pub(crate) fn publish(&self, destination: &Path, bytes: &[u8]) -> Result<()> {
        self.publish_with_context(destination, bytes, None)
    }

    fn publish_with_context(
        &self,
        destination: &Path,
        bytes: &[u8],
        context: Option<&[u8]>,
    ) -> Result<()> {
        // Also reject a pre-existing empty directory or dangling symlink.
        match fs::symlink_metadata(destination) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
            Ok(_) => anyhow::bail!("stale thread revision"),
        }
        // Keep staging outside the thread. A crash can leave a stage behind,
        // but a reader never needs to interpret or clean another writer's files.
        let stage = self.root.join(format!(".stage-{}", ThreadId::new()));
        fs::create_dir(&stage)?;
        let path = stage.join("record");
        let result = (|| -> Result<()> {
            let mut file = File::create_new(&path)?;
            file.write_all(bytes)?;
            file.sync_all()?;
            drop(file);
            if let Some(context) = context {
                self.publish(&stage.join("context"), context)?;
            }
            // The rename arbitrates simultaneous writers to the same slot.
            fs::rename(&stage, destination).context("thread revision conflict or volume error")?;
            Ok(())
        })();
        if result.is_err() {
            let _ = remove_tree(&stage);
        }
        result
    }
}

fn output_flags(items: &[ResponseItem]) -> Vec<Option<bool>> {
    items
        .iter()
        .filter_map(|item| match item {
            ResponseItem::FunctionCallOutput { output, .. }
            | ResponseItem::CustomToolCallOutput { output, .. } => Some(output.success),
            _ => None,
        })
        .collect()
}

fn restore_flags(items: &mut [ResponseItem], flags: Vec<Option<bool>>) -> Result<()> {
    let mut flags = flags.into_iter();
    for item in items {
        if let ResponseItem::FunctionCallOutput { output, .. }
        | ResponseItem::CustomToolCallOutput { output, .. } = item
        {
            output.success = flags.next().context("missing output metadata")?;
        }
    }
    ensure!(flags.next().is_none(), "extra output metadata");
    Ok(())
}

/// Reader that hashes everything pulled through it, so a projection
/// scan can validate the record checksum without materializing the
/// record. The huge thread's largest single record is 14 MB and the
/// scan touches 103 MB; buffering each record (plus IgnoredAny
/// string copies) under concurrent loads OOM-aborted the instance
/// (2026-12-26).
struct HashReader<R> {
    inner: R,
    // Shared because serde_json::Deserializer does not hand its
    // reader back after parsing.
    state: Arc<Mutex<(Sha1, u64)>>,
}

impl<R: Read> Read for HashReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        if let Ok(mut state) = self.state.lock() {
            state.0.update(&buf[..n]);
            state.1 += n as u64;
        }
        Ok(n)
    }
}

fn read_projection(path: &Path, id: ThreadId, revision: usize) -> Result<Projection> {
    let directory_path = path.join(revision.to_string());
    directory(&directory_path)?;
    let record_path = directory_path.join("record");
    let meta = fs::symlink_metadata(&record_path)?;
    ensure!(
        meta.is_file() && meta.len() <= MAX_BYTES as u64 && meta.len() > CHECKSUM_BYTES as u64,
        "invalid record"
    );
    let record_bytes = meta.len() as usize;
    let mut file = File::open(&record_path)?;
    let mut checksum = [0u8; CHECKSUM_BYTES];
    file.read_exact(&mut checksum).context("truncated record")?;
    // Items and flags are counted, never retained; the turn is projected
    // to execution fields. This is the bulky-field stripping step.
    // Legacy records have six fields; the Code Mode snapshot is optional.
    #[derive(serde::Deserialize)]
    struct ProjectedRecord(
        String,
        usize,
        TurnMetadata,
        Vec<serde::de::IgnoredAny>,
        Vec<serde::de::IgnoredAny>,
        TurnProjection,
        #[serde(default)] Option<serde::de::IgnoredAny>,
    );
    let state = Arc::new(Mutex::new((Sha1::new(), 0u64)));
    let reader = HashReader {
        inner: BufReader::with_capacity(64 * 1024, file),
        state: state.clone(),
    };
    let mut de = serde_json::Deserializer::from_reader(reader);
    let ProjectedRecord(thread, number, metadata, items, _flags, turn, snapshot) =
        serde::Deserialize::deserialize(&mut de)?;
    // end() rejects trailing non-whitespace and forces consumption to
    // EOF, so the hash covers the whole payload.
    de.end()?;
    let (hasher, read) = {
        let state = state.lock().unwrap_or_else(|e| e.into_inner());
        (state.0.clone(), state.1)
    };
    ensure!(
        read == meta.len() - CHECKSUM_BYTES as u64,
        "record length changed"
    );
    ensure!(
        checksum[..] == hasher.finalize()[..],
        "corrupt thread record"
    );
    let before = (metadata.bytes, metadata.items);
    ensure!(
        thread == id.to_string() && number == revision,
        "misplaced thread record"
    );
    ensure!(before.0 <= MAX_BYTES - record_bytes, "invalid thread size");
    let active = if turn.retain.is_some() {
        ensure!(items.is_empty(), "invalid thread control");
        turn.active.context("missing active count")? as usize
    } else if turn.is_checkpoint() {
        items.len()
    } else {
        before.1 + items.len()
    };
    Ok(Projection {
        revision,
        before,
        after: (before.0 + record_bytes, active),
        record_bytes,
        effort: metadata.effort,
        model: metadata.model,
        settings_generation: metadata.settings_generation,
        has_code_mode: snapshot.is_some(),
        turn,
    })
}

fn read_delta(path: &Path, id: ThreadId, revision: usize, limit: usize) -> Result<Delta> {
    let bytes = read_record(&path.join(revision.to_string()), limit)?;
    let (checksum, payload) = bytes
        .split_at_checked(CHECKSUM_BYTES)
        .context("truncated record")?;
    ensure!(
        checksum == &Sha1::digest(payload)[..],
        "corrupt thread record"
    );
    let Record(thread, number, metadata, mut items, flags, turn, snapshot) =
        serde_json::from_slice(payload)?;
    let before = (metadata.bytes, metadata.items);
    ensure!(
        thread == id.to_string() && number == revision,
        "misplaced thread record"
    );
    ensure!(before.0 <= MAX_BYTES - bytes.len(), "invalid thread size");
    restore_flags(&mut items, flags)?;
    validate(before, &items, &turn)?;
    ensure!(
        snapshot.is_none() || !is_compaction(&turn),
        "unexpected compaction state"
    );
    // Compaction frees active model items, never immutable volume bytes.
    let active = if turn.get("retain").is_some() {
        turn["active"].as_u64().context("missing active count")? as usize
    } else if is_compaction(&turn) || is_history_checkpoint(&turn) {
        items.len()
    } else {
        before.1 + items.len()
    };
    let after = (before.0 + bytes.len(), active);
    Ok(Delta {
        before,
        after,
        effort: metadata.effort,
        model: metadata.model,
        settings_generation: metadata.settings_generation,
        items,
        turn,
        code_mode: snapshot,
    })
}

// Iterating a WASIX directory while deleting entries can skip siblings.
// Collect the paths first and never follow symlinks.
fn remove_tree(dir: &Path) -> Result<()> {
    directory(dir)?;
    let entries = fs::read_dir(dir)?.collect::<std::io::Result<Vec<_>>>()?;
    for entry in entries {
        if entry.file_type()?.is_dir() {
            remove_tree(&entry.path())?;
        } else {
            fs::remove_file(entry.path())?;
        }
    }
    fs::remove_dir(dir)?;
    Ok(())
}

pub(crate) fn directory(path: &Path) -> Result<()> {
    ensure!(
        fs::symlink_metadata(path)?.is_dir(),
        "invalid storage directory"
    );
    Ok(())
}

pub(crate) fn read_record(directory_path: &Path, limit: usize) -> Result<Vec<u8>> {
    directory(directory_path)?;
    let path = directory_path.join("record");
    let meta = fs::symlink_metadata(&path)?;
    ensure!(
        meta.is_file() && meta.len() <= limit as u64,
        "invalid record"
    );
    let mut bytes = Vec::new();
    File::open(path)?
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)?;
    ensure!(bytes.len() as u64 == meta.len(), "record length changed");
    Ok(bytes)
}

pub(crate) fn positive_id(text: &str) -> Result<usize> {
    let n: usize = text.parse()?;
    ensure!(
        n > 0 && n < usize::MAX && text == n.to_string(),
        "invalid ID"
    );
    Ok(n)
}

/// An ordinary turn whose mid-turn compaction replaced the history:
/// its items are the full active history, not an append suffix.
fn is_history_checkpoint(turn: &Value) -> bool {
    turn["historyCheckpoint"] == true
}

fn is_compaction(turn: &Value) -> bool {
    matches!(turn["items"].as_array().map(Vec::as_slice), Some([item]) if item["type"] == "contextCompaction")
}

fn validate((_, count): Checkpoint, items: &[ResponseItem], turn: &Value) -> Result<()> {
    if turn.get("retain").is_some() {
        ensure!(
            items.is_empty()
                && turn["retain"].is_u64()
                && turn["archive"].is_boolean()
                && turn["active"]
                    .as_u64()
                    .is_some_and(|n| n <= MAX_ITEMS as u64),
            "invalid thread control"
        );
        return Ok(());
    }
    let raw = turn["id"].as_str().context("missing turn ID")?;
    ensure!(
        uuid::Uuid::parse_str(raw)?.to_string() == raw && turn["status"] == "completed",
        "invalid turn"
    );
    let public = turn["items"].as_array().context("missing turn items")?;
    ensure!(
        !public.is_empty() && public.len() <= MAX_ITEMS,
        "invalid turn items"
    );
    for item in public {
        for key in ["id", "type"] {
            ensure!(
                item[key].as_str().is_some_and(|s| !s.is_empty()),
                "invalid turn item"
            );
        }
    }
    if is_compaction(turn) {
        ensure!(
            (1..=MAX_ITEMS).contains(&count)
                && items.len() <= MAX_ITEMS
                && CodexThread::is_compaction_checkpoint(items),
            "invalid compaction checkpoint"
        );
        return Ok(());
    }
    if is_history_checkpoint(turn) {
        ensure!(
            !items.is_empty() && items.len() <= MAX_ITEMS,
            "invalid history checkpoint"
        );
        return Ok(());
    }
    ensure!(
        count <= MAX_ITEMS && items.len() <= MAX_ITEMS - count,
        "thread item limit reached"
    );
    // Unsolicited MCP events are intentionally unpaired tool outputs. Never
    // permit an orphaned output from an ordinary tool invocation here.
    let event_turn = matches!(
        items.first(),
        Some(ResponseItem::FunctionCallOutput {
            call_id: None, namespace: Some(ns), name: Some(name), ..
        }) if ns == "mcp" && name == "event"
    );
    match items.first() {
        Some(ResponseItem::Message { role, .. }) if role == "user" => {}
        Some(ResponseItem::FunctionCallOutput {
            call_id: None,
            namespace: Some(ns),
            name: Some(name),
            ..
        }) if ns == "mcp" && name == "event" => {}
        _ => anyhow::bail!("invalid turn input"),
    }
    #[derive(PartialEq)]
    enum Call {
        Function,
        Exec,
        Completed,
        ExecCompleted,
    }
    let mut calls = HashMap::new();
    let mut assistant = false;
    for item in &items[1..] {
        match item {
            ResponseItem::Message { role, .. } if role == "assistant" => assistant = true,
            ResponseItem::Message { role, .. } if role == "user" => assistant = false,
            ResponseItem::FunctionCallOutput {
                call_id: None,
                namespace: Some(ns),
                name: Some(name),
                ..
            } if event_turn && ns == "mcp" && name == "event" => assistant = false,
            ResponseItem::Reasoning { .. } => {}
            ResponseItem::FunctionCall { call_id, .. } => {
                ensure!(
                    !call_id.is_empty() && calls.insert(call_id, Call::Function).is_none(),
                    "invalid call ID"
                );
            }
            ResponseItem::CustomToolCall {
                call_id,
                name,
                namespace,
                status,
                ..
            } => {
                ensure!(
                    name == "exec"
                        && ToolName::new(namespace.clone(), name).is_default_namespace()
                        && matches!(status.as_deref(), None | Some("completed"))
                        && !call_id.is_empty()
                        && calls.insert(call_id, Call::Exec).is_none(),
                    "invalid custom call"
                );
            }
            ResponseItem::CustomToolCallOutput { call_id, name, .. } => {
                // An exec can have additional notify outputs with the same
                // call ID. Accept both the native name and unnamed outputs.
                let matched = matches!(name.as_deref(), None | Some("exec"))
                    && matches!(
                        calls.insert(call_id, Call::ExecCompleted),
                        Some(Call::Exec | Call::ExecCompleted)
                    );
                ensure!(matched, "unmatched custom output");
            }
            ResponseItem::FunctionCallOutput {
                call_id: Some(call_id),
                ..
            } => {
                ensure!(
                    calls.insert(call_id, Call::Completed) == Some(Call::Function),
                    "unmatched tool output"
                );
            }
            _ => anyhow::bail!("unexpected response item"),
        }
    }
    ensure!(
        assistant
            && calls
                .values()
                .all(|call| matches!(call, Call::Completed | Call::ExecCompleted)),
        "incomplete turn history"
    );
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use serde_json::json;

    pub(crate) fn messages() -> Result<Vec<ResponseItem>> {
        Ok(serde_json::from_value(json!([
            {"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]},
            {"type":"message","id":"msg_answer","role":"assistant","phase":"final_answer",
                "content":[{"type":"output_text","text":"ok<oai-mem-citation>hidden</oai-mem-citation>"}]}
        ]))?)
    }

    pub(crate) fn completed(n: u128) -> Value {
        let id = uuid::Uuid::from_u128(n).to_string();
        json!({"id":id,"status":"completed","items":[
            {"id":"msg_answer","type":"agentMessage","text":"ok"}
        ]})
    }

    pub(crate) fn with_store(test: impl FnOnce(&Store, ThreadId) -> Result<()>) -> Result<()> {
        let dir = std::env::temp_dir().join(format!("codex-storage-{}", ThreadId::new()));
        fs::create_dir(&dir)?;
        test(&Store::new(dir.clone())?, ThreadId::new())?;
        remove_tree(&dir).context("test volume cleanup")
    }

    #[test]
    fn reads_legacy_paginated_fork_and_new_settings_together() -> Result<()> {
        with_store(|store, id| {
            let source = ThreadId::new();
            store.publish(
                &store.root.join(id.to_string()),
                &serde_json::to_vec(&json!([id, 123, null, [true, source]]))?,
            )?;
            let control = json!({"id":ThreadId::new(),"retain":0,"archive":false,"active":0,
                "properties":{"name":"Test","gitInfo":{"sha":"abc"},"markedUnread":true}});
            store.append(id, 0, &[], &control)?;
            store.append_with_settings(
                id,
                1,
                &messages()?,
                &completed(1),
                None,
                Some(Effort::High),
                3,
                Some("model".to_owned()),
            )?;
            let s = store.load(id)?;
            assert_eq!(s.info.forked_from, Some(source.to_string()));
            assert_eq!(s.info.git_info, json!({"sha":"abc"}));
            assert!(s.paginated && s.info.marked_unread);
            let child = store.ephemeral_fork(id, &s, 1)?;
            assert_eq!(child.model.as_deref(), Some("model"));
            assert_eq!(child.effort, Some(Effort::High));
            assert_eq!(child.settings_generation, 0);
            assert_eq!(child.info.forked_from, Some(id.to_string()));
            assert!(child.paginated && !child.info.marked_unread);
            assert_eq!(child.history, s.history);
            assert_eq!(child.turns, s.turns);
            Ok(())
        })
    }

    #[test]
    fn follow_up_receipt_is_committed_with_the_parent_turn() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            let mut turn = completed(1);
            turn["webhookFollowUpReceipts"] = json!(["follow-up"]);
            assert!(store.load(id)?.receipts.is_empty());
            store.append(id, 0, &messages()?, &turn)?;
            let reopened = Store::new(store.root().parent().unwrap().to_path_buf())?;
            assert_eq!(
                reopened.load(id)?.receipts,
                vec![turn["id"].clone(), json!("follow-up")]
            );
            Ok(())
        })
    }

    #[test]
    fn control_revisions_preserve_receipts_and_restore_private_state() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            let prior = json!({"counter":1});
            store.append_with_state(id, 0, &messages()?, &completed(1), Some(&prior), None)?;
            store.append_with_state(
                id,
                1,
                &messages()?,
                &completed(2),
                Some(&json!({"counter":2})),
                None,
            )?;
            let source = store.load(id)?;
            store.change(id, &source, 1, false, false)?;
            assert!(store.change(id, &source, 0, false, false).is_err());
            let restored = store.load(id)?;
            assert_eq!(restored.history.len(), 2);
            assert_eq!(restored.code_mode.as_ref(), Some(&prior));
            assert_eq!(restored.receipts.len(), 2);
            store.append(id, restored.revision, &messages()?, &completed(3))?;
            let branch = store.change(id, &store.load(id)?, 2, false, true)?;
            let copy = store.load(branch)?;
            assert_eq!(copy.turns, vec![completed(1), completed(3)]);
            assert_eq!(copy.code_mode, Some(prior));
            store.change(id, &store.load(id)?, 0, false, false)?;
            let empty = store.load(id)?;
            assert!(
                empty.turns.is_empty() && empty.history.is_empty() && empty.code_mode.is_none()
            );
            Ok(())
        })
    }

    #[test]
    fn only_event_turns_can_commit_mid_turn_events() -> Result<()> {
        let item = ResponseItem::FunctionCallOutput {
            id: None,
            call_id: None,
            namespace: Some("mcp".into()),
            name: Some("event".into()),
            output: codex_protocol::models::FunctionCallOutputPayload::from_text("event".into()),
            internal_chat_message_metadata_passthrough: None,
        };
        let mut items = messages()?;
        items.insert(1, item.clone());
        assert!(validate((0, 0), &items, &completed(1)).is_err());
        items[0] = item;
        validate((0, 0), &items, &completed(1))
    }

    #[test]
    fn webhook_claim_blocks_duplicates_until_release_or_staleness() -> Result<()> {
        with_store(|store, _id| {
            assert!(store.claim_webhook("turn-1", 1000, 120)?);
            assert!(!store.claim_webhook("turn-1", 1010, 120)?);
            assert!(store.claim_webhook("turn-2", 1010, 120)?);
            store.release_webhook_claim("turn-1");
            assert!(store.claim_webhook("turn-1", 1020, 120)?);
            assert!(store.claim_webhook("turn-1", 1200, 120)?);
            assert!(store.claim_webhook("../escape", 1200, 120).is_err());
            Ok(())
        })
    }

    #[test]
    fn webhook_spawn_counter_survives_reopen_and_dead_letters() -> Result<()> {
        with_store(|store, _id| {
            let job = json!({"scope":"s", "acceptedAt":42, "event":{"text":"hello"}});
            store.save_webhook_job("turn-1", &serde_json::to_vec(&job)?)?;
            assert_eq!(store.record_webhook_spawn("turn-1")?, 1);
            assert_eq!(store.record_webhook_spawn("turn-1")?, 2);
            let root = store.root().join("webhook-dead-letter-v1");
            fs::write(&root, b"not a directory")?;
            store.dead_letter_webhook_job("turn-1", "spawn_limit", None);
            assert_eq!(store.webhook_jobs().len(), 1);
            fs::remove_file(&root)?;
            let reopened = Store::new(store.root().parent().unwrap().to_path_buf())?;
            assert_eq!(reopened.webhook_spawn_count("turn-1"), 2);
            assert_eq!(reopened.record_webhook_spawn("turn-1")?, 3);
            let before = crate::millis();
            reopened.dead_letter_webhook_job(
                "turn-1",
                "uncertain_tool_outcome",
                Some("transport: timeout"),
            );
            assert!(reopened.webhook_jobs().is_empty());
            assert_eq!(reopened.webhook_spawn_count("turn-1"), 3);
            let dead = reopened
                .root()
                .join("webhook-dead-letter-v1")
                .join("turn-1");
            let record: Value = serde_json::from_slice(&read_record(&dead, 1024)?)?;
            assert_eq!(record["scope"], "s");
            assert_eq!(record["event"], job["event"]);
            assert_eq!(record["acceptedAt"], job["acceptedAt"]);
            assert_eq!(record["failureReason"], "uncertain_tool_outcome");
            assert_eq!(record["failureDetail"], "transport: timeout");
            let timestamp = record["deadLetteredAt"].as_u64().unwrap();
            assert!((before..=crate::millis()).contains(&timestamp));
            assert_eq!(record["failedAt"].as_u64().unwrap(), timestamp);
            // A second dead-letter of the same job keeps the first record.
            reopened.save_webhook_job("turn-1", &serde_json::to_vec(&job)?)?;
            reopened.dead_letter_webhook_job("turn-1", "turn_failed", None);
            assert!(reopened.webhook_jobs().is_empty());
            assert_eq!(
                serde_json::from_slice::<Value>(&read_record(&dead, 1024)?)?,
                record
            );
            assert!(reopened.record_webhook_spawn("../escape").is_err());
            Ok(())
        })
    }

    #[test]
    fn webhook_failure_diagnostics_are_optional_and_first_publication_wins() -> Result<()> {
        with_store(|store, _id| {
            let job = br#"{"event":{}}"#;
            let error = anyhow::anyhow!("private response body")
                .context(codex_core::FailureStage::ModelHttp(503))
                .context(crate::recovery::UncertainWebhook);
            store.save_webhook_job("sample", job)?;
            store.dead_letter_with_diagnostics(
                "sample",
                "uncertain_tool_outcome",
                None,
                Some(&error),
            );
            let dead = store.root().join("webhook-dead-letter-v1/sample");
            let record: Value = serde_json::from_slice(&read_record(&dead, 1024)?)?;
            assert_eq!(record["failureStage"], "model_request");
            assert_eq!(record["failureKind"], "http_error");
            assert_eq!(record["failureHttpStatus"], 503);
            assert!(!record.to_string().contains("private response body"));
            store.save_webhook_job("sample", job)?;
            store.dead_letter_webhook_job("sample", "turn_failed", None);
            assert!(store.webhook_jobs().is_empty());
            assert_eq!(
                serde_json::from_slice::<Value>(&read_record(&dead, 1024)?)?,
                record
            );
            Ok(())
        })
    }

    #[test]
    fn legacy_positional_header_and_metadata_still_read() -> Result<()> {
        let header: ThreadHeader = serde_json::from_value(json!(["abc", 123]))?;
        assert_eq!(
            (header.id.as_str(), header.effort, header.model),
            ("abc", None, None)
        );
        let header: ThreadHeader = serde_json::from_value(json!(["abc", 123, "high"]))?;
        assert_eq!(header.effort, Some(Effort::High));
        let metadata: TurnMetadata = serde_json::from_value(json!([10, 2]))?;
        assert_eq!(
            (metadata.bytes, metadata.items, metadata.model),
            (10, 2, None)
        );
        let metadata: TurnMetadata = serde_json::from_value(json!([10, 2, "high", 7]))?;
        assert_eq!(metadata.effort, Some(Effort::High));
        assert_eq!(metadata.settings_generation, 7);
        // New map form round-trips with skipped fields unambiguous.
        let metadata: TurnMetadata = serde_json::from_value(serde_json::to_value(TurnMetadata {
            bytes: 10,
            items: 2,
            effort: None,
            settings_generation: 0,
            model: Some("other".into()),
        })?)?;
        assert_eq!(metadata.model.as_deref(), Some("other"));
        assert_eq!(metadata.effort, None);
        Ok(())
    }

    #[test]
    fn model_and_effort_survive_and_v1_overlay_still_reads() -> Result<()> {
        with_store(|store, id| {
            store.create_with_settings(id, Some(Effort::High), Some("other".into()))?;
            let snapshot = store.load(id)?;
            assert_eq!(snapshot.model.as_deref(), Some("other"));
            assert_eq!(snapshot.effort, Some(Effort::High));
            // A committed turn records the effective model/effort and
            // the consumed overlay generation as one watermark.
            store.append_with_settings(
                id,
                0,
                &messages()?,
                &completed(1),
                None,
                Some(Effort::Low),
                7,
                Some("m".into()),
            )?;
            // Legacy appends carry no selection change.
            store.append(id, 1, &messages()?, &completed(2))?;
            let snapshot = store.load(id)?;
            assert_eq!(snapshot.model.as_deref(), Some("m"));
            assert_eq!(snapshot.effort, Some(Effort::Low));
            assert_eq!(snapshot.settings_generation, 7);
            // Hand-publish a v1 effort-only overlay record.
            let root = store.root.join("pending-settings-v1").join(id.to_string());
            fs::create_dir_all(&root)?;
            store.publish(
                &root.join("8"),
                br#"{"version":1,"generation":8,"effort":"persistent"}"#,
            )?;
            assert_eq!(
                store.pending_settings(id, 7)?,
                Some((
                    8,
                    crate::settings::Patch {
                        model: None,
                        effort: Some(Some(Effort::Persistent)),
                    }
                ))
            );
            assert_eq!(store.pending_settings(id, 8)?, None);
            Ok(())
        })
    }

    #[test]
    fn effort_survives_empty_threads_and_only_changes_with_the_winning_turn() -> Result<()> {
        with_store(|store, id| {
            store.create_with_settings(id, Some(Effort::High), None)?;
            assert_eq!(store.load(id)?.effort, Some(Effort::High));
            let items = messages()?;
            store.append_with_state(
                id,
                0,
                &items,
                &completed(1),
                None,
                Some(Effort::Persistent),
            )?;
            assert!(
                store
                    .append_with_state(id, 0, &items, &completed(2), None, Some(Effort::Low))
                    .is_err()
            );
            // Legacy records and compaction checkpoints carry no effort change.
            store.append(id, 1, &items, &completed(3))?;
            let snapshot = store.load(id)?;
            assert_eq!(snapshot.effort, Some(Effort::Persistent));
            assert_eq!(snapshot.turns, vec![completed(1), completed(3)]);
            Ok(())
        })
    }

    #[test]
    fn preserves_private_and_visible_histories_and_rejects_stale_writers() -> Result<()> {
        with_store(|store, id| {
            assert!(store.load(id).is_err());
            store.create(id)?;
            assert!(store.create(id).is_err());
            assert!(store.check_writable(id, MAX_TURNS, 0).is_err());
            assert!(store.check_writable(id, 0, MAX_ITEMS - 1).is_err());
            assert_eq!(store.load(id)?.revision, 0);
            let mut items = messages()?;
            let mut tool: Vec<ResponseItem> = serde_json::from_value(json!([
                {"type":"reasoning","id":"rs_test","summary":[],"encrypted_content":"opaque"},
                {"type":"function_call","id":"fc_test","name":"mcp__remote__echo","call_id":"abc","arguments":"{}"},
                {"type":"function_call_output","call_id":"abc","output":[{"type":"input_text","text":"ok"}]}
            ]))?;
            if let ResponseItem::FunctionCallOutput { output, .. } = &mut tool[2] {
                output.success = Some(true);
            }
            items.splice(1..1, tool);
            store.append(id, 0, &items, &completed(1))?;
            assert!(store.append(id, 0, &items, &completed(2)).is_err());
            assert!(store.append(id, 1, &items, &completed(1)).is_err());

            let more = messages()?;
            store.append(id, 1, &more, &completed(3))?;
            let snapshot = store.load(id)?;
            items.extend(more);
            assert_eq!(snapshot.revision, 2);
            assert_eq!(snapshot.history, items);
            assert_eq!(snapshot.turns, vec![completed(1), completed(3)]);
            Ok(())
        })
    }

    fn exec_history() -> Result<Vec<ResponseItem>> {
        let mut items = messages()?;
        let pair: Vec<ResponseItem> = serde_json::from_value(json!([
            {"type":"custom_tool_call","name":"exec","call_id":"cell","input":"text(1)"},
            {"type":"custom_tool_call_output","name":"exec","call_id":"cell","output":"1"}
        ]))?;
        items.splice(1..1, pair);
        Ok(items)
    }

    #[test]
    fn enforces_snapshot_limits_and_lossless_encoding() -> Result<()> {
        let full = json!({"v":"x".repeat(MAX_SNAPSHOT_BYTES - 8)});
        assert_eq!(encode_snapshot(&full)?.get().len(), MAX_SNAPSHOT_BYTES);
        assert!(encode_snapshot(&json!({"v":"x".repeat(MAX_SNAPSHOT_BYTES - 7)})).is_err());
        let mut keys = json!({});
        for n in 0..MAX_SNAPSHOT_KEYS {
            keys[n.to_string()] = Value::Null;
        }
        encode_snapshot(&keys)?;
        keys["extra"] = Value::Null;
        assert!(encode_snapshot(&keys).is_err());
        assert!(decode_snapshot(r#"{"a":0,"a":1}"#).is_err());
        // Reserved strings are ordinary data when used as values.
        encode_snapshot(&json!({"v":"$serde_json::private::RawValue"}))?;
        Ok(())
    }

    #[test]
    fn invalid_snapshots_neither_publish_nor_resume() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            let items = messages()?;
            let turn = completed(1);
            for invalid in [
                Value::Null,
                json!([]),
                json!({"$serde_json::private::RawValue":"{}"}),
                json!({"a":[{"$serde_json::private::Number":"0"}]}),
                json!({"a":{"!":0,"$serde_json::private::RawValue":"{}"}}),
            ] {
                assert!(
                    store
                        .append_with_state(id, 0, &items, &turn, Some(&invalid), None)
                        .is_err()
                );
                assert_eq!(store.load(id)?.revision, 0);
                // Exercise replay independently with an intact checksum.
                let payload = serde_json::to_vec(&(
                    id.to_string(),
                    1,
                    (0, 0),
                    &items,
                    Vec::<bool>::new(),
                    &turn,
                    invalid,
                ))?;
                let mut bytes = Sha1::digest(&payload).to_vec();
                bytes.extend(payload);
                let slot = store.thread_path(id)?.0.join("1");
                store.publish(&slot, &bytes)?;
                assert!(store.load(id).is_err());
                fs::remove_file(slot.join("record"))?;
                fs::remove_dir(slot)?;
            }
            Ok(())
        })
    }

    #[test]
    fn persists_private_code_mode_snapshot_with_the_winning_revision() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            let mut items = exec_history()?;
            if let ResponseItem::CustomToolCallOutput { output, .. } = &mut items[2] {
                output.success = Some(true);
            }
            // Existing volumes carry six-field records. Mix both formats.
            store.append(id, 0, &messages()?, &completed(1))?;
            let snapshot = json!({"key":{"private-value":[1,2]}, "other":null});
            store.append_with_state(id, 1, &items, &completed(2), Some(&snapshot), None)?;
            let stale = json!({"key":"stale"});
            assert!(
                store
                    .append_with_state(id, 1, &items, &completed(3), Some(&stale), None)
                    .is_err()
            );
            let mut expected = messages()?;
            expected.extend(items);
            let snap = store.load(id)?;
            assert_eq!(snap.code_mode, Some(snapshot));
            assert_eq!(snap.history, expected);
            assert_eq!(snap.turns, vec![completed(1), completed(2)]);
            let more = json!({"other":true});
            store.append_with_state(
                id,
                2,
                &messages()?,
                &completed(4),
                Some(&more),
                Some(Effort::High),
            )?;
            let mut compact = completed(5);
            compact["items"] = json!([{"type":"contextCompaction","id":"marker"}]);
            let prefix = include_str!("../../../prompts/templates/compact/summary_prefix.md");
            let mut checkpoint: Vec<ResponseItem> = serde_json::from_value(json!([{
                "type":"message", "role":"user",
                "content":[{"type":"input_text","text":format!("{prefix}\nsummary")}],
                "internal_chat_message_metadata_passthrough":{"content_item_kinds":["compaction.summary"]}
            }]))?;
            assert!(
                store
                    .append_with_state(id, 3, &checkpoint, &compact, Some(&stale), None)
                    .is_err()
            );
            store.append(id, 3, &checkpoint, &compact)?;
            store.append(id, 4, &messages()?, &completed(6))?;
            let volume = store.root.parent().context("missing volume")?;
            let restored = Store::new(volume.to_owned())?.load(id)?;
            assert_eq!(restored.code_mode, Some(more));
            assert_eq!(restored.effort, Some(Effort::High));
            checkpoint.extend(messages()?);
            assert_eq!(restored.history, checkpoint);
            Ok(())
        })
    }

    #[test]
    fn history_checkpoint_turn_replaces_active_history() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            store.append(id, 0, &messages()?, &completed(1))?;
            // Mid-turn compaction: ordinary turn, full replacement items.
            let replacement = messages()?[..1].to_vec();
            let mut turn = completed(2);
            turn["historyCheckpoint"] = json!(true);
            store.append(id, 1, &replacement, &turn)?;
            store.append(id, 2, &messages()?, &completed(3))?;
            let snap = store.load(id)?;
            let mut expected = replacement;
            expected.extend(messages()?);
            assert_eq!(snap.history, expected);
            assert_eq!(snap.turns.len(), 3);
            Ok(())
        })
    }

    #[test]
    fn projection_streams_large_records_and_receipts_cache_tracks_revision() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            // One bulky record with escaped text: the projection scan
            // must stream it (checksum included), not buffer it whole.
            let bulky: Vec<ResponseItem> = serde_json::from_value(json!([
                {"type":"message","role":"user","content":[{"type":"input_text","text":"line\n\"quoted\" ".repeat(50_000)}]},
                {"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}
            ]))?;
            let mut turn = completed(1);
            turn["items"] = json!([{"id":"a","type":"agentMessage","text":"z\n".repeat(50_000)}]);
            store.append(id, 0, &bulky, &turn)?;
            let (receipts, revision) = store.load_receipts(id)?;
            assert_eq!(revision, 1);
            assert_eq!(receipts, vec![turn["id"].clone()]);
            // Cached at revision 1; a new append publishes revision 2
            // and the cache must not serve the stale receipt list.
            store.append(id, 1, &messages()?, &completed(2))?;
            let (receipts, revision) = store.load_receipts(id)?;
            assert_eq!(revision, 2);
            assert_eq!(receipts.len(), 2);
            // Corrupting a record still fails the streaming checksum.
            let record = store.thread_path(id)?.0.join("1").join("record");
            let mut bytes = fs::read(&record)?;
            let last = bytes.len() - 2;
            bytes[last] = if bytes[last] == b'x' { b'y' } else { b'x' };
            fs::write(&record, bytes)?;
            let fresh = Store::new(store.root().parent().unwrap().to_path_buf())?;
            assert!(fresh.load_receipts(id).is_err());
            assert!(fresh.load_execution(id).is_err());
            Ok(())
        })
    }

    #[test]
    fn execution_load_stops_at_checkpoint_like_upstream() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            // Many bulky pre-checkpoint revisions.
            let bulky: Vec<ResponseItem> = serde_json::from_value(json!([
                {"type":"message","role":"user","content":[{"type":"input_text","text":"x".repeat(4096)}]},
                {"type":"message","role":"assistant","content":[{"type":"output_text","text":"y".repeat(4096)}]}
            ]))?;
            for n in 1..=40u128 {
                let mut turn = completed(n);
                turn["items"] = json!([{"id":"a","type":"agentMessage","text":"z".repeat(4096)}]);
                store.append_with_state(
                    id,
                    (n - 1) as usize,
                    &bulky,
                    &turn,
                    (n == 1).then(|| json!({"counter":1})).as_ref(),
                    None,
                )?;
            }
            let replacement = messages()?[..1].to_vec();
            let mut checkpoint = completed(100);
            checkpoint["historyCheckpoint"] = json!(true);
            store.append(id, 40, &replacement, &checkpoint)?;
            let mut last = completed(101);
            last["answer"] = json!("done");
            last["webhookFollowUpReceipts"] = json!(["follow-up"]);
            store.append(id, 41, &messages()?, &last)?;

            let full = store.load(id)?;
            let exec = store.load_execution(id)?;
            assert!(exec.model_context_only);
            assert_eq!(exec.history, full.history);
            assert_eq!(exec.receipts, full.receipts);
            assert_eq!(exec.retained, full.retained);
            assert_eq!(exec.revision, full.revision);
            assert_eq!(exec.code_mode, full.code_mode);
            assert_eq!(exec.last_answer.as_deref(), Some("done"));
            let stats = exec.load_stats.context("stats")?;
            assert_eq!(stats.checkpoint_revision, Some(41));
            assert_eq!(stats.revisions_scanned, 42);
            // Fully parsed bytes are bounded by checkpoint-onward records
            // plus the one pre-checkpoint Code Mode record, far below the
            // scanned total. This is the upstream load discipline.
            assert!(
                stats.bytes_fully_parsed * 4 < stats.bytes_scanned,
                "parsed {} of scanned {}",
                stats.bytes_fully_parsed,
                stats.bytes_scanned
            );
            let (receipts, revision) = store.load_receipts(id)?;
            assert_eq!(receipts, full.receipts);
            assert_eq!(revision, 42);

            // Rollback across the checkpoint: checkpoint no longer live,
            // execution load must reconstruct pre-checkpoint history.
            store.change(id, &full, 2, false, false)?;
            let full = store.load(id)?;
            let exec = store.load_execution(id)?;
            assert_eq!(exec.history, full.history);
            assert_eq!(exec.retained, full.retained);
            assert_eq!(exec.receipts, full.receipts);
            assert_eq!(exec.load_stats.context("stats")?.checkpoint_revision, None);

            // A gap still fails the execution load, never truncates.
            let path = store.thread_path(id)?.0.join("2");
            fs::remove_file(path.join("record"))?;
            fs::remove_dir(&path)?;
            assert!(store.load_execution(id).is_err());
            assert!(store.load_receipts(id).is_err());
            Ok(())
        })
    }

    #[test]
    fn validates_exec_call_kinds_and_namespace() -> Result<()> {
        let mut items = exec_history()?;
        let turn = completed(1);
        validate((0, 0), &items, &turn)?;
        if let ResponseItem::CustomToolCall { namespace, .. } = &mut items[1] {
            *namespace = Some("functions".into());
        }
        validate((0, 0), &items, &turn)?;
        if let ResponseItem::CustomToolCall { namespace, .. } = &mut items[1] {
            *namespace = Some("other".into());
        }
        assert!(validate((0, 0), &items, &turn).is_err());
        let mut mixed = exec_history()?;
        mixed[2] = serde_json::from_value(json!({
            "type":"function_call_output","call_id":"cell","output":"1"
        }))?;
        assert!(validate((0, 0), &mixed, &turn).is_err());
        let mut notifications = exec_history()?;
        notifications.insert(3, notifications[2].clone());
        validate((0, 0), &notifications, &turn)?;
        if let ResponseItem::CustomToolCallOutput { name, .. } = &mut notifications[3] {
            *name = Some("wait".into());
        }
        assert!(validate((0, 0), &notifications, &turn).is_err());
        if let ResponseItem::CustomToolCallOutput { name, .. } = &mut notifications[3] {
            *name = None;
        }
        validate((0, 0), &notifications, &turn)?;
        notifications[1] = serde_json::from_value(json!({
            "type":"function_call", "name":"wait", "call_id":"cell", "arguments":"{}"
        }))?;
        notifications[2] = mixed[2].clone();
        assert!(validate((0, 0), &notifications, &turn).is_err());
        notifications.remove(2);
        notifications.remove(1);
        assert!(validate((0, 0), &notifications, &turn).is_err());
        let mut orphan = exec_history()?;
        orphan.remove(2);
        assert!(validate((0, 0), &orphan, &turn).is_err());
        Ok(())
    }

    #[test]
    fn rejects_corruption_gaps_and_missing_records() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            let items = messages()?;
            store.append(id, 0, &items, &completed(1))?;
            store.append(id, 1, &items, &completed(2))?;
            let path = store.thread_path(id)?.0.join("1");
            assert!(read_record(&path, 1).is_err());
            let record = path.join("record");
            let mut bytes = fs::read(&record)?;
            bytes[0] ^= 1;
            fs::write(&record, bytes)?;
            assert!(store.load(id).is_err());
            fs::remove_file(&record)?;
            assert!(store.load(id).is_err());
            fs::remove_dir(&path)?;
            assert!(store.load(id).is_err());
            Ok(())
        })
    }

    #[test]
    fn accepts_only_host_shaped_unpaired_event_input() -> Result<()> {
        let mut items = messages()?;
        let mut event = json!({"type":"function_call_output", "name":"event",
            "namespace":"mcp", "output":"notification"});
        items[0] = serde_json::from_value(event.clone())?;
        validate((0, 0), &items, &completed(1))?;
        event["call_id"] = json!("tool-1");
        items[0] = serde_json::from_value(event)?;
        assert!(validate((0, 0), &items, &completed(1)).is_err());
        Ok(())
    }

    #[test]
    fn rejects_invalid_metadata() -> Result<()> {
        let items = messages()?;
        assert!(Store::new(PathBuf::from("relative")).is_err());
        for id in ["0", "01", "-1", "../2"] {
            assert!(positive_id(id).is_err());
            let mut invalid = completed(1);
            invalid["id"] = json!(id);
            assert!(validate((0, 0), &items, &invalid).is_err());
        }
        assert!(validate((0, MAX_ITEMS), &items, &completed(1)).is_err());
        assert!(validate((0, 0), &[], &completed(1)).is_err());
        let mut turn = completed(1);
        turn["status"] = json!("interrupted");
        assert!(validate((0, 0), &items, &turn).is_err());
        Ok(())
    }
}
