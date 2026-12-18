//! Immutable records on a shared volume. Publishing a nonempty directory is
//! atomic on filesystems with POSIX rename semantics, including a local Wasmer
//! volume. A conflicting writer cannot replace an already committed directory.
use anyhow::{Context, Result, ensure};
use codex_core::CodexThread;
use codex_protocol::ThreadId;
use codex_protocol::models::ResponseItem;
use serde_json::Value;
use sha1::{Digest, Sha1};
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

const MAX_TURNS: usize = 1024;
const MAX_ITEMS: usize = 32_768;
const MAX_BYTES: usize = 16 * 1024 * 1024;
const CHECKSUM_BYTES: usize = 20;

#[derive(Clone)]
pub struct Store {
    root: PathBuf,
}

#[derive(Default)]
pub struct Snapshot {
    pub revision: usize,
    pub created_at: Option<u64>,
    pub history: Vec<ResponseItem>,
    pub turns: Vec<Value>,
}

// Store only model history and the completed public turn, never the model
// client, authorization headers, transport sessions or server configuration.
// The protocol deliberately omits output.success from Responses API requests.
// Cumulative serialized bytes and model item count before this revision.
type Checkpoint = (usize, usize);
type Record = (
    String,
    usize,
    Checkpoint,
    Vec<ResponseItem>,
    Vec<Option<bool>>,
    Value,
);

struct Delta {
    before: Checkpoint,
    after: Checkpoint,
    items: Vec<ResponseItem>,
    turn: Value,
}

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
        Ok(Self { root })
    }

    pub fn create(&self, id: ThreadId) -> Result<()> {
        let key = id.to_string();
        self.publish(
            &self.root.join(&key),
            &serde_json::to_vec(&(&key, crate::millis() / 1000))?,
        )
    }

    pub fn load(&self, id: ThreadId) -> Result<Snapshot> {
        let (path, created_at) = self.thread_path(id)?;
        // Visit every slot through the highest one seen. A missing record or
        // gap must fail the resume, never silently truncate the conversation.
        let mut latest = 0;
        for (index, entry) in fs::read_dir(&path)?.enumerate() {
            ensure!(index <= MAX_TURNS, "too many thread entries");
            let name = entry?.file_name();
            if name == "record" {
                continue;
            }
            let revision = positive_id(name.to_str().context("invalid revision name")?)?;
            ensure!(revision <= MAX_TURNS, "invalid thread revision");
            latest = latest.max(revision);
        }
        let mut snapshot = Snapshot {
            created_at: Some(created_at),
            ..Snapshot::default()
        };
        let mut progress = (0, 0);
        for revision in 1..=latest {
            let delta = read_delta(&path, id, revision, MAX_BYTES - progress.0)?;
            ensure!(delta.before == progress, "inconsistent thread history");
            progress = delta.after;
            if is_compaction(&delta.turn) {
                // A checkpoint replaces the active model context only. Keep
                // the entire public transcript available to thread/resume.
                snapshot.history = delta.items;
            } else {
                snapshot.history.extend(delta.items);
            }
            snapshot.turns.push(delta.turn);
        }
        snapshot.revision = latest;
        Ok(snapshot)
    }

    pub fn append(
        &self,
        id: ThreadId,
        expected_revision: usize,
        items: &[ResponseItem],
        turn: &Value,
    ) -> Result<()> {
        ensure!(expected_revision < MAX_TURNS, "thread turn limit reached");
        let (path, _) = self.thread_path(id)?;
        let revision = expected_revision + 1;
        let destination = path.join(revision.to_string());
        // One read of the prior turn suffices, regardless of thread length.
        let before = if expected_revision == 0 {
            (0, 0)
        } else {
            let prior = read_delta(&path, id, expected_revision, MAX_BYTES)?;
            ensure!(turn["id"] != prior.turn["id"], "repeated turn ID");
            prior.after
        };
        validate(before, items, turn)?;
        let success: Vec<_> = items
            .iter()
            .filter_map(|item| match item {
                ResponseItem::FunctionCallOutput { output, .. } => Some(output.success),
                _ => None,
            })
            .collect();
        let mut bytes = vec![0; CHECKSUM_BYTES];
        serde_json::to_writer(
            &mut bytes,
            &(id.to_string(), revision, before, items, success, turn),
        )?;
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

    fn thread_path(&self, id: ThreadId) -> Result<(PathBuf, u64)> {
        let path = self.root.join(id.to_string());
        let (stored_id, created_at): (String, u64) =
            serde_json::from_slice(&read_record(&path, 96)?)?;
        ensure!(stored_id == id.to_string(), "wrong thread header");
        Ok((path, created_at))
    }

    // Don't run unattended tools against a snapshot already known to be stale
    // or full. The commit still arbitrates changes made during inference.
    pub(crate) fn check_writable(&self, id: ThreadId, revision: usize, items: usize) -> Result<()> {
        ensure!(
            revision < MAX_TURNS && items <= MAX_ITEMS - 2,
            "thread full"
        );
        let path = self.root.join(id.to_string());
        ensure!(
            !path.join((revision + 1).to_string()).try_exists()?,
            "stale thread"
        );
        Ok(())
    }

    pub(crate) fn heartbeat_root(&self) -> PathBuf {
        self.root.join("heartbeats-v1")
    }

    pub(crate) fn publish(&self, destination: &Path, bytes: &[u8]) -> Result<()> {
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
            // The rename arbitrates simultaneous writers to the same slot.
            fs::rename(&stage, destination).context("thread revision conflict or volume error")?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&path);
            let _ = fs::remove_dir(&stage);
        }
        result
    }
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
    let (thread, number, before, mut items, flags, turn): Record = serde_json::from_slice(payload)?;
    ensure!(
        thread == id.to_string() && number == revision,
        "misplaced thread record"
    );
    ensure!(before.0 <= MAX_BYTES - bytes.len(), "invalid thread size");
    let mut flags = flags.into_iter();
    for item in &mut items {
        if let ResponseItem::FunctionCallOutput { output, .. } = item {
            output.success = flags.next().context("missing output metadata")?;
        }
    }
    ensure!(flags.next().is_none(), "extra output metadata");
    validate(before, &items, &turn)?;
    // Compaction frees active model items, never immutable volume bytes.
    let active = if is_compaction(&turn) {
        items.len()
    } else {
        before.1 + items.len()
    };
    let after = (before.0 + bytes.len(), active);
    Ok(Delta {
        before,
        after,
        items,
        turn,
    })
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

fn is_compaction(turn: &Value) -> bool {
    matches!(turn["items"].as_array().map(Vec::as_slice), Some([item]) if item["type"] == "contextCompaction")
}

fn validate((_, count): Checkpoint, items: &[ResponseItem], turn: &Value) -> Result<()> {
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
    ensure!(
        count <= MAX_ITEMS && items.len() <= MAX_ITEMS - count,
        "thread item limit reached"
    );
    // Unsolicited MCP events are intentionally unpaired tool outputs. Never
    // permit an orphaned output from an ordinary tool invocation here.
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
    let mut pending = HashSet::new();
    let mut assistant = false;
    for item in &items[1..] {
        match item {
            ResponseItem::Message { role, .. } if role == "assistant" => assistant = true,
            ResponseItem::Reasoning { .. } => {}
            ResponseItem::FunctionCall { call_id, .. } => {
                ensure!(
                    !call_id.is_empty() && pending.insert(call_id),
                    "invalid call ID"
                );
            }
            ResponseItem::FunctionCallOutput {
                call_id: Some(call_id),
                ..
            } => {
                ensure!(pending.remove(call_id), "unmatched tool output");
            }
            _ => anyhow::bail!("unexpected response item"),
        }
    }
    ensure!(assistant && pending.is_empty(), "incomplete turn history");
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
        // Iterating a WASIX directory while deleting entries can skip siblings.
        // Collect the paths first, then remove the isolated test volume.
        fn clean(dir: &Path) -> Result<()> {
            let entries = fs::read_dir(dir)?.collect::<std::io::Result<Vec<_>>>()?;
            for entry in entries {
                if entry.file_type()?.is_dir() {
                    clean(&entry.path())?;
                } else {
                    fs::remove_file(entry.path())?;
                }
            }
            fs::remove_dir(dir)?;
            Ok(())
        }
        clean(&dir).context("test volume cleanup")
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
