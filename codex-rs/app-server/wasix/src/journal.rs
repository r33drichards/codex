//! One recoverable turn per thread. Small numbered headers stay on disk as
//! fences against stale writers, even after a clear. Only the current header's
//! payload is needed for recovery.
use crate::storage::Store;
use crate::storage::directory;
use crate::storage::positive_id;
use crate::storage::read_record;
use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use codex_protocol::ThreadId;
use serde::Deserialize;
use serde::Serialize;
use sha2::Digest;
use sha2::Sha256;
use std::fs;
use std::path::Path;
use std::path::PathBuf;

const MAX_PAYLOAD: usize = 12 * 1024 * 1024;
const MAX_HEADER: usize = 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Phase {
    Ready,
    Running,
    Tools,
    Committing,
    Blocked,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Entry {
    pub turn_id: String,
    pub revision: usize,
    pub phase: Phase,
    pub lease_until: i64,
    pub attempts: u32,
    // Missing in journals written before ordinary turn admission.
    #[serde(default, skip_serializing_if = "is_false")]
    pub admission_only: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub checkpointed: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

#[derive(Clone, Serialize, Deserialize)]
struct Blob {
    sequence: usize,
    nonce: ThreadId,
    checksum: [u8; 32],
}

impl Blob {
    fn name(&self) -> String {
        format!("{}-{}", self.sequence, self.nonce)
    }
}

type State = Option<(Entry, Blob)>;

pub(crate) struct Journal {
    store: Store,
    thread: ThreadId,
    sequence: usize,
    state: State,
}

// The slots are contiguous and append-only. Probe rather than enumerating
// every header on each tick. A concurrent append can only produce a stale
// reader, whose next publication will fail.
pub(crate) fn latest(path: &Path) -> Result<usize> {
    let mut lo = 0;
    let mut hi = 1usize;
    while path.join(hi.to_string()).try_exists()? {
        lo = hi;
        hi = hi.checked_mul(2).context("recovery journal full")?;
    }
    while hi - lo > 1 {
        let mid = lo + (hi - lo) / 2;
        if path.join(mid.to_string()).try_exists()? {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    ensure!(
        !path.join((hi + 1).to_string()).try_exists()? || path.join(hi.to_string()).try_exists()?,
        "noncontiguous recovery journal"
    );
    Ok(lo)
}

impl Journal {
    pub(crate) fn threads(store: &Store) -> Result<Vec<ThreadId>> {
        let root = store.recovery_root();
        if !root.try_exists()? {
            return Ok(Vec::new());
        }
        directory(&root)?;
        let mut ids = Vec::new();
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            let name = entry.file_name();
            let raw = name.to_str().context("invalid recovery thread")?;
            let id = ThreadId::from_string(raw)?;
            ensure!(id.to_string() == raw, "noncanonical recovery thread");
            ids.push(id);
        }
        Ok(ids)
    }

    pub(crate) fn open(store: &Store, id: ThreadId) -> Result<Self> {
        let mut journal = Self {
            store: store.clone(),
            thread: id,
            sequence: 0,
            state: None,
        };
        let root = store.recovery_root();
        if !root.try_exists()? {
            return Ok(journal);
        }
        directory(&root)?;
        let path = root.join(id.to_string());
        if !path.try_exists()? {
            return Ok(journal);
        }
        directory(&path)?;
        let sequence = latest(&path)?;
        if sequence == 0 {
            return Ok(journal);
        }
        journal.sequence = sequence;
        journal.state = Self::read_slot(&path, id, sequence)?;
        Ok(journal)
    }

    fn read_slot(path: &Path, id: ThreadId, sequence: usize) -> Result<State> {
        let bytes = read_record(&path.join(sequence.to_string()), MAX_HEADER)?;
        let (digest, header) = bytes
            .split_at_checked(32)
            .context("truncated recovery header")?;
        ensure!(
            digest == &Sha256::digest(header)[..],
            "corrupt recovery header"
        );
        let (thread, slot, state): (ThreadId, usize, State) = serde_json::from_slice(header)?;
        ensure!(
            thread == id && slot == sequence,
            "misplaced recovery header"
        );
        if let Some((entry, blob)) = &state {
            ensure!(
                (1..=sequence).contains(&blob.sequence)
                    && uuid::Uuid::parse_str(&entry.turn_id)?.to_string() == entry.turn_id,
                "invalid recovery record"
            );
        }
        Ok(state)
    }

    pub(crate) fn next_slot(&self) -> usize {
        self.sequence + 1
    }

    /// The first journal publication is the queue admission commit point.
    /// A crash can leave the reservation ahead of that publication. Before
    /// changing the queue, seal a vacant slot so a delayed writer can never
    /// start a submission that another client has since edited or removed.
    pub(crate) fn queued_turn_won(
        store: &Store,
        id: ThreadId,
        slot: usize,
        turn: &str,
        writing: bool,
    ) -> Result<bool> {
        let path = store.recovery_root().join(id.to_string());
        if !path.join(slot.to_string()).try_exists()? {
            if !writing {
                return Ok(false);
            }
            let mut journal = Self::open(store, id)?;
            if journal.next_slot() == slot {
                ensure!(journal.active().is_none(), "queue reserved an active slot");
                if journal.sequence == 0 {
                    let dir = path.join("payloads");
                    fs::create_dir_all(&dir)?;
                    directory(&dir)?;
                }
                journal.publish(None)?;
                return Ok(false);
            }
        }
        Ok(Self::read_slot(&path, id, slot)?.is_some_and(|(entry, _)| entry.turn_id == turn))
    }

    pub(crate) fn active(&self) -> Option<&Entry> {
        self.state.as_ref().map(|(entry, _)| entry)
    }

    pub(crate) fn check_revision(&self) -> Result<()> {
        let active = self.active().context("inactive recovery")?;
        self.store.check_writable(self.thread, active.revision, 0)
    }

    pub(crate) fn check_tools(&self) -> Result<()> {
        self.check_revision()?;
        ensure!(
            self.active().is_some_and(|e| e.phase == Phase::Tools)
                && latest(&self.path())? == self.sequence,
            "lost tool lease"
        );
        Ok(())
    }

    fn path(&self) -> PathBuf {
        self.store.recovery_root().join(self.thread.to_string())
    }

    pub(crate) fn payload(&self) -> Result<Vec<u8>> {
        let (_, blob) = self.state.as_ref().context("no pending turn")?;
        let dir = self.path().join("payloads");
        directory(&dir)?;
        let bytes = read_record(&dir.join(blob.name()), MAX_PAYLOAD)?;
        ensure!(
            &Sha256::digest(&bytes)[..] == blob.checksum.as_slice(),
            "corrupt recovery payload"
        );
        Ok(bytes)
    }

    /// The tools guard and lease transitions can reuse the existing snapshot.
    pub(crate) fn write(&mut self, entry: Entry, payload: Option<&[u8]>) -> Result<()> {
        ensure!(
            uuid::Uuid::parse_str(&entry.turn_id)?.to_string() == entry.turn_id
                && self.active().is_none_or(|old| old.turn_id == entry.turn_id),
            "invalid recovery turn"
        );
        let blob = if let Some(bytes) = payload {
            ensure!(bytes.len() <= MAX_PAYLOAD, "recovery payload too large");
            let path = self.path();
            let dir = path.join("payloads");
            if self.sequence == 0 {
                for parent in [self.store.recovery_root(), path, dir.clone()] {
                    fs::create_dir_all(&parent)?;
                    directory(&parent)?;
                }
            } else {
                directory(&dir)?;
            }
            let blob = Blob {
                sequence: self.sequence + 1,
                nonce: ThreadId::new(),
                checksum: Sha256::digest(bytes).into(),
            };
            self.store.publish(&dir.join(blob.name()), bytes)?;
            blob
        } else {
            self.state
                .as_ref()
                .context("missing initial checkpoint")?
                .1
                .clone()
        };
        self.publish(Some((entry, blob)))
    }

    pub(crate) fn clear(&mut self) -> Result<()> {
        ensure!(self.active().is_some(), "no pending turn");
        self.publish(None)
    }

    fn publish(&mut self, state: State) -> Result<()> {
        let sequence = self.sequence + 1;
        let header = serde_json::to_vec(&(self.thread, sequence, &state))?;
        let mut bytes = Sha256::digest(&header).to_vec();
        bytes.extend_from_slice(&header);
        ensure!(bytes.len() <= MAX_HEADER, "recovery header too large");
        // The winning directory rename is the only point at which a prepared
        // payload becomes live. A lease takeover and a tools guard contend for
        // this same slot, including after clear and a new turn.
        if let Err(err) = self
            .store
            .publish(&self.path().join(sequence.to_string()), &bytes)
        {
            // The winner's cleanup may have run before we prepared our blob.
            // Only a published header can tell us which data to retain.
            if let Ok(winner) = Self::open(&self.store, self.thread)
                && winner.sequence >= sequence
            {
                let _ = winner.prune();
            }
            return Err(err);
        }
        self.sequence = sequence;
        self.state = state;
        // Reclamation failures must not turn a successful CAS into a failure.
        // Later transitions retry, including for orphaned staging attempts.
        let _ = self.prune();
        Ok(())
    }

    fn prune(&self) -> Result<()> {
        let dir = self.path().join("payloads");
        directory(&dir)?;
        let keep = self.state.as_ref().map(|(_, blob)| blob.name());
        let entries = fs::read_dir(dir)?.collect::<std::io::Result<Vec<_>>>()?;
        for entry in entries {
            let name = entry.file_name();
            let raw = name.to_str().context("invalid recovery payload name")?;
            let (slot, nonce) = raw.split_once('-').context("missing recovery nonce")?;
            // A newer writer may be staging or have already committed a
            // replacement. Never touch any nonce above our own fence.
            if positive_id(slot)? > self.sequence || keep.as_deref() == Some(raw) {
                continue;
            }
            ensure!(
                ThreadId::from_string(nonce)?.to_string() == nonce,
                "invalid nonce"
            );
            let path = entry.path();
            if directory(&path).is_ok() {
                let _ = fs::remove_file(path.join("record"));
                let _ = fs::remove_dir(path);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::tests::with_store;

    fn pending() -> Entry {
        Entry {
            admission_only: false,
            checkpointed: false,
            turn_id: uuid::Uuid::new_v4().to_string(),
            revision: 7,
            phase: Phase::Running,
            lease_until: 100,
            attempts: 1,
        }
    }

    #[test]
    fn stale_claim_cannot_dispatch_overwrite_or_clear() -> Result<()> {
        with_store(|store, id| {
            let mut first = Journal::open(store, id)?;
            let mut loser = Journal::open(store, id)?;
            assert!(Journal::threads(store)?.is_empty());
            let mut entry = pending();
            assert!(first.write(entry.clone(), None).is_err());
            first.write(entry.clone(), Some(b"start"))?;
            assert!(loser.write(pending(), Some(b"discard")).is_err());
            assert_eq!(Journal::threads(store)?, vec![id]);

            let mut reclaimed = Journal::open(store, id)?;
            entry.attempts += 1;
            entry.lease_until = 200;
            reclaimed.write(entry.clone(), None)?;
            let mut tools = entry.clone();
            tools.phase = Phase::Tools;
            assert!(first.write(tools, None).is_err());
            assert!(first.clear().is_err());
            assert!(first.write(entry.clone(), Some(b"late")).is_err());
            assert_eq!(reclaimed.payload()?, b"start");
            assert_eq!(reclaimed.active(), Some(&entry));
            let dir = reclaimed.path().join("payloads");
            assert_eq!(fs::read_dir(&dir)?.count(), 1);

            reclaimed.clear()?;
            assert!(reclaimed.active().is_none());
            assert!(Journal::open(store, id)?.active().is_none());
            assert_eq!(fs::read_dir(&dir)?.count(), 0);
            reclaimed.write(pending(), Some(b"next turn"))?;
            assert!(first.clear().is_err());
            assert_eq!(Journal::open(store, id)?.payload()?, b"next turn");
            Ok(())
        })
    }

    #[test]
    fn reopen_only_keeps_the_latest_checkpoint() -> Result<()> {
        with_store(|store, id| {
            let mut journal = Journal::open(store, id)?;
            let mut entry = pending();
            for step in 1..=9 {
                entry.lease_until += 1;
                journal.write(entry.clone(), Some(&[step]))?;
                journal = Journal::open(store, id)?;
                assert_eq!(journal.active(), Some(&entry));
                assert_eq!(journal.payload()?, vec![step]);
            }
            let dir = journal.path().join("payloads");
            assert_eq!(fs::read_dir(&dir)?.count(), 1);
            let blob = fs::read_dir(&dir)?.next().context("missing blob")??;
            fs::write(blob.path().join("record"), b"modified")?;
            assert!(journal.payload().is_err());
            fs::write(journal.path().join("9/record"), b"modified")?;
            assert!(Journal::open(store, id).is_err());
            Ok(())
        })
    }
}
