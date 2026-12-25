//! Idempotent IRC stop for the current operator turn.
use crate::storage::{Store, read_record};
use anyhow::{Result, ensure};
use std::{fs, path::{Path, PathBuf}};

pub(crate) fn is_stop(text: &str) -> bool {
    let text = text.trim();
    // Mention-triggered IRC subscriptions can deliver "nick: ,stop".
    let text = match text.split_once(": ") {
        Some((nick, rest))
            if !nick.is_empty()
                && nick.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-') => rest,
        _ => text,
    };
    text == ",stop"
}

fn control_root(store: &Store, id: &str) -> Result<PathBuf> {
    ensure!(
        !id.is_empty() && id.len() <= 128
            && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'),
        "invalid control id"
    );
    Ok(store.root().join("webhook-controls-v1").join(id))
}

fn publish(store: &Store, path: &Path, bytes: &[u8]) -> Result<()> {
    fs::create_dir_all(path.parent().expect("control path parent"))?;
    if path.exists() {
        return Ok(());
    }
    match store.publish(path, bytes) {
        Ok(()) => Ok(()),
        Err(_) if path.exists() => Ok(()),
        Err(error) => Err(error),
    }
}

pub(crate) fn stop_delivery(
    store: &Store,
    delivery: &str,
    target: Option<&str>,
    queued: &[String],
) -> Result<()> {
    // Persist the targets before applying stop. A retry may reach another
    // worker or find a new active turn, but must not cancel a second turn.
    // With no live turn, ,stop tombstones the persisted queued jobs:
    // a crash-looping poison-pill job has no live turn to target, and
    // the operator must still be able to stop its sweep replays.
    let targets: Vec<&str> = match target {
        Some(target) => vec![target],
        None => queued.iter().map(String::as_str).collect(),
    };
    let path = control_root(store, delivery)?.join("stop-target");
    publish(store, &path, targets.join(",").as_bytes())?;
    let bytes = read_record(&path, 4096)?;
    for target in std::str::from_utf8(&bytes)?.split(',').filter(|t| !t.is_empty() && *t != "-") {
        // Keep the tombstone so redelivery cannot start a cancelled job.
        publish(store, &control_root(store, target)?.join("stop"), b"stop")?;
        store.delete_webhook_job(target);
        store.release_webhook_claim(target);
    }
    Ok(())
}

/// The limit path cannot commit the staged receipt list. Preserve the
/// original delivery in the DLQ before tombstoning it, all under the parent
/// admission. Deleting a job alone does not stop an already spawned waiter.
pub(crate) fn retire_limited(
    store: &Store,
    turn: &str,
    reason: &str,
    detail: &str,
) -> Result<()> {
    let marker = control_root(store, turn)?.join("limited");
    store.dead_letter_webhook_job(turn, reason, Some(detail));
    let target = store.root().join("webhook-dead-letter-v1").join(turn);
    let retained: serde_json::Value = serde_json::from_slice(&read_record(&target, 128 * 1024)?)?;
    ensure!(
        retained["failureReason"] == reason && store.read_webhook_job(turn)?.is_none(),
        "webhook limit retirement incomplete"
    );
    publish(store, &marker, reason.as_bytes())
}

/// No-replay tombstone for an uncertain tool outcome. Published
/// before the dead letter and before the admission fence clears, so
/// a crash, redelivery or sweep can never run the turn's tools again;
/// the dead letter (or its absence, if the crash came first) is
/// reconciled by the sweep instead of replaying.
pub(crate) fn retire_uncertain(store: &Store, turn: &str) -> Result<()> {
    publish(store, &control_root(store, turn)?.join("uncertain"), b"uncertain tool outcome")
}

pub(crate) fn uncertain(store: &Store, turn: &str) -> bool {
    control_root(store, turn).is_ok_and(|path| path.join("uncertain").is_dir())
}

/// Retire an uncertain turn without replaying it, verified: the
/// no-replay tombstone first, then the dead letter, and only then
/// may the caller clear the admission fence. Idempotent across a
/// crash at any step: a job found beside an existing dead letter is
/// deleted, never respawned (a second dead-letter publish would
/// also fail against the immutable first record and wedge the job
/// in the sweep). A turn with no webhook job and no dead letter
/// (a client or heartbeat turn, or one already disposed of) has no
/// payload to retain, so the tombstone alone is terminal. Any
/// other outcome is an error: the caller must park behind the
/// still-Blocked journal instead of clearing it, because clearing
/// first is what left the parent job runnable with no dead letter
/// and no tombstone (2026-12-25, issue #134).
pub(crate) fn retire_uncertain_job(
    store: &Store,
    turn: &str,
    detail: Option<&str>,
    error: Option<&anyhow::Error>,
) -> Result<()> {
    retire_uncertain(store, turn)?;
    ensure!(uncertain(store, turn), "uncertain tombstone not published");
    let job = store.root().join("webhook-jobs-v1").join(turn);
    if store.has_webhook_dead_letter(turn) {
        store.delete_webhook_job(turn);
        store.release_webhook_claim(turn);
    } else if job.try_exists()? {
        store.dead_letter_with_diagnostics(turn, "uncertain_tool_outcome", detail, error);
    } else {
        return Ok(());
    }
    ensure!(
        store.has_webhook_dead_letter(turn) && !job.try_exists()?,
        "uncertain dead letter not retained"
    );
    Ok(())
}

pub(crate) fn retire_ack(store: &Store, turn: &str) -> Result<()> {
    publish(store, &control_root(store, turn)?.join("superseded"), b"superseded ACK")
}

pub(crate) fn superseded(store: &Store, turn: &str) -> Result<bool> {
    Ok(control_root(store, turn)?.join("superseded").is_dir())
}

pub(crate) fn stall_marker(store: &Store, turn: &str) -> Result<PathBuf> {
    Ok(control_root(store, turn)?.join("stall-notice"))
}

pub(crate) fn confirm_stall(store: &Store, turn: &str) -> Result<()> {
    publish(store, &stall_marker(store, turn)?, b"delivered")
}

pub(crate) fn stopped(store: &Store, turn: &str) -> bool {
    interrupted(store, turn)
        || superseded(store, turn).unwrap_or(false)
        || uncertain(store, turn)
}

// An ACK retirement must not interrupt its own in-channel notice.
pub(crate) fn interrupted(store: &Store, turn: &str) -> bool {
    control_root(store, turn).is_ok_and(|path| {
        path.join("stop").is_dir() || path.join("limited").is_dir()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_stop_only() {
        assert!(is_stop(",stop"));
        assert!(is_stop("codex: ,stop"));
        assert!(!is_stop(",stop other"));
        assert!(!is_stop("!stop 012345abcdef"));
        assert!(!is_stop("please stop"));
    }

    #[test]
    fn duplicate_stop_does_not_cancel_the_next_turn() -> Result<()> {
        crate::storage::tests::with_store(|store, _| {
            stop_delivery(store, "delivery-1", Some("turn-1"), &[])?;
            let reopened = Store::new(store.root().parent().unwrap().to_path_buf())?;
            stop_delivery(&reopened, "delivery-1", Some("turn-2"), &[])?;
            assert!(stopped(&reopened, "turn-1"));
            assert!(!stopped(store, "turn-2"));
            stop_delivery(store, "delivery-2", None, &[])?;
            stop_delivery(store, "delivery-2", Some("turn-2"), &[])?;
            assert!(!stopped(store, "turn-2"));
            Ok(())
        })
    }

    #[test]
    fn stop_without_live_turn_tombstones_queued_jobs() -> Result<()> {
        crate::storage::tests::with_store(|store, _| {
            store.save_webhook_job("turn-9", b"{}")?;
            let queued = vec!["turn-9".to_string()];
            stop_delivery(store, "delivery-9", None, &queued)?;
            assert!(stopped(store, "turn-9"));
            assert!(store.webhook_jobs().is_empty());
            // Idempotent: a retry with a different queue changes nothing.
            stop_delivery(store, "delivery-9", None, &["turn-10".to_string()])?;
            assert!(!stopped(store, "turn-10"));
            Ok(())
        })
    }
}
