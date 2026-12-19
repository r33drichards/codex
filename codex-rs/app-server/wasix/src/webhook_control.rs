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

pub(crate) fn stop_delivery(store: &Store, delivery: &str, target: Option<&str>) -> Result<()> {
    // Persist the target before applying stop. A retry may reach another
    // worker or find a new active turn, but must not cancel a second turn.
    let path = control_root(store, delivery)?.join("stop-target");
    publish(store, &path, target.unwrap_or("-").as_bytes())?;
    let bytes = read_record(&path, 128)?;
    let target = std::str::from_utf8(&bytes)?;
    if target != "-" {
        // Keep the tombstone so redelivery cannot start a cancelled job.
        publish(store, &control_root(store, target)?.join("stop"), b"stop")?;
    }
    Ok(())
}

pub(crate) fn stopped(store: &Store, turn: &str) -> bool {
    control_root(store, turn).is_ok_and(|path| path.join("stop").is_dir())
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
            stop_delivery(store, "delivery-1", Some("turn-1"))?;
            let reopened = Store::new(store.root().parent().unwrap().to_path_buf())?;
            stop_delivery(&reopened, "delivery-1", Some("turn-2"))?;
            assert!(stopped(&reopened, "turn-1"));
            assert!(!stopped(store, "turn-2"));
            stop_delivery(store, "delivery-2", None)?;
            stop_delivery(store, "delivery-2", Some("turn-2"))?;
            assert!(!stopped(store, "turn-2"));
            Ok(())
        })
    }
}
