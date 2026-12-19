//! Durable, receipt-targeted controls for trusted WeeChat operator messages.
use crate::storage::{Store, read_record};
use anyhow::{Result, ensure};
use serde_json::Value;
use std::{fs, path::{Path, PathBuf}};

const MAX_STEER: usize = 8;
const MAX_EVENT: usize = 32 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Command<'a> {
    Steer { receipt: &'a str, text: &'a str },
    Stop { receipt: &'a str },
}

pub(crate) fn command(text: &str) -> Option<Command<'_>> {
    let text = text.trim();
    // A mention-triggered channel may prefix controls with "nick: ".
    let text = match text.split_once(": ") {
        Some((nick, rest))
            if nick.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
                && !nick.is_empty() => rest,
        _ => text,
    };
    let (verb, args) = text.split_once(' ')?;
    let (receipt, rest) = args.trim_start().split_once(' ').unwrap_or((args.trim_start(), ""));
    if receipt.len() != 12 || !receipt.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    match (verb, rest.trim()) {
        ("!stop", "") => Some(Command::Stop { receipt }),
        ("!steer", text) if !text.is_empty() => Some(Command::Steer { receipt, text }),
        _ => None,
    }
}

fn control_root(store: &Store, turn: &str) -> Result<PathBuf> {
    ensure!(
        !turn.is_empty() && turn.len() <= 128
            && turn.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'),
        "invalid control turn"
    );
    Ok(store.root().join("webhook-controls-v1").join(turn))
}

fn publish(store: &Store, path: &Path, bytes: &[u8]) -> Result<()> {
    fs::create_dir_all(path.parent().expect("control path parent"))?;
    if path.exists() {
        return Ok(());
    }
    match store.publish(path, bytes) {
        Ok(()) => Ok(()),
        Err(_) if path.exists() => Ok(()), // Duplicate receipt won the publication race.
        Err(error) => Err(error),
    }
}

pub(crate) fn stop(store: &Store, turn: &str) -> Result<()> {
    // Keep the small tombstone even after job cleanup. A later redelivery must
    // not restart a cancelled turn.
    publish(store, &control_root(store, turn)?.join("stop"), b"stop")
}

pub(crate) fn stopped(store: &Store, turn: &str) -> bool {
    control_root(store, turn).is_ok_and(|path| path.join("stop").is_dir())
}

pub(crate) fn steer(store: &Store, turn: &str, receipt: &str, event: &Value) -> Result<()> {
    ensure!(
        !receipt.is_empty() && receipt.len() <= 128
            && receipt.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'),
        "invalid steering receipt"
    );
    let bytes = serde_json::to_vec(&(crate::millis(), event))?;
    ensure!(bytes.len() <= MAX_EVENT, "steering event too large");
    let dir = control_root(store, turn)?.join("steer");
    let path = dir.join(receipt);
    if path.exists() {
        return Ok(());
    }
    ensure!(
        fs::read_dir(&dir).map_or(0, |entries| entries.flatten().take(MAX_STEER).count())
            < MAX_STEER,
        "too many steering events"
    );
    publish(store, &path, &bytes)
}

pub(crate) fn pending(store: &Store, turn: &str) -> Vec<(String, Value)> {
    let Ok(root) = control_root(store, turn) else { return Vec::new() };
    let Ok(entries) = fs::read_dir(root.join("steer")) else { return Vec::new() };
    let mut records: Vec<_> = entries
        .flatten()
        .take(MAX_STEER)
        .filter_map(|entry| {
            let receipt = entry.file_name().into_string().ok()?;
            let bytes = read_record(&entry.path(), MAX_EVENT).ok()?;
            let (when, event): (u64, Value) = serde_json::from_slice(&bytes).ok()?;
            Some((when, receipt, event))
        })
        .collect();
    records.sort_by(|left, right| (&left.0, &left.1).cmp(&(&right.0, &right.1)));
    records.into_iter().map(|(_, receipt, event)| (receipt, event)).collect()

}

pub(crate) fn cleanup_steering(store: &Store, turn: &str) {
    if let Ok(root) = control_root(store, turn) {
        let _ = fs::remove_dir_all(root.join("steer"));
        let _ = fs::remove_dir(root);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durable_controls_are_idempotent_and_stop_survives_cleanup() -> Result<()> {
        crate::storage::tests::with_store(|store, _| {
            let event = serde_json::json!({"data":{"text":"narrow the test"}});
            steer(store, "turn-1", "delivery-1", &event)?;
            steer(store, "turn-1", "delivery-1", &event)?;
            let reopened = Store::new(store.root().parent().unwrap().to_path_buf())?;
            assert_eq!(pending(&reopened, "turn-1"), vec![("delivery-1".into(), event)]);
            assert!(pending(&reopened, "turn-2").is_empty());
            stop(&reopened, "turn-1")?;
            cleanup_steering(&reopened, "turn-1");
            assert!(stopped(store, "turn-1"));
            assert!(!stopped(store, "turn-2"));
            assert!(pending(store, "turn-1").is_empty());
            Ok(())
        })
    }

    #[test]
    fn commands_require_an_exact_receipt_and_explicit_verb() {
        assert_eq!(
            command("codex: !steer 012345abcdef only check Ubuntu"),
            Some(Command::Steer { receipt: "012345abcdef", text: "only check Ubuntu" })
        );
        assert_eq!(
            command("!stop 012345abcdef"),
            Some(Command::Stop { receipt: "012345abcdef" })
        );
        assert_eq!(command("please stop"), None);
        assert_eq!(command("!stop 012345abcdef other"), None);
        assert_eq!(command("!steer ../../secrets hello"), None);
    }
}
