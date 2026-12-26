//! Operator triage only: never create a job, receipt, claim or replayable event.
use crate::storage::{Store, read_record};
use anyhow::{Result, ensure};
use codex_protocol::ThreadId;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fs;

pub(super) const TOOL: &str = "report_dead_letter";
const REASONS: [&str; 6] = [
    "uncertain_outcome",
    "blocked",
    "partial_completion",
    "inconsistent_state",
    "missing_resource",
    "other",
];
const MAX_RECORD: usize = 4096;
const PER_TURN: usize = 3;
const PER_DAY: usize = 20;
const DAY: u64 = 86_400_000;

pub(super) fn enabled() -> bool {
    std::env::var("CODEX_AGENT_DEAD_LETTERS").as_deref() == Ok("1")
}

pub(super) fn definition() -> Value {
    json!({"type":"function","name":TOOL,
        "description":"Park a verified problem for operator triage, without blocking this turn or scheduling replay. Cite the returned entry_id. Never include credentials. Reuse a stable key on retry.",
        "parameters":{"type":"object","additionalProperties":false,
        "properties":{
            "reason":{"type":"string","enum":REASONS},
            "context":{"type":"string","description":"What happened and what state was verified (up to 2048 UTF-8 bytes)."},
            "task_ref":{"type":"string","description":"Task or message identifier (up to 256 bytes)."},
            "idempotency_key":{"type":"string","description":"Stable problem identifier (up to 256 bytes)."}
        },"required":["reason","context","task_ref","idempotency_key"]}})
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Report {
    reason: String,
    context: String,
    task_ref: String,
    idempotency_key: String,
}

pub(super) fn enqueue(
    store: &Store,
    thread: ThreadId,
    turn: &str,
    args: Value,
    now: u64,
) -> Result<Value> {
    let report: Report =
        serde_json::from_value(args).map_err(|_| anyhow::anyhow!("invalid report fields"))?;
    ensure!(
        REASONS.contains(&report.reason.as_str()),
        "invalid report reason"
    );
    for (value, limit) in [
        (&report.context, 2048),
        (&report.task_ref, 256),
        (&report.idempotency_key, 256),
    ] {
        ensure!(
            !value.trim().is_empty()
                && value.len() <= limit
                && !value.contains(|c: char| c.is_control() && c != '\n'),
            "empty, invalid or oversized report field"
        );
        ensure!(
            !crate::webhook_secret::sensitive(&Value::String(value.clone())),
            "remove credentials before reporting"
        );
    }
    let key = format!("{:x}", Sha256::digest(report.idempotency_key.as_bytes()));
    let root = store.root().join("webhook-dead-letter-v1");
    fs::create_dir_all(&root)?;
    let mut daily = 0;
    let mut current = 0;
    // Contiguous immutable slots serialize concurrent replicas via Store::publish.
    // A losing writer must account for the winner before trying the next slot.
    // Acknowledgements, like those for harness records, must not delete entries.
    for slot in 1u64.. {
        // Reserved UUIDv8 namespace; never reuse the originating turn UUID.
        let id = uuid::Uuid::from_u128(0x41535452_4144_8c51_8000_000000000000 | u128::from(slot))
            .to_string();
        let path = root.join(&id);
        if !path.try_exists()? {
            ensure!(
                current < PER_TURN,
                "self-report limit reached for this turn"
            );
            ensure!(
                daily < PER_DAY,
                "self-report limit reached for this UTC day"
            );
            let bytes = serde_json::to_vec(&json!({
                "source":"self_report", "enqueued_by":"astra-self-report",
                "threadId":thread.to_string(), "turnId":turn, "entry_id":id,
                "failedAt":now, "deadLetteredAt":now, "replayable":false,
                "failureReason":report.reason, "failureDetail":report.context,
                "task_ref":report.task_ref, "keyDigest":key
            }))?;
            ensure!(
                bytes.len() <= MAX_RECORD,
                "encoded report exceeds 4096 bytes"
            );
            match store.publish(&path, &bytes) {
                Ok(()) => return Ok(json!({"entry_id":id})),
                Err(error) if !path.try_exists()? => return Err(error),
                Err(_) => {}
            }
        }
        let old: Value = serde_json::from_slice(&read_record(&path, MAX_RECORD)?)?;
        ensure!(old["source"] == "self_report", "invalid report slot");
        if old["keyDigest"] == key
            || (old["task_ref"] == report.task_ref
                && old["failureReason"] == report.reason
                && old["failureDetail"] == report.context)
        {
            return Ok(json!({"entry_id":id}));
        }
        current += usize::from(old["turnId"] == turn);
        daily += usize::from(
            old["deadLetteredAt"]
                .as_u64()
                .is_some_and(|t| t / DAY == now / DAY),
        );
    }
    unreachable!()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::tests::with_store;

    fn args(n: usize) -> Value {
        json!({"reason":"blocked","context":format!("Chest {n} missing"),"task_ref":"mine","idempotency_key":format!("problem-{n}")})
    }

    #[test]
    fn retries_survive_restart_and_leave_job_alone() -> Result<()> {
        with_store(|store, thread| {
            store.save_webhook_job("parent", br#"{"event":{}}"#)?;
            let first = enqueue(store, thread, "parent", args(0), 0)?;
            let reopened = Store::new(store.root().parent().unwrap().to_path_buf())?;
            for field in ["context", "idempotency_key"] {
                let mut retry = args(0);
                retry[field] = json!("changed");
                assert_eq!(enqueue(&reopened, thread, "retry", retry, DAY)?, first);
            }
            assert!(!store.has_webhook_dead_letter("parent"));
            assert_eq!(store.webhook_jobs().len(), 1);
            store.dead_letter_webhook_job("parent", "turn_failed", None);
            assert!(store.has_webhook_dead_letter("parent"));
            assert!(store.webhook_jobs().is_empty());
            Ok(())
        })
    }

    #[test]
    fn rejects_secrets_spoofing_and_oversize_before_publication() -> Result<()> {
        with_store(|store, thread| {
            for field in ["reason", "context", "task_ref", "idempotency_key", "turnId"] {
                let mut bad = args(0);
                bad[field] = json!("live_123_fake");
                let error = enqueue(store, thread, "t", bad, 0).unwrap_err();
                assert!(!error.to_string().contains("fake"));
            }
            for (field, value) in [
                ("context", "é".repeat(1025)),
                ("task_ref", "a".repeat(257)),
                ("idempotency_key", "a".repeat(257)),
                ("context", "\"".repeat(2048)),
            ] {
                let mut bad = args(0);
                bad[field] = json!(value);
                assert!(enqueue(store, thread, "t", bad, 0).is_err());
            }
            assert!(
                !store
                    .root()
                    .join("webhook-dead-letter-v1/41535452-4144-8c51-8000-000000000001")
                    .exists()
            );
            let mut good = args(0);
            good["context"] = json!("é".repeat(1024));
            enqueue(store, thread, "t", good, 0)?;
            Ok(())
        })
    }

    #[test]
    fn caps_new_reports_not_retries() -> Result<()> {
        with_store(|store, thread| {
            for i in 0..PER_DAY {
                let turn = format!("t-{}", i / PER_TURN);
                enqueue(store, thread, &turn, args(i), 0)?;
                if i + 1 == PER_TURN {
                    assert!(enqueue(store, thread, &turn, args(i + 1), 0).is_err());
                }
            }
            assert!(enqueue(store, thread, "new", args(PER_DAY), DAY - 1).is_err());
            enqueue(store, thread, "t-0", args(0), DAY - 1)?;
            enqueue(store, thread, "new", args(PER_DAY), DAY)?;
            Ok(())
        })
    }
}
