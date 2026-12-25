//! A direct MCP batch dispatches in order. At most one call can be in flight.
//! A durable result closes that call before the next one may start.
use super::Entry;
use super::Execution;
use super::Journal;
use super::MAX_RECOVERIES;
use super::Phase;
use super::Saved;
use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use codex_protocol::ThreadId;
use codex_protocol::mcp::CallToolResult;
use codex_protocol::models::ResponseItem;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use serde_json::json;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Batch {
    model: Vec<ResponseItem>,
    completed: Vec<Value>,
    pending: Option<Value>,
}

impl Batch {
    fn begin(&mut self, item: &Value) -> Result<()> {
        let next = self
            .model
            .iter()
            .filter_map(|item| match item {
                ResponseItem::FunctionCall { call_id, .. } => Some(call_id),
                _ => None,
            })
            .nth(self.completed.len());
        ensure!(
            self.pending.is_none()
                && item["type"] == "mcpToolCall"
                && next.is_some_and(|id| item["id"] == id.as_str()),
            "unexpected MCP dispatch"
        );
        self.pending = Some(item.clone());
        Ok(())
    }

    fn complete(&mut self, id: &str, result: &CallToolResult) -> Result<()> {
        let mut item = self.pending.take().context("no pending MCP call")?;
        ensure!(item["id"] == id, "MCP result out of order");
        item["status"] = json!(if result.success() {
            "completed"
        } else {
            "failed"
        });
        item["result"] = serde_json::to_value(result)?;
        self.completed.push(item);
        Ok(())
    }
}

impl Execution {
    pub(crate) fn prepare_mcp_batch(&mut self, model: &[ResponseItem], public: Vec<Value>) {
        let Some((lease, saved)) = self.checkpoint() else {
            return;
        };
        // A live JS cell or child makes the preceding inference checkpoint
        // unsafe. Never reconstruct an MCP batch on top of stale state.
        if !lease.fence.0.lock().is_ok_and(|journal| {
            journal
                .active()
                .is_some_and(|entry| entry.phase == Phase::Running)
        }) {
            return;
        }
        saved.progress.public = public;
        saved.batch = Some(Batch {
            model: model.to_vec(),
            completed: vec![],
            pending: None,
        });
    }

    pub(crate) fn before_tool_item(&mut self, item: &Value) -> Result<()> {
        if let Some((lease, saved)) = self.checkpoint()
            && let Some(batch) = &mut saved.batch
        {
            batch.begin(item)?;
            return lease
                .fence
                .update(Some(Phase::Tools), Some(&serde_json::to_vec(saved)?));
        }
        self.before_effects()
    }

    pub(crate) fn record_mcp_result(
        &mut self,
        id: &str,
        result: Option<&CallToolResult>,
    ) -> Result<()> {
        if let Some((lease, saved)) = self.checkpoint()
            && let Some(batch) = &mut saved.batch
        {
            batch.complete(id, result.context("MCP outcome unknown")?)?;
            // A crash from here until the next dispatch is automatically
            // recoverable, even before the follow-up prompt is constructed.
            lease
                .fence
                .update(Some(Phase::Running), Some(&serde_json::to_vec(saved)?))?;
        }
        Ok(())
    }

    pub(crate) fn uncertain_mcp(&self) -> bool {
        let checkpoint = self.recovery.as_ref().map(|(l, s)| (l, s)).or_else(|| {
            self.admission
                .as_ref()
                .and_then(|(l, s)| s.as_ref().map(|s| (l, s)))
        });
        checkpoint.is_some_and(|(lease, saved)| {
            saved.batch.is_some()
                && lease.fence.0.lock().is_ok_and(|journal| {
                    journal
                        .active()
                        .is_some_and(|entry| entry.phase == Phase::Tools)
                })
        })
    }
}

impl Saved {
    pub(super) fn apply_results(&mut self) -> Result<()> {
        let Some(batch) = self.batch.take() else {
            return Ok(());
        };
        ensure!(
            batch.pending.is_none() && !batch.completed.is_empty(),
            "unresolved MCP batch"
        );
        let mut results = Vec::new();
        let mut completed = batch.completed.into_iter();
        for item in &batch.model {
            if let ResponseItem::FunctionCall { call_id, .. } = item {
                if let Some(item) = completed.next() {
                    ensure!(item["id"] == call_id.as_str(), "wrong MCP result");
                    results.push(serde_json::from_value(item["result"].clone())?);
                    self.progress.public.push(item);
                } else {
                    // These calls were never dispatched. Pair them for the
                    // model, without fabricating a public execution record.
                    results.push(CallToolResult::from_error_text(
                        "Skipped before dispatch because the batch was interrupted.".to_owned(),
                    ));
                }
            }
        }
        ensure!(completed.next().is_none(), "extra MCP result");
        self.progress.resolve_mcp_step(batch.model, results)
    }
}

fn blocked(journal: &Journal, entry: &Entry) -> Result<Saved> {
    ensure!(
        entry.phase == Phase::Blocked && !entry.admission_only && entry.attempts < MAX_RECOVERIES,
        "not a recoverable blocked turn"
    );
    journal.check_revision()?;
    serde_json::from_slice(&journal.payload()?).map_err(Into::into)
}

pub(super) fn pending_call(journal: &Journal, entry: &Entry) -> Option<Value> {
    blocked(journal, entry).ok()?.batch?.pending
}

pub(super) fn resolve(
    journal: &mut Journal,
    mut entry: Entry,
    id: ThreadId,
    params: &Value,
) -> Result<Value> {
    let mut saved = blocked(journal, &entry)?;
    let batch = saved.batch.as_mut().context("no MCP batch")?;
    let call_id = batch.pending.as_ref().context("no pending tool")?["id"]
        .as_str()
        .context("invalid MCP call")?
        .to_owned();
    let status = params["status"].as_str().context("missing status")?;
    let text = params["text"].as_str().context("missing text")?;
    ensure!(
        matches!(status, "completed" | "failed")
            && !text.trim().is_empty()
            && text.len() <= 64 * 1024
            && params
                == &json!({"threadId":id,"turnId":entry.turn_id,
                                 "callId":call_id,"status":status,"text":text}),
        "invalid resolution"
    );
    let result = CallToolResult {
        content: vec![
            json!({"type":"text", "text":format!("Operator-confirmed {status}: {text}")}),
        ],
        structured_content: None,
        is_error: Some(status == "failed"),
        meta: None,
    };
    batch.complete(&call_id, &result)?;
    saved.apply_results()?;
    // Journal publication fences competing resolutions and cancellation.
    // The worker revalidates login, routing, content and attempt budget.
    entry.phase = Phase::Ready;
    entry.lease_until = 0;
    journal.write(entry, Some(&serde_json::to_vec(&saved)?))?;
    Ok(json!({}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reasoning::Effort;
    use crate::reasoning::Reasoning;
    use crate::recovery::Original;
    use crate::storage::tests::with_store;
    use codex_core::TurnProgress;
    use uuid::Uuid;

    fn saved() -> Result<Saved> {
        let mut progress = TurnProgress::default();
        progress.requests = 1;
        Ok(Saved {
            ordinary: None,
            terminal: None,
            last_tool: None,
            dispatch_returned: false,
            original: Original {
                options: Default::default(),
                input: vec![],
                content_hash: [0; 32],
                started: 1,
                login: None,
                configuration: [0; 32],
            },
            reasoning: Reasoning::new(Some(Effort::Persistent), 1)?,
            progress,
            cells: None,
            submissions: 0,
            batch: Some(Batch {
                model: serde_json::from_value(json!([
                    {"type":"function_call","name":"send","arguments":"{}","call_id":"one"},
                    {"type":"function_call","name":"send","arguments":"{}","call_id":"two"}
                ]))?,
                completed: vec![],
                pending: None,
            }),
        })
    }

    #[test]
    fn restore_known_result_without_dispatching_remaining_siblings() -> Result<()> {
        let mut saved = saved()?;
        let batch = saved.batch.as_mut().unwrap();
        let first = json!({"type":"mcpToolCall","id":"one"});
        let second = json!({"type":"mcpToolCall","id":"two"});
        assert!(batch.begin(&second).is_err());
        batch.begin(&first)?;
        assert!(batch.begin(&second).is_err());
        batch.complete("one", &CallToolResult::from_error_text("declined".into()))?;
        let mut restored: Saved = serde_json::from_slice(&serde_json::to_vec(&saved)?)?;
        restored.apply_results()?;
        assert_eq!(restored.progress.public.len(), 1);
        assert_eq!(restored.progress.public[0]["id"], "one");
        let step = &serde_json::to_value(&restored.progress)?["steps"][0];
        assert_eq!(step["success"], json!([false, false]));
        assert_eq!(step["answers"][0]["call_id"], "one");
        assert_eq!(step["answers"][1]["call_id"], "two");
        assert!(
            step["answers"][1]
                .to_string()
                .contains("Skipped before dispatch")
        );
        Ok(())
    }

    #[test]
    fn resolution_requires_blocked_claim_and_only_one_writer_wins() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            let mut journal = Journal::open(store, id)?;
            let mut saved = saved()?;
            saved
                .batch
                .as_mut()
                .unwrap()
                .begin(&json!({"type":"mcpToolCall","id":"one"}))?;
            let mut entry = Entry {
                turn_id: Uuid::from_u128(7).to_string(),
                revision: 0,
                phase: Phase::Tools,
                lease_until: 0,
                attempts: 1,
                admission_only: false,
                checkpointed: false,
            };
            journal.write(entry.clone(), Some(&serde_json::to_vec(&saved)?))?;
            let params = json!({"threadId":id,"turnId":entry.turn_id,
                "callId":"one","status":"failed","text":"rejected by server"});
            assert!(resolve(&mut journal, entry.clone(), id, &params).is_err());
            entry.phase = Phase::Blocked;
            journal.write(entry.clone(), None)?;
            let mut peer = Journal::open(store, id)?;
            resolve(&mut journal, entry.clone(), id, &params)?;
            assert!(resolve(&mut peer, entry, id, &params).is_err());
            let latest = Journal::open(store, id)?;
            let resolved: Saved = serde_json::from_slice(&latest.payload()?)?;
            assert!(resolved.batch.is_none());
            assert_eq!(resolved.progress.public[0]["status"], "failed");
            assert_eq!(latest.active().unwrap().phase, Phase::Ready);
            assert_eq!(latest.active().unwrap().attempts, 1);
            Ok(())
        })
    }
}
