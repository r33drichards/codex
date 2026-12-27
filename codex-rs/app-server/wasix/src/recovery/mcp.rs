//! Tool steps dispatch in order. At most one call can be in flight.
//! A durable result closes that call before the next one may start.
//! Ordinary webhook turns also checkpoint host-tool steps (exec,
//! run_js, agents): a crash inside a dispatched call resumes with a
//! synthetic `aborted` answer for that call, upstream-style, instead
//! of dead-lettering the message (issue #134).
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
use codex_protocol::models::FunctionCallOutputPayload;
use codex_protocol::models::McpOutputMode;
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

/// One accepted tool step of an ordinary webhook turn, checkpointed
/// before dispatch. `answers` are recorded as each call returns;
/// `pending` is the one dispatched call whose outcome is not yet
/// recorded. On recovery the pending call is answered `aborted`
/// (outcome unknown, verify before repeating) and calls after it,
/// never dispatched, are answered skipped. Nothing is re-dispatched.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Step {
    model: Vec<ResponseItem>,
    answers: Vec<ResponseItem>,
    pending: Option<String>,
    public: Vec<Value>,
    /// Prepared while a JS cell or child was live, so the saved cell
    /// snapshot may be stale on recovery. The step still resumes
    /// aborted; the model verifies state before repeating effects.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    unsafe_state: bool,
}

fn call_id(item: &ResponseItem) -> Option<&str> {
    match item {
        ResponseItem::FunctionCall { call_id, .. }
        | ResponseItem::CustomToolCall { call_id, .. } => Some(call_id),
        _ => None,
    }
}

fn answer_id(item: &ResponseItem) -> Option<&str> {
    match item {
        ResponseItem::FunctionCallOutput {
            call_id: Some(id), ..
        } => Some(id),
        ResponseItem::CustomToolCallOutput { call_id, .. } => Some(call_id),
        _ => None,
    }
}

fn synthetic_answer(call: &ResponseItem, text: &str) -> Result<ResponseItem> {
    let mut output = FunctionCallOutputPayload::from_text(text.to_owned());
    output.success = Some(false);
    Ok(match call {
        ResponseItem::FunctionCall { call_id, .. } => ResponseItem::FunctionCallOutput {
            id: None,
            call_id: Some(call_id.clone()),
            name: None,
            namespace: None,
            output,
            internal_chat_message_metadata_passthrough: None,
        },
        ResponseItem::CustomToolCall { call_id, .. } => ResponseItem::CustomToolCallOutput {
            id: None,
            call_id: call_id.clone(),
            name: None,
            output,
            internal_chat_message_metadata_passthrough: None,
        },
        _ => anyhow::bail!("synthetic answer for non-call item"),
    })
}

impl Step {
    fn next_call(&self) -> Option<&str> {
        self.model
            .iter()
            .filter_map(call_id)
            .nth(self.answers.len())
    }
}

impl Saved {
    /// Whether this checkpoint can resume by answering the pending
    /// call `aborted`: ordinary webhook turns only. Persistent turns
    /// keep the operator-resolution path for a blocked MCP call.
    pub(super) fn resumable_aborted(&self) -> bool {
        self.ordinary.is_some()
            && self.terminal.is_none()
            && (self.step.is_some()
                || self
                    .batch
                    .as_ref()
                    .is_some_and(|batch| batch.pending.is_some() || !batch.completed.is_empty()))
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

    /// Checkpoint an ordinary webhook tool step before dispatch.
    /// Persistent turns keep only the direct-MCP batch checkpoint.
    pub(crate) fn prepare_step(&mut self, model: &[ResponseItem], public: Vec<Value>) {
        let Some((lease, saved)) = self.checkpoint() else {
            return;
        };
        if saved.ordinary.is_none() {
            return;
        }
        // A live JS cell or child (phase Tools from prepare) makes
        // the saved cell snapshot stale, not the model history: the
        // step still checkpoints and resumes aborted, with the model
        // verifying state before repeating any side effect.
        let phase = lease.fence.0.lock().ok().and_then(|journal| {
            journal.active().map(|entry| entry.phase)
        });
        if !matches!(phase, Some(Phase::Running | Phase::Tools)) {
            return;
        }
        saved.progress.public = public;
        saved.step = Some(Step {
            model: model.to_vec(),
            answers: vec![],
            pending: None,
            public: vec![],
            unsafe_state: phase == Some(Phase::Tools),
        });
    }

    pub(crate) fn before_tool_item(&mut self, item: &Value) -> Result<()> {
        if let Some((lease, saved)) = self.checkpoint() {
            let mut recorded = false;
            if let Some(batch) = &mut saved.batch {
                batch.begin(item)?;
                recorded = true;
            }
            if let Some(step) = &mut saved.step
                && step.pending.is_none()
                && item["id"].as_str().is_some_and(|id| step.next_call() == Some(id))
            {
                // The dispatched model-visible call. Nested MCP calls
                // inside exec/run_js have minted ids that never match
                // the step's next call, so the pending marker stays on
                // the host call whose answer the model is waiting for.
                step.pending = item["id"].as_str().map(str::to_owned);
                step.public.push(item.clone());
                recorded = true;
            }
            if recorded {
                return lease
                    .fence
                    .update(Some(Phase::Tools), Some(&serde_json::to_vec(saved)?));
            }
        }
        if let Some((lease, None)) = &self.admission {
            let detail = super::boundary("intent", item["server"].as_str(), item["tool"].as_str());
            return lease.fence.update(Some(Phase::Tools), Some(&serde_json::to_vec(&detail)?));
        }
        self.before_effects()
    }

    /// Record one dispatched call's answer before the next dispatch.
    pub(crate) fn record_step_answer(&mut self, answer: &ResponseItem) -> Result<()> {
        let Some((lease, saved)) = self.checkpoint() else {
            return Ok(());
        };
        let Some(step) = &mut saved.step else {
            return Ok(());
        };
        ensure!(
            step.next_call().is_some_and(|id| answer_id(answer) == Some(id)),
            "step answer out of order"
        );
        step.pending = None;
        step.answers.push(answer.clone());
        if let Some(item) = step.public.last_mut()
            && item["id"].as_str() == answer_id(answer)
            && item["status"] == "inProgress"
        {
            let success = match answer {
                ResponseItem::FunctionCallOutput { output, .. }
                | ResponseItem::CustomToolCallOutput { output, .. } => output.success,
                _ => None,
            };
            item["status"] = json!(if success == Some(false) {
                "failed"
            } else {
                "completed"
            });
        }
        let phase = if step.unsafe_state {
            Phase::Tools
        } else {
            Phase::Running
        };
        lease
            .fence
            .update_progress(Some(phase), Some(&serde_json::to_vec(saved)?))
    }

    /// A live unconfirmed MCP dispatch on an ordinary webhook turn
    /// returns the synthetic aborted result in-turn. Persistent turns
    /// keep operator resolution, so they do not claim this.
    pub(crate) fn aborted_recovery(&self) -> bool {
        let checkpoint = self.recovery.as_ref().map(|(l, s)| (l, s)).or_else(|| {
            self.admission
                .as_ref()
                .and_then(|(l, s)| s.as_ref().map(|s| (l, s)))
        });
        checkpoint.is_some_and(|(_, saved)| saved.ordinary.is_some())
    }

    pub(crate) fn record_mcp_result(
        &mut self,
        id: &str,
        result: Option<&CallToolResult>,
    ) -> Result<()> {
        if let Some((lease, saved)) = self.checkpoint()
            && let Some(batch) = &mut saved.batch
        {
            let aborted;
            let result = match result {
                Some(result) => result,
                None if saved.ordinary.is_some() => {
                    aborted = CallToolResult::from_error_text(
                        codex_core::ABORTED_TOOL_TEXT.to_owned(),
                    );
                    &aborted
                }
                None => anyhow::bail!("MCP outcome unknown"),
            };
            batch.complete(id, result)?;
            // A crash from here until the next dispatch is automatically
            // recoverable, even before the follow-up prompt is constructed.
            lease
                .fence
                .update_progress(Some(Phase::Running), Some(&serde_json::to_vec(saved)?))?;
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
        if let Some(step) = self.step.take() {
            return self.apply_step(step);
        }
        let Some(batch) = self.batch.take() else {
            return Ok(());
        };
        // Ordinary webhook turns resume a pending direct-MCP call
        // with the synthetic aborted result. Persistent turns still
        // require operator resolution before apply_results is called.
        let ordinary = self.ordinary.is_some();
        ensure!(
            (batch.pending.is_none() || ordinary)
                && (!batch.completed.is_empty() || batch.pending.is_some()),
            "unresolved MCP batch"
        );
        let mut results = Vec::new();
        let mut completed = batch.completed.into_iter();
        let mut pending = batch.pending;
        for item in &batch.model {
            if let ResponseItem::FunctionCall { call_id, .. } = item {
                if let Some(item) = completed.next() {
                    ensure!(item["id"] == call_id.as_str(), "wrong MCP result");
                    results.push(serde_json::from_value(item["result"].clone())?);
                    self.progress.public.push(item);
                } else if pending
                    .as_ref()
                    .is_some_and(|item| item["id"] == call_id.as_str())
                {
                    let mut item = pending.take().context("pending MCP call")?;
                    item["status"] = json!("failed");
                    item["error"] = json!({"message": codex_core::ABORTED_TOOL_TEXT});
                    self.progress.public.push(item);
                    results.push(CallToolResult::from_error_text(
                        codex_core::ABORTED_TOOL_TEXT.to_owned(),
                    ));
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

    fn apply_step(&mut self, step: Step) -> Result<()> {
        // A direct-MCP batch recorded alongside the step may hold a
        // completed result for the step's pending call (crash between
        // recording the MCP result and the step answer). That recorded
        // outcome wins over the synthetic aborted answer.
        let batch = self.batch.take();
        let mut batch_completed: Vec<Value> = batch
            .as_ref()
            .map(|batch| batch.completed.clone())
            .unwrap_or_default();
        let mut answers = step.answers.into_iter();
        let mut resolved = Vec::new();
        for item in &step.model {
            let Some(id) = call_id(item) else {
                continue;
            };
            if let Some(answer) = answers.next() {
                ensure!(answer_id(&answer) == Some(id), "wrong step answer");
                resolved.push(answer);
            } else if step.pending.as_deref() == Some(id) {
                if let Some(position) = batch_completed
                    .iter()
                    .position(|done| done["id"] == id)
                {
                    let done = batch_completed.remove(position);
                    let result: CallToolResult =
                        serde_json::from_value(done["result"].clone())?;
                    resolved.push(ResponseItem::FunctionCallOutput {
                        id: None,
                        call_id: Some(id.to_owned()),
                        name: None,
                        namespace: None,
                        output: result
                            .as_function_call_output_payload(McpOutputMode::PreferStructured),
                        internal_chat_message_metadata_passthrough: None,
                    });
                } else {
                    resolved.push(synthetic_answer(item, codex_core::ABORTED_TOOL_TEXT)?);
                }
            } else {
                resolved.push(synthetic_answer(
                    item,
                    "Skipped before dispatch because the step was interrupted.",
                )?);
            }
        }
        ensure!(answers.next().is_none(), "extra step answer");
        // Public items begun in the interrupted step: recorded ones
        // keep their status, the pending one is marked failed.
        for mut item in step.public {
            if let Some(position) = batch_completed
                .iter()
                .position(|done| done["id"] == item["id"])
            {
                item = batch_completed.remove(position);
            }
            if item["status"] == "inProgress" {
                item["status"] = json!("failed");
                item["error"] = json!({"message": codex_core::ABORTED_TOOL_TEXT});
            }
            self.progress.public.push(item);
        }
        self.progress.resolve_step(step.model, resolved)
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
            step: None,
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

    fn ordinary_saved() -> Result<Saved> {
        let mut saved = saved()?;
        saved.ordinary = Some(crate::recovery::OrdinaryMeta {
            scope: "irc".into(),
            trust: true,
        });
        Ok(saved)
    }

    #[test]
    fn ordinary_pending_mcp_call_resumes_aborted_not_dead_lettered() -> Result<()> {
        let mut saved = ordinary_saved()?;
        saved
            .batch
            .as_mut()
            .unwrap()
            .begin(&json!({"type":"mcpToolCall","id":"one","status":"inProgress"}))?;
        assert!(saved.resumable_aborted());
        let mut restored: Saved = serde_json::from_slice(&serde_json::to_vec(&saved)?)?;
        restored.apply_results()?;
        let step = &serde_json::to_value(&restored.progress)?["steps"][0];
        assert_eq!(step["success"], json!([false, false]));
        assert!(step["answers"][0].to_string().contains("aborted:"));
        assert!(
            step["answers"][0]
                .to_string()
                .contains("Verify the current state")
        );
        assert!(
            step["answers"][1]
                .to_string()
                .contains("Skipped before dispatch")
        );
        assert_eq!(restored.progress.public[0]["status"], "failed");
        Ok(())
    }

    #[test]
    fn persistent_pending_mcp_call_still_requires_operator_resolution() -> Result<()> {
        let mut saved = saved()?;
        saved
            .batch
            .as_mut()
            .unwrap()
            .begin(&json!({"type":"mcpToolCall","id":"one"}))?;
        assert!(!saved.resumable_aborted());
        assert!(saved.apply_results().is_err());
        Ok(())
    }

    #[test]
    fn ordinary_host_step_pending_exec_resumes_aborted_with_recorded_answers() -> Result<()> {
        let mut saved = ordinary_saved()?;
        saved.batch = None;
        saved.step = Some(Step {
            model: serde_json::from_value(json!([
                {"type":"function_call","name":"run_js","arguments":"{}","call_id":"first"},
                {"type":"custom_tool_call","name":"exec","call_id":"cell","input":"plant()"},
                {"type":"function_call","name":"send","arguments":"{}","call_id":"later"}
            ]))?,
            answers: serde_json::from_value(json!([
                {"type":"function_call_output","call_id":"first","output":"done"}
            ]))?,
            pending: Some("cell".into()),
            public: vec![
                json!({"type":"dynamicToolCall","id":"first","status":"completed"}),
                json!({"type":"dynamicToolCall","id":"cell","status":"inProgress"}),
            ],
            unsafe_state: false,
        });
        assert!(saved.resumable_aborted());
        let mut restored: Saved = serde_json::from_slice(&serde_json::to_vec(&saved)?)?;
        restored.apply_results()?;
        let step = &serde_json::to_value(&restored.progress)?["steps"][0];
        assert_eq!(step["answers"][0]["output"], "done");
        assert_eq!(step["answers"][1]["type"], "custom_tool_call_output");
        assert_eq!(step["answers"][1]["call_id"], "cell");
        assert!(step["answers"][1].to_string().contains("aborted:"));
        assert!(
            step["answers"][2]
                .to_string()
                .contains("Skipped before dispatch")
        );
        assert_eq!(restored.progress.public[1]["status"], "failed");
        Ok(())
    }

    #[test]
    fn resumable_ordinary_tools_checkpoint_parks_foreign_and_admits_own() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            let own = Uuid::from_u128(9).to_string();
            let mut saved = ordinary_saved()?;
            saved.batch = None;
            saved.step = Some(Step {
                model: serde_json::from_value(json!([
                    {"type":"custom_tool_call","name":"exec","call_id":"cell","input":"plant()"}
                ]))?,
                answers: vec![],
                pending: Some("cell".into()),
                public: vec![],
                unsafe_state: false,
            });
            let payload = serde_json::to_vec(&saved)?;
            let mut entry = Entry {
                turn_id: own.clone(),
                revision: 0,
                phase: Phase::Tools,
                lease_until: 0,
                attempts: 0,
                admission_only: true,
                checkpointed: true,
            };
            // No durable job: nothing can resume it, so it blocks and
            // foreign admission retires it as before.
            let mut journal = Journal::open(store, id)?;
            journal.write(entry.clone(), Some(&payload))?;
            let blocked =
                crate::recovery::reconcile(&mut journal, store, id, 101)?.context("lost turn")?;
            assert_eq!(blocked.phase, Phase::Blocked);
            journal.clear()?;

            // With its job present, the expired Tools checkpoint is
            // Ready to resume aborted; foreign messages park behind
            // it instead of retiring the parent.
            store.save_webhook_job(&own, br#"{"scope":"irc"}"#)?;
            entry.phase = Phase::Blocked;
            journal.write(entry, Some(&payload))?;
            let ready =
                crate::recovery::reconcile(&mut journal, store, id, 101)?.context("lost turn")?;
            assert_eq!(ready.phase, Phase::Ready);
            assert!(crate::recovery::admission(Some(ready.clone()), &own).is_ok());
            assert!(
                crate::recovery::admission(Some(ready), "child")
                    .unwrap_err()
                    .is::<crate::recovery::TurnBusy>()
            );
            Ok(())
        })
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
