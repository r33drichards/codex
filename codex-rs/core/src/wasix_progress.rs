//! Model-side recovery at an inference boundary. The host owns the immutable
//! thread prefix, original input, turn identity and exclusive recovery claim.
//! Never re-dispatch calls from the checkpoint.
use super::NestedTools;
use super::TurnEvent;
use super::wasix_response::register_call;
use anyhow::Context;
use anyhow::Result;
use anyhow::bail;
use anyhow::ensure;
use codex_protocol::models::ResponseItem;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use std::collections::HashSet;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TurnProgress {
    /// The next request consumes a slot before sending, including on recovery.
    pub requests: usize,
    pub public: Vec<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) compacted: Option<Vec<ResponseItem>>,
    steps: Vec<CompletedStep>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct CompletedStep {
    model: Vec<ResponseItem>,
    answers: Vec<ResponseItem>,
    // FunctionCallOutputPayload omits this internal field on the wire.
    success: Vec<Option<bool>>,
    notifications: Vec<ResponseItem>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    steering: Vec<ResponseItem>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    event_receipts: Vec<String>,
}

impl TurnProgress {
    pub(super) fn items(&self) -> impl Iterator<Item = &ResponseItem> {
        self.steps.iter().flat_map(|step| {
            step.model
                .iter()
                .chain(&step.answers)
                .chain(&step.notifications)
                .chain(&step.steering)
        })
    }

    pub(super) fn append_to(self, history: &mut Vec<ResponseItem>) {
        for step in self.steps {
            history.extend(step.model);
            history.extend(step.answers);
            history.extend(step.notifications);
            history.extend(step.steering);
        }
    }

    /// Keep the new prefix and the steps it replaces in sync. Otherwise an
    /// MCP checkpoint after compaction would resume with stale history.
    pub(super) fn fold_compacted(&mut self, replacement: &[ResponseItem]) {
        self.compacted = Some(replacement.to_vec());
        let receipts = self.event_receipts();
        self.steps = vec![CompletedStep {
            model: vec![],
            answers: vec![],
            success: vec![],
            notifications: vec![],
            steering: vec![],
            event_receipts: receipts,
        }];
    }

    pub(super) fn steer(&mut self, item: ResponseItem) -> Result<()> {
        self.steps
            .last_mut()
            .context("steering before initial sample")?
            .steering
            .push(item);
        Ok(())
    }

    pub(super) fn steer_event(&mut self, receipt: String, item: ResponseItem) -> Result<()> {
        let step = self
            .steps
            .last_mut()
            .context("follow-up before tool completion")?;
        ensure!(!step.answers.is_empty(), "follow-up before tool completion");
        step.steering.push(item);
        step.event_receipts.push(receipt);
        Ok(())
    }

    pub fn event_receipts(&self) -> Vec<String> {
        self.steps
            .iter()
            .flat_map(|step| step.event_receipts.iter().cloned())
            .collect()
    }

    /// Rebuild the next inference boundary using recorded results only. Use the
    /// same output conversion and call ordering as live MCP dispatch.
    pub fn resolve_mcp_step(
        &mut self,
        model: Vec<ResponseItem>,
        results: Vec<codex_protocol::mcp::CallToolResult>,
    ) -> Result<()> {
        let mut results = results.into_iter();
        let mut answers = Vec::new();
        for item in &model {
            match item {
                ResponseItem::Reasoning { .. } => continue,
                ResponseItem::Message { role, .. } if role == "assistant" => continue,
                ResponseItem::FunctionCall { call_id, .. } => {
                    let output = codex_protocol::models::ResponseInputItem::McpToolCallOutput {
                        call_id: call_id.clone(),
                        output: results.next().context("missing MCP result")?,
                    };
                    answers.push(
                        super::turn_loop::response_input_to_response_item(&output)
                            .context("invalid MCP result")?,
                    );
                }
                _ => bail!("unexpected recovered model output"),
            }
        }
        ensure!(
            !answers.is_empty() && results.next().is_none(),
            "unmatched MCP results"
        );
        self.record(model, answers);
        Ok(())
    }

    /// Fold a recovered tool step into progress. Every call in `model`
    /// must already be paired with an answer in call order; the host
    /// synthesizes aborted/skipped answers for calls whose outcome was
    /// never recorded, so nothing here is re-dispatched.
    pub fn resolve_step(
        &mut self,
        model: Vec<ResponseItem>,
        answers: Vec<ResponseItem>,
    ) -> Result<()> {
        let mut paired = answers.iter();
        for item in &model {
            let call_id = match item {
                ResponseItem::Reasoning { .. } => continue,
                ResponseItem::Message { role, .. } if role == "assistant" => continue,
                ResponseItem::FunctionCall { call_id, .. }
                | ResponseItem::CustomToolCall { call_id, .. } => call_id,
                _ => bail!("unexpected recovered model output"),
            };
            let answer = paired.next().context("missing recovered answer")?;
            let matched = match answer {
                ResponseItem::FunctionCallOutput {
                    call_id: Some(id), ..
                } => id == call_id,
                ResponseItem::CustomToolCallOutput { call_id: id, .. } => id == call_id,
                _ => false,
            };
            ensure!(matched, "unmatched recovered answer");
        }
        ensure!(
            !answers.is_empty() && paired.next().is_none(),
            "unmatched recovered answers"
        );
        self.record(model, answers);
        Ok(())
    }

    pub(super) fn record(&mut self, model: Vec<ResponseItem>, answers: Vec<ResponseItem>) {
        let success = answers
            .iter()
            .map(|item| match item {
                ResponseItem::FunctionCallOutput { output, .. }
                | ResponseItem::CustomToolCallOutput { output, .. } => output.success,
                _ => None,
            })
            .collect();
        self.steps.push(CompletedStep {
            model,
            answers,
            success,
            notifications: vec![],
            steering: vec![],
            event_receipts: vec![],
        });
    }

    pub(super) async fn reserve_request(
        &mut self,
        nested: &NestedTools,
        events: &mpsc::Sender<TurnEvent>,
        checkpoint: bool,
    ) -> Result<()> {
        // Stock Codex has no per-turn sample-count cap: a turn is bounded by
        // context/compaction, provider limits, and interruption, not by an
        // arbitrary request count that would dead-letter long tool work.
        if let Some(last) = self.steps.last_mut() {
            nested.flush(&mut last.notifications).await;
        }
        if checkpoint && self.requests > 0 {
            // Wait for the consumer to collect all earlier completions. Publishing
            // a checkpoint with a partial public transcript would lose items.
            let (sender, receiver) = oneshot::channel();
            events.send(TurnEvent::Checkpoint(sender)).await?;
            self.public = receiver.await.context("checkpoint acknowledgement lost")?;
        }
        self.requests += 1;
        Ok(())
    }

    pub(super) async fn restore(
        &mut self,
        nested: &mut NestedTools,
        call_ids: &mut HashSet<String>,
    ) -> Result<()> {
        ensure!(
            // A reconciled batch precedes the reservation for the next
            // request. Each completed step still needs its own sampled slot.
            self.steps.len() <= self.requests,
            "invalid checkpoint request count"
        );
        if let Some(replacement) = &self.compacted {
            ensure!(
                super::CodexThread::is_compaction_checkpoint(replacement),
                "invalid compacted history"
            );
        }
        if self.steps.is_empty() {
            return Ok(());
        }
        let mut exec_ids = HashSet::new();
        let mut count = 0;
        let mut bytes = 0;
        for step in &mut self.steps {
            // Steering holds two shapes, both written by this same code:
            // user messages from `steer` and folded MCP follow-up events
            // from `steer_event` (FunctionCallOutput, namespace "mcp",
            // name "event", no call_id — the `is_mcp_event` shape).
            // Rejecting the event shape here made every checkpoint that
            // had folded a follow-up unresumable, deterministically.
            ensure!(
                step.steering.iter().all(|item| matches!(
                    item,
                    ResponseItem::Message { role, .. } if role == "user"
                ) || matches!(
                    item,
                    ResponseItem::FunctionCallOutput {
                        call_id: None,
                        namespace: Some(ns),
                        name: Some(name),
                        ..
                    } if ns == "mcp" && name == "event"
                )),
                "invalid checkpoint steering"
            );
            // No per-step tool-call cap (stock parity): a step may record
            // any number of paired answers.
            ensure!(
                step.answers.len() == step.success.len(),
                "invalid checkpoint outputs"
            );
            let mut answers = step.answers.iter_mut().zip(&step.success);
            for item in &step.model {
                match item {
                    ResponseItem::Message { role, .. } if role == "assistant" => continue,
                    ResponseItem::Reasoning { .. } => continue,
                    _ => register_call(item, call_ids)?,
                }
                let (answer, success) = answers.next().context("missing checkpoint output")?;
                let payload = match (item, answer) {
                    (
                        ResponseItem::FunctionCall { call_id, .. },
                        ResponseItem::FunctionCallOutput {
                            call_id: Some(id),
                            output,
                            ..
                        },
                    ) if call_id == id => output,
                    (
                        ResponseItem::CustomToolCall { call_id, .. },
                        ResponseItem::CustomToolCallOutput {
                            call_id: id,
                            name: None,
                            output,
                            ..
                        },
                    ) if call_id == id => {
                        exec_ids.insert(call_id.as_str());
                        output
                    }
                    _ => bail!("unmatched checkpoint output"),
                };
                payload.success = *success;
            }
            ensure!(answers.next().is_none(), "extra checkpoint output");
            // Keep minted nested IDs clear of restored call IDs.
            nested.seed(call_ids.len());
            for notice in &step.notifications {
                let ResponseItem::CustomToolCallOutput {
                    call_id,
                    name: Some(name),
                    output,
                    ..
                } = notice
                else {
                    bail!("invalid checkpoint notification");
                };
                ensure!(
                    name == "exec" && exec_ids.contains(call_id.as_str()),
                    "unknown checkpoint cell"
                );
                let text = output.text_content().context("invalid notification text")?;
                ensure!(
                    count < 32 && text.len() <= 128 * 1024 - bytes,
                    "notification limit reached"
                );
                count += 1;
                bytes += text.len();
            }
        }
        let mut queue = nested.turn.notifications.lock().await;
        queue.count = count;
        queue.bytes = bytes;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use codex_hooks::lifecycle::Lifecycle;
    use codex_protocol::ThreadId;
    use serde_json::json;

    fn tools(tx: &mpsc::Sender<TurnEvent>) -> NestedTools {
        NestedTools::new(
            Lifecycle::default(),
            ThreadId::from_u128(1),
            "test",
            "turn",
            tx,
        )
    }

    fn checkpoint() -> Result<TurnProgress> {
        let mut progress = TurnProgress {
            requests: 2,
            ..Default::default()
        };
        let model = serde_json::from_value(json!([
            {"type":"reasoning","summary":[],"encrypted_content":"opaque"},
            {"type":"function_call","name":"mcp__test__echo","call_id":"echo","arguments":"{}"},
            {"type":"custom_tool_call","name":"exec","call_id":"cell","input":"text(1)"}
        ]))?;
        let mut answers: Vec<ResponseItem> = serde_json::from_value(json!([
            {"type":"function_call_output","call_id":"echo","output":"done"},
            {"type":"custom_tool_call_output","call_id":"cell","output":"1"}
        ]))?;
        if let ResponseItem::FunctionCallOutput { output, .. } = &mut answers[0] {
            output.success = Some(true);
        }
        progress.record(model, answers);
        Ok(progress)
    }

    #[test]
    fn follow_up_requires_a_completed_tool_and_survives_checkpoint() -> Result<()> {
        let event: ResponseItem = serde_json::from_value(json!({
            "type":"function_call_output","namespace":"mcp","name":"event","output":"follow-up"
        }))?;
        let mut idle = TurnProgress::default();
        idle.record(vec![], vec![]);
        assert!(idle.steer_event("b".into(), event.clone()).is_err());

        let mut active = checkpoint()?;
        let count = active.items().count();
        active.steer_event("b".into(), event.clone())?;
        assert_eq!(active.items().last(), Some(&event));
        assert_eq!(active.items().count(), count + 1);
        let resumed: TurnProgress = serde_json::from_slice(&serde_json::to_vec(&active)?)?;
        assert_eq!(resumed.event_receipts(), vec![String::from("b")]);
        assert_eq!(resumed.items().last(), Some(&event));
        Ok(())
    }

    #[tokio::test]
    async fn checkpoint_with_folded_event_steering_restores() -> Result<()> {
        // Regression (dead letter 112): a turn that folded a follow-up
        // MCP event into steering checkpointed fine, but restore only
        // accepted user-message steering, so every resume failed with
        // "invalid checkpoint steering" until the budget burned out.
        let (tx, _) = mpsc::channel(1);
        let mut nested = tools(&tx);
        let mut active = checkpoint()?;
        active.steer_event(
            "b".into(),
            serde_json::from_value(json!({
                "type":"function_call_output","namespace":"mcp","name":"event","output":"follow-up"
            }))?,
        )?;
        let mut resumed: TurnProgress = serde_json::from_slice(&serde_json::to_vec(&active)?)?;
        resumed.restore(&mut nested, &mut HashSet::new()).await?;
        assert_eq!(resumed.event_receipts(), vec![String::from("b")]);
        // A steering item that is neither shape still fails closed.
        let mut forged = checkpoint()?;
        forged.steps[0].steering.push(serde_json::from_value(json!({
            "type":"function_call_output","namespace":"mcp","name":"other","output":"x"
        }))?);
        assert!(
            forged
                .restore(&mut nested, &mut HashSet::new())
                .await
                .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn recovery_preserves_replay_metadata() -> Result<()> {
        let (tx, _) = mpsc::channel(1);
        let mut nested = tools(&tx);
        let mut saved = checkpoint()?;
        nested.notify("cell", "notice".into()).await?;
        saved.reserve_request(&nested, &tx, false).await?;
        let mut resumed: TurnProgress = serde_json::from_slice(&serde_json::to_vec(&saved)?)?;
        let mut ids = HashSet::new();
        resumed.restore(&mut nested, &mut ids).await?;
        assert_eq!(ids.len(), 2);
        assert!(ids.contains("cell"));
        assert!(ids.contains("echo"));
        assert_eq!(resumed.requests, 3);
        assert_eq!(resumed.items().count(), 6);
        let mut committed = vec![];
        resumed.append_to(&mut committed);
        assert!(saved.items().eq(&committed));
        assert!(nested.notify("cell", "x".repeat(128 * 1024)).await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn recovery_fails_closed_on_unpaired_or_duplicate_calls_and_limits() -> Result<()> {
        let (tx, _) = mpsc::channel(1);
        let mut nested = tools(&tx);
        let mut prior = HashSet::from(["echo".to_string()]);
        assert!(
            checkpoint()?
                .restore(&mut nested, &mut prior)
                .await
                .is_err()
        );
        let mut missing = checkpoint()?;
        missing.steps[0].answers.pop();
        missing.steps[0].success.pop();
        assert!(
            missing
                .restore(&mut nested, &mut HashSet::new())
                .await
                .is_err()
        );
        let mut reordered = checkpoint()?;
        reordered.steps[0].answers.swap(0, 1);
        assert!(
            reordered
                .restore(&mut nested, &mut HashSet::new())
                .await
                .is_err()
        );
        // No per-turn sample cap (stock parity): reserving far beyond the
        // old 32-request limit must keep succeeding.
        let mut long = checkpoint()?;
        long.requests = 1_000;
        long.reserve_request(&nested, &tx, false).await?;
        assert_eq!(long.requests, 1_001);
        long.restore(&mut nested, &mut HashSet::new()).await?;
        // No per-step tool-call cap (stock parity): a checkpoint step with
        // more than the old 32 paired answers restores cleanly.
        let mut wide = checkpoint()?;
        for i in 0..40 {
            wide.steps[0].model.push(serde_json::from_value(json!({
                "type":"function_call","name":"echo","call_id":format!("call-{i}"),"arguments":"{}"
            }))?);
            wide.steps[0].answers.push(serde_json::from_value(json!({
                "type":"function_call_output","call_id":format!("call-{i}"),"output":"done"
            }))?);
            wide.steps[0].success.push(Some(true));
        }
        wide.restore(&mut nested, &mut HashSet::new()).await?;
        Ok(())
    }

    #[tokio::test]
    async fn fold_compacted_preserves_receipts_and_restores() -> Result<()> {
        let (tx, _) = mpsc::channel(1);
        let mut nested = tools(&tx);
        let mut progress = checkpoint()?;
        progress.steer_event(
            "receipt-1".into(),
            serde_json::from_value(json!({
                "type":"function_call_output","namespace":"mcp","name":"event","output":"follow-up"
            }))?,
        )?;
        progress.requests = 7;
        let summary = crate::wasix_compact::replacement(&[], "tool effects already committed");
        progress.fold_compacted(&summary);
        assert_eq!(progress.requests, 7);
        assert_eq!(progress.event_receipts(), vec![String::from("receipt-1")]);
        assert_eq!(progress.items().count(), 0);
        let mut resumed: TurnProgress = serde_json::from_slice(&serde_json::to_vec(&progress)?)?;
        resumed.restore(&mut nested, &mut HashSet::new()).await?;
        assert_eq!(resumed.compacted, Some(summary));
        resumed.compacted = Some(vec![]);
        assert!(
            resumed
                .restore(&mut nested, &mut HashSet::new())
                .await
                .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn public_barrier_requires_acknowledgement_before_next_request() -> Result<()> {
        let (tx, mut rx) = mpsc::channel(1);
        let nested = tools(&tx);
        let mut progress = TurnProgress::default();
        progress.reserve_request(&nested, &tx, true).await?;
        assert!(rx.try_recv().is_err());
        let item = json!({"type":"agentMessage","id":"previous"});
        let (result, _) = tokio::join!(progress.reserve_request(&nested, &tx, true), async {
            let Some(TurnEvent::Checkpoint(ack)) = rx.recv().await else {
                panic!("missing barrier")
            };
            ack.send(vec![item.clone()]).expect("waiting sender");
        });
        result?;
        assert_eq!(progress.public, [item]);
        let (result, _) = tokio::join!(progress.reserve_request(&nested, &tx, true), async {
            drop(rx.recv().await);
        });
        assert!(result.is_err());
        assert_eq!(progress.requests, 2);
        Ok(())
    }
}
