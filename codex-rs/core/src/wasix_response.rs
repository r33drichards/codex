//! Translate Codex Responses events into visible items and a single accepted
//! model step. Defer all tool execution until a terminal event is accepted.
use crate::TurnEvent;
use crate::assistant_stream::AssistantMessageStreamParsers;
use crate::turn_loop::{
    AssistantText, SamplingState, assistant_message_is_final, last_assistant_message_from_item,
    raw_assistant_output_text_from_item,
};
use anyhow::{Context, Result, bail, ensure};
use codex_api::ResponseEvent;
use codex_protocol::ToolName;
use codex_protocol::models::ResponseItem;
use reqwest::header::{CONTENT_TYPE, HeaderValue};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::time::Duration;
use tokio::sync::mpsc;

pub(crate) fn model_idle() -> Duration {
    idle_duration(
        std::env::var("CODEX_STREAM_IDLE_TIMEOUT_MS")
            .ok()
            .as_deref(),
    )
}

fn idle_duration(value: Option<&str>) -> Duration {
    value
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|v| *v > 0)
        .map(Duration::from_millis)
        .unwrap_or(Duration::from_secs(300))
}

fn is_event_stream(header: &HeaderValue) -> bool {
    header
        .as_bytes()
        .split(|byte| *byte == b';')
        .next()
        .is_some_and(|mime| mime.trim_ascii().eq_ignore_ascii_case(b"text/event-stream"))
}

/// Apply the same admission checks to fresh model calls and restored checkpoints.
pub(crate) fn register_call(item: &ResponseItem, call_ids: &mut HashSet<String>) -> Result<()> {
    let (ResponseItem::FunctionCall {
        call_id,
        name,
        namespace,
        ..
    }
    | ResponseItem::CustomToolCall {
        call_id,
        name,
        namespace,
        ..
    }) = item
    else {
        bail!("expected model tool call");
    };
    if let ResponseItem::CustomToolCall { status, .. } = item {
        // Only exec consumes raw source. Never treat a custom call
        // as arguments for wait, an MCP tool, or a different host tool.
        ensure!(
            name == "exec" && matches!(status.as_deref(), None | Some("completed")),
            "unsupported or incomplete custom tool call"
        );
    } else {
        ensure!(name != "exec", "exec requires freeform input");
    }
    // Responses Lite may spell out the default namespace. Keep the
    // original item for replay and resolve its name via the host allowlist.
    ensure!(
        ToolName::new(namespace.clone(), name).is_default_namespace() && !call_id.is_empty(),
        "invalid tool call"
    );
    ensure!(call_ids.insert(call_id.clone()), "duplicate call ID");
    Ok(())
}

pub(crate) struct Sample<'a> {
    events: Option<&'a mpsc::Sender<TurnEvent>>,
    step: usize,
    output: Vec<ResponseItem>,
    state: SamplingState,
    parsers: AssistantMessageStreamParsers,
    active_message: Option<String>,
    call_ids: &'a mut HashSet<String>,
    calls_in_step: usize,
    completed: bool,
    pending_messages: Vec<Value>,
}

impl<'a> Sample<'a> {
    pub(crate) fn new(
        events: impl Into<Option<&'a mpsc::Sender<TurnEvent>>>,
        step: usize,
        call_ids: &'a mut HashSet<String>,
    ) -> Self {
        Self {
            events: events.into(),
            step,
            output: Vec::new(),
            state: SamplingState::default(),
            parsers: AssistantMessageStreamParsers::new(false),
            active_message: None,
            call_ids,
            calls_in_step: 0,
            completed: false,
            pending_messages: Vec::new(),
        }
    }

    // Compaction uses the same terminal-event and citation handling. A summary
    // is private model history, so do not publish intermediate assistant output.
    async fn emit(&self, event: TurnEvent) -> Result<()> {
        if let Some(events) = self.events {
            events.send(event).await?;
        }
        Ok(())
    }

    async fn start_message(&mut self, item: &ResponseItem) -> Result<String> {
        let id = item
            .id()
            .map(ToString::to_string)
            .unwrap_or_else(|| format!("msg-{}-{}", self.step, self.output.len()));
        self.emit(TurnEvent::Started(
            json!({"type":"agentMessage","id":id,"text":""}),
        ))
        .await?;
        Ok(id)
    }

    async fn delta(&self, id: &str, text: String) -> Result<()> {
        if !text.is_empty() {
            self.emit(TurnEvent::Delta {
                id: id.into(),
                text,
            })
            .await?;
        }
        Ok(())
    }

    async fn item_done(&mut self, item: ResponseItem) -> Result<()> {
        match &item {
            ResponseItem::Message { role, phase, .. } if role == "assistant" => {
                let id = match self.active_message.take() {
                    Some(id) => id,
                    None => self.start_message(&item).await?,
                };
                let tail = self.parsers.finish_item(&id);
                self.delta(&id, tail.visible_text).await?;
                let text = last_assistant_message_from_item(&item, false);
                // Deltas are provisional; only accepted messages enter public history.
                self.pending_messages.push(json!({
                    "type":"agentMessage","id":id,"text":text.as_deref().unwrap_or_default(),"phase":phase
                }));
                self.state.record_item(
                    text.map(|text| AssistantText {
                        is_final_answer: assistant_message_is_final(phase.as_ref(), || {
                            !text.trim().is_empty()
                        }),
                        text,
                    }),
                    false,
                );
            }
            ResponseItem::FunctionCall { .. } | ResponseItem::CustomToolCall { .. } => {
                register_call(&item, self.call_ids)?;
                self.calls_in_step += 1;
                ensure!(
                    self.calls_in_step <= crate::MAX_TOOL_CALLS_PER_STEP,
                    "too many tool calls"
                );
                self.state.record_item(None, true);
            }
            ResponseItem::Reasoning { .. } => {}
            _ => bail!("unsupported model output"),
        }
        self.output.push(item);
        Ok(())
    }

    async fn receive(&mut self, event: ResponseEvent) -> Result<bool> {
        match event {
            ResponseEvent::OutputItemAdded(item) => {
                if let Some(text) = raw_assistant_output_text_from_item(&item) {
                    let id = self.start_message(&item).await?;
                    let chunk = self.parsers.seed_item_text(&id, &text);
                    self.delta(&id, chunk.visible_text).await?;
                    self.active_message = Some(id);
                }
            }
            ResponseEvent::OutputTextDelta(text) => {
                if let Some(id) = &self.active_message {
                    let chunk = self.parsers.parse_delta(id, &text);
                    self.delta(id, chunk.visible_text).await?;
                }
            }
            // The final custom_tool_call item supplies the complete source.
            // Input deltas are provisional and cannot authorize execution.
            ResponseEvent::ToolCallInputDelta { .. } => {}
            ResponseEvent::OutputItemDone(item) => self.item_done(item).await?,
            ResponseEvent::Completed {
                end_turn,
                interrupted,
                ..
            } => {
                ensure!(!interrupted, "response interrupted");
                self.state.record_completion(end_turn);
                self.completed = true;
            }
            _ => {}
        }
        Ok(self.completed)
    }

    // A Responses-compatible provider may return application/json despite stream=true.
    async fn receive_json(&mut self, mut response: reqwest::Response) -> Result<()> {
        let mut bytes = Vec::new();
        while let Some(chunk) = tokio::time::timeout(model_idle(), response.chunk()).await?? {
            ensure!(
                bytes.len() + chunk.len() <= 8 * 1024 * 1024,
                "model response too large"
            );
            bytes.extend_from_slice(&chunk);
        }
        let mut data: Value = serde_json::from_slice(&bytes)?;
        if data["status"] == "failed" || data["error"].is_object() && data["status"].is_null() {
            return Err(codex_api::failed_response(data).into());
        }
        ensure!(
            data.get("status").is_none_or(|s| s == "completed") && data["error"].is_null(),
            "incomplete response"
        );
        let output = data.get_mut("output").context("missing output")?.take();
        for item in serde_json::from_value::<Vec<ResponseItem>>(output)? {
            self.item_done(item).await?;
        }
        let event = serde_json::from_value(json!({"type":"response.completed","response":data}))?;
        let terminal = codex_api::process_responses_event(event)
            .map_err(|err| err.into_api_error())?
            .context("missing completion")?;
        self.receive(terminal).await?;
        Ok(())
    }

    pub(crate) async fn parse(
        mut self,
        response: reqwest::Response,
        expects_stream: bool,
    ) -> Result<(Vec<ResponseItem>, SamplingState)> {
        if expects_stream
            || response
                .headers()
                .get(CONTENT_TYPE)
                .is_some_and(is_event_stream)
        {
            let mut stream = codex_api::spawn_response_stream(response, model_idle());
            while let Some(event) = stream.rx_event.recv().await {
                if self.receive(event?).await? {
                    break;
                }
            }
        } else {
            self.receive_json(response).await?;
        }
        ensure!(
            self.completed && self.active_message.is_none(),
            "response ended before completion"
        );
        for message in std::mem::take(&mut self.pending_messages) {
            self.emit(TurnEvent::Completed(message)).await?;
        }
        Ok((self.output, self.state))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_idle_default_and_override() {
        assert_eq!(idle_duration(None), Duration::from_secs(300));
        assert_eq!(idle_duration(Some("0")), Duration::from_secs(300));
        assert_eq!(idle_duration(Some("600001")), Duration::from_millis(600001));
    }

    #[test]
    fn matches_only_the_sse_media_type_ignoring_case_and_parameters() {
        for (value, expected) in [
            ("text/event-stream", true),
            ("Text/Event-Stream ; charset=UTF-8", true),
            ("text/event-stream-extra", false),
            ("application/json; type=text/event-stream", false),
        ] {
            assert_eq!(is_event_stream(&HeaderValue::from_static(value)), expected);
        }
    }

    #[tokio::test]
    async fn default_function_namespaces_preserve_replay_and_call_id_checks() -> Result<()> {
        let call = |namespace: Option<&str>| {
            let mut item = json!({"type":"function_call", "name":"mcp__docs__lookup",
                "call_id":"call_1", "arguments":"{}"});
            if let Some(namespace) = namespace {
                item["namespace"] = json!(namespace);
            }
            serde_json::from_value::<ResponseItem>(item)
        };
        for namespace in [None, Some(""), Some("functions")] {
            let mut ids = HashSet::new();
            let mut sample = Sample::new(None, 1, &mut ids);
            assert!(sample.item_done(call(Some("other"))?).await.is_err());
            let item = call(namespace)?;
            sample.item_done(item.clone()).await?;
            assert!(sample.item_done(call(None)?).await.is_err());
            assert_eq!(sample.output, vec![item]);
            assert!(sample.state.needs_follow_up);
        }
        Ok(())
    }

    #[tokio::test]
    async fn exec_preserves_raw_source_and_shares_ids_with_functions() -> Result<()> {
        let mut ids = HashSet::new();
        let mut sample = Sample::new(None, 1, &mut ids);
        let call = json!({
            "type":"custom_tool_call", "id":"ctc_1", "name":"exec", "namespace":"functions",
            "call_id":"first", "status":"completed",
            "input":"// @exec: {\"yield_time_ms\": 0}\ntext('hello')"
        });
        for event in [
            json!({"type":"response.custom_tool_call_input.delta",
                   "item_id":"ctc_1", "call_id":"first", "delta":"text('not final')"}),
            json!({"type":"response.output_item.done","item":call}),
        ] {
            let event = codex_api::process_responses_event(serde_json::from_value(event)?)
                .map_err(|err| err.into_api_error())?
                .context("missing event")?;
            assert!(!sample.receive(event).await?);
        }
        assert_eq!(serde_json::to_value(&sample.output)?, json!([call]));
        assert!(sample.state.needs_follow_up);
        let wait = serde_json::from_value(json!({
            "type":"function_call", "name":"wait", "call_id":"first", "arguments":"{}"
        }))?;
        assert!(sample.item_done(wait).await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn custom_calls_only_accept_completed_exec_in_the_default_namespace() -> Result<()> {
        let mut ids = HashSet::new();
        let mut sample = Sample::new(None, 1, &mut ids);
        let exec = json!({"type":"custom_tool_call","name":"exec","call_id":"a","input":"text(1)"});
        for (field, invalid) in [
            ("name", "wait"),
            ("name", "mcp__remote__echo"),
            ("namespace", "other"),
            ("status", "incomplete"),
            ("call_id", ""),
        ] {
            let mut call = exec.clone();
            call[field] = json!(invalid);
            assert!(
                sample
                    .item_done(serde_json::from_value(call)?)
                    .await
                    .is_err()
            );
        }
        assert!(sample.output.is_empty());
        sample.item_done(serde_json::from_value(exec)?).await?;
        Ok(())
    }
}
