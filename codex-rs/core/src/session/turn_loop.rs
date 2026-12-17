//! The sampling portion of a Codex turn. Native session services and the
//! remote-only WASIX host supply different I/O, but drive the same checkpoints.
use super::assistant_stream::strip_hidden_assistant_markup;
use codex_protocol::models::McpOutputMode;
use codex_protocol::models::MessagePhase;
use codex_protocol::models::ResponseInputItem;
use codex_protocol::models::ResponseItem;
use std::ops::ControlFlow;

/// Text the harness actually accepted, together with the phase of that message.
#[derive(Clone, Debug)]
pub(crate) struct AssistantText {
    pub(crate) text: String,
    pub(crate) is_final_answer: bool,
}

/// Keep the ordinary last message and the last accepted final distinguishable:
/// commentary after a final must not replace the answer to a stopped root turn.
#[derive(Debug, Default)]
pub(crate) struct AssistantMessages {
    pub(crate) final_answer: Option<String>,
    pub(crate) trailing_commentary: Option<String>,
}

impl AssistantMessages {
    pub(crate) fn record(&mut self, message: AssistantText) {
        if message.is_final_answer {
            self.final_answer = Some(message.text);
            self.trailing_commentary = None;
        } else {
            self.trailing_commentary = Some(message.text);
        }
    }
}

#[derive(Debug)]
pub(crate) struct SamplingRequestResult<L> {
    pub(crate) lineage: Option<L>,
    pub(crate) needs_follow_up: bool,
    pub(crate) worker_self_stop: bool,
    /// Queued mail interrupted sampling and must be drained before the next request.
    pub(crate) mailbox_preempted: bool,
    pub(crate) last_agent_message: AssistantMessages,
}

pub(crate) fn raw_assistant_output_text_from_item(item: &ResponseItem) -> Option<String> {
    if let ResponseItem::Message { role, content, .. } = item
        && role == "assistant"
    {
        let combined = content
            .iter()
            .filter_map(|ci| match ci {
                codex_protocol::models::ContentItem::OutputText { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .collect::<String>();
        return Some(combined);
    }
    None
}

pub(crate) fn last_assistant_message_from_item(
    item: &ResponseItem,
    plan_mode: bool,
) -> Option<String> {
    if let Some(combined) = raw_assistant_output_text_from_item(item) {
        if combined.is_empty() {
            return None;
        }
        let stripped = strip_hidden_assistant_markup(&combined, plan_mode);
        if stripped.trim().is_empty() {
            return None;
        }
        return Some(stripped);
    }
    None
}

pub(crate) fn assistant_message_is_final(
    phase: Option<&MessagePhase>,
    has_visible_text: impl FnOnce() -> bool,
) -> bool {
    match phase {
        Some(MessagePhase::FinalAnswer) => true,
        Some(MessagePhase::Commentary | MessagePhase::PartialAnswer) => false,
        // Without an explicit phase, keep treating visible assistant text as a final answer.
        None => has_visible_text(),
    }
}

pub(crate) fn response_input_to_response_item(input: &ResponseInputItem) -> Option<ResponseItem> {
    match input {
        ResponseInputItem::FunctionCallOutput { call_id, output } => {
            Some(ResponseItem::FunctionCallOutput {
                id: None,
                call_id: Some(call_id.clone()),
                name: None,
                namespace: None,
                output: output.clone(),
                internal_chat_message_metadata_passthrough: None,
            })
        }
        ResponseInputItem::CustomToolCallOutput {
            call_id,
            name,
            output,
        } => Some(ResponseItem::CustomToolCallOutput {
            id: None,
            call_id: call_id.clone(),
            name: name.clone(),
            output: output.clone(),
            internal_chat_message_metadata_passthrough: None,
        }),
        ResponseInputItem::McpToolCallOutput { call_id, output } => {
            let output = output.as_function_call_output_payload(McpOutputMode::PreferStructured);
            Some(ResponseItem::FunctionCallOutput {
                id: None,
                call_id: Some(call_id.clone()),
                name: None,
                namespace: None,
                output,
                internal_chat_message_metadata_passthrough: None,
            })
        }
        ResponseInputItem::ToolSearchOutput {
            call_id,
            status,
            execution,
            tools,
        } => Some(ResponseItem::ToolSearchOutput {
            id: None,
            call_id: Some(call_id.clone()),
            status: status.clone(),
            execution: execution.clone(),
            tools: tools.clone(),
            internal_chat_message_metadata_passthrough: None,
        }),
        _ => None,
    }
}

/// Accumulate all completed items before acting on the terminal event.
/// A later message cannot cancel an outstanding tool continuation.
#[derive(Default)]
pub(crate) struct SamplingState {
    pub(crate) needs_follow_up: bool,
    pub(crate) last_agent_message: AssistantMessages,
}

impl SamplingState {
    pub(crate) fn record_item(&mut self, message: Option<AssistantText>, follow_up: bool) {
        if let Some(message) = message {
            self.last_agent_message.record(message);
        }
        self.needs_follow_up |= follow_up;
    }

    pub(crate) fn record_completion(&mut self, end_turn: Option<bool>) {
        self.needs_follow_up |= end_turn == Some(false);
    }
}

impl<L> SamplingRequestResult<L> {
    pub(crate) fn has_final_answer(&self) -> bool {
        !self.mailbox_preempted && self.last_agent_message.final_answer.is_some()
    }

    fn continuation(self) -> Continuation {
        let AssistantMessages {
            final_answer,
            trailing_commentary,
        } = self.last_agent_message;
        // Self-stop skips the follow-up that would normally replace progress with an answer.
        let commentary = trailing_commentary.filter(|_| !self.worker_self_stop);
        Continuation {
            requested: self.needs_follow_up,
            worker_self_stop: self.worker_self_stop,
            mailbox_preempted: self.mailbox_preempted,
            message: commentary.or(final_answer),
        }
    }
}

pub(crate) struct Continuation {
    pub(crate) requested: bool,
    pub(crate) worker_self_stop: bool,
    pub(crate) mailbox_preempted: bool,
    pub(crate) message: Option<String>,
}

impl Continuation {
    pub(crate) fn may_resume_prompt(&self) -> bool {
        !self.requested && !self.worker_self_stop
    }

    pub(crate) fn model_follow_up(&self) -> bool {
        self.requested && !self.worker_self_stop
    }

    pub(crate) fn needs_follow_up(&self, has_pending_input: bool, resume_prompt: bool) -> bool {
        self.model_follow_up() || has_pending_input || resume_prompt
    }
}

pub(crate) enum Step<C, L> {
    Sampled(SamplingRequestResult<L>, C),
    Retry { drain_input: bool },
    Finish(Option<String>),
}

pub(crate) enum NextStep {
    Retry {
        drain_input: bool,
    },
    Finish(Option<String>),
    Check {
        has_pending_input: bool,
        resume_prompt: bool,
    },
}

/// The session supplies I/O and policy. Keep sampling, input admission,
/// tool continuations and reopening a stopped turn in one driver.
pub(crate) trait TurnRuntime {
    type Error;
    type Context;
    type Lineage;

    async fn sample(
        &mut self,
        drain_input: bool,
    ) -> Result<Step<Self::Context, Self::Lineage>, Self::Error>;

    async fn after_sample(
        &mut self,
        step: &mut Self::Context,
        continuation: &Continuation,
    ) -> Result<NextStep, Self::Error>;

    async fn stop(
        &mut self,
        step: Self::Context,
    ) -> Result<ControlFlow<Option<String>>, Self::Error>;
}

pub(crate) async fn run_turn<R: TurnRuntime>(
    runtime: &mut R,
    mut can_drain_pending_input: bool,
) -> Result<Option<String>, R::Error> {
    loop {
        let (output, mut step) = match runtime.sample(can_drain_pending_input).await? {
            Step::Sampled(output, step) => (output, step),
            Step::Finish(answer) => return Ok(answer),
            Step::Retry { drain_input } => {
                can_drain_pending_input = drain_input;
                continue;
            }
        };
        let continuation = output.continuation();
        can_drain_pending_input = true;
        match runtime.after_sample(&mut step, &continuation).await? {
            NextStep::Retry { drain_input } => {
                can_drain_pending_input = drain_input;
                continue;
            }
            NextStep::Finish(answer) => return Ok(answer),
            NextStep::Check {
                has_pending_input,
                resume_prompt,
            } => {
                if continuation.needs_follow_up(has_pending_input, resume_prompt) {
                    continue;
                }
            }
        }
        if let ControlFlow::Break(answer) = runtime.stop(step).await? {
            return Ok(answer);
        }
    }
}

#[cfg(test)]
#[path = "turn_loop_tests.rs"]
mod tests;
