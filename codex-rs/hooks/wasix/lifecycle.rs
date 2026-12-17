//! Native Codex event names and input schemas, with trusted in-process handlers.
//! WASIX has neither a command runner nor a hook configuration supplied by clients.
use std::sync::Arc;

use anyhow::{Result, ensure};
use codex_protocol::ThreadId;
pub use codex_protocol::protocol::HookEventName;
use futures::future::BoxFuture;
use serde::Serialize;
use serde_json::Value;

use crate::HookResult;
use crate::schema::{
    InterruptCommandInput, NullableString, PostToolUseCommandInput, PreToolUseCommandInput,
    SessionEndCommandInput, SessionStartCommandInput, StopCommandInput,
    UserPromptSubmitCommandInput,
};

pub type Handler = Arc<dyn for<'a> Fn(&'a Value) -> BoxFuture<'a, HookResult> + Send + Sync>;

#[derive(Clone, Default)]
pub struct Lifecycle {
    handlers: Vec<(HookEventName, Handler)>,
}

impl Lifecycle {
    pub fn register(&mut self, event: HookEventName, handler: Handler) {
        self.handlers.push((event, handler));
    }

    pub fn session<'a>(&'a self, id: ThreadId, model: &'a str) -> Session<'a> {
        Session {
            lifecycle: self,
            id,
            model,
        }
    }

    // Only materialize a payload if there is a matching handler. Tool results
    // can be large, and may contain data that must never reach the log.
    fn run<T: Serialize>(
        &self,
        event: HookEventName,
        input: impl FnOnce() -> T,
    ) -> impl Future<Output = Result<()>> + Send + '_ {
        let input = self
            .handlers
            .iter()
            .any(|(name, _)| *name == event)
            .then(|| serde_json::to_value(input()));
        async move {
            if let Some(input) = input {
                let input = input?;
                for (name, handler) in &self.handlers {
                    if *name == event {
                        ensure!(
                            !handler(&input).await.should_abort_operation(),
                            "{event:?} hook aborted"
                        );
                    }
                }
            }
            Ok(())
        }
    }
}

#[derive(Clone, Copy)]
pub struct Session<'a> {
    lifecycle: &'a Lifecycle,
    id: ThreadId,
    model: &'a str,
}

impl Session<'_> {
    pub async fn start(self, resume: bool) -> Result<()> {
        self.lifecycle
            .run(HookEventName::SessionStart, || {
                SessionStartCommandInput::new(
                    self.id,
                    None,
                    "/",
                    self.model,
                    "dontAsk",
                    if resume { "resume" } else { "startup" },
                )
            })
            .await
    }

    pub async fn end(self) -> Result<()> {
        self.lifecycle
            .run(HookEventName::SessionEnd, || SessionEndCommandInput {
                session_id: self.id.to_string(),
                transcript_path: NullableString::from_path(None),
                cwd: "/".into(),
                hook_event_name: "SessionEnd".into(),
                reason: "other".into(),
            })
            .await
    }

    pub async fn user_prompt_submit(self, turn: &str, input: &[String]) -> Result<()> {
        self.lifecycle
            .run(HookEventName::UserPromptSubmit, || {
                UserPromptSubmitCommandInput {
                    session_id: self.id.to_string(),
                    turn_id: turn.into(),
                    agent_id: None,
                    agent_type: None,
                    transcript_path: NullableString::from_path(None),
                    cwd: "/".into(),
                    hook_event_name: "UserPromptSubmit".into(),
                    model: self.model.into(),
                    permission_mode: "dontAsk".into(),
                    prompt: input.join("\n"),
                }
            })
            .await
    }

    pub async fn pre_tool_use(
        self,
        turn: &str,
        call: &str,
        name: &str,
        input: &Value,
    ) -> Result<()> {
        self.lifecycle
            .run(HookEventName::PreToolUse, || PreToolUseCommandInput {
                session_id: self.id.to_string(),
                turn_id: turn.into(),
                agent_id: None,
                agent_type: None,
                transcript_path: NullableString::from_path(None),
                workspace_roots: None,
                cwd: "/".into(),
                hook_event_name: "PreToolUse".into(),
                model: self.model.into(),
                permission_mode: "dontAsk".into(),
                tool_name: name.into(),
                tool_input: input.clone(),
                tool_use_id: call.into(),
                parent_tool_use_id: None,
                workspace_cwd: None,
                tool_target_is_remote: Some(true),
                review_only: false,
            })
            .await
    }

    pub async fn post_tool_use(
        self,
        turn: &str,
        call: &str,
        name: &str,
        input: &Value,
        output: &Value,
    ) -> Result<()> {
        self.lifecycle
            .run(HookEventName::PostToolUse, || PostToolUseCommandInput {
                session_id: self.id.to_string(),
                turn_id: turn.into(),
                agent_id: None,
                agent_type: None,
                transcript_path: NullableString::from_path(None),
                workspace_roots: None,
                cwd: "/".into(),
                hook_event_name: "PostToolUse".into(),
                model: self.model.into(),
                permission_mode: "dontAsk".into(),
                tool_name: name.into(),
                tool_input: input.clone(),
                tool_response: output.clone(),
                tool_use_id: call.into(),
                parent_tool_use_id: None,
                workspace_cwd: None,
                tool_target_is_remote: Some(true),
            })
            .await
    }

    pub async fn stop(self, turn: &str, answer: &str) -> Result<()> {
        self.lifecycle
            .run(HookEventName::Stop, || StopCommandInput {
                session_id: self.id.to_string(),
                turn_id: turn.into(),
                transcript_path: NullableString::from_path(None),
                workspace_roots: None,
                cwd: "/".into(),
                hook_event_name: "Stop".into(),
                model: self.model.into(),
                permission_mode: "dontAsk".into(),
                stop_hook_active: false,
                last_assistant_message: NullableString::from_string(Some(answer.into())),
            })
            .await
    }

    pub async fn interrupt(self, turn: &str) -> Result<()> {
        self.lifecycle
            .run(HookEventName::Interrupt, || InterruptCommandInput {
                session_id: self.id.to_string(),
                turn_id: turn.into(),
                transcript_path: NullableString::from_path(None),
                cwd: "/".into(),
                hook_event_name: "Interrupt".into(),
                model: self.model.into(),
                permission_mode: "dontAsk".into(),
            })
            .await
    }
}
