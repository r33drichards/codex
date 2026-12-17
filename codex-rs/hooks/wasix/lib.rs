//! In-process hooks for the WASIX host. Registration is a Rust API only.
pub mod lifecycle;
#[path = "../src/schema.rs"]
#[allow(
    dead_code,
    reason = "WASIX uses only the supported lifecycle hook inputs"
)]
mod schema;
#[path = "../src/types.rs"]
mod types;

use std::sync::Arc;

use chrono::Utc;
use codex_protocol::ThreadId;
use codex_protocol::models::ResponseItem;
use codex_utils_absolute_path::AbsolutePathBuf;
use futures::future::BoxFuture;
use types::dispatch_after_agent;

pub use types::Hook;
pub use types::HookEvent;
pub use types::HookEventAfterAgent;
pub use types::HookFn;
pub use types::HookPayload;
pub use types::HookResponse;
pub use types::HookResult;

/// Borrow the whole candidate transcript for the duration of the callback.
/// History can contain sensitive model and tool data. It is deliberately
/// separate from the serializable AfterAgent payload.
pub type HistoryHookFn = Arc<
    dyn for<'a> Fn(&'a HookPayload, &'a [ResponseItem]) -> BoxFuture<'a, HookResult> + Send + Sync,
>;

#[derive(Clone)]
pub struct HistoryHook {
    pub name: String,
    pub func: HistoryHookFn,
}

#[derive(Clone, Default)]
pub struct Hooks {
    pub lifecycle: lifecycle::Lifecycle,
    pub after_agent: Vec<Hook>,
    /// The host appends its storage callback last, after any policy checks.
    pub history: Vec<HistoryHook>,
}

impl Hooks {
    /// Run only the standard AfterAgent handlers, as in the native registry.
    pub async fn dispatch(&self, payload: HookPayload) -> Vec<HookResponse> {
        dispatch_after_agent(&self.after_agent, &payload).await
    }

    /// Run after sampling has finished but before accepting the staged history.
    /// A FailedAbort response from either phase must prevent the local commit.
    pub async fn dispatch_with_history(
        &self,
        payload: HookPayload,
        history: &[ResponseItem],
    ) -> Vec<HookResponse> {
        let mut outcomes = dispatch_after_agent(&self.after_agent, &payload).await;
        for hook in &self.history {
            if outcomes
                .last()
                .is_some_and(|r| r.result.should_abort_operation())
            {
                break;
            }
            outcomes.push(HookResponse {
                hook_name: hook.name.clone(),
                result: (hook.func)(&payload, history).await,
            });
        }
        outcomes
    }
}

/// A WASIX socket owns a single thread, so the thread and session IDs coincide.
pub fn after_agent_payload(
    thread_id: ThreadId,
    turn_id: &str,
    input: Vec<String>,
    answer: String,
) -> HookPayload {
    HookPayload {
        session_id: thread_id,
        cwd: AbsolutePathBuf::resolve_path_against_base("/", "/"),
        client: None,
        triggered_at: Utc::now(),
        hook_event: HookEvent::AfterAgent {
            event: HookEventAfterAgent {
                thread_id,
                turn_id: turn_id.to_owned(),
                input_messages: input,
                last_assistant_message: Some(answer),
            },
        },
    }
}
