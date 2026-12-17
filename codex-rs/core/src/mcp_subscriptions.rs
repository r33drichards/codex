//! Automatic, thread-scoped subscriptions for explicitly configured MCP servers.
use std::sync::Arc;
use std::sync::Weak;
use std::time::Duration;

use codex_login::AuthManager;
use codex_mcp::AutomaticMcpSubscription;
use codex_mcp::McpEventNotification;
use codex_mcp::McpEventStream;
use codex_mcp::McpResourceClient;
use codex_protocol::models::FunctionCallOutputPayload;
use codex_protocol::models::ResponseItem;
use codex_protocol::protocol::SessionSource;
use codex_protocol::turn_input::TurnInput;
use codex_protocol::turn_input::TurnInputRequest;
use codex_protocol::turn_input::TurnInputSubmission;
use codex_protocol::turn_input::TurnStartOptions;
use tokio::sync::watch;
use tokio_util::task::AbortOnDropHandle;

use crate::CodexThread;

const ACTIVATION_TIMEOUT: Duration = Duration::from_secs(90);

/// Follow effective MCP configuration, including reloads on a previously idle thread.
/// Neither the supervisor nor a waiting stream keeps the thread's submission channel open.
pub(crate) fn start(thread: &Arc<CodexThread>) {
    if thread.session_source.is_non_root_agent()
        || matches!(thread.session_source, SessionSource::Exec)
        || !thread.startup_metadata().is_user_thread()
    {
        return;
    }
    let runtime = &thread.session.services.mcp_runtime;
    let mut configured = runtime.automatic_event_subscriptions();
    let client = McpResourceClient::new(Arc::clone(runtime));
    let mut auth =
        McpEventStreamAuthChanges::new(Arc::clone(&thread.session.services.auth_manager));
    let terminated = thread.io.session_loop_termination.clone();
    let thread = Arc::downgrade(thread);
    tokio::spawn(async move {
        tokio::pin!(terminated);
        let mut active: Vec<(AutomaticMcpSubscription, AbortOnDropHandle<()>)> = Vec::new();
        loop {
            let watches = configured.borrow_and_update().clone();
            active.retain(|(watch, _)| watches.contains(watch));
            for watch in watches {
                if active.iter().any(|(running, _)| *running == watch) {
                    continue;
                }
                let task = tokio::spawn(listen(
                    thread.clone(),
                    client.clone(),
                    watch.clone(),
                    configured.clone(),
                    auth.clone(),
                ));
                active.push((watch, AbortOnDropHandle::new(task)));
            }
            tokio::select! {
                biased;
                _ = &mut terminated => return,
                () = auth.changed() => return,
                result = configured.changed() => if result.is_err() { return; },
            }
        }
    });
}

/// Only explicit termination is final. Losing the transport before activation is retryable.
async fn activate(
    client: &McpResourceClient,
    watch: &AutomaticMcpSubscription,
) -> anyhow::Result<Option<McpEventStream>> {
    let mut stream = client.open_automatic_event_stream(watch).await?;
    while let Some(notification) = stream.recv().await? {
        match notification.method.as_str() {
            "notifications/events/active" if stream.wake_on_event() => return Ok(Some(stream)),
            "notifications/events/terminated" => return Ok(None),
            _ => {}
        }
    }
    anyhow::bail!("MCP subscription ended before activation")
}

async fn listen(
    thread: Weak<CodexThread>,
    client: McpResourceClient,
    watch: AutomaticMcpSubscription,
    mut configured: watch::Receiver<Vec<AutomaticMcpSubscription>>,
    mut auth: McpEventStreamAuthChanges,
) {
    let mut delay = Duration::from_secs(1);
    loop {
        // A listener may run before the supervisor processes a change of owner or policy.
        let activation = tokio::select! {
            biased;
            () = auth.changed() => return,
            _ = configured.wait_for(|current| !current.contains(&watch)) => return,
            result = tokio::time::timeout(ACTIVATION_TIMEOUT, activate(&client, &watch)) => result,
        };
        if let Ok(Ok(stream)) = activation {
            let Some(mut stream) = stream else {
                return;
            };
            while let Ok(Some(notification)) = tokio::select! {
                biased;
                () = auth.changed() => return,
                result = stream.recv() => result,
            } {
                if notification.method == "notifications/events/terminated" {
                    return;
                }
                let Some(request) =
                    mcp_event_turn_input(&watch.server, &watch.subscription.name, &notification)
                else {
                    continue;
                };
                let Some(thread) = thread.upgrade() else {
                    return;
                };
                delay = Duration::from_secs(1);
                let submitted = tokio::select! {
                    biased;
                    () = auth.changed() => return,
                    _ = configured.wait_for(|current| !current.contains(&watch)) => return,
                    () = stream.wait_for_access_change() => return,
                    result = thread.start_or_steer_turn(request) => result,
                };
                match submitted {
                    Ok(TurnInputSubmission::NotSubmitted { reason }) => {
                        tracing::warn!(server = %watch.server, ?reason, "automatic MCP event was not admitted");
                    }
                    Err(error) => {
                        tracing::warn!(server = %watch.server, %error, "failed to submit automatic MCP event");
                    }
                    Ok(_) => {}
                }
            }
        }
        tracing::warn!(server = %watch.server, ?delay, "retrying automatic MCP subscription");
        tokio::select! {
            biased;
            () = auth.changed() => return,
            () = tokio::time::sleep(delay) => {}
        }
        let Some(session) = thread.upgrade().map(|thread| Arc::clone(&thread.session)) else {
            return;
        };
        tokio::select! {
            biased;
            () = auth.changed() => return,
            _ = configured.wait_for(|current| !current.contains(&watch)) => return,
            () = session.retry_mcp_subscription_startup(&watch) => {}
        }
        delay = (delay * 2).min(Duration::from_secs(60));
    }
}

/// Server data is an unpaired tool result, never a user message. Keep transport
/// metadata and subscription arguments out of model input.
pub fn mcp_event_turn_input(
    server: &str,
    name: &str,
    notification: &McpEventNotification,
) -> Option<TurnInputRequest> {
    if notification.method != "notifications/events/event" {
        return None;
    }
    let params = notification.params.as_ref()?;
    if params.get("name")?.as_str()? != name {
        return None;
    }
    let mut output = serde_json::json!({
        "server": server,
        "name": name,
        "data": params.get("data")?,
    });
    for key in ["eventId", "timestamp"] {
        if let Some(value) = params.get(key).filter(|value| value.is_string()) {
            output[key] = value.clone();
        }
    }
    let item = ResponseItem::FunctionCallOutput {
        id: None,
        call_id: None,
        name: Some("event".to_string()),
        namespace: Some("mcp".to_string()),
        output: FunctionCallOutputPayload::from_text(output.to_string()),
        internal_chat_message_metadata_passthrough: None,
    };
    Some(
        TurnInputRequest::new(TurnInput::ResponseItem(item)).on_start(TurnStartOptions {
            turn_trigger: Some("mcp_event".to_string()),
            ..Default::default()
        }),
    )
}

/// Ends event subscriptions when the signed-in principal changes.
#[derive(Clone)]
pub struct McpEventStreamAuthChanges {
    manager: Arc<AuthManager>,
    receiver: watch::Receiver<u64>,
    revision: u64,
    principal: Option<(Option<String>, Option<String>)>,
}

impl McpEventStreamAuthChanges {
    pub fn new(manager: Arc<AuthManager>) -> Self {
        let receiver = manager.auth_change_receiver();
        let revision = *receiver.borrow();
        let principal = manager
            .auth_cached()
            .map(|auth| (auth.get_account_id(), auth.get_chatgpt_user_id()));
        Self {
            manager,
            receiver,
            revision,
            principal,
        }
    }

    pub async fn changed(&mut self) {
        loop {
            if self
                .manager
                .auth_cached()
                .map(|auth| (auth.get_account_id(), auth.get_chatgpt_user_id()))
                != self.principal
            {
                return;
            }
            if self.receiver.changed().await.is_err() || self.principal == Some((None, None)) {
                return;
            }
            let revision = *self.receiver.borrow_and_update();
            if revision.wrapping_sub(self.revision) > 1 {
                return;
            }
            self.revision = revision;
        }
    }
}
