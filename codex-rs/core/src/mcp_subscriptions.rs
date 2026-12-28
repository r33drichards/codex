//! Automatic, thread-scoped subscriptions for explicitly configured MCP servers.
use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Weak;
use std::time::Duration;

use codex_login::AuthManager;
use codex_mcp::AutomaticMcpSubscription;
use codex_mcp::EventStreamAttach;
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

/// The bridge contract grants a heartbeat every 20 seconds. A stream that
/// carries nothing at all — no event, no heartbeat — for 75 seconds has
/// missed three heartbeats: the connection is dead even if the transport
/// has not surfaced an error, so tear it down and reconnect instead of
/// waiting for a body error that may never arrive.
const STREAM_SILENCE_DEADLINE: Duration = Duration::from_secs(75);

/// The newest native position of one channel's lines that this subscription
/// has actually received and handled.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct ChannelPosition {
    epoch: String,
    seq: u64,
}

fn new_consumer_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

/// Durable per-subscription stream state, kept under CODEX_HOME so that a
/// reconnect — in this process or a later one — resumes as the same logical
/// consumer and can tell the server exactly what it received. Without it a
/// reconnect is a stranger: the server cannot distinguish it from a second
/// consumer, and events the server handed to a dead connection are gone.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct SubscriptionStreamState {
    #[serde(default = "new_consumer_id")]
    consumer: String,
    #[serde(default)]
    epoch: u64,
    #[serde(default)]
    channels: BTreeMap<String, ChannelPosition>,
}

impl SubscriptionStreamState {
    async fn load(path: &Path) -> Self {
        if let Ok(contents) = tokio::fs::read(path).await
            && let Ok(state) = serde_json::from_slice::<Self>(&contents)
        {
            return state;
        }
        Self {
            consumer: new_consumer_id(),
            epoch: 0,
            channels: BTreeMap::new(),
        }
    }

    async fn save(&self, path: &Path) {
        let Some(parent) = path.parent() else {
            return;
        };
        if let Err(error) = tokio::fs::create_dir_all(parent).await {
            tracing::warn!(path = %path.display(), %error, "failed to create MCP subscription state directory");
            return;
        }
        let Ok(contents) = serde_json::to_vec_pretty(self) else {
            return;
        };
        // Write-then-rename so a crash mid-save keeps the previous state.
        let tmp = path.with_extension("json.tmp");
        if tokio::fs::write(&tmp, contents).await.is_ok() {
            let _ = tokio::fs::rename(&tmp, path).await;
        }
    }

    fn attach(&self) -> EventStreamAttach {
        let cursor = if self.channels.is_empty() {
            None
        } else {
            Some(serde_json::json!({ "channels": self.channels }).to_string())
        };
        EventStreamAttach {
            cursor,
            consumer: Some(self.consumer.clone()),
            epoch: Some(self.epoch),
        }
    }

    fn is_duplicate(&self, channel: &str, epoch: &str, seq: u64) -> bool {
        self.channels
            .get(channel)
            .is_some_and(|position| position.epoch == epoch && seq <= position.seq)
    }

    fn record(&mut self, channel: &str, epoch: &str, seq: u64) {
        match self.channels.get_mut(channel) {
            Some(position) if position.epoch == epoch => {
                position.seq = position.seq.max(seq);
            }
            _ => {
                self.channels.insert(
                    channel.to_string(),
                    ChannelPosition {
                        epoch: epoch.to_string(),
                        seq,
                    },
                );
            }
        }
    }
}

/// One state file per distinct subscription (server, event name, arguments).
/// FNV-1a over the canonical identity: stable across runs, no new dependency.
fn state_path(codex_home: &Path, watch: &AutomaticMcpSubscription) -> PathBuf {
    let identity = serde_json::json!({
        "server": watch.server,
        "name": watch.subscription.name,
        "arguments": watch.subscription.arguments,
    })
    .to_string();
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in identity.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    codex_home
        .join("mcp-event-subscriptions")
        .join(format!("{hash:016x}.json"))
}

/// The bridge stamps each event with the native position of its IRC line as
/// `message_id` ("<epoch>:<sequence>") alongside the channel it came from.
fn event_position(notification: &McpEventNotification) -> Option<(String, String, u64)> {
    if notification.method != "notifications/events/event" {
        return None;
    }
    let params = notification.params.as_ref()?;
    let data = params.get("data")?;
    let channel = data.get("channel_id")?.as_str()?;
    let message_id = data.get("message_id")?.as_str()?;
    let (epoch, seq) = message_id.rsplit_once(':')?;
    Some((channel.to_string(), epoch.to_string(), seq.parse().ok()?))
}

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
    let session = Arc::clone(&thread.session);
    let thread = Arc::downgrade(thread);
    tokio::spawn(async move {
        let codex_home = session.codex_home().await.as_path().to_path_buf();
        drop(session);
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
                    codex_home.clone(),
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

async fn activate(
    client: &McpResourceClient,
    watch: &AutomaticMcpSubscription,
    attach: &EventStreamAttach,
) -> anyhow::Result<McpEventStream> {
    let mut stream = client.open_automatic_event_stream(watch, Some(attach)).await?;
    while let Some(notification) = stream.recv().await? {
        match notification.method.as_str() {
            "notifications/events/active" if stream.wake_on_event() => return Ok(stream),
            "notifications/events/terminated" => break,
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
    codex_home: PathBuf,
) {
    let state_file = state_path(&codex_home, &watch);
    let mut state = SubscriptionStreamState::load(&state_file).await;
    let mut delay = Duration::from_secs(1);
    loop {
        // Cancel before sending filters or submitting input after a policy change.
        if !configured.borrow().contains(&watch) {
            return;
        }
        // Every attach is a new epoch of the same logical consumer, so the
        // server can order this connection against any stale one it still
        // holds and let this one take over the inbox.
        state.epoch += 1;
        state.save(&state_file).await;
        let attach = state.attach();
        if let Ok(Ok(mut stream)) =
            tokio::time::timeout(ACTIVATION_TIMEOUT, activate(&client, &watch, &attach)).await
        {
            'stream: loop {
                let notification =
                    match tokio::time::timeout(STREAM_SILENCE_DEADLINE, stream.recv()).await {
                        Ok(Ok(Some(notification))) => notification,
                        Ok(Ok(None)) => break 'stream,
                        Ok(Err(error)) => {
                            tracing::warn!(server = %watch.server, %error, "automatic MCP event stream failed");
                            break 'stream;
                        }
                        Err(_) => {
                            tracing::warn!(server = %watch.server, deadline = ?STREAM_SILENCE_DEADLINE, "automatic MCP event stream went silent; treating it as dead");
                            break 'stream;
                        }
                    };
                if notification.method == "notifications/events/terminated" {
                    return;
                }
                let position = event_position(&notification);
                if let Some((channel, epoch, seq)) = &position
                    && state.is_duplicate(channel, epoch, *seq)
                {
                    // A replay of an event this subscription already handled
                    // (the server replays from the confirmed position, and a
                    // crash between submit and save can re-deliver one).
                    continue 'stream;
                }
                let Some(request) =
                    mcp_event_turn_input(&watch.server, &watch.subscription.name, &notification)
                else {
                    continue 'stream;
                };
                let Some(thread) = thread.upgrade() else {
                    return;
                };
                delay = Duration::from_secs(1);
                let submitted = tokio::select! {
                    biased;
                    _ = configured.wait_for(|current| !current.contains(&watch)) => return,
                    () = stream.wait_for_access_change() => return,
                    result = thread.start_or_steer_turn(request) => result,
                };
                match submitted {
                    Ok(TurnInputSubmission::NotSubmitted { reason }) => {
                        tracing::warn!(server = %watch.server, ?reason, "automatic MCP event was not admitted");
                        if let Some((channel, epoch, seq)) = &position {
                            state.record(channel, epoch, *seq);
                            state.save(&state_file).await;
                        }
                    }
                    Err(error) => {
                        tracing::warn!(server = %watch.server, %error, "failed to submit automatic MCP event");
                        // Not recorded: the next attach replays this event
                        // from the last confirmed position.
                    }
                    Ok(_) => {
                        if let Some((channel, epoch, seq)) = &position {
                            state.record(channel, epoch, *seq);
                            state.save(&state_file).await;
                        }
                    }
                }
            }
        }
        tracing::warn!(server = %watch.server, ?delay, "retrying automatic MCP subscription");
        tokio::time::sleep(delay).await;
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
