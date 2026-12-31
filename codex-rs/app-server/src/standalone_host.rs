//! Standalone host: the app-server as its own client.
//!
//! SPIKE — see `STANDALONE_HOST_SCOPE.md` in this crate for the full
//! assessment. This module is an in-process port of the external
//! Python supervisor (`appserver_driver.py`) that currently keeps the
//! Boat Codex agent alive: it holds the app-server's stdio pipe,
//! performs the initialize handshake, resumes a dedicated thread, and
//! restarts interrupted work. Here the same jobs are done through the
//! in-process client ([`crate::in_process`]) so the driver process —
//! and the systemd unit's wrapper around it — can eventually go away.
//!
//! What is ported:
//! - initialize with the stock CLI's client name, so the backend
//!   adopts the same originator (`codex_cli_rs`) and serves the same
//!   model catalog (done by [`crate::in_process::start`] from the
//!   `InitializeParams` assembled in `run_standalone_host`),
//! - resume-or-create of one dedicated thread, its ID persisted in
//!   `$CODEX_HOME/standalone-thread-id`,
//! - turn tracking with the driver's substantive-work test, a
//!   pending-task marker at `$CODEX_HOME/standalone-pending-task.json`,
//!   and exactly one guarded resume turn after a restart.
//!
//! What is deliberately not ported yet (see the scope doc):
//! - the driver's `setup_inbox` bridge-side watch hygiene — the
//!   fork's config-driven automatic subscriptions are expected to
//!   cover it, but that has to be proven on staging, not assumed;
//! - the subscription watchdog that forces a bridge POST to refresh
//!   cached headers when the event stream cannot re-attach — the
//!   in-process host has no stderr to scrape for retry signals, and
//!   the right fix is in core's stream re-attach path, not here.

use std::io::Error as IoError;
use std::io::ErrorKind;
use std::io::Result as IoResult;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use codex_app_server_protocol::AskForApproval;
use codex_app_server_protocol::ClientRequest;
use codex_app_server_protocol::JSONRPCErrorError;
use codex_app_server_protocol::RequestId;
use codex_app_server_protocol::ServerNotification;
use codex_app_server_protocol::ThreadItem;
use codex_app_server_protocol::ThreadItemPayload;
use codex_app_server_protocol::ThreadResumeParams;
use codex_app_server_protocol::ThreadStartParams;
use codex_app_server_protocol::TurnStartParams;
use codex_app_server_protocol::UserInput;
use codex_app_server_remote_client::InProcessServerEvent;
use serde::Deserialize;
use serde::Serialize;

use crate::in_process::InProcessClientHandle;
use crate::in_process::InProcessClientSender;

const THREAD_ID_FILE: &str = "standalone-thread-id";
const PENDING_TASK_FILE: &str = "standalone-pending-task.json";
const RESUME_GRACE: Duration = Duration::from_secs(30);

/// The driver's resume prompt, verbatim. The wording matters: it
/// instructs the resumed turn to verify state before acting, which is
/// what makes an automatic resume safe to issue at all.
const RESUME_PROMPT: &str = "Your previous turn on this thread was interrupted by a scheduled \
restart of the app-server before it could finish (last recorded \
activity: {summary}). Please resume that task from where it left \
off. Before acting, verify the current state of the world and of \
any work in progress, so you do not repeat steps that already \
completed. If the task turns out to be already complete, just \
report that.";

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PendingMarker {
    thread_id: String,
    turn_id: String,
    summary: String,
    is_resume: bool,
    started_at: f64,
}

#[derive(Default)]
struct Tracker {
    active_turn_id: Option<String>,
    active_is_resume: bool,
    substantive: bool,
    summary: String,
    turns_started: usize,
}

fn now_seconds() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

fn marker_path(codex_home: &PathBuf) -> PathBuf {
    codex_home.join(PENDING_TASK_FILE)
}

fn read_marker(codex_home: &PathBuf) -> Option<PendingMarker> {
    let text = std::fs::read_to_string(marker_path(codex_home)).ok()?;
    serde_json::from_str(&text).ok()
}

fn write_marker(codex_home: &PathBuf, marker: &PendingMarker) {
    if let Ok(text) = serde_json::to_string(marker) {
        let _ = std::fs::write(marker_path(codex_home), text);
    }
}

fn remove_marker(codex_home: &PathBuf) {
    let _ = std::fs::remove_file(marker_path(codex_home));
}

fn remove_marker_if_turn(codex_home: &PathBuf, turn_id: &str) {
    match read_marker(codex_home) {
        Some(marker) if marker.turn_id == turn_id => remove_marker(codex_home),
        Some(_) => {}
        None => remove_marker(codex_home),
    }
}

/// The driver's substantive-work test, ported item for item: shell
/// commands and file changes are work, as are tool calls against any
/// MCP server other than the weechat bridge (standby turns only post
/// to IRC through the bridge and call the clock sleep tool, which
/// surfaces as a weechat tool call or a sleep item, never as one of
/// these).
fn item_summary(item: &ThreadItem) -> Option<String> {
    match &item.payload {
        ThreadItemPayload::CommandExecution { command, .. } => {
            let preview: String = command.chars().take(120).collect();
            Some(format!("commandExecution: {preview}"))
        }
        ThreadItemPayload::FileChange { .. } => Some("fileChange".to_string()),
        ThreadItemPayload::McpToolCall { server, tool, .. } if server != "weechat" => {
            Some(format!("mcpToolCall: {server}/{tool}"))
        }
        _ => None,
    }
}

async fn request_json(
    sender: &InProcessClientSender,
    request: ClientRequest,
) -> IoResult<serde_json::Value> {
    let response = sender.request(request).await?;
    response.map_err(|err: JSONRPCErrorError| {
        IoError::new(
            ErrorKind::InvalidData,
            format!("app-server request failed: {}", err.message),
        )
    })
}

fn thread_id_from(response: &serde_json::Value) -> IoResult<String> {
    response
        .get("thread")
        .and_then(|thread| thread.get("id"))
        .and_then(|id| id.as_str())
        .map(str::to_string)
        .ok_or_else(|| IoError::new(ErrorKind::InvalidData, "response carries no thread id"))
}

/// Resume the persisted thread, or start a fresh one and persist it.
/// Mirrors the driver: approval policy `never`, turns excluded from
/// the resume payload (the rollout on disk is the history).
async fn resume_or_start_thread(
    sender: &InProcessClientSender,
    codex_home: &PathBuf,
) -> IoResult<String> {
    let id_path = codex_home.join(THREAD_ID_FILE);
    if let Ok(saved) = std::fs::read_to_string(&id_path) {
        let saved = saved.trim().to_string();
        if !saved.is_empty() {
            let resumed = request_json(
                sender,
                ClientRequest::ThreadResume {
                    request_id: RequestId::Integer(1),
                    params: ThreadResumeParams {
                        thread_id: saved.clone(),
                        approval_policy: Some(AskForApproval::Never),
                        exclude_turns: true,
                        ..Default::default()
                    },
                },
            )
            .await;
            match resumed {
                Ok(response) => return thread_id_from(&response),
                Err(err) => {
                    tracing::warn!(
                        "standalone host: resuming thread {saved} failed ({err}); starting a fresh thread"
                    );
                }
            }
        }
    }
    let started = request_json(
        sender,
        ClientRequest::ThreadStart {
            request_id: RequestId::Integer(2),
            params: ThreadStartParams {
                approval_policy: Some(AskForApproval::Never),
                ..Default::default()
            },
        },
    )
    .await?;
    let thread_id = thread_id_from(&started)?;
    let _ = std::fs::write(&id_path, format!("{thread_id}\n"));
    Ok(thread_id)
}

/// One guarded resume for a turn the previous generation left cut.
/// Same guards as the driver: wrong thread or an already-resume turn
/// removes the marker without acting; a turn that starts on its own
/// during the grace window stands the resume down.
async fn maybe_resume_interrupted_task(
    sender: InProcessClientSender,
    codex_home: PathBuf,
    thread_id: String,
    tracker: Arc<Mutex<Tracker>>,
) {
    let Some(marker) = read_marker(&codex_home) else {
        return;
    };
    if marker.thread_id != thread_id || marker.is_resume {
        remove_marker_if_turn(&codex_home, &marker.turn_id);
        return;
    }
    tracing::info!(
        "standalone host: turn {} was cut mid-task ({}); waiting {RESUME_GRACE:?} before resuming",
        marker.turn_id,
        marker.summary
    );
    let deadline = tokio::time::Instant::now() + RESUME_GRACE;
    while tokio::time::Instant::now() < deadline {
        if tracker.lock().map(|t| t.turns_started).unwrap_or(0) > 0 {
            remove_marker_if_turn(&codex_home, &marker.turn_id);
            return;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let prompt = RESUME_PROMPT.replace("{summary}", &marker.summary);
    let response = request_json(
        &sender,
        ClientRequest::TurnStart {
            request_id: RequestId::Integer(3),
            params: TurnStartParams {
                thread_id: thread_id.clone(),
                input: vec![UserInput::Text {
                    text: prompt,
                    text_elements: Vec::new(),
                }],
                ..Default::default()
            },
        },
    )
    .await;
    match response {
        Ok(response) => {
            if let Some(new_turn_id) = response
                .get("turn")
                .and_then(|turn| turn.get("id"))
                .and_then(|id| id.as_str())
            {
                // Adopt the resume turn: its own marker is a resume
                // marker, so a second cut is never resumed again.
                write_marker(
                    &codex_home,
                    &PendingMarker {
                        thread_id: thread_id.clone(),
                        turn_id: new_turn_id.to_string(),
                        summary: format!("resume of turn {}", marker.turn_id),
                        is_resume: true,
                        started_at: now_seconds(),
                    },
                );
                if let Ok(mut tracker) = tracker.lock() {
                    tracker.active_turn_id = Some(new_turn_id.to_string());
                    tracker.active_is_resume = true;
                    tracker.substantive = true;
                }
            }
        }
        Err(err) => {
            // A turn raced in after the grace window, or the thread is
            // otherwise driven: stand down, marker left in place,
            // exactly as the driver does.
            tracing::warn!("standalone host: resume turn/start failed ({err}); standing down");
        }
    }
}

fn track_item(
    item: &ThreadItem,
    thread_id: &str,
    turn_id: &str,
    codex_home: &PathBuf,
    tracker: &Arc<Mutex<Tracker>>,
) {
    let Ok(mut tracker) = tracker.lock() else {
        return;
    };
    if tracker.active_turn_id.as_deref() != Some(turn_id) {
        return;
    }
    if tracker.substantive {
        return;
    }
    if let Some(summary) = item_summary(item) {
        tracker.substantive = true;
        tracker.summary = summary.clone();
        write_marker(
            codex_home,
            &PendingMarker {
                thread_id: thread_id.to_string(),
                turn_id: turn_id.to_string(),
                summary,
                is_resume: tracker.active_is_resume,
                started_at: now_seconds(),
            },
        );
    }
}

/// Run the host loop until the event stream closes or the process is
/// asked to stop. Exiting is deliberate: the service manager restarts
/// the unit, and the next generation recovers through the same
/// marker path this one maintains.
pub async fn run(mut client: InProcessClientHandle, codex_home: PathBuf) -> IoResult<()> {
    let sender = client.sender();
    let thread_id = resume_or_start_thread(&sender, &codex_home).await?;
    tracing::info!("standalone host: hosting thread {thread_id}");

    let tracker = Arc::new(Mutex::new(Tracker::default()));
    tokio::spawn(maybe_resume_interrupted_task(
        client.sender(),
        codex_home.clone(),
        thread_id.clone(),
        Arc::clone(&tracker),
    ));

    loop {
        tokio::select! {
            event = client.next_event() => {
                let Some(event) = event else {
                    tracing::warn!("standalone host: event stream closed; exiting for restart");
                    break;
                };
                match event {
                    InProcessServerEvent::ServerNotification(notification) => {
                        match &*notification {
                            ServerNotification::TurnStarted(params) => {
                                if let Ok(mut tracker) = tracker.lock() {
                                    tracker.turns_started += 1;
                                    if tracker.active_turn_id.as_deref() != Some(params.turn.id.as_str()) {
                                        tracker.active_turn_id = Some(params.turn.id.clone());
                                        tracker.active_is_resume = false;
                                        tracker.substantive = false;
                                        tracker.summary.clear();
                                    }
                                }
                            }
                            ServerNotification::ItemStarted(params) => {
                                track_item(
                                    &params.item,
                                    &params.thread_id,
                                    &params.turn_id,
                                    &codex_home,
                                    &tracker,
                                );
                            }
                            ServerNotification::ItemCompleted(params) => {
                                track_item(
                                    &params.item,
                                    &params.thread_id,
                                    &params.turn_id,
                                    &codex_home,
                                    &tracker,
                                );
                            }
                            ServerNotification::TurnCompleted(params) => {
                                remove_marker_if_turn(&codex_home, &params.turn.id);
                                if let Ok(mut tracker) = tracker.lock()
                                    && tracker.active_turn_id.as_deref() == Some(params.turn.id.as_str())
                                {
                                    tracker.active_turn_id = None;
                                    tracker.active_is_resume = false;
                                    tracker.substantive = false;
                                }
                            }
                            _ => {}
                        }
                    }
                    InProcessServerEvent::ServerRequest(request) => {
                        // With approval policy `never` these should not
                        // arrive; fail any that do rather than leave
                        // them hanging, as a stdio client would have to.
                        let _ = client.fail_server_request(
                            request.id().clone(),
                            JSONRPCErrorError {
                                code: -32_000,
                                data: None,
                                message: "standalone host does not service server requests"
                                    .to_string(),
                            },
                        );
                    }
                    InProcessServerEvent::Lagged { skipped } => {
                        tracing::warn!("standalone host: {skipped} events dropped under backpressure");
                    }
                }
            }
            _ = tokio::signal::ctrl_c() => {
                tracing::info!("standalone host: interrupted; shutting down");
                break;
            }
        }
    }
    client.shutdown().await
}
