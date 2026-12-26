//! Best-effort, operator-configured lifecycle notices for a webhook receiver.
use crate::mcp::Mcp;
use serde_json::{Value, json};
use std::time::{Duration, Instant};

const TOOL: &str = "weechat_msg";
const SEND_TIMEOUT: Duration = Duration::from_secs(3);
const WORKING_INTERVAL: Duration = Duration::from_secs(20);

#[derive(Clone, Copy)]
pub(crate) enum Notice {
    Started,
    Working,
    Reconnecting,
    Completed,
    Failed,
    Limit(codex_core::SampleLimit),
    Stopped,
    Blocked,
    Superseded,
    Reconciled,
    Stalled,
    UncertainPending,
    SpawnLimit,
    ContextFull,
}

impl Notice {
    fn text(self) -> String {
        match self {
            Self::Limit(limit) => return format!("{limit} Check tool effects and resend only unfinished work."),
            Self::Started => "started",
            Self::Reconnecting => "reconnecting to model",
            Self::Working => "still working",
            Self::Completed => "finished",
            Self::SpawnLimit => "turn dead-lettered: execution spawn limit reached; check tool effects and resend only unfinished work",
            Self::Failed => "failed",
            Self::Stopped => "stopped",
            Self::ContextFull => "context full: run thread/compact/start, check tool effects and resend only unfinished work",
            Self::Reconciled => "stale block cleared: receipt committed or superseded; no replay, no ongoing work restarted",
            Self::Stalled => "turn stopped: no committed receipt; check tool effects and thread recovery before resuming unfinished work",
            Self::UncertainPending => "earlier turn dead-lettered with uncertain tool outcome; not replayed and queued follow-ups were not blocked by it; check tool effects and resend only unfinished work",
            Self::Superseded => "queued ACK superseded by a later answer; not replayed, prior tool effects unverified",
            Self::Blocked => {
                "blocked: check tool effects, then thread/recovery/cancel; queued follow-ups resume automatically, resend only unfinished dead-lettered work"
            }
        }.to_owned()
    }
}

pub(crate) struct Progress {
    buffer: String,
    receipt: String,
    last_working: Option<Instant>,
}

pub(crate) fn is_channel(buffer: &str) -> bool {
    let Some((network, channel)) = buffer.strip_prefix("irc.").and_then(|s| s.split_once(".#")) else {
        return false;
    };
    !network.is_empty()
        && !channel.is_empty()
        && buffer.len() <= 180
        && buffer.bytes().all(|b| b.is_ascii_graphic() && b != b',')
}

impl Progress {
    pub(crate) fn for_route(
        source: &str,
        event_name: &str,
        filter: &serde_json::Map<String, Value>,
        receipt: &str,
    ) -> Option<Self> {
        if source != "weechat" || event_name != "message.created" {
            return None;
        }
        Self::new(filter.get("channel_id")?.as_str()?.to_owned(), receipt)
    }

    fn new(buffer: String, receipt: &str) -> Option<Self> {
        if !is_channel(&buffer)
            || receipt.is_empty()
            || receipt.len() > 24
            || !receipt.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return None;
        }
        Some(Self {
            buffer,
            receipt: receipt.into(),
            last_working: None,
        })
    }

    fn arguments(&mut self, notice: Notice, now: Instant) -> Option<Value> {
        if matches!(notice, Notice::Working) {
            if self
                .last_working
                .is_some_and(|last| now.duration_since(last) < WORKING_INTERVAL)
            {
                return None;
            }
            self.last_working = Some(now);
        } else if matches!(notice, Notice::Started) {
            self.last_working = Some(now);
        }
        Some(json!({
            "buffer": self.buffer,
            "arguments": format!("[Codex {}] {}", self.receipt, notice.text()),
        }))
    }


    /// `mcp` is a progress clone of the turn's own opened catalog:
    /// a second concurrent full `Mcp::open` collided with the turn
    /// (401s, aborts) and is never needed for one notice tool.
    pub(crate) async fn run(
        mut self,
        mut mcp: Mcp,
        mut done: tokio::sync::oneshot::Receiver<Notice>,
        mut retries: tokio::sync::mpsc::Receiver<()>,
        blocked_delivered: impl FnOnce() + Send + 'static,
    ) {
        self.emit(&mut mcp, Notice::Started).await;
        let mut blocked_delivered = Some(blocked_delivered);
        loop {
            tokio::select! {
                biased;
                result = &mut done => {
                    if let Ok(notice) = result {
                        // A delivered Blocked notice confirms the
                        // pending-notice marker, so the sweep does not
                        // repeat it; an undelivered one stays pending.
                        if matches!(notice, Notice::Blocked) {
                            let delivered = blocked_delivered.take().expect("once");
                            self.emit_confirmed(&mut mcp, notice, delivered).await;
                        } else {
                            self.emit(&mut mcp, notice).await;
                        }
                    }
                    return;
                }
                Some(()) = retries.recv() => {
                    self.emit(&mut mcp, Notice::Reconnecting).await;
                }
                _ = tokio::time::sleep(WORKING_INTERVAL) => {
                    self.emit(&mut mcp, Notice::Working).await;
                }
            }
        }
    }

    /// One terminal notice without the `Started` notice, for a turn
    /// that never started (e.g. admission found an earlier turn
    /// Blocked). Best-effort like every notice here.
    pub(crate) async fn run_once(mut self, mut mcp: Mcp, notice: Notice) {
        self.emit(&mut mcp, notice).await;
    }

    async fn emit(&mut self, mcp: &mut Mcp, notice: Notice) {
        self.emit_confirmed(mcp, notice, || {}).await;
    }

    pub(crate) async fn run_confirmed(
        mut self,
        mut mcp: Mcp,
        notice: Notice,
        delivered: impl FnOnce() + Send + 'static,
    ) {
        self.emit_confirmed(&mut mcp, notice, delivered).await;
    }

    async fn emit_confirmed(
        &mut self,
        mcp: &mut Mcp,
        notice: Notice,
        delivered: impl FnOnce() + Send + 'static,
    ) {
        let Some(server) = mcp.unique_server_for_tool(TOOL) else {
            return;
        };
        let Some(args) = self.arguments(notice, Instant::now()) else {
            return;
        };
        // A slow or failed notification must not fail or retry the
        // accepted turn. Detach the call: timing out on the join
        // handle drops the handle, never the in-flight SSE future
        // mid-read (dropping it was the abort suspect).
        let receipt = self.receipt.clone();
        let mut call_mcp = mcp.progress_clone();
        await_detached(
            async move {
                let result = call_mcp.call(&server, TOOL, args).await;
                // Keep confirmation inside the detached task: a late
                // success still suppresses retries on subsequent sweeps.
                if matches!(result, Ok(ref response) if response.is_object() && response["isError"] != true) {
                    delivered();
                } else {
                    eprintln!("IRC progress delivery failed receipt={receipt}");
                }
            },
            SEND_TIMEOUT,
        )
        .await;
    }
}

/// Await `future` for at most `limit`, but on timeout detach it
/// instead of dropping it: the spawned task keeps running to
/// completion. Dropping an in-flight MCP SSE read future mid-stream
/// is what the timeout must never do.
pub(crate) async fn await_detached<F>(future: F, limit: Duration)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let handle = tokio::spawn(future);
    let _ = tokio::time::timeout(limit, handle).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notices_have_fixed_destination_and_text_and_working_is_throttled() {
        let mut progress = Progress::new("irc.test.#dev".into(), "abc").unwrap();
        let now = Instant::now();
        assert_eq!(
            progress.arguments(Notice::Started, now),
            Some(json!({"buffer":"irc.test.#dev","arguments":"[Codex abc] started"}))
        );
        assert!(progress.arguments(Notice::Working, now).is_none());
        assert!(progress.arguments(Notice::Working, now + WORKING_INTERVAL).is_some());
        assert_eq!(
            progress.arguments(Notice::Completed, now + WORKING_INTERVAL),
            Some(json!({"buffer":"irc.test.#dev","arguments":"[Codex abc] finished"}))
        );
    }

    #[test]
    fn usage_notice_carries_reset_and_recovery() {
        let limit = codex_core::SampleLimit::UsageLimitReached {
            resets_at: chrono::DateTime::from_timestamp(1893456000, 0),
        };
        assert_eq!(Notice::Limit(limit).text(),
            "Usage limit reached. Try again at 2030-01-01 00:00:00 UTC. Check tool effects and resend only unfinished work.");
    }

    #[test]
    fn blocked_notice_names_recovery_cancel_and_dead_letter() {
        let mut progress = Progress::new("irc.test.#dev".into(), "abc").unwrap();
        assert_eq!(
            progress.arguments(Notice::Blocked, Instant::now()),
            Some(json!({
                "buffer": "irc.test.#dev",
                "arguments": "[Codex abc] blocked: check tool effects, then thread/recovery/cancel; queued follow-ups resume automatically, resend only unfinished dead-lettered work",
            }))
        );
    }

    #[test]
    fn defaults_only_to_a_channel_pinned_by_a_weechat_route() {
        let filter = json!({"channel_id":"irc.test.#dev"});
        let filter = filter.as_object().unwrap();
        assert!(Progress::for_route("weechat", "message.created", filter, "abc").is_some());
        assert!(Progress::for_route("whatsapp", "message.created", filter, "abc").is_none());
        assert!(Progress::for_route("weechat", "message.created", &Default::default(), "abc").is_none());
    }

    #[test]
    fn rejects_private_combined_or_multiline_destinations() {
        for buffer in ["irc.test.person", "irc.test.#", "irc.test.#one,#two", "irc.test.#one\n#two"] {
            assert!(Progress::new(buffer.into(), "abc").is_none());
        }
        assert!(Progress::new("irc.test.#dev".into(), "/quit").is_none());
    }

    #[test]
    fn progress_clone_shares_the_turn_catalog() {
        let mcp = Mcp::empty();
        let progress = mcp.progress_clone();
        assert!(mcp.shares_catalog_with(&progress));
    }

    #[test]
    fn missing_irc_tool_does_not_confirm_stall_warning() {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let progress = Progress::new("irc.test.#dev".into(), "abc").unwrap();
        runtime.block_on(progress.run_confirmed(Mcp::empty(), Notice::Stalled, || {
            panic!("missing tool cannot confirm delivery");
        }));
    }

    #[test]
    fn timed_out_emit_is_detached_not_dropped() {
        // A future completing after the emit timeout must still
        // run to completion: timeout drops the handle, not it.
        // (tokio test-util paused time is not enabled in this
        // crate, so use short real durations with wide margins.)
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let (tx, rx) = tokio::sync::oneshot::channel::<()>();
            await_detached(
                async move {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    let _ = tx.send(());
                },
                Duration::from_millis(10),
            )
            .await;
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(5), rx).await,
                Ok(Ok(()))
            );
        });
    }
}
