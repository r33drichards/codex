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
    Completed,
    Failed,
    Stopped,
}

impl Notice {
    fn text(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Working => "still working",
            Self::Completed => "finished",
            Self::Failed => "failed",
            Self::Stopped => "stopped",
        }
    }
}

pub(crate) struct Progress {
    buffer: String,
    receipt: String,
    last_working: Option<Instant>,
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
        let (network, channel) = buffer.strip_prefix("irc.")?.split_once(".#")?;
        if network.is_empty()
            || channel.is_empty()
            || buffer.len() > 180
            || !buffer.bytes().all(|b| b.is_ascii_graphic() && b != b',')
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


    pub(crate) async fn run(
        mut self,
        http: reqwest::Client,
        mut done: tokio::sync::oneshot::Receiver<Notice>,
    ) {
        let Ok(Ok(mut mcp)) = tokio::time::timeout(Duration::from_secs(6), Mcp::open(http)).await
        else {
            eprintln!("IRC progress connection failed receipt={}", self.receipt);
            return;
        };
        self.emit(&mut mcp, Notice::Started).await;
        loop {
            tokio::select! {
                biased;
                result = &mut done => {
                    if let Ok(notice) = result {
                        self.emit(&mut mcp, notice).await;
                    }
                    return;
                }
                _ = tokio::time::sleep(WORKING_INTERVAL) => {
                    self.emit(&mut mcp, Notice::Working).await;
                }
            }
        }
    }

    async fn emit(&mut self, mcp: &mut Mcp, notice: Notice) {
        let Some(server) = mcp.unique_server_for_tool(TOOL) else {
            return;
        };
        let Some(args) = self.arguments(notice, Instant::now()) else {
            return;
        };
        // A slow or failed notification must not fail or retry the accepted turn.
        let result = tokio::time::timeout(SEND_TIMEOUT, mcp.call(&server, TOOL, args)).await;
        if !matches!(result, Ok(Ok(ref response)) if response["isError"] != true) {
            eprintln!("IRC progress delivery failed receipt={}", self.receipt);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notices_have_fixed_destination_and_text_and_working_is_throttled() {
        let mut progress = Progress::new("irc.test.#codex".into(), "abc").unwrap();
        let now = Instant::now();
        assert_eq!(
            progress.arguments(Notice::Started, now),
            Some(json!({"buffer":"irc.test.#codex","arguments":"[Codex abc] started"}))
        );
        assert!(progress.arguments(Notice::Working, now).is_none());
        assert!(progress.arguments(Notice::Working, now + WORKING_INTERVAL).is_some());
        assert_eq!(
            progress.arguments(Notice::Completed, now + WORKING_INTERVAL),
            Some(json!({"buffer":"irc.test.#codex","arguments":"[Codex abc] finished"}))
        );
    }

    #[test]
    fn defaults_only_to_a_channel_pinned_by_a_weechat_route() {
        let filter = json!({"channel_id":"irc.test.#codex"});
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
        assert!(Progress::new("irc.test.#codex".into(), "/quit").is_none());
    }
}
