//! MCP events/stream over a Streamable HTTP POST response. Stream workers
//! never access model credentials or log server payloads.
use super::{ACTIVE, EventServer, Notice, TERMINATED};
use anyhow::{Result, ensure};
use serde_json::{Value, json};
use std::{mem, sync::Arc};
use tokio::{
    sync::{Semaphore, mpsc::Sender},
    time::{Duration, Instant, sleep, timeout_at},
};
use uuid::Uuid;

const SUBSCRIPTION: &str = "io.modelcontextprotocol/subscriptionId";
const MAX_NOTIFICATION: usize = 64 * 1024;
const STARTUP: Duration = Duration::from_secs(90);
const IDLE: Duration = Duration::from_secs(300);

/// One listener can make several requests, each with its own activation
/// barrier and subscription tag. Start failures are surfaced to explicit
/// clients. Automatic listeners can also retry a transient startup failure.
pub(super) async fn listen(
    server: Arc<EventServer>,
    params: Value,
    key: Uuid,
    automatic: bool,
    tx: Sender<Notice>,
    cancellations: Arc<Semaphore>,
) {
    let mut listener = Listener {
        key,
        server,
        params,
        tx,
        cancellations,
        automatic,
        started: false,
        retries: 0,
    };
    loop {
        match listener.attempt().await {
            Ok(End::Terminated) => return,
            Ok(End::Rejected) => break,
            Ok(End::Disconnected) | Err(_) => {}
        }
        if listener.tx.is_closed() {
            return;
        }
        if !automatic && (!listener.started || listener.retries >= 3) {
            break;
        }
        sleep(Duration::from_secs((1u64 << listener.retries).min(60))).await;
        listener.retries = (listener.retries + 1).min(6);
    }
    let _ = listener
        .tx
        .send(Notice {
            key,
            method: TERMINATED.into(),
            params: json!({}),
            eligible: false,
        })
        .await;
}

struct Listener {
    key: Uuid,
    server: Arc<EventServer>,
    params: Value,
    tx: Sender<Notice>,
    cancellations: Arc<Semaphore>,
    automatic: bool,
    started: bool,
    retries: u32,
}

enum End {
    Disconnected,
    Rejected,
    Terminated,
}

impl Listener {
    async fn attempt(&mut self) -> Result<End> {
        // Tool requests on this session have numeric IDs. A new string ID
        // also prevents an old stream from activating a retry.
        let id = Uuid::new_v4().to_string();
        let mut params = self.params.clone();
        let request = self
            .server
            .prepare(&mut params, "events/stream")
            .await?
            .header("Accept", "application/json, text/event-stream")
            .timeout(Duration::from_secs(3600))
            .json(&json!({"jsonrpc":"2.0","id":id,"method":"events/stream","params":params}));
        let mut cancel = Cancel {
            server: Arc::clone(&self.server),
            request_id: Some(id.clone()),
            permits: Arc::clone(&self.cancellations),
        };
        let mut deadline = Instant::now() + STARTUP;
        let mut response = timeout_at(deadline, request.send()).await??;
        let status = response.status();
        if !status.is_success() {
            cancel.request_id = None;
            return Ok(
                if status.is_server_error() || matches!(status.as_u16(), 408 | 429) {
                    End::Disconnected
                } else {
                    End::Rejected
                },
            );
        }
        let mime = response
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.split(';').next())
            .unwrap_or_default()
            .trim();
        if !mime.eq_ignore_ascii_case("text/event-stream") {
            return Ok(End::Rejected);
        }
        let mut active = false;
        let mut sse = Sse::default();
        while let Some(chunk) = timeout_at(deadline, response.chunk()).await?? {
            for byte in chunk {
                let Some(message) = sse.push(byte)? else {
                    continue;
                };
                if message["jsonrpc"] != "2.0" {
                    continue;
                }
                if let Some(response_id) = message.get("id") {
                    if response_id == &id
                        && (message.get("result").is_some() || message.get("error").is_some())
                    {
                        cancel.request_id = None;
                        return Ok(if message.get("error").is_some() {
                            End::Rejected
                        } else {
                            End::Disconnected
                        });
                    }
                    continue;
                }
                let Some(method) = message["method"]
                    .as_str()
                    .filter(|s| s.starts_with("notifications/events/"))
                else {
                    continue;
                };
                let params = &message["params"];
                if params["_meta"][SUBSCRIPTION] != id {
                    continue;
                }
                let eligible =
                    active && self.server.wake_on_event && method == "notifications/events/event";
                if method == ACTIVE {
                    self.started = true;
                    active = true;
                } else if active {
                    self.retries = 0;
                }
                if method == TERMINATED {
                    cancel.request_id = None;
                }
                if !self.automatic || eligible || method == TERMINATED {
                    self.tx
                        .send(Notice {
                            key: self.key,
                            method: method.to_owned(),
                            params: params.clone(),
                            eligible,
                        })
                        .await
                        .map_err(|_| anyhow::anyhow!("MCP event consumer closed"))?;
                }
                if method == TERMINATED {
                    return Ok(End::Terminated);
                }
            }
            if active {
                deadline = Instant::now() + IDLE;
            }
        }
        Ok(End::Disconnected)
    }
}

// Disconnecting the HTTP reader alone does not cancel a pending MCP request.
// Cancellation is best effort and bounded even if the upstream stops responding.
struct Cancel {
    server: Arc<EventServer>,
    request_id: Option<String>,
    permits: Arc<Semaphore>,
}
impl Drop for Cancel {
    fn drop(&mut self) {
        let Some(id) = self.request_id.take() else {
            return;
        };
        let Ok(permit) = Arc::clone(&self.permits).try_acquire_owned() else {
            return;
        };
        let mut params = json!({"requestId":id,"reason":"event subscription closed"});
        let server = self.server.clone();
        tokio::spawn(async move {
            let Ok(request) = server.prepare(&mut params, "notifications/cancelled").await else {
                return;
            };
            let _permit = permit;
            let _ = request
                .header("Accept", "application/json, text/event-stream")
                .timeout(Duration::from_secs(10))
                .json(&json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":params}))
                .send()
                .await;
        });
    }
}

/// Parse one JSON-RPC object per SSE event, not per HTTP chunk. Accept CR,
/// LF, CRLF and multi-line data, discarding comments and other SSE fields.
#[derive(Default)]
struct Sse {
    line: Vec<u8>,
    data: Vec<u8>,
    cr: bool,
}
impl Sse {
    fn push(&mut self, byte: u8) -> Result<Option<Value>> {
        let skip = self.cr && byte == b'\n';
        self.cr = byte == b'\r';
        if skip {
            return Ok(None);
        }
        if byte != b'\n' && !self.cr {
            ensure!(
                self.line.len() + self.data.len() < MAX_NOTIFICATION,
                "MCP event too large"
            );
            self.line.push(byte);
        } else if self.line.is_empty() {
            if !self.data.is_empty() {
                return Ok(Some(serde_json::from_slice(&mem::take(&mut self.data))?));
            }
        } else {
            if let Some(data) = self.line.strip_prefix(b"data:") {
                self.data
                    .extend_from_slice(data.strip_prefix(b" ").unwrap_or(data));
                self.data.push(b'\n');
            }
            self.line.clear();
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_framing_and_bounds() -> Result<()> {
        let mut sse = Sse::default();
        let mut messages = Vec::new();
        for byte in
            ": keepalive\r\nevent: message\r\ndata: {\r\ndata: \"title\":\"☃\"}\r\n\r\ndata: {}\n\n"
                .bytes()
        {
            if let Some(message) = sse.push(byte)? {
                messages.push(message);
            }
        }
        assert_eq!(messages, vec![json!({"title":"☃"}), json!({})]);
        for _ in 0..MAX_NOTIFICATION {
            sse.push(b'x')?;
        }
        assert!(sse.push(b'x').is_err());
        Ok(())
    }
}
