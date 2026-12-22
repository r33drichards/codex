//! A dumb text-frame pipe from the QuickJS guest to this app server.
//!
//! The guest gets `codex.open()` / `send(text)` / `recv()` / `close()`
//! (see pipe.js). Rust owns the connection: opening a pipe spawns the same
//! request handler that serves authenticated WebSocket clients, connected
//! by bounded in-process channels instead of a socket. There is no loopback
//! listener and no credential for the guest to see or leak; a pipe can only
//! be opened by host code, for a parent turn, when the operator opted in
//! with `CODEX_QUICKJS_PIPE=1`. That makes the pipe exactly as trusted as an
//! authenticated client, which is why it is off by default.
//!
//! Frames pass through unchanged and in order. The host does not parse
//! JSON-RPC, assign IDs, retry, or replay. JavaScript handles
//! initialization and any replication protocol it wants.
//!
//! Two transport details stay below the JS surface. Host tool results are
//! capped at 1 MiB and each execution has a small host-call budget, so one
//! host `recv` drains every immediately available frame and splits a frame
//! larger than the result budget into pieces; pipe.js reassembles whole
//! frames, so JS still observes one unchanged frame per `recv()`.

use crate::{model::Provider, storage::Store};
use anyhow::{Result, bail};
use axum::extract::ws::{CloseFrame, Message, WebSocket};
use codex_hooks::Hooks;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::mpsc;

pub(crate) const OPEN: &str = "__codex_pipe_open";
pub(crate) const SEND: &str = "__codex_pipe_send";
pub(crate) const RECV: &str = "__codex_pipe_recv";
pub(crate) const CLOSE: &str = "__codex_pipe_close";
pub(crate) const SCRIPT: &str = include_str!("pipe.js");

const MAX_PIPES: usize = 4;
// The app server rejects requests over 256 KiB (media turns aside, which a
// pipe cannot carry), so a larger send could never succeed.
const MAX_SEND_BYTES: usize = 256 * 1024;
// Bound one server frame held in the pipe queue. Real WebSocket clients
// have no outbound cap; a pipe frame past this closes the pipe instead.
const MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;
// Piece text per host result. JSON escaping can at most double realistic
// JSON-RPC text, keeping the result under the runtime's 1 MiB cap.
const RECV_BUDGET_BYTES: usize = 384 * 1024;
const MAX_PIECES: usize = 64;
// Bounded queues give the same backpressure as a socket: a server task
// producing frames blocks until the guest recvs, and vice versa.
const QUEUE_FRAMES: usize = 32;

pub(crate) fn handles(name: &str) -> bool {
    matches!(name, OPEN | SEND | RECV | CLOSE)
}

/// Guest catalog entries for the pipe operations. pipe.js wraps these in
/// the `codex` global; they are filtered out of `tools` / `ALL_TOOLS`.
pub(crate) fn definitions() -> Vec<Value> {
    let pipe = json!({"type": "integer", "minimum": 1});
    vec![
        json!({"name": OPEN, "description": "Open a text-frame pipe to this Codex app server.",
            "inputSchema": {"type": "object", "properties": {}, "additionalProperties": false}}),
        json!({"name": SEND, "description": "Send one text frame on an open pipe.",
            "inputSchema": {"type": "object", "properties": {
                "pipe": pipe, "text": {"type": "string"}},
                "required": ["pipe", "text"], "additionalProperties": false}}),
        json!({"name": RECV, "description": "Receive the next text frame pieces from a pipe.",
            "inputSchema": {"type": "object", "properties": {
                "pipe": pipe,
                "timeout_ms": {"type": "integer", "minimum": 0, "maximum": 3600000}},
                "required": ["pipe", "timeout_ms"], "additionalProperties": false}}),
        json!({"name": CLOSE, "description": "Close a pipe.",
            "inputSchema": {"type": "object", "properties": {"pipe": pipe},
                "required": ["pipe"], "additionalProperties": false}}),
    ]
}

enum Frame {
    Text(String),
    Close { code: u16, reason: String },
}

/// One app-server connection: a real WebSocket, or the server end of a
/// guest pipe. Both carry ordered text frames and a close, nothing else.
pub(crate) enum Conn {
    Ws(WebSocket),
    Thread {
        thread_id: codex_protocol::ThreadId,
        unsubscribe: Option<Value>,
        incoming: mpsc::Receiver<String>,
        outgoing: mpsc::Sender<crate::multiplex::Output>,
    },
    Pipe(ServerEnd),
}

pub(crate) struct ServerEnd {
    incoming: mpsc::Receiver<String>,
    outgoing: mpsc::Sender<Frame>,
}

impl Conn {
    /// Next text frame, or `None` once the peer closes. Non-text WebSocket
    /// frames are ignored, as before. Cancel-safe for `select!` loops.
    pub(crate) async fn recv_text(&mut self) -> Result<Option<String>> {
        match self {
            Conn::Ws(ws) => loop {
                match ws.recv().await {
                    None => return Ok(None),
                    Some(Err(error)) => return Err(error.into()),
                    Some(Ok(Message::Text(text))) => return Ok(Some(text.to_string())),
                    Some(Ok(Message::Close(_))) => return Ok(None),
                    Some(Ok(_)) => continue,
                }
            },
            Conn::Thread { incoming, .. } => Ok(incoming.recv().await),
            Conn::Pipe(end) => Ok(end.incoming.recv().await),
        }
    }

    pub(crate) async fn send_text(&mut self, text: String) -> Result<()> {
        match self {
            Conn::Thread {
                thread_id,
                outgoing,
                ..
            } => outgoing
                .send(crate::multiplex::Output::Message(
                    *thread_id,
                    serde_json::from_str(&text)?,
                ))
                .await
                .map_err(|_| anyhow::anyhow!("connection closed")),
            Conn::Ws(ws) => {
                ws.send(Message::Text(text.into())).await?;
                Ok(())
            }
            Conn::Pipe(end) => {
                if text.len() > MAX_FRAME_BYTES {
                    bail!("pipe frame exceeds {MAX_FRAME_BYTES} bytes");
                }
                end.outgoing
                    .send(Frame::Text(text))
                    .await
                    .map_err(|_| anyhow::anyhow!("pipe closed"))
            }
        }
    }

    pub(crate) async fn close(&mut self, code: u16, reason: &str) -> Result<()> {
        match self {
            Conn::Thread { outgoing, .. } => {
                let _ = outgoing
                    .send(crate::multiplex::Output::Close(code, reason.into()))
                    .await;
                Ok(())
            }
            Conn::Ws(ws) => {
                ws.send(Message::Close(Some(CloseFrame {
                    code,
                    reason: reason.to_owned().into(),
                })))
                .await?;
                Ok(())
            }
            Conn::Pipe(end) => {
                let _ = end
                    .outgoing
                    .send(Frame::Close {
                        code,
                        reason: reason.to_owned(),
                    })
                    .await;
                Ok(())
            }
        }
    }
}

type Handler = dyn Fn(Conn) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync;

/// Factory for pipe connections to this server. Cloning shares the same
/// provider, storage and hooks as the parent turn's own connection.
#[derive(Clone)]
pub(crate) struct SelfPipe {
    handler: Arc<Handler>,
}

impl SelfPipe {
    pub(crate) fn server(provider: Provider, storage: Option<Store>, hooks: Hooks) -> Self {
        Self {
            handler: Arc::new(move |conn| {
                let (provider, storage, hooks) = (provider.clone(), storage.clone(), hooks.clone());
                Box::pin(async move {
                    // Same handler, same semantics as an authenticated
                    // WebSocket client. Errors end the pipe connection.
                    let _ = crate::serve(conn, provider, storage, hooks).await;
                })
            }),
        }
    }

    #[cfg(test)]
    pub(crate) fn from_handler<F, Fut>(handler: F) -> Self
    where
        F: Fn(Conn) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        Self {
            handler: Arc::new(move |conn| Box::pin(handler(conn))),
        }
    }

    fn open(&self) -> Client {
        let (to_server, incoming) = mpsc::channel(QUEUE_FRAMES);
        let (outgoing, from_server) = mpsc::channel(QUEUE_FRAMES);
        tokio::spawn((self.handler)(Conn::Pipe(ServerEnd { incoming, outgoing })));
        Client {
            to_server,
            from_server,
            rest: String::new(),
            closed: None,
        }
    }
}

struct Client {
    // Dropping the sender is the guest's close: the server task sees the
    // same EOF as a disconnected WebSocket client.
    to_server: mpsc::Sender<String>,
    from_server: mpsc::Receiver<Frame>,
    // Remainder of a frame too large for one host result.
    rest: String,
    closed: Option<(u16, String)>,
}

/// The pipes one QuickJS execution owns. Dropping the registry closes every
/// pipe, so a cell cannot leak connections past its own lifetime.
pub(crate) struct PipeRegistry {
    factory: SelfPipe,
    pipes: HashMap<u64, Client>,
    next: u64,
}

fn result(payload: Value) -> Value {
    json!({"content": [{"type": "text", "text": payload.to_string()}]})
}

fn failure(message: &str) -> Value {
    result(json!({"error": message}))
}

impl PipeRegistry {
    pub(crate) fn new(factory: SelfPipe) -> Self {
        Self {
            factory,
            pipes: HashMap::new(),
            next: 1,
        }
    }

    /// Dispatch one pipe host call. Pipe-level failures are payload errors
    /// (the runtime masks host errors, so messages must travel in-band for
    /// pipe.js to throw them verbatim). Never retries anything.
    pub(crate) async fn call(&mut self, name: &str, args: Value, deadline: Instant) -> Value {
        match name {
            OPEN => self.open(),
            SEND => self.send(&args, deadline).await,
            RECV => self.recv(&args, deadline).await,
            CLOSE => self.close(&args),
            _ => failure("unknown pipe operation"),
        }
    }

    fn open(&mut self) -> Value {
        if self.pipes.len() >= MAX_PIPES {
            return failure("too many open pipes for one execution");
        }
        let id = self.next;
        self.next += 1;
        self.pipes.insert(id, self.factory.open());
        result(json!({"pipe": id}))
    }

    fn client(&mut self, args: &Value) -> std::result::Result<&mut Client, Value> {
        let id = args["pipe"]
            .as_u64()
            .ok_or_else(|| failure("expected a pipe id"))?;
        self.pipes
            .get_mut(&id)
            .ok_or_else(|| failure("unknown or closed pipe"))
    }

    async fn send(&mut self, args: &Value, deadline: Instant) -> Value {
        let Some(text) = args["text"].as_str() else {
            return failure("send expects a text frame string");
        };
        if text.len() > MAX_SEND_BYTES {
            return failure("text frame exceeds 256 KiB");
        }
        let text = text.to_owned();
        let client = match self.client(args) {
            Ok(client) => client,
            Err(value) => return value,
        };
        let sender = &client.to_server;
        let wait = deadline.saturating_duration_since(Instant::now());
        // A timed-out mpsc send has not enqueued the frame, so reporting
        // failure here cannot duplicate it on a later retry by the guest.
        match tokio::time::timeout(wait, sender.send(text)).await {
            Ok(Ok(())) => result(json!({"ok": true})),
            Ok(Err(_)) => failure("pipe is closed"),
            Err(_) => failure("send timed out; frame was not sent"),
        }
    }

    async fn recv(&mut self, args: &Value, deadline: Instant) -> Value {
        let timeout_ms = args["timeout_ms"].as_u64().unwrap_or(0).min(3_600_000);
        let client = match self.client(args) {
            Ok(client) => client,
            Err(value) => return value,
        };
        client.recv(timeout_ms, deadline).await
    }

    fn close(&mut self, args: &Value) -> Value {
        let Some(id) = args["pipe"].as_u64() else {
            return failure("expected a pipe id");
        };
        // Removing the client drops both channel ends: the server task
        // observes a disconnect and any queued frames are discarded.
        if self.pipes.remove(&id).is_none() {
            return failure("unknown or closed pipe");
        }
        result(json!({"ok": true}))
    }
}

impl Client {
    async fn recv(&mut self, timeout_ms: u64, deadline: Instant) -> Value {
        let mut pieces: Vec<Value> = Vec::new();
        let mut budget = RECV_BUDGET_BYTES;
        // A split frame's remainder is already here; never wait for it.
        if !self.rest.is_empty() {
            budget -= take_piece(&mut self.rest, &mut pieces, budget);
        }
        if pieces.is_empty() && self.closed.is_none() {
            let mut wait = deadline.saturating_duration_since(Instant::now());
            if timeout_ms > 0 {
                wait = wait.min(Duration::from_millis(timeout_ms));
            }
            match tokio::time::timeout(wait, self.from_server.recv()).await {
                Err(_) => return result(json!({"timeout": true})),
                Ok(frame) => self.absorb(frame, &mut pieces, &mut budget),
            }
        }
        // Drain whatever is already queued so a burst of notifications
        // costs one host call, not one per frame.
        while self.closed.is_none()
            && self.rest.is_empty()
            && budget > 0
            && pieces.len() < MAX_PIECES
        {
            match self.from_server.try_recv() {
                Ok(frame) => self.absorb(Some(frame), &mut pieces, &mut budget),
                Err(mpsc::error::TryRecvError::Empty) => break,
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    self.closed = Some((1006, "server closed the pipe".into()));
                }
            }
        }
        let mut payload = json!({"pieces": pieces});
        if let Some((code, reason)) = &self.closed {
            payload["closed"] = json!({"code": code, "reason": reason});
        }
        result(payload)
    }

    fn absorb(&mut self, frame: Option<Frame>, pieces: &mut Vec<Value>, budget: &mut usize) {
        match frame {
            Some(Frame::Text(mut text)) => {
                *budget -= take_piece(&mut text, pieces, *budget);
                self.rest = text;
            }
            Some(Frame::Close { code, reason }) => self.closed = Some((code, reason)),
            None => self.closed = Some((1006, "server closed the pipe".into())),
        }
    }
}

/// Move at most `budget` bytes from the front of `text` into one piece,
/// splitting only on a char boundary. Returns bytes moved. The piece is
/// marked `end` when it completes the frame.
fn take_piece(text: &mut String, pieces: &mut Vec<Value>, budget: usize) -> usize {
    let mut cut = budget.min(text.len());
    while cut > 0 && !text.is_char_boundary(cut) {
        cut -= 1;
    }
    let piece: String = text.drain(..cut).collect();
    pieces.push(json!({"t": piece, "end": text.is_empty()}));
    cut
}

/// Echo server for tests: replies `echo:<frame>`, plus scripted frames.
#[cfg(test)]
pub(crate) fn echo_pipe() -> SelfPipe {
    SelfPipe::from_handler(|mut conn| async move {
        while let Ok(Some(text)) = conn.recv_text().await {
            match text.as_str() {
                "close-me" => {
                    let _ = conn.send_text("last".into()).await;
                    let _ = conn.close(1013, "bye").await;
                    return;
                }
                "burst" => {
                    for index in 0..50 {
                        if conn.send_text(format!("frame-{index}")).await.is_err() {
                            return;
                        }
                    }
                }
                "big" => {
                    let _ = conn.send_text("x".repeat(1024 * 1024)).await;
                }
                "silent" => {}
                _ => {
                    if conn.send_text(format!("echo:{text}")).await.is_err() {
                        return;
                    }
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn echo() -> SelfPipe {
        echo_pipe()
    }

    fn payload(value: &Value) -> Value {
        serde_json::from_str(value["content"][0]["text"].as_str().unwrap()).unwrap()
    }

    fn deadline() -> Instant {
        Instant::now() + Duration::from_secs(10)
    }

    /// Reassemble whole frames from host pieces, as pipe.js does.
    async fn frames(registry: &mut PipeRegistry, pipe: u64, count: usize) -> Vec<String> {
        let mut frames = Vec::new();
        let mut partial = String::new();
        while frames.len() < count {
            let reply = registry
                .call(RECV, json!({"pipe": pipe, "timeout_ms": 5000}), deadline())
                .await;
            let reply = payload(&reply);
            assert!(reply.get("error").is_none(), "{reply}");
            assert!(reply.get("timeout").is_none(), "{reply}");
            for piece in reply["pieces"].as_array().unwrap() {
                partial.push_str(piece["t"].as_str().unwrap());
                if piece["end"] == true {
                    frames.push(std::mem::take(&mut partial));
                }
            }
        }
        frames
    }

    async fn open(registry: &mut PipeRegistry) -> u64 {
        payload(&registry.call(OPEN, json!({}), deadline()).await)["pipe"]
            .as_u64()
            .unwrap()
    }

    async fn send(registry: &mut PipeRegistry, pipe: u64, text: &str) -> Value {
        payload(
            &registry
                .call(SEND, json!({"pipe": pipe, "text": text}), deadline())
                .await,
        )
    }

    #[tokio::test]
    async fn frames_pass_unchanged_and_in_order() {
        let mut registry = PipeRegistry::new(echo());
        let pipe = open(&mut registry).await;
        for text in ["{\"id\":1}", "{\"id\":2}", "plain"] {
            assert_eq!(send(&mut registry, pipe, text).await["ok"], true);
        }
        assert_eq!(
            frames(&mut registry, pipe, 3).await,
            ["echo:{\"id\":1}", "echo:{\"id\":2}", "echo:plain"]
        );
    }

    #[tokio::test]
    async fn burst_drains_without_losing_order() {
        let mut registry = PipeRegistry::new(echo());
        let pipe = open(&mut registry).await;
        send(&mut registry, pipe, "burst").await;
        let frames = frames(&mut registry, pipe, 50).await;
        for (index, frame) in frames.iter().enumerate() {
            assert_eq!(frame, &format!("frame-{index}"));
        }
    }

    #[tokio::test]
    async fn large_frames_split_and_reassemble() {
        let mut registry = PipeRegistry::new(echo());
        let pipe = open(&mut registry).await;
        send(&mut registry, pipe, "big").await;
        let mut calls = 0;
        let mut partial = String::new();
        let frame = loop {
            calls += 1;
            let reply = registry
                .call(RECV, json!({"pipe": pipe, "timeout_ms": 5000}), deadline())
                .await;
            assert!(reply.to_string().len() <= 1024 * 1024, "result over 1 MiB");
            let reply = payload(&reply);
            let mut done = None;
            for piece in reply["pieces"].as_array().unwrap() {
                partial.push_str(piece["t"].as_str().unwrap());
                if piece["end"] == true {
                    done = Some(std::mem::take(&mut partial));
                }
            }
            if let Some(frame) = done {
                break frame;
            }
        };
        assert_eq!(frame.len(), 1024 * 1024);
        assert!(calls > 1, "1 MiB frame must split across host results");
    }

    #[tokio::test]
    async fn recv_timeout_keeps_the_pipe_usable() {
        let mut registry = PipeRegistry::new(echo());
        let pipe = open(&mut registry).await;
        send(&mut registry, pipe, "silent").await;
        let reply = payload(
            &registry
                .call(RECV, json!({"pipe": pipe, "timeout_ms": 30}), deadline())
                .await,
        );
        assert_eq!(reply["timeout"], true);
        send(&mut registry, pipe, "after").await;
        assert_eq!(frames(&mut registry, pipe, 1).await, ["echo:after"]);
    }

    #[tokio::test]
    async fn server_close_follows_queued_frames() {
        let mut registry = PipeRegistry::new(echo());
        let pipe = open(&mut registry).await;
        send(&mut registry, pipe, "close-me").await;
        assert_eq!(frames(&mut registry, pipe, 1).await, ["last"]);
        let reply = payload(
            &registry
                .call(RECV, json!({"pipe": pipe, "timeout_ms": 5000}), deadline())
                .await,
        );
        assert_eq!(reply["closed"]["code"], 1013);
        assert_eq!(reply["closed"]["reason"], "bye");
        // No retry or replay: sending on a dead pipe fails in-band.
        let reply = send(&mut registry, pipe, "again").await;
        assert_eq!(reply["error"], "pipe is closed");
    }

    #[tokio::test]
    async fn close_and_validation_errors() {
        let mut registry = PipeRegistry::new(echo());
        let pipe = open(&mut registry).await;
        let oversized = "x".repeat(MAX_SEND_BYTES + 1);
        assert!(send(&mut registry, pipe, &oversized).await["error"].is_string());
        assert_eq!(
            payload(
                &registry
                    .call(CLOSE, json!({"pipe": pipe}), deadline())
                    .await
            )["ok"],
            true
        );
        assert!(
            payload(
                &registry
                    .call(CLOSE, json!({"pipe": pipe}), deadline())
                    .await
            )["error"]
                .is_string()
        );
        assert!(send(&mut registry, pipe, "gone").await["error"].is_string());
        assert!(
            payload(
                &registry
                    .call(RECV, json!({"pipe": 99, "timeout_ms": 1}), deadline())
                    .await
            )["error"]
                .is_string()
        );
    }

    #[tokio::test]
    async fn pipes_are_bounded_per_execution() {
        let mut registry = PipeRegistry::new(echo());
        for _ in 0..MAX_PIPES {
            open(&mut registry).await;
        }
        let reply = payload(&registry.call(OPEN, json!({}), deadline()).await);
        assert!(reply["error"].is_string());
    }

    #[test]
    fn definitions_cover_the_dispatch_names() {
        let names: Vec<_> = definitions()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(names, [OPEN, SEND, RECV, CLOSE]);
        assert!(names.iter().all(|name| handles(name)));
    }
}
