//! Both transports stage the same core turn and persist only completed items.
//! Dropping the WebSocket future on disconnect discards staged history.
use crate::thread::Thread;
use crate::{error, mcp::Mcp, millis, send};
use anyhow::Result;
use axum::extract::ws::{Message, WebSocket};
use codex_core::{ModelClient, TurnEvent};
use serde_json::{Value, json};
use tokio::sync::mpsc;

pub fn text_input(input: &Value) -> Option<Vec<String>> {
    let parts = input
        .as_array()?
        .iter()
        .map(|p| {
            if p["type"] != "text" {
                return None;
            }
            p["text"].as_str().map(String::from)
        })
        .collect::<Option<Vec<_>>>()?;
    parts.iter().any(|s| !s.trim().is_empty()).then_some(parts)
}

struct ActiveTurn<'a> {
    thread_id: &'a Value,
    id: String,
    items: Vec<Value>,
}

impl ActiveTurn<'_> {
    async fn notify(&mut self, ws: &mut WebSocket, event: TurnEvent) -> Result<()> {
        let (method, mut params) = match event {
            TurnEvent::Started(item) => {
                ("item/started", json!({"item":item,"startedAtMs":millis()}))
            }
            TurnEvent::Delta { id, text } => {
                ("item/agentMessage/delta", json!({"itemId":id,"delta":text}))
            }
            TurnEvent::Completed(item) => {
                let params = json!({"item":item,"completedAtMs":millis()});
                self.items.push(item);
                ("item/completed", params)
            }
        };
        params["turnId"] = json!(self.id);
        params["threadId"] = self.thread_id.clone();
        send(ws, json!({"method":method,"params":params})).await
    }

    async fn interrupt_request(&self, ws: &mut WebSocket, text: &str) -> Result<bool> {
        let Ok(request) = serde_json::from_str::<Value>(text) else {
            send(ws, error(&Value::Null, -32700, "Invalid JSON")).await?;
            return Ok(false);
        };
        let Some(id) = request.get("id") else {
            return Ok(false);
        };
        if request["method"] != "turn/interrupt" {
            send(ws, error(id, -32000, "A turn is already running")).await?;
            return Ok(false);
        }
        let params = &request["params"];
        if params["threadId"] != *self.thread_id || params["turnId"] != self.id {
            send(ws, error(id, -32602, "Unknown active turn")).await?;
            return Ok(false);
        }
        send(ws, json!({"id":id,"result":{}})).await?;
        Ok(true)
    }
}

pub async fn run(
    ws: &mut WebSocket,
    thread: &mut Thread,
    model: &ModelClient,
    remote: &mut Mcp,
    input: Vec<String>,
    thread_id: &Value,
    request_id: &Value,
) -> Result<()> {
    // Attempts on different sockets must remain distinguishable even when
    // only one succeeds in publishing the next storage revision.
    let turn_id = uuid::Uuid::new_v4().to_string();
    let mut turn = json!({"id":turn_id,"items":[],"status":"inProgress","startedAt":millis()/1000});
    send(ws, json!({"id":request_id,"result":{"turn":turn}})).await?;
    send(
        ws,
        json!({"method":"turn/started","params":{"threadId":thread_id,"turn":turn}}),
    )
    .await?;
    let mut active = ActiveTurn {
        id: turn_id.clone(),
        thread_id,
        items: vec![],
    };
    let (tx, mut events) = mpsc::channel(16);
    let result = {
        let running = thread.core.stage_turn(&turn_id, model, remote, input, tx);
        tokio::pin!(running);
        loop {
            tokio::select! {
                frame=ws.recv()=>match frame.transpose()?{
                    None|Some(Message::Close(_))=>return Ok(()),
                    Some(Message::Text(text))=>{
                        if active.interrupt_request(ws, &text).await?{break None}
                    }
                    _=>{}
                },
                Some(event)=events.recv()=>active.notify(ws,event).await?,
                result=&mut running=>break Some(result),
            }
        }
    };
    while let Ok(event) = events.try_recv() {
        active.notify(ws, event).await?;
    }
    turn["items"] = Value::Array(active.items);
    turn["completedAt"] = json!(millis() / 1000);
    turn["status"] = match result {
        None => {
            thread
                .core
                .hooks
                .lifecycle
                .session(thread.core.id, &model.model)
                .interrupt(&turn_id)
                .await?;
            json!("interrupted")
        }
        Some(Ok(staged)) => {
            turn["status"] = json!("completed");
            if thread.commit(staged, &turn).await.is_ok() {
                json!("completed")
            } else {
                turn["error"] = json!({"message":"Turn could not be committed. Reconnect and verify thread state before retrying."});
                json!("failed")
            }
        }
        Some(Err(_)) => {
            // Transport errors may carry upstream URLs or sensitive response text.
            turn["error"] = json!({"message":"Unable to complete the model turn"});
            json!("failed")
        }
    };
    send(
        ws,
        json!({"method":"turn/completed","params":{"threadId":thread_id,"turn":turn}}),
    )
    .await
}

/// A scheduled turn has no connected client to drain the event channel.
/// Pump events alongside inference so a long stream cannot block the model.
pub async fn heartbeat(
    thread: &mut Thread,
    model: &ModelClient,
    remote: &mut Mcp,
    turn_id: &str,
    envelope: String,
) -> Result<()> {
    let started = millis() / 1000;
    let (tx, mut events) = mpsc::channel(16);
    let running = thread
        .core
        .stage_heartbeat(turn_id, model, remote, envelope, tx);
    let collect = async {
        let mut items = Vec::new();
        while let Some(event) = events.recv().await {
            if let TurnEvent::Completed(item) = event {
                items.push(item);
            }
        }
        items
    };
    let (staged, items) = tokio::join!(running, collect);
    let completed = json!({
        "id":turn_id,"items":items,"status":"completed",
        "startedAt":started,"completedAt":millis()/1000,
    });
    thread.commit(staged?, &completed).await
}
