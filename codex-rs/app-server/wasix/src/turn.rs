//! Pump the shared core turn and the WebSocket on the same task. Dropping the
//! future on disconnect or interrupt also discards the staged history.
use crate::{error, mcp::Mcp, millis, send};
use anyhow::Result;
use axum::extract::ws::{Message, WebSocket};
use codex_core::{CodexThread, ModelClient, TurnEvent};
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
    thread: &mut CodexThread,
    model: &ModelClient,
    remote: &mut Mcp,
    input: Vec<String>,
    thread_id: &Value,
    turn_id: String,
    request_id: &Value,
) -> Result<()> {
    let mut turn = json!({"id":turn_id,"items":[],"status":"inProgress"});
    send(ws, json!({"id":request_id,"result":{"turn":turn}})).await?;
    send(
        ws,
        json!({"method":"turn/started","params":{"threadId":thread_id,"turn":turn}}),
    )
    .await?;
    let mut active = ActiveTurn {
        id: turn_id,
        thread_id,
        items: vec![],
    };
    let (tx, mut events) = mpsc::channel(16);
    let result = {
        let running = thread.run_turn(model, remote, input, tx);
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
    turn["status"] = match result {
        None => json!("interrupted"),
        Some(Ok(())) => json!("completed"),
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
