//! Explicit compaction runs as an interruptible turn. Automatic compaction
//! runs before sampling and publishes its own durable checkpoint.
use crate::{error, millis, pipe::Conn, send, thread::Thread, turn::interrupt_request};
use anyhow::{Context, Result, ensure};
use codex_core::ModelClient;
use serde_json::{Value, json};
use std::env;
use uuid::Uuid;

fn threshold() -> Result<usize> {
    match env::var("CODEX_AUTO_COMPACT_BYTES") {
        Err(env::VarError::NotPresent) => Ok(1024 * 1024),
        value => {
            let bytes = value?.parse().context("invalid CODEX_AUTO_COMPACT_BYTES")?;
            ensure!(
                bytes < 4 * 1024 * 1024,
                "compaction threshold must be below 4 MiB"
            );
            Ok(bytes)
        }
    }
}

fn checkpoint() -> Value {
    json!({
        "id": Uuid::new_v4(), "status": "inProgress", "startedAt": millis()/1000,
        "items": [{"type":"contextCompaction","id":Uuid::new_v4()}]
    })
}

pub async fn before_turn(thread: &mut Thread, model: &ModelClient) -> Result<()> {
    if thread.core.should_compact(threshold()?)? {
        thread.compact(model, &mut checkpoint()).await?;
    }
    Ok(())
}

pub async fn start(
    ws: &mut Conn,
    thread: &mut Thread,
    model: &ModelClient,
    request_id: &Value,
) -> Result<()> {
    if !thread.core.has_compactable_history() {
        return send(
            ws,
            error(request_id, -32602, "No completed turns to compact"),
        )
        .await;
    }
    if thread.check_writable().is_err() {
        return send(
            ws,
            error(
                request_id,
                -32000,
                "Thread changed or full. Reconnect and resume.",
            ),
        )
        .await;
    }
    let thread_id = json!(thread.core.id);
    let mut turn = checkpoint();
    let turn_id = turn["id"]
        .as_str()
        .context("invalid compaction ID")?
        .to_owned();
    // Keep the same renewable admission lease as ordinary turns through
    // checkpoint publication. A preflight alone races the webhook sweep.
    let mut admission = crate::recovery::Execution::new(thread.effort, chrono::Utc::now().timestamp())?;
    if admission.start_ordinary(thread, &turn_id).is_err() {
        return send(ws, error(request_id, -32000, "Thread changed or busy. Retry compaction.")).await;
    }
    let item = turn["items"][0].clone();
    send(ws, json!({"id":request_id,"result":{}})).await?;
    let mut starting = turn.clone();
    starting["items"] = json!([]);
    send(
        ws,
        json!({"method":"turn/started","params":{"threadId":thread_id,"turn":starting}}),
    )
    .await?;
    send(
        ws,
        json!({"method":"item/started","params":{
            "threadId":thread_id,"turnId":turn_id,"item":item,"startedAtMs":millis()
        }}),
    )
    .await?;
    let result = {
        let pending = thread.compact(model, &mut turn);
        tokio::pin!(pending);
        loop {
            tokio::select! {
                frame = ws.recv_text() => match frame? {
                    None => return Ok(()),
                    Some(text) => {
                        if interrupt_request(ws, &text, &thread_id, &turn_id,None).await? {
                            break None;
                        }
                    }
                },
                outcome = &mut pending => break Some(outcome),
            }
        }
    };
    admission.finish()?;
    match result {
        Some(Ok(())) => {
            send(
                ws,
                json!({"method":"item/completed","params":{
                    "threadId":thread_id,"turnId":turn_id,"item":item,"completedAtMs":millis()
                }}),
            )
            .await?;
        }
        failure => {
            turn["items"] = json!([]);
            turn["completedAt"] = json!(millis() / 1000);
            if failure.is_some() {
                turn["status"] = json!("failed");
                turn["error"] = json!({"message":"Unable to compact the thread"});
            } else {
                turn["status"] = json!("interrupted");
            }
        }
    }
    send(
        ws,
        json!({"method":"turn/completed","params":{"threadId":thread_id,"turn":turn}}),
    )
    .await
}
