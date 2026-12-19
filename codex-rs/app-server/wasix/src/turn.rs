//! Both transports stage the same core turn and persist only completed items.
//! Only durable Persistent turns also checkpoint their unfinished work.
use crate::reasoning::Effort;
use crate::recovery::{Execution, Fence};
use crate::thread::Thread;
use crate::{compact, error, mcp::Mcp, millis, model::Provider, pipe::Conn, send, tools::Tools};
use anyhow::Result;
use codex_core::{ModelClient, TurnEvent, TurnInput};
use codex_protocol::models::ResponseItem;
use serde_json::{Value, json};
use tokio::sync::mpsc;

pub enum Trigger {
    Client {
        input: TurnInput,
        id: Value,
        effort: Option<Effort>,
    },
    Event(ResponseItem),
}

struct ActiveTurn<'a> {
    thread_id: &'a Value,
    id: String,
    items: Vec<Value>,
}

impl ActiveTurn<'_> {
    async fn notify(&mut self, ws: &mut Conn, event: TurnEvent) -> Result<()> {
        let (method, mut params) = match event {
            TurnEvent::Checkpoint(ack) => {
                let _ = ack.send(self.items.clone());
                return Ok(());
            }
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
}

pub(crate) async fn interrupt_request(
    ws: &mut Conn,
    text: &str,
    thread_id: &Value,
    turn_id: &str,
    fence: Option<&Fence>,
) -> Result<bool> {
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
    if params["threadId"] != *thread_id || params["turnId"] != turn_id {
        send(ws, error(id, -32602, "Unknown active turn")).await?;
        return Ok(false);
    }
    // Publish cancellation before acknowledging it. Losing the socket after
    // this point must not schedule the interrupted task for another attempt.
    if let Some(fence) = fence {
        fence.clear()?;
    }
    send(ws, json!({"id":id,"result":{}})).await?;
    Ok(true)
}

pub async fn run(
    ws: &mut Conn,
    thread: &mut Thread,
    model: &ModelClient,
    remote: &mut Mcp,
    provider: &Provider,
    trigger: Trigger,
    broker: &crate::mcp::elicitation::Broker,
) -> Result<()> {
    // Attempts on different sockets must remain distinguishable even when
    // only one succeeds in publishing the next storage revision.
    let turn_id = uuid::Uuid::new_v4().to_string();
    let started = chrono::Utc::now().timestamp();
    let effort = match &trigger {
        Trigger::Client { effort, .. } => *effort,
        Trigger::Event(_) => thread.effort,
    };
    let mut run = Execution::new(effort, started)?;
    if let Trigger::Client { input, id, .. } = &trigger
        && effort == Some(Effort::Persistent)
        && thread.is_durable()
    {
        // Capture the post-compaction revision before acknowledging the turn.
        let prepared = async {
            compact::before_turn(thread, model).await?;
            run.start(thread, provider, &turn_id, started, input).await
        }
        .await;
        if prepared.is_err() {
            return send(
                ws,
                error(
                    id,
                    -32000,
                    "Could not claim persistent turn. Reconnect and verify thread state.",
                ),
            )
            .await;
        }
    }
    if !run.durable() {
        let prepared = async {
            crate::recovery::available(thread)?;
            compact::before_turn(thread, model).await?;
            run.start_ordinary(thread, &turn_id)
        }
        .await;
        if let Err(error) = prepared {
            if let Trigger::Client { id, .. } = &trigger {
                return send(
                    ws,
                    crate::error(
                        id,
                        -32000,
                        "Could not claim thread. Check active turn or recovery status.",
                    ),
                )
                .await;
            }
            return Err(error);
        }
    }
    let fence = run.fence();
    let mut turn = json!({"id":turn_id,"items":[],"status":"inProgress","startedAt":started});
    let thread_id = &json!(thread.core.id);
    if let Trigger::Client { id, .. } = &trigger {
        send(ws, json!({"id":id,"result":{"turn":turn}})).await?;
    }
    send(
        ws,
        json!({"method":"turn/started","params":{"threadId":thread_id,"turn":turn}}),
    )
    .await?;
    let mut remote = remote.clone();
    remote.gate = Some(broker.gate(thread_id, Some(&turn_id)));
    let mut active = ActiveTurn {
        id: turn_id.clone(),
        thread_id,
        items: vec![],
    };
    let (tx, mut events) = mpsc::channel(16);
    let (steer, steering) = mpsc::channel(8);
    let interactive = matches!(&trigger, Trigger::Client { .. });
    let mut steering_count = 0;
    let settings_store = thread.store.clone();
    // Muse (settings v2): mid-turn updates never change the running
    // turn. Durable threads publish the overlay; ephemeral patches are
    // stashed here and applied in memory after this turn settles.
    let settings_thread = thread.core.id;
    let settings_default = provider.model.clone();
    let settings_available = provider.available_models();
    let mut ephemeral_patch: Option<crate::settings::Patch> = None;
    let result = {
        let running = async {
            if let Some(store) = &thread.store {
                store.check_controls(thread.core.id, thread.revision)?;
            }
            thread
                .core
                .set_operator_instructions(crate::plugin_hooks::instructions());
            let mut tools = Tools::new(&remote, provider, thread, &model.model, &mut run)?;
            match trigger {
                Trigger::Client { input, .. } => {
                    tools.select_skills(&input);
                    thread
                        .core
                        .stage_input(&turn_id, model, &mut tools, input, Some(steering), tx)
                        .await
                }
                Trigger::Event(item) => {
                    thread
                        .core
                        .stage_event(&turn_id, model, &mut tools, item, tx)
                        .await
                }
            }
        };
        tokio::pin!(running);
        loop {
            tokio::select! {
                frame=ws.recv_text()=>match frame?{
                    None=>return Ok(()),
                    Some(text)=>{
                        if interactive && let Ok(req) = serde_json::from_str::<Value>(&text)
                            && req["method"] == "turn/steer" {
                            let p = &req["params"];
                            let Some(id) = req.get("id") else { continue };
                            let reply = if p["threadId"] != *thread_id || p["expectedTurnId"] != turn_id {
                                error(id, -32602, "Unknown active turn")
                            } else if text.len() > 256 * 1024 || steering_count >= 8 {
                                error(id, -32602, "Steering limit exceeded")
                            } else if let Ok(input) = crate::input::parse(&p["input"]) {
                                if steer.try_send(input).is_ok() {
                                    steering_count += 1;
                                    json!({"id":id,"result":{"turnId":turn_id}})
                                } else { error(id,-32000,"Turn is finishing") }
                            } else { error(id,-32602,"Invalid steering input") };
                            send(ws, reply).await?;
                            continue;
                        }
                        if let Ok(req) = serde_json::from_str::<Value>(&text)
                            && req["method"] == "thread/settings/update"
                            && let Some(id) = req.get("id")
                        {
                            // Ack mid-turn; running turn unchanged, the
                            // patch applies to the next turn. Result
                            // first, then the notification; both travel
                            // through the hub, which honors opt-outs.
                            let parsed = crate::settings::parse(
                                &req["params"],
                                &settings_available,
                            );
                            let outcome = match parsed {
                                Err(_) => Err(()),
                                Ok((target, patch)) if target == settings_thread
                                    && settings_store.is_none() =>
                                {
                                    if patch.is_empty() {
                                        Ok((json!({}), None))
                                    } else {
                                        let merged = ephemeral_patch
                                            .take()
                                            .unwrap_or_default()
                                            .merged(&patch);
                                        match merged.effective(
                                            Some(&model.model),
                                            effort,
                                            &settings_default,
                                        ) {
                                            Ok((model, effort)) => {
                                                let notice =
                                                    crate::settings::notification(
                                                        target, &model, effort,
                                                    );
                                                ephemeral_patch = Some(merged);
                                                Ok((json!({}), Some(notice)))
                                            }
                                            Err(_) => Err(()),
                                        }
                                    }
                                }
                                Ok((target, _)) => match &settings_store {
                                    Some(store) => {
                                        let base = (target == settings_thread)
                                            .then(|| (model.model.clone(), effort));
                                        crate::settings::update_with_base(
                                            store,
                                            &req["params"],
                                            &settings_default,
                                            &settings_available,
                                            base,
                                        )
                                        .map_err(|_| ())
                                    }
                                    None => Err(()),
                                },
                            };
                            match outcome {
                                Ok((result, notice)) => {
                                    send(ws, json!({"id":id,"result":result})).await?;
                                    if let Some(notice) = notice {
                                        send(ws, notice).await?;
                                    }
                                }
                                Err(()) => {
                                    send(ws, error(id, -32602,
                                        "Invalid or unsupported thread settings")).await?;
                                }
                            }
                            continue;
                        }
                        if interrupt_request(ws, &text, thread_id, &turn_id,fence.as_ref()).await?{break None}
                    }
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
            let previous = thread.effort;
            let previous_model = thread.model.clone();
            thread.effort = effort;
            // The running model (explicit turn/start selection wins at
            // admission) becomes the thread default on commit, like
            // effort; a failed commit restores the prior selection.
            thread.model = Some(model.model.clone()).filter(|m| !m.is_empty());
            let committed =
                run.before_commit(thread).is_ok() && thread.commit(staged, &turn).await.is_ok();
            run.finish()?;
            if committed {
                json!("completed")
            } else {
                thread.effort = previous;
                thread.model = previous_model;
                turn["error"] = json!({"message":"Turn could not be committed. Reconnect and verify thread state before retrying."});
                json!("failed")
            }
        }
        Some(Err(_)) => {
            run.finish()?;
            // Transport errors may carry upstream URLs or sensitive response text.
            turn["error"] = json!({"message":"Unable to complete the model turn"});
            json!("failed")
        }
    };
    // Ephemeral mid-turn settings apply from the next turn, whatever
    // this turn's outcome was.
    if let Some(patch) = ephemeral_patch.take() {
        let _ = thread.apply_patch(&patch);
    }
    send(
        ws,
        json!({"method":"turn/completed","params":{"threadId":thread_id,"turn":turn}}),
    )
    .await
}

pub(crate) enum Background {
    Scheduled(String),
    Recovered(TurnInput),
}

pub(crate) async fn heartbeat(
    thread: &mut Thread,
    model: &ModelClient,
    remote: &mut Mcp,
    turn_id: &str,
    envelope: String,
    provider: &Provider,
) -> Result<()> {
    crate::recovery::available(thread)?;
    let started = chrono::Utc::now().timestamp();
    let mut run = Execution::new(thread.effort, started)?;
    compact::before_turn(thread, model).await?;
    run.start_ordinary(thread, turn_id)?;
    background(
        thread,
        model,
        remote,
        turn_id,
        started,
        Background::Scheduled(envelope),
        provider,
        &mut run,
    )
    .await
}

/// A background turn has no WebSocket to drain its item channel. On recovery,
/// start with the public prefix saved alongside the model/tool checkpoint.
pub(crate) async fn background(
    thread: &mut Thread,
    model: &ModelClient,
    remote: &mut Mcp,
    turn_id: &str,
    started: i64,
    source: Background,
    provider: &Provider,
    run: &mut Execution,
) -> Result<()> {
    let mut items = run.progress().map(|p| p.public).unwrap_or_default();
    let (tx, mut events) = mpsc::channel(16);
    let (staged, items) = {
        thread
            .core
            .set_operator_instructions(crate::plugin_hooks::instructions());
        let mut tools = Tools::new(remote, provider, thread, &model.model, run)?;
        let running = async {
            match source {
                Background::Scheduled(envelope) => {
                    thread
                        .core
                        .stage_heartbeat(turn_id, model, &mut tools, envelope, tx)
                        .await
                }
                Background::Recovered(input) => {
                    tools.select_skills(&input);
                    thread
                        .core
                        .stage_input(turn_id, model, &mut tools, input, None, tx)
                        .await
                }
            }
        };
        let collect = async {
            while let Some(event) = events.recv().await {
                match event {
                    TurnEvent::Completed(item) => items.push(item),
                    TurnEvent::Checkpoint(ack) => {
                        let _ = ack.send(items.clone());
                    }
                    _ => {}
                }
            }
            items
        };
        tokio::join!(running, collect)
    };
    let staged = staged?;
    let completed = json!({
        "id":turn_id,"items":items,"status":"completed",
        "startedAt":started,"completedAt":millis()/1000,
    });
    run.before_commit(thread)?;
    thread.commit(staged, &completed).await?;
    run.finish()
}
