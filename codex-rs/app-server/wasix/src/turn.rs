//! Both transports stage the same core turn and persist only completed items.
//! Only durable Persistent turns also checkpoint their unfinished work.
use crate::reasoning::Effort;
use crate::recovery::{Execution, Fence};
use crate::storage::{Snapshot, Store};
use crate::thread::Thread;
use crate::{compact, error, mcp::Mcp, millis, model::Provider, pipe::Conn, send, tools::Tools};
use anyhow::Result;
use codex_core::{ModelClient, TurnEvent, TurnInput};
use codex_protocol::ThreadId;
use codex_protocol::models::ResponseItem;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct Options {
    pub output_schema: Option<Value>,
    pub client_message_id: Option<String>,
    // The queue reservation only applies at initial admission, never on replay.
    #[serde(skip)]
    pub queued: Option<crate::queue::Ticket>,
}

impl Options {
    pub fn parse(params: &Value) -> Result<Self> {
        let schema = &params["outputSchema"];
        anyhow::ensure!(
            schema.is_null() || schema.is_object(),
            "invalid output schema"
        );
        let client_message_id: Option<String> =
            serde_json::from_value(params["clientUserMessageId"].clone())?;
        anyhow::ensure!(
            client_message_id
                .as_ref()
                .is_none_or(|id| !id.is_empty() && id.len() <= 512),
            "invalid client id"
        );
        Ok(Self {
            client_message_id,
            queued: serde_json::from_value(params["_queueTicket"].clone())?,
            output_schema: schema.as_object().map(|_| schema.clone()),
        })
    }
}

pub enum Trigger {
    Client {
        input: TurnInput,
        options: Options,
        id: Value,
        effort: Option<Effort>,
    },
    Event(ResponseItem),
}

struct ActiveTurn<'a> {
    thread_id: ThreadId,
    store: Option<Store>,
    transcript: Arc<Mutex<Snapshot>>,
    model: &'a str,
    effort: Option<Effort>,
    id: String,
    items: Vec<Value>,
}

impl ActiveTurn<'_> {
    // Project the running turn without publishing its items in committed
    // history or interrupting the model to borrow the live thread.
    async fn view(
        &self,
        method: &str,
        params: &Value,
        available: &[String],
        turn: &Value,
    ) -> Result<Value> {
        let id = self.thread_id;
        anyhow::ensure!(params["threadId"] == id.to_string(), "invalid thread ID");
        let resume = method == "thread/resume";
        if resume {
            Thread::validate_resume(params, available)?;
        }
        let project = |snapshot: &Snapshot| -> Result<Value> {
            anyhow::ensure!(!snapshot.archived, "thread archived");
            if resume {
                Thread::response(
                    id,
                    snapshot,
                    self.store.is_none(),
                    params,
                    self.model,
                    self.effort,
                )
            } else {
                crate::history::read(id, snapshot, method, params, true)
            }
        };
        let mut reply = if let Some(store) = self.store.clone() {
            let snapshot = tokio::task::spawn_blocking(move || {
                crate::management::catalog::Catalog::snapshot(&store, id)
            })
            .await??;
            project(&snapshot)?
        } else {
            let snapshot = self
                .transcript
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            project(&snapshot)?
        };
        if !resume && method != "thread/read" {
            // Pages contain only committed items, as for durable threads.
            return Ok(reply);
        }
        let thread = &mut reply["thread"];
        thread["status"] = json!({"type":"active","activeFlags":[]});
        thread["model"] = json!(self.model);
        thread["reasoningEffort"] = json!(self.effort);
        let include = if resume {
            params["excludeTurns"] != true && thread["historyMode"] != "paginated"
        } else {
            params["includeTurns"] == true
        };
        if include && let Some(turns) = thread["turns"].as_array_mut() {
            let mut current = turn.clone();
            current["items"] = Value::Array(self.items.clone());
            turns.push(current);
        }
        Ok(reply)
    }

    async fn notify(&mut self, ws: &mut Conn, event: TurnEvent) -> Result<()> {
        let (method, mut params) = match event {
            TurnEvent::Reconnecting(message) => (
                "error",
                json!({"error":{"message":message,"codexErrorInfo":null,"additionalDetails":null},"willRetry":true}),
            ),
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
        params["threadId"] = json!(self.thread_id);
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
    if request["method"] == "thread/unsubscribe"
        && request["params"]["threadId"] == *thread_id
        && let Conn::Thread { unsubscribe, .. } = ws
    {
        if let Some(fence) = fence {
            fence.clear()?;
        }
        *unsubscribe = Some(id.clone());
        return Ok(true);
    }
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
    if let Trigger::Client { options, .. } = &trigger {
        run.options = options.clone();
    }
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
        thread_id: thread.core.id,
        store: thread.store.clone(),
        transcript: thread.transcript.clone(),
        model: &model.model,
        effort,
        items: vec![],
    };
    let (tx, mut events) = mpsc::channel(16);
    let (steer, steering) = mpsc::channel(8);
    let interactive = matches!(&trigger, Trigger::Client { .. });
    let mut steering_count = 0;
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
            let mut tools = Tools::new(&remote, provider, thread, &model.model, &turn_id, &mut run)?;
            match trigger {
                Trigger::Client { input, .. } => {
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
                        let request = serde_json::from_str::<Value>(&text);
                        if interactive && let Ok(req) = &request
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
                        if let Ok(req) = &request
                            && let Some(method) = req["method"].as_str()
                            && (method == "thread/resume"
                                || (crate::history::is_read(method) && active.store.is_none()))
                            && let Some(id) = req.get("id")
                        {
                            let view = active.view(method, &req["params"], &settings_available, &turn);
                            let reply = match view.await {
                                Ok(result) => json!({"id":id,"result":result}),
                                Err(_) => error(id, -32602, "Invalid thread request"),
                            };
                            send(ws, reply).await?;
                            continue;
                        }
                        if let Ok(req) = &request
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
                                    && active.store.is_none() =>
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
                                Ok((target, _)) => match &active.store {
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
            let committed = run.before_commit(thread).is_ok()
                && thread
                    .commit_with_client_id(staged, &turn, run.options.client_message_id.as_deref())
                    .await
                    .is_ok();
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
        Some(Err(_)) if run.uncertain_mcp() => {
            // Leave the journal intact. Dropping the lease blocks replay.
            // This wins over any SampleLimit context: an uncertain tool
            // outcome must never be reported as a clean terminal limit.
            turn["error"] = json!({"message":"MCP outcome unknown. Check thread/recovery/get."});
            json!("failed")
        }
        Some(Err(error)) => {
            run.finish()?;
            // Transport errors may carry upstream URLs or sensitive response text.
            turn["error"] = match error.downcast_ref::<codex_core::SampleLimit>() {
                Some(limit) => json!({"message":limit.to_string()}),
                None => json!({"message":"Unable to complete the model turn"}),
            };
            json!("failed")
        }
    };
    if turn["status"] != "completed" {
        thread.discard_staged_code_mode();
    }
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
        let mut tools = Tools::new(remote, provider, thread, &model.model, turn_id, run)?;
        let running = async {
            match source {
                Background::Scheduled(envelope) => {
                    thread
                        .core
                        .stage_heartbeat(turn_id, model, &mut tools, envelope, tx)
                        .await
                }
                Background::Recovered(input) => {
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
    thread
        .commit_with_client_id(staged, &completed, run.options.client_message_id.as_deref())
        .await?;
    run.finish()
}
