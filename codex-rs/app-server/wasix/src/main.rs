// WASIX app-server protocol for remote tools and managed model turns.
mod account;
mod agents;
mod code_mode;
mod compact;
mod db;
mod discovery;
mod events;
mod extensions;
mod history;
mod input;
mod journal;
mod management;
mod mcp;
mod model;
mod multiplex;
mod oidc;
mod pipe;
mod plugin_hooks;
mod queue;
mod quickjs;
mod reasoning;
mod recovery;
mod recurrence;
mod scheduler;
mod settings;
mod storage;
mod thread;
mod tools;
mod turn;
mod webhook;
mod webhook_ack;
mod webhook_control;
mod webhook_progress;
mod webhook_secret;
use anyhow::{Result, ensure};
use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, ws::WebSocketUpgrade},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post},
};
use mcp::Mcp;
use model::Provider;
use pipe::Conn;
use reqwest::Client;
use serde_json::{Value as V, json};
use std::{
    env,
    time::{SystemTime, UNIX_EPOCH},
};

fn flag(name: &str, default: bool) -> Result<bool> {
    match env::var(name) {
        Err(env::VarError::NotPresent) => Ok(default),
        Ok(value) if value == "1" => Ok(true),
        Ok(value) if value == "0" => Ok(false),
        _ => anyhow::bail!("{name} must be 0 or 1"),
    }
}

fn millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub(crate) fn http_client() -> Result<reqwest::ClientBuilder> {
    let mut builder = Client::builder().redirect(reqwest::redirect::Policy::none());
    // WASIX has no host trust store. A managed network may require an
    // explicit HTTP CONNECT proxy and its public signing certificate.
    if let Ok(proxy) = env::var("HTTPS_PROXY") {
        builder = builder.proxy(reqwest::Proxy::https(proxy)?);
    }
    if let Ok(pem) = env::var("EXTRA_CA_CERT_PEM") {
        builder = builder.add_root_certificate(reqwest::Certificate::from_pem(pem.as_bytes())?);
    }
    Ok(builder)
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    // WASIX panic=abort with stripped symbols otherwise leaves no
    // trace in Edge logs; log location + payload before aborting.
    std::panic::set_hook(Box::new(|info| {
        let location = info
            .location()
            .map(|l| format!("{}:{}:{}", l.file(), l.line(), l.column()))
            .unwrap_or_else(|| "unknown".into());
        let payload = info
            .payload()
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| info.payload().downcast_ref::<String>().map(String::as_str))
            .unwrap_or("<non-string panic>");
        eprintln!("panic at {location}: {payload}");
    }));
    reasoning::Effort::configured()?;
    agents::init()?;
    quickjs::init()?;
    extensions::init()?;
    Mcp::validate_config()?;
    mcp::elicitation::validate_config()?;
    let port = env::var("PORT")
        .unwrap_or_else(|_| "9000".into())
        .parse::<u16>()?;
    let client = http_client()?.build()?;
    let storage = env::var_os("CODEX_STATE_DIR")
        .map(|dir| storage::Store::new(dir.into()))
        .transpose()?;
    let provider = Provider::new(client)?;
    let oidc = std::sync::Arc::new(oidc::Oidc::configured(
        provider.http.clone(),
        provider.account.is_some(),
    )?);
    let mut hooks = thread::configured_hooks(env::var("CODEX_HOOK_TRACE").as_deref() == Ok("1"));
    plugin_hooks::register(&mut hooks);
    let mut app = Router::new()
        .route("/mcp/oauth/callback", get(mcp::oauth::callback))
        .route("/health", get(|| async { "ok" }));
    // The Edge job can only request a scan. Neither the clock nor the
    // instructions are accepted from the HTTP caller.
    let heartbeat_enabled = env::var_os("CODEX_HEARTBEAT_TOKEN").is_some();
    if heartbeat_enabled {
        let token = env::var("CODEX_HEARTBEAT_TOKEN")?;
        ensure!(
            token.len() >= 32
                && !token.chars().any(char::is_whitespace)
                && !env::var("APP_TOKEN").is_ok_and(|old| old == token),
            "configure a distinct private CODEX_HEARTBEAT_TOKEN"
        );
        let scheduler = scheduler::Scheduler::new(
            storage
                .clone()
                .ok_or_else(|| anyhow::anyhow!("heartbeats require storage"))?,
            provider.clone(),
            hooks.clone(),
        )?;
        app = app.route(
            "/internal/heartbeat",
            post(move |headers: HeaderMap, body: Bytes| async move {
                // Edge fetch jobs can lose their Authorization header in transit.
                // Accept the dedicated credential as the entire POST body instead.
                let valid = if headers.contains_key("authorization") {
                    bearer(&headers) == Some(token.as_str())
                } else {
                    body.as_ref() == token.as_bytes()
                };
                if !valid {
                    return StatusCode::UNAUTHORIZED;
                }
                match scheduler.tick().await {
                    Ok(()) => StatusCode::OK,
                    Err(_) => StatusCode::INTERNAL_SERVER_ERROR,
                }
            })
            .layer(DefaultBodyLimit::max(128)),
        );
    }
    let app = webhook::configure(app, storage.clone(), provider.clone(), hooks.clone())?;
    if let Some(store) = storage.clone() {
        recovery::start_worker(store, provider.clone(), hooks.clone());
    }
    let app = app.route(
        "/",
        get(move |headers: HeaderMap, ws: WebSocketUpgrade| async move {
            let Some(jwt) = bearer(&headers) else {
                return StatusCode::UNAUTHORIZED.into_response();
            };
            if !oidc.validate(jwt).await {
                return StatusCode::UNAUTHORIZED.into_response();
            }
            ws.max_message_size(4 * 1024 * 1024)
                .max_frame_size(4 * 1024 * 1024)
                .on_upgrade(move |socket| async move {
                    let _ = serve(Conn::Ws(socket), provider, storage, hooks).await;
                })
        }),
    );
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port)).await?;
    println!("Ready on {port}");
    axum::serve(listener, app).await?;
    Ok(())
}
fn bearer(headers: &HeaderMap) -> Option<&str> {
    let mut values = headers.get_all("authorization").iter();
    let value = values.next()?.to_str().ok()?;
    if values.next().is_some() {
        return None;
    }
    value.strip_prefix("Bearer ")
}

/// Serialize with a pre-sized buffer. `Value::to_string` grows by
/// doubling, so a ~36 MB thread/resume response transiently requests
/// a 72 MB allocation — the exact size that OOM-aborted the instance
/// on 2026-12-26. Estimating from string payload lengths (plus
/// structural overhead) keeps peak at one exact-sized buffer.
fn json_string(v: &V) -> String {
    fn estimate(v: &V) -> usize {
        match v {
            V::Null | V::Bool(_) | V::Number(_) => 24,
            // Escaping can expand control characters up to 6x; the
            // slack below covers ordinary text, and growth from an
            // underestimate is still far below doubling from empty.
            V::String(text) => text.len() + 2,
            V::Array(items) => items.iter().map(estimate).sum::<usize>() + items.len() + 2,
            V::Object(map) => {
                map.iter()
                    .map(|(key, value)| key.len() + 4 + estimate(value))
                    .sum::<usize>()
                    + map.len()
                    + 2
            }
        }
    }
    let mut bytes = Vec::with_capacity(estimate(v));
    // Writing JSON to a Vec cannot fail for a Value.
    let _ = serde_json::to_writer(&mut bytes, v);
    String::from_utf8(bytes).unwrap_or_default()
}

async fn send(ws: &mut Conn, v: V) -> Result<()> {
    if let Conn::Thread {
        thread_id,
        outgoing,
        ..
    } = ws
    {
        return outgoing
            .send(multiplex::Output::Message(*thread_id, v))
            .await
            .map_err(|_| anyhow::anyhow!("connection closed"));
    }
    ws.send_text(json_string(&v)).await
}
fn error(id: &V, code: i32, message: &str) -> V {
    json!({"id":id,"error":{"code":code,"message":message}})
}
async fn serve(
    ws: Conn,
    provider: Provider,
    storage: Option<storage::Store>,
    hooks: codex_hooks::Hooks,
) -> Result<()> {
    serve_requests(
        ws,
        &provider,
        storage.as_ref(),
        &hooks,
        &mut None,
        mcp::elicitation::Broker::new(),
        None,
    )
    .await
}

async fn serve_requests(
    mut ws: Conn,
    provider: &Provider,
    storage: Option<&storage::Store>,
    hooks: &codex_hooks::Hooks,
    thread: &mut Option<thread::Thread>,
    broker: mcp::elicitation::Broker,
    mut worker: Option<&mut multiplex::Worker>,
) -> Result<()> {
    let mut hub = multiplex::Hub::new();
    let mut searches = management::Scans::new();
    let mut login = account::LoginFlow::default();
    let mut oauth = None;
    let mut db_only = false;
    let mut remote = worker.as_ref().map(|w| w.updates.borrow().clone());
    let mut experimental = worker.as_ref().is_some_and(|w| w.experimental);
    let mut streams = events::Streams::default();
    let mut subscription_login = None;
    if let Some(m) = &remote {
        if let Some(account) = &provider.account {
            subscription_login = account.current_login().await?;
        }
        if provider.account.is_none() || subscription_login.is_some() {
            streams.automatic(m);
        }
    }
    let (base_provider, base_store) = (provider, storage);
    let mut binding = match (&ws, &provider.account) {
        (Conn::Ws(_), Some(account)) if account.switching => {
            account.secondary_binding(provider, storage, true).await?
        }
        _ => None,
    };
    loop {
        let (provider, storage) = match &binding {
            Some(bound) => (&bound.provider, bound.store.as_ref()),
            None => (base_provider, base_store),
        };
        let heartbeat_store = storage.filter(|_| {
            env::var_os("CODEX_HEARTBEAT_TOKEN").is_some()
                && provider.account.as_ref().is_none_or(|a| a.primary())
        });
        // An unsubscribe received during a turn first interrupts that turn.
        if let Conn::Thread { unsubscribe, .. } = &mut ws
            && let Some(id) = unsubscribe.take()
        {
            for msg in streams.clear() {
                send(&mut ws, msg).await?;
            }
            worker.as_mut().unwrap().unsubscribe = Some(id);
            break;
        }
        let frame = tokio::select! {
            biased;
            changed=async { worker.as_mut().unwrap().updates.changed().await }, if worker.is_some() => {
                if changed.is_err(){break;}
                let m = worker.as_mut().unwrap().updates.borrow_and_update().clone();
                for msg in streams.clear(){send(&mut ws,msg).await?;}
                if let Some(account) = &provider.account {
                    subscription_login = account.current_login().await?;
                }
                if provider.account.is_none() || subscription_login.is_some() { streams.automatic(&m); }
                remote=Some(m);
                continue;
            }
            mut result = searches.next(), if worker.is_none() => {
                let key = if result.get("id").is_some() { "result" } else { "params" };
                if let Some(rows) = result.get_mut(key).and_then(|p| p.get_mut("data")).and_then(V::as_array_mut) {
                    for row in rows {
                        hub.set_status(&mut row["thread"]);
                    }
                }
                hub.notice(&mut ws, result).await?;
                continue;
            }
            output=hub.next(), if worker.is_none() => {
                if !hub.forward(&mut ws,output).await? {break;}
                continue;
            }
            prompt=broker.next(), if worker.is_none() => {
                hub.notice(&mut ws,prompt).await?;
                continue;
            }
            code=mcp::oauth::Login::wait(&mut oauth)=>{
                if let (Some(flow),Some(m))=(oauth.take(),remote.as_mut()){
                    let success=m.login(provider.http.clone(),&flow,code).await.is_ok();
                    if success { hub.publish(m); }
                    hub.notice(&mut ws,json!({"method":"mcpServer/oauthLogin/completed","params":{"name":flow.name,"loginId":flow.id,"success":success,"threadId":null}})).await?;
                }
                continue;
            }
            notices = login.completion(), if login.pending() => {
                if notices.iter().any(|v| v["method"]=="account/updated") && let Some(m)=&remote {
                    hub.publish(m);
                }
                for notice in notices { hub.notice(&mut ws,notice).await?; }
                continue;
            }
            delivery = streams.next() => {
                if let Some(account) = &provider.account
                    && (subscription_login.is_none() || account.current_login().await? != subscription_login)
                {
                    for id in delivery.messages.iter().filter_map(|v| v.get("id")) {
                        send(&mut ws, error(id, -32000, "MCP event stream canceled")).await?;
                    }
                    for msg in streams.clear() { send(&mut ws, msg).await?; }
                    continue;
                }
                for msg in delivery.messages { send(&mut ws, msg).await?; }
                if let (Some(item), Some(active), Some(m)) = (delivery.wake, thread.as_mut(), remote.as_mut()) {
                    // An event queued during a turn must never overwrite a newer durable revision.
                    if recovery::available(active).is_err() || active.check_writable().is_err() || heartbeat_store.is_some_and(|store|
                        active.is_durable() && scheduler::check_interactive(store, active).is_err())
                    {
                        // A sibling writer (including the scheduler) owns the newer
                        // state. Reopening restores all configured listeners together.
                        ws.close(1013, "Thread changed or busy. Reconnect and resume.")
                            .await?;
                        return Ok(());
                    }
                    // Muse: event turns use the thread's effective
                    // model after picking up any pending settings.
                    active.refresh_pending_settings();
                    let selected = active.effective_model().to_owned();
                    let provider = &provider.for_turn()?;
                    if let Ok(model) = provider.client_for(&selected).await {
                        turn::run(&mut ws, active, &model, m, provider, turn::Trigger::Event(item), &broker).await?;
                    }
                }
                continue;
            }
            frame = ws.recv_text() => frame,
        };
        let Some(text) = frame? else { break };
        let Ok(req) = serde_json::from_str::<V>(&text) else {
            send(&mut ws, error(&V::Null, -32700, "Invalid JSON")).await?;
            continue;
        };
        if broker.resolve(&req) {
            continue;
        }
        let Some(id) = req.get("id") else { continue };
        // Only the hub can attach a queue ticket or use a null ID.
        if worker.is_none() && req["params"].get("_queueTicket").is_some() {
            send(&mut ws, error(id, -32602, "Reserved queue field")).await?;
            continue;
        }
        if worker.is_none() && !id.is_i64() && !id.is_string() {
            send(&mut ws, error(&V::Null, -32600, "Invalid request ID")).await?;
            continue;
        }
        let params = &req["params"];
        let method = req["method"].as_str().unwrap_or("");
        if text.len() > 256 * 1024
            && params.get("_queueTicket").is_none()
            && !(method == "turn/start"
                && params["input"].as_array().is_some_and(|items| {
                    items
                        .iter()
                        .any(|p| matches!(p["type"].as_str(), Some("image" | "audio")))
                }))
        {
            send(&mut ws, error(id, -32602, "Request exceeds size limit")).await?;
            continue;
        }
        if method == "initialize" {
            if remote.is_some() {
                send(&mut ws, error(id, -32600, "Already initialized")).await?;
                continue;
            }
            if hub.initialize(params).is_err() {
                send(&mut ws, error(id, -32602, "Invalid notification opt-outs")).await?;
                continue;
            }
            let mut result = json!({"userAgent":"codex-mcp-wasix/0.1","codexHome":"/","platformFamily":"wasm","platformOs":"wasi"});
            match Mcp::open(provider.http.clone()).await {
                Ok(m) => {
                    experimental = params["capabilities"]["experimentalApi"] == true;
                    remote = Some(m);
                    db_only = false;
                }
                Err(e) => {
                    let message = format!("MCP initialization or discovery failed: {e:#}");
                    if storage.is_none() {
                        send(&mut ws, error(id, -32000, &message)).await?;
                        continue;
                    }
                    db_only = true;
                    result["degraded"] = json!({"allowedMethods":["db/query"],"mcpError":message});
                }
            }
            send(&mut ws, json!({"id":id,"result":result})).await?;
            continue;
        }
        // The authenticated connection authorizes raw reads (see db.rs).
        // Never install a partial catalog. Allow initialize to retry discovery.
        if method == "db/query" && (db_only || remote.is_some()) {
            let Some(store) = storage else {
                send(&mut ws, error(id, -32601, "Thread storage disabled")).await?;
                continue;
            };
            let store = store.clone();
            let p = params.clone();
            let reply = match tokio::task::spawn_blocking(move || db::query(&store, &p)).await? {
                Ok(reply) => reply,
                Err(e) => {
                    send(&mut ws, error(id, -32602, &format!("db/query: {e}"))).await?;
                    continue;
                }
            };
            send(&mut ws, json!({"id":id,"result":reply})).await?;
            continue;
        }
        let Some(m) = remote.as_mut() else {
            send(&mut ws, error(id, -32600, "Initialize first")).await?;
            continue;
        };
        // Muse (settings v2): a loaded thread's update routes to its
        // worker below (ephemeral in-memory, durable overlay + refresh;
        // mid-turn the turn loop reads it from the same inbox). Only an
        // unloaded thread is handled durably here.
        if method == "thread/settings/update"
            && worker.is_none()
            && !hub.contains(&params["threadId"])
        {
            let Some(store) = storage.cloned() else {
                send(&mut ws, error(id, -32601, "Thread storage disabled")).await?;
                continue;
            };
            let p = params.clone();
            let model = provider.model.clone();
            let available = provider.available_models();
            match tokio::task::spawn_blocking(move || {
                settings::update(&store, &p, &model, &available)
            })
            .await?
            {
                Ok((reply, notice)) => {
                    send(&mut ws, json!({"id":id,"result":reply})).await?;
                    if let Some(notice) = notice {
                        hub.notice(&mut ws, notice).await?;
                    }
                }
                Err(_) => {
                    send(
                        &mut ws,
                        error(id, -32602, "Invalid or unsupported thread settings"),
                    )
                    .await?
                }
            }
            continue;
        }
        if !experimental
            && (method.starts_with("project/")
                || (matches!(
                    method,
                    "thread/start" | "thread/metadata/update" | "thread/list"
                ) && !params["projectId"].is_null())
                || (method == "thread/fork" && params["attachToSource"] == true)
                || (method == "thread/delete" && !params["savedSideChatIds"].is_null()))
        {
            send(&mut ws, error(id, -32602, "Experimental API required")).await?;
            continue;
        }
        if management::catalog::handles(method) {
            let Some(store) = storage.cloned() else {
                send(&mut ws, error(id, -32601, "Thread storage disabled")).await?;
                continue;
            };
            let op = method.to_owned();
            let p = params.clone();
            match tokio::task::spawn_blocking(move || management::catalog::request(&store, &op, &p))
                .await?
            {
                Ok((reply, notices)) => {
                    send(&mut ws, json!({"id":id,"result":reply})).await?;
                    for msg in notices {
                        hub.notice(&mut ws, msg).await?;
                    }
                }
                Err(_) => {
                    send(
                        &mut ws,
                        error(
                            id,
                            -32602,
                            "Invalid project or section request or stale revision",
                        ),
                    )
                    .await?
                }
            }
            continue;
        }
        if method == "thread/delete"
            && params["savedSideChatIds"]
                .as_array()
                .is_some_and(|ids| ids.iter().any(|child| hub.contains(child)))
        {
            send(
                &mut ws,
                error(
                    id,
                    -32602,
                    "Unsubscribe saved side chats before deleting them",
                ),
            )
            .await?;
            continue;
        }
        if method == "thread/search" || experimental && method == "thread/search/stream" {
            let Some(store) = storage else {
                send(&mut ws, error(id, -32601, "Thread storage disabled")).await?;
                continue;
            };
            if let Some(failure) = searches.start(store, id, params, method.ends_with("/stream")) {
                send(&mut ws, failure).await?;
            }
            continue;
        }
        if experimental
            && matches!(
                method,
                "thread/search/cancel" | "thread/search/stream/cancel"
            )
        {
            send(
                &mut ws,
                searches.cancel(id, &params["requestId"], method.contains("/stream/")),
            )
            .await?;
            continue;
        }
        // Only an external client can attest to a lost MCP acknowledgement.
        if method == "thread/recovery/resolve" && matches!(ws, Conn::Pipe(_)) {
            send(&mut ws, error(id, -32601, "Operator connection required")).await?;
            continue;
        }
        // Gate reads before routing, including reads while a turn owns the thread.
        if method == "thread/items/read" && !experimental {
            send(&mut ws, error(id, -32602, "Experimental API required")).await?;
            continue;
        }
        if worker.is_none() {
            if experimental && queue::handles(method) {
                for msg in hub.queue_request(method, params, id) {
                    hub.notice(&mut ws, msg).await?;
                }
                continue;
            }
            if hub.route(&mut ws, id, method, params, &text).await? {
                continue;
            }
            if matches!(method, "thread/start" | "thread/resume" | "thread/fork") && !hub.room() {
                send(
                    &mut ws,
                    error(id, -32000, "Thread connection limit reached"),
                )
                .await?;
                continue;
            }
        }
        if method == "thread/settings/update" {
            // Worker path (loaded thread), or a stray request on the
            // control loop for a thread the hub no longer contains.
            // Replies and notifications go through the hub, which
            // honors notification opt-outs.
            let available = provider.available_models();
            let outcome = match settings::parse(params, &available) {
                Err(_) => Err(()),
                Ok((target, patch)) if thread.as_ref().is_some_and(|t| t.core.id == target) => {
                    let active = thread.as_mut().unwrap();
                    if patch.is_empty() {
                        Ok((json!({}), None))
                    } else if let Some(store) = active.store().cloned() {
                        let p = params.clone();
                        let model = provider.model.clone();
                        let result = tokio::task::spawn_blocking(move || {
                            settings::update(&store, &p, &model, &available)
                        })
                        .await?;
                        if result.is_ok() {
                            active.refresh_pending_settings();
                        }
                        result.map_err(|_| ())
                    } else if active.apply_patch(&patch).is_ok() {
                        Ok((
                            json!({}),
                            Some(settings::notification(
                                target,
                                active.effective_model(),
                                active.effort,
                            )),
                        ))
                    } else {
                        Err(())
                    }
                }
                Ok(_) => match storage.cloned() {
                    // Not the active thread: durable update if a store
                    // exists, otherwise the ephemeral ID is unknown.
                    Some(store) => {
                        let p = params.clone();
                        let model = provider.model.clone();
                        tokio::task::spawn_blocking(move || {
                            settings::update(&store, &p, &model, &available)
                        })
                        .await?
                        .map_err(|_| ())
                    }
                    None => Err(()),
                },
            };
            match outcome {
                Ok((reply, notice)) => {
                    send(&mut ws, json!({"id":id,"result":reply})).await?;
                    if let Some(notice) = notice {
                        hub.notice(&mut ws, notice).await?;
                    }
                }
                Err(()) => {
                    send(
                        &mut ws,
                        error(id, -32602, "Invalid or unsupported thread settings"),
                    )
                    .await?
                }
            }
            continue;
        }
        if let Some(account) = &provider.account
            && (method.starts_with("account/")
                || (method.starts_with("accountSession/")
                    && experimental
                    && account.switching
                    && matches!(ws, Conn::Ws(_))))
        {
            if method == "accountSession/switch" {
                // Never hand a loaded thread, pending search or queued turn
                // to a different account. Existing peer sockets stay pinned.
                if hub.has_threads() || searches.pending() || login.pending() {
                    send(&mut ws, error(id, -32000, "Unsubscribe threads and finish pending searches and login before switching")).await?;
                    continue;
                }
                match account.switch(base_provider, base_store, params).await {
                    Ok((next, result, notice)) => {
                        binding = Some(next);
                        send(&mut ws, json!({"id":id,"result":result})).await?;
                        hub.notice(&mut ws, notice).await?;
                    }
                    Err(_) => send(&mut ws, error(id, -32000, "Account switch failed")).await?,
                }
                continue;
            }
            let messages = login.request(account, id, method, params).await;
            if method == "account/logout" {
                hub.publish(m);
            }
            for message in messages {
                hub.notice(&mut ws, message).await?;
            }
            continue;
        }
        if method == "modelProvider/config/write" && !matches!(ws, Conn::Ws(_)) {
            send(
                &mut ws,
                error(id, -32601, "Provider edits require a direct connection"),
            )
            .await?;
            continue;
        }
        if let Some(reply) = discovery::handle(method, id, params, provider) {
            send(&mut ws, reply).await?;
            continue;
        }
        if (experimental || method != "plugin/search")
            && let Some(result) = extensions::request(method, params)
        {
            let changed = result.is_ok() && extensions::changes_catalog(method, params);
            let message = match result {
                Ok(value) => json!({"id":id,"result":value}),
                Err(_) => error(id, -32602, "Invalid skill or plugin request"),
            };
            send(&mut ws, message).await?;
            if changed {
                hub.notice(&mut ws, json!({"method":"skills/changed","params":{}}))
                    .await?;
            }
            continue;
        }
        if history::handles(method) {
            match history::request(storage, thread.as_mut(), method, params).await {
                Ok((mut reply, project_changed)) => {
                    if method == "thread/read" && worker.is_none() {
                        hub.set_status(&mut reply["thread"]);
                    }
                    send(&mut ws, json!({"id":id,"result":reply})).await?;
                    if project_changed {
                        hub.notice(&mut ws, json!({"method":"thread/project/updated","params":{
                            "threadId":params["threadId"],"projectId":reply["thread"]["projectId"]
                        }})).await?;
                    }
                    if let Some(msg) = history::notification(method, params) {
                        hub.notice(&mut ws, msg).await?;
                    }
                }
                Err(_) => {
                    send(&mut ws, error(id, -32602, "Invalid thread history request")).await?
                }
            }
            continue;
        }
        if matches!(method, "turn/start" | "thread/start")
            && !params["disabledPluginIds"].is_null()
            && !params["disabledPluginIds"]
                .as_array()
                .is_some_and(Vec::is_empty)
        {
            send(
                &mut ws,
                error(id, -32602, "Per-request plugin settings are unsupported"),
            )
            .await?;
            continue;
        }
        let started = matches!(method, "thread/start" | "thread/fork");
        let fork_params;
        let mut ephemeral_fork = None;
        let (method, params) = if management::handles(method) {
            let Some(store) = storage.cloned() else {
                send(&mut ws, error(id, -32601, "Thread storage disabled")).await?;
                continue;
            };
            let active = thread.as_ref().map(|t| (t.core.id, t.revision));
            let op = method.to_owned();
            let p = params.clone();
            match tokio::task::spawn_blocking(move || management::request(&store, &op, &p, active))
                .await?
            {
                Ok(management::Change::EphemeralFork(snapshot)) => {
                    ephemeral_fork = Some(snapshot);
                    ("thread/start", params)
                }
                Ok(management::Change::Fork(new_id)) => {
                    fork_params =
                        json!({"threadId":new_id,"excludeTurns":params["excludeTurns"]==true});
                    ("thread/resume", &fork_params)
                }
                Ok(change) => {
                    let mut reply = match change {
                        management::Change::Restore(target, snapshot, reply) => {
                            if let Some(t) = thread.as_mut().filter(|t| t.core.id == target) {
                                t.restore(snapshot);
                            }
                            reply
                        }
                        management::Change::Updated(target, revision, reply) => {
                            if let Some(t) = thread.as_mut().filter(|t| t.core.id == target) {
                                t.revision = revision;
                            }
                            reply
                        }
                        management::Change::Reply(reply) => reply,
                        management::Change::Fork(_) | management::Change::EphemeralFork(_) => {
                            unreachable!()
                        }
                    };
                    if method == "thread/list"
                        && let Some(rows) = reply["data"].as_array_mut()
                    {
                        for row in rows {
                            hub.set_status(row);
                        }
                    }
                    if matches!(method, "thread/archive" | "thread/delete")
                        && thread
                            .as_ref()
                            .is_some_and(|t| params["threadId"] == t.core.id.to_string())
                    {
                        for msg in streams.clear() {
                            send(&mut ws, msg).await?;
                        }
                        if let Some(t) = thread.take() {
                            hooks
                                .lifecycle
                                .session(t.core.id, t.effective_model())
                                .end()
                                .await?;
                        }
                    }
                    let notice = management::notification(method, params, &mut reply);
                    send(&mut ws, json!({"id":id,"result":reply})).await?;
                    if method == "thread/delete"
                        && let Some(ids) = params["savedSideChatIds"].as_array()
                    {
                        for child in ids {
                            hub.notice(
                                &mut ws,
                                json!({"method":"thread/deleted","params":{"threadId":child}}),
                            )
                            .await?;
                        }
                    }
                    if let Some(msg) = notice {
                        hub.notice(&mut ws, msg).await?;
                    }
                    if worker.is_some() && thread.is_none() {
                        break;
                    }
                    continue;
                }
                Err(_) => {
                    send(
                        &mut ws,
                        error(id, -32602, "Invalid thread request or stale revision"),
                    )
                    .await?;
                    continue;
                }
            }
        } else {
            (method, params)
        };
        let reply = match method {
            "thread/unsubscribe" if worker.is_some() => {
                for msg in streams.clear() {
                    send(&mut ws, msg).await?;
                }
                worker.as_mut().unwrap().unsubscribe = Some(id.clone());
                break;
            }
            "mcpServerStatus/list" => match m.status(params) {
                Ok(reply) => reply,
                Err(_) => {
                    send(&mut ws, error(id, -32602, "Invalid MCP status request")).await?;
                    continue;
                }
            },
            "config/mcpServer/reload" if oauth.is_none() => {
                if !(params.is_null() || params.as_object().is_some_and(|p| p.is_empty())) {
                    send(&mut ws, error(id, -32602, "Invalid MCP reload parameters")).await?;
                } else if m.reload(provider.http.clone()).await.is_err() {
                    send(&mut ws, error(id, -32000, "MCP reload failed")).await?;
                } else {
                    hub.publish(m);
                    send(&mut ws, json!({"id":id,"result":{}})).await?;
                    for msg in m.startup_notices() {
                        hub.notice(&mut ws, msg).await?;
                    }
                }
                continue;
            }
            "mcpServer/oauth/login" if oauth.is_none() => match mcp::oauth::Login::start(params, m)
            {
                Ok((flow, reply)) => {
                    oauth = Some(flow);
                    reply
                }
                Err(_) => {
                    send(&mut ws, error(id, -32602, "OAuth login unavailable")).await?;
                    continue;
                }
            },
            "mcpServer/resource/read" => match m.resource(params).await {
                Ok(result) => result,
                Err(_) => {
                    send(&mut ws, error(id, -32602, "Resource unavailable")).await?;
                    continue;
                }
            },
            "mcpServer/event/stream/start" | "mcpServer/event/stream/stop" if experimental => {
                if method.ends_with("/start")
                    && let Some(account) = &provider.account
                {
                    let current = account.current_login().await?;
                    if current != subscription_login {
                        for msg in streams.clear() {
                            send(&mut ws, msg).await?;
                        }
                    }
                    subscription_login = current;
                    if current.is_none() {
                        send(&mut ws, error(id, -32000, "Sign in before subscribing")).await?;
                        continue;
                    }
                }
                for msg in
                    streams.request(m, thread.as_ref().map(|t| t.core.id), id, method, params)
                {
                    send(&mut ws, msg).await?;
                }
                continue;
            }
            "thread/resume" if let Some(active) = thread.as_mut() => {
                match active.resume_response(params).await {
                    Ok(reply) => reply,
                    Err(_) => {
                        send(&mut ws, error(id, -32602, "Invalid resume request")).await?;
                        continue;
                    }
                }
            }
            "thread/resume" if storage.is_none() => {
                send(&mut ws, error(id, -32601, "Thread storage disabled")).await?;
                continue;
            }
            "thread/start" | "thread/resume" => {
                let resume = method == "thread/resume";
                if !resume && thread::requested_effort(params).is_err() {
                    send(&mut ws, error(id, -32602, "Invalid reasoning effort")).await?;
                    continue;
                }
                if !resume
                    && !params["model"].is_null()
                    && !params["model"].as_str().is_some_and(|model| {
                        provider
                            .available_models()
                            .iter()
                            .any(|available| available == model)
                    })
                {
                    send(&mut ws, error(id, -32602, "Unknown model")).await?;
                    continue;
                }
                let opened = if let Some(snapshot) = ephemeral_fork {
                    thread::Thread::from_snapshot(
                        codex_protocol::ThreadId::new(),
                        snapshot,
                        None,
                        params,
                        provider,
                        hooks.clone(),
                        false,
                    )
                    .await
                } else {
                    thread::Thread::open(resume, params, storage, provider, hooks.clone()).await
                };
                match opened {
                    Ok((opened, response)) => {
                        hub.attach(
                            opened,
                            m,
                            provider.clone(),
                            storage.cloned(),
                            broker.clone(),
                            experimental,
                        );
                        response
                    }
                    Err(_) => {
                        let failure = if resume {
                            error(
                                id,
                                -32602,
                                "Unknown thread or unsupported resume parameters",
                            )
                        } else {
                            error(id, -32000, "Unable to create thread")
                        };
                        send(&mut ws, failure).await?;
                        continue;
                    }
                }
            }
            "thread/recovery/get" | "thread/recovery/cancel" | "thread/recovery/resolve" => {
                let Some(active) = thread
                    .as_ref()
                    .filter(|t| t.is_durable() && params["threadId"] == t.core.id.to_string())
                else {
                    send(&mut ws, error(id, -32602, "Open the durable thread first")).await?;
                    continue;
                };
                match recovery::manage(active, method, params) {
                    Ok(result) => result,
                    Err(_) => {
                        send(
                            &mut ws,
                            error(id, -32000, "Recovery unavailable or turn changed"),
                        )
                        .await?;
                        continue;
                    }
                }
            }
            "heartbeat/set" | "heartbeat/get" | "heartbeat/delete" => {
                let Some(store) = heartbeat_store else {
                    send(&mut ws, error(id, -32601, "Heartbeats disabled")).await?;
                    continue;
                };
                let Some(active) = thread
                    .as_ref()
                    .filter(|t| t.is_durable() && params["threadId"] == t.core.id.to_string())
                else {
                    send(&mut ws, error(id, -32602, "Open the durable thread first")).await?;
                    continue;
                };
                match scheduler::manage(store, active.core.id, method, params) {
                    Ok(result) => result,
                    Err(_) => {
                        send(
                            &mut ws,
                            error(id, -32602, "Invalid heartbeat or schedule busy"),
                        )
                        .await?;
                        continue;
                    }
                }
            }
            "turn/interrupt" | "turn/steer" => {
                send(&mut ws, error(id, -32602, "Unknown active turn")).await?;
                continue;
            }
            "turn/start"
            | "thread/compact/start"
            | "mcpServer/tool/call"
            | "skills/scripts/run"
                if thread
                    .as_ref()
                    .is_none_or(|t| params["threadId"] != t.core.id.to_string()) =>
            {
                send(&mut ws, error(id, -32602, "Unknown thread")).await?;
                continue;
            }
            "skills/scripts/list" => extensions::scripts::list(),
            "skills/scripts/run" => {
                let mut direct = m.clone();
                direct.gate = Some(broker.gate(&params["threadId"], None));
                match extensions::scripts::run(params, &mut direct, None).await {
                    Ok(value) => value,
                    Err(_) => {
                        send(
                            &mut ws,
                            error(id, -32602, "Invalid or unavailable skill script"),
                        )
                        .await?;
                        continue;
                    }
                }
            }
            "mcpServer/tool/call" => {
                let mut direct = m.clone();
                direct.gate = Some(broker.gate(&params["threadId"], None));
                let tool = params["tool"].as_str().unwrap_or("");
                let server = params["server"].as_str().unwrap_or("");
                if !m.has_tool(server, tool) {
                    send(&mut ws, error(id, -32602, "Unknown or disabled MCP tool")).await?;
                    continue;
                }
                match direct
                    .call(
                        server,
                        tool,
                        params.get("arguments").cloned().unwrap_or(json!({})),
                    )
                    .await
                {
                    Ok(value) => value,
                    Err(_) => {
                        send(&mut ws, error(id, -32000, "MCP tool call failed")).await?;
                        continue;
                    }
                }
            }
            "turn/start" | "thread/compact/start" => {
                let Some(active) = thread.as_mut() else {
                    continue;
                };
                if recovery::available(active).is_err() {
                    send(
                        &mut ws,
                        error(
                            id,
                            -32000,
                            "Persistent turn pending. Check thread/recovery/get.",
                        ),
                    )
                    .await?;
                    continue;
                }
                // A background turn can advance a connected client's history.
                if active.check_writable().is_err()
                    || heartbeat_store.is_some_and(|store| {
                        active.is_durable() && scheduler::check_interactive(store, active).is_err()
                    })
                {
                    send(
                        &mut ws,
                        error(
                            id,
                            -32000,
                            "Thread changed, full or busy. Reconnect and resume.",
                        ),
                    )
                    .await?;
                    continue;
                }
                // Muse (settings v2): explicit turn/start model wins
                // over the pending overlay and persists as the thread
                // default on commit, like effort. Resolve the client
                // only after refreshing pending settings; manual
                // compaction uses the effective model too.
                let explicit_model = if method == "turn/start" {
                    match &params["model"] {
                        V::Null => None,
                        value => match value.as_str().filter(|model| {
                            provider
                                .available_models()
                                .iter()
                                .any(|available| available == model)
                        }) {
                            Some(model) => Some(model.to_owned()),
                            None => {
                                send(&mut ws, error(id, -32602, "Unknown model")).await?;
                                continue;
                            }
                        },
                    }
                } else {
                    None
                };
                let Ok(effort) = reasoning::Effort::parse(&params["effort"]) else {
                    send(&mut ws, error(id, -32602, "Invalid reasoning effort")).await?;
                    continue;
                };
                active.refresh_pending_settings();
                let selected =
                    explicit_model.unwrap_or_else(|| active.effective_model().to_owned());
                let Ok(ref provider) = provider.for_turn() else {
                    send(&mut ws, error(id, -32000, "Model provider unavailable")).await?;
                    continue;
                };
                let Ok(model) = provider.client_for(&selected).await else {
                    let message = if provider.account.is_some() {
                        "ChatGPT sign-in required or account unavailable"
                    } else {
                        "Model not configured"
                    };
                    send(&mut ws, error(id, -32000, message)).await?;
                    continue;
                };
                if method == "thread/compact/start" {
                    compact::start(&mut ws, active, &model, id).await?;
                    continue;
                }
                let Ok(input) = input::parse(&params["input"]) else {
                    send(
                        &mut ws,
                        error(id, -32602, "Invalid or unsupported turn input"),
                    )
                    .await?;
                    continue;
                };
                let Ok(options) = turn::Options::parse(params) else {
                    send(&mut ws, error(id, -32602, "Invalid turn options")).await?;
                    continue;
                };
                let effort = effort.or(active.effort);
                turn::run(
                    &mut ws,
                    active,
                    &model,
                    m,
                    provider,
                    turn::Trigger::Client {
                        options,
                        effort,
                        input,
                        id: id.clone(),
                    },
                    &broker,
                )
                .await?;
                continue;
            }
            _ => {
                send(
                    &mut ws,
                    error(id, -32601, "Method unavailable in this WASIX session"),
                )
                .await?;
                continue;
            }
        };
        send(&mut ws, json!({"id":id,"result":reply})).await?;
        if started {
            let mut thread = reply["thread"].clone();
            thread["turns"] = json!([]);
            hub.notice(
                &mut ws,
                json!({"method":"thread/started","params":{"thread":thread}}),
            )
            .await?;
        }
    }
    Ok(())
}
