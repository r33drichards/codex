// WASIX app-server protocol for remote tools and managed model turns.
mod account;
mod agents;
mod code_mode;
mod compact;
mod db;
mod events;
mod extensions;
mod input;
mod journal;
mod management;
mod mcp;
mod model;
mod oidc;
mod pipe;
mod quickjs;
mod reasoning;
mod recovery;
mod recurrence;
mod scheduler;
mod storage;
mod thread;
mod tools;
mod turn;
mod webhook;
mod webhook_control;
mod webhook_progress;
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
    time::{Duration, SystemTime, UNIX_EPOCH},
};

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
    reasoning::Effort::configured()?;
    Mcp::validate_config()?;
    extensions::init()?;
    quickjs::init()?;
    let port = env::var("PORT")
        .unwrap_or_else(|_| "9000".into())
        .parse::<u16>()?;
    let client = http_client()?.timeout(Duration::from_secs(90)).build()?;
    let storage = env::var_os("CODEX_STATE_DIR")
        .map(|dir| storage::Store::new(dir.into()))
        .transpose()?;
    let provider = Provider::new(client)?;
    let oidc = std::sync::Arc::new(oidc::Oidc::configured(
        provider.http.clone(),
        provider.account.is_some(),
    )?);
    let hooks = thread::configured_hooks(env::var("CODEX_HOOK_TRACE").as_deref() == Ok("1"));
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

async fn send(ws: &mut Conn, v: V) -> Result<()> {
    ws.send_text(v.to_string()).await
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
    let mut thread = None;
    let result = serve_requests(ws, &provider, storage.as_ref(), &hooks, &mut thread).await;
    if let Some(thread) = thread {
        hooks
            .lifecycle
            .session(thread.core.id, &provider.model)
            .end()
            .await?;
    }
    result
}

async fn serve_requests(
    mut ws: Conn,
    provider: &Provider,
    storage: Option<&storage::Store>,
    hooks: &codex_hooks::Hooks,
    thread: &mut Option<thread::Thread>,
) -> Result<()> {
    let mut login = account::LoginFlow::default();
    let mut oauth = None;
    let mut remote: Option<Mcp> = None;
    let mut experimental = false;
    let mut streams = events::Streams::default();
    let mut subscription_login = None;
    let heartbeat_store = storage.filter(|_| env::var_os("CODEX_HEARTBEAT_TOKEN").is_some());
    loop {
        let frame = tokio::select! {
            code=mcp::oauth::Login::wait(&mut oauth)=>{
                if let (Some(flow),Some(m))=(oauth.take(),remote.as_mut()){
                    let success=m.login(provider.http.clone(),&flow,code).await.is_ok();
                    if success {
                        for msg in streams.clear(){send(&mut ws,msg).await?;}
                        if thread.is_some() && (provider.account.is_none() || subscription_login.is_some()){streams.automatic(m);}
                    }
                    send(&mut ws,json!({"method":"mcpServer/oauthLogin/completed","params":{"name":flow.name,"loginId":flow.id,"success":success,"threadId":null}})).await?;
                }
                continue;
            }
            notices = login.completion(), if login.pending() => {
                if notices.iter().any(|v| v["method"]=="account/updated") {
                    for msg in streams.clear() { send(&mut ws, msg).await?; }
                    if let (Some(account), Some(m), Some(_)) = (&provider.account, &remote, &thread) {
                        subscription_login = account.current_login().await?;
                        if subscription_login.is_some() { streams.automatic(m); }
                    }
                }
                for notice in notices { send(&mut ws,notice).await?; }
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
                    if let Ok(model) = provider.client().await {
                        turn::run(&mut ws, active, &model, m, provider, turn::Trigger::Event(item)).await?;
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
        let Some(id) = req.get("id") else { continue };
        let params = &req["params"];
        let method = req["method"].as_str().unwrap_or("");
        if text.len() > 256 * 1024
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
            match Mcp::open(provider.http.clone()).await {
                Ok(m) => {
                    experimental = params["capabilities"]["experimentalApi"] == true;
                    remote = Some(m);
                    send(&mut ws,json!({"id":id,"result":{"userAgent":"codex-mcp-wasix/0.1","codexHome":"/","platformFamily":"wasm","platformOs":"wasi"}})).await?;
                }
                Err(_) => {
                    send(
                        &mut ws,
                        error(id, -32000, "MCP initialization or discovery failed"),
                    )
                    .await?
                }
            }
            continue;
        }
        let Some(m) = remote.as_mut() else {
            send(&mut ws, error(id, -32600, "Initialize first")).await?;
            continue;
        };
        if let Some(account) = &provider.account
            && method.starts_with("account/")
        {
            if method == "account/logout" {
                for msg in streams.clear() {
                    send(&mut ws, msg).await?;
                }
                subscription_login = None;
            }
            for message in login.request(account, id, method, params).await {
                send(&mut ws, message).await?;
            }
            continue;
        }
        if let Some(result) = extensions::request(method, params) {
            let message = match result {
                Ok(value) => json!({"id":id,"result":value}),
                Err(_) => error(id, -32602, "Invalid skill or plugin request"),
            };
            send(&mut ws, message).await?;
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
        let fork_params;
        let (method, params) = if matches!(
            method,
            "thread/list"
                | "thread/search"
                | "thread/archive"
                | "thread/unarchive"
                | "thread/fork"
                | "thread/revert"
                | "thread/rollback"
        ) {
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
                Ok(management::Change::Fork(new_id)) => {
                    fork_params =
                        json!({"threadId":new_id,"excludeTurns":params["excludeTurns"]==true});
                    ("thread/resume", &fork_params)
                }
                Ok(management::Change::Restore(target, snapshot, reply)) => {
                    if let Some(t) = thread.as_mut().filter(|t| t.core.id == target) {
                        t.restore(snapshot);
                    }
                    send(&mut ws, json!({"id":id,"result":reply})).await?;
                    continue;
                }
                Ok(management::Change::Reply(reply)) => {
                    if method == "thread/archive"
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
                                .session(t.core.id, &provider.model)
                                .end()
                                .await?;
                        }
                    }
                    send(&mut ws, json!({"id":id,"result":reply})).await?;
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
            // Unrestricted raw read/query of the durable store. Auth is
            // the connection itself: JWT subject-pinned WebSocket, or the
            // in-guest pipe (equally trusted). See db.rs.
            "db/query" => {
                let Some(store) = storage else {
                    send(&mut ws, error(id, -32601, "Thread storage disabled")).await?;
                    continue;
                };
                let store = store.clone();
                let p = params.clone();
                match tokio::task::spawn_blocking(move || db::query(&store, &p)).await? {
                    Ok(reply) => reply,
                    Err(e) => {
                        send(&mut ws, error(id, -32602, &format!("db/query: {e}"))).await?;
                        continue;
                    }
                }
            }
            "mcpServerStatus/list" => m.status(),
            "mcpServer/oauth/login" if oauth.is_none() => match mcp::oauth::Login::start(params) {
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
            "thread/resume" if storage.is_none() => {
                send(&mut ws, error(id, -32601, "Thread storage disabled")).await?;
                continue;
            }
            "thread/start" | "thread/resume" => {
                if thread.is_some() {
                    send(&mut ws, error(id, -32600, "One thread per connection")).await?;
                    continue;
                }
                let resume = method == "thread/resume";
                if !resume && thread::requested_effort(params).is_err() {
                    send(&mut ws, error(id, -32602, "Invalid reasoning effort")).await?;
                    continue;
                }
                match thread::Thread::open(resume, params, storage, &provider.model, hooks.clone())
                    .await
                {
                    Ok((opened, response)) => {
                        *thread = Some(opened);
                        if let Some(account) = &provider.account {
                            subscription_login = account.current_login().await?;
                        }
                        if provider.account.is_none() || subscription_login.is_some() {
                            streams.automatic(m);
                        }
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
            "thread/recovery/get" | "thread/recovery/cancel" => {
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
            "turn/start" | "thread/compact/start" | "mcpServer/tool/call"
                if thread
                    .as_ref()
                    .is_none_or(|t| params["threadId"] != t.core.id.to_string()) =>
            {
                send(&mut ws, error(id, -32602, "Unknown thread")).await?;
                continue;
            }
            "mcpServer/tool/call" => {
                let tool = params["tool"].as_str().unwrap_or("");
                let server = params["server"].as_str().unwrap_or("");
                if !m.has_tool(server, tool) {
                    send(&mut ws, error(id, -32602, "Unknown or disabled MCP tool")).await?;
                    continue;
                }
                match m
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
                let Ok(model) = provider.client().await else {
                    let message = if provider.account.is_some() {
                        "ChatGPT sign-in required or account unavailable"
                    } else {
                        "Model not configured"
                    };
                    send(&mut ws, error(id, -32000, message)).await?;
                    continue;
                };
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
                if method == "thread/compact/start" {
                    compact::start(&mut ws, active, &model, id).await?;
                    continue;
                }
                let Ok(effort) = reasoning::Effort::parse(&params["effort"]) else {
                    send(&mut ws, error(id, -32602, "Invalid reasoning effort")).await?;
                    continue;
                };
                let Ok(input) = input::parse(&params["input"]) else {
                    send(
                        &mut ws,
                        error(id, -32602, "Invalid or unsupported turn input"),
                    )
                    .await?;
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
                        effort,
                        input,
                        id: id.clone(),
                    },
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
    }
    Ok(())
}
