//! Reduced app-server protocol for a single remote MCP server per connection.
mod mcp;
mod turn;
use anyhow::{Result, ensure};
use axum::{
    Router,
    extract::ws::{Message, WebSocket, WebSocketUpgrade},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::get,
};
use mcp::Mcp;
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

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let auth = env::var("APP_TOKEN")?;
    ensure!(
        auth.len() >= 24 && !auth.chars().any(char::is_whitespace),
        "APP_TOKEN must be at least 24 characters"
    );
    mcp::endpoint("MCP_URL")?;
    let port = env::var("PORT")
        .unwrap_or_else(|_| "9000".into())
        .parse::<u16>()?;
    let mut builder = Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(90));
    // WASIX has no host trust store. A managed network may require an
    // explicit HTTP CONNECT proxy and its public signing certificate.
    if let Ok(proxy) = env::var("HTTPS_PROXY") {
        builder = builder.proxy(reqwest::Proxy::https(proxy)?);
    }
    if let Ok(pem) = env::var("EXTRA_CA_CERT_PEM") {
        builder = builder.add_root_certificate(reqwest::Certificate::from_pem(pem.as_bytes())?);
    }
    let client = builder.build()?;
    let app = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route(
            "/",
            get(move |headers: HeaderMap, ws: WebSocketUpgrade| async move {
                if headers
                    .get("authorization")
                    .is_none_or(|x| x.as_bytes() != format!("Bearer {auth}").as_bytes())
                {
                    return StatusCode::UNAUTHORIZED.into_response();
                }
                ws.max_message_size(256 * 1024)
                    .on_upgrade(move |socket| async move {
                        let _ = serve(socket, client).await;
                    })
            }),
        );
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port)).await?;
    println!("Ready on {port}");
    axum::serve(listener, app).await?;
    Ok(())
}
async fn send(ws: &mut WebSocket, v: V) -> Result<()> {
    ws.send(Message::Text(v.to_string().into())).await?;
    Ok(())
}
fn error(id: &V, code: i32, message: &str) -> V {
    json!({"id":id,"error":{"code":code,"message":message}})
}
async fn serve(mut ws: WebSocket, client: Client) -> Result<()> {
    let mut remote = None;
    let mut session = codex_core::CodexThread::default();
    let model = env::var("OPENAI_MODEL").unwrap_or_default();
    let mut thread = None;
    let mut count = 0;
    while let Some(frame) = ws.recv().await {
        let Message::Text(text) = frame? else {
            continue;
        };
        let Ok(req) = serde_json::from_str::<V>(&text) else {
            send(&mut ws, error(&V::Null, -32700, "Invalid JSON")).await?;
            continue;
        };
        let Some(id) = req.get("id") else { continue };
        let params = &req["params"];
        let method = req["method"].as_str().unwrap_or("");
        if method == "initialize" {
            if remote.is_some() {
                send(&mut ws, error(id, -32600, "Already initialized")).await?;
                continue;
            }
            match Mcp::open(client.clone()).await {
                Ok(m) => {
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
        let reply = match method {
            "mcpServerStatus/list" => {
                json!({"data":[{"name":"remote","tools":m.tools,"resources":[],"resourceTemplates":[],"authStatus":if env::var_os("MCP_TOKEN").is_some(){"bearerToken"}else{"unsupported"}}],"nextCursor":null})
            }
            "thread/start" => {
                if thread.is_some() {
                    send(&mut ws, error(id, -32600, "One thread per connection")).await?;
                    continue;
                }
                let now = millis() / 1000;
                let tid = format!("{:032x}", rand::random::<u128>());
                thread = Some(json!(tid));
                json!({"thread":{"id":tid,"sessionId":tid,"ephemeral":true,"preview":"","projectId":null,"modelProvider":"openai","createdAt":now,"updatedAt":now,"status":{"type":"idle"},"cwd":"/","cliVersion":"0.1.0","source":"appServer","turns":[]},"model":model,"modelProvider":"openai","cwd":"/","approvalPolicy":"never","approvalsReviewer":"user","sandbox":{"type":"readOnly"}})
            }
            "turn/start" | "mcpServer/tool/call"
                if thread.as_ref() != Some(&params["threadId"]) =>
            {
                send(&mut ws, error(id, -32602, "Unknown thread")).await?;
                continue;
            }
            "mcpServer/tool/call" => {
                let tool = params["tool"].as_str().unwrap_or("");
                if params["server"] != "remote" || !m.tools.contains_key(tool) {
                    send(&mut ws, error(id, -32602, "Unknown or disabled MCP tool")).await?;
                    continue;
                }
                match m
                    .call(tool, params.get("arguments").cloned().unwrap_or(json!({})))
                    .await
                {
                    Ok(value) => value,
                    Err(_) => {
                        send(&mut ws, error(id, -32000, "MCP tool call failed")).await?;
                        continue;
                    }
                }
            }
            "turn/start" => {
                let Ok(api_key) = env::var("OPENAI_API_KEY") else {
                    send(&mut ws, error(id, -32000, "Model not configured")).await?;
                    continue;
                };
                if model.is_empty() || api_key.is_empty() {
                    send(&mut ws, error(id, -32000, "Model not configured")).await?;
                    continue;
                }
                let Some(input) = turn::text_input(&params["input"]) else {
                    send(&mut ws, error(id, -32602, "Nonempty text input required")).await?;
                    continue;
                };
                let endpoint = if env::var_os("RESPONSES_URL").is_some() {
                    mcp::endpoint("RESPONSES_URL")?
                } else {
                    "https://api.openai.com/v1/responses".parse()?
                };
                let provider = codex_core::ModelClient {
                    http: client.clone(),
                    model: model.clone(),
                    api_key,
                    endpoint,
                };
                count += 1;
                turn::run(
                    &mut ws,
                    &mut session,
                    &provider,
                    m,
                    input,
                    &params["threadId"],
                    count.to_string(),
                    id,
                )
                .await?;
                continue;
            }
            _ => {
                send(
                    &mut ws,
                    error(id, -32601, "Method unavailable in the MCP-only WASIX build"),
                )
                .await?;
                continue;
            }
        };
        send(&mut ws, json!({"id":id,"result":reply})).await?;
    }
    Ok(())
}
