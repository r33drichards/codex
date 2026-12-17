use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use anyhow::Context as _;
use anyhow::Result;
use app_test_support::ChatGptAuthFixture;
use app_test_support::MockResponsesConfig;
use app_test_support::TestAppServer;
use app_test_support::write_chatgpt_auth;
use axum::Json;
use axum::Router;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::response::sse::Event;
use axum::response::sse::Sse;
use axum::routing::post;
use codex_app_server_protocol::ClientRequest;
use codex_app_server_protocol::ListMcpServerStatusResponse;
use codex_app_server_protocol::McpServerEventNotification;
use codex_app_server_protocol::McpServerEventStreamNotification;
use codex_app_server_protocol::McpServerEventStreamStartResponse;
use codex_app_server_protocol::McpServerEventStreamStopParams;
use codex_app_server_protocol::McpServerEventStreamStopResponse;
use codex_app_server_protocol::RequestId;
use codex_app_server_protocol::ThreadSource;
use codex_app_server_protocol::ThreadStartParams;
use codex_app_server_protocol::ThreadStartResponse;
use codex_config::types::AuthCredentialsStoreMode;
use codex_features::Feature;
use core_test_support::responses;
use core_test_support::skip_if_remote;
use core_test_support::stdio_server_bin;
use core_test_support::streaming_sse::StreamingSseChunk;
use core_test_support::streaming_sse::start_streaming_sse_server;
use futures::StreamExt as _;
use futures::stream;
use pretty_assertions::assert_eq;
use serde_json::Value;
use serde_json::json;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::sync::mpsc;
use tokio::time::timeout;

struct HttpEvents {
    url: String,
    started: mpsc::UnboundedReceiver<Value>,
    activate: Arc<Notify>,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

#[derive(Clone, Copy)]
enum StreamEnd {
    Pending,
    Complete,
    TerminateBeforeActivation,
    TerminateAfterActivation,
}

async fn start_http_events(server: &str, end: StreamEnd, unavailable: usize) -> Result<HttpEvents> {
    let attempts = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let apps_url = format!("http://{}", listener.local_addr()?);
    let (stream_started_tx, stream_started_rx) = mpsc::unbounded_channel::<Value>();
    let allow_activation = Arc::new(Notify::new());
    let activation_gate = Arc::clone(&allow_activation);
    let router = Router::new().route(
        if server == "codex_apps" {
            "/api/codex/ps/mcp"
        } else {
            "/mcp"
        },
        post(move |Json(message): Json<Value>| {
            let attempts = Arc::clone(&attempts);
            let stream_started_tx = stream_started_tx.clone();
            let allow_activation = Arc::clone(&activation_gate);

            async move {
                match message["method"].as_str() {
                    Some("initialize")
                        if attempts.fetch_add(1, Ordering::Relaxed) < unavailable =>
                    {
                        StatusCode::SERVICE_UNAVAILABLE.into_response()
                    }
                    Some("initialize") => (
                        [("mcp-session-id", "event-test-session")],
                        Json(json!({
                            "jsonrpc": "2.0",
                            "id": message["id"],
                            "result": {
                                "protocolVersion": "2025-06-18",
                                "capabilities": {},
                                "serverInfo": {
                                    "name": "event-test-server",
                                    "version": "1.0.0",
                                },
                            },
                        })),
                    )
                        .into_response(),
                    Some("notifications/initialized" | "notifications/cancelled") => {
                        StatusCode::ACCEPTED.into_response()
                    }
                    Some("tools/list") => Json(json!({
                        "jsonrpc": "2.0",
                        "id": message["id"],
                        "result": { "tools": [] },
                    }))
                    .into_response(),
                    Some("events/stream") => {
                        stream_started_tx
                            .send(message.clone())
                            .expect("stream-start receiver must remain open");
                        let metadata = json!({
                            "io.modelcontextprotocol/subscriptionId": message["id"],
                            "provider": "event-test-server",
                        });
                        let active = json!({
                            "jsonrpc": "2.0",
                            "method": "notifications/events/active",
                            "params": { "_meta": metadata, "status": "active" },
                        });
                        let event = json!({
                            "jsonrpc": "2.0",
                            "method": "notifications/events/event",
                            "params": {
                                "_meta": metadata,
                                "name": "issue.updated",
                                "data": { "issue": 42 },
                            },
                        });
                        let terminated = json!({
                            "jsonrpc": "2.0",
                            "method": "notifications/events/terminated",
                            "params": { "_meta": metadata },
                        });
                        let (active, event) = match end {
                            StreamEnd::TerminateBeforeActivation => (terminated, event),
                            StreamEnd::TerminateAfterActivation => (active, terminated),
                            _ => (active, event),
                        };
                        let finish = matches!(end, StreamEnd::Complete).then(|| {
                            // End the stream after activation to enter the reconnect delay.
                            let result =
                                json!({"jsonrpc": "2.0", "id": message["id"], "result": {}});
                            Ok::<_, Infallible>(
                                Event::default().event("message").data(result.to_string()),
                            )
                        });
                        let events = stream::once(async move {
                            allow_activation.notified().await;
                            Ok::<_, Infallible>(
                                Event::default().event("message").data(active.to_string()),
                            )
                        })
                        .chain(stream::once(async move {
                            Ok::<_, Infallible>(
                                Event::default().event("message").data(event.to_string()),
                            )
                        }))
                        .chain(stream::iter(finish))
                        .chain(stream::pending());

                        Sse::new(events).into_response()
                    }
                    method => panic!("unexpected MCP request: {method:?}"),
                }
            }
        })
        .delete(|| async { StatusCode::NO_CONTENT }),
    );
    let mcp_server = tokio::spawn(async move { axum::serve(listener, router).await });

    Ok(HttpEvents {
        url: apps_url,
        started: stream_started_rx,
        activate: allow_activation,
        task: mcp_server,
    })
}

#[test_case::test_case("codex_apps", false; "hosted")]
#[test_case::test_case("issues", false; "configured")]
#[test_case::test_case("issues", true; "wake_policy_changed_during_reconnect")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mcp_event_stream_waits_for_activation_forwards_events_and_cancels(
    server: &str,
    finish_before_reload: bool,
) -> Result<()> {
    let responses_server = responses::start_mock_server().await;
    let HttpEvents {
        url: apps_url,
        started: mut stream_started_rx,
        activate: allow_activation,
        task: mcp_server,
    } = start_http_events(
        server,
        if finish_before_reload {
            StreamEnd::Complete
        } else {
            StreamEnd::Pending
        },
        /*unavailable*/ 0,
    )
    .await?;
    let codex_home = TempDir::new()?;
    let config = MockResponsesConfig::new(&responses_server.uri());
    if server == "codex_apps" {
        config
            .with_root_config(&format!("chatgpt_base_url = \"{apps_url}\""))
            .enable_feature(Feature::Apps)
            .write(codex_home.path())?;
        write_chatgpt_auth(
            codex_home.path(),
            ChatGptAuthFixture::new("chatgpt-token")
                .account_id("account-123")
                .chatgpt_user_id("user-123")
                .chatgpt_account_id("account-123"),
            AuthCredentialsStoreMode::File,
        )?;
    } else {
        config
            .disable_feature(Feature::Apps)
            .with_extra_config(&format!(
                "[mcp_servers.issues]\nurl = \"{apps_url}/mcp\"\nevents = true"
            ))
            .write(codex_home.path())?;
    }
    let mut app_server = TestAppServer::builder()
        .with_codex_home(codex_home.path())
        .build_initialized()
        .await?;
    let ThreadStartResponse { thread, .. } = app_server
        .start_thread(ThreadStartParams::default())
        .await?;
    let start_params = json!({
        "threadId": thread.id,
        "server": server,
        "subscriptionId": "subscription-1",
        "name": "issue.updated",
        "arguments": { "project": "codex" },
        "_meta": { "source": "desktop" },
    });
    let start_request_id = app_server
        .send_raw_request("mcpServer/event/stream/start", Some(start_params.clone()))
        .await?;
    let stream_request = timeout(Duration::from_secs(5), stream_started_rx.recv())
        .await?
        .context("MCP event stream was not requested")?;

    assert_eq!(
        stream_request["params"],
        json!({
            "name": "issue.updated",
            "arguments": { "project": "codex" },
            "_meta": {
                "progressToken": stream_request["params"]["_meta"]["progressToken"],
                "source": "desktop",
            },
        })
    );
    let duplicate_request_id = app_server
        .send_raw_request("mcpServer/event/stream/start", Some(start_params))
        .await?;
    let duplicate_error = timeout(
        Duration::from_secs(5),
        app_server.read_stream_until_error_message(RequestId::Integer(duplicate_request_id)),
    )
    .await??;
    assert!(duplicate_error.error.message.contains("already exists"));
    assert!(
        timeout(
            Duration::from_millis(100),
            app_server.read_stream_until_response_message(RequestId::Integer(start_request_id)),
        )
        .await
        .is_err(),
        "subscription start must not complete before the active notification"
    );

    allow_activation.notify_one();
    let _: McpServerEventStreamStartResponse = timeout(
        Duration::from_secs(5),
        app_server.read_response(start_request_id),
    )
    .await??;
    let metadata = json!({
        "io.modelcontextprotocol/subscriptionId": stream_request["id"],
        "provider": "event-test-server",
    });
    let active: McpServerEventStreamNotification = timeout(
        Duration::from_secs(5),
        app_server.read_notification("mcpServer/event/stream/notification"),
    )
    .await??;
    assert_eq!(
        active,
        McpServerEventStreamNotification {
            subscription_id: "subscription-1".to_string(),
            notification: McpServerEventNotification {
                method: "notifications/events/active".to_string(),
                params: json!({ "_meta": metadata, "status": "active" }),
            },
        }
    );
    let event: McpServerEventStreamNotification = timeout(
        Duration::from_secs(5),
        app_server.read_notification("mcpServer/event/stream/notification"),
    )
    .await??;
    assert_eq!(
        event,
        McpServerEventStreamNotification {
            subscription_id: "subscription-1".to_string(),
            notification: McpServerEventNotification {
                method: "notifications/events/event".to_string(),
                params: json!({
                    "_meta": metadata,
                    "name": "issue.updated",
                    "data": { "issue": 42 },
                }),
            },
        }
    );

    app_server
        .assert_no_notification("turn/started", Duration::from_millis(100))
        .await?;
    if server == "issues" {
        // Both revoking events and enabling wake require a fresh subscription.
        let policy = if finish_before_reload {
            "events = true\nwake_on_event = true"
        } else {
            ""
        };
        MockResponsesConfig::new(&responses_server.uri())
            .disable_feature(Feature::Apps)
            .with_extra_config(&format!(
                "[mcp_servers.issues]\nurl = \"{apps_url}/mcp\"\n{policy}"
            ))
            .write(codex_home.path())?;
        let reload = app_server
            .send_raw_request("config/mcpServer/reload", /*params*/ None)
            .await?;
        let _: Value = timeout(Duration::from_secs(10), app_server.read_response(reload)).await??;
        let terminated: McpServerEventStreamNotification = timeout(
            Duration::from_secs(10),
            app_server.read_notification("mcpServer/event/stream/notification"),
        )
        .await??;
        assert_eq!(terminated.subscription_id, "subscription-1");
        assert_eq!(
            terminated.notification.method,
            "notifications/events/terminated"
        );
        assert!(
            stream_started_rx.try_recv().is_err(),
            "unexpected resubscription"
        );
    }

    let _: McpServerEventStreamStopResponse = app_server
        .request(|request_id| ClientRequest::McpServerEventStreamStop {
            request_id,
            params: McpServerEventStreamStopParams {
                subscription_id: "subscription-1".to_string(),
            },
        })
        .await?;

    timeout(Duration::from_secs(10), app_server.shutdown_gracefully()).await??;
    mcp_server.abort();
    let _ = mcp_server.await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mcp_event_stream_stdio_starts_and_steers_one_turn_only_when_opted_in() -> Result<()> {
    skip_if_remote!(Ok(()), "the stdio fixture runs on the local host");
    let (release, gate) = tokio::sync::oneshot::channel();
    let (model, _completions) = start_streaming_sse_server(vec![
        vec![StreamingSseChunk {
            gate: Some(gate),
            body: responses::sse(vec![responses::ev_completed("first")]),
        }],
        vec![StreamingSseChunk {
            gate: None,
            body: responses::sse(vec![responses::ev_completed("second")]),
        }],
    ])
    .await;
    let home = TempDir::new()?;
    let command = toml::Value::String(stdio_server_bin()?);
    MockResponsesConfig::new(model.uri())
        .disable_feature(Feature::EnableRequestCompression)
        .disable_feature(Feature::Apps)
        .with_extra_config(&format!(
            r#"
[mcp_servers.ordinary]
command = {command}
[mcp_servers.issues]
command = {command}
events = true
wake_on_event = true
"#
        ))
        .write(home.path())?;
    let mut app = TestAppServer::builder()
        .with_codex_home(home.path())
        .build_initialized()
        .await?;
    let thread = app.start_thread(ThreadStartParams::default()).await?.thread;
    let subscribe = |server: &str, name: &str| {
        json!({
            "threadId": thread.id,
            "server": server,
            "subscriptionId": name,
            "name": name,
            "arguments": {"project": "codex"},
        })
    };
    let wait = Duration::from_secs(10);
    for server in ["ordinary", "unknown"] {
        let id = app
            .send_raw_request(
                "mcpServer/event/stream/start",
                Some(subscribe(server, server)),
            )
            .await?;
        let error = timeout(
            wait,
            app.read_stream_until_error_message(RequestId::Integer(id)),
        )
        .await??;
        assert_eq!(error.error.code, -32600);
        assert!(
            error.error.message.contains("MCP events are not enabled"),
            "{error:?}"
        );
    }
    let names = ["issue.created", "issue.updated"];
    for name in names {
        let id = app
            .send_raw_request(
                "mcpServer/event/stream/start",
                Some(subscribe("issues", name)),
            )
            .await?;
        let _: McpServerEventStreamStartResponse = timeout(wait, app.read_response(id)).await??;
        // The heartbeat follows event submission. Keep the first response gated
        // until the second subscription has steered that same turn.
        // Raw forwarding includes early, unrelated and incomplete events.
        // The model requests below must contain only the valid event.
        for phase in ["event", "active", "event", "event", "event", "heartbeat"] {
            let update: McpServerEventStreamNotification = timeout(
                wait,
                app.read_notification("mcpServer/event/stream/notification"),
            )
            .await??;
            assert_eq!(update.subscription_id, name);
            assert_eq!(
                update.notification.method,
                format!("notifications/events/{phase}")
            );
        }
        timeout(wait, model.wait_for_request_count(/*count*/ 1)).await?;
    }
    assert!(release.send(()).is_ok());
    let started: Value = timeout(wait, app.read_notification("turn/started")).await??;
    let completed: Value = timeout(wait, app.read_notification("turn/completed")).await??;
    assert_eq!(started["turn"]["id"], completed["turn"]["id"]);
    let requests = model.requests().await;
    assert_eq!(requests.len(), 2);
    for (index, request) in requests.iter().enumerate() {
        let body: Value = serde_json::from_slice(request)?;
        let events = body["input"]
            .as_array()
            .context("model input")?
            .iter()
            .filter(|item| {
                item["type"] == "function_call_output"
                    && item["namespace"] == "mcp"
                    && item["name"] == "event"
            })
            .collect::<Vec<_>>();
        assert_eq!(events.len(), index + 1);
        let payload: Value =
            serde_json::from_str(events[index]["output"].as_str().context("event payload")?)?;
        assert_eq!(
            payload,
            json!({
                "server": "issues",
                "name": names[index],
                "eventId": "fixture-1",
                "data": {"issue": 42},
            })
        );
    }
    model.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn automatic_mcp_event_stream_follows_config_without_a_controller() -> Result<()> {
    skip_if_remote!(Ok(()), "the stdio fixture runs on the local host");
    let (model, _completions) = start_streaming_sse_server(
        ["first", "second"]
            .into_iter()
            .map(|id| {
                vec![StreamingSseChunk {
                    gate: None,
                    body: responses::sse(vec![responses::ev_completed(id)]),
                }]
            })
            .collect(),
    )
    .await;
    let home = TempDir::new()?;
    let command = toml::Value::String(stdio_server_bin()?);
    let configure = |enabled: bool, name: &str| {
        MockResponsesConfig::new(model.uri())
            .disable_feature(Feature::EnableRequestCompression)
            .disable_feature(Feature::Apps)
            .with_extra_config(&format!(
                r#"
[mcp_servers.chat]
command = {command}
enabled_tools = []
events = true
wake_on_event = true
[[mcp_servers.chat.subscriptions]]
name = "{name}"
enabled = {enabled}
arguments = {{ inbox = "private-filter" }}
[[mcp_servers.chat.subscriptions]]
name = "always-paused"
enabled = false
"#
            ))
            .write(home.path())
    };
    configure(/*enabled*/ true, "message.created")?;
    let mut app = TestAppServer::builder()
        .with_codex_home(home.path())
        .build_initialized()
        .await?;
    // A helper that inherits the same MCP configuration must not compete
    // with the user's thread for a single-consumer inbox.
    app.start_thread(ThreadStartParams {
        thread_source: Some(ThreadSource::Subagent),
        ..Default::default()
    })
    .await?;
    app.assert_no_notification("turn/started", Duration::from_millis(200))
        .await?;
    let thread = app.start_thread(ThreadStartParams::default()).await?.thread;
    let wait = Duration::from_secs(10);
    for (index, name) in ["message.created", "resumed"].into_iter().enumerate() {
        if index == 1 {
            for enabled in [false, true] {
                configure(enabled, name)?;
                let reload = app
                    .send_raw_request("config/mcpServer/reload", /*params*/ None)
                    .await?;
                let _: Value = timeout(wait, app.read_response(reload)).await??;
                if !enabled {
                    app.assert_no_notification("turn/started", Duration::from_millis(200))
                        .await?;
                }
            }
        }
        let started: Value = timeout(wait, app.read_notification("turn/started")).await??;
        assert_eq!(started["threadId"], thread.id);
        let _: Value = timeout(wait, app.read_notification("turn/completed")).await??;
        let requests = model.requests().await;
        assert_eq!(requests.len(), index + 1);
        let body: Value = serde_json::from_slice(&requests[index])?;
        assert!(!body["input"].to_string().contains("private-filter"));
        let output = body["input"]
            .as_array()
            .context("inputs")?
            .iter()
            .rev()
            .find(|item| item["namespace"] == "mcp" && item["name"] == "event")
            .context("missing automatic MCP input")?;
        let payload: Value = serde_json::from_str(output["output"].as_str().context("event")?)?;
        assert_eq!(
            payload,
            json!({"server":"chat", "name":name, "eventId":"fixture-1", "data":{"issue":42}})
        );
    }
    // A separate gateway can provide tools while this connection only delivers events.
    let status = app
        .send_raw_request(
            "mcpServerStatus/list",
            Some(json!({"threadId": thread.id, "serverName": "chat"})),
        )
        .await?;
    let inventory: ListMcpServerStatusResponse = timeout(wait, app.read_response(status)).await??;
    assert_eq!(inventory.data.len(), 1);
    assert_eq!(inventory.data[0].name, "chat");
    assert!(inventory.data[0].tools.is_empty());
    timeout(wait, app.shutdown_gracefully()).await??;
    model.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn automatic_mcp_event_stream_retries_only_while_waking_is_enabled() -> Result<()> {
    let mut http = start_http_events("chat", StreamEnd::Complete, /*unavailable*/ 0).await?;
    let model = responses::start_mock_server().await;
    let home = TempDir::new()?;
    let configure = |wake: bool| {
        MockResponsesConfig::new(&model.uri())
            .disable_feature(Feature::Apps)
            .with_extra_config(&format!(
                r#"
[mcp_servers.chat]
url = "{}/mcp"
events = true
wake_on_event = {wake}
[[mcp_servers.chat.subscriptions]]
name = "message.created"
arguments = {{ inbox = "code" }}
"#,
                http.url
            ))
            .write(home.path())
    };
    configure(/*wake*/ false)?;
    let mut app = TestAppServer::builder()
        .with_codex_home(home.path())
        .build_initialized()
        .await?;
    app.start_thread(ThreadStartParams::default()).await?;
    assert!(
        timeout(Duration::from_millis(200), http.started.recv())
            .await
            .is_err(),
        "an entry alone must not grant wake permission"
    );
    let wait = Duration::from_secs(10);
    for wake in [true, false] {
        configure(wake)?;
        let reload = app
            .send_raw_request("config/mcpServer/reload", /*params*/ None)
            .await?;
        let _: Value = timeout(wait, app.read_response(reload)).await??;
        if wake {
            for attempt in 0..2 {
                let request = timeout(wait, http.started.recv())
                    .await?
                    .context("expected a new subscription request")?;
                assert_eq!(request["params"]["name"], "message.created");
                assert_eq!(request["params"]["arguments"], json!({"inbox":"code"}));
                if attempt == 0 {
                    // The fixture activates, sends an unrelated event and ends
                    // this request. Revoke access during the next activation.
                    http.activate.notify_one();
                }
            }
        }
    }
    http.activate.notify_one();
    assert!(
        timeout(Duration::from_millis(2300), http.started.recv())
            .await
            .is_err(),
        "disabled automatic streams must not reconnect"
    );
    app.assert_no_notification("turn/started", Duration::from_millis(100))
        .await?;
    timeout(wait, app.shutdown_gracefully()).await??;
    http.task.abort();
    let _ = http.task.await;
    Ok(())
}

#[test_case::test_case(StreamEnd::TerminateBeforeActivation; "before activation")]
#[test_case::test_case(StreamEnd::TerminateAfterActivation; "after activation")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn automatic_mcp_event_stream_recovers_startup_and_honors_termination(
    end: StreamEnd,
) -> Result<()> {
    // Reject the initial handshake and both HTTP retries. An idle thread must
    // initiate a fresh startup without waiting for a user turn or config reload.
    let mut http = start_http_events("chat", end, /*unavailable*/ 3).await?;
    let model = responses::start_mock_server().await;
    let home = TempDir::new()?;
    MockResponsesConfig::new(&model.uri())
        .disable_feature(Feature::Apps)
        .with_extra_config(&format!(
            r#"
[mcp_servers.chat]
url = "{}/mcp"
events = true
wake_on_event = true
[[mcp_servers.chat.subscriptions]]
name = "issue.updated"
"#,
            http.url
        ))
        .write(home.path())?;
    let mut app = TestAppServer::builder()
        .with_codex_home(home.path())
        .build_initialized()
        .await?;
    app.start_thread(ThreadStartParams::default()).await?;
    let wait = Duration::from_secs(15);
    let request = timeout(wait, http.started.recv())
        .await?
        .context("expected automatic subscription after HTTP startup recovered")?;
    assert_eq!(request["params"]["name"], "issue.updated");
    http.activate.notify_one();
    assert!(
        timeout(Duration::from_millis(2300), http.started.recv())
            .await
            .is_err(),
        "a server-terminated subscription must stay stopped"
    );
    app.assert_no_notification("turn/started", Duration::from_millis(100))
        .await?;
    timeout(wait, app.shutdown_gracefully()).await??;
    http.task.abort();
    let _ = http.task.await;
    Ok(())
}
