use std::sync::Arc;
use std::sync::Mutex;

use codex_hooks::HistoryHook;
use codex_hooks::Hook;
use codex_hooks::HookPayload;
use codex_hooks::HookResult;
use codex_hooks::Hooks;
use codex_hooks::after_agent_payload;
use codex_hooks::lifecycle::HookEventName;
use codex_hooks::lifecycle::Lifecycle;
use codex_protocol::ThreadId;
use codex_protocol::models::ResponseInputItem;
use codex_protocol::models::ResponseItem;
use codex_protocol::models::input_text;
use serde_json::Value;
use serde_json::json;

fn payload() -> HookPayload {
    after_agent_payload(
        ThreadId::from_u128(42),
        "turn-2",
        vec!["hello".into()],
        "hi".into(),
    )
}

#[test]
fn payload_matches_native_after_agent_wire_shape() {
    let payload = payload();
    let actual = serde_json::to_value(&payload).unwrap();
    let id = ThreadId::from_u128(42).to_string();
    assert_eq!(
        actual,
        json!({
            "session_id": id,
            "cwd": "/",
            "triggered_at": payload.triggered_at.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            "hook_event": {
                "event_type": "after_agent",
                "thread_id": id,
                "turn_id": "turn-2",
                "input_messages": ["hello"],
                "last_assistant_message": "hi",
            }
        })
    );
}

#[tokio::test]
async fn abort_prevents_subsequent_handlers_and_history_callback() {
    let hooks = Hooks {
        after_agent: vec![
            Hook {
                name: "reject".into(),
                func: Arc::new(|_| Box::pin(async { HookResult::FailedAbort("veto".into()) })),
            },
            Hook {
                name: "unreachable".into(),
                func: Arc::new(|_| panic!("dispatch continued after veto")),
            },
        ],
        history: vec![HistoryHook {
            name: "history".into(),
            func: Arc::new(|_, _| panic!("rejected turn reached history callback")),
        }],
        ..Hooks::default()
    };
    let responses = hooks.dispatch_with_history(payload(), &[]).await;
    assert_eq!(responses.len(), 1);
    assert_eq!(responses[0].hook_name, "reject");
    assert!(responses[0].result.should_abort_operation());
}

#[tokio::test]
async fn history_is_borrowed_last_and_can_veto_the_commit() {
    let history: Vec<ResponseItem> = ["earlier turn", "hello"]
        .into_iter()
        .map(|text| {
            ResponseInputItem::Message {
                role: "user".into(),
                content: vec![input_text(text)],
                phase: None,
            }
            .into()
        })
        .collect();
    let original_address = history.as_ptr() as usize;
    let hooks = Hooks {
        after_agent: vec![Hook {
            name: "notify".into(),
            func: Arc::new(|_| Box::pin(async { HookResult::FailedContinue("warning".into()) })),
        }],
        history: vec![
            HistoryHook {
                name: "history".into(),
                func: Arc::new(move |payload, items| {
                    Box::pin(async move {
                        tokio::task::yield_now().await;
                        assert_eq!(payload.session_id, ThreadId::from_u128(42));
                        assert_eq!(items.len(), 2);
                        assert_eq!(items.as_ptr() as usize, original_address);
                        HookResult::FailedAbort("commit failed".into())
                    })
                }),
            },
            HistoryHook {
                name: "storage".into(),
                func: Arc::new(|_, _| panic!("rejected history reached storage")),
            },
        ],
        ..Hooks::default()
    };
    let responses = hooks.dispatch(payload()).await;
    assert_eq!(responses.len(), 1);
    assert!(!responses[0].result.should_abort_operation());
    let responses = hooks.dispatch_with_history(payload(), &history).await;
    assert_eq!(responses.len(), 2);
    assert_eq!(responses[0].hook_name, "notify");
    assert_eq!(responses[1].hook_name, "history");
    assert!(responses[1].result.should_abort_operation());
}

#[tokio::test]
async fn lifecycle_dispatches_native_event_names_and_scoped_inputs() {
    use HookEventName::Interrupt;
    use HookEventName::PostToolUse;
    use HookEventName::PreToolUse;
    use HookEventName::SessionEnd;
    use HookEventName::SessionStart;
    use HookEventName::Stop;
    use HookEventName::UserPromptSubmit;

    let mut hooks = Lifecycle::default();
    let received = Arc::new(Mutex::new(Vec::new()));
    for event in [
        SessionStart,
        UserPromptSubmit,
        PreToolUse,
        PostToolUse,
        Stop,
        Interrupt,
        SessionEnd,
    ] {
        let received = Arc::clone(&received);
        hooks.register(
            event,
            Arc::new(move |input| {
                received.lock().unwrap().push((event, input.clone()));
                Box::pin(async { HookResult::Success })
            }),
        );
    }
    let thread = ThreadId::from_u128(42);
    let session = hooks.session(thread, "test-model");
    let args = json!({"query": "hello"});
    let result = json!({"content": [{"type":"text", "text":"hi"}]});
    session.start(false).await.unwrap();
    session
        .user_prompt_submit("1", &["first".into(), "second".into()])
        .await
        .unwrap();
    session
        .pre_tool_use("1", "call-1", "lookup", &args)
        .await
        .unwrap();
    session
        .post_tool_use("1", "call-1", "lookup", &args, &result)
        .await
        .unwrap();
    session.stop("1", "answer").await.unwrap();
    session.end().await.unwrap();
    session.start(true).await.unwrap();
    session.interrupt("2").await.unwrap();

    let expected = |name: &str, fields: Value| {
        let mut payload = json!({
            "hook_event_name": name,
            "session_id": thread.to_string(),
            "transcript_path": null,
            "cwd": "/",
        });
        if name != "SessionEnd" {
            payload["model"] = json!("test-model");
            payload["permission_mode"] = json!("dontAsk");
        }
        payload
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        payload
    };
    let call = json!({
        "turn_id": "1",
        "tool_name": "lookup",
        "tool_use_id": "call-1",
        "tool_input": args,
        "tool_target_is_remote": true,
    });
    let mut completed = call.clone();
    completed["tool_response"] = result;
    assert_eq!(
        *received.lock().unwrap(),
        vec![
            (
                SessionStart,
                expected("SessionStart", json!({"source": "startup"}))
            ),
            (
                UserPromptSubmit,
                expected(
                    "UserPromptSubmit",
                    json!({"turn_id":"1", "prompt":"first\nsecond"})
                )
            ),
            (PreToolUse, expected("PreToolUse", call)),
            (PostToolUse, expected("PostToolUse", completed)),
            (
                Stop,
                expected(
                    "Stop",
                    json!({"turn_id":"1", "stop_hook_active":false, "last_assistant_message":"answer"})
                )
            ),
            (
                SessionEnd,
                expected("SessionEnd", json!({"reason":"other"}))
            ),
            (
                SessionStart,
                expected("SessionStart", json!({"source":"resume"}))
            ),
            (Interrupt, expected("Interrupt", json!({"turn_id":"2"}))),
        ]
    );
}

#[tokio::test]
async fn lifecycle_continues_on_warning_then_stops_at_the_first_veto() {
    let mut hooks = Lifecycle::default();
    let event = HookEventName::PreToolUse;
    hooks.register(
        event,
        Arc::new(|_| Box::pin(async { HookResult::FailedContinue("nonblocking".into()) })),
    );
    let id = ThreadId::from_u128(42);
    let args = json!({"private":"sensitive argument"});
    hooks
        .session(id, "test-model")
        .pre_tool_use("1", "call-1", "lookup", &args)
        .await
        .unwrap();
    hooks.register(
        event,
        Arc::new(|_| Box::pin(async { HookResult::FailedAbort("sensitive failure".into()) })),
    );
    hooks.register(event, Arc::new(|_| panic!("a handler ran after the veto")));
    let session = hooks.session(id, "test-model");
    let error = session
        .pre_tool_use("1", "call-2", "lookup", &args)
        .await
        .unwrap_err();
    // The caller can identify the event without disclosing tool or handler data.
    assert_eq!(error.to_string(), "PreToolUse hook aborted");
    session.stop("1", "done").await.unwrap();
}
