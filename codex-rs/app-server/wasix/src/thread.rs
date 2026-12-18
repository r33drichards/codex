//! One authenticated WebSocket owns at most one open thread.
use crate::millis;
use crate::storage::{Snapshot, Store};
use anyhow::{Context, Result, ensure};
use codex_core::{CodexThread, ModelClient, StagedTurn};
use codex_hooks::lifecycle::HookEventName;
use codex_hooks::{HistoryHook, Hook, HookResult, Hooks};
use codex_protocol::ThreadId;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

/// Operator instructions from deployment configuration, injected into every
/// turn. Bounded so a misconfiguration cannot crowd out the context.
pub(crate) fn operator_instructions() -> Option<String> {
    std::env::var("CODEX_OPERATOR_INSTRUCTIONS")
        .ok()
        .filter(|text| !text.trim().is_empty() && text.len() <= 8192)
}

pub struct Thread {
    pub core: CodexThread,
    store: Option<Store>,
    revision: usize,
    code_mode: Option<Arc<Value>>,
    active_code_mode: Mutex<Option<Arc<CodeModeState>>>,
}

// One handle per parent turn. Only the adapter's explicit JSON snapshot
// crosses turn boundaries.
#[derive(Default)]
pub(crate) struct CodeModeState {
    prior: Option<Arc<Value>>,
    pending: Mutex<Option<Value>>,
}

impl CodeModeState {
    pub(crate) fn snapshot(&self) -> Option<Value> {
        self.prior.as_deref().cloned()
    }

    pub(crate) fn stage(&self, snapshot: Value) {
        *self.pending.lock().unwrap_or_else(|err| err.into_inner()) = Some(snapshot);
    }

    fn changed(&self) -> Option<Arc<Value>> {
        let value = self
            .pending
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .take()?;
        let unchanged = match self.prior.as_deref() {
            Some(previous) => previous == &value,
            // An upstream session starts with an empty JSON object.
            None => value.as_object().is_some_and(|map| map.is_empty()),
        };
        (!unchanged).then(|| Arc::new(value))
    }
}

// Only server code can register handlers. This diagnostic handler prints
// constant event names, never IDs, prompts, arguments, model output or paths.
pub fn configured_hooks(trace: bool) -> Hooks {
    let mut hooks = Hooks::default();
    if trace {
        for event in [
            HookEventName::SessionStart,
            HookEventName::UserPromptSubmit,
            HookEventName::PreToolUse,
            HookEventName::PostToolUse,
            HookEventName::Stop,
            HookEventName::Interrupt,
            HookEventName::SessionEnd,
        ] {
            hooks.lifecycle.register(
                event,
                Arc::new(move |_| {
                    Box::pin(async move {
                        println!("hook {event:?}");
                        HookResult::Success
                    })
                }),
            );
        }
        hooks.after_agent.push(Hook {
            name: "trace".into(),
            func: Arc::new(|_| {
                Box::pin(async {
                    println!("hook AfterAgent");
                    HookResult::Success
                })
            }),
        });
    }
    hooks
}

impl Thread {
    pub(crate) fn begin_code_mode(&self) -> Arc<CodeModeState> {
        let state = Arc::new(CodeModeState {
            prior: self.code_mode.clone(),
            ..CodeModeState::default()
        });
        // Replacing this handle discards any interrupted turn. A detached
        // observer can only stage data on its own abandoned handle.
        *self
            .active_code_mode
            .lock()
            .unwrap_or_else(|err| err.into_inner()) = Some(state.clone());
        state
    }

    pub fn is_durable(&self) -> bool {
        self.store.is_some()
    }

    pub fn check_writable(&self) -> Result<()> {
        if let Some(store) = &self.store {
            store.check_writable(self.core.id, self.revision, self.core.history_len())?;
        }
        Ok(())
    }

    pub async fn open(
        resume: bool,
        params: &Value,
        storage: Option<&Store>,
        model: &str,
        hooks: Hooks,
    ) -> Result<(Self, Value)> {
        let (id, store, mut snapshot) = if resume {
            let store = storage.context("persistence disabled")?;
            // Never take a rollout path, model configuration or replacement history from a client.
            let fields = params.as_object().context("missing parameters")?;
            ensure!(
                fields
                    .keys()
                    .all(|k| matches!(k.as_str(), "threadId" | "excludeTurns")),
                "unsupported resume override"
            );
            ensure!(
                params["excludeTurns"].is_null() || params["excludeTurns"].is_boolean(),
                "invalid excludeTurns"
            );
            let raw = params["threadId"].as_str().context("missing thread ID")?;
            let id = ThreadId::from_string(raw)?;
            ensure!(id.to_string() == raw, "noncanonical ID");
            let reader = store.clone();
            let snapshot = tokio::task::spawn_blocking(move || reader.load(id)).await??;
            (id, Some(store), snapshot)
        } else {
            let id = ThreadId::new();
            ensure!(
                params["ephemeral"].is_null() || params["ephemeral"].is_boolean(),
                "invalid ephemeral"
            );
            let store = storage.filter(|_| params["ephemeral"] != true);
            if let Some(store) = store {
                store.create(id)?;
            }
            (id, store, Snapshot::default())
        };
        hooks.lifecycle.session(id, model).start(resume).await?;
        let now = millis() / 1000;
        let created = snapshot.created_at.unwrap_or(now);
        let updated = snapshot
            .turns
            .last()
            .and_then(|t| t["completedAt"].as_u64())
            .unwrap_or(created);
        let preview: String = snapshot
            .turns
            .first()
            .and_then(|t| t["items"][0]["content"][0]["text"].as_str())
            .unwrap_or_default()
            .chars()
            .take(120)
            .collect();
        if params["excludeTurns"] == true {
            snapshot.turns.clear();
        }
        let reply = json!({
            "thread": {
                "id":id, "sessionId":id, "ephemeral":store.is_none(), "preview":preview,
                "projectId":null, "modelProvider":"openai", "createdAt":created, "updatedAt":updated,
                "status":{"type":"idle"}, "cwd":"/", "cliVersion":"0.1.0", "source":"appServer",
                "turns":snapshot.turns
            },
            "model":model, "modelProvider":"openai", "cwd":"/", "approvalPolicy":"never",
            "approvalsReviewer":"user", "sandbox":{"type":"readOnly"}
        });
        let mut core = CodexThread::new(id, snapshot.history, hooks);
        core.set_operator_instructions(operator_instructions());
        Ok((
            Self {
                core,
                store: store.cloned(),
                revision: snapshot.revision,
                code_mode: snapshot.code_mode.map(Arc::new),
                active_code_mode: Mutex::default(),
            },
            reply,
        ))
    }

    pub async fn compact(&mut self, model: &ModelClient, completed: &mut Value) -> Result<()> {
        self.check_writable()?;
        let id = self.core.id;
        let revision = self.revision;
        let store = self.store.as_ref();
        self.core
            .compact(model, |items| {
                completed["completedAt"] = json!(millis() / 1000);
                completed["status"] = json!("completed");
                if let Some(store) = store {
                    store.append(id, revision, items, completed)?;
                }
                Ok(())
            })
            .await?;
        self.revision += 1;
        Ok(())
    }

    pub async fn commit(&mut self, mut staged: StagedTurn, completed: &Value) -> Result<()> {
        let next = self
            .active_code_mode
            .get_mut()
            .unwrap_or_else(|err| err.into_inner())
            .take()
            .and_then(|state| state.changed());
        if let Some(store) = &self.store {
            let snapshot = next.clone();
            let store = store.clone();
            let revision = self.revision;
            let offset = self.core.history_len();
            // Preserve validated multimodal input in the public transcript.
            // Host-originated events may deliberately omit the user item.
            let content = staged.public_input.take().unwrap_or_else(|| {
                staged
                    .input_messages()
                    .iter()
                    .map(|text| json!({"type":"text","text":text,"text_elements":[]}))
                    .collect()
            });
            let mut turn = completed.clone();
            if !content.is_empty() {
                let user = json!({"id":format!("user-{}", turn["id"].as_str().context("missing turn ID")?),
                    "type":"userMessage","clientId":null,"content":content});
                turn["items"]
                    .as_array_mut()
                    .context("missing items")?
                    .insert(0, user);
            }
            staged.hooks.history.push(HistoryHook {
                name: "wasmer-volume".into(),
                func: Arc::new(move |payload, history| {
                    let result = history
                        .get(offset..)
                        .context("invalid history offset")
                        .and_then(|items| {
                            store.append_with_state(
                                payload.session_id,
                                revision,
                                items,
                                &turn,
                                snapshot.as_deref(),
                            )
                        });
                    Box::pin(async move {
                        match result {
                            Ok(()) => HookResult::Success,
                            Err(error) => HookResult::FailedAbort(error.into()),
                        }
                    })
                }),
            });
        } else if let Some(snapshot) = next.as_deref() {
            // Apply the same round-trip check to ephemeral threads.
            crate::storage::encode_snapshot(snapshot)?;
        }
        self.core.commit(staged).await?;
        if let Some(next) = next {
            self.code_mode = Some(next);
        }
        self.revision += 1;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_changed_snapshots_from_the_active_turn_are_staged() {
        let mut thread = Thread {
            core: CodexThread::new(ThreadId::new(), vec![], Hooks::default()),
            store: None,
            revision: 0,
            code_mode: None,
            active_code_mode: Mutex::default(),
        };
        let aborted = thread.begin_code_mode();
        aborted.stage(json!({"lost":true}));
        let current = thread.begin_code_mode();
        assert_eq!(current.snapshot(), None);
        current.stage(json!({}));
        assert!(current.changed().is_none());
        current.stage(json!({"counter":1}));
        current.stage(json!({"counter":2}));
        aborted.stage(json!({"lost":"late"}));
        let state = thread
            .active_code_mode
            .get_mut()
            .expect("active turn lock")
            .take()
            .expect("active turn");
        thread.code_mode = state.changed();
        let next = thread.begin_code_mode();
        assert_eq!(next.snapshot(), Some(json!({"counter":2})));
        next.stage(json!({"counter":2}));
        assert!(next.changed().is_none());
        next.stage(json!({}));
        assert_eq!(next.changed().as_deref(), Some(&json!({})));
    }
}
