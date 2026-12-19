//! Open thread state and atomic commit of a completed model turn.
use crate::millis;
use crate::reasoning::Effort;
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

pub(crate) fn requested_effort(params: &Value) -> Result<Option<Effort>> {
    let config = &params["config"];
    ensure!(
        config.is_null() || config.is_object(),
        "invalid thread config"
    );
    let native = Effort::parse(&config["model_reasoning_effort"])?;
    let direct = Effort::parse(&params["reasoningEffort"])?;
    ensure!(
        native.is_none() || direct.is_none() || native == direct,
        "conflicting reasoning efforts"
    );
    Ok(native.or(direct))
}

pub struct Thread {
    pub core: CodexThread,
    pub(crate) opened_at: u64,
    pub(crate) effort: Option<Effort>,
    /// Per-thread model override (Muse, settings v2); `None` selects
    /// the deployment default in `default_model`.
    pub(crate) model: Option<String>,
    pub(crate) default_model: String,
    pub(crate) settings_generation: u64,
    pub(crate) pending_generation: u64,
    pub(crate) children: crate::agents::Parked,
    pub(crate) store: Option<Store>,
    pub(crate) revision: usize,
    code_mode: Option<Arc<Value>>,
    restored_code_mode: Option<Arc<Value>>,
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
    pub(crate) fn effective_model(&self) -> &str {
        self.model.as_deref().unwrap_or(&self.default_model)
    }

    /// Apply a settings patch in memory: present fields replace the
    /// current selection, explicit resets resolve to configured
    /// defaults, omitted fields are unchanged.
    pub(crate) fn apply_patch(&mut self, patch: &crate::settings::Patch) -> Result<()> {
        match &patch.model {
            None => {}
            Some(None) => self.model = None,
            Some(Some(model)) => self.model = Some(model.clone()),
        }
        match patch.effort {
            None => {}
            Some(None) => self.effort = Effort::configured()?,
            Some(Some(effort)) => self.effort = Some(effort),
        }
        Ok(())
    }

    pub(crate) fn store(&self) -> Option<&Store> {
        self.store.as_ref()
    }

    pub(crate) fn revision(&self) -> usize {
        self.revision
    }

    /// Only the recovery worker supplies a pending snapshot. Keep it separate
    /// from committed state until the resumed turn publishes its revision.
    pub(crate) fn restore_code_mode(&mut self, value: Value) -> Result<()> {
        crate::storage::encode_snapshot(&value)?;
        self.restored_code_mode = Some(Arc::new(value));
        Ok(())
    }

    pub(crate) fn begin_code_mode(&self) -> Arc<CodeModeState> {
        let state = Arc::new(CodeModeState {
            prior: self
                .restored_code_mode
                .clone()
                .or_else(|| self.code_mode.clone()),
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
        provider: &crate::model::Provider,
        hooks: Hooks,
    ) -> Result<(Self, Value)> {
        let model = provider.model.as_str();
        let available = provider.available_models();
        let default_effort = Effort::configured()?;
        let approval = if std::env::var("CODEX_MCP_APPROVALS").as_deref() == Ok("1") {
            "on-request"
        } else {
            "never"
        };
        let (id, store, mut snapshot) = if resume {
            let store = storage.context("persistence disabled")?;
            // Never take a rollout path, model configuration or replacement history from a client.
            let fields = params.as_object().context("missing parameters")?;
            ensure!(
                fields.iter().all(|(k, v)| v.is_null()
                    || matches!(k.as_str(), "threadId" | "excludeTurns")
                    || match k.as_str() {
                        // Muse: an available model is accepted but
                        // ignored on resume; the committed selection plus
                        // pending overlay stays the source of truth.
                        // Unknown models are rejected.
                        "model" => v
                            .as_str()
                            .is_some_and(|m| available.iter().any(|a| a == m)),
                        "modelProvider" => v == "openai",
                        "cwd" => v == "/",
                        "approvalPolicy" => v == approval,
                        "approvalsReviewer" => v == "user",
                        "sandbox" => v == "read-only",
                        "config" => v.as_object().is_some_and(|m| m.is_empty()),
                        _ => false,
                    }),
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
            ensure!(!snapshot.archived, "thread archived");
            (id, Some(store), snapshot)
        } else {
            let id = ThreadId::new();
            let effort = requested_effort(params)?.or(default_effort);
            // Muse: thread/start may select an available model; it is
            // stored in the header so empty durable threads keep it.
            let selected = match &params["model"] {
                Value::Null => None,
                value => {
                    let selected = value.as_str().context("model must be a string")?;
                    ensure!(
                        available.iter().any(|a| a == selected),
                        "model not available"
                    );
                    Some(selected.to_owned())
                }
            };
            ensure!(
                params["ephemeral"].is_null() || params["ephemeral"].is_boolean(),
                "invalid ephemeral"
            );
            let store = storage.filter(|_| params["ephemeral"] != true);
            if let Some(store) = store {
                store.create_with_settings(id, effort, selected.clone())?;
            }
            (
                id,
                store,
                Snapshot {
                    created_at: Some(millis() / 1000),
                    effort,
                    model: selected,
                    ..Snapshot::default()
                },
            )
        };
        let mut effort = snapshot.effort.or(default_effort);
        let mut selected_model = snapshot.model.clone();
        let mut pending_generation = snapshot.settings_generation;
        if resume
            && let Some(store) = store
            && let Some((generation, pending)) =
                store.pending_settings(id, snapshot.settings_generation)?
        {
            match pending.model {
                None => {}
                Some(None) => selected_model = None,
                Some(Some(selected)) => selected_model = Some(selected),
            }
            match pending.effort {
                None => {}
                Some(None) => effort = default_effort,
                Some(Some(selected)) => effort = Some(selected),
            }
            pending_generation = generation;
        }
        let effective_model = selected_model.as_deref().unwrap_or(model).to_owned();
        hooks
            .lifecycle
            .session(id, &effective_model)
            .start(resume)
            .await?;
        let mut metadata = crate::management::metadata(id, &snapshot, store.is_none());
        let mut heads = crate::history::heads(id, &snapshot);
        metadata["model"] = json!(effective_model);
        if params["excludeTurns"] != true {
            metadata["turns"] = Value::Array(std::mem::take(&mut snapshot.turns));
        }
        let mut reply = json!({
            "thread":metadata,
            "model":effective_model, "modelProvider":"openai", "cwd":"/", "approvalPolicy":approval,
            "approvalsReviewer":"user", "sandbox":{"type":"readOnly"}
        });
        if resume {
            reply["turnsBackwardsCursor"] = heads["turnsBackwardsCursor"].take();
            reply["itemsBackwardsCursor"] = heads["itemsBackwardsCursor"].take();
            reply["itemsRevision"] = heads["itemsRevision"].take();
        }
        if let Some(effort) = effort {
            reply["reasoningEffort"] = json!(effort);
        }
        let mut core = CodexThread::new(id, snapshot.history, hooks);
        core.set_operator_instructions(crate::plugin_hooks::instructions());
        Ok((
            Self {
                core,
                opened_at: snapshot.created_at.unwrap_or_else(|| millis() / 1000),
                effort,
                model: selected_model,
                default_model: model.to_owned(),
                settings_generation: snapshot.settings_generation,
                pending_generation,
                children: Default::default(),
                store: store.cloned(),
                revision: snapshot.revision,
                code_mode: snapshot.code_mode.map(Arc::new),
                restored_code_mode: None,
                active_code_mode: Mutex::default(),
            },
            reply,
        ))
    }

    pub fn child(
        id: ThreadId,
        store: Option<Store>,
        snapshot: Snapshot,
        default_model: &str,
        hooks: Hooks,
    ) -> Self {
        let mut thread = Self {
            opened_at: millis() / 1000,
            core: CodexThread::new(id, vec![], hooks),
            effort: None,
            model: None,
            default_model: default_model.to_owned(),
            settings_generation: 0,
            pending_generation: 0,
            restored_code_mode: None,
            store,
            revision: 0,
            code_mode: None,
            active_code_mode: Mutex::default(),
            children: Default::default(),
        };
        thread.restore(snapshot);
        thread
    }

    pub fn restore(&mut self, s: Snapshot) {
        self.children = Default::default();
        self.core = CodexThread::new(self.core.id, s.history, self.core.hooks.clone());
        self.core
            .set_operator_instructions(crate::plugin_hooks::instructions());
        self.effort = s.effort.or_else(|| Effort::configured().ok().flatten());
        self.model = s.model;
        self.settings_generation = s.settings_generation;
        self.pending_generation = s.settings_generation;
        if let Some(store) = &self.store
            && let Ok(Some((generation, pending))) =
                store.pending_settings(self.core.id, s.settings_generation)
            && self.apply_patch(&pending).is_ok()
        {
            self.pending_generation = generation;
        }
        self.restored_code_mode = None;
        self.revision = s.revision;
        self.code_mode = s.code_mode.map(Arc::new);
        self.active_code_mode = Mutex::default();
    }

    /// Pick up a pending-settings overlay published while this thread
    /// was loaded (idle update from another connection). Explicit
    /// turn/start model/effort still wins at admission in main.
    pub(crate) fn refresh_pending_settings(&mut self) {
        if let Some(store) = &self.store
            && let Ok(Some((generation, pending))) =
                store.pending_settings(self.core.id, self.settings_generation)
            && generation > self.pending_generation
            && self.apply_patch(&pending).is_ok()
        {
            self.pending_generation = generation;
        }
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
            .and_then(|state| state.changed())
            // No newer snapshot is needed if the resumed turn already has
            // every tool result and only finishes its assistant response.
            .or(self.restored_code_mode.take());
        if let Some(store) = &self.store {
            let snapshot = next.clone();
            let store = store.clone();
            let effort = self.effort;
            // Muse: commit the effective model explicitly (a reset
            // therefore records the configured default string).
            let model = Some(self.effective_model().to_owned())
                .filter(|model| !model.is_empty());
            let settings_generation = self.pending_generation;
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
                            store.append_with_settings(
                                payload.session_id,
                                revision,
                                items,
                                &turn,
                                snapshot.as_deref(),
                                effort,
                                settings_generation,
                                model.clone(),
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
        self.settings_generation = self.pending_generation;
        // A settings update that arrived mid-turn stays pending for the
        // next turn; surface it as the thread default now.
        if let Some(store) = &self.store
            && let Ok(Some((generation, pending))) =
                store.pending_settings(self.core.id, self.settings_generation)
            && self.apply_patch(&pending).is_ok()
        {
            self.pending_generation = generation;
        }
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
    fn thread_effort_accepts_native_config_and_rejects_ambiguous_settings() -> Result<()> {
        assert_eq!(requested_effort(&json!({}))?, None);
        assert_eq!(
            requested_effort(&json!({"config":{"model_reasoning_effort":"persistent"}}))?,
            Some(Effort::Persistent)
        );
        assert_eq!(
            requested_effort(&json!({"reasoningEffort":"high"}))?,
            Some(Effort::High)
        );
        for invalid in [
            json!({"reasoningEffort":"disabled"}),
            json!({"config":{"model_reasoning_effort":3}}),
            json!({"config":{"model_reasoning_effort":"high"},"reasoningEffort":"low"}),
        ] {
            assert!(requested_effort(&invalid).is_err());
        }
        Ok(())
    }

    #[test]
    fn only_changed_snapshots_from_the_active_turn_are_staged() {
        let mut thread = Thread {
            children: Default::default(),
            opened_at: millis() / 1000,
            core: CodexThread::new(ThreadId::new(), vec![], Hooks::default()),
            effort: None,
            model: None,
            default_model: "m".into(),
            settings_generation: 0,
            pending_generation: 0,
            store: None,
            revision: 0,
            code_mode: None,
            restored_code_mode: None,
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

    #[test]
    fn apply_patch_resets_fields_independently() -> Result<()> {
        let mut thread = Thread::child(
            ThreadId::new(),
            None,
            Snapshot {
                effort: Some(Effort::High),
                model: Some("other".into()),
                ..Snapshot::default()
            },
            "m",
            Hooks::default(),
        );
        assert_eq!(thread.effective_model(), "other");
        // Model reset leaves effort; effort reset leaves model.
        thread.apply_patch(&crate::settings::Patch {
            model: Some(None),
            effort: None,
        })?;
        assert_eq!(thread.effective_model(), "m");
        assert_eq!(thread.effort, Some(Effort::High));
        thread.apply_patch(&crate::settings::Patch {
            model: Some(Some("other".into())),
            effort: Some(None),
        })?;
        assert_eq!(thread.effective_model(), "other");
        assert_eq!(thread.effort, Effort::configured()?);
        Ok(())
    }
}
