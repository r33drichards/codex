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
    pub(crate) transcript: Arc<Mutex<Snapshot>>,
    transcript_bytes: usize,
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
    parked_code_mode: crate::code_mode::ParkedSession,
}

// One handle per parent turn. Move the runtime between successful turns
// on the same thread without ever persisting an execution or its delegate.
#[derive(Default)]
pub(crate) struct CodeModeState {
    prior: Option<Arc<Value>>,
    pending: Mutex<Option<Value>>,
    pub(crate) parked: crate::code_mode::ParkedSession,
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
            parked: Mutex::new(
                self.parked_code_mode
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .take(),
            ),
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

    // A veto can arrive after tools have staged their state. Do not leave
    // their live workers running on an idle connection after a failed turn.
    pub(crate) fn discard_staged_code_mode(&mut self) {
        self.active_code_mode = Mutex::default();
    }

    pub fn is_durable(&self) -> bool {
        self.store.is_some()
    }

    pub fn check_writable(&self) -> Result<()> {
        if self.store.is_none() {
            ensure!(
                self.revision < crate::storage::MAX_TURNS
                    && self.transcript_bytes < crate::storage::MAX_BYTES,
                "ephemeral transcript full"
            );
        }
        if let Some(store) = &self.store {
            store.check_writable(self.core.id, self.revision, self.core.history_len())?;
        }
        Ok(())
    }

    pub(crate) fn validate_resume(params: &Value, available: &[String]) -> Result<()> {
        // Accept explicit native defaults, but never a rollout path, replacement
        // history or a client-selected deployment.
        for (key, value) in params.as_object().context("missing parameters")? {
            if value.is_null() {
                continue;
            }
            ensure!(
                match key.as_str() {
                    "threadId" => value.is_string(),
                    "excludeTurns" => value.is_boolean(),
                    "initialTurnsPage" => value.is_object(),
                    // The committed selection and its pending overlay own the
                    // choice on resume. Accept known client defaults only.
                    "model" => value
                        .as_str()
                        .is_some_and(|m| available.iter().any(|a| a == m)),
                    "modelProvider" => value == "openai",
                    "cwd" => value == "/",
                    "approvalPolicy" => value == Self::approval_policy(),
                    "approvalsReviewer" => value == "user",
                    "sandbox" => value == "read-only",
                    "config" => value.as_object().is_some_and(|m| m.is_empty()),
                    _ => false,
                },
                "unsupported resume override"
            );
        }
        Ok(())
    }

    pub(crate) fn response(
        id: ThreadId,
        snapshot: &Snapshot,
        ephemeral: bool,
        params: &Value,
        model: &str,
        effort: Option<Effort>,
    ) -> Result<Value> {
        let mut metadata = crate::management::metadata(id, snapshot, ephemeral);
        metadata["model"] = json!(model);
        metadata["reasoningEffort"] = json!(effort);
        if params["excludeTurns"] != true && !snapshot.paginated && !snapshot.model_context_only {
            metadata["turns"] = Value::Array(snapshot.turns.clone());
        }
        let mut reply = json!({
            "model":model,"modelProvider":"openai","cwd":"/","approvalPolicy":Self::approval_policy(),
            "approvalsReviewer":"user","sandbox":{"type":"readOnly"},"thread":metadata,
            "disabledPluginIds":[],"instructionSources":[],"serviceTier":null
        });
        if params["threadId"].is_string() {
            let cursors = crate::history::heads(id, snapshot);
            for key in [
                "turnsBackwardsCursor",
                "itemsBackwardsCursor",
                "itemsRevision",
            ] {
                reply[key] = cursors[key].clone();
            }
        }
        if !params["initialTurnsPage"].is_null() {
            reply["initialTurnsPage"] =
                crate::history::turns(id, snapshot, &params["initialTurnsPage"])?;
        }
        if let Some(effort) = effort {
            reply["reasoningEffort"] = json!(effort);
        }
        Ok(reply)
    }

    fn approval_policy() -> &'static str {
        if std::env::var("CODEX_MCP_APPROVALS").as_deref() == Ok("1") {
            "on-request"
        } else {
            "never"
        }
    }

    /// Return the current view of an already loaded idle thread. Preserve
    /// live cells and child handles unless another writer changed the history.
    pub(crate) async fn resume_response(&mut self, params: &Value) -> Result<Value> {
        let id = self.core.id;
        ensure!(params["threadId"] == id.to_string(), "invalid thread ID");
        let available = crate::model::parse_available(
            &self.default_model,
            std::env::var("CODEX_AVAILABLE_MODELS").ok().as_deref(),
        );
        Self::validate_resume(params, &available)?;
        let Some(store) = self.store.clone() else {
            let snapshot = self
                .transcript
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            return Self::response(
                id,
                &snapshot,
                true,
                params,
                self.effective_model(),
                self.effort,
            );
        };
        let snapshot = tokio::task::spawn_blocking(move || {
            crate::management::catalog::Catalog::snapshot(&store, id)
        })
        .await??;
        ensure!(!snapshot.archived, "thread archived");
        if self.revision == snapshot.revision {
            self.refresh_pending_settings();
            return Self::response(
                id,
                &snapshot,
                false,
                params,
                self.effective_model(),
                self.effort,
            );
        }
        // Validate page cursors before replacing the in-memory thread.
        let mut response = Self::response(
            id,
            &snapshot,
            false,
            params,
            snapshot.model.as_deref().unwrap_or(&self.default_model),
            snapshot.effort,
        )?;
        self.restore(snapshot);
        response["model"] = json!(self.effective_model());
        response["thread"]["model"] = json!(self.effective_model());
        response["thread"]["reasoningEffort"] = json!(self.effort);
        response["reasoningEffort"] = json!(self.effort);
        Ok(response)
    }

    pub async fn open(
        resume: bool,
        params: &Value,
        storage: Option<&Store>,
        provider: &crate::model::Provider,
        hooks: Hooks,
    ) -> Result<(Self, Value)> {
        let available = provider.available_models();
        let (id, store, snapshot) = if resume {
            let store = storage.context("persistence disabled")?;
            Self::validate_resume(params, &available)?;
            let raw = params["threadId"].as_str().context("missing thread ID")?;
            let id = ThreadId::from_string(raw)?;
            ensure!(id.to_string() == raw, "noncanonical ID");
            let reader = store.clone();
            // Turn execution opens with excludeTurns and needs only the
            // model context: use the upstream checkpoint-bounded load.
            // Display resumes and initial pages keep the full transcript.
            let execution = params["excludeTurns"] == true && params["initialTurnsPage"].is_null();
            let snapshot = tokio::task::spawn_blocking(move || {
                if execution {
                    crate::management::catalog::Catalog::snapshot_execution(&reader, id)
                } else {
                    crate::management::catalog::Catalog::snapshot(&reader, id)
                }
            })
            .await??;
            ensure!(!snapshot.archived, "thread archived");
            (id, Some(store), snapshot)
        } else {
            let id = ThreadId::new();
            let effort = requested_effort(params)?.or(Effort::configured()?);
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
            ensure!(
                params["historyMode"].is_null()
                    || matches!(params["historyMode"].as_str(), Some("legacy" | "paginated")),
                "invalid history mode"
            );
            ensure!(
                params["initialTurnsPage"].is_null(),
                "use initialTurnsPage on resume"
            );
            let paginated = params["historyMode"] == "paginated";
            let store = storage.filter(|_| params["ephemeral"] != true);
            let project_id = if params["projectId"].is_null() {
                None
            } else {
                crate::management::catalog::Catalog::load(storage.context("no project storage")?)?
                    .project_id(&params["projectId"])?
            };
            if let Some(store) = store {
                store.create_in_project(
                    id,
                    effort,
                    selected.clone(),
                    paginated,
                    project_id.clone(),
                )?;
            }
            (
                id,
                store,
                Snapshot {
                    effort,
                    model: selected,
                    paginated,
                    info: crate::storage::ThreadInfo {
                        project_id,
                        ..Default::default()
                    },
                    created_at: Some(millis() / 1000),
                    ..Snapshot::default()
                },
            )
        };
        Self::from_snapshot(id, snapshot, store, params, provider, hooks, resume).await
    }

    pub(crate) async fn from_snapshot(
        id: ThreadId,
        mut snapshot: Snapshot,
        store: Option<&Store>,
        params: &Value,
        provider: &crate::model::Provider,
        hooks: Hooks,
        resume: bool,
    ) -> Result<(Self, Value)> {
        let model = provider.model.as_str();
        let default_effort = Effort::configured()?;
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
        let reply = Self::response(
            id,
            &snapshot,
            store.is_none(),
            params,
            &effective_model,
            effort,
        )?;
        hooks
            .lifecycle
            .session(id, &effective_model)
            .start(resume)
            .await?;
        let opened_at = snapshot.created_at.unwrap_or_else(|| millis() / 1000);
        let settings_generation = snapshot.settings_generation;
        let mut core = CodexThread::new(id, std::mem::take(&mut snapshot.history), hooks);
        core.set_operator_instructions(crate::plugin_hooks::instructions());
        let revision = snapshot.revision;
        let code_mode = snapshot.code_mode.take().map(Arc::new);
        // Only ephemeral threads need to retain the public transcript in memory.
        let transcript = if store.is_some() {
            Snapshot::default()
        } else {
            snapshot
        };
        let transcript_bytes = transcript.turns.iter().map(|t| t.to_string().len()).sum();
        Ok((
            Self {
                core,
                opened_at,
                model: selected_model,
                default_model: model.to_owned(),
                settings_generation,
                pending_generation,
                transcript_bytes,
                transcript: Arc::new(Mutex::new(transcript)),
                effort,
                children: Default::default(),
                store: store.cloned(),
                revision,
                code_mode,
                restored_code_mode: None,
                active_code_mode: Mutex::default(),
                parked_code_mode: Mutex::default(),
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
            transcript: Default::default(),
            transcript_bytes: 0,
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
            parked_code_mode: Mutex::default(),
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
        self.parked_code_mode = Mutex::default();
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

    pub async fn compact(
        &mut self,
        model: &ModelClient,
        completed: &mut Value,
        fence: Option<&crate::recovery::Fence>,
    ) -> Result<()> {
        self.check_writable()?;
        let id = self.core.id;
        let revision = self.revision;
        let store = self.store.as_ref();
        let transcript_bytes = self.transcript_bytes;
        self.core
            .compact(model, |items| {
                completed["completedAt"] = json!(millis() / 1000);
                completed["status"] = json!("completed");
                if let Some(store) = store {
                    // A peer can cancel manual compaction while the summary is
                    // in flight without changing the thread revision. Fence the
                    // actual append, not just the preflight or final cleanup.
                    if let Some(fence) = fence {
                        fence.begin_publication()?;
                    }
                    store.append(id, revision, items, completed)?;
                } else {
                    ensure!(
                        transcript_bytes + completed.to_string().len() <= crate::storage::MAX_BYTES,
                        "ephemeral transcript full"
                    );
                }
                Ok(())
            })
            .await?;
        self.revision += 1;
        if store.is_none() {
            self.record(completed.clone());
        }
        Ok(())
    }

    fn record(&mut self, turn: Value) {
        let mut transcript = self.transcript.lock().unwrap_or_else(|e| e.into_inner());
        self.transcript_bytes += turn.to_string().len();
        transcript.turns.push(turn);
        transcript.revision = self.revision;
        transcript.effort = self.effort;
        transcript.model = Some(self.effective_model().to_owned());
        transcript.settings_generation = self.settings_generation;
        transcript
            .retained
            .push((self.revision, self.core.history_len()));
    }

    pub async fn commit(&mut self, staged: StagedTurn, completed: &Value) -> Result<()> {
        self.commit_with_client_id(staged, completed, None).await
    }

    pub async fn commit_with_client_id(
        &mut self,
        mut staged: StagedTurn,
        completed: &Value,
        client_id: Option<&str>,
    ) -> Result<()> {
        let active = self
            .active_code_mode
            .get_mut()
            .unwrap_or_else(|err| err.into_inner())
            .take();
        let next = active
            .as_ref()
            .and_then(|state| state.changed())
            // No newer snapshot is needed if the resumed turn already has
            // every tool result and only finishes its assistant response.
            .or(self.restored_code_mode.take());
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
                    "type":"userMessage","clientId":client_id,"content":content});
            turn["items"]
                .as_array_mut()
                .context("missing items")?
                .insert(0, user);
        }
        let public = if let Some(store) = &self.store {
            let snapshot = next.clone();
            let store = store.clone();
            let effort = self.effort;
            // Muse: commit the effective model explicitly (a reset
            // therefore records the configured default string).
            let model = Some(self.effective_model().to_owned()).filter(|model| !model.is_empty());
            let settings_generation = self.pending_generation;
            let revision = self.revision;
            let offset = self.core.history_len();
            let replaced = staged.history_replaced;
            staged.hooks.history.push(HistoryHook {
                name: "wasmer-volume".into(),
                func: Arc::new(move |payload, history| {
                    // Clone for the async retry loop; publication is
                    // the last step after tools may already have
                    // replied in-channel, so a transient store error
                    // must recover here instead of rejecting a
                    // completed turn (2026-12-22).
                    let store = store.clone();
                    let turn = turn.clone();
                    let snapshot = snapshot.clone();
                    let model = model.clone();
                    // Mid-turn compaction shrinks history below the
                    // pre-turn offset: publish the full replacement as
                    // a history checkpoint instead of slicing (which
                    // dead-lettered a completed turn, 2026-12-22).
                    let mut turn = turn;
                    let items: Vec<_> = match history.get(offset..) {
                        Some(suffix) if !replaced => suffix.to_vec(),
                        _ => {
                            turn["historyCheckpoint"] = json!(true);
                            history.to_vec()
                        }
                    };
                    let items: Result<Vec<_>> = Ok(items);
                    let session_id = payload.session_id;
                    let turn_id = turn["id"].as_str().map(str::to_owned);
                    Box::pin(async move {
                        let items = match items {
                            Ok(items) => items,
                            Err(error) => return HookResult::FailedAbort(error.into()),
                        };
                        let mut delay = std::time::Duration::from_millis(500);
                        for attempt in 1..=4 {
                            match store.append_with_settings(
                                session_id,
                                revision,
                                &items,
                                &turn,
                                snapshot.as_deref(),
                                effort,
                                settings_generation,
                                model.clone(),
                            ) {
                                Ok(()) => return HookResult::Success,
                                Err(error) => {
                                    // Already published by a peer or an
                                    // earlier attempt whose error came
                                    // after the rename: that is success.
                                    if turn_id.is_some()
                                        && store.turn_id_at(session_id, revision + 1)
                                            == turn_id
                                    {
                                        return HookResult::Success;
                                    }
                                    if attempt == 4 {
                                        return HookResult::FailedAbort(error.into());
                                    }
                                    eprintln!(
                                        "history publication retry attempt={attempt} error={error:#}"
                                    );
                                    tokio::time::sleep(delay).await;
                                    delay *= 3;
                                }
                            }
                        }
                        unreachable!()
                    })
                }),
            });
            None
        } else {
            if let Some(snapshot) = next.as_deref() {
                crate::storage::encode_snapshot(snapshot)?;
            }
            ensure!(
                self.transcript_bytes + turn.to_string().len() <= crate::storage::MAX_BYTES,
                "ephemeral transcript full"
            );
            Some(turn)
        };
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
        if let Some(state) = active {
            self.parked_code_mode = Mutex::new(
                state
                    .parked
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .take(),
            );
        }
        if let Some(next) = next {
            self.code_mode = Some(next);
        }
        self.revision += 1;
        if let Some(turn) = public {
            self.record(turn);
        }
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
            parked_code_mode: Mutex::default(),
            transcript: Default::default(),
            transcript_bytes: 0,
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
    fn loaded_resume_refreshes_stale_history_and_pending_settings() -> Result<()> {
        use crate::storage::tests::{completed, messages, with_store};
        let runtime = tokio::runtime::Builder::new_current_thread().build()?;
        with_store(|store, id| {
            store.create_with_mode(id, None, Some("initial".into()), true)?;
            let mut thread = Thread::child(
                id,
                Some(store.clone()),
                store.load(id)?,
                "default",
                Hooks::default(),
            );
            store.append(id, 0, &messages()?, &completed(1))?;
            let generation = store.publish_pending_settings(
                id,
                &crate::settings::Patch {
                    model: Some(Some("other".into())),
                    effort: Some(Some(Effort::High)),
                },
            )?;
            let params = json!({"threadId":id,"initialTurnsPage":{"limit":1}});
            let reply = runtime.block_on(thread.resume_response(&params))?;
            assert_eq!(reply["model"], "other");
            assert_eq!(reply["thread"]["reasoningEffort"], "high");
            assert_eq!(reply["thread"]["turns"], json!([]));
            assert_eq!(
                reply["initialTurnsPage"]["data"][0]["id"],
                completed(1)["id"]
            );
            assert_eq!(thread.revision, 1);
            assert_eq!(thread.core.history_len(), 2);
            assert_eq!(thread.pending_generation, generation);

            store.publish_pending_settings(
                id,
                &crate::settings::Patch {
                    model: Some(None),
                    effort: None,
                },
            )?;
            let reply = runtime.block_on(thread.resume_response(&params))?;
            assert_eq!(reply["model"], "default");
            assert_eq!(thread.core.history_len(), 2);
            Ok(())
        })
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
