//! Adapt an embedded engine's session handle to the native Codex traits.
use super::{
    draft::Draft,
    host::{Host, Worker},
};
use crate::{
    pipe::{PipeRegistry, SelfPipe},
    quickjs,
    thread::CodeModeState,
};
use codex_code_mode_protocol::{
    CellId, CodeModeSession, CodeModeSessionDelegate, CodeModeSessionProvider,
    CodeModeSessionProviderFuture, CodeModeSessionResultFuture, DEFAULT_EXEC_YIELD_TIME_MS,
    ExecuteRequest, FunctionCallOutputContentItem, RuntimeResponse, StartedCell, TerminateRequest,
    WaitOutcome, WaitRequest,
};
use mcp_js_runtime::{Config, Event, ExecutionRequest, ExecutionStatus, Observation, Runtime};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::sync::Mutex as AsyncMutex;
use tokio_util::sync::CancellationToken;

pub(super) struct Provider {
    state: Arc<CodeModeState>,
    pipes: Option<SelfPipe>,
    // The native session trait intentionally has no engine-specific snapshot API.
    // Keep a non-owning handle to this turn's adapter for checkpointing.
    adapter: Mutex<Weak<Adapter>>,
}

impl Provider {
    pub(super) fn new(state: Arc<CodeModeState>, pipes: Option<SelfPipe>) -> Self {
        Self {
            state,
            pipes,
            adapter: Mutex::default(),
        }
    }

    pub(super) fn resume(&self) -> Option<Arc<dyn CodeModeSession>> {
        let adapter = self
            .state
            .parked
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()?;
        *self.adapter.lock().unwrap_or_else(|e| e.into_inner()) = Arc::downgrade(&adapter);
        Some(adapter)
    }

    fn adapter(&self) -> anyhow::Result<Arc<Adapter>> {
        self.adapter
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .upgrade()
            .ok_or_else(|| anyhow::anyhow!("Code Mode session unavailable"))
    }

    pub(super) fn stage(&self) -> anyhow::Result<()> {
        let adapter = self.adapter()?;
        // Store a point-in-time snapshot. Later writes belong to the next
        // successful turn, never to the revision currently being committed.
        self.state
            .stage(adapter.draft.snapshot().map_err(anyhow::Error::msg)?);
        if !adapter
            .active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
        {
            *self.state.parked.lock().unwrap_or_else(|e| e.into_inner()) = Some(adapter);
        }
        Ok(())
    }

    pub(super) fn checkpoint(&self) -> anyhow::Result<serde_json::Value> {
        let adapter = self.adapter()?;
        let active = adapter.active.lock().unwrap_or_else(|e| e.into_inner());
        anyhow::ensure!(active.is_empty(), "Code Mode observations pending");
        adapter.draft.snapshot().map_err(anyhow::Error::msg)
    }
}

impl CodeModeSessionProvider for Provider {
    fn create_session(&self) -> CodeModeSessionProviderFuture<'_> {
        Box::pin(async {
            let draft = Arc::new(Draft::new(self.state.snapshot())?);
            let mut init_script = include_str!("tools.js").to_owned();
            if self.pipes.is_some() {
                init_script.push_str(crate::pipe::SCRIPT);
            }
            let config = Config {
                policy: Some(format!(
                    r#"{}
allow if {{ input.capability == "cancel_execution" }}"#,
                    quickjs::POLICY
                )),
                init_script: Some(init_script),
                ..Config::default()
            };
            // QuickJS starts and initializes a dedicated thread synchronously.
            let runtime = tokio::task::spawn_blocking(move || Runtime::quickjs(config))
                .await
                .map_err(|_| "Code Mode runtime initialization failed")?
                .map_err(|_| "Unable to open the Code Mode session")?;
            let adapter = Arc::new(Adapter {
                runtime,
                draft,
                active: Arc::default(),
                history: AsyncMutex::default(),
                pipes: self.pipes.clone(),
            });
            *self.adapter.lock().unwrap_or_else(|e| e.into_inner()) = Arc::downgrade(&adapter);
            Ok(adapter as Arc<dyn CodeModeSession>)
        })
    }
}

// A worker can close before a wait collects its final observation. Keep its
// entry through that wait so a crash cannot discard buffered output.
type ActiveCells = Arc<Mutex<HashMap<CellId, Worker>>>;

// mcp-js-runtime's history.rs evicts the oldest *completed* execution
// when a 65th is submitted, even when wait has not collected its output.
// Reset the window only after all previous observations have been consumed.
#[derive(Default)]
struct HistoryWindow(usize);

impl HistoryWindow {
    fn reserve(&mut self, pending: usize) -> Result<(), String> {
        if pending == 0 {
            self.0 = 0;
        }
        if pending >= 8 || self.0 >= 64 {
            return Err("Collect pending cells with wait before starting another".into());
        }
        self.0 += 1;
        Ok(())
    }
}

pub(crate) struct Adapter {
    runtime: Runtime,
    history: AsyncMutex<HistoryWindow>,
    draft: Arc<Draft>,
    active: ActiveCells,
    pipes: Option<SelfPipe>,
}

impl Adapter {
    fn worker(&self, id: &CellId) -> Option<Worker> {
        self.active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(id)
            .cloned()
    }

    fn stop(&self) -> Result<Vec<Worker>, String> {
        let workers = std::mem::take(&mut *self.active.lock().unwrap_or_else(|e| e.into_inner()));
        let stopped = self.runtime.shutdown_executions();
        for worker in workers.values() {
            worker.stop.cancel();
        }
        stopped.map_err(|_| "Code Mode shutdown failed")?;
        Ok(workers.into_values().collect())
    }
}

async fn drain(worker: Worker) -> Result<(), String> {
    tokio::time::timeout(Duration::from_secs(2), worker.closed.cancelled())
        .await
        .map_err(|_| "Code Mode worker did not stop".to_owned())
}

impl Drop for Adapter {
    fn drop(&mut self) {
        // Interrupt and disconnected turns bypass finish. Never publish their store.
        let _ = self.stop();
    }
}

impl CodeModeSession for Adapter {
    fn execute<'a>(
        &'a self,
        request: ExecuteRequest,
        delegate: Arc<dyn CodeModeSessionDelegate>,
        preempt: Option<CancellationToken>,
    ) -> CodeModeSessionResultFuture<'a, StartedCell> {
        Box::pin(async move {
            let (code, large_seed) = seed(&self.draft, request.source)?;
            // Each cell owns its pipes; they close when the cell ends.
            let pipes = self
                .pipes
                .clone()
                .map(|factory| Arc::new(AsyncMutex::new(PipeRegistry::new(factory))));
            let host = Arc::new(Host::new(
                self.runtime.clone(),
                request.enabled_tools,
                delegate,
                self.draft.clone(),
                large_seed,
                pipes,
            )?);
            let input = ExecutionRequest {
                code,
                call_id: request.tool_call_id,
                host: Some(host.clone()),
                heap_memory_max_mb: Some(16),
                execution_timeout_secs: None, // stock: no cell execution deadline
                ..Default::default()
            };
            // Serialize admission through registration so another submission
            // cannot reset the window while a reserved ID is still in flight.
            let mut history = self.history.lock().await;
            history.reserve(self.active.lock().unwrap_or_else(|e| e.into_inner()).len())?;
            let id = CellId::new(
                self.runtime
                    .submit_execution_async(input)
                    .await
                    .map_err(|_| "Unable to start Code Mode cell")?,
            );
            host.started(id.clone());
            let worker = host.worker.clone();
            let active = self.active.clone();
            active
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(id.clone(), worker);
            drop(history);
            let ms = request.yield_time_ms.unwrap_or(DEFAULT_EXEC_YIELD_TIME_MS);
            let runtime = self.runtime.clone();
            Ok(StartedCell::from_future(id.clone(), async move {
                Ok(observe(runtime, id, ms, preempt, active).await?.into())
            }))
        })
    }

    fn wait<'a>(
        &'a self,
        request: WaitRequest,
        preempt: Option<CancellationToken>,
    ) -> CodeModeSessionResultFuture<'a, WaitOutcome> {
        Box::pin(observe(
            self.runtime.clone(),
            request.cell_id.clone(),
            request.yield_time_ms,
            preempt,
            self.active.clone(),
        ))
    }

    fn terminate<'a>(
        &'a self,
        request: TerminateRequest,
    ) -> CodeModeSessionResultFuture<'a, WaitOutcome> {
        Box::pin(async move {
            let id = request.cell_id;
            if let Some(outcome) = buffered(&self.active, &id, true) {
                return Ok(outcome);
            }
            let worker = self.worker(&id);
            // Signal QuickJS before waking a blocked MCP callback. Cancellation
            // leaves a final observation for the waiter, even for a live cell.
            let cancelled = self.runtime.cancel_execution(id.as_str());
            if let Some(worker) = worker {
                worker.stop.cancel();
                drain(worker).await?;
            }
            let runtime = self.runtime.clone();
            let key = id.clone();
            let observation = tokio::task::spawn_blocking(move || {
                // A cell which finished just before cancel can have buffered
                // yields. Consume them with its terminal result exactly once.
                let mut output = Vec::new();
                loop {
                    let mut observed = runtime
                        .wait_execution(key.as_str(), Duration::ZERO)
                        .map_err(|_| "Code Mode observation failed")?;
                    if cancelled.is_err() && observed.status != ExecutionStatus::Unknown {
                        return Err("Code Mode cancellation failed");
                    }
                    output.append(&mut observed.output);
                    if observed.status != ExecutionStatus::Yielded {
                        observed.output = output;
                        return Ok(observed);
                    }
                }
            })
            .await
            .map_err(|_| "Code Mode observer stopped")??;
            Ok(collect(&self.active, id, observation, true))
        })
    }

    fn shutdown(&self) -> CodeModeSessionResultFuture<'_, ()> {
        Box::pin(async {
            for worker in self.stop()? {
                drain(worker).await?;
            }
            Ok(())
        })
    }
}

// Seed a fresh module from the current draft. Quote twice so that JSON is
// data even if it contains quotes, executable text or a "__proto__" key.
// Large maps can exceed the runtime's 256 KiB source limit once quoted.
// Only those cells use a private, read-only host call for the same bytes.
fn seed(draft: &Draft, source: String) -> Result<(String, Option<String>), String> {
    let json = draft.snapshot()?.to_string();
    let quoted = serde_json::to_string(&json).map_err(|_| "Invalid Code Mode state")?;
    let line = format!("await globalThis.__codexSeed({quoted});\n");
    if line.len() + source.len() <= 256 * 1024 {
        Ok((line + source.as_str(), None))
    } else {
        Ok((
            format!("await globalThis.__codexSeed();\n{source}"),
            Some(json),
        ))
    }
}

// Observation is blocking. Its timeout and preemption leave guest work and
// the original delegate alive, including any MCP request still in flight.
async fn observe(
    runtime: Runtime,
    id: CellId,
    ms: u64,
    preempt: Option<CancellationToken>,
    active: ActiveCells,
) -> Result<WaitOutcome, String> {
    if let Some(outcome) = buffered(&active, &id, false) {
        return Ok(outcome);
    }
    let observer = runtime.clone();
    let key = id.clone();
    let mut task = tokio::task::spawn_blocking(move || {
        observer.wait_execution(key.as_str(), Duration::from_millis(ms.min(30_000)))
    });
    let result = if let Some(token) = preempt {
        tokio::select! {
            observed=&mut task => observed,
            _=token.cancelled() => {
                runtime.preempt_execution(id.as_str()).map_err(|_| "Unable to preempt execution")?;
                task.await
            }
        }
    } else {
        task.await
    };
    let observed = result
        .map_err(|_| "Code Mode observer stopped")?
        .map_err(|_| "Code Mode observation failed")?;
    // The runtime wakes terminal waiters just before releasing its host.
    // Return the worker slot before the model can start another execution.
    if observed.status != ExecutionStatus::Yielded {
        let worker = active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&id)
            .cloned();
        if let Some(worker) = worker {
            drain(worker).await?;
        }
    }
    Ok(collect(&active, id, observed, false))
}

fn buffered(active: &ActiveCells, id: &CellId, terminate: bool) -> Option<WaitOutcome> {
    let mut cells = active.lock().unwrap_or_else(|e| e.into_inner());
    let queue = &mut cells.get_mut(id)?.buffered;
    let mut output = queue.pop_front()?;
    if terminate {
        output.extend(queue.drain(..).flatten());
    }
    let status = if queue.is_empty() {
        cells.remove(id);
        ExecutionStatus::Completed
    } else {
        ExecutionStatus::Yielded
    };
    drop(cells);
    Some(convert(
        id.clone(),
        Observation {
            status,
            output,
            error: None,
        },
    ))
}

fn collect(
    active: &ActiveCells,
    id: CellId,
    mut observation: Observation,
    terminate: bool,
) -> WaitOutcome {
    if observation.status != ExecutionStatus::Yielded {
        let mut cells = active.lock().unwrap_or_else(|e| e.into_inner());
        if observation.status == ExecutionStatus::Terminated
            && let Some(worker) = cells.get_mut(&id)
            && worker.exited.is_cancelled()
        {
            observation.status = ExecutionStatus::Completed;
            // The engine's cancel operation flattens any unread yields.
            // Restore those boundaries for exit(), except on explicit terminate.
            if !terminate {
                let mut prefix = Vec::new();
                for event in observation.output {
                    if matches!(&event, Event::Notify(tag) if tag == "yield:") {
                        worker.buffered.push_back(Vec::new());
                    } else {
                        worker
                            .buffered
                            .back_mut()
                            .unwrap_or(&mut prefix)
                            .push(event);
                    }
                }
                observation.output = prefix;
                if !worker.buffered.is_empty() {
                    observation.status = ExecutionStatus::Yielded;
                }
            }
        }
        if observation.status != ExecutionStatus::Yielded {
            cells.remove(&id);
        }
    }
    convert(id, observation)
}

// Only accept inline media. A data URL cannot refer to a provider file or
// request network access, even if the guest tampers with JS built-ins.
fn media(payload: &str) -> Option<FunctionCallOutputContentItem> {
    use FunctionCallOutputContentItem::*;
    let item = serde_json::from_str(payload).ok()?;
    let (url, image) = match &item {
        InputImage { image_url, .. } => (image_url, true),
        InputAudio { audio_url } => (audio_url, false),
        InputText { .. } => return None,
    };
    let mut budget = 256 * 1024;
    crate::input::check_inline(url, image, &mut budget).ok()?;
    Some(item)
}

fn convert(cell_id: CellId, observation: Observation) -> WaitOutcome {
    let content_items = observation
        .output
        .into_iter()
        .filter_map(|event| {
            // Only explicitly tagged progress can fall back to buffered output.
            // A cancellation racing with a write must never reveal the draft.
            let text = match event {
                Event::Text(text) => text,
                Event::Notify(text) => {
                    if let Some(payload) = text.strip_prefix("media:") {
                        if let Some(item) = media(payload) {
                            return Some(item);
                        }
                        "Invalid inline media omitted".to_owned()
                    } else {
                        text.strip_prefix("notify:")?.to_owned()
                    }
                }
            };
            Some(FunctionCallOutputContentItem::InputText { text })
        })
        .collect();
    let response = match observation.status {
        ExecutionStatus::Yielded => RuntimeResponse::Yielded {
            cell_id,
            content_items,
            code_mode_host_duration: None,
        },
        ExecutionStatus::Terminated => RuntimeResponse::Terminated {
            cell_id,
            content_items,
            code_mode_host_duration: None,
        },
        status => RuntimeResponse::Result {
            cell_id,
            content_items,
            error_text: match status {
                ExecutionStatus::Unknown => Some("Unknown or closed cell".into()),
                ExecutionStatus::Failed => Some(
                    observation
                        .error
                        .unwrap_or_else(|| "Execution failed".into()),
                ),
                _ => None,
            },
            result_buffered_for: Duration::ZERO,
            code_mode_host_duration: None,
        },
    };
    if observation.status == ExecutionStatus::Unknown {
        WaitOutcome::MissingCell(response)
    } else {
        WaitOutcome::LiveCell(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use codex_code_mode_protocol::NoopCodeModeSessionDelegate;

    // A production cell fails immediately when both process-wide slots
    // are occupied. Serialize the runtime tests to avoid testing each
    // other's scheduling instead of the session lifecycle.
    static RUNTIME_TEST: AsyncMutex<()> = AsyncMutex::const_new(());

    #[test]
    fn exit_preserves_unread_yields_and_the_final_observation() {
        let active = ActiveCells::default();
        let id = CellId::new("exit".into());
        let worker = Worker::default();
        worker.exited.cancel();
        active.lock().unwrap().insert(id.clone(), worker);
        let result = collect(
            &active,
            id.clone(),
            Observation {
                status: ExecutionStatus::Terminated,
                output: vec![
                    Event::Text("first".into()),
                    Event::Notify("yield:".into()),
                    Event::Notify("yield:".into()),
                    Event::Text("last".into()),
                ],
                error: None,
            },
            false,
        );
        assert!(
            matches!(result, WaitOutcome::LiveCell(RuntimeResponse::Yielded { content_items, .. }) if content_items.len()==1)
        );
        assert!(
            matches!(buffered(&active,&id,false), Some(WaitOutcome::LiveCell(RuntimeResponse::Yielded { content_items, .. })) if content_items.is_empty())
        );
        assert!(
            matches!(buffered(&active,&id,false), Some(WaitOutcome::LiveCell(RuntimeResponse::Result { content_items, error_text: None, .. })) if content_items.len()==1)
        );
        assert!(active.lock().unwrap().is_empty());
    }

    #[test]
    fn protect_uncollected_results_from_runtime_history_eviction() {
        let mut window = HistoryWindow::default();
        window.reserve(0).unwrap();
        for _ in 1..64 {
            window.reserve(1).unwrap();
        }
        assert!(window.reserve(1).is_err());
        assert!(window.reserve(0).is_ok());
        assert!(window.reserve(8).is_err());
    }

    #[tokio::test]
    async fn checkpoint_requires_collecting_even_a_finished_cell() -> Result<(), String> {
        let _guard = RUNTIME_TEST.lock().await;
        let mut mode = crate::code_mode::CodeMode::new(Arc::new(CodeModeState::default()), None);
        assert_eq!(mode.checkpoint().unwrap(), None);
        let session = mode.provider.create_session().await?;
        mode.session = Some(session.clone());
        let cell = session
            .execute(
                ExecuteRequest {
                    tool_call_id: "checkpoint".into(),
                    enabled_tools: vec![],
                    source: "store('score', 7); text('done')".into(),
                    yield_time_ms: Some(5_000),
                    max_output_tokens: None,
                },
                Arc::new(NoopCodeModeSessionDelegate),
                None,
            )
            .await?;
        let worker = mode
            .provider
            .adapter
            .lock()
            .unwrap()
            .upgrade()
            .unwrap()
            .worker(&cell.cell_id)
            .unwrap();
        drain(worker).await?;
        assert!(mode.checkpoint().is_err());
        assert!(matches!(
            cell.initial_response().await?,
            RuntimeResponse::Result {
                error_text: None,
                ..
            }
        ));
        assert_eq!(
            mode.checkpoint().unwrap(),
            Some(serde_json::json!({"score":7}))
        );
        session.shutdown().await
    }

    #[tokio::test]
    async fn preempt_keeps_the_cell_alive_and_termination_closes_it_once() -> Result<(), String> {
        let _guard = RUNTIME_TEST.lock().await;
        let state = Arc::new(CodeModeState::default());
        let provider = Provider::new(state.clone(), None);
        let session = provider.create_session().await?;
        let preempt = CancellationToken::new();
        let request = ExecuteRequest {
            tool_call_id: "call".into(),
            enabled_tools: vec![],
            source: "store('started', true); while (true) {}".into(),
            yield_time_ms: Some(10_000),
            max_output_tokens: None,
        };
        let cell = session
            .execute(
                request,
                Arc::new(NoopCodeModeSessionDelegate),
                Some(preempt.clone()),
            )
            .await?;
        let id = cell.cell_id.clone();
        let observation = tokio::spawn(cell.initial_response());
        tokio::time::sleep(Duration::from_millis(100)).await;
        preempt.cancel();
        let yielded = tokio::time::timeout(Duration::from_secs(2), observation)
            .await
            .expect("preempt must wake the observer")
            .expect("observer task")?;
        assert!(matches!(yielded, RuntimeResponse::Yielded {cell_id, ..} if cell_id==id));
        assert!(provider.checkpoint().is_err());
        assert!(matches!(
            session.terminate(id.clone().into()).await?,
            WaitOutcome::LiveCell(RuntimeResponse::Terminated { .. })
        ));
        assert!(provider.checkpoint().is_ok());
        assert!(matches!(
            session
                .wait(
                    WaitRequest {
                        cell_id: id,
                        yield_time_ms: 0,
                        max_output_tokens: None
                    },
                    None
                )
                .await?,
            WaitOutcome::MissingCell(_)
        ));
        session.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn pipe_global_round_trips_frames_in_a_cell() -> Result<(), String> {
        let _guard = RUNTIME_TEST.lock().await;
        let state = Arc::new(CodeModeState::default());
        let provider = Provider::new(state, Some(crate::pipe::echo_pipe()));
        let session = provider.create_session().await?;
        let cell = session
            .execute(
                ExecuteRequest {
                    tool_call_id: "pipe".into(),
                    enabled_tools: vec![],
                    source: r#"
                        const ws = await codex.open();
                        await ws.send(JSON.stringify({id: 1, method: "initialize"}));
                        text(await ws.recv(5000));
                        await ws.send("close-me");
                        text(await ws.recv(5000));
                        text(String(await ws.recv(5000)));
                        text(JSON.stringify(ws.closed));
                        await ws.close();
                        text("done");
                    "#
                    .into(),
                    yield_time_ms: Some(10_000),
                    max_output_tokens: None,
                },
                Arc::new(NoopCodeModeSessionDelegate),
                None,
            )
            .await?;
        let response = cell.initial_response().await?;
        let RuntimeResponse::Result {
            content_items,
            error_text,
            ..
        } = response
        else {
            panic!("expected a completed cell, got {response:?}");
        };
        assert_eq!(error_text, None);
        let output: Vec<_> = content_items
            .iter()
            .map(|item| match item {
                FunctionCallOutputContentItem::InputText { text } => text.as_str(),
                _ => panic!("expected text output"),
            })
            .collect();
        assert_eq!(
            output,
            [
                r#"echo:{"id":1,"method":"initialize"}"#,
                "last",
                "null",
                r#"{"code":1013,"reason":"bye"}"#,
                "done",
            ]
        );
        session.shutdown().await
    }
}
