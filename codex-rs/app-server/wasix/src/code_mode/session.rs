//! Adapt an embedded engine's session handle to the native Codex traits.
use super::host::{Host, Worker};
use crate::{quickjs, thread::CodeModeState};
use codex_code_mode_protocol::{
    CellId, CodeModeSession, CodeModeSessionDelegate, CodeModeSessionProvider,
    CodeModeSessionProviderFuture, CodeModeSessionResultFuture, DEFAULT_EXEC_YIELD_TIME_MS,
    ExecuteRequest, FunctionCallOutputContentItem, RuntimeResponse, StartedCell, TerminateRequest,
    WaitOutcome, WaitRequest,
};
use mcp_js_runtime::{
    Config,
    cells::{CellRequest, CellSession, CellStatus, Event, Observation, Session},
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio_util::sync::CancellationToken;

pub(super) struct Provider(pub Arc<CodeModeState>);

impl CodeModeSessionProvider for Provider {
    fn create_session(&self) -> CodeModeSessionProviderFuture<'_> {
        Box::pin(async {
            let config = Config {
                policy: Some(quickjs::POLICY.into()),
                init_script: Some(include_str!("tools.js").into()),
                ..Config::default()
            };
            let cells = match self.0.snapshot() {
                Some(snapshot) => Session::restore(config, snapshot),
                None => Session::new(config),
            }
            .map_err(|_| "Unable to open the Code Mode session")?;
            Ok(Arc::new(Adapter {
                cells: Arc::new(cells),
                active: Mutex::default(),
                state: self.0.clone(),
            }) as Arc<dyn CodeModeSession>)
        })
    }
}

struct Adapter {
    cells: Arc<dyn CellSession>,
    active: Mutex<HashMap<CellId, Worker>>,
    state: Arc<CodeModeState>,
}

impl Adapter {
    fn stop(&self) -> Vec<Worker> {
        let workers = std::mem::take(&mut *self.active.lock().unwrap_or_else(|e| e.into_inner()));
        self.cells.shutdown();
        for worker in workers.values() {
            worker.stop.cancel();
        }
        workers.into_values().collect()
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
        self.stop();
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
            let host = Arc::new(Host::new(request.enabled_tools, delegate)?);
            let input = CellRequest {
                code: request.source,
                call_id: request.tool_call_id,
                heap_memory_max_mb: Some(16),
                execution_timeout_secs: Some(30),
            };
            let mut active = self.active.lock().unwrap_or_else(|e| e.into_inner());
            active.retain(|_, worker| !worker.closed.is_cancelled());
            let id = CellId::new(
                self.cells
                    .start(input, Some(host.clone()))
                    .map_err(|_| "Unable to start Code Mode cell")?,
            );
            host.started(id.clone());
            active.insert(id.clone(), host.worker.clone());
            let ms = request.yield_time_ms.unwrap_or(DEFAULT_EXEC_YIELD_TIME_MS);
            let cells = self.cells.clone();
            Ok(StartedCell::from_future(id.clone(), async move {
                Ok(observe(cells, id, ms, preempt).await?.into())
            }))
        })
    }

    fn wait<'a>(
        &'a self,
        request: WaitRequest,
        preempt: Option<CancellationToken>,
    ) -> CodeModeSessionResultFuture<'a, WaitOutcome> {
        Box::pin(observe(
            self.cells.clone(),
            request.cell_id,
            request.yield_time_ms,
            preempt,
        ))
    }

    fn terminate<'a>(
        &'a self,
        request: TerminateRequest,
    ) -> CodeModeSessionResultFuture<'a, WaitOutcome> {
        Box::pin(async move {
            let id = request.cell_id;
            let worker = self
                .active
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&id)
                .cloned();
            // Mark the cell terminated before waking its pending callback.
            // Otherwise the callback can throw and finish the cell as failed.
            let observed = self.cells.terminate(id.as_str());
            if let Some(worker) = worker {
                worker.stop.cancel();
                drain(worker).await?;
            }
            Ok(convert(id, observed))
        })
    }

    fn shutdown(&self) -> CodeModeSessionResultFuture<'_, ()> {
        Box::pin(async {
            for worker in self.stop() {
                drain(worker).await?;
            }
            self.state.stage(self.cells.snapshot());
            Ok(())
        })
    }
}

// Observation is blocking. Its timeout and preemption leave guest work and
// the original delegate alive, including any MCP request still in flight.
async fn observe(
    cells: Arc<dyn CellSession>,
    id: CellId,
    ms: u64,
    preempt: Option<CancellationToken>,
) -> Result<WaitOutcome, String> {
    let observer = cells.clone();
    let key = id.clone();
    let mut task = tokio::task::spawn_blocking(move || {
        observer.wait(key.as_str(), Duration::from_millis(ms.min(30_000)))
    });
    let result = if let Some(token) = preempt {
        tokio::select! {
            observed=&mut task => observed,
            _=token.cancelled() => {
                cells.preempt(id.as_str());
                task.await
            }
        }
    } else {
        task.await
    };
    Ok(convert(
        id,
        result.map_err(|_| "Code Mode observation failed")?,
    ))
}

fn convert(cell_id: CellId, observation: Observation) -> WaitOutcome {
    let content_items = observation
        .output
        .into_iter()
        .map(|event| {
            // Notifications accepted by the live callback are never buffered.
            let (Event::Text(text) | Event::Notify(text)) = event;
            FunctionCallOutputContentItem::InputText { text }
        })
        .collect();
    let response = match observation.status {
        CellStatus::Yielded => RuntimeResponse::Yielded {
            cell_id,
            content_items,
            code_mode_host_duration: None,
        },
        CellStatus::Terminated => RuntimeResponse::Terminated {
            cell_id,
            content_items,
            code_mode_host_duration: None,
        },
        status => RuntimeResponse::Result {
            cell_id,
            content_items,
            error_text: match status {
                CellStatus::Unknown => Some("Unknown or closed cell".into()),
                CellStatus::Failed => Some(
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
    if observation.status == CellStatus::Unknown {
        WaitOutcome::MissingCell(response)
    } else {
        WaitOutcome::LiveCell(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use codex_code_mode_protocol::NoopCodeModeSessionDelegate;

    #[tokio::test]
    async fn preempt_keeps_the_cell_alive_and_termination_closes_it_once() -> Result<(), String> {
        let state = Arc::new(CodeModeState::default());
        let session = Provider(state.clone()).create_session().await?;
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
        assert!(matches!(
            session.terminate(id.clone().into()).await?,
            WaitOutcome::LiveCell(RuntimeResponse::Terminated { .. })
        ));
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
}
