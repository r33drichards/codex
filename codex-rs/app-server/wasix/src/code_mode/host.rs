//! Callbacks from the runtime's own worker threads to the parent Codex turn.
use super::draft::Draft;
use crate::{mcp::Mcp, pipe::PipeRegistry, quickjs};
use codex_code_mode_protocol::{
    CellId, CodeModeNestedToolCall, CodeModeSessionDelegate, CodeModeToolResult,
    NotificationFuture, ToolDefinition, ToolInvocationFuture,
};
use codex_core::NestedTools;
use mcp_js_runtime::{ExecutionContext, ExecutionHost, Runtime};
use serde_json::{Value, json};
use std::{
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};
use tokio::{
    runtime::Handle,
    sync::{Mutex, SemaphorePermit},
};
use tokio_util::sync::CancellationToken;

pub(super) struct Delegate {
    remote: Mcp,
    nested: NestedTools,
}

impl Delegate {
    pub(super) fn new(remote: Mcp, nested: NestedTools) -> Self {
        Self { remote, nested }
    }
}

impl CodeModeSessionDelegate for Delegate {
    fn invoke_tool<'a>(
        &'a self,
        call: CodeModeNestedToolCall,
        cancel: CancellationToken,
    ) -> ToolInvocationFuture<'a> {
        Box::pin(async move {
            let mut remote = self.remote.clone();
            self.nested
                .call_cancellable(
                    &mut remote,
                    &call.tool_name.name,
                    call.input.unwrap_or_else(|| json!({})),
                    cancel,
                )
                .await
                .map(CodeModeToolResult::McpCallToolResult)
                .map_err(|_| {
                    "MCP call did not complete. Check remote state before retrying.".into()
                })
        })
    }
    fn notify<'a>(
        &'a self,
        call_id: String,
        _: CellId,
        message: String,
        cancel: CancellationToken,
    ) -> NotificationFuture<'a> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err("Stopped".into());
            }
            self.nested
                .notify(&call_id, message)
                .await
                .map_err(|_| "Notification unavailable".into())
        })
    }
    fn cell_closed(&self, _: &CellId) {}
}

// Keep worker signals and unread output in the session. A reference to the
// host would retain the worker permit after a cell has finished.
#[derive(Clone, Default)]
pub(super) struct Worker {
    pub stop: CancellationToken,
    pub closed: CancellationToken,
    pub exited: CancellationToken,
    pub buffered: std::collections::VecDeque<Vec<mcp_js_runtime::Event>>,
}

pub(super) struct Host {
    pub worker: Worker,
    runtime: Runtime,
    pipes: Option<Arc<Mutex<PipeRegistry>>>,
    draft: Arc<Draft>,
    large_seed: Option<String>,
    delegate: Arc<dyn CodeModeSessionDelegate>,
    tools: Vec<ToolDefinition>,
    executor: Handle,
    id: OnceLock<CellId>,
    // Shared with run_js. Only releasing on worker exit bounds resources
    // even if the turn is interrupted while QuickJS is unwinding.
    permit: Option<SemaphorePermit<'static>>,
}
impl Host {
    pub(super) fn new(
        runtime: Runtime,
        tools: Vec<ToolDefinition>,
        delegate: Arc<dyn CodeModeSessionDelegate>,
        draft: Arc<Draft>,
        large_seed: Option<String>,
        pipes: Option<Arc<Mutex<PipeRegistry>>>,
    ) -> Result<Self, String> {
        let permit = quickjs::WORKERS
            .try_acquire()
            .map_err(|_| "QuickJS workers are busy")?;
        Ok(Self {
            worker: Worker::default(),
            runtime,
            pipes,
            draft,
            large_seed,
            delegate,
            tools,
            executor: Handle::current(),
            id: OnceLock::new(),
            permit: Some(permit),
        })
    }
    pub(super) fn started(&self, id: CellId) {
        let _ = self.id.set(id);
    }

    // ExecutionHost is synchronous and runs outside the Tokio pool. Wake the
    // async delegate for cancellation without cancelling an observation yield.
    fn dispatch<V, T: Future<Output = Result<V, String>>>(
        &self,
        ctx: &ExecutionContext,
        f: impl FnOnce(CancellationToken) -> T,
    ) -> Result<V, String> {
        if ctx.is_cancelled() || self.worker.stop.is_cancelled() || Instant::now() >= ctx.deadline {
            return Err("Cell stopped".into());
        }
        let cancel = self.worker.stop.child_token();
        self.executor.block_on(async {
            let pending = f(cancel.clone());
            tokio::pin!(pending);
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {}
                _ = tokio::time::sleep_until(ctx.deadline.into()) => {cancel.cancel();}
                result = &mut pending => return result,
            }
            // Give a cancelled MCP request time to report its final item.
            tokio::time::timeout(Duration::from_millis(500), pending)
                .await
                .map_err(|_| "Cell callback stopped".to_owned())?
        })
    }
}
impl Drop for Host {
    fn drop(&mut self) {
        if let Some(id) = self.id.get() {
            self.delegate.cell_closed(id);
        }
        drop(self.permit.take());
        self.worker.closed.cancel();
    }
}
impl ExecutionHost for Host {
    fn list_tools(&self, _: &ExecutionContext) -> Result<Vec<Value>, String> {
        let mut tools: Vec<_> = self
            .tools
            .iter()
            .map(|t| {
                let mut v =
                    json!({"name":t.name,"description":t.description,"inputSchema":t.input_schema});
                if let Some(schema) = &t.output_schema {
                    v["outputSchema"] = schema.clone();
                }
                v
            })
            .collect();
        if self.pipes.is_some() && tools.len() + 4 <= 256 {
            // Pipe operations ride the host catalog but stay out of
            // tools/ALL_TOOLS; pipe.js wraps them as the codex global.
            tools.extend(crate::pipe::definitions());
        }
        if self.large_seed.is_some() {
            tools.push(json!({
                "name": "__codex_read_snapshot",
                "inputSchema":{"type":"object","properties":{},"additionalProperties":false}
            }));
            // Preserve the state read even when the remote catalog cannot
            // fit. Never silently expose a partial set of remote tools.
            let page = json!({"tools": &tools});
            if tools.len() > 256 || page.to_string().len() > 1024 * 1024 {
                tools.drain(..tools.len() - 1);
            }
        }
        Ok(tools)
    }

    fn call_tool(&self, name: &str, args: Value, ctx: &ExecutionContext) -> Result<Value, String> {
        if crate::pipe::handles(name) {
            let pipes = self.pipes.clone().ok_or("Tool unavailable")?;
            let name = name.to_owned();
            let deadline = ctx.deadline;
            return self.dispatch(ctx, |_| async move {
                Ok(pipes.lock().await.call(&name, args, deadline).await)
            });
        }
        if name == "__codex_read_snapshot" {
            let value = self.large_seed.as_ref().ok_or("No snapshot")?;
            return Ok(json!({"content":[{"type":"text","text":value}]}));
        }
        let tool = self
            .tools
            .iter()
            .find(|t| t.name == name)
            .ok_or("Tool unavailable")?;
        let call = CodeModeNestedToolCall {
            cell_id: CellId::new(ctx.execution_id.clone()),
            runtime_tool_call_id: uuid::Uuid::new_v4().to_string(),
            tool_name: tool.tool_name.clone(),
            tool_kind: tool.kind,
            input: Some(args),
        };
        self.dispatch(ctx, |cancel| self.delegate.invoke_tool(call, cancel))
            .map(CodeModeToolResult::into_json)
    }
    fn notify(&self, message: &str, ctx: &ExecutionContext) -> bool {
        if message == "exit:" {
            // Ask the engine to interrupt the cell even when guest code
            // catches the JS exception. Preserve all preceding output.
            self.worker.exited.cancel();
            let _ = self.runtime.cancel_execution(&ctx.execution_id);
            return true;
        }
        if message == "yield:" || message.starts_with("media:") {
            // Let the engine buffer this notification in emission order.
            return false;
        }
        // Consume private state events even on rejection. Returning false
        // would replay guest data as a public notification on the next wait.
        let Some(message) = message.strip_prefix("notify:") else {
            self.draft.write(message, ctx);
            return true;
        };
        self.dispatch(ctx, |cancel| {
            self.delegate.notify(
                ctx.call_id.clone(),
                CellId::new(ctx.execution_id.clone()),
                message.to_owned(),
                cancel,
            )
        })
        .is_ok()
    }
}
