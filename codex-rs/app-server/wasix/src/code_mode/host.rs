//! Callbacks from the runtime's own worker threads to the parent Codex turn.
use crate::{mcp::Mcp, quickjs};
use codex_code_mode_protocol::{
    CellId, CodeModeNestedToolCall, CodeModeSessionDelegate, CodeModeToolResult,
    NotificationFuture, ToolDefinition, ToolInvocationFuture,
};
use codex_core::NestedTools;
use mcp_js_runtime::cells::{CellContext, CellHost};
use serde_json::{Value, json};
use std::{
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};
use tokio::{runtime::Handle, sync::SemaphorePermit};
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

// Keep only cancellation signals in the session. A strong reference to the
// host would retain the worker permit after a cell has finished.
#[derive(Clone, Default)]
pub(super) struct Worker {
    pub stop: CancellationToken,
    pub closed: CancellationToken,
}

pub(super) struct Host {
    pub worker: Worker,
    delegate: Arc<dyn CodeModeSessionDelegate>,
    tools: Vec<ToolDefinition>,
    executor: Handle,
    id: OnceLock<CellId>,
    // Shared with run_js. Only releasing on worker exit bounds resources
    // even if the turn is interrupted while QuickJS is unwinding.
    _permit: SemaphorePermit<'static>,
}
impl Host {
    pub(super) fn new(
        tools: Vec<ToolDefinition>,
        delegate: Arc<dyn CodeModeSessionDelegate>,
    ) -> Result<Self, String> {
        let permit = quickjs::WORKERS
            .try_acquire()
            .map_err(|_| "QuickJS workers are busy")?;
        Ok(Self {
            worker: Worker::default(),
            delegate,
            tools,
            executor: Handle::current(),
            id: OnceLock::new(),
            _permit: permit,
        })
    }
    pub(super) fn started(&self, id: CellId) {
        let _ = self.id.set(id);
    }

    // CellHost is synchronous and runs outside the Tokio pool. Wake the
    // async delegate for cancellation without cancelling an observation yield.
    fn dispatch<V, T: Future<Output = Result<V, String>>>(
        &self,
        ctx: &CellContext,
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
        self.worker.closed.cancel();
    }
}
impl CellHost for Host {
    fn list_tools(&self, _: &CellContext) -> Result<Vec<Value>, String> {
        Ok(self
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
            .collect())
    }

    fn call_tool(&self, name: &str, args: Value, ctx: &CellContext) -> Result<Value, String> {
        let tool = self
            .tools
            .iter()
            .find(|t| t.name == name)
            .ok_or("Tool unavailable")?;
        let call = CodeModeNestedToolCall {
            cell_id: CellId::new(ctx.cell_id.clone()),
            runtime_tool_call_id: uuid::Uuid::new_v4().to_string(),
            tool_name: tool.tool_name.clone(),
            tool_kind: tool.kind,
            input: Some(args),
        };
        self.dispatch(ctx, |cancel| self.delegate.invoke_tool(call, cancel))
            .map(CodeModeToolResult::into_json)
    }
    fn notify(&self, message: &str, ctx: &CellContext) -> bool {
        self.dispatch(ctx, |cancel| {
            self.delegate.notify(
                ctx.call_id.clone(),
                CellId::new(ctx.cell_id.clone()),
                message.to_owned(),
                cancel,
            )
        })
        .is_ok()
    }
}
