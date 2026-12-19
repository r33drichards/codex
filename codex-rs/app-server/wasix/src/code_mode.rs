//! The native Code Mode session protocol with an in-process QuickJS provider.
//! A thread may retain yielded cells. Only explicit JSON values survive restart.
mod draft;
mod host;
mod session;
mod spec;

use crate::{mcp::Mcp, pipe::SelfPipe, thread::CodeModeState};
use codex_code_mode_protocol::{
    CodeModeSession, CodeModeSessionProvider, CodeModeToolKind, PUBLIC_TOOL_NAME, RuntimeResponse,
    ToolDefinition, WAIT_TOOL_NAME, normalize_code_mode_identifier,
};
use codex_core::NestedTools;
use codex_protocol::ToolName;
use serde_json::{Value, json};
use std::{collections::HashSet, sync::Arc, time::Instant};

// A session belongs to one open thread. The adapter does not hold a
// reference back to the state that parks it between turns.
pub(crate) type ParkedSession = std::sync::Mutex<Option<Arc<session::Adapter>>>;

pub struct CodeMode {
    provider: session::Provider,
    session: Option<Arc<dyn CodeModeSession>>,
}

impl CodeMode {
    pub fn new(state: Arc<CodeModeState>, pipes: Option<SelfPipe>) -> Self {
        let provider = session::Provider::new(state, pipes);
        let session = provider.resume();
        Self { provider, session }
    }

    pub fn definitions() -> [Value; 2] {
        spec::definitions()
    }
    pub fn handles(name: &str) -> bool {
        matches!(name, PUBLIC_TOOL_NAME | WAIT_TOOL_NAME)
    }

    /// The JSON store is the only part of the session that survives a restart.
    pub fn checkpoint(&self) -> anyhow::Result<Option<Value>> {
        self.session
            .as_ref()
            .map(|_| self.provider.checkpoint())
            .transpose()
    }

    pub async fn finish(&mut self) -> anyhow::Result<()> {
        if let Some(session) = self.session.take() {
            self.provider.stage()?;
            drop(session);
        }
        Ok(())
    }

    pub async fn call(
        &mut self,
        id: &str,
        name: &str,
        args: Value,
        remote: &Mcp,
        nested: &NestedTools,
    ) -> anyhow::Result<Value> {
        let start = Instant::now();
        let tools = if name == PUBLIC_TOOL_NAME {
            catalog(remote)
        } else {
            vec![]
        };
        let result: Result<_, String> = async {
            let request = spec::parse(id, name, args, tools)?;
            if self.session.is_none() {
                self.session = Some(self.provider.create_session().await?);
            }
            let session = self.session.as_ref().ok_or("Code Mode unavailable")?;
            match request {
                spec::Request::Exec(request) => {
                    let limit = request.max_output_tokens;
                    let delegate = Arc::new(host::Delegate::new(remote.clone(), nested.clone()));
                    let cell = session.execute(request, delegate, None).await?;
                    Ok((cell.initial_response().await?, limit))
                }
                spec::Request::Wait(request) => {
                    let limit = request.max_output_tokens;
                    Ok((session.wait(request, None).await?.into(), limit))
                }
                spec::Request::Terminate(request) => {
                    let limit = request.max_output_tokens;
                    Ok((session.terminate(request).await?.into(), limit))
                }
            }
        }
        .await;
        match result {
            Ok((response, limit)) => {
                let failed = matches!(
                    response,
                    RuntimeResponse::Result {
                        error_text: Some(_),
                        ..
                    }
                );
                let output = spec::render(response, start.elapsed(), limit);
                Ok(if failed {
                    json!({"error":output})
                } else {
                    output
                })
            }
            Err(message) => Ok(json!({"error": format!("Script failed\nOutput:\n{message}")})),
        }
    }
}

// Preserve the exact, allowlisted MCP binding for dispatch. JS identifier
// normalization can otherwise collapse distinct names such as a-b and a_b.
fn catalog(remote: &Mcp) -> Vec<ToolDefinition> {
    let mut used = HashSet::new();
    remote
        .guest_tools()
        .into_iter()
        .map(|mut tool| {
            let binding = tool["name"].as_str().unwrap_or_default();
            let base = normalize_code_mode_identifier(binding);
            let mut name = base.clone();
            let mut suffix = 2;
            while !used.insert(name.clone()) {
                name = format!("{base}_{suffix}");
                suffix += 1;
            }
            ToolDefinition {
                name,
                tool_name: ToolName::plain(binding),
                kind: CodeModeToolKind::Function,
                description: tool["description"].as_str().unwrap_or_default().to_owned(),
                signature: None,
                input_schema: Some(tool["inputSchema"].take()),
                input_schema_max_bytes: None,
                output_schema: tool.get_mut("outputSchema").map(Value::take),
            }
        })
        .collect()
}
