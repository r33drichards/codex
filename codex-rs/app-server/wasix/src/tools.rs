//! One bounded tool set per parent turn. Child turns get the MCP catalog only.
use crate::{agents::Agents, extensions, mcp::Mcp, model::Provider, quickjs, thread::Thread};
use anyhow::{Result, ensure};
use codex_core::{NestedTools, RemoteTools};
use codex_protocol::ThreadId;
use serde_json::{Value, json};

pub struct Tools<'a> {
    parent: ThreadId,
    remote: &'a mut Mcp,
    agents: Agents,
}

impl<'a> Tools<'a> {
    pub fn new(remote: &'a mut Mcp, provider: &Provider, thread: &Thread) -> Self {
        Self {
            parent: thread.core.id,
            remote,
            agents: Agents::new(provider, &thread.core.hooks),
        }
    }
}

impl RemoteTools for Tools<'_> {
    fn definitions(&self) -> Vec<Value> {
        let mut definitions = self.remote.definitions();
        definitions.extend(self.agents.definitions());
        definitions.extend(extensions::definition());
        if quickjs::enabled() {
            definitions.push(quickjs::definition());
        }
        definitions
    }

    fn server(&self, name: &str) -> Option<&str> {
        self.remote.server(name)
    }

    fn resolve(&self, name: &str) -> Option<&str> {
        if self.agents.handles(name) || dynamic_tool(name) {
            // Only used to mark a resolved host function. These functions
            // bypass MCP conversion and cannot target a remote server.
            Some("host")
        } else {
            self.remote.resolve(name)
        }
    }

    fn local_item(&self, id: &str, name: &str, args: &Value, done: Option<bool>) -> Option<Value> {
        if self.agents.handles(name) {
            return Some(self.agents.item(self.parent, id, name, args, done));
        }
        dynamic_tool(name).then(|| {
            let status = match done {
                None => "inProgress",
                Some(true) => "completed",
                Some(false) => "failed",
            };
            json!({"id":id, "type":"dynamicToolCall", "namespace":null, "tool":name,
                "arguments":args, "status":status, "contentItems":null,
                "success":done, "durationMs":null})
        })
    }

    async fn call_host(
        &mut self,
        name: &str,
        args: Value,
        nested: &mut NestedTools<'_>,
    ) -> Result<Value> {
        if name == quickjs::TOOL && quickjs::enabled() {
            return quickjs::execute(args, self.remote, nested).await;
        }
        self.call(name, args).await
    }

    async fn call(&mut self, name: &str, args: Value) -> Result<Value> {
        if self.agents.handles(name) {
            self.agents.call(name, args).await
        } else if extensions::enabled() && name == extensions::TOOL {
            let result = extensions::call(args)?;
            ensure!(
                result["isError"] != true && result["content"][0]["text"].is_string(),
                "unable to load skill"
            );
            Ok(result["content"][0]["text"].clone())
        } else {
            RemoteTools::call(self.remote, name, args).await
        }
    }
}

fn dynamic_tool(name: &str) -> bool {
    (name == quickjs::TOOL && quickjs::enabled())
        || (name == extensions::TOOL && extensions::enabled())
}
