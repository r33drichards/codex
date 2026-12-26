//! One bounded tool set per parent turn. Children get MCP and bounded delegation.
mod report;
use crate::{
    agents::Agents,
    code_mode::CodeMode,
    extensions,
    extensions::{author, scripts},
    mcp::Mcp,
    model::Provider,
    pipe::SelfPipe,
    quickjs,
    recovery::Execution,
    thread::Thread,
};
use anyhow::{Result, ensure};
use codex_core::{NestedTools, RemoteTools, TurnProgress};
use codex_protocol::ThreadId;
use serde_json::{Value, json};

type FollowUps<'a> = Box<
    dyn FnMut(&[String]) -> Result<Vec<(String, codex_protocol::models::ResponseItem)>> + Send + 'a,
>;

pub struct Tools<'a> {
    follow_ups: Option<FollowUps<'a>>,
    parent: ThreadId,
    store: Option<crate::storage::Store>,
    turn: String,
    pipes: Option<SelfPipe>,
    remote: Mcp,
    agents: Agents,
    run: &'a mut Execution,
    code_mode: CodeMode,
    selected_skills: scripts::Selection,
}

impl<'a> Tools<'a> {
    pub fn new(
        remote: &Mcp,
        provider: &Provider,
        thread: &Thread,
        // Muse: the running turn's model, inherited by child agents
        // (an explicit turn/start selection is not on the thread yet).
        model: &str,
        turn: &str,
        run: &'a mut Execution,
    ) -> Result<Self> {
        let guard = run.guard(thread);
        let mut remote = remote.clone();
        remote.set_guard(guard.clone());
        let mut agents = Agents::new(provider, thread, model, guard, &remote);
        if run.submissions() > 0 {
            agents.restore_submissions(run.submissions())?;
        }
        // The pipe connects back to this server with the parent
        // connection's provider, storage and hooks. No credential crosses
        // into the guest; opening is authorized by the operator opt-in.
        let pipes = quickjs::pipe_enabled().then(|| {
            SelfPipe::server(
                provider.clone(),
                thread.store.clone(),
                thread.core.hooks.clone(),
            )
        });
        Ok(Self {
            follow_ups: None,
            parent: thread.core.id,
            store: thread.store.clone().filter(|_| report::enabled()),
            turn: turn.to_owned(),
            pipes: pipes.clone(),
            selected_skills: scripts::Selection::default(),
            remote,
            code_mode: CodeMode::new(thread.begin_code_mode(), pipes),
            agents,
            run,
        })
    }

    pub(crate) fn set_follow_ups(
        &mut self,
        source: impl FnMut(&[String]) -> Result<Vec<(String, codex_protocol::models::ResponseItem)>>
        + Send
        + 'a,
    ) {
        self.follow_ups = Some(Box::new(source));
    }
}

impl RemoteTools for Tools<'_> {
    fn select_skills(&mut self, input: &[Value]) -> bool {
        self.selected_skills.extend(input)
    }

    fn resume_progress(&self) -> Option<TurnProgress> {
        self.run.progress()
    }

    fn needs_checkpoint(&self) -> bool {
        self.run.durable()
    }

    fn prepare_sample(&mut self, prompt: &mut Value, progress: &TurnProgress) -> Result<()> {
        let snapshot = if !self.run.durable() {
            Ok(None)
        } else if self.agents.can_checkpoint() {
            self.code_mode.checkpoint()
        } else {
            Err(anyhow::anyhow!("active subagents"))
        };
        self.run
            .prepare(prompt, progress, snapshot, self.agents.submission_count())
    }

    fn prepare_mcp_batch(
        &mut self,
        output: &[codex_protocol::models::ResponseItem],
        public: Vec<Value>,
    ) {
        self.run.prepare_mcp_batch(output, public);
    }

    fn prepare_step(
        &mut self,
        output: &[codex_protocol::models::ResponseItem],
        public: Vec<Value>,
    ) {
        self.run.prepare_step(output, public);
    }

    fn record_step_answer(
        &mut self,
        answer: &codex_protocol::models::ResponseItem,
    ) -> Result<()> {
        self.run.record_step_answer(answer)
    }

    fn before_tool_item(&mut self, item: &Value) -> Result<()> {
        self.run.before_tool_item(item)
    }

    fn mcp_outcome_unknown(&self, error: &anyhow::Error) -> bool {
        error.is::<crate::mcp::UnconfirmedCall>() && self.run.aborted_recovery()
    }

    fn record_mcp_result(
        &mut self,
        id: &str,
        result: Option<&codex_protocol::mcp::CallToolResult>,
    ) -> Result<()> {
        self.run.record_mcp_result(id, result)
    }

    fn before_tools(&mut self) -> Result<()> {
        self.run.before_effects()
    }

    fn take_follow_ups(
        &mut self,
        consumed: &[String],
    ) -> Result<Vec<(String, codex_protocol::models::ResponseItem)>> {
        match &mut self.follow_ups {
            Some(source) => source(consumed),
            None => Ok(Vec::new()),
        }
    }

    fn definitions(&self) -> Vec<Value> {
        let mut definitions = self.remote.definitions();
        definitions.extend(self.agents.definitions());
        definitions.extend(extensions::definition());
        definitions.extend(author::definitions());
        if self.store.is_some() {
            definitions.push(report::definition());
        }
        definitions.extend(scripts::definition(&self.selected_skills));
        if quickjs::enabled() {
            definitions.push(quickjs::definition());
        }
        if quickjs::cells_enabled() {
            definitions.extend(CodeMode::definitions());
        }
        definitions
    }

    async fn finish(&mut self) -> Result<()> {
        self.code_mode.finish().await?;
        self.agents.park();
        Ok(())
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
        call_id: &str,
        name: &str,
        args: Value,
        nested: &mut NestedTools,
        fork: Option<Vec<codex_protocol::models::ResponseItem>>,
    ) -> Result<Value> {
        self.run.record_dispatch(name)?;
        let result = if self.agents.handles(name) {
            self.agents.call(name, args, fork).await
        } else if CodeMode::handles(name) && quickjs::cells_enabled() {
            self.code_mode
                .call(call_id, name, args, &self.remote, nested)
                .await
        } else if name == report::TOOL && report::enabled() {
            match &self.store {
                Some(store) => report::enqueue(store, self.parent, &self.turn, args, crate::millis()),
                None => Err(anyhow::anyhow!("durable storage required")),
            }
        } else if author::handles(name) {
            author::call(name, args)
        } else if name == scripts::TOOL {
            scripts::run(
                &args,
                &mut self.remote,
                Some((&self.selected_skills, nested)),
            )
            .await
        } else if name == quickjs::TOOL && quickjs::enabled() {
            quickjs::execute(args, &mut self.remote, nested, self.pipes.clone()).await
        } else {
            // `call` records its own dispatch and return.
            return self.call(name, args).await;
        };
        if !result
            .as_ref()
            .is_err_and(|error| error.is::<crate::mcp::UnconfirmedCall>())
        {
            self.run.record_dispatch_returned(name);
        }
        result
    }

    async fn call(&mut self, name: &str, args: Value) -> Result<Value> {
        if self.agents.handles(name) {
            self.agents.call(name, args, None).await
        } else if extensions::enabled() && name == extensions::TOOL {
            let result = extensions::call(args)?;
            ensure!(
                result["isError"] != true && result["content"][0]["text"].is_string(),
                "unable to load skill"
            );
            Ok(result["content"][0]["text"].clone())
        } else {
            self.run.record_dispatch(name)?;
            let result = match RemoteTools::call(&mut self.remote, name, args).await {
                Err(error) if self.run.durable() && error.is::<crate::mcp::ApprovalMissing>() => {
                    Ok(json!({"isError":true, "content":[{
                        "type":"text","text":"MCP call not approved. No request sent."
                    }]}))
                }
                result => result,
            };
            if !result
                .as_ref()
                .is_err_and(|error| error.is::<crate::mcp::UnconfirmedCall>())
            {
                self.run.record_dispatch_returned(name);
            }
            result
        }
    }
}

fn dynamic_tool(name: &str) -> bool {
    (name == quickjs::TOOL && quickjs::enabled())
        || (CodeMode::handles(name) && quickjs::cells_enabled())
        || (name == scripts::TOOL && quickjs::skill_scripts_enabled())
        || author::handles(name)
        || (name == report::TOOL && report::enabled())
        || (name == extensions::TOOL && extensions::enabled())
}
