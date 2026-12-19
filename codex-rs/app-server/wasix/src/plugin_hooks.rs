//! Declarative hooks for operator-mounted plugins. No command interpreter,
//! path lookup or transmission of prompt/tool contents to external handlers.
use anyhow::{Result, ensure};
use codex_hooks::{HookResult, Hooks, lifecycle::HookEventName};
use serde::Deserialize;
use serde_json::Value;
use std::sync::Arc;

#[derive(Deserialize, Default)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
struct Policy {
    instructions: String,
    deny_tools: Vec<String>,
}

pub fn validate(manifest: &Value) -> Result<()> {
    if let Some(raw) = manifest.get("wasixHooks") {
        let policy = Policy::deserialize(raw)?;
        ensure!(
            policy.instructions.len() <= 4096
                && policy.deny_tools.len() <= 64
                && policy.deny_tools.iter().all(|name| !name.is_empty()
                    && name.len() <= 128
                    && !name.chars().any(char::is_whitespace)),
            "invalid plugin hooks"
        );
    }
    Ok(())
}

fn policies() -> impl Iterator<Item = Policy> {
    crate::extensions::active_manifests()
        .into_iter()
        .filter_map(|(_, manifest)| {
            // All manifests are validated before publication.
            manifest
                .get("wasixHooks")
                .map(|raw| Policy::deserialize(raw).expect("validated plugin hooks"))
        })
}

pub fn instructions() -> Option<String> {
    let mut text = crate::thread::operator_instructions().unwrap_or_default();
    for policy in policies() {
        if !policy.instructions.trim().is_empty() {
            if !text.is_empty() {
                text.push_str("\n\n");
            }
            text.push_str(&policy.instructions);
        }
    }
    (!text.is_empty()).then_some(text)
}

pub fn register(hooks: &mut Hooks) {
    hooks.lifecycle.register(
        HookEventName::PreToolUse,
        Arc::new(|payload| {
            Box::pin(async move {
                let denied =
                    policies().any(|p| p.deny_tools.iter().any(|t| payload["tool_name"] == *t));
                if denied {
                    HookResult::FailedAbort(std::io::Error::other("Tool blocked by plugin").into())
                } else {
                    HookResult::Success
                }
            })
        }),
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn only_declarative_hooks_are_accepted() {
        assert!(
            validate(&json!({"wasixHooks":{"instructions":"Be concise","denyTools":["run_js"]}}))
                .is_ok()
        );
        for hooks in [
            json!({"command":"script"}),
            json!({"denyTools":[""]}),
            json!({"instructions":"X".repeat(4097)}),
        ] {
            assert!(validate(&json!({"wasixHooks":hooks})).is_err());
        }
    }
}
