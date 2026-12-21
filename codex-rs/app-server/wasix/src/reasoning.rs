//! Per-turn inference policy. Only the effort and clock state cross a checkpoint.
//! Each sampling request is built afresh, so guidance never accumulates in history.
use anyhow::{Context, Result, ensure};
use chrono::DateTime;
use codex_protocol::openai_models::PersistentTurnBudget;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{env, sync::LazyLock};

#[derive(Deserialize)]
struct Policy {
    ultra: Effort,
    instructions: String,
    budget: PersistentTurnBudget,
}

static ASTRA: LazyLock<Policy> = LazyLock::new(|| {
    serde_json::from_slice(include_bytes!(concat!(
        std::env!("OUT_DIR"),
        "/astra-policy.json"
    )))
    .expect("invalid bundled Astra policy")
});

/// Expose just Astra's public presets. In particular, "disabled" is an internal
/// Responses alias, not a way for an inbound request to select persistent mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Effort {
    Low,
    Medium,
    High,
    XHigh,
    Max,
    Ultra,
    Persistent,
}

impl Effort {
    pub(crate) fn parse(value: &Value) -> Result<Option<Self>> {
        ensure!(
            value.is_null() || value.is_string(),
            "expected reasoning effort"
        );
        Ok(serde_json::from_value(value.clone())?)
    }

    pub(crate) fn configured() -> Result<Option<Self>> {
        // Validate overrides before binding the listener, even for opt-in turns.
        Budget::configured(0)?;
        Ok(crate::discovery::saved_effort()?.or(Self::deployed()?))
    }

    pub(crate) fn deployed() -> Result<Option<Self>> {
        match env::var("CODEX_REASONING_EFFORT") {
            Err(env::VarError::NotPresent) => Ok(None),
            value => Self::parse(&Value::String(value?)).context("invalid CODEX_REASONING_EFFORT"),
        }
    }

    fn wire(self) -> Value {
        // Mirror ModelInfo::resolve_reasoning_effort for the bundled Astra profile.
        match self {
            Self::Persistent => json!("disabled"),
            Self::Ultra => json!(ASTRA.ultra),
            preset => json!(preset),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Budget {
    anchor: i64,
    seconds: u32,
    refresh: u32,
}

fn env_seconds(name: &str, default: u32) -> Result<u32> {
    match env::var(name) {
        Err(env::VarError::NotPresent) => Ok(default),
        value => value?.parse().with_context(|| format!("invalid {name}")),
    }
}

impl Budget {
    fn configured(anchor: i64) -> Result<Self> {
        let seconds = env_seconds(
            "CODEX_PERSISTENT_BUDGET_SECONDS",
            ASTRA.budget.budget_seconds,
        )?;
        ensure!(
            seconds > 0,
            "CODEX_PERSISTENT_BUDGET_SECONDS must be positive"
        );
        let refresh = env_seconds(
            "CODEX_PERSISTENT_REFRESH_SECONDS",
            ASTRA
                .budget
                .effective_refresh_interval_seconds()
                .unwrap_or(0),
        )?;
        Ok(Self {
            anchor,
            seconds,
            refresh,
        })
    }

    fn render(&mut self, now: i64, base: &str) -> Result<String> {
        ensure!(self.seconds > 0, "invalid checkpoint budget");
        // Like native Codex, renew once at the next model request. A long gap
        // or a process restart cannot earn multiple renewals or reset runtime limits.
        if self.refresh > 0 && now.saturating_sub(self.anchor) >= i64::from(self.refresh) {
            self.anchor = now;
        }
        let deadline = self
            .anchor
            .checked_add(i64::from(self.seconds))
            .context("deadline overflow")?;
        let deadline = ASTRA
            .budget
            .deadline_template
            .replace("{{ deadline }}", &utc(deadline)?);
        let refresh = if self.refresh == 0 {
            "The deadline is fixed for this turn.".to_owned()
        } else {
            format!(
                "The deadline renews on the first model request at least {} seconds after the last start or renewal.",
                self.refresh
            )
        };
        Ok(format!(
            "{base}\n\n<persistent_mode>\n{}\n\n\
             Stay within the user's authorization and the available tools. \
             Never create automations to keep this turn alive. \
             If you need an unavailable capability, report the blocker.\n</persistent_mode>\n\
             <developer_instructions>{}\n{refresh}</developer_instructions>\n{deadline}\n\
             <current_time_reminder>It is {}.</current_time_reminder>",
            ASTRA.instructions,
            ASTRA.budget.instructions,
            utc(now)?
        ))
    }
}

fn utc(seconds: i64) -> Result<String> {
    Ok(DateTime::from_timestamp_secs(seconds)
        .context("persistent time out of range")?
        .format("%Y-%m-%d %H:%M:%S UTC")
        .to_string())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Reasoning {
    effort: Option<Effort>,
    budget: Option<Budget>,
}

impl Reasoning {
    pub(crate) fn new(effort: Option<Effort>, now: i64) -> Result<Self> {
        let budget = (effort == Some(Effort::Persistent))
            .then(|| Budget::configured(now))
            .transpose()?;
        Ok(Self { effort, budget })
    }

    pub(crate) fn effort(&self) -> Option<Effort> {
        self.effort
    }

    pub(crate) fn apply(&mut self, prompt: &mut Value, now: i64) -> Result<()> {
        ensure!(
            self.budget.is_some() == (self.effort == Some(Effort::Persistent)),
            "inconsistent reasoning checkpoint"
        );
        let Some(effort) = self.effort else {
            return Ok(());
        };
        if let Some(budget) = &mut self.budget {
            let base = prompt["instructions"]
                .as_str()
                .context("missing instructions")?;
            prompt["instructions"] = Value::String(budget.render(now, base)?);
        }
        let reasoning = prompt
            .as_object_mut()
            .context("invalid model request")?
            .entry("reasoning")
            .or_insert(Value::Null);
        if reasoning.is_null() {
            *reasoning = json!({});
        }
        reasoning
            .as_object_mut()
            .context("invalid reasoning")?
            .insert("effort".into(), effort.wire());
        ensure!(
            serde_json::to_vec(prompt)?.len() <= 4 * 1024 * 1024,
            codex_core::SampleLimit::Context
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request() -> Value {
        json!({"instructions": "Operator policy", "input": [], "reasoning": null})
    }

    fn persistent(seconds: u32, refresh: u32) -> Reasoning {
        Reasoning {
            effort: Some(Effort::Persistent),
            budget: Some(Budget {
                anchor: 0,
                seconds,
                refresh,
            }),
        }
    }

    #[test]
    fn accepted_efforts_have_explicit_wire_values() -> Result<()> {
        for (preset, expected) in [
            ("low", "low"),
            ("medium", "medium"),
            ("high", "high"),
            ("xhigh", "xhigh"),
            ("max", "max"),
            ("ultra", "xhigh"),
            ("persistent", "disabled"),
        ] {
            let effort = Effort::parse(&json!(preset))?.unwrap();
            assert_eq!(effort.wire(), expected);
        }
        for bad in [
            json!("disabled"),
            json!("urgent"),
            json!(""),
            json!(1),
            json!({"low":null}),
        ] {
            assert!(Effort::parse(&bad).is_err());
        }
        Ok(())
    }

    #[test]
    fn unset_preserves_provider_defaults_and_ordinary_effort_preserves_context() -> Result<()> {
        let mut prompt = request();
        Reasoning::new(Effort::parse(&Value::Null)?, 0)?.apply(&mut prompt, 0)?;
        assert_eq!(prompt, request());
        prompt["reasoning"] = json!({"context":"all_turns"});
        Reasoning::new(Some(Effort::High), 0)?.apply(&mut prompt, 0)?;
        assert_eq!(
            prompt["reasoning"],
            json!({"effort":"high","context":"all_turns"})
        );
        assert_eq!(prompt["instructions"], "Operator policy");
        Ok(())
    }

    #[test]
    fn renewal_uses_the_next_actual_sample_even_after_restart_or_a_long_gap() -> Result<()> {
        let mut policy = persistent(
            ASTRA.budget.budget_seconds,
            ASTRA.budget.effective_refresh_interval_seconds().unwrap(),
        );
        for (now, expected) in [
            (0, "1970-01-02 00:00:00 UTC"),
            (43_199, "1970-01-02 00:00:00 UTC"),
            (43_200, "1970-01-02 12:00:00 UTC"),
            (86_399, "1970-01-02 12:00:00 UTC"),
            (259_205, "1970-01-05 00:00:05 UTC"),
        ] {
            policy = serde_json::from_value(serde_json::to_value(&policy)?)?;
            let mut prompt = request();
            policy.apply(&mut prompt, now)?;
            let instructions = prompt["instructions"].as_str().unwrap();
            assert!(instructions.starts_with("Operator policy\n\n<persistent_mode>"));
            assert!(instructions.contains("## Follow-through"));
            assert!(instructions.contains(&format!("The task deadline is {expected}.")));
            assert!(instructions.contains(&format!("<current_time_reminder>It is {}.", utc(now)?)));
            assert_eq!(prompt["reasoning"]["effort"], "disabled");
        }
        Ok(())
    }

    #[test]
    fn zero_refresh_is_fixed_and_overrides_never_claim_native_durations_or_tools() -> Result<()> {
        let mut policy = persistent(30, 0);
        let mut prompt = request();
        policy.apply(&mut prompt, 90)?;
        let text = prompt["instructions"].as_str().unwrap();
        assert!(text.contains("The task deadline is 1970-01-01 00:00:30 UTC."));
        for stale in [
            "24-hour",
            "12 hours",
            "clock.curr_time",
            "update_up_next",
            "send_message_to_user_async",
        ] {
            assert!(!text.contains(stale));
        }
        Ok(())
    }

    #[test]
    fn invalid_checkpoint_cannot_silently_disable_budget() {
        let mut malformed = persistent(100, 10);
        malformed.budget = None;
        assert!(malformed.apply(&mut request(), 0).is_err());
        assert!(persistent(0, 0).apply(&mut request(), 0).is_err());
        assert!(persistent(100, 0).apply(&mut request(), i64::MAX).is_err());
    }
}
