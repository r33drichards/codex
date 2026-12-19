//! thread/settings/update v2 (Muse): per-thread model + effort overlay.
//!
//! WASIX extension over upstream: `reasoningEffort` aliases `effort`
//! (conflicting values are rejected), and an explicit `null` model/effort
//! resets that field to the configured default instead of leaving it
//! unchanged. Omitted fields are unchanged; an empty patch is a no-op
//! with no notification. Other substantive fields are rejected rather
//! than acknowledged without effect. Durable updates publish a merged
//! pending-settings overlay consumed by the next successful turn commit;
//! ephemeral threads apply the patch in memory (see main/turn routing).
use crate::reasoning::Effort;
use crate::storage::Store;
use anyhow::{Context, Result, ensure};
use codex_protocol::ThreadId;
use serde_json::{Value, json};

/// One settings patch. Outer `None` leaves the field unchanged,
/// `Some(None)` resets it to the configured default, `Some(Some(_))`
/// selects a value.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Patch {
    pub model: Option<Option<String>>,
    pub effort: Option<Option<Effort>>,
}

impl Patch {
    pub(crate) fn is_empty(&self) -> bool {
        self.model.is_none() && self.effort.is_none()
    }

    /// Overlay `later` on `self`: fields present in `later` win, so the
    /// merged patch is the complete next-turn selection.
    pub(crate) fn merged(&self, later: &Patch) -> Patch {
        Patch {
            model: later.model.clone().or_else(|| self.model.clone()),
            effort: later.effort.or(self.effort),
        }
    }

    /// Effective (model, effort) when this patch is applied over a
    /// committed/base selection. Resets resolve against the configured
    /// defaults at apply time.
    pub(crate) fn effective(
        &self,
        base_model: Option<&str>,
        base_effort: Option<Effort>,
        default_model: &str,
    ) -> Result<(String, Option<Effort>)> {
        let model = match &self.model {
            None => base_model.unwrap_or(default_model).to_owned(),
            Some(None) => default_model.to_owned(),
            Some(Some(model)) => model.clone(),
        };
        let effort = match self.effort {
            None => base_effort,
            Some(None) => Effort::configured()?,
            Some(Some(effort)) => Some(effort),
        };
        Ok((model, effort))
    }
}

fn parse_effort_field(value: &Value) -> Result<Option<Effort>> {
    // Present field: null resets, a string selects, anything else fails
    // inside Effort::parse.
    Effort::parse(value)
}

/// Parse and validate params against the available-model allowlist.
/// Returns the thread ID and patch; the caller decides durable vs
/// ephemeral application.
pub(crate) fn parse(params: &Value, available: &[String]) -> Result<(ThreadId, Patch)> {
    let fields = params.as_object().context("missing parameters")?;
    for (key, value) in fields {
        match key.as_str() {
            "threadId" | "model" | "effort" | "reasoningEffort" => {}
            _ if value.is_null() => {}
            _ => anyhow::bail!("unsupported thread setting: {key}"),
        }
    }
    let raw = params["threadId"].as_str().context("missing thread ID")?;
    let id = ThreadId::from_string(raw)?;
    ensure!(id.to_string() == raw, "noncanonical ID");
    let model = match fields.get("model") {
        None => None,
        Some(Value::Null) => Some(None),
        Some(value) => {
            let model = value.as_str().context("model must be a string")?;
            ensure!(!model.trim().is_empty(), "empty model");
            ensure!(
                available.iter().any(|candidate| candidate == model),
                "model not available: {model}"
            );
            Some(Some(model.to_owned()))
        }
    };
    let effort = match (fields.get("effort"), fields.get("reasoningEffort")) {
        (None, None) => None,
        (Some(value), None) | (None, Some(value)) => Some(parse_effort_field(value)?),
        (Some(canonical), Some(alias)) => {
            let canonical = parse_effort_field(canonical)?;
            let alias = parse_effort_field(alias)?;
            ensure!(canonical == alias, "conflicting effort and reasoningEffort");
            Some(canonical)
        }
    };
    Ok((id, Patch { model, effort }))
}

/// Upstream `thread/settings/updated` notification carrying the full
/// ThreadSettings shape with WASIX's fixed values and the canonical
/// `effort` field.
pub(crate) fn notification(id: ThreadId, model: &str, effort: Option<Effort>) -> Value {
    let approval = if std::env::var("CODEX_MCP_APPROVALS").as_deref() == Ok("1") {
        "on-request"
    } else {
        "never"
    };
    json!({
        "method": "thread/settings/updated",
        "params": {
            "threadId": id,
            "threadSettings": {
                "disabledPluginIds": [],
                "cwd": "/",
                "environments": [],
                "approvalPolicy": approval,
                "approvalsReviewer": "user",
                "sandboxPolicy": {"type": "readOnly", "networkAccess": false},
                "activePermissionProfile": null,
                "model": model,
                "modelProvider": "openai",
                "serviceTier": null,
                "effort": effort,
                "summary": null,
                "collaborationMode": {
                    "mode": "default",
                    "settings": {
                        "model": model,
                        "reasoning_effort": effort,
                        "developer_instructions": null
                    }
                },
                "multiAgentMode": "explicitRequestOnly",
                "personality": null
            }
        }
    })
}

/// Durable update: merge the patch over any pending overlay above the
/// committed watermark, publish the complete patch as the next
/// generation, and return (result, notification). An empty patch
/// publishes nothing and yields no notification, but the thread must
/// still exist.
pub(crate) fn update(
    store: &Store,
    params: &Value,
    default_model: &str,
    available: &[String],
) -> Result<(Value, Option<Value>)> {
    update_with_base(store, params, default_model, available, None)
}

/// As `update`, but the notification's untouched fields inherit `base`
/// (the running turn's selection, which commits as the thread default)
/// instead of the last committed snapshot. Used mid-turn.
pub(crate) fn update_with_base(
    store: &Store,
    params: &Value,
    default_model: &str,
    available: &[String],
    base: Option<(String, Option<Effort>)>,
) -> Result<(Value, Option<Value>)> {
    let (id, patch) = parse(params, available)?;
    // Existing durable thread required. Ephemeral threads have no store
    // entry and are routed to their worker before reaching here.
    let snapshot = store.load(id).context("unknown thread")?;
    if patch.is_empty() {
        return Ok((json!({}), None));
    }
    let current = store
        .pending_settings(id, snapshot.settings_generation)?
        .map(|(_, pending)| pending)
        .unwrap_or_default();
    let merged = current.merged(&patch);
    store.publish_pending_settings(id, &merged)?;
    let (base_model, base_effort) = match base {
        Some((model, effort)) => (Some(model), effort),
        None => (
            snapshot.model.clone(),
            snapshot.effort.or(Effort::configured()?),
        ),
    };
    let (model, effort) = merged.effective(base_model.as_deref(), base_effort, default_model)?;
    Ok((json!({}), Some(notification(id, &model, effort))))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn available() -> Vec<String> {
        vec!["m".into(), "other".into()]
    }

    #[test]
    fn parse_alias_conflict_reset_and_validation() -> Result<()> {
        let id = ThreadId::new();
        // Alias alone, canonical alone, and agreeing pair all parse.
        for params in [
            json!({"threadId":id,"reasoningEffort":"high"}),
            json!({"threadId":id,"effort":"high"}),
            json!({"threadId":id,"effort":"high","reasoningEffort":"high"}),
        ] {
            let (_, patch) = parse(&params, &available())?;
            assert_eq!(patch.effort, Some(Some(Effort::High)));
            assert_eq!(patch.model, None);
        }
        // Conflicts, including reset-vs-value, are rejected.
        for params in [
            json!({"threadId":id,"effort":"high","reasoningEffort":"low"}),
            json!({"threadId":id,"effort":null,"reasoningEffort":"low"}),
            json!({"threadId":id,"effort":"disabled"}),
            json!({"threadId":id,"model":"nope"}),
            json!({"threadId":id,"model":""}),
            json!({"threadId":id,"model":3}),
            json!({"threadId":id,"cwd":"/tmp"}),
            json!({"threadId":id,"serviceTier":"fast"}),
        ] {
            assert!(parse(&params, &available()).is_err(), "{params}");
        }
        // Null resets are present-but-empty; omitted fields are unchanged;
        // null unsupported fields stay no-ops (v1 behavior).
        let (_, patch) = parse(
            &json!({"threadId":id,"model":null,"effort":null,"cwd":null}),
            &available(),
        )?;
        assert_eq!(patch, Patch { model: Some(None), effort: Some(None) });
        let (_, patch) = parse(&json!({"threadId":id}), &available())?;
        assert!(patch.is_empty());
        let (_, patch) = parse(&json!({"threadId":id,"model":"other"}), &available())?;
        assert_eq!(patch.model, Some(Some("other".into())));
        Ok(())
    }

    #[test]
    fn patch_merge_and_effective_resolution() -> Result<()> {
        let base = Patch {
            model: Some(Some("other".into())),
            effort: Some(Some(Effort::High)),
        };
        // Partial later patch keeps the earlier field; resets win.
        let merged = base.merged(&Patch {
            model: None,
            effort: Some(None),
        });
        assert_eq!(merged.model, Some(Some("other".into())));
        assert_eq!(merged.effort, Some(None));
        let (model, effort) = merged.effective(Some("committed"), Some(Effort::Low), "m")?;
        assert_eq!(model, "other");
        assert_eq!(effort, Effort::configured()?);
        // Model reset resolves to the configured default, independently
        // of the effort field.
        let reset = Patch {
            model: Some(None),
            effort: None,
        };
        let (model, effort) = reset.effective(Some("other"), Some(Effort::Low), "m")?;
        assert_eq!((model.as_str(), effort), ("m", Some(Effort::Low)));
        // Empty patch inherits the base selection.
        let (model, effort) =
            Patch::default().effective(Some("other"), Some(Effort::Low), "m")?;
        assert_eq!((model.as_str(), effort), ("other", Some(Effort::Low)));
        Ok(())
    }

    #[test]
    fn settings_update_validates_and_persists_overlay() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("wasix-settings-{}", ThreadId::new()));
        std::fs::create_dir_all(&dir)?;
        let store = Store::new(dir.clone())?;
        let id = ThreadId::new();
        store.create_with_settings(id, Some(Effort::Low), None)?;
        let models = available();
        // Unknown thread, unsupported field, unavailable model, bad
        // effort, alias conflict.
        for params in [
            json!({"threadId":ThreadId::new(),"effort":"high"}),
            json!({"threadId":id,"cwd":"/tmp"}),
            json!({"threadId":id,"model":"nope","effort":"high"}),
            json!({"threadId":id,"effort":"disabled"}),
            json!({"threadId":id,"effort":"high","reasoningEffort":"low"}),
        ] {
            assert!(update(&store, &params, "m", &models).is_err(), "{params}");
        }
        assert_eq!(store.pending_settings(id, 0)?, None);
        // Empty patch: no publish, no notification.
        let (_, notice) = update(&store, &json!({"threadId":id}), "m", &models)?;
        assert_eq!(notice, None);
        assert_eq!(store.pending_settings(id, 0)?, None);
        // Model-only then effort-only: latest generation is the merged
        // complete patch; notification carries canonical effort + model.
        let (_, notice) = update(&store, &json!({"threadId":id,"model":"other"}), "m", &models)?;
        let notice = notice.context("notification")?;
        assert_eq!(notice["method"], "thread/settings/updated");
        assert_eq!(notice["params"]["threadId"], json!(id));
        assert_eq!(notice["params"]["threadSettings"]["model"], "other");
        assert_eq!(notice["params"]["threadSettings"]["effort"], "low");
        let (_, notice) = update(
            &store,
            &json!({"threadId":id,"reasoningEffort":"persistent"}),
            "m",
            &models,
        )?;
        let notice = notice.context("notification")?;
        assert_eq!(notice["params"]["threadSettings"]["model"], "other");
        assert_eq!(notice["params"]["threadSettings"]["effort"], "persistent");
        assert_eq!(
            store.pending_settings(id, 0)?,
            Some((
                2,
                Patch {
                    model: Some(Some("other".into())),
                    effort: Some(Some(Effort::Persistent)),
                }
            ))
        );
        assert_eq!(store.pending_settings(id, 2)?, None);
        // Null model resets only the model; effort selection survives.
        let (_, notice) = update(&store, &json!({"threadId":id,"model":null}), "m", &models)?;
        let notice = notice.context("notification")?;
        assert_eq!(notice["params"]["threadSettings"]["model"], "m");
        assert_eq!(notice["params"]["threadSettings"]["effort"], "persistent");
        assert_eq!(
            store.pending_settings(id, 0)?,
            Some((
                3,
                Patch {
                    model: Some(None),
                    effort: Some(Some(Effort::Persistent)),
                }
            ))
        );
        // Null effort resets only the effort.
        update(&store, &json!({"threadId":id,"effort":null}), "m", &models)?;
        assert_eq!(
            store.pending_settings(id, 0)?,
            Some((
                4,
                Patch {
                    model: Some(None),
                    effort: Some(None),
                }
            ))
        );
        let _ = std::fs::remove_dir_all(dir);
        Ok(())
    }
}
