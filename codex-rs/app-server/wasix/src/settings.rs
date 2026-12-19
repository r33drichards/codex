//! thread/settings/update: durable next-turn settings overlay.
//! Effort-only v1 (Astra plan): upstream field is `effort`; model must
//! equal the configured model; other substantive fields are rejected
//! rather than acknowledged without effect.
use crate::reasoning::Effort;
use crate::storage::Store;
use anyhow::{Context, Result, ensure};
use codex_protocol::ThreadId;
use serde_json::{Value, json};

pub(crate) fn update(store: &Store, params: &Value, configured_model: &str) -> Result<Value> {
    let fields = params.as_object().context("missing parameters")?;
    for (key, value) in fields {
        match key.as_str() {
            "threadId" | "effort" => {}
            "model" if value.is_null() || value == configured_model => {}
            _ if value.is_null() => {}
            _ => anyhow::bail!("unsupported thread setting: {key}"),
        }
    }
    let raw = params["threadId"].as_str().context("missing thread ID")?;
    let id = ThreadId::from_string(raw)?;
    ensure!(id.to_string() == raw, "noncanonical ID");
    // Existing durable thread required (thread_path inside publish /
    // load check). Ephemeral threads have no store entry.
    store.load(id).context("unknown thread")?;
    if let Some(effort) = Effort::parse(&params["effort"])? {
        store.publish_pending_settings(id, effort)?;
    }
    Ok(json!({}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_update_validates_and_persists_overlay() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("wasix-settings-{}", ThreadId::new()));
        std::fs::create_dir_all(&dir)?;
        let store = Store::new(dir.clone())?;
        let id = ThreadId::new();
        store.create_with_effort(id, Some(Effort::Low))?;
        // Unknown thread, unsupported field, wrong model, bad effort.
        assert!(
            update(
                &store,
                &json!({"threadId":ThreadId::new(),"effort":"high"}),
                "m"
            )
            .is_err()
        );
        assert!(update(&store, &json!({"threadId":id,"cwd":"/tmp"}), "m").is_err());
        assert!(
            update(
                &store,
                &json!({"threadId":id,"model":"other","effort":"high"}),
                "m"
            )
            .is_err()
        );
        assert!(update(&store, &json!({"threadId":id,"effort":"disabled"}), "m").is_err());
        assert_eq!(store.pending_settings(id, 0)?, None);
        // Latest wins; consumed watermark hides stale generations.
        update(
            &store,
            &json!({"threadId":id,"effort":"high","model":"m"}),
            "m",
        )?;
        update(&store, &json!({"threadId":id,"effort":"persistent"}), "m")?;
        assert_eq!(
            store.pending_settings(id, 0)?,
            Some((2, Effort::Persistent))
        );
        assert_eq!(store.pending_settings(id, 2)?, None);
        // Null effort is a no-op ack.
        update(&store, &json!({"threadId":id,"effort":null}), "m")?;
        assert_eq!(
            store.pending_settings(id, 0)?,
            Some((2, Effort::Persistent))
        );
        let _ = std::fs::remove_dir_all(dir);
        Ok(())
    }
}
