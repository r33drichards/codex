//! Parent-owned JSON. Engine heap snapshots are only saved on completion,
//! whereas a yielded cell's writes must already be visible to new cells.
use crate::storage::{MAX_SNAPSHOT_BYTES, MAX_SNAPSHOT_KEYS, encode_snapshot};
use mcp_js_runtime::ExecutionContext;
use serde_json::{Map, Value};
use std::sync::Mutex;
use std::time::Instant;

pub(super) struct Draft(Mutex<Pending>);

struct Pending {
    values: Map<String, Value>,
    bytes: usize,
    invalid: bool,
}

impl Draft {
    pub fn new(prior: Option<Value>) -> Result<Self, String> {
        let prior = prior.unwrap_or_else(|| Value::Object(Map::new()));
        let bytes = encode_snapshot(&prior)
            .map_err(|_| "Invalid Code Mode state")?
            .get()
            .len();
        let Value::Object(values) = prior else {
            return Err("Invalid Code Mode state".into());
        };
        Ok(Self(Mutex::new(Pending {
            values,
            bytes,
            invalid: false,
        })))
    }

    pub fn snapshot(&self) -> Result<Value, String> {
        let pending = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if pending.invalid {
            return Err("Invalid Code Mode write. Turn state was discarded.".into());
        }
        Ok(Value::Object(pending.values.clone()))
    }

    pub fn write(&self, payload: &str, context: &ExecutionContext) {
        let mut pending = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if !context.is_cancelled()
            && Instant::now() < context.deadline
            && pending.insert(payload).is_err()
        {
            // A live notify callback has no error channel back to JS.
            // Never commit a partial snapshot after a rejected write.
            pending.invalid = true;
        }
    }
}

impl Pending {
    fn insert(&mut self, payload: &str) -> Result<(), ()> {
        let (key, value): (String, Value) = serde_json::from_str(payload).map_err(|_| ())?;
        // Check the same shape, nesting, reserved keys and size as a persisted
        // record, without re-encoding the entire map on every individual write.
        let mut entry = Value::Object(Map::from_iter([(key.clone(), value)]));
        let entry_size = encode_snapshot(&entry).map_err(|_| ())?.get().len();
        let value = entry[&key].take();
        let bytes = match self.values.get(&key) {
            Some(old) => self.bytes - old.to_string().len() + value.to_string().len(),
            None if self.values.len() >= MAX_SNAPSHOT_KEYS => return Err(()),
            // Drop the entry's braces and account for a separating comma.
            None => self.bytes + entry_size - 2 + usize::from(!self.values.is_empty()),
        };
        if bytes > MAX_SNAPSHOT_BYTES {
            return Err(());
        }
        self.values.insert(key, value);
        self.bytes = bytes;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::{Arc, atomic::Ordering};
    use std::time::Duration;

    fn context() -> ExecutionContext {
        ExecutionContext {
            execution_id: "writer".into(),
            call_id: "outer".into(),
            deadline: Instant::now() + Duration::from_secs(5),
            cancelled: Arc::default(),
        }
    }

    #[test]
    fn cancelled_and_expired_writers_cannot_overwrite_an_accepted_value() -> Result<(), String> {
        let mut ctx = context();
        let draft = Draft::new(Some(json!({"old": 1})))?;
        draft.write(r#"["v",{"count":42}]"#, &ctx);
        ctx.cancelled.store(true, Ordering::Release);
        draft.write(r#"["v",false]"#, &ctx);
        ctx.cancelled.store(false, Ordering::Release);
        ctx.deadline = Instant::now();
        draft.write(r#"["old",2]"#, &ctx);
        assert_eq!(draft.snapshot()?, json!({"old":1,"v":{"count":42}}));
        Ok(())
    }

    #[test]
    fn writes_check_the_combined_map_and_allow_replacements_at_capacity() -> Result<(), String> {
        let ctx = context();
        let draft = Draft::new(Some(json!({"v": "x".repeat(MAX_SNAPSHOT_BYTES - 8)})))?;
        draft.write(r#"["v",7]"#, &ctx);
        draft.write(r#"["key\"界","ok"]"#, &ctx);
        let snapshot = draft.snapshot()?;
        assert_eq!(snapshot, json!({"v":7, "key\"界":"ok"}));
        assert_eq!(
            draft.0.lock().expect("pending").bytes,
            snapshot.to_string().len()
        );
        let full = Draft::new(Some(json!({"v": "x".repeat(MAX_SNAPSHOT_BYTES - 8)})))?;
        full.write(r#"["extra",1]"#, &ctx);
        assert!(full.snapshot().is_err());
        Ok(())
    }

    #[test]
    fn malformed_state_cannot_publish_a_partial_turn() -> Result<(), String> {
        for payload in [
            r#"["key"]"#,
            r#"["$serde_json::private::RawValue",42]"#,
            r#"["key",{"$serde_json::private::Number":"0"}]"#,
        ] {
            let draft = Draft::new(None)?;
            draft.write(r#"["before",1]"#, &context());
            draft.write(payload, &context());
            assert!(draft.snapshot().is_err(), "{payload}");
        }
        Ok(())
    }
}
