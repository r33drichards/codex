//! Unrestricted read/query access to the durable store, for the operator.
//!
//! The store is not a database: it is immutable record directories under
//! `<CODEX_STATE_DIR>/codex-threads-v1/` (see storage.rs). This module
//! exposes those records raw — no redaction, no filtering — to any caller
//! that already passed WebSocket authentication (JWT subject-pinned) or
//! opened the in-guest QuickJS pipe, which is exactly as trusted.
//! Read-only by design: records are immutable and checksum-sealed, so a
//! raw write path could only corrupt history; thread mutation goes
//! through the existing thread/* methods.
use crate::storage::Store;
use anyhow::{Context, Result, bail, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use sha1::{Digest, Sha1};
use std::fs;
use std::path::{Component, Path, PathBuf};

const MAX_READ_BYTES: usize = 4 * 1024 * 1024;
const MAX_SEARCH_HITS: usize = 200;
const MAX_ENTRIES: usize = 10_000;

/// Resolve `rel` inside the store root. `..` and absolute paths are
/// rejected; everything inside the root is fair game.
fn resolve(root: &Path, rel: &str) -> Result<PathBuf> {
    let mut path = root.to_path_buf();
    for part in Path::new(rel).components() {
        match part {
            Component::Normal(name) => path.push(name),
            Component::CurDir => {}
            _ => bail!("path escapes the store"),
        }
    }
    Ok(path)
}

fn rel_name(root: &Path, path: &Path) -> String {
    path.strip_prefix(root)
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_default()
}

fn entry_json(root: &Path, path: &Path) -> Value {
    let meta = fs::symlink_metadata(path).ok();
    json!({
        "path": rel_name(root, path),
        "kind": if meta.as_ref().is_some_and(|m| m.is_dir()) { "dir" } else { "file" },
        "bytes": meta.as_ref().filter(|m| m.is_file()).map(|m| m.len()),
    })
}

fn list(root: &Path, rel: &str) -> Result<Value> {
    let dir = resolve(root, rel)?;
    let mut entries = Vec::new();
    for entry in fs::read_dir(&dir).with_context(|| format!("list {rel}"))? {
        let entry = entry?;
        entries.push(entry_json(root, &entry.path()));
        ensure!(entries.len() <= MAX_ENTRIES, "too many entries");
    }
    entries.sort_by(|a, b| a["path"].as_str().cmp(&b["path"].as_str()));
    Ok(json!({"op": "list", "path": rel, "entries": entries}))
}

/// Decode one record file: thread headers are bare JSON; turn records are
/// a 20-byte SHA1 prefix followed by a JSON tuple. Anything else (webhook
/// claims/jobs, heartbeats) is returned parsed if JSON, else base64.
fn decode(bytes: &[u8]) -> Value {
    if let Ok(value) = serde_json::from_slice::<Value>(bytes) {
        return json!({"format": "json", "record": value});
    }
    if bytes.len() > 20 {
        let (checksum, payload) = bytes.split_at(20);
        if checksum == &Sha1::digest(payload)[..]
            && let Ok(value) = serde_json::from_slice::<Value>(payload)
        {
            return json!({"format": "sha1+json", "checksumValid": true, "record": value});
        }
    }
    json!({"format": "raw", "base64": STANDARD.encode(bytes)})
}

fn read(root: &Path, params: &Value) -> Result<Value> {
    let rel = params["path"].as_str().context("path required")?;
    let mut path = resolve(root, rel)?;
    // A record directory reads as its `record` file.
    if path.is_dir() {
        path = path.join("record");
    }
    let offset = params["offset"].as_u64().unwrap_or(0) as usize;
    let limit =
        (params["maxBytes"].as_u64().unwrap_or(MAX_READ_BYTES as u64) as usize).min(MAX_READ_BYTES);
    let bytes = fs::read(&path).with_context(|| format!("read {rel}"))?;
    let total = bytes.len();
    let slice = &bytes[offset.min(total)..total.min(offset.saturating_add(limit))];
    let mut out = decode(slice);
    out["op"] = json!("read");
    out["path"] = json!(rel);
    out["bytes"] = json!(total);
    out["offset"] = json!(offset);
    out["truncated"] = json!(offset + slice.len() < total);
    Ok(out)
}

fn search(root: &Path, params: &Value) -> Result<Value> {
    let query = params["query"].as_str().context("query required")?;
    ensure!(!query.is_empty(), "empty query");
    let limit = (params["limit"].as_u64().unwrap_or(50) as usize).min(MAX_SEARCH_HITS);
    let needle = query.to_lowercase();
    let mut hits = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    let mut scanned = 0usize;
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.file_name().is_some_and(|n| n == "record") {
                scanned += 1;
                let Ok(bytes) = fs::read(&path) else { continue };
                let text = String::from_utf8_lossy(&bytes);
                if let Some(at) = text.to_lowercase().find(&needle) {
                    let start = at.saturating_sub(120);
                    let end = (at + query.len() + 120).min(text.len());
                    // Snap to char boundaries for the snippet.
                    let mut s = start;
                    while s > 0 && !text.is_char_boundary(s) {
                        s -= 1;
                    }
                    let mut e = end;
                    while e < text.len() && !text.is_char_boundary(e) {
                        e += 1;
                    }
                    hits.push(json!({
                        "path": rel_name(root, path.parent().unwrap_or(&path)),
                        "bytes": bytes.len(),
                        "snippet": &text[s..e],
                    }));
                    if hits.len() >= limit {
                        return Ok(json!({"op": "search", "query": query,
                            "scanned": scanned, "hits": hits, "truncated": true}));
                    }
                }
            }
        }
    }
    Ok(json!({"op": "search", "query": query, "scanned": scanned,
        "hits": hits, "truncated": false}))
}

/// `db/query` JSON-RPC handler. Ops: list, read, search.
pub(crate) fn query(store: &Store, params: &Value) -> Result<Value> {
    let root = store.root();
    match params["op"].as_str().unwrap_or("list") {
        "list" => list(root, params["path"].as_str().unwrap_or("")),
        "read" => read(root, params),
        "search" => search(root, params),
        other => bail!("unknown db op {other}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::tests::{completed, messages, with_store};
    use serde_json::json;

    #[test]
    fn list_read_search_raw_records() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            store.append(id, 0, &messages()?, &completed(1))?;
            let listed = query(store, &json!({"op": "list"}))?;
            assert!(
                listed["entries"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|e| e["path"] == id.to_string())
            );
            let header = query(store, &json!({"op": "read", "path": id.to_string()}))?;
            assert_eq!(header["format"], "json");
            // Muse: headers serialize as a named-field map (legacy
            // positional arrays still read in storage).
            assert_eq!(header["record"]["id"], id.to_string());
            let turn = query(store, &json!({"op": "read", "path": format!("{id}/1")}))?;
            assert_eq!(turn["format"], "sha1+json");
            assert_eq!(turn["checksumValid"], true);
            assert_eq!(turn["record"][0], id.to_string());
            // Full history is visible, including private model items.
            assert!(turn["record"].to_string().contains("hello"));
            let hits = query(store, &json!({"op": "search", "query": "HELLO"}))?;
            assert_eq!(hits["hits"].as_array().unwrap().len(), 1);
            assert!(query(store, &json!({"op": "read", "path": "../escape"})).is_err());
            assert!(query(store, &json!({"op": "nope"})).is_err());
            Ok(())
        })
    }
}
