//! Case-insensitive search of public user and assistant messages only.
use crate::history::{limit, turn_cursor};
use crate::storage::Snapshot;
use anyhow::{Context, Result, ensure};
use codex_protocol::ThreadId;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

fn texts(s: &Snapshot) -> impl Iterator<Item = (&Value, &Value, &str)> {
    s.turns.iter().flat_map(|t| {
        t["items"]
            .as_array()
            .into_iter()
            .flatten()
            .flat_map(move |item| {
                let answer = (item["type"] == "agentMessage")
                    .then(|| item["text"].as_str())
                    .flatten();
                let input = item["content"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|part| {
                        (item["type"] == "userMessage" && part["type"] == "text")
                            .then(|| part["text"].as_str())
                            .flatten()
                    });
                answer
                    .into_iter()
                    .chain(input)
                    .map(move |text| (t, item, text))
            })
    })
}

// UTF-8 byte offsets in the lowercased copy can differ from the source.
// Advance through source characters once to locate each match, then report
// UTF-16 code units in the bounded snippet, as expected by the client.
fn matches<'a>(text: &'a str, term: &'a str) -> impl Iterator<Item = (String, usize, usize)> + 'a {
    let lower = text.to_lowercase();
    let mut source = text.char_indices();
    let mut folded = 0;
    let mut start = 0;
    let mut end = 0;
    std::iter::from_fn(move || {
        let pos = start + lower[start..].find(term)?;
        start = pos + term.len();
        let mut begin = end;
        while folded < start {
            let (offset, c) = source.next()?;
            if folded <= pos {
                begin = offset;
            }
            end = offset + c.len_utf8();
            folded += c.to_lowercase().map(char::len_utf8).sum::<usize>();
        }
        let left = text.floor_char_boundary(begin.saturating_sub(48));
        let right = text.floor_char_boundary((end + 160).min(text.len()));
        let from = text[left..begin].encode_utf16().count();
        let to = from + text[begin..end].encode_utf16().count();
        Some((text[left..right].to_string(), from, to))
    })
}

pub(super) fn snippet(s: &Snapshot, term: &str) -> Option<String> {
    texts(s).find_map(|(_, _, text)| matches(text, term).next().map(|row| row.0))
}

pub(crate) fn occurrences(id: ThreadId, s: &Snapshot, p: &Value) -> Result<Value> {
    let term = p["searchTerm"]
        .as_str()
        .context("missing search term")?
        .trim()
        .to_lowercase();
    ensure!(
        !term.is_empty() && term.len() <= 65536,
        "invalid search term"
    );
    let count = limit(p, 25, 100)?;
    let scope = format!("{id}/{:x}/", Sha256::digest(&term));
    let start = if p["cursor"].is_null() {
        0
    } else {
        p["cursor"]
            .as_str()
            .and_then(|c| c.strip_prefix(&scope))
            .context("unknown cursor")?
            .parse::<usize>()?
    };
    let mut data = Vec::new();
    let mut index = 0;
    for (turn, item, text) in texts(s) {
        for (snippet, from, to) in matches(text, &term) {
            if data.len() == count {
                return Ok(json!({"data":data,"nextCursor":format!("{scope}{index}")}));
            }
            if index >= start {
                data.push(
                    json!({"turnId":turn["id"],"itemId":item["id"],"snippet":snippet,
                    "snippetMatchRange":{"start":from,"end":to},"turnCursor":turn_cursor(id,turn)}),
                );
            }
            index += 1;
        }
    }
    ensure!(start <= index, "invalid cursor");
    Ok(json!({"data":data,"nextCursor":null}))
}
