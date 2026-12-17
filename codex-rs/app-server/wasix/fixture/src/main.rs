//! Fully synthetic, stateless loopback/Edge smoke-test endpoints.
use axum::{
    Json, Router,
    body::to_bytes,
    extract::Request,
    http::{Method, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};
use std::time::Duration;

const MAX_BYTES: usize = 64 * 1024;
const MAX_HEARTBEATS: usize = 64;

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let port = std::env::var("PORT")
        .unwrap_or_else(|_| "8080".into())
        .parse::<u16>()
        .map_err(|_| std::io::Error::other("invalid port"))?;
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port)).await?;
    axum::serve(listener, Router::new().fallback(handler)).await
}

async fn handler(request: Request) -> Result<Response, StatusCode> {
    let is_mcp = match (request.method(), request.uri().path()) {
        (&Method::GET, "/health") => return Ok("ok".into_response()),
        (&Method::POST, "/mcp") => true,
        (&Method::POST, "/responses") => false,
        (_, "/health" | "/mcp" | "/responses") => return Err(StatusCode::METHOD_NOT_ALLOWED),
        _ => return Err(StatusCode::NOT_FOUND),
    };
    if !request
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|h| h.to_str().ok())
        .and_then(|s| s.split(';').next())
        .is_some_and(|s| s.trim().eq_ignore_ascii_case("application/json"))
    {
        return Err(StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }
    let bytes = tokio::time::timeout(
        Duration::from_secs(5),
        to_bytes(request.into_body(), MAX_BYTES),
    )
    .await
    .map_err(|_| StatusCode::REQUEST_TIMEOUT)?
    .map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)?;
    let payload: Value = serde_json::from_slice(&bytes).map_err(|_| StatusCode::BAD_REQUEST)?;
    if is_mcp {
        mcp(&payload)
    } else {
        responses(&payload).ok_or(StatusCode::UNPROCESSABLE_ENTITY)
    }
}

fn mcp(request: &Value) -> Result<Response, StatusCode> {
    if request["jsonrpc"] != "2.0" {
        return Err(StatusCode::BAD_REQUEST);
    }
    let result = match request["method"].as_str() {
        Some("initialize") => json!({
            "protocolVersion":"2025-06-18",
            "capabilities":{"tools":{}},
            "serverInfo":{"name":"durable-fixture","version":"1"}
        }),
        Some("notifications/initialized") if request.get("id").is_none() => {
            return Ok(StatusCode::ACCEPTED.into_response());
        }
        Some("tools/list") => json!({"tools":[]}),
        _ => return Err(StatusCode::BAD_REQUEST),
    };
    let id = request["id"].as_u64().ok_or(StatusCode::BAD_REQUEST)?;
    Ok(Json(json!({"jsonrpc":"2.0", "id":id, "result":result})).into_response())
}

// Accept exactly one text part per message. Never reflect arbitrary input.
fn text<'a>(message: &'a Value, role: &str, kind: &str) -> Option<&'a str> {
    let [part] = message["content"].as_array()?.as_slice() else {
        return None;
    };
    if message["type"] != "message" || message["role"] != role || part["type"] != kind {
        return None;
    }
    part["text"].as_str()
}

fn valid_utc(timestamp: &str) -> bool {
    let shape = b"0000-00-00T00:00:00Z";
    if timestamp.len() != shape.len()
        || !timestamp.bytes().zip(shape).all(|(b, &c)| {
            if c == b'0' {
                b.is_ascii_digit()
            } else {
                b == c
            }
        })
    {
        return false;
    }
    // All fields are ASCII digits of fixed length at this point.
    let field = |start, end| timestamp[start..end].parse::<u32>().unwrap_or(0);
    let year = field(0, 4);
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days = match field(5, 7) {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if leap {
                29
            } else {
                28
            }
        }
        _ => return false,
    };
    year >= 1970
        && (1..=days).contains(&field(8, 10))
        && field(11, 13) < 24
        && field(14, 16) < 60
        && field(17, 19) < 60
}

fn heartbeat_thread(envelope: &str) -> Option<&str> {
    let (id, timestamp) = envelope
        .strip_prefix("<heartbeat>\n  <automation_id>")?
        .strip_suffix("</current_time_iso>\n  <instructions>\nRecall the value\n  </instructions>\n</heartbeat>\n")?
        .split_once("</automation_id>\n  <current_time_iso>")?;
    let uuid = id.len() == 36
        && id.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => matches!(b, b'0'..=b'9' | b'a'..=b'f'),
        });
    (uuid && valid_utc(timestamp)).then_some(id)
}

fn responses(request: &Value) -> Option<Response> {
    if request["model"] != "fixture" {
        return None;
    }
    let input = request["input"].as_array()?;
    if input.len() > 1 + 2 * MAX_HEARTBEATS || input.len() % 2 == 0 {
        return None;
    }
    let first = text(input.first()?, "user", "input_text")?;
    let (stored, question, recalled) = if first == "durable-first" {
        (
            "durable-first-ok".to_owned(),
            "durable-second",
            "durable-history-ok",
        )
    } else {
        let nonce = first.strip_prefix("Remember ")?;
        if nonce.len() != 32
            || !nonce
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            return None;
        }
        (format!("Stored {nonce}"), "Recall the value", nonce)
    };
    let mut answer = stored.as_str();
    let mut thread = None;
    for pair in input[1..].chunks_exact(2) {
        if text(&pair[0], "assistant", "output_text")? != answer {
            return None;
        }
        let current = text(&pair[1], "user", "input_text")?;
        if input.len() != 3 || current != question {
            let id = heartbeat_thread(current)?;
            if first == "durable-first" || thread.is_some_and(|previous| previous != id) {
                return None;
            }
            thread = Some(id);
        }
        answer = recalled;
    }
    let index = input.len().div_ceil(2);
    Some(
        Json(json!({
            "id":format!("resp_fixture_{index}"), "status":"completed",
            "output":[{"id":format!("msg_fixture_{index}"),"type":"message","role":"assistant",
                       "content":[{"type":"output_text","text":answer}]}]
        }))
        .into_response(),
    )
}
