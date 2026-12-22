//! The same request schema, event decoder and provider error classifier as native
//! Codex. Adapt a bounded WASIX HTTP body to the shared SSE reader.
#[expect(
    dead_code,
    reason = "native WebSocket request enrichment is unused on the HTTP path"
)]
#[path = "../src/common.rs"]
mod common;
#[expect(
    dead_code,
    reason = "engine timing correlation is specific to the native model WebSocket"
)]
#[path = "../src/engine_timing.rs"]
mod engine_timing;
#[path = "../src/error.rs"]
mod error;
#[path = "../src/guardian_assessment.rs"]
mod guardian_assessment;
#[expect(
    dead_code,
    reason = "only request ID lookup is needed by the WASIX transport"
)]
#[path = "../../http-client/src/header_map.rs"]
mod header_map;
#[expect(
    dead_code,
    reason = "the HTTP client reads rate-limit headers but has no WebSocket events"
)]
#[path = "../src/rate_limits.rs"]
mod rate_limits;
#[expect(
    dead_code,
    reason = "turn-state and engine-timing accessors are for native WebSocket clients"
)]
#[path = "../src/sse/responses.rs"]
mod responses;
#[path = "../src/sse/responses_error.rs"]
mod responses_error;
#[path = "../src/responses_headers.rs"]
mod responses_headers;
#[path = "../src/safety_buffering.rs"]
mod safety_buffering;
mod transport;

pub use common::*;
pub use engine_timing::ResponseEngineDurations;
pub use engine_timing::ResponseEngineTiming;
pub use error::ApiError;

/// Reuse the Responses failure classifier on JSON-only backends.
pub fn failed_response(response: serde_json::Value) -> ApiError {
    responses_error::parse_failed_response(Some(response))
}
pub use responses::ResponsesEventError;
pub use responses::ResponsesStreamEvent;
pub use responses::process_responses_event;
pub use transport::spawn_response_stream;
