//! Retry only the immutable Responses request, never a tool batch or a turn.
use crate::SampleLimit;
use crate::wasix_response::model_idle;
use crate::{ModelClient, TurnEvent, turn_loop::SamplingState, wasix_response::Sample};
use anyhow::Result;
use chrono::{DateTime, DurationRound, TimeDelta, Utc};
use codex_api::ApiError;
use codex_async_utils::backoff;
use codex_protocol::{ThreadId, error::RetryAfter, models::ResponseItem};
use reqwest::Response;
use serde_json::Value;
use std::collections::HashSet;
use tokio::sync::mpsc;

const REQUEST_RETRIES: u64 = 4;
const STREAM_RETRIES: u64 = 5;

fn advice(error: &anyhow::Error) -> Option<Option<RetryAfter>> {
    if error.is::<tokio::time::error::Elapsed>() {
        return Some(None);
    }
    if let Some(err) = error.downcast_ref::<reqwest::Error>() {
        return (err.is_timeout()
            || err.is_connect()
            || err.is_body()
            || err.is_decode()
            || (err.is_request() && !err.is_builder()))
        .then_some(None);
    }
    if let Some(err) = error.downcast_ref::<serde_json::Error>() {
        return err.is_eof().then_some(None);
    }
    match error.downcast_ref::<ApiError>()? {
        ApiError::Retryable { retry_after, .. }
        | ApiError::RateLimitExceeded { retry_after, .. }
        | ApiError::ServerOverloaded { retry_after }
        | ApiError::PolicyCapacityUnavailable { retry_after } => Some(*retry_after),
        ApiError::Stream(_) => Some(None),
        _ => None,
    }
}

pub(crate) fn usage_limit(body: &Value) -> Option<SampleLimit> {
    let detail = &body["error"];
    if detail["type"] != "usage_limit_reached" && detail["code"] != "usage_limit_reached" {
        return None;
    }
    let resets_at = detail["resets_at"]
        .as_i64()
        .and_then(|s| DateTime::from_timestamp(s, 0));
    Some(SampleLimit::UsageLimitReached { resets_at })
}

// Only inspect bounded error JSON. Never echo a provider body to clients.
async fn check_status(mut response: Response) -> Result<Response> {
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    if matches!(status.as_u16(), 401 | 403) {
        return Err(SampleLimit::Authorization.into());
    }
    anyhow::ensure!(
        status.is_server_error() || matches!(status.as_u16(), 408 | 429),
        "Model HTTP error {status}"
    );
    let header = RetryAfter::from_headers(response.headers());
    let mut bytes = Vec::new();
    // A stalled error body is a retryable idle timeout, like the header,
    // JSON and SSE paths; do not silently truncate it.
    loop {
        let chunk = tokio::time::timeout(model_idle(), response.chunk())
            .await
            .map_err(anyhow::Error::from)??;
        let Some(chunk) = chunk else { break };
        if bytes.len() + chunk.len() > 64 * 1024 {
            break;
        }
        bytes.extend_from_slice(&chunk);
    }
    let mut retry_after = header;
    let mut rate = status.as_u16() == 429;
    let mut overloaded = status.as_u16() == 503;
    if let Ok(body) = serde_json::from_slice::<Value>(&bytes)
        && body["error"].is_object()
    {
        if status.as_u16() == 429
            && let Some(limit) = usage_limit(&body)
        {
            return Err(limit.into());
        }
        let error = anyhow::Error::new(codex_api::failed_response(body));
        let Some(body_delay) = advice(&error) else {
            return Err(error);
        };
        match error.downcast_ref::<ApiError>() {
            Some(ApiError::RateLimitExceeded { .. }) => rate = true,
            Some(ApiError::ServerOverloaded { .. }) => {
                rate = false;
                overloaded = true;
            }
            _ => {}
        }
        retry_after = header.or(body_delay);
    }
    let error = anyhow::Error::new(ApiError::Retryable {
        message: format!("Model HTTP error {status}"),
        retry_after,
    });
    Err(if rate {
        error.context(SampleLimit::RateLimit {
            retry_at: retry_deadline(retry_after),
        })
    } else if overloaded {
        error.context(SampleLimit::Overloaded)
    } else {
        error
    })
}

fn retry_deadline(advice: Option<RetryAfter>) -> Option<DateTime<Utc>> {
    let delay = advice?.remaining_delay();
    if delay.is_zero() {
        return None;
    }
    Utc::now()
        .checked_add_signed(TimeDelta::from_std(delay).ok()?)?
        .duration_round_up(TimeDelta::seconds(1))
        .ok()
}

impl ModelClient {
    pub(crate) async fn sample_with_retry(
        &self,
        thread: ThreadId,
        prompt: Value,
        events: Option<&mpsc::Sender<TurnEvent>>,
        step: usize,
        call_ids: &mut HashSet<String>,
    ) -> Result<(Vec<ResponseItem>, SamplingState)> {
        let mut requests = 0;
        let mut streams = 0;
        loop {
            let response = match tokio::time::timeout(
                model_idle(),
                self.transport.send(thread, prompt.clone()),
            )
            .await
            {
                Ok(Ok(response)) => check_status(response).await,
                Ok(Err(err)) => Err(err),
                Err(elapsed) => Err(elapsed.into()),
            };
            let (error, count, limit) = match response {
                Ok(response) => {
                    // A stream may have registered calls before disconnecting.
                    let mut candidate = call_ids.clone();
                    let sample = Sample::new(events, step, &mut candidate);
                    match sample
                        .parse(response, self.transport.expects_event_stream())
                        .await
                    {
                        Ok(result) => {
                            *call_ids = candidate;
                            return Ok(result);
                        }
                        Err(err) => (err, &mut streams, STREAM_RETRIES),
                    }
                }
                Err(err) => (err, &mut requests, REQUEST_RETRIES),
            };
            let Some(server) = advice(&error).filter(|_| *count < limit) else {
                if !error.is::<SampleLimit>() {
                    let failure = match error.downcast_ref::<ApiError>() {
                        Some(ApiError::QuotaExceeded) => SampleLimit::Quota,
                        Some(ApiError::ServerOverloaded { .. }) => SampleLimit::Overloaded,
                        Some(ApiError::RateLimitExceeded { retry_after, .. }) => {
                            SampleLimit::RateLimit {
                                retry_at: retry_deadline(*retry_after),
                            }
                        }
                        _ => return Err(error),
                    };
                    return Err(error.context(failure));
                }
                return Err(error);
            };
            *count += 1;
            let message = format!("Reconnecting {count}/{limit}");
            eprintln!("Responses thread={thread} {message}");
            if let Some(events) = events {
                events.send(TurnEvent::Reconnecting(message)).await?;
            }
            let delay = server
                .map(RetryAfter::remaining_delay)
                .unwrap_or_else(|| backoff(*count));
            tokio::time::sleep(delay).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ResponseFuture, ResponsesTransport};
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    type Queue = Arc<Mutex<std::collections::VecDeque<Response>>>;
    struct Script(Queue);
    impl ResponsesTransport for Script {
        fn send(&self, _: ThreadId, prompt: Value) -> ResponseFuture<'_> {
            assert_eq!(prompt, json!({"input":"prior tool result"}));
            let response = self
                .0
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected retry");
            Box::pin(async move { Ok(response) })
        }
    }

    fn client(responses: Vec<Response>) -> (ModelClient, Queue) {
        let queue: Queue = Arc::new(Mutex::new(responses.into()));
        (
            ModelClient {
                model: "fixture".into(),
                transport: Box::new(Script(queue.clone())),
            },
            queue,
        )
    }

    fn response(status: u16, body: &str) -> Response {
        http::Response::builder()
            .status(status)
            .header("retry-after", "0")
            .body(body.to_owned())
            .unwrap()
            .into()
    }

    #[tokio::test]
    async fn retries_same_prompt_without_committing_dropped_stream() -> Result<()> {
        let call =
            json!({"type":"function_call","call_id":"next","name":"lookup","arguments":"{}"});
        let message = json!({"type":"message","role":"assistant","id":"partial","content":[{"type":"output_text","text":"discard"}]});
        let partial = [message, call.clone()]
            .into_iter()
            .map(|item| {
                format!(
                    "data: {}\n\n",
                    json!({"type":"response.output_item.done","item":item})
                )
            })
            .collect::<String>();
        let dropped = http::Response::builder()
            .header("content-type", "text/event-stream")
            .body(partial)?
            .into();
        let (model, remaining) = client(vec![
            response(503, ""),
            response(429, ""),
            dropped,
            response(
                200,
                &json!({"id":"ok","status":"completed","output":[call]}).to_string(),
            ),
        ]);
        let (tx, mut rx) = mpsc::channel(16);
        let mut ids = HashSet::from(["prior".to_owned()]);
        let (output, _) = model
            .sample_with_retry(
                ThreadId::new(),
                json!({"input":"prior tool result"}),
                Some(&tx),
                2,
                &mut ids,
            )
            .await?;
        assert!(remaining.lock().unwrap().is_empty());
        assert_eq!(output.len(), 1);
        assert_eq!(ids, HashSet::from(["prior".into(), "next".into()]));
        let mut notices = vec![];
        while let Ok(event) = rx.try_recv() {
            match event {
                TurnEvent::Reconnecting(message) => notices.push(message),
                TurnEvent::Completed(_) => panic!("discarded output committed"),
                _ => {}
            }
        }
        assert_eq!(
            notices,
            ["Reconnecting 1/4", "Reconnecting 2/4", "Reconnecting 1/5"]
        );
        Ok(())
    }

    #[tokio::test]
    async fn private_requests_stop_at_budget_and_do_not_retry_denials() {
        for (status, body, attempts) in [
            (401, "", 1),
            (429, r#"{"error":{"code":"insufficient_quota"}}"#, 1),
            (500, "", 5),
            (
                200,
                r#"{"status":"failed","error":{"code":"server_is_overloaded","headers":{"Retry-After":"0"}}}"#,
                6,
            ),
        ] {
            let (model, remaining) =
                client((0..attempts).map(|_| response(status, body)).collect());
            let result = model
                .sample_with_retry(
                    ThreadId::new(),
                    json!({"input":"prior tool result"}),
                    None,
                    1,
                    &mut HashSet::new(),
                )
                .await;
            assert!(remaining.lock().unwrap().is_empty());
            assert!(result.is_err());
            if status == 429 {
                assert!(matches!(
                    result.err().unwrap().downcast_ref::<ApiError>(),
                    Some(ApiError::QuotaExceeded)
                ));
            }
        }
    }

    #[test]
    fn usage_reset_is_absolute_and_redacted() {
        let body = json!({"error":{"type":"usage_limit_reached","resets_at":1893456000,"message":"private"}});
        let limit = usage_limit(&body).unwrap();
        assert_eq!(
            limit.to_string(),
            "Usage limit reached. Try again at 2030-01-01 00:00:00 UTC."
        );
        assert_eq!(
            usage_limit(&json!({"error":{"code":"usage_limit_reached","resets_at":i64::MAX}})),
            Some(SampleLimit::UsageLimitReached { resets_at: None })
        );
        assert_eq!(
            usage_limit(&json!({"error":{"code":"rate_limit_exceeded"}})),
            None
        );
    }

    #[test]
    fn retry_deadlines_are_stable_and_zero_has_no_deadline() {
        assert_eq!(
            retry_deadline(RetryAfter::from_delay(std::time::Duration::ZERO)),
            None
        );
        let before = Utc::now();
        let retry_at =
            retry_deadline(RetryAfter::from_delay(std::time::Duration::from_secs(60))).unwrap();
        assert!(retry_at >= before + TimeDelta::seconds(60));
        assert!(retry_at <= Utc::now() + TimeDelta::seconds(61));
        assert!(
            SampleLimit::RateLimit {
                retry_at: Some(retry_at)
            }
            .to_string()
            .ends_with(" UTC.")
        );
    }

    #[tokio::test]
    async fn terminal_limits_stop_outer_replay() {
        for (status, body, attempts, expected) in [
            (
                429,
                r#"{"error":{"type":"usage_limit_reached"}}"#,
                1,
                SampleLimit::UsageLimitReached { resets_at: None },
            ),
            (
                200,
                r#"{"status":"failed","error":{"code":"usage_limit_reached"}}"#,
                1,
                SampleLimit::UsageLimitReached { resets_at: None },
            ),
            (429, "", 5, SampleLimit::RateLimit { retry_at: None }),
            (403, "", 1, SampleLimit::Authorization),
            (503, "", 5, SampleLimit::Overloaded),
        ] {
            let (model, remaining) =
                client((0..attempts).map(|_| response(status, body)).collect());
            let error = model
                .sample_with_retry(
                    ThreadId::new(),
                    json!({"input":"prior tool result"}),
                    None,
                    1,
                    &mut HashSet::new(),
                )
                .await
                .err()
                .unwrap();
            assert!(remaining.lock().unwrap().is_empty());
            assert_eq!(error.downcast_ref::<SampleLimit>(), Some(&expected));
        }
    }

    #[tokio::test]
    async fn preserves_server_advice() {
        let response = http::Response::builder()
            .status(429)
            .header("retry-after", "60")
            .body("")
            .unwrap()
            .into();
        let err = check_status(response).await.unwrap_err();
        let delay = advice(&err).unwrap().unwrap().remaining_delay();
        assert!((58..=60).contains(&delay.as_secs()));
    }
}
