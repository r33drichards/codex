//! The WASIX build uses reqwest with rustls directly. Bound the input bytes before
//! handing them to the native event decoder, including unterminated SSE frames.
use std::io;
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use http::HeaderMap;

use crate::ResponseStream;

const MAX_SSE_BYTES: usize = 8 * 1024 * 1024;

pub(crate) type ByteStream = BoxStream<'static, io::Result<Bytes>>;

pub(crate) struct StreamResponse {
    pub headers: HeaderMap,
    pub bytes: ByteStream,
}

/// Decode a successful Responses HTTP stream. The shared reader monitors the
/// event receiver and stops polling the response when its consumer disconnects.
pub fn spawn_response_stream(
    response: reqwest::Response,
    idle_timeout: Duration,
) -> ResponseStream {
    let headers = response.headers().clone();
    let mut remaining = MAX_SSE_BYTES;
    let bytes = response
        .bytes_stream()
        .map(move |chunk| {
            let chunk = chunk.map_err(|_| io::Error::other("could not read Responses stream"))?;
            remaining = remaining
                .checked_sub(chunk.len())
                .ok_or_else(|| io::Error::other("Responses stream exceeds 8 MiB"))?;
            Ok(chunk)
        })
        .boxed();
    crate::responses::spawn_response_stream(
        StreamResponse { headers, bytes },
        idle_timeout,
        /*turn_state*/ None,
    )
}
