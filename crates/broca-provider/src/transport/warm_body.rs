//! Reading a cache warm's answer over the legacy transport, apart from the transport itself.

use super::*;

/// What a warm that couldn't be sent says.
pub(super) fn unsent(error: &reqwest::Error) -> String {
    format!("warm request failed: {}", crate::proxy::describe(error))
}

pub(super) async fn read_warm_body_legacy(
    response: reqwest::Response,
    failed: &impl Fn(String) -> broca_core::WarmFailure,
    observer: Option<&dyn crate::quota::QuotaObserver>,
) -> Result<Vec<u8>, broca_core::WarmFailure> {
    let mut quota_sse = crate::quota::SseTap::new(observer);
    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|error| failed(format!("warm answer unreadable: {error}")))?;
        let received_at = quota_sse.as_ref().map(|_| now_millis());
        if body.len() + chunk.len() > MAX_WARM_RESPONSE_BYTES {
            return Err(failed("warm answer exceeded its size limit".into()));
        }
        body.extend_from_slice(&chunk);
        if let Some(tap) = &mut quota_sse {
            tap.push(&body, received_at.expect("quota tap timestamp"));
        }
    }
    if let Some(tap) = &mut quota_sse {
        tap.finish(&body);
    }
    Ok(body)
}
