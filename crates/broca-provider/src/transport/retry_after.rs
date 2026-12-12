//! Reading how long a provider asks a caller to wait before trying again.

use std::time::SystemTime;

/// Parse `Retry-After` in either delay-seconds or HTTP-date form.
/// Read a retry delay from the response headers.
///
/// `retry-after-ms` is checked first. It is non-standard, but Anthropic and OpenAI both send
/// it and both official SDKs prefer it, because whole-second `Retry-After` cannot express a
/// sub-second delay and rounds a 300 ms hint up to a full second of idle waiting.
///
/// Deliberately NOT read here: the `x-ratelimit-*` and `anthropic-ratelimit-*` families. Those
/// carry quota telemetry (limit, remaining, and a reset instant for a window) rather than a
/// delay for THIS request, and their reset instant is when the window refills, not when a
/// retry would succeed. Treating one as a retry delay would park a run until a window boundary
/// that has no relationship to the refusal.
pub(crate) fn parse_retry_after_header(headers: &reqwest::header::HeaderMap) -> Option<f64> {
    if let Some(milliseconds) = headers
        .get("retry-after-ms")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .and_then(|value| value.parse::<f64>().ok())
        .filter(|milliseconds| milliseconds.is_finite() && *milliseconds >= 0.0)
    {
        return Some(milliseconds / 1_000.0);
    }

    let value = headers.get(reqwest::header::RETRY_AFTER)?.to_str().ok()?;
    parse_retry_after_value(value, SystemTime::now())
}

pub(crate) fn parse_retry_after_value(value: &str, now: SystemTime) -> Option<f64> {
    let value = value.trim();
    if let Some(seconds) = value
        .parse::<f64>()
        .ok()
        .filter(|&seconds| seconds.is_finite() && seconds >= 0.0)
    {
        return Some(seconds);
    }

    let retry_at = httpdate::parse_http_date(value).ok()?;
    Some(
        retry_at
            .duration_since(now)
            .unwrap_or_default()
            .as_secs_f64(),
    )
}
