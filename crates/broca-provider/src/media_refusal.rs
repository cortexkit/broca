//! An aggregate-media refusal must be recognized from a captured family-specific response.
//! Generic HTTP 400/413 and context length errors do not establish that media caused a refusal.

use broca_protocol::{
    error::MediaFailure,
    media_limits::{MediaKind, MediaLimit, MediaOver, MediaRefusal},
    ErrorClass, ProviderError,
};
use serde_json::Value;

#[cfg(feature = "live")]
use crate::spec::WireFamilyId;

#[cfg(feature = "live")]
pub(crate) fn classify(
    family: WireFamilyId,
    status: u16,
    body: &str,
    error: ProviderError,
) -> ProviderError {
    let classify = match family {
        WireFamilyId::AnthropicMessages => anthropic_messages,
        WireFamilyId::BedrockConverse => bedrock_converse,
        WireFamilyId::Gemini => gemini,
        WireFamilyId::GoogleCodeAssist => google_codeassist,
        WireFamilyId::OpenAiChat => openai_chat,
        WireFamilyId::OpenAiResponses => openai_responses,
        WireFamilyId::OpenAiResponsesChatgpt => openai_responses_chatgpt,
    };
    apply(error, classify(status, body))
}

type Classified = Option<(MediaOver, &'static str, Option<&'static [MediaKind]>)>;

fn apply(mut error: ProviderError, classified: Classified) -> ProviderError {
    if let Some((limit, provider_code, kinds)) = classified {
        // The loop may resend this step with a smaller body. The transport must not retry
        // the unchanged request or classify the refusal as a context-window overflow.
        error.class = ErrorClass::Permanent;
        error.media_failure = Some(Box::new(MediaFailure::Refused(MediaRefusal {
            limits: vec![limit],
            provider_detail_code: Some(provider_code.into()),
            counted_kinds: kinds.map(<[MediaKind]>::to_vec),
            ..Default::default()
        })));
    }
    error
}

#[cfg(feature = "live")]
fn anthropic_messages(status: u16, body: &str) -> Classified {
    let body: Value = serde_json::from_str(body).ok()?;
    let error = body.get("error")?;
    match (status, error.get("type")?.as_str()?) {
        (400, "invalid_request_error") => {
            let message = error.get("message")?.as_str()?;
            let numbers = message.strip_prefix("too many images and documents:")?;
            let (value, actual) = bounds(anthropic_count(numbers));
            Some((
                MediaOver::new(MediaLimit::Count, value, actual),
                "invalid_request_error",
                Some(&[MediaKind::Document, MediaKind::Image]),
            ))
        }
        (413, "request_too_large") => Some((
            MediaOver::new(MediaLimit::RequestBytes, None, None),
            "request_too_large",
            None,
        )),
        _ => None,
    }
}

#[cfg(feature = "live")]
fn anthropic_count(numbers: &str) -> Option<(u64, u64)> {
    let (observed, max) = numbers.split_once('>')?;
    let (images, documents) = observed.split_once('+')?;
    Some((
        number(max)?,
        number(images)?.checked_add(number(documents)?)?,
    ))
}

fn number(raw: &str) -> Option<u64> {
    let raw = raw.trim();
    if !raw.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    raw.parse().ok()
}

fn bounds(pair: Option<(u64, u64)>) -> (Option<u64>, Option<u64>) {
    // Both sides must fit the ride's JSON integer representation and describe a violation.
    pair.filter(|&(max, actual)| max < actual && actual <= 9_007_199_254_740_991)
        .map_or((None, None), |(max, actual)| (Some(max), Some(actual)))
}

#[cfg(feature = "live")]
fn bedrock_converse(_status: u16, _body: &str) -> Classified {
    None
}
#[cfg(feature = "live")]
fn gemini(_status: u16, _body: &str) -> Classified {
    None
}
#[cfg(feature = "live")]
fn google_codeassist(_status: u16, _body: &str) -> Classified {
    None
}
#[cfg(feature = "live")]
fn openai_chat(status: u16, body: &str) -> Classified {
    if status != 400 {
        return None;
    }
    let body: Value = serde_json::from_str(body).ok()?;
    openai_image_count(body.get("error")?)
}
#[cfg(feature = "live")]
fn openai_responses(_status: u16, _body: &str) -> Classified {
    None
}
#[cfg(feature = "live")]
fn openai_responses_chatgpt(_status: u16, _body: &str) -> Classified {
    None
}

fn openai_image_count(error: &Value) -> Classified {
    const CODE: &str = "max_images_per_request";
    if error.get("code")?.as_str()? != CODE {
        return None;
    }
    let (value, actual) = bounds(error.get("message").and_then(Value::as_str).and_then(
        |message| {
            // The live spelling is "containted". Also accept the grammatical spelling, but
            // never infer limits from numbers in an unfamiliar message.
            let numbers = message
                .strip_prefix("Request containted ")
                .or_else(|| message.strip_prefix("Request contained "))?;
            let (actual, max) = numbers
                .strip_suffix(" images allowed per request.")?
                .split_once(" images, max ")?;
            Some((number(max)?, number(actual)?))
        },
    ));
    Some((
        MediaOver::new(MediaLimit::Count, value, actual),
        CODE,
        Some(&[MediaKind::Image]),
    ))
}

/// OpenAI Responses reports the observed count rejection inside a successful HTTP stream.
pub(crate) fn responses_stream(event: &Value, error: ProviderError) -> ProviderError {
    let detail = match event.get("type").and_then(Value::as_str) {
        Some("error") => event
            .get("error")
            .filter(|detail| detail.is_object())
            .or(Some(event)),
        Some("response.failed") => event.pointer("/response/error"),
        _ => None,
    };
    apply(error, detail.and_then(openai_image_count))
}
