//! Proof of an empty prepaid balance from a provider's own HTTP error response.

use broca_protocol::error::{ErrorClass, ProviderError, BILLING_EXHAUSTED};
use broca_protocol::provider::EmptyBalanceProof;
use serde::de::{Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::Value;

use super::failure::ErrorReply;
use crate::spec::WireFamilyId;

pub(super) fn prove(
    url: &reqwest::Url,
    family: Option<WireFamilyId>,
    status: u16,
    reply: &ErrorReply,
    subscription_auth: bool,
) -> Option<EmptyBalanceProof> {
    use WireFamilyId::{AnthropicMessages, OpenAiChat, OpenAiResponses};
    if !reply.exact || subscription_auth || url.scheme() != "https" {
        return None;
    }
    let proof = match (url.host_str()?, family?, status) {
        ("api.anthropic.com", AnthropicMessages, 400) => EmptyBalanceProof::Anthropic,
        ("api.openai.com", OpenAiChat | OpenAiResponses, 429) => EmptyBalanceProof::OpenAi,
        ("api.deepseek.com", OpenAiChat, 402) => EmptyBalanceProof::DeepSeek,
        _ => return None,
    };

    // The usual error parser keeps the last value of a repeated key. Proof must not hide an
    // earlier code or output field that contradicts the apparent refusal.
    serde_json::from_str::<CheckedJson>(&reply.text).ok()?;
    let body: Value = serde_json::from_str(&reply.text).ok()?;
    let root = body.as_object()?;
    let error = match root.get("error") {
        Some(error) => {
            if root.contains_key("code")
                || root.contains_key("message")
                || root.get("type").is_some_and(|kind| kind != "error")
            {
                return None;
            }
            error.as_object()?
        }
        None if proof == EmptyBalanceProof::DeepSeek => root,
        None => return None,
    };
    let kind = error.get("type");
    let code = error.get("code");
    let matches = match proof {
        EmptyBalanceProof::Anthropic => {
            code.is_none()
                && cortexkit_anthropic_policy::anthropic_credit_balance_exhausted_exact(
                    status,
                    kind?.as_str()?,
                    error.get("message")?.as_str()?,
                )
        }
        EmptyBalanceProof::OpenAi => {
            code.and_then(Value::as_str) == Some("credit_balance_exhausted")
                && kind.is_none_or(|kind| kind.is_null() || kind == "insufficient_quota")
        }
        EmptyBalanceProof::DeepSeek => {
            kind.and_then(Value::as_str) == Some("unknown_error")
                && code.is_none_or(|code| code == "invalid_request_error")
                && error.get("message").and_then(Value::as_str) == Some("Insufficient Balance")
        }
    };
    matches.then_some(proof)
}

/// Walk the raw JSON before interpreting any values. The boolean records whether a value is null.
struct CheckedJson(bool);

impl<'de> Deserialize<'de> for CheckedJson {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(JsonCheck)
    }
}

struct JsonCheck;

impl<'de> Visitor<'de> for JsonCheck {
    type Value = CheckedJson;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("provider error JSON")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        const TYPED: [&str; 4] = ["error", "type", "code", "message"];
        const NULL_ONLY: [&str; 6] = [
            "param",
            "usage",
            "choices",
            "output",
            "content",
            "tool_calls",
        ];
        let mut seen = 0u16;
        while let Some((key, CheckedJson(is_null))) = map.next_entry::<String, CheckedJson>()? {
            if let Some(index) = TYPED
                .iter()
                .chain(&NULL_ONLY)
                .position(|field| *field == key)
            {
                let bit = 1 << index;
                if seen & bit != 0 || (index >= TYPED.len() && !is_null) {
                    return Err(serde::de::Error::custom(
                        "contradictory provider error field",
                    ));
                }
                seen |= bit;
            }
        }
        Ok(CheckedJson(false))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        while seq.next_element::<CheckedJson>()?.is_some() {}
        Ok(CheckedJson(false))
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(CheckedJson(true))
    }

    fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<Self::Value, E> {
        Ok(CheckedJson(false))
    }

    fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<Self::Value, E> {
        Ok(CheckedJson(false))
    }

    fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<Self::Value, E> {
        Ok(CheckedJson(false))
    }

    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<Self::Value, E> {
        Ok(CheckedJson(false))
    }

    fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<Self::Value, E> {
        Ok(CheckedJson(false))
    }
}

/// DeepSeek also uses `invalid_request_error` for malformed requests. Only a proven balance
/// refusal overrides that generic classification.
pub(super) fn classify(proof: Option<EmptyBalanceProof>, error: ProviderError) -> ProviderError {
    if proof != Some(EmptyBalanceProof::DeepSeek) {
        return error;
    }
    ProviderError {
        refusal: None,
        class: ErrorClass::Permanent,
        provider_code: Some(BILLING_EXHAUSTED.to_string()),
        resets_at_ms: None,
        resets_at_source: None,
        limit_window: None,
        account_ref: None,
        credential_id: None,
        affordable_max_tokens: None,
        account_continue: None,
        ..error
    }
}
