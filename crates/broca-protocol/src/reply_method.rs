//! Reply-method labels are display metadata, not content sent to a provider.

use serde::{Deserialize, Deserializer};

pub use cortexkit_role_llm_runner::reply_method::ReplyMethod;

pub fn from_name(name: &str) -> Option<ReplyMethod> {
    match name {
        "say" => Some(ReplyMethod::Say),
        "text" => Some(ReplyMethod::Text),
        _ => None,
    }
}

pub fn name(method: ReplyMethod) -> Option<&'static str> {
    match method {
        ReplyMethod::Say => Some("say"),
        ReplyMethod::Text => Some("text"),
        _ => None,
    }
}

/// Readers ignore future labels, but not a value of the wrong JSON type.
pub fn deserialize_optional<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<ReplyMethod>, D::Error> {
    Ok(Option::<String>::deserialize(deserializer)?
        .as_deref()
        .and_then(from_name))
}
