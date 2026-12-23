//! Provider prompt-cache hint emission helpers.

use crate::wire::MOONSHOT_HOUR_RETENTION;

/// Convert the frozen OpenAI retention vocabulary to the current wire spelling.
/// The frozen policy keeps the spec's semantic value (`in-memory`); the API field
/// spells the same retention mode as `in_memory`.
///
/// `None` for Moonshot's one hour, which `prompt_cache_retention` has no value for: OpenAI
/// refuses a request that carries it. Only a new run on Moonshot's paid API freezes
/// such a policy (see `FrozenRenderConfig::freeze_cache_policy`), so this only guards a config for
/// another route that holds one anyway.
pub(crate) fn openai_prompt_cache_retention_wire_value(retention: &str) -> Option<&str> {
    match retention {
        "in-memory" => Some("in_memory"),
        MOONSHOT_HOUR_RETENTION => None,
        other => Some(other),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn openai_retention_wire_spelling_maps_only_in_memory() {
        assert_eq!(
            openai_prompt_cache_retention_wire_value("in-memory"),
            Some("in_memory")
        );
        assert_eq!(openai_prompt_cache_retention_wire_value("24h"), Some("24h"));
        assert_eq!(openai_prompt_cache_retention_wire_value("1h"), None);
    }
}
