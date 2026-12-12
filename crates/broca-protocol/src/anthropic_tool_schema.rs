//! Tool input schema rules shared by the Anthropic renderer and its signed-prefix digest.

use serde_json::Value;

/// Earlier Anthropic renderers sent the original tool definitions verbatim.
pub const ROOT_COMBINATOR_RENDERER_VERSION: u32 = 5;

const ROOT_COMBINATORS: [&str; 3] = ["oneOf", "anyOf", "allOf"];

/// Claude rejects these keys at the root of a tool schema, even without strict mode.
/// Only reduce schemas that declare their own object parameters outside the branches.
pub fn needs_root_reduction(schema: &Value) -> bool {
    schema.get("type").and_then(Value::as_str) == Some("object")
        && schema.get("properties").is_some_and(Value::is_object)
        && ROOT_COMBINATORS
            .iter()
            .any(|key| schema.get(*key).is_some())
}

/// Remove the unsupported keys from a wire copy, leaving nested constraints intact.
pub fn reduce_root(schema: &mut Value) -> bool {
    if !needs_root_reduction(schema) {
        return false;
    }
    let members = schema
        .as_object_mut()
        .expect("tool schema has object parameters");
    for key in ROOT_COMBINATORS {
        members.remove(key);
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn reduction_keeps_object_parameters_and_nested_constraints() {
        let expected = json!({
            "type": "object",
            "properties": {"entry": {"anyOf": [{"type": "string"}, {"type": "integer"}]}},
            "required": ["entry"],
            "additionalProperties": false,
        });
        for key in ["oneOf", "anyOf", "allOf"] {
            let mut schema = expected.clone();
            schema[key] = json!([{"required": ["entry"]}]);
            assert!(reduce_root(&mut schema));
            assert_eq!(schema, expected);
        }
    }

    #[test]
    fn branches_that_define_the_only_parameters_are_not_removed() {
        let original = json!({
            "type": "object",
            "oneOf": [{"type": "object", "properties": {"entry": {"type": "string"}}}],
        });
        let mut schema = original.clone();
        assert!(!reduce_root(&mut schema));
        assert_eq!(schema, original);
    }
}
