//! Removal of the `pattern` keyword from rendered tool declarations, for providers that read it
//! differently from JSON Schema.
//!
//! JSON Schema's `pattern` holds when the regular expression matches anywhere in the string:
//! `"\\S"` means "has a non-space character", and `"^/"` means "starts with a slash". xAI
//! constrains a function tool's arguments to its parameter schema even when the tool is sent
//! with `strict: false`, and it treats `pattern` as a match of the WHOLE string. Production
//! requests to grok over the Responses wire had every string field patterned `"\\S"` filled with
//! the single letter `F`, while fields without a pattern were normal; a `"^/"` pattern would
//! force exactly `"/"`. With the keyword gone the model writes those fields freely, which is
//! what an unanchored pattern meant anyway. The tool's own validation still sees its schema.
//!
//! Only the request body changes: stored tools keep the schema exactly as their provider
//! declared it. The structured-output `submit_result` tool is left alone, because its schema
//! is decided and reported by the structured-output admission, not here.

use broca_protocol::json::Json;
use broca_protocol::request::Tool;
use broca_protocol::structured_output::{Mode, SUBMIT_RESULT_TOOL};
use broca_protocol::wire_node::Node;
use serde_json::Value;

use crate::wire::FrozenRenderConfig;

/// Whether `tool`'s rendered schema loses its `pattern` keywords under `frozen`: the config
/// opted in at admission, and the tool is not the run's structured-output submit tool.
pub(crate) fn drops_patterns(frozen: &FrozenRenderConfig, tool: &Tool) -> bool {
    frozen.drop_tool_schema_patterns
        && !frozen
            .structured_output
            .as_ref()
            .is_some_and(|so| so.mode == Mode::SubmitTool && tool.name == SUBMIT_RESULT_TOOL)
}

/// `schema` without its `pattern` keywords, as a body node. A schema that has none is sent as
/// its held text, so it renders exactly the bytes it did without this step.
pub(crate) fn without_patterns(schema: &Json) -> Node<'_> {
    let mut value = schema.parse();
    if remove_patterns(&mut value) {
        Node::value(value)
    } else {
        Node::Json(schema)
    }
}

/// Remove the `pattern` keyword from every schema node of `schema`, and say whether any was
/// removed. Nothing else is added, removed or reordered.
///
/// The walk follows the positions that hold subschemas: the values of `properties`,
/// `patternProperties`, `dependentSchemas`, `$defs` and `definitions`; `items` (one schema or a
/// list of them), `prefixItems`, `additionalItems`, `additionalProperties`, `unevaluatedItems`,
/// `unevaluatedProperties`, `contains`, `propertyNames`, `not`, `if`, `then` and `else`; and the
/// `anyOf`/`oneOf`/`allOf` branches. A property that is NAMED `pattern` is a key of
/// `properties`, not a keyword of a schema node, so it stays; its own schema is still walked.
/// Values that hold data rather than schemas (`enum`, `const`, `default`, `examples`) are not
/// entered, so a `pattern` member inside them stays too.
pub(crate) fn remove_patterns(schema: &mut Value) -> bool {
    let Value::Object(node) = schema else {
        return false;
    };
    let mut removed = node.remove("pattern").is_some();
    for key in [
        "properties",
        "patternProperties",
        "dependentSchemas",
        "$defs",
        "definitions",
    ] {
        if let Some(Value::Object(children)) = node.get_mut(key) {
            for child in children.values_mut() {
                removed |= remove_patterns(child);
            }
        }
    }
    for key in [
        "items",
        "prefixItems",
        "additionalItems",
        "additionalProperties",
        "unevaluatedItems",
        "unevaluatedProperties",
        "contains",
        "propertyNames",
        "not",
        "if",
        "then",
        "else",
        "anyOf",
        "oneOf",
        "allOf",
    ] {
        match node.get_mut(key) {
            Some(Value::Array(children)) => {
                for child in children {
                    removed |= remove_patterns(child);
                }
            }
            Some(child) => removed |= remove_patterns(child),
            None => {}
        }
    }
    removed
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn stripped(schema: &Value) -> (Value, bool) {
        let mut out = schema.clone();
        let removed = remove_patterns(&mut out);
        (out, removed)
    }

    #[test]
    fn every_subschema_position_loses_its_pattern() {
        let p = || json!("\\S");
        let schema = json!({
            "type": "object",
            "pattern": p(),
            "properties": {
                "path": {"type": "string", "pattern": "^/"},
                "nested": {"type": "object", "properties": {"deep": {"type": "string", "pattern": p()}}},
                "list": {"type": "array", "items": {"type": "string", "pattern": p()}},
                "tuple": {"type": "array", "items": [{"pattern": p()}], "prefixItems": [{"pattern": p()}],
                          "additionalItems": {"pattern": p()}, "unevaluatedItems": {"pattern": p()},
                          "contains": {"pattern": p()}},
                "map": {"type": "object", "additionalProperties": {"pattern": p()},
                        "patternProperties": {"^x-": {"pattern": p()}},
                        "propertyNames": {"pattern": "^[a-z]+$"},
                        "unevaluatedProperties": {"pattern": p()},
                        "dependentSchemas": {"a": {"pattern": p()}}},
                "choice": {"anyOf": [{"pattern": p()}], "oneOf": [{"pattern": p()}], "allOf": [{"pattern": p()}]},
                "negated": {"not": {"pattern": p()}},
                "conditional": {"if": {"pattern": p()}, "then": {"pattern": p()}, "else": {"pattern": p()}},
                "ref": {"$ref": "#/$defs/name"}
            },
            "$defs": {"name": {"type": "string", "pattern": p()}},
            "definitions": {"id": {"type": "string", "pattern": p()}}
        });
        let (out, removed) = stripped(&schema);
        assert!(removed);
        assert!(
            !out.to_string().contains("pattern\":"),
            "a pattern keyword survived: {out}"
        );
        // Everything around the keywords is kept.
        assert_eq!(out["properties"]["path"], json!({"type": "string"}));
        assert_eq!(out["properties"]["tuple"]["items"], json!([{}]));
        assert_eq!(
            out["properties"]["map"]["patternProperties"],
            json!({"^x-": {}})
        );
        assert_eq!(out["properties"]["ref"], json!({"$ref": "#/$defs/name"}));
        assert_eq!(out["$defs"]["name"], json!({"type": "string"}));
    }

    #[test]
    fn a_property_named_pattern_is_kept_and_only_its_keyword_goes() {
        let schema = json!({
            "type": "object",
            "properties": {
                "pattern": {"type": "string", "description": "regex to search", "pattern": "\\S"},
                "glob": {"type": "string"}
            },
            "required": ["pattern"]
        });
        let (out, removed) = stripped(&schema);
        assert!(removed);
        assert_eq!(
            out,
            json!({
                "type": "object",
                "properties": {
                    "pattern": {"type": "string", "description": "regex to search"},
                    "glob": {"type": "string"}
                },
                "required": ["pattern"]
            })
        );
    }

    #[test]
    fn data_values_and_unpatterned_schemas_are_untouched() {
        let schema = json!({
            "type": "object",
            "properties": {
                "mode": {"enum": [{"pattern": "a"}], "default": {"pattern": "b"}},
                "fixed": {"const": {"pattern": "c"}, "examples": [{"pattern": "d"}]},
                "flag": {"type": "boolean"}
            },
            "additionalProperties": false
        });
        let (out, removed) = stripped(&schema);
        assert!(!removed);
        assert_eq!(out, schema);
    }

    #[test]
    fn an_unpatterned_schema_renders_its_held_text() {
        let schema =
            Json::from_value(&json!({"type": "object", "properties": {"a": {"type": "string"}}}));
        assert!(matches!(without_patterns(&schema), Node::Json(_)));
        let patterned = Json::from_value(&json!({"type": "string", "pattern": "\\S"}));
        assert_eq!(
            without_patterns(&patterned).to_value(),
            json!({"type": "string"})
        );
        // The held schema itself is not changed.
        assert_eq!(patterned.parse()["pattern"], "\\S");
    }
}
