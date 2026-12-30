//! Model-facing selection for providers without negotiated result types.
use super::{map_call_tool_result, map_legacy_call_tool_result, tool_capture, ToolCallId};
use crate::content_v1::Versions;
use broca_core::tool_media::ArrivedFile;
use cortexkit_role_llm_runner::tool_result_limit::{
    self as limit, LegacyModelProjection as Projection, ResultCut,
};
use cortexkit_role_tool_provider::result::{ContentPart, ToolResult as Reply};
use serde_json::{json, Value};

/// The model-facing content of a reply: all of it, and for one over the model's limits also what
/// fits with the cut's note as its last block, and what was left out.
struct Selected {
    whole: Value,
    cut: Option<(Value, ResultCut)>,
}

pub(super) fn map(
    id: &ToolCallId,
    mut raw: Value,
    capture: bool,
) -> (Versions, Vec<Vec<ArrivedFile>>) {
    let failed = raw.get("isError").and_then(Value::as_bool) == Some(true);
    let selected = if raw.is_string() {
        select(limit::cut_legacy(&raw), limit::project_legacy(&raw))
    } else if raw
        .get("content")
        .and_then(Value::as_array)
        .is_some_and(|parts| parts.iter().any(native_part))
    {
        native(&mut raw["content"])
    } else {
        match limit::project_legacy_envelope(&raw) {
            Projection::AdapterMediaRequired => native(&mut raw["content"]),
            projection => select(limit::cut_legacy_envelope(&raw, None), projection),
        }
    };
    let Some(selected) = selected else {
        let result = crate::content_v1::no_model_content(id);
        return (Versions::by_runner(result), Vec::new());
    };
    let mut captures = Vec::new();
    let mut mapped = |content: Value| {
        let clean = json!({"isError": failed, "content": content});
        if capture {
            let (result, pending) = map_call_tool_result(id, &clean);
            captures.push(pending);
            result
        } else {
            map_legacy_call_tool_result(id, &clean).into()
        }
    };
    let whole = mapped(selected.whole);
    let cut = selected.cut.map(|(stored, cut)| {
        let mut stored = mapped(stored);
        stored.result.cut = Some(cut);
        stored
    });
    let mut versions = Versions {
        cut,
        ..Versions::within_limits(whole)
    };
    let code = if failed {
        broca_protocol::content::bounded_provider_error_code(
            raw.get("errorCode").and_then(Value::as_str),
        )
    } else {
        None
    };
    for version in versions.each() {
        version.result.provider_error_code = code.clone();
    }
    (versions, captures)
}

fn select(cut: Option<(Reply, ResultCut)>, projection: Projection) -> Option<Selected> {
    // Future projection types require an explicit model-facing adapter too.
    let Projection::Parts(parts) = projection else {
        return None;
    };
    Some(Selected {
        whole: json!(parts),
        cut: cut.map(|(reply, facts)| (json!(reply.content), facts)),
    })
}

fn native_part(block: &Value) -> bool {
    matches!(
        block["type"].as_str(),
        Some("audio" | "resource" | "resource_link" | "media")
    ) || block["kind"] == "media"
}

/// Keep media in place. Only decoded text consumes the budget, including the
/// text of an embedded resource. Reinsert the kept prefix at its original slots.
fn native(content: &mut Value) -> Option<Selected> {
    let mut blocks = std::mem::take(content.as_array_mut()?);
    let mut texts = Vec::new();
    let mut bytes = 0;
    for b in &mut blocks {
        let text = match b["type"].as_str() {
            Some("text") => b["text"].as_str()?,
            Some("resource") if b["resource"].get("blob").is_none() => {
                b["resource"]["text"].as_str()?
            }
            Some("resource")
                if b["resource"]["blob"].is_string() && b["resource"].get("text").is_none() =>
            {
                continue
            }
            Some("image" | "audio") if b["data"].is_string() && b["mimeType"].is_string() => {
                continue
            }
            Some("resource_link") if b["uri"].is_string() => continue,
            _ if tool_capture::supplied_reference(b).is_some() => continue,
            _ => return None,
        };
        bytes += text.len();
        texts.push(ContentPart::text(text));
        *b = json!({"type":"text","text":text});
    }
    let whole = Value::Array(blocks.clone());
    let cut = limit::cut(&mut Reply::new(texts)).map(|cut| {
        let mut left = bytes - cut.bytes_omitted;
        let mut newline = false;
        blocks.retain_mut(|b| {
            if b["type"] != "text" {
                return true;
            }
            if left == 0 {
                return false;
            }
            let text = b["text"].as_str().expect("validated text");
            let kept = &text[..left.min(text.len())];
            left -= kept.len();
            if !kept.is_empty() {
                newline = !kept.ends_with('\n');
            }
            if kept.len() != text.len() {
                b["text"] = json!(kept);
            }
            true
        });
        let prefix = if newline { "\n" } else { "" };
        blocks.push(json!({"type":"text","text":format!("{prefix}{}", limit::cut_note(&cut))}));
        (Value::Array(blocks), cut)
    });
    Some(Selected { whole, cut })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_envelope_keeps_a_bounded_error_code_cut_or_uncut() {
        let id = ToolCallId("legacy-code".into());
        let max = "a".repeat(broca_protocol::content::PROVIDER_ERROR_CODE_MAX_BYTES);
        let over = "a".repeat(broca_protocol::content::PROVIDER_ERROR_CODE_MAX_BYTES + 1);
        let long_text = format!("{}x", "x".repeat(51_200));
        let cases = [
            (
                "short valid",
                json!({"content":[{"type":"text","text":"no"}],"isError":true,"errorCode":"not_found"}),
                Some("not_found".to_owned()),
                false,
            ),
            (
                "cut valid",
                json!({"content":[{"type":"text","text":long_text}],"isError":true,"errorCode":"not_found"}),
                Some("not_found".to_owned()),
                true,
            ),
            (
                "max length",
                json!({"content":[{"type":"text","text":"no"}],"isError":true,"errorCode":max}),
                Some(max.clone()),
                false,
            ),
            (
                "over length",
                json!({"content":[{"type":"text","text":"no"}],"isError":true,"errorCode":over}),
                None,
                false,
            ),
            (
                "spaces",
                json!({"content":[{"type":"text","text":"no"}],"isError":true,"errorCode":"bad code"}),
                None,
                false,
            ),
            (
                "newline",
                json!({"content":[{"type":"text","text":"no"}],"isError":true,"errorCode":"bad\ncode"}),
                None,
                false,
            ),
            (
                "non-ascii",
                json!({"content":[{"type":"text","text":"no"}],"isError":true,"errorCode":"naïve"}),
                None,
                false,
            ),
            (
                "empty code",
                json!({"content":[{"type":"text","text":"no"}],"isError":true,"errorCode":""}),
                None,
                false,
            ),
            (
                "not failed",
                json!({"content":[{"type":"text","text":"no"}],"isError":false,"errorCode":"not_found"}),
                None,
                false,
            ),
        ];
        for (name, raw, expected, cut) in cases {
            let (mut versions, _) = map(&id, raw, false);
            assert_eq!(versions.stored().is_error, name != "not failed", "{name}");
            assert_eq!(versions.stored().cut.is_some(), cut, "{name}");
            for version in versions.each() {
                assert_eq!(version.result.provider_error_code, expected, "{name}");
            }
        }

        // An envelope without `errorCode` serializes to exactly the bytes it had before.
        let (uncoded, _) = map(
            &id,
            json!({"content":[{"type":"text","text":"no"}],"isError":true}),
            false,
        );
        assert_eq!(
            serde_json::to_string(uncoded.stored()).unwrap(),
            r#"{"tool_call_id":"legacy-code","output":{"kind":"error","message":"no"},"is_error":true}"#,
        );
    }
}
