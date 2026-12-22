//! Model-facing selection for providers without negotiated result types.
use super::{
    map_call_tool_result, map_legacy_call_tool_result, tool_capture, ToolCallId, ToolResult,
};
use cortexkit_role_llm_runner::tool_result_limit::{
    self as limit, LegacyModelProjection as Projection, ResultCut,
};
use cortexkit_role_tool_provider::result::{ContentPart, ToolResult as Reply};
use serde_json::{json, Value};

pub(super) fn map(
    id: &ToolCallId,
    mut raw: Value,
    capture: bool,
) -> (ToolResult, Vec<tool_capture::PendingCapture>) {
    let failed = raw.get("isError").and_then(Value::as_bool) == Some(true);
    let selected = if raw.is_string() {
        select(limit::cut_legacy(&raw), || limit::project_legacy(&raw))
    } else if raw
        .get("content")
        .and_then(Value::as_array)
        .is_some_and(|parts| parts.iter().any(native_part))
    {
        native(&mut raw["content"])
    } else if let Some((cut, facts)) = limit::cut_legacy_envelope(&raw, None) {
        Some((json!(cut.content), Some(facts)))
    } else {
        match limit::project_legacy_envelope(&raw) {
            Projection::Parts(parts) => Some((json!(parts), None)),
            Projection::AdapterMediaRequired => native(&mut raw["content"]),
            // Future projection types require an explicit model-facing adapter too.
            _ => None,
        }
    };
    let Some((content, cut)) = selected else {
        return (crate::content_v1::no_model_content(id), Vec::new());
    };
    let mut clean = json!({"isError":failed});
    clean["content"] = content;
    let (mut result, captures) = if capture {
        map_call_tool_result(id, &clean)
    } else {
        (map_legacy_call_tool_result(id, &clean), Vec::new())
    };
    if failed && cut.is_some() {
        result.provider_error_code = raw
            .get("errorCode")
            .and_then(Value::as_str)
            .map(str::to_owned);
    }
    result.cut = cut;
    (result, captures)
}

fn select(
    cut: Option<(Reply, ResultCut)>,
    project: impl FnOnce() -> Projection,
) -> Option<(Value, Option<ResultCut>)> {
    if let Some((reply, facts)) = cut {
        return Some((json!(reply.content), Some(facts)));
    }
    let Projection::Parts(parts) = project() else {
        return None;
    };
    Some((json!(parts), None))
}

fn native_part(block: &Value) -> bool {
    matches!(
        block["type"].as_str(),
        Some("audio" | "resource" | "resource_link" | "media")
    ) || block["kind"] == "media"
}

/// Keep media in place. Only decoded text consumes the budget, including the
/// text of an embedded resource. Reinsert the kept prefix at its original slots.
fn native(content: &mut Value) -> Option<(Value, Option<ResultCut>)> {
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
    let cut = limit::cut(&mut Reply::new(texts));
    if let Some(cut) = &cut {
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
        blocks.push(json!({"type":"text","text":format!("{prefix}{}",limit::cut_note(cut))}));
    }
    Some((Value::Array(blocks), cut))
}
