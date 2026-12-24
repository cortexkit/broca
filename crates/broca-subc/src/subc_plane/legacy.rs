//! Model-facing selection for providers without negotiated result types.
use super::{map_call_tool_result, map_legacy_call_tool_result, tool_capture, ToolCallId};
use crate::content_v1::Versions;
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
) -> (Versions, Vec<Vec<tool_capture::PendingCapture>>) {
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
    let over = selected.cut.map(|(stored, cut)| {
        let mut kept = stored.clone();
        kept.as_array_mut().and_then(Vec::pop);
        let (kept, mut stored) = (mapped(kept), mapped(stored));
        stored.result.cut = Some(cut);
        (kept, stored)
    });
    let mut versions = Versions {
        over,
        ..Versions::within_limits(whole)
    };
    if failed && versions.over.is_some() {
        let code = raw.get("errorCode").and_then(Value::as_str);
        for version in versions.each() {
            version.result.provider_error_code = code.map(str::to_owned);
        }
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
