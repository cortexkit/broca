//! Explicit mapping for negotiated `tool-result/v1` tool results.
//!
//! Callers must establish both the route's declaration and the tool catalog's opt-in before
//! decoding a reply with the role's types; reply shape alone is not negotiation.

use base64::{engine::general_purpose::STANDARD, Engine};
use broca_core::{Mapped, UncutResult};
use broca_protocol::{ToolCallId, ToolOutput, ToolResult};
use cortexkit_role_llm_runner::tool_result_limit::{self, ResultCut};
use cortexkit_role_tool_provider::result::{self, ContentPart};
use serde_json::Value;

pub(crate) use broca_protocol::content::dropped_media_notice;

pub(crate) fn json_dump_text_bytes<'a>(
    tool_name: &str,
    mut texts: impl Iterator<Item = &'a str> + Clone,
) -> Option<usize> {
    if json_dump_exempt(tool_name) || texts.clone().map(str::len).sum::<usize>() < 200 {
        return None;
    }
    let first = texts.next()?;
    let text = if texts.clone().next().is_none() {
        std::borrow::Cow::Borrowed(first)
    } else {
        std::borrow::Cow::Owned(std::iter::once(first).chain(texts).collect::<String>())
    };
    let text = text.trim();
    if text.len() < 200 {
        return None;
    }
    // The whole text is a JSON object or array, or a JSON string whose content is one (JSON
    // encoded twice). JSON quoted inside other text, such as a code excerpt with an escaped JSON
    // literal, doesn't count: search, grep and outline results quote source files, and source
    // is full of it.
    let object_or_array = |text: &str| {
        matches!(text.as_bytes().first(), Some(b'{' | b'['))
            && serde_json::from_str::<serde_json::Value>(text)
                .is_ok_and(|value| !is_provider_error_envelope(&value))
    };
    let double_encoded = || {
        text.starts_with('"')
            && serde_json::from_str::<String>(text).is_ok_and(|inner| object_or_array(inner.trim()))
    };
    (object_or_array(text) || double_encoded()).then_some(text.len())
}

/// A provider error shown as one JSON object with a non-empty string `code` and `message` (other
/// members such as `outcome` allowed). Third-Party Harnesses shows provider errors this way on
/// purpose, so it is readable, not a dump. Prefrontal's diagnostics collector applies the same
/// rule (`is_provider_error_envelope`), so both programs count the same results.
fn is_provider_error_envelope(value: &serde_json::Value) -> bool {
    let text_member = |name: &str| value.get(name).and_then(serde_json::Value::as_str);
    value.is_object()
        && text_member("code").is_some_and(|code| !code.is_empty())
        && text_member("message").is_some_and(|message| !message.trim().is_empty())
}

fn json_dump_exempt(tool_name: &str) -> bool {
    matches!(
        tool_name,
        "bash" | "read" | "read_json" | "codemode" | "todowrite"
    )
}

pub(crate) fn json_dump_output_text_bytes(
    tool_name: &str,
    output: &broca_protocol::ToolOutput,
) -> Option<usize> {
    use broca_protocol::{ToolOutput, ToolOutputPart};
    if json_dump_exempt(tool_name) {
        return None;
    }
    match output {
        ToolOutput::Text { text } => {
            json_dump_text_bytes(tool_name, std::iter::once(text.as_str()))
        }
        ToolOutput::Error { message, .. } => {
            json_dump_text_bytes(tool_name, std::iter::once(message.as_str()))
        }
        ToolOutput::Parts { parts } => json_dump_text_bytes(
            tool_name,
            parts.iter().filter_map(|part| match part {
                ToolOutputPart::Text { text } => Some(text.as_str()),
                ToolOutputPart::Media { .. } => None,
            }),
        ),
        // Already stored typed JSON results still need diagnostics on replay.
        ToolOutput::Json { value } if value.is_object() || value.is_array() => {
            let bytes = value.text().len();
            (bytes >= 200).then_some(bytes)
        }
        ToolOutput::Json { .. } | ToolOutput::Denied { .. } => None,
    }
}

/// Why a decoded reply cannot become a final model-facing result.
#[derive(Debug)]
pub enum MapError {
    Invalid(result::ResultProblem),
    /// Interim content belongs to the held-call lifecycle, never to the model's final answer.
    ProviderHeld,
    ImageData(base64::DecodeError),
}

impl std::fmt::Display for MapError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(problem) => write!(f, "malformed content/v1 tool result: {problem}"),
            Self::ProviderHeld => f.write_str("provider-held reply is not a final tool result"),
            Self::ImageData(error) => write!(f, "invalid content/v1 image data: {error}"),
        }
    }
}

impl std::error::Error for MapError {}

/// Validates a negotiated final reply and measures it. Replies within the limits use the legacy
/// storage normalization, preserving their stored text and rendered prompts.
pub fn map_content_v1_result(
    id: &ToolCallId,
    reply: &result::ToolResult,
) -> Result<UncutResult, MapError> {
    map_content_v1_intake(id, reply).map(|(versions, _)| versions.into())
}

/// What an [`UncutResult`] is made of, while its files can still be captured in every version of the
/// answer at once.
#[derive(Clone)]
pub(crate) struct Versions {
    /// All of the answer, which within the limits is all there is.
    pub whole: Mapped,
    /// For an answer over the limits: what fits, with the cut's note and counts.
    pub cut: Option<Mapped>,
    /// The runner wrote the result, because the provider's answer can't be used.
    pub by_runner: bool,
}

impl Versions {
    pub fn within_limits(whole: impl Into<Mapped>) -> Self {
        Self {
            whole: whole.into(),
            cut: None,
            by_runner: false,
        }
    }

    pub fn by_runner(result: ToolResult) -> Self {
        Self {
            by_runner: true,
            ..Self::within_limits(result)
        }
    }

    /// What the chat keeps when no hook changes the answer.
    pub fn stored(&self) -> &ToolResult {
        &self.cut.as_ref().unwrap_or(&self.whole).result
    }

    pub fn each(&mut self) -> impl Iterator<Item = &mut Mapped> {
        std::iter::once(&mut self.whole).chain(&mut self.cut)
    }
}

impl From<Versions> for UncutResult {
    fn from(versions: Versions) -> Self {
        match versions.cut {
            Some(stored) => UncutResult::over_limits(versions.whole, stored.result),
            None if versions.by_runner => UncutResult::by_runner(versions.whole.result),
            None => UncutResult::within_limits(versions.whole),
        }
    }
}

/// Alongside the answer, returns the normalized input of each of its versions for optional media
/// capture. Keeping both from the same reply prevents media capture from restoring cut text.
pub(crate) fn map_content_v1_intake(
    id: &ToolCallId,
    reply: &result::ToolResult,
) -> Result<(Versions, Vec<Value>), MapError> {
    if reply.held().is_some() {
        return Err(MapError::ProviderHeld);
    }
    result::validate(reply).map_err(MapError::Invalid)?;
    for part in &reply.content {
        if let ContentPart::Image(image) = part {
            STANDARD.decode(&image.data).map_err(MapError::ImageData)?;
        }
    }
    let raw_of = |reply: &result::ToolResult| {
        serde_json::to_value(reply).expect("tool results serialize as JSON")
    };
    let mut whole = result::ToolResult::new(tool_result_limit::project(reply).to_vec());
    whole.is_error = reply.is_error;
    whole.error_code = reply.error_code.clone();
    let mut stored = whole.clone();
    let Some(cut) = tool_result_limit::cut(&mut stored) else {
        let raw = raw_of(&whole);
        let mut whole = crate::subc_plane::map_legacy_call_tool_result(id, &raw);
        whole.provider_error_code =
            broca_protocol::content::bounded_provider_error_code(reply.error_code.as_deref());
        return Ok((Versions::within_limits(whole), vec![raw]));
    };
    // Unknown parts count as canonical JSON and stay whole when they fit. Make them text only
    // after measuring and cutting, so media capture won't mistake their data for a known
    // attachment type. The whole answer gets them as text too: a hook has to see everything that
    // may stay after the cut.
    for part in [&mut whole, &mut stored]
        .into_iter()
        .flat_map(|reply| &mut reply.content)
    {
        if let ContentPart::Unknown(value) = part {
            *part = ContentPart::text(
                serde_jcs::to_string(value).expect("a JSON value has a canonical form"),
            );
        }
    }
    let raws = vec![raw_of(&whole), raw_of(&stored)];
    let mapped = |parts: &[ContentPart], cut: Option<ResultCut>| ToolResult {
        provider_error_code: broca_protocol::content::bounded_provider_error_code(
            reply.error_code.as_deref(),
        ),
        ..joined_result(id, parts, reply.is_error == Some(true), cut)
    };
    // Joined as one text, the note is put after the parts that stay by `joined_result`.
    let kept = &stored.content[..stored.content.len() - 1];
    Ok((
        Versions {
            whole: mapped(&whole.content, None).into(),
            cut: Some(mapped(kept, Some(cut)).into()),
            by_runner: false,
        },
        raws,
    ))
}

pub(crate) fn no_model_content(id: &ToolCallId) -> ToolResult {
    broca_core::tool_results::live_outcome_unknown_result(
        id,
        tool_result_limit::NO_MODEL_FACING_CONTENT.trim_end_matches('.'),
    )
}

pub(crate) fn legacy_content_valid(raw: &Value) -> bool {
    raw.get("content")
        .and_then(Value::as_array)
        .is_some_and(|blocks| {
            blocks
                .iter()
                .all(|block| match block.get("type").and_then(Value::as_str) {
                    Some("text") | None => {
                        block.get("text").is_some_and(Value::is_string)
                            || block.get("kind").is_some_and(Value::is_string)
                    }
                    Some(kind) => !kind.is_empty(),
                })
        })
}

/// An answer over the limits as one text: its parts with image notices in their places, and the
/// note of its `cut`. The note always starts a line of its own, and never comes after a blank one.
fn joined_result(
    id: &ToolCallId,
    parts: &[ContentPart],
    is_error: bool,
    cut: Option<ResultCut>,
) -> ToolResult {
    let mut text = String::new();
    let start_line = |text: &mut String| {
        if !text.is_empty() && !text.ends_with('\n') {
            text.push('\n');
        }
    };
    for part in parts {
        match part {
            ContentPart::Text { text: part } => text.push_str(part),
            ContentPart::Image(image) => {
                start_line(&mut text);
                text.push_str(&dropped_media_notice(&image.mime_type));
                text.push('\n');
            }
            _ => {}
        }
    }
    if let Some(cut) = &cut {
        start_line(&mut text);
        text.push_str(&tool_result_limit::cut_note(cut));
    }
    let output = if is_error {
        ToolOutput::error(text)
    } else {
        ToolOutput::Text { text: text.into() }
    };
    ToolResult {
        tool_call_id: id.clone(),
        output,
        is_error,
        cut,
        provider_error_code: None,
        refused: false,
    }
}

/// A refusal over the model's limits, which is recorded with the provider's `code`.
pub(crate) fn refusal_over_limits(
    id: &ToolCallId,
    code: &str,
    message: &str,
) -> Option<UncutResult> {
    let mut stored = message.to_owned();
    let cut = tool_result_limit::cut_refusal(&mut stored)?;
    let refusal = |message: &str, cut| ToolResult {
        tool_call_id: id.clone(),
        output: ToolOutput::error(message),
        is_error: true,
        cut,
        provider_error_code: broca_protocol::content::bounded_provider_error_code(Some(code)),
        refused: false,
    };
    Some(UncutResult::over_limits(
        refusal(message, None),
        refusal(&stored, Some(cut)),
    ))
}

/// What a call without a hook gets of `result`: only the cut.
#[cfg(test)]
pub(crate) fn stored(result: UncutResult) -> ToolResult {
    let call = broca_core::PostToolCall {
        run_id: "run",
        step_id: 1,
        tool: "tool",
        call_key: "key",
    };
    futures::executor::block_on(result.settle(None, None, call)).result
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use broca_protocol::{CallOptions, ContentBlock, Message, Role, ToolOutput};
    use broca_provider::{
        families::{anthropic_frozen_config, AnthropicMessages},
        wire::WireFamily,
    };
    use serde_json::json;

    pub(crate) fn render_model_request(result: ToolResult) -> Vec<u8> {
        let request = CallOptions::new(vec![Message::new(
            Role::Tool,
            vec![ContentBlock::ToolResult(result)],
        )]);
        AnthropicMessages.render(&anthropic_frozen_config("content-v1-model"), &request)
    }

    fn map(raw: serde_json::Value) -> Result<ToolResult, MapError> {
        let reply = serde_json::from_value(raw).unwrap();
        map_content_v1_result(&ToolCallId("call_01".into()), &reply).map(stored)
    }

    #[test]
    fn cut_content_v1_keeps_the_prefix_and_appends_the_exact_note() {
        let kept = "ab\r\n".repeat(2_000);
        let reply = result::ToolResult::new(vec![ContentPart::text(format!("{kept}ab\r\n"))]);
        let stored = map_content_v1_result(&ToolCallId("cut".into()), &reply)
            .map(super::stored)
            .unwrap();
        let ToolOutput::Text { text } = &stored.output else {
            panic!("a cut successful reply must remain text");
        };
        assert_eq!(
            text.strip_prefix(&kept),
            Some(tool_result_limit::cut_note(&ResultCut::new(1, 4)).as_str()),
            "keep exactly the first 2,000 complete CRLF lines, then the cut note"
        );
    }

    #[test]
    fn cut_content_v1_keeps_error_code_unknown_parts_and_images() {
        let kept = "line\n".repeat(1_999);
        let reply = serde_json::from_value(json!({
            "isError":true, "errorCode":"script_failed",
            "structuredContent":{"ignored":"x".repeat(65_537)},
            "content":[
                {"type":"text","text":kept},
                {"type":"future","value":1.0},
                {"type":"text","text":"omitted\n"},
                {"type":"image","mimeType":"image/png","data":"AA==","width":1,"height":1},
                {"type":"text","text":"gone"}
            ]
        }))
        .unwrap();
        let (versions, mut raws) =
            map_content_v1_intake(&ToolCallId("cut".into()), &reply).unwrap();
        let stored = versions.stored();
        assert!(stored.is_error);
        assert_eq!(stored.provider_error_code.as_deref(), Some("script_failed"));
        assert_eq!(stored.cut, Some(ResultCut::new(2, 12)));
        let raw = raws.pop().unwrap();
        assert!(raw.get("structuredContent").is_none());
        assert_eq!(
            reply.structured_content.as_ref().unwrap()["ignored"]
                .as_str()
                .unwrap()
                .len(),
            65_537
        );
        assert_eq!(raw["content"][1]["text"], r#"{"type":"future","value":1}"#);
        assert_eq!(raw["content"][2]["type"], "image");
        assert_eq!(
            raw["content"][3]["text"],
            tool_result_limit::cut_note(&ResultCut::new(2, 12))
        );
        assert_eq!(raw["content"].as_array().unwrap().len(), 4);
        assert!(stored
            .output
            .model_text()
            .ends_with(raw["content"][3]["text"].as_str().unwrap()));
    }

    /// The note as llm-runner 0.10.43 words it, written out so the singular counts are checked
    /// as text rather than through the helper that builds them.
    const ONE_BYTE_NOTE: &str =
        "[The runner cut this result: 0 more lines (1 byte) were left out.]";
    const ONE_LINE_ONE_BYTE_NOTE: &str =
        "[The runner cut this result: 1 more line (1 byte) was left out.]";

    fn cut_text(raw: serde_json::Value) -> (String, Option<ResultCut>) {
        let stored = map(raw).unwrap();
        (stored.output.model_text(), stored.cut)
    }

    #[test]
    fn cut_note_starts_its_own_line_after_kept_text_without_a_line_end() {
        // One line one byte over the byte limit: all 51,200 bytes that fit are kept, and the
        // `\n` before the note takes nothing from them, as the note itself doesn't.
        let (text, cut) = cut_text(json!({"content":[{"type":"text","text":"x".repeat(51_201)}]}));
        assert_eq!(cut, Some(ResultCut::new(0, 1)));
        assert_eq!(text, format!("{}\n{ONE_BYTE_NOTE}", "x".repeat(51_200)));
    }

    #[test]
    fn cut_note_after_kept_text_that_ends_a_line_adds_no_newline() {
        let (text, cut) = cut_text(
            json!({"content":[{"type":"text","text":format!("{}z", "a\n".repeat(2_000))}]}),
        );
        assert_eq!(cut, Some(ResultCut::new(1, 1)));
        assert_eq!(
            text,
            format!("{}{ONE_LINE_ONE_BYTE_NOTE}", "a\n".repeat(2_000))
        );
    }

    #[test]
    fn cut_note_starts_its_own_line_after_a_kept_unknown_part() {
        // The cut decides the note's `\n` from text parts alone, but this result shows a kept
        // unknown part as text, so the note still needs its own line after it.
        let (text, cut) = cut_text(json!({"content":[
            {"type":"text","text":"line\n".repeat(1_999)},
            {"type":"future","value":1},
            {"type":"text","text":"z"}
        ]}));
        assert_eq!(cut, Some(ResultCut::new(1, 1)));
        assert_eq!(
            text,
            format!(
                "{}{{\"type\":\"future\",\"value\":1}}\n{ONE_LINE_ONE_BYTE_NOTE}",
                "line\n".repeat(1_999)
            )
        );
    }

    #[test]
    fn cut_note_after_a_dropped_image_notice_has_no_blank_line() {
        let (text, cut) = cut_text(json!({"content":[
            {"type":"text","text":"x".repeat(51_201)},
            {"type":"image","mimeType":"image/png","data":"AA==","width":1,"height":1}
        ]}));
        assert_eq!(cut, Some(ResultCut::new(0, 1)));
        assert_eq!(
            text,
            format!(
                "{}\n{}\n{ONE_BYTE_NOTE}",
                "x".repeat(51_200),
                dropped_media_notice("image/png")
            )
        );
    }

    /// A result cut before the note moved to its own line keeps the inline note it was stored
    /// with: reading it back and sending it to the model reproduces the stored bytes.
    #[test]
    fn cut_result_stored_with_an_inline_note_replays_byte_for_byte() {
        let old_text = format!(
            "{}[The runner cut this result: 0 more lines (1 bytes) were left out.]",
            "x".repeat(51_200)
        );
        let old_stored = format!(
            r#"{{"tool_call_id":"call_01","output":{{"kind":"text","text":"{old_text}"}},"is_error":false,"cut":{{"lines_omitted":0,"bytes_omitted":1}}}}"#
        );
        let result: ToolResult = serde_json::from_str(&old_stored).unwrap();
        assert_eq!(serde_json::to_string(&result).unwrap(), old_stored);
        assert_eq!(result.output.model_text(), old_text);
        let rendered: serde_json::Value =
            serde_json::from_slice(&render_model_request(result)).unwrap();
        assert_eq!(
            rendered["messages"][0]["content"][0]["content"],
            json!(old_text)
        );
    }

    #[test]
    fn cut_refusal_keeps_the_code_and_places_the_note_on_its_own_line() {
        let id = ToolCallId("cut".into());
        let kept = "r".repeat(51_200);
        let body = format!("{kept}r");
        assert!(refusal_over_limits(&id, "provider_refused", &kept).is_none());
        let stored = stored(refusal_over_limits(&id, "provider_refused", &body).unwrap());
        assert!(stored.is_error);
        assert_eq!(
            stored.provider_error_code.as_deref(),
            Some("provider_refused")
        );
        assert_eq!(stored.cut, Some(ResultCut::new(0, 1)));
        let note = tool_result_limit::cut_note(&ResultCut::new(0, 1));
        assert_eq!(stored.output.model_text(), format!("{kept}\n{note}"));
    }

    #[test]
    fn legacy_measures_only_visible_text() {
        let id = ToolCallId("cut".into());
        let raw = json!({"content":[{"type":"text","text":"ok"}],
            "structuredContent":{"long":"x".repeat(51_200)}});
        assert!(
            map_content_v1_result(&id, &serde_json::from_value(raw.clone()).unwrap())
                .map(stored)
                .unwrap()
                .cut
                .is_none()
        );
        assert!(tool_result_limit::cut_legacy_envelope(&raw, None).is_none());
        let visible = result::legacy_envelope_model_content(&raw);
        assert_eq!((visible.bytes(), visible.lines()), (2, 1));
        assert_eq!(visible.text_parts().unwrap().collect::<String>(), "ok");
    }

    #[test]
    fn model_visible_sizes_match_the_shared_byte_and_line_vectors() {
        use cortexkit_role_tool_provider::vectors::MODEL_VISIBLE_SIZE_JSON;
        use serde_json::Value;

        let vectors: Value = serde_json::from_str(MODEL_VISIBLE_SIZE_JSON).unwrap();
        assert_eq!(vectors["limit"], result::MAX_MODEL_VISIBLE_BYTES);
        assert_eq!(vectors["line_limit"], result::MAX_MODEL_VISIBLE_LINES);
        let assert_counts = |case: &Value, bytes, lines| {
            assert_eq!(case["bytes"], bytes, "{} bytes", case["name"]);
            assert_eq!(case["lines"], lines, "{} lines", case["name"]);
        };
        for case in vectors["results"].as_array().unwrap() {
            let reply = serde_json::from_value(case["result"].clone()).unwrap();
            assert_counts(
                case,
                result::model_visible_bytes(&reply),
                result::model_visible_lines(&reply),
            );
        }
        for case in vectors["legacy"].as_array().unwrap() {
            assert_counts(
                case,
                result::legacy_model_visible_bytes(&case["body"]),
                result::legacy_model_visible_lines(&case["body"]),
            );
        }
        for case in vectors["boundary"].as_array().unwrap() {
            let text = case["text_unit"]
                .as_str()
                .unwrap()
                .repeat(case["repeat"].as_u64().unwrap() as usize);
            let mut reply = result::ToolResult::new(vec![ContentPart::text(text)]);
            assert_counts(
                case,
                result::model_visible_bytes(&reply),
                result::model_visible_lines(&reply),
            );
            assert_eq!(
                cortexkit_role_llm_runner::tool_result_limit::cut(&mut reply).is_some(),
                case["over"].as_bool().unwrap(),
                "{}",
                case["name"]
            );
        }
    }

    fn json_object(bytes: usize) -> String {
        format!(r#"{{"data":"{}"}}"#, "x".repeat(bytes - 11))
    }

    #[test]
    fn tool_result_json_dump_byte_boundary_199_and_200() {
        for bytes in [199, 200] {
            let text = format!(" \n{}\t ", json_object(bytes));
            assert_eq!(text.trim().len(), bytes);
            assert_eq!(
                json_dump_text_bytes("search", std::iter::once(text.as_str())),
                (bytes == 200).then_some(200)
            );
        }
        let text = format!(r#"{{"data":"{}é"}}"#, "x".repeat(187));
        assert_eq!(text.len(), 200);
        assert_eq!(
            json_dump_text_bytes("search", std::iter::once(text.as_str())),
            Some(200)
        );
        assert_eq!(
            json_dump_text_bytes("search", std::iter::once(" ".repeat(200).as_str())),
            None
        );
    }

    /// A code excerpt quoting an escaped JSON literal is not a dump, however many escaped quotes
    /// it holds: search, grep and outline results quote source files, which hold such literals.
    #[test]
    fn tool_result_json_dump_ignores_json_quoted_inside_text() {
        let excerpt = format!(
            "crates/x/src/lib.rs:12 [lexical match]\n    let body = \"{{\\\"op\\\":\\\"store\\\",{}}}\";\n",
            r#"\"k\":\"v\","#.repeat(20)
        );
        assert!(excerpt.matches(r#"\""#).count() >= 10 && excerpt.len() >= 200);
        assert_eq!(
            json_dump_text_bytes("search", std::iter::once(excerpt.as_str())),
            None
        );
    }

    /// JSON encoded twice, as a JSON string whose content is an object or array, is a dump.
    #[test]
    fn tool_result_json_dump_skips_provider_error_envelopes() {
        let detail = "x".repeat(200);
        let envelope =
            json!({"code": "provider_refused", "message": "The provider refused.", "outcome": "error", "detail": detail})
                .to_string();
        let double_encoded = serde_json::to_string(&envelope).unwrap();
        for text in [&envelope, &double_encoded] {
            assert_eq!(
                json_dump_text_bytes("search", std::iter::once(text.as_str())),
                None,
                "{text}"
            );
        }
        // Without a non-empty string `code` and `message` the object is still a dump.
        for object in [
            json!({"code": "", "message": "The provider refused.", "detail": detail}),
            json!({"code": "provider_refused", "message": "  ", "detail": detail}),
            json!({"code": 7, "message": "The provider refused.", "detail": detail}),
            json!({"message": "The provider refused.", "detail": detail}),
        ] {
            let text = object.to_string();
            assert_eq!(
                json_dump_text_bytes("search", std::iter::once(text.as_str())),
                Some(text.len())
            );
        }
    }

    #[test]
    fn tool_result_json_dump_counts_double_encoded_json() {
        for inner in [json_object(200), format!(r#"["{}"]"#, "x".repeat(196))] {
            let text = serde_json::to_string(&inner).unwrap();
            assert_eq!(
                json_dump_text_bytes("search", std::iter::once(text.as_str())),
                Some(text.len())
            );
        }
    }

    #[test]
    fn tool_result_json_dump_allowlisted_tools_are_exempt() {
        let text = json_object(200);
        for tool in ["bash", "read", "read_json", "codemode", "todowrite"] {
            assert_eq!(
                json_dump_text_bytes(tool, std::iter::once(text.as_str())),
                None
            );
        }
        assert_eq!(
            json_dump_text_bytes("search", std::iter::once(text.as_str())),
            Some(200)
        );
    }

    #[test]
    fn tool_result_json_dump_array_and_whole_text_parse() {
        let text = format!(r#"["{}"]"#, "x".repeat(196));
        assert_eq!(text.len(), 200);
        assert_eq!(
            json_dump_text_bytes("search", std::iter::once(text.as_str())),
            Some(200)
        );
        for not_dump in [
            format!("prefix {text}"),
            format!("{text} suffix"),
            format!("{}broken", json_object(200)),
            format!(r#""{}""#, "x".repeat(200)),
            "1".repeat(200),
        ] {
            assert_eq!(
                json_dump_text_bytes("search", std::iter::once(not_dump.as_str())),
                None
            );
        }
    }

    #[test]
    fn tool_result_json_dump_joins_text_parts_before_trimming() {
        let text = json_object(200);
        let parts = [" \n", &text[..100], &text[100..], "\t "];
        assert_eq!(json_dump_text_bytes("search", parts.into_iter()), Some(200));
        let parts = ["{", &" ".repeat(200), "}"];
        assert_eq!(json_dump_text_bytes("search", parts.into_iter()), Some(202));
    }

    #[test]
    fn tool_result_json_dump_output_excludes_images_and_program_only_content() {
        use broca_protocol::{MediaKind, MediaRef, ToolOutputPart};
        let image = ToolOutputPart::Media {
            media: MediaRef {
                kind: MediaKind::Image,
                mime: "image/png".into(),
                byte_size: 200_000,
                sha256: "0".repeat(64),
                width: Some(1),
                height: Some(1),
            },
        };
        let text = json_object(200);
        let output = ToolOutput::Parts {
            parts: vec![
                ToolOutputPart::Text {
                    text: text[..100].into(),
                },
                image.clone(),
                ToolOutputPart::Text {
                    text: text[100..].into(),
                },
            ],
        };
        assert_eq!(json_dump_output_text_bytes("search", &output), Some(200));
        let output = ToolOutput::Parts {
            parts: vec![
                ToolOutputPart::Text {
                    text: json_object(199).into(),
                },
                image,
            ],
        };
        assert_eq!(json_dump_output_text_bytes("search", &output), None);
        let raw = json!({"content":[],"structuredContent":{"data":"x".repeat(200)}});
        let mut negotiated_raw = raw.clone();
        negotiated_raw["content"] = json!([{"type":"text","text":""}]);
        let negotiated = map(negotiated_raw).unwrap();
        assert_eq!(
            json_dump_output_text_bytes("search", &negotiated.output),
            None
        );
        let legacy =
            crate::subc_plane::map_legacy_call_tool_result(&ToolCallId("legacy".into()), &raw);
        assert_eq!(json_dump_output_text_bytes("search", &legacy.output), None);
        assert!(legacy.output.model_text().is_empty());
        assert_eq!(
            json_dump_output_text_bytes("read_json", &legacy.output),
            None
        );
        assert_eq!(
            json_dump_output_text_bytes("search", &ToolOutput::error(text)),
            Some(200)
        );
    }

    fn assert_golden(raw: serde_json::Value, golden: &str) {
        let result = map(raw).unwrap();
        let canonical = serde_json::to_string(&result).unwrap();
        let rendered = render_model_request(result);
        assert_eq!(String::from_utf8(rendered).unwrap(), golden.trim_end());
        assert!(!canonical.contains("structuredContent"));
        assert!(!canonical.contains("PROGRAM_ONLY_SECRET"));
    }

    #[test]
    fn content_v1_text_only_model_input_golden() {
        assert_golden(
            json!({
                "content": [{"type": "text", "text": "12:"}, {"type": "text", "text": "00"}],
                "structuredContent": {"private": "PROGRAM_ONLY_SECRET"}
            }),
            include_str!("../tests/fixtures/content_v1/text.json"),
        );
    }

    #[test]
    fn content_v1_mixed_image_model_input_golden() {
        assert_golden(
            json!({
                "content": [
                    {"type": "text", "text": "before"},
                    {"type": "image", "mimeType": "image/png", "data": "aGVsbG8=", "width": 1, "height": 1, "alt": "not base64 text"},
                    {"type": "json", "value": {"answer": 42, "line": "first\nsecond"}},
                    {"type": "text", "text": "after"}
                ],
                "structuredContent": {"private": "PROGRAM_ONLY_SECRET"}
            }),
            include_str!("../tests/fixtures/content_v1/mixed_image.json"),
        );
    }

    #[test]
    fn content_v1_multiple_images_model_input_golden() {
        assert_golden(
            json!({
                "content": [
                    {"type": "image", "mimeType": "image/jpeg", "data": "AA==", "width": 1, "height": 1, "id": "first"},
                    {"type": "text", "text": "between"},
                    {"type": "image", "mimeType": "image/webp", "data": "YWJj", "width": 4294967296_u64, "height": 1, "id": "second"}
                ],
                "structuredContent": {"private": "PROGRAM_ONLY_SECRET"}
            }),
            include_str!("../tests/fixtures/content_v1/multiple_images.json"),
        );
    }

    #[test]
    fn content_v1_error_model_input_golden() {
        let raw = json!({
            "content": [
                {"type": "text", "text": "could not read image"},
                {"type": "image", "mimeType": "image/gif", "data": "YWJj", "width": 1, "height": 1},
                {"type": "text", "text": "try another file"}
            ],
            "isError": true,
            "errorCode": "provider_error",
            "structuredContent": {"private": "PROGRAM_ONLY_SECRET"}
        });
        assert!(map(raw.clone()).unwrap().is_error);
        assert_golden(raw, include_str!("../tests/fixtures/content_v1/error.json"));
    }

    const PDF_BLOB: &str = "JVBERi0xLjcKc3ludGhldGljIGRvY3VtZW50Cg==";
    const PDF_NOTICE: &str =
        "[application/pdf not shown to the model: this runner does not pass tool images to models yet]";

    fn pdf_reply() -> serde_json::Value {
        json!({"content": [{"type": "resource", "resource": {
            "uri": "file:///report.pdf", "name": "report.pdf",
            "mimeType": "application/pdf", "blob": PDF_BLOB
        }}]})
    }

    #[test]
    fn content_v1_shared_normalization_omits_resource_blobs_and_preserves_history() {
        let result = map(pdf_reply()).unwrap();
        let stored = serde_json::to_string(&result).unwrap();
        let rendered = String::from_utf8(render_model_request(result.clone())).unwrap();
        assert!(!stored.contains(&PDF_BLOB[..16]), "{stored}");
        assert!(!rendered.contains(&PDF_BLOB[..16]), "{rendered}");
        assert_eq!(
            result.output,
            ToolOutput::Text {
                text: PDF_NOTICE.into()
            }
        );

        let old_text = format!("[unsupported content: {}]", pdf_reply()["content"][0]);
        let old_stored = json!({
            "tool_call_id": "call_01", "is_error": false,
            "output": {"kind": "parts", "parts": [{"kind": "text", "text": old_text}]}
        });
        let old_result: ToolResult = serde_json::from_value(old_stored.clone()).unwrap();
        assert_eq!(serde_json::to_value(&old_result).unwrap(), old_stored);
        let old_rendered = String::from_utf8(render_model_request(old_result)).unwrap();
        assert!(old_rendered.contains(&PDF_BLOB[..16]));
    }

    #[test]
    fn content_v1_shared_normalization_pdf_notice_has_a_text_tag() {
        use broca_protocol::tags::{number_message, render_tags_into, ComputedRules, TagRendering};

        let mut message = Message::new(
            Role::Tool,
            vec![ContentBlock::ToolResult(map(pdf_reply()).unwrap())],
        );
        number_message(
            &mut message,
            ComputedRules {
                render: true,
                clean: true,
            },
            &mut 0,
        )
        .unwrap();
        render_tags_into(std::slice::from_mut(&mut message), TagRendering::default());
        let ContentBlock::ToolResult(result) = &message.content[0] else {
            panic!("expected tool result")
        };
        assert_eq!(
            result.output,
            ToolOutput::Text {
                text: format!("§1§ {PDF_NOTICE}").into()
            }
        );
        assert!(!broca_protocol::content::is_image_only_notice(PDF_NOTICE));
        let rendered = String::from_utf8(render_model_request(result.clone())).unwrap();
        assert!(rendered.contains(&format!("§1§ {PDF_NOTICE}")));
        assert!(!rendered.contains("[image]"));
    }

    #[test]
    fn content_v1_shared_normalization_stores_legacy_bytes_without_parts() {
        let cases = [
            (
                "text only",
                json!({"content": [{"type": "text", "text": "12:"}, {"type": "text", "text": "00"}]}),
                "12:00",
            ),
            (
                "text and image",
                json!({"content": [
                    {"type": "text", "text": "before"},
                    {"type": "image", "mimeType": "image/png", "data": "aGVsbG8=", "width": 1, "height": 1},
                    {"type": "text", "text": "after"}
                ]}),
                "beforeafter\n[image/png not shown to the model: this runner does not pass tool images to models yet]",
            ),
            (
                "text and binary resource",
                json!({"content": [
                    {"type": "text", "text": "read document"},
                    pdf_reply()["content"][0].clone()
                ]}),
                "read document\n[application/pdf not shown to the model: this runner does not pass tool images to models yet]",
            ),
            (
                "binary resource only",
                pdf_reply(),
                PDF_NOTICE,
            ),
            (
                "text resource",
                json!({"content": [{"type": "resource", "resource": {
                    "uri": "file:///notes.txt", "mimeType": "text/plain", "text": "notes"
                }}]}),
                "[non-text tool content omitted: type=resource]",
            ),
            (
                "unknown part",
                json!({"content": [{"type": "future", "mimeType": "application/pdf", "data": PDF_BLOB,
                    "nested": [{"blob": PDF_BLOB}]}]}),
                "[non-text tool content omitted: type=future mimeType=application/pdf data≈40 bytes]",
            ),
            (
                "mixed unknown and image",
                json!({"content": [
                    {"type": "text", "text": "before"},
                    {"type": "image", "mimeType": "image/png", "data": "aGVsbG8=", "width": 1, "height": 1},
                    {"type": "json", "value": {"answer": 42}},
                    {"type": "text", "text": "after"}
                ]}),
                "before[non-text tool content omitted: type=json]after\n[image/png not shown to the model: this runner does not pass tool images to models yet]",
            ),
            (
                "error with unknown part",
                json!({"content": [
                    {"type": "text", "text": "cannot read"},
                    {"type": "future", "blob": PDF_BLOB}
                ], "isError": true, "errorCode": "provider_error"}),
                "cannot read[non-text tool content omitted: type=future]",
            ),
        ];
        for (name, mut raw, expected_text) in cases {
            raw["structuredContent"] = json!({"private": "PROGRAM_ONLY_SECRET"});
            let legacy =
                crate::subc_plane::map_legacy_call_tool_result(&ToolCallId("call_01".into()), &raw);
            let expected_code = raw
                .get("errorCode")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned);
            let v1 = map(raw).unwrap();
            assert_eq!(v1.provider_error_code, expected_code, "{name}");
            assert_eq!(v1.is_error, legacy.is_error, "{name}");
            assert_eq!(v1.cut, legacy.cut, "{name}");
            // Stored bytes match the plain text mapper once the tool's own `provider_error_code`
            // member is set aside, and are byte-identical whenever no code is stored.
            let mut v1_json = serde_json::to_value(&v1).unwrap();
            v1_json
                .as_object_mut()
                .unwrap()
                .remove("provider_error_code");
            assert_eq!(v1_json, serde_json::to_value(&legacy).unwrap(), "{name}");
            let stored = serde_json::to_vec(&v1).unwrap();
            if v1.provider_error_code.is_none() {
                assert_eq!(stored, serde_json::to_vec(&legacy).unwrap(), "{name}");
            }
            match &v1.output {
                ToolOutput::Text { text } => assert_eq!(text, expected_text, "{name}"),
                ToolOutput::Error { message, .. } => assert_eq!(message, expected_text, "{name}"),
                output => panic!("{name}: expected legacy text or error, never parts: {output:?}"),
            }
            let rendered = render_model_request(v1);
            assert_eq!(rendered, render_model_request(legacy), "{name}");
            for bytes in [&stored, &rendered] {
                let text = std::str::from_utf8(bytes).unwrap();
                assert!(!text.contains(&PDF_BLOB[..16]), "{name}: {text}");
                assert!(!text.contains("aGVsbG8="), "{name}: {text}");
                assert!(!text.contains("PROGRAM_ONLY_SECRET"), "{name}: {text}");
            }
        }

        for width in [4_294_967_296_u64, u64::MAX] {
            let raw = json!({"content": [{"type": "image", "mimeType": "image/png",
                "data": PDF_BLOB, "width": width, "height": 1}]});
            let reply: result::ToolResult = serde_json::from_value(raw.clone()).unwrap();
            assert!(matches!(&reply.content[0], ContentPart::Image(image) if image.width == width));
            let v1 = map(raw.clone()).unwrap();
            let legacy =
                crate::subc_plane::map_legacy_call_tool_result(&ToolCallId("call_01".into()), &raw);
            assert_eq!(
                serde_json::to_vec(&v1).unwrap(),
                serde_json::to_vec(&legacy).unwrap()
            );
            assert_eq!(v1.output, ToolOutput::Text {
                text: "[image/png not shown to the model: this runner does not pass tool images to models yet]".into()
            });
            assert!(!String::from_utf8(render_model_request(v1))
                .unwrap()
                .contains(&PDF_BLOB[..16]));
        }
    }

    #[test]
    fn content_v1_structured_content_never_substitutes_for_content() {
        for content in [json!([]), json!([{"type": "text", "text": ""}])] {
            let reply = json!({"content": content, "structuredContent": {"private": "PROGRAM_ONLY_SECRET"}});
            if content.as_array().unwrap().is_empty() {
                assert!(matches!(map(reply), Err(MapError::Invalid(_))));
            } else {
                let result = map(reply).unwrap();
                assert_eq!(
                    result.output,
                    ToolOutput::Text {
                        text: String::new().into()
                    }
                );
            }
        }
    }

    #[test]
    fn content_v1_rejects_malformed_errors_and_images() {
        let text = json!([{"type": "text", "text": "boom"}]);
        for raw in [
            json!({"content": text, "isError": true}),
            json!({"content": text, "errorCode": "provider_error"}),
            json!({"content": text, "isError": false, "errorCode": "provider_error"}),
            json!({"content": text, "isError": true, "errorCode": "Not_Snake"}),
            json!({"content": [{"type": "image", "mimeType": "image/png", "data": "data:image/png;base64,AA==", "width": 1, "height": 1}]}),
            json!({"content": [{"type": "image", "mimeType": "image/png", "data": "AB==", "width": 1, "height": 1}]}),
            json!({"content": [{"type": "image", "mimeType": "text/plain", "data": "AA==", "width": 1, "height": 1}]}),
            json!({"content": [{"type": "image", "mimeType": "image/png", "data": "AA==", "width": 0, "height": 1}]}),
        ] {
            assert!(
                matches!(map(raw.clone()), Err(MapError::Invalid(_))),
                "{raw}"
            );
        }
    }

    #[test]
    fn content_v1_provider_held_interim_content_is_not_a_final_result() {
        let raw = json!({
            "content": [{"type": "text", "text": "interim content must not enter the prompt"}],
            "held": {"reason": "running"}
        });
        assert!(matches!(map(raw), Err(MapError::ProviderHeld)));
    }

    #[test]
    fn uncut_error_keeps_its_code_apart_from_tool_output_and_model_bytes() {
        let short = map(json!({
            "content": [{"type": "text", "text": "cannot read"}],
            "isError": true,
            "errorCode": "not_found"
        }))
        .unwrap();
        assert!(short.is_error);
        assert_eq!(short.cut, None);
        assert_eq!(short.provider_error_code.as_deref(), Some("not_found"));
        assert_eq!(short.output, ToolOutput::error("cannot read"));
        assert_eq!(short.output.model_text(), "cannot read");

        let long_text = format!("{}x", "x".repeat(51_200));
        let long = map(json!({
            "content": [{"type": "text", "text": long_text}],
            "isError": true,
            "errorCode": "not_found"
        }))
        .unwrap();
        assert!(long.is_error);
        assert_eq!(long.cut, Some(ResultCut::new(0, 1)));
        assert_eq!(long.provider_error_code.as_deref(), Some("not_found"));

        // The code never enters a model request: with and without `provider_error_code` the request
        // bytes are identical.
        let mut without_code = short.clone();
        without_code.provider_error_code = None;
        assert_eq!(
            render_model_request(short.clone()),
            render_model_request(without_code),
        );

        // An uncoded error's serialized stored form is unchanged to the byte.
        let uncoded = crate::subc_plane::map_legacy_call_tool_result(
            &ToolCallId("call_01".into()),
            &json!({"content": [{"type": "text", "text": "cannot read"}], "isError": true}),
        );
        assert_eq!(uncoded.provider_error_code, None);
        assert_eq!(
            serde_json::to_string(&uncoded).unwrap(),
            r#"{"tool_call_id":"call_01","output":{"kind":"error","message":"cannot read"},"is_error":true}"#,
        );
    }

    #[test]
    fn error_code_length_bound_drops_the_code_and_never_cuts_the_text() {
        let max = "a".repeat(broca_protocol::content::PROVIDER_ERROR_CODE_MAX_BYTES);
        let over = "a".repeat(broca_protocol::content::PROVIDER_ERROR_CODE_MAX_BYTES + 1);
        for (code, kept) in [(&max, true), (&over, false)] {
            // Both pass the tool-provider snake_case validator: only the length differs.
            let raw = json!({
                "content": [{"type": "text", "text": "cannot read"}],
                "isError": true,
                "errorCode": code,
            });
            let reply = serde_json::from_value(raw).unwrap();
            let (mut versions, _) =
                map_content_v1_intake(&ToolCallId("call_01".into()), &reply).unwrap();
            let expected = kept.then_some(code.as_str());
            for version in versions.each() {
                assert_eq!(version.result.provider_error_code.as_deref(), expected);
            }
            let short_stored = versions.stored();
            assert!(short_stored.is_error);
            assert_eq!(short_stored.cut, None);
            assert_eq!(short_stored.output, ToolOutput::error("cannot read"));
            assert_eq!(short_stored.provider_error_code.as_deref(), expected);
            if !kept {
                assert_eq!(
                    serde_json::to_value(short_stored).unwrap(),
                    json!({"tool_call_id": "call_01", "output": {"kind": "error", "message": "cannot read"}, "is_error": true}),
                );
            }

            // Over the text limit, a dropped code still leaves the text's own cut untouched.
            let over_text = format!("{}x", "x".repeat(51_200));
            let cut_reply = serde_json::from_value(json!({
                "content": [{"type": "text", "text": over_text}],
                "isError": true,
                "errorCode": code,
            }))
            .unwrap();
            let cut_stored = map_content_v1_result(&ToolCallId("call_01".into()), &cut_reply)
                .map(super::stored)
                .unwrap();
            assert_eq!(cut_stored.cut, Some(ResultCut::new(0, 1)));
            assert_eq!(cut_stored.provider_error_code.as_deref(), expected);
        }

        // Codes with spaces, control characters, non-ASCII or no content are dropped too.
        for bad in ["", "has space", "line\nbreak", "tab\there", "naïve"] {
            assert_eq!(
                broca_protocol::content::bounded_provider_error_code(Some(bad)),
                None
            );
        }
        assert_eq!(
            broca_protocol::content::bounded_provider_error_code(None),
            None
        );

        // Route refusals that over-run limits apply the same bound to their code.
        let id = ToolCallId("refusal".into());
        let long_message = "r".repeat(51_201);
        assert_eq!(
            refusal_over_limits(&id, "permission_denied", &long_message)
                .map(super::stored)
                .unwrap()
                .provider_error_code
                .as_deref(),
            Some("permission_denied")
        );
        assert_eq!(
            refusal_over_limits(&id, &over, &long_message)
                .map(super::stored)
                .unwrap()
                .provider_error_code,
            None
        );
    }
}

#[cfg(test)]
mod size_limit_tests {
    use super::*;
    use broca_protocol::ToolOutput;
    use serde_json::json;

    #[test]
    fn negotiated_byte_limit_is_inclusive_and_keeps_successful_output() {
        let id = ToolCallId("call".into());
        let kept = "x".repeat(51_200);
        for (text, cut) in [
            (&kept[..], None),
            (&format!("{kept}x"), Some(ResultCut::new(0, 1))),
        ] {
            let reply = result::ToolResult::new(vec![ContentPart::text(text)]);
            let stored = map_content_v1_result(&id, &reply)
                .map(super::stored)
                .unwrap();
            assert!(!stored.is_error);
            assert_eq!(stored.cut, cut);
            let ToolOutput::Text { text } = &stored.output else {
                panic!("successful output must remain text");
            };
            let rest = text.strip_prefix(&kept).unwrap();
            assert_eq!(
                rest,
                cut.map_or_else(String::new, |cut| format!(
                    "\n{}",
                    tool_result_limit::cut_note(&cut)
                ))
            );
        }
    }

    #[test]
    fn negotiated_structured_content_does_not_count_toward_the_text_limit() {
        let reply: result::ToolResult = serde_json::from_value(json!({
            "content":[{"type":"text","text":"short"}],
            "structuredContent":{"large":"x".repeat(65_537)}
        }))
        .unwrap();
        let stored = map_content_v1_result(&ToolCallId("call".into()), &reply)
            .map(super::stored)
            .unwrap();
        assert!(!stored.is_error);
        assert!(matches!(stored.output, ToolOutput::Text { text } if text == "short"));
    }
}
