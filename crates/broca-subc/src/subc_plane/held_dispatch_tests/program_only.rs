use super::*;
use broca_protocol::{content::ResultCut, ToolOutputPart};
use serde_json::Value;

const LEGACY: Option<&str> = None;
const NEGOTIATED: Option<&str> = Some("tool-result/v1");
const PROGRAM_MARKER: &str = "PRIVATE_PROGRAM_ONLY_PROBE";
const MALFORMED_MARKER: &str = "PRIVATE_MALFORMED_REPLY_PROBE";
const NO_CONTENT: &str = "Tool returned no model-facing content.";

struct RenderedReply {
    result: ToolResult,
    saved: Vec<u8>,
    provider: Vec<u8>,
    families: [Vec<u8>; 7],
}

fn render_all(result: &ToolResult) -> [Vec<u8>; 7] {
    use broca_protocol::{request::StepContext, CallOptions, ContentBlock, Message, Role};
    use broca_provider::{families::*, wire::WireFamily};
    let mut request = CallOptions::new(vec![
        Message::new(
            Role::User,
            vec![ContentBlock::Text {
                text: "Run the test tool.".into(),
            }],
        ),
        Message::new(
            Role::Assistant,
            vec![ContentBlock::ToolCall(call(&result.tool_call_id.0))],
        ),
        Message::new(Role::Tool, vec![ContentBlock::ToolResult(result.clone())]),
    ]);
    request.step_context = Some(StepContext {
        session_address: None,
        credential_id: None,
        account_ref: None,
        run_id: "fixture".into(),
        step_index: 2,
        max_output_tokens: None,
    });
    let model = "fixture";
    let mut codeassist = google_codeassist_frozen_config(model);
    codeassist.project_id = Some("test-project".into());
    [
        AnthropicMessages.render(&anthropic_frozen_config(model), &request),
        OpenAiChat.render(&openai_chat_frozen_config(model), &request),
        OpenAiResponses.render(&openai_responses_frozen_config(model), &request),
        OpenAiResponsesChatgpt.render(&openai_responses_chatgpt_frozen_config(model), &request),
        Gemini.render(&gemini_frozen_config(model), &request),
        GoogleCodeAssist.render(&codeassist, &request),
        BedrockConverse.render(&bedrock_frozen_config(model), &request),
    ]
}

impl RenderedReply {
    fn tool_block(&self) -> Value {
        let body: Value = serde_json::from_slice(&self.provider).unwrap();
        let blocks = body["messages"][0]["content"].as_array().unwrap();
        assert_eq!(blocks.len(), 1);
        let block = &blocks[0];
        assert_eq!(block["type"], "tool_result");
        assert_eq!(block["tool_use_id"], self.result.tool_call_id.0);
        assert_eq!(block["is_error"], self.result.is_error);
        block.clone()
    }

    fn assert_text(&self, expected: &str, case: &str) {
        let block = self.tool_block();
        let visible = block["content"].as_str().expect("model-facing tool text");
        assert!(
            visible == expected,
            "{case}: visible text differs ({} bytes, expected {})",
            visible.len(),
            expected.len()
        );
    }

    fn assert_same_as(&self, control: &Self, case: &str) {
        for (i, (a, b)) in self.families.iter().zip(&control.families).enumerate() {
            assert!(!a.is_empty() && a == b, "{case}: family {i} changed");
        }
        assert!(
            self.provider == control.provider,
            "{case}: provider bytes changed"
        );
        assert!(self.result == control.result, "{case}: ToolResult changed");
        assert!(self.saved == control.saved, "{case}: saved bytes changed");
    }
}

async fn dispatch(format: Option<&str>, raw: Value, capture: bool) -> RenderedReply {
    let negotiated = format.is_some();
    let rig = Rig::new(true, true, negotiated, false);
    *rig.reply.lock().unwrap() = raw;
    let plane = rig.plane(false);
    let mut ctx = ctx();
    if capture {
        ctx.media_capture = Some(Arc::new(broca_session_loop::PendingMedia::default()));
    }
    // Keep the call ID fixed across independent dispatches so it cannot change the request bytes.
    let call = call("program-only-call");
    plane
        .batch_started(
            &ctx,
            std::slice::from_ref(&call),
            &manifest_format(format, false),
        )
        .await
        .unwrap();
    let result = completed(plane.dispatch(&ctx, &call).await);
    assert_eq!(result.tool_call_id, call.tool_call_id);
    assert_eq!(rig.sent.lock().unwrap().len(), 1);
    assert_eq!(*rig.opened_result.lock().unwrap(), vec![negotiated]);
    plane.batch_finished(&ctx).await.unwrap();

    let saved = serde_json::to_vec(&result).unwrap();
    let reloaded: ToolResult = serde_json::from_slice(&saved).unwrap();
    assert!(reloaded == result, "saved ToolResult changed on reload");
    let provider = crate::content_v1::tests::render_model_request(reloaded.clone());
    assert!(!provider.is_empty());
    RenderedReply {
        families: render_all(&reloaded),
        result: reloaded,
        saved,
        provider,
    }
}

fn assert_no_probe(reply: &RenderedReply, case: &str) {
    for (i, body) in reply.families.iter().enumerate() {
        let body = std::str::from_utf8(body).unwrap();
        for marker in [PROGRAM_MARKER, MALFORMED_MARKER, "structuredContent"] {
            assert!(
                !body.contains(marker),
                "{case}: family {i} exposed {marker}"
            );
        }
    }
    for (surface, bytes) in [("saved", &reply.saved), ("provider", &reply.provider)] {
        let text = std::str::from_utf8(bytes).unwrap();
        for token in [PROGRAM_MARKER, MALFORMED_MARKER, "structuredContent"] {
            assert!(
                !text.contains(token),
                "{case}: {surface} bytes exposed {token}"
            );
        }
    }
}

async fn check_program_variants(
    format: Option<&str>,
    raw: Value,
    capture: bool,
    case: &str,
) -> RenderedReply {
    let control = dispatch(format, raw.clone(), capture).await;
    assert_no_probe(&control, case);
    for (variant, data) in [
        ("small", format!("{PROGRAM_MARKER}-first")),
        ("changed", format!("{PROGRAM_MARKER}-other")),
        (
            "large",
            format!("{PROGRAM_MARKER}{}", "x".repeat(60 * 1024)),
        ),
    ] {
        let mut raw = raw.clone();
        raw["structuredContent"] = json!({"value": data});
        let reply = dispatch(format, raw, capture).await;
        let label = format!("{case}, structuredContent={variant}");
        reply.assert_same_as(&control, &label);
        assert_no_probe(&reply, &label);
    }
    control
}

fn text_reply(text: &str) -> Value {
    json!({"content":[{"type":"text","text":text}]})
}

async fn valid_text(format: Option<&str>) {
    for (is_error, text, changed_text) in [
        (false, "visible tool success\n", "changed tool success\n"),
        (true, "visible tool failure\n", "changed tool failure\n"),
    ] {
        let mut raw = text_reply(text);
        if is_error {
            raw["isError"] = json!(true);
            raw["errorCode"] = json!("not_found");
        }
        let control = check_program_variants(format, raw.clone(), false, text).await;
        assert_eq!(control.result.is_error, is_error);
        assert_eq!(control.result.cut, None);
        assert_eq!(control.result.output.model_text(), text);
        control.assert_text(text, "unchanged model text");

        raw["content"][0]["text"] = json!(changed_text);
        let changed = dispatch(format, raw, false).await;
        for (i, (a, b)) in control.families.iter().zip(&changed.families).enumerate() {
            assert!(
                a != b && std::str::from_utf8(a).unwrap().contains(text.trim()),
                "family {i} did not render visible text"
            );
        }
        changed.assert_text(changed_text, "changed model text");
        assert!(
            changed.provider != control.provider,
            "visible text must affect provider bytes"
        );
        assert_ne!(changed.result, control.result);
    }
}

#[tokio::test]
async fn legacy_program_data_does_not_change_success_or_error() {
    valid_text(LEGACY).await;
}

#[tokio::test]
async fn negotiated_program_data_does_not_change_success_or_error() {
    valid_text(NEGOTIATED).await;
}

fn assert_empty(reply: &RenderedReply) {
    assert!(!reply.result.is_error);
    assert_eq!(reply.result.cut, None);
    assert_eq!(reply.result.output, ToolOutput::Text { text: "".into() });
    reply.assert_text("", "explicitly empty content");
}

#[tokio::test]
async fn legacy_program_data_does_not_fill_empty_content() {
    let reply = check_program_variants(LEGACY, json!({"content":[]}), false, "empty array").await;
    assert_empty(&reply);
    let reply = check_program_variants(LEGACY, text_reply(""), false, "empty text").await;
    assert_empty(&reply);
}

#[tokio::test]
async fn negotiated_program_data_does_not_fill_empty_content() {
    let reply =
        check_program_variants(NEGOTIATED, json!({"content":[]}), false, "empty array").await;
    assert!(reply.result.is_error);
    assert_eq!(reply.result.cut, None);
    assert!(matches!(reply.result.output, ToolOutput::Error { .. }));
    assert!(reply.tool_block()["content"]
        .as_str()
        .unwrap()
        .contains(NO_CONTENT));

    let reply = check_program_variants(NEGOTIATED, text_reply(""), false, "empty text").await;
    assert_empty(&reply);
}

async fn no_model_facing_payload(format: Option<&str>) {
    let control = check_program_variants(format, json!({}), false, "missing content").await;
    assert!(control.result.is_error);
    assert_eq!(control.result.cut, None);
    let ToolOutput::Error { message, .. } = &control.result.output else {
        panic!("missing content must be a typed tool error");
    };
    assert!(message.contains(NO_CONTENT), "unexpected error: {message}");
    assert!(!message.contains("raw reply:"));
    assert!(control.tool_block()["content"]
        .as_str()
        .unwrap()
        .contains(NO_CONTENT));

    for (case, raw) in [
        (
            "wrapped payload",
            json!({"result":{"data": MALFORMED_MARKER}}),
        ),
        (
            "wrong content type",
            json!({"content":{"data": MALFORMED_MARKER}}),
        ),
        ("string content", json!({"content": MALFORMED_MARKER})),
        ("null content", json!({"content": null})),
    ] {
        let reply = check_program_variants(format, raw, false, case).await;
        reply.assert_same_as(&control, case);
    }
}

#[tokio::test]
async fn standalone_legacy_strings_use_only_their_visible_bytes() {
    for n in [51_199, 51_200, 51_201] {
        let text = "z".repeat(n);
        let plain = dispatch(None, json!(text), false).await;
        let framed = dispatch(None, text_reply(&text), false).await;
        plain.assert_same_as(&framed, "legacy string");
        assert_eq!(plain.result.cut.is_some(), n > 51_200);
        assert!(!plain.result.is_error);
    }
}

#[tokio::test]
async fn native_resources_exclude_program_data() {
    for (name, part) in [
        (
            "audio",
            json!({"type":"audio","mimeType":"audio/wav","data":"UklGRgQAAABXQVZF"}),
        ),
        (
            "blob",
            json!({"type":"resource","resource":{"uri":"file:///fixture","mimeType":"image/png","blob":PNG}}),
        ),
        (
            "dimensionless",
            json!({"type":"image","mimeType":"image/png","data":PNG}),
        ),
    ] {
        let r = check_program_variants(LEGACY, json!({"content":[part]}), true, name).await;
        assert!(!r.result.is_error && r.result.cut.is_none());
        assert!(
            matches!(&r.result.output,ToolOutput::Parts{parts} if matches!(parts.as_slice(),[ToolOutputPart::Media{..}]))
        );
    }
    for (text, cut) in [
        ("x".repeat(51200), None),
        ("x".repeat(51201), Some(ResultCut::new(0, 1))),
        ("a\n".repeat(2000), None),
        ("a\n".repeat(2001), Some(ResultCut::new(1, 2))),
    ] {
        let r=check_program_variants(LEGACY,json!({"content":[{"type":"resource","resource":{"uri":"file:///fixture","text":text}}]}),true,"resource text").await;
        assert!(!r.result.is_error);
        assert_eq!(r.result.cut, cut);
        assert!(r.result.output.model_text().starts_with(&text[..40]));
    }
}

#[tokio::test]
async fn mixed_legacy_output_does_not_override_content() {
    let reply = check_program_variants(
        LEGACY,
        json!({"content":[{"type":"text","text":"selected"}],"output":"unused"}),
        false,
        "mixed",
    )
    .await;
    reply.assert_text("selected", "mixed");
}

#[tokio::test]
async fn legacy_missing_or_malformed_content_does_not_quote_reply() {
    no_model_facing_payload(LEGACY).await;
}

#[tokio::test]
async fn negotiated_missing_or_malformed_content_does_not_quote_reply() {
    no_model_facing_payload(NEGOTIATED).await;
}

const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC";
const PNG_NOTICE: &str =
    "[image/png not shown to the model: this runner does not pass tool images to models yet]";

async fn media(format: Option<&str>) {
    let raw = json!({"content":[
        {"type":"text","text":"read visible image"},
        {"type":"image","mimeType":"image/png","data":PNG,"width":1,"height":1}
    ]});
    let reply = check_program_variants(format, raw.clone(), false, "media notice").await;
    assert!(!reply.result.is_error);
    assert_eq!(reply.result.cut, None);
    reply.assert_text(&format!("read visible image\n{PNG_NOTICE}"), "media notice");

    let reply = check_program_variants(format, raw, true, "captured media").await;
    assert!(!reply.result.is_error);
    assert_eq!(reply.result.cut, None);
    let ToolOutput::Parts { parts } = &reply.result.output else {
        panic!("image must survive as a captured part");
    };
    let [ToolOutputPart::Text { text }, ToolOutputPart::Media { media }] = parts.as_slice() else {
        panic!("expected text followed by a captured image");
    };
    assert_eq!(text.as_str(), "read visible image");
    assert_eq!(media.mime, "image/png");
    // The request renderer has no media resolver, so it sends the captured reference's notice.
    let notice = broca_protocol::content::media_not_shown_marker(
        media,
        broca_protocol::MediaMarkerReason::Carrier,
    );
    reply.assert_text(
        &format!("read visible image\n{notice}"),
        "captured image notice",
    );
}

#[tokio::test]
async fn legacy_program_data_does_not_change_media() {
    media(LEGACY).await;
}

#[tokio::test]
async fn negotiated_program_data_does_not_change_media() {
    media(NEGOTIATED).await;
}

async fn bounded_text(
    format: Option<&str>,
    case: &str,
    input: &str,
    expected: &str,
    cut: Option<ResultCut>,
) {
    let reply = check_program_variants(format, text_reply(input), false, case).await;
    assert!(!reply.result.is_error, "{case}");
    assert_eq!(reply.result.cut, cut, "{case}");
    let ToolOutput::Text { text } = &reply.result.output else {
        panic!("{case}: expected saved text, not an envelope");
    };
    assert!(text.as_str() == expected, "{case}: saved text differs");
    reply.assert_text(expected, case);
}

async fn line_limit(format: Option<&str>) {
    let below = "ab\r\n".repeat(1_999);
    let at = format!("{below}ok\r\n");
    bounded_text(format, "1999 visible lines", &below, &below, None).await;
    bounded_text(format, "2000 visible lines", &at, &at, None).await;
    bounded_text(
        format,
        "2001 visible lines",
        &format!("{at}z"),
        &format!("{at}[The runner cut this result: 1 more line (1 byte) was left out.]"),
        Some(ResultCut::new(1, 1)),
    )
    .await;
}

async fn byte_limit(format: Option<&str>) {
    // Two-byte characters ensure the limit is on UTF-8 bytes, not character count.
    let below = format!("{}x", "é".repeat(25_599));
    let at = format!("{below}y");
    bounded_text(format, "51199 visible bytes", &below, &below, None).await;
    bounded_text(format, "51200 visible bytes", &at, &at, None).await;
    bounded_text(
        format,
        "51201 visible bytes",
        &format!("{at}z"),
        &format!("{at}\n[The runner cut this result: 0 more lines (1 byte) were left out.]"),
        Some(ResultCut::new(0, 1)),
    )
    .await;
}

#[tokio::test]
async fn legacy_program_data_does_not_change_visible_line_limit() {
    line_limit(LEGACY).await;
}

#[tokio::test]
async fn negotiated_program_data_does_not_change_visible_line_limit() {
    line_limit(NEGOTIATED).await;
}

#[tokio::test]
async fn legacy_program_data_does_not_change_visible_byte_limit() {
    byte_limit(LEGACY).await;
}

#[tokio::test]
async fn negotiated_program_data_does_not_change_visible_byte_limit() {
    byte_limit(NEGOTIATED).await;
}
