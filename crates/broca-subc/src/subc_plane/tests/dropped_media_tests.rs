use super::*;
use broca_core::tool_media::MediaCapture as _;
use broca_protocol::{ToolOutput, ToolOutputPart, ToolResult};

const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC";
const GIF: &str = "R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAICRAEAOw==";
const PNG_NOTICE: &str =
    "[image/png not shown to the model: this runner does not pass tool images to models yet]";
const GIF_NOTICE: &str =
    "[image/gif not shown to the model: this runner does not pass tool images to models yet]";

fn image(mime: &str, data: &str) -> serde_json::Value {
    json!({"type":"image", "mimeType":mime, "data":data, "width":1, "height":1})
}

async fn record_reply(raw: serde_json::Value, negotiated: bool) -> ToolResult {
    record_reply_with_capture(raw, negotiated, true).await
}

async fn record_reply_with_capture(
    raw: serde_json::Value,
    negotiated: bool,
    capture: bool,
) -> ToolResult {
    let mut ctx = ctx();
    // The capture the session loop hands the plane: it holds each captured part until the
    // call's reply is stored.
    let media = Arc::new(broca_session_loop::PendingMedia::default());
    if capture {
        ctx.media_capture = Some(media.clone());
    }

    let rig = Rig::new(true, true, negotiated, false);
    *rig.reply.lock().unwrap() = raw;
    let plane = rig.plane(false);
    let call = call("media-notice-call");
    plane
        .batch_started(
            &ctx,
            std::slice::from_ref(&call),
            &manifest_format(negotiated.then_some("tool-result/v1"), false),
        )
        .await
        .unwrap();
    let broca_core::tool_plane::DispatchResult::Completed(result) =
        plane.dispatch(&ctx, &call).await
    else {
        panic!("tool must complete")
    };
    let result = crate::content_v1::stored(result);
    assert_eq!(completed(plane.dispatch(&ctx, &call).await), result);
    assert_eq!(
        rig.sent.lock().unwrap().len(),
        1,
        "completed replies are never redispatched"
    );
    assert_eq!(*rig.opened_result.lock().unwrap(), vec![negotiated]);
    assert_eq!(
        *rig.opened_declaring.lock().unwrap(),
        vec![false],
        "held replies stay off"
    );
    // The stored form is the result's serialized bytes; reading them back renders the same
    // request.
    let stored: ToolResult = serde_json::from_slice(&serde_json::to_vec(&result).unwrap()).unwrap();
    assert_eq!(
        serde_json::to_vec(&stored).unwrap(),
        serde_json::to_vec(&result).unwrap()
    );
    assert_eq!(
        crate::content_v1::tests::render_model_request(stored),
        crate::content_v1::tests::render_model_request(result.clone())
    );
    if !capture {
        assert!(
            media
                .captured_for(&ctx.batch_id, &call.tool_call_id)
                .is_empty(),
            "capture-off tool captured media"
        );
    }
    result
}

#[tokio::test]
async fn dropped_tool_media_is_recorded_or_captured_at_dispatch() {
    let cases = [
        (
            json!([{"type":"text","text":"Read image attachment (image/png)."}, image("image/png", PNG)]),
            format!("Read image attachment (image/png).\n{PNG_NOTICE}"),
            vec!["image/png"],
        ),
        (
            json!([image("image/png", PNG)]),
            PNG_NOTICE.into(),
            vec!["image/png"],
        ),
        (
            json!([image("image/png", PNG), image("image/gif", GIF)]),
            format!("{PNG_NOTICE}\n{GIF_NOTICE}"),
            vec!["image/png", "image/gif"],
        ),
    ];
    for (negotiated, capture) in [(false, false), (false, true), (true, false), (true, true)] {
        for (content, expected, mimes) in &cases {
            let result =
                record_reply_with_capture(json!({"content":content}), negotiated, capture).await;
            assert!(!result.is_error);
            if capture {
                let ToolOutput::Parts { parts } = &result.output else {
                    panic!("images must be captured")
                };
                let actual: Vec<_> = parts
                    .iter()
                    .filter_map(|part| match part {
                        ToolOutputPart::Media { media } => Some(media.mime.as_str()),
                        _ => None,
                    })
                    .collect();
                assert_eq!(&actual, mimes);
                let encoded = serde_json::to_string(&result).unwrap();
                assert!(
                    !encoded.contains("not shown"),
                    "captured media must not have a drop notice"
                );
            } else {
                let text = match &result.output {
                    ToolOutput::Text { text } => text.to_string(),
                    ToolOutput::Parts { parts } => parts
                        .iter()
                        .map(|part| match part {
                            ToolOutputPart::Text { text } => text.as_str(),
                            _ => panic!("capture-off result must be text only"),
                        })
                        .collect::<Vec<_>>()
                        .join("\n"),
                    other => panic!("unexpected result: {other:?}"),
                };
                assert_eq!(&text, expected, "negotiated={negotiated}");
            }
        }
    }
}

#[tokio::test]
async fn dropped_tool_media_is_replaced_by_a_notice_or_captured_at_dispatch() {
    let cases = [
        (
            json!([{"type":"text","text":"Read image attachment (image/png)."}, image("image/png", PNG)]),
            format!("Read image attachment (image/png).\n{PNG_NOTICE}"),
            vec!["image/png"],
        ),
        (
            json!([image("image/png", PNG)]),
            PNG_NOTICE.into(),
            vec!["image/png"],
        ),
        (
            json!([image("image/png", PNG), image("image/gif", GIF)]),
            format!("{PNG_NOTICE}\n{GIF_NOTICE}"),
            vec!["image/png", "image/gif"],
        ),
    ];
    for (negotiated, capture) in [(false, false), (false, true), (true, false), (true, true)] {
        for (content, expected, mimes) in &cases {
            let result =
                record_reply_with_capture(json!({"content":content}), negotiated, capture).await;
            assert!(!result.is_error);
            if capture {
                let ToolOutput::Parts { parts } = &result.output else {
                    panic!("images must be captured")
                };
                let actual: Vec<_> = parts
                    .iter()
                    .filter_map(|part| match part {
                        ToolOutputPart::Media { media } => Some(media.mime.as_str()),
                        _ => None,
                    })
                    .collect();
                assert_eq!(&actual, mimes);
                let encoded = serde_json::to_string(&result).unwrap();
                assert!(
                    !encoded.contains("not shown"),
                    "captured media must not have a drop notice"
                );
            } else {
                let text = match &result.output {
                    ToolOutput::Text { text } => text.to_string(),
                    ToolOutput::Parts { parts } => parts
                        .iter()
                        .map(|part| match part {
                            ToolOutputPart::Text { text } => text.as_str(),
                            _ => panic!("capture-off result must be text only"),
                        })
                        .collect::<Vec<_>>()
                        .join("\n"),
                    other => panic!("unexpected result: {other:?}"),
                };
                assert_eq!(&text, expected, "negotiated={negotiated}");
            }
        }
    }
}

#[tokio::test]
async fn no_media_result_matches_pinned_pre_notice_bytes() {
    for (negotiated, fixture) in [
        (
            false,
            include_str!("../../../tests/fixtures/content_v1/stored_legacy_text.json"),
        ),
        (
            true,
            include_str!("../../../tests/fixtures/content_v1/stored_v1_text.json"),
        ),
    ] {
        let result = record_reply(
            json!({"content":[
                {"type":"text","text":"Read text: "}, {"type":"text","text":"12:00\n"}
            ]}),
            negotiated,
        )
        .await;
        assert_eq!(
            serde_json::to_vec(&result).unwrap(),
            fixture.trim_end().as_bytes()
        );
    }
}

#[tokio::test]
async fn tool_result_v1_valid_replies_store_and_render_like_legacy() {
    let cases = [
        (
            "one text",
            json!({"content":[{"type":"text","text":"12:00\n"}]}),
        ),
        (
            "two texts",
            json!({"content":[{"type":"text","text":"12:"},{"type":"text","text":"00\n"}]}),
        ),
        (
            "error with code",
            json!({"content":[{"type":"text","text":"cannot read\n"}],"isError":true,"errorCode":"not_found"}),
        ),
        (
            "text plus PNG",
            json!({"content":[{"type":"text","text":"read image"},image("image/png",PNG)]}),
        ),
        ("image only", json!({"content":[image("image/png",PNG)]})),
        (
            "two images",
            json!({"content":[image("image/png",PNG),image("image/gif",GIF)]}),
        ),
        ("empty text", json!({"content":[{"type":"text","text":""}]})),
    ];
    for (name, mut raw) in cases {
        let attachments: Vec<_> = raw["content"].as_array().unwrap().iter()
            .filter(|part| part["type"] == "image")
            .map(|part| json!({"kind":"image","data":part["data"],"mime":part["mimeType"],"width":part["width"],"height":part["height"],"alt":"fixture"}))
            .collect();
        raw["structuredContent"] = json!({"id":"read-fixture","success":raw["isError"] != true,"attachments":attachments,"complete":true,"truncated":false});
        let legacy = record_reply(raw.clone(), false).await;
        let v1 = record_reply(raw, true).await;
        assert_eq!(
            serde_json::to_vec(&v1).unwrap(),
            serde_json::to_vec(&legacy).unwrap(),
            "{name}"
        );
        assert_eq!(
            crate::content_v1::tests::render_model_request(v1),
            crate::content_v1::tests::render_model_request(legacy),
            "{name}"
        );
    }
}

#[tokio::test]
async fn tool_result_v1_aft_shaped_text_and_errors_preserve_stored_bytes() {
    // These paired bodies follow the AFT tool provider's encoder: structured fields are the native response,
    // while only a negotiated error adds errorCode. Neither side field changes stored text, output
    // bytes or model request bytes; a negotiated `errorCode` is kept beside them in `provider_error_code`.
    let cases: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/content_v1/aft_replies.json"
    ))
    .unwrap();
    for case in cases.as_array().unwrap() {
        let legacy = record_reply(case["legacy"].clone(), false).await;
        let v1 = record_reply(case["v1"].clone(), true).await;
        assert_eq!(legacy.provider_error_code, None, "{}", case["name"]);
        assert_eq!(
            v1.provider_error_code.as_deref(),
            case["v1"]
                .get("errorCode")
                .and_then(serde_json::Value::as_str),
            "{}",
            case["name"]
        );
        let mut v1_json = serde_json::to_value(&v1).unwrap();
        v1_json
            .as_object_mut()
            .unwrap()
            .remove("provider_error_code");
        assert_eq!(
            v1_json,
            serde_json::to_value(&legacy).unwrap(),
            "{}",
            case["name"]
        );
        if v1.provider_error_code.is_none() {
            assert_eq!(
                serde_json::to_vec(&v1).unwrap(),
                serde_json::to_vec(&legacy).unwrap(),
                "{}",
                case["name"]
            );
        }
        assert_eq!(
            crate::content_v1::tests::render_model_request(v1),
            crate::content_v1::tests::render_model_request(legacy)
        );
    }
}

#[tokio::test]
async fn tool_result_v1_empty_content_is_a_named_terminal_error_once() {
    for structured in [None, Some(json!({"private":"structured-only"}))] {
        let mut raw = json!({"content":[]});
        if let Some(structured) = structured {
            raw["structuredContent"] = structured;
        }
        let legacy = record_reply(raw.clone(), false).await;
        assert!(!legacy.is_error);
        let v1 = record_reply(raw, true).await;
        assert!(v1.is_error);
        let ToolOutput::Error { message, code, .. } = v1.output else {
            panic!("invalid v1 must be a typed tool error")
        };
        assert_eq!(code.as_deref(), Some("outcome_unknown"));
        assert!(message.contains("may have run"), "{message}");
        assert!(
            message.contains("Tool returned no model-facing content."),
            "{message}"
        );
    }
}

/// An early route already declares the manifest's role, but not result formats. The batch
/// reopens only if its frozen catalog selects `tool-result/v1`, independently of the role.
#[tokio::test]
async fn tool_result_v1_requires_catalog_declaration_and_upgrades_only_the_reply_format() {
    for format in [None, Some("tool-result/v1"), Some("content/v1")] {
        let rig = Rig::new(true, true, false, false);
        let plane = rig.plane(false);
        let ctx = ctx();
        plane
            .ensure_route(&ctx.bind, None, "provider", &ToolOpenGuard::default())
            .await
            .unwrap();
        *rig.reply.lock().unwrap() =
            json!({"content":[{"type":"text","text":"boom"}],"isError":true});
        let call = call("declaration");
        plane
            .batch_started(
                &ctx,
                std::slice::from_ref(&call),
                &manifest_format(format, false),
            )
            .await
            .unwrap();
        let result = completed(plane.dispatch(&ctx, &call).await);
        let expected = if format == Some("tool-result/v1") {
            assert_eq!(*rig.opened_role.lock().unwrap(), vec![true, true]);
            assert_eq!(*rig.opened_result.lock().unwrap(), vec![false, true]);
            "errorCode"
        } else {
            assert_eq!(*rig.opened_role.lock().unwrap(), vec![true]);
            assert_eq!(*rig.opened_result.lock().unwrap(), vec![false]);
            assert_eq!(result.output, ToolOutput::error("boom"));
            "boom"
        };
        assert!(serde_json::to_string(&result).unwrap().contains(expected));
        assert!(rig
            .opened_declaring
            .lock()
            .unwrap()
            .iter()
            .all(|held| !held));
    }
}

#[test]
fn historical_image_result_is_not_rewritten_on_decode_or_render() {
    let fixture =
        include_str!("../../../tests/fixtures/content_v1/stored_old_image.json").trim_end();
    let result: ToolResult = serde_json::from_str(fixture).unwrap();
    assert_eq!(serde_json::to_vec(&result).unwrap(), fixture.as_bytes());
    let rendered = crate::content_v1::tests::render_model_request(result);
    let rendered = String::from_utf8(rendered).unwrap();
    assert!(rendered
        .contains("[non-text tool content omitted: type=image mimeType=image/png data≈92 bytes]"));
    assert!(!rendered.contains("this runner does not pass tool images"));
}

#[test]
fn legacy_dropped_blobs_name_each_mime_without_an_extra_blank_line() {
    let raw = json!({"content":[
        {"type":"text","text":"done\n"},
        {"type":"audio","mimeType":"audio/wav","data":"AA=="},
        {"type":"resource","resource":{"uri":"file:///note.pdf","mimeType":"application/pdf","blob":"AA=="}},
        {"type":"audio","mimeType":"audio/wav","data":"AA=="}
    ]});
    let result = map_legacy_call_tool_result(&ToolCallId("call".into()), &raw);
    assert_eq!(result.output, ToolOutput::Text {
        text: concat!(
            "done\n",
            "[audio/wav not shown to the model: this runner does not pass tool images to models yet]\n",
            "[application/pdf not shown to the model: this runner does not pass tool images to models yet]\n",
            "[audio/wav not shown to the model: this runner does not pass tool images to models yet]"
        ).into()
    });
}
