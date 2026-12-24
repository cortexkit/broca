//! Shipping-feature serve coverage for model-based media admission.
mod delivery_rig;
#[path = "media_runtime/refusals.rs"]
mod refusals;
#[path = "media_runtime/tool_outputs.rs"]
mod tool_outputs;
#[path = "common/ungated_daemon.rs"]
mod ungated_daemon;

use base64::{engine::general_purpose::STANDARD, Engine};
use broca_core::tool_plane::{BatchCtx, DispatchResult, ToolPlane};
use broca_protocol::{ToolCall, ToolOutput, ToolOutputPart, ToolResult};
use broca_provider::{
    families::frozen_config_for_family,
    media_profile::select_media_profile,
    spec::{InputModalities, WireFamilyId},
};
use delivery_rig::{result, Rig, Step};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{path::Path, sync::Arc, time::Duration};
use subc_protocol::Frame;

const PNG: &[u8] =
    include_bytes!("../../broca-provider/examples/media-live/fixtures/tool-image.png");
const PERSON_PNG: &[u8] =
    include_bytes!("../../broca-provider/examples/media-live/fixtures/image.png");
const TOOL_PDF: &[u8] =
    include_bytes!("../../broca-provider/examples/media-live/fixtures/tool-document.pdf");

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

struct ImageTool;
#[async_trait::async_trait]
impl ToolPlane for ImageTool {
    async fn batch_started(
        &self,
        _: &BatchCtx,
        _: &[ToolCall],
        _: &broca_core::ToolManifest,
    ) -> Result<(), broca_core::ToolPlaneError> {
        Ok(())
    }
    async fn batch_finished(&self, _: &BatchCtx) -> Result<(), broca_core::ToolPlaneError> {
        Ok(())
    }
    async fn dispatch(&self, ctx: &BatchCtx, call: &ToolCall) -> DispatchResult {
        let output = if let Some(capture) = &ctx.media_capture {
            let media = capture
                .capture(
                    &ctx.batch_id,
                    &call.tool_call_id,
                    PNG.to_vec(),
                    "image/png".into(),
                )
                .await
                .unwrap();
            let pdf = capture
                .capture(
                    &ctx.batch_id,
                    &call.tool_call_id,
                    TOOL_PDF.to_vec(),
                    "application/pdf".into(),
                )
                .await
                .unwrap();
            ToolOutput::Parts {
                parts: vec![
                    ToolOutputPart::Text {
                        text: "before-media".into(),
                    },
                    ToolOutputPart::Media { media },
                    ToolOutputPart::Media { media: pdf },
                    ToolOutputPart::Text {
                        text: "after-media".into(),
                    },
                ],
            }
        } else {
            let image = broca_core::media_validation::validate_media(PNG, "image/png").unwrap();
            let reply = serde_json::from_value(json!({"content":[
                {"type":"text","text":"before-media"},
                {"type":"image","mimeType":"image/png","data":STANDARD.encode(PNG),"width":image.width,"height":image.height},
                {"type":"resource","resource":{"uri":"fixture:///tool.pdf","mimeType":"application/pdf","blob":STANDARD.encode(TOOL_PDF)}},
                {"type":"text","text":"after-media"}
            ]})).unwrap();
            broca_subc::content_v1::map_content_v1_result(&call.tool_call_id, &reply)
                .unwrap()
                .output
        };
        DispatchResult::Completed(ToolResult {
            tool_call_id: call.tool_call_id.clone(),
            output,
            cut: None,
            provider_error_code: None,
            refused: false,
            is_error: false,
        })
    }
}

fn frozen(family: WireFamilyId) -> broca_provider::wire::FrozenRenderConfig {
    let mut frozen = frozen_config_for_family(family, "gemini-3.8-flash");
    use broca_provider::media_profile::MediaQuirk;
    let quirk = match family {
        WireFamilyId::AnthropicMessages => Some(MediaQuirk::Anthropic),
        WireFamilyId::OpenAiChat | WireFamilyId::OpenAiResponses => Some(MediaQuirk::Openai),
        WireFamilyId::Gemini => Some(MediaQuirk::Google),
        _ => None,
    };
    if family == WireFamilyId::GoogleCodeAssist {
        frozen.project_id = Some("synthetic-media-project".into());
    }
    frozen.media = Some(select_media_profile(
        family,
        quirk,
        &frozen.wire_model_id,
        InputModalities::from_value(&json!(["text", "image", "pdf", "audio", "video"])),
        Some(128000),
    ));
    frozen
}

async fn call(rig: &mut Rig, method: &str, params: Value) -> Frame {
    rig.request(7, json!({"method":method,"params":params}))
        .await
}

async fn upload(rig: &mut Rig, mime: &str, bytes: &[u8]) -> String {
    let id = result(
        &call(
            rig,
            "session.upload_begin",
            json!({"mime":mime,"bytes":bytes.len(),"sha256":digest(bytes)}),
        )
        .await,
    )["upload_id"]
        .as_str()
        .unwrap()
        .to_owned();
    for (index, bytes) in bytes.chunks(1_000_000).enumerate() {
        result(
            &call(
                rig,
                "session.upload_append",
                json!({"upload_id":id,"offset":index * 1_000_000,"data":STANDARD.encode(bytes)}),
            )
            .await,
        );
    }
    result(&call(rig, "session.upload_commit", json!({"upload_id":id})).await);
    id
}

fn sample(mode: &str, name: &str, frames: &[Frame]) {
    let Some(dir) = std::env::var_os("BROCA_MEDIA_SAMPLE_DIR") else {
        return;
    };
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(dir);
    std::fs::create_dir_all(&dir).unwrap();
    let bytes: Vec<_> = frames
        .iter()
        .flat_map(|frame| frame.body.iter().copied().chain(*b"\n"))
        .collect();
    std::fs::write(dir.join(format!("{mode}-{name}.jsonl")), bytes).unwrap();
}

fn family_sample(enabled: bool, family: WireFamilyId, kind: &str, sent: &Frame, rig: &Rig) {
    use std::io::Write;
    let Some(dir) = std::env::var_os("BROCA_MEDIA_SAMPLE_DIR") else {
        return;
    };
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(dir);
    let mode = if enabled { "on" } else { "off" };
    let path = dir.join(format!("{mode}-family-matrix.jsonl"));
    let requests: Vec<Value> = rig
        .script
        .rendered
        .lock()
        .unwrap()
        .iter()
        .map(|body| serde_json::from_slice(body).unwrap())
        .collect();
    let row = json!({"family":format!("{family:?}"), "person_kind":kind,
        "tool_kinds":["image/png","application/pdf"],
        "send_reply":serde_json::from_slice::<Value>(&sent.body).unwrap(),
        "rendered_requests": requests});
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    writeln!(file, "{row}").unwrap();
}

fn refusal(frame: &Frame) -> Value {
    assert_eq!(
        frame.header.ty,
        subc_protocol::FrameType::Error,
        "{}",
        String::from_utf8_lossy(&frame.body)
    );
    serde_json::from_slice(&frame.body).unwrap()
}

fn child_case(case: &str) {
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "media_runtime_child", "--nocapture"])
        .env("BROCA_MEDIA_TEST_CASE", case)
        .status()
        .unwrap();
    assert!(status.success(), "media case {case} child failed");
}

#[tokio::test]
async fn media_capable_model_without_config_sends_tool_png_on_next_request() {
    tool_png_on_next_request(true).await;
}

#[tokio::test]
async fn text_only_model_without_config_keeps_tool_png_as_marker() {
    tool_png_on_next_request(false).await;
}

async fn tool_png_on_next_request(accepts_images: bool) {
    let mut rig = Rig::start(if accepts_images {
        "tool-image"
    } else {
        "tool-marker"
    })
    .await;
    broca_core::media_uploads::create_upload_directories(&rig.dir).unwrap();
    let mut config = frozen(WireFamilyId::AnthropicMessages);
    if !accepts_images {
        config.media = None;
    }
    *rig.script.media_frozen.lock().unwrap() = Some(config);
    *rig.script.tool_plane.lock().unwrap() = Some(Arc::new(ImageTool));
    rig.script.push(&[Step::Call("photo"), Step::Text("seen")]);
    result(&rig.send("tool-only", "look", None).await);
    rig.wait_idle().await;
    let requests = rig.script.rendered.lock().unwrap().clone();
    assert_eq!(requests.len(), 2, "first request and tool followup");
    let first: Value = serde_json::from_slice(&requests[0]).unwrap();
    let next: Value = serde_json::from_slice(&requests[1]).unwrap();
    assert!(!first.to_string().contains(&STANDARD.encode(PNG)));
    let blocks = next["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| message["content"].as_array().unwrap())
        .filter(|block| block["type"] == "tool_result")
        .flat_map(|block| block["content"].as_array().into_iter().flatten())
        .collect::<Vec<_>>();
    assert_eq!(
        blocks.iter().any(
            |block| block["type"] == "image" && block["source"]["data"] == STANDARD.encode(PNG)
        ),
        accepts_images,
        "{next}"
    );
    if !accepts_images {
        assert!(next.to_string().contains("reason=modality"), "{next}");
        assert!(!next.to_string().contains(&STANDARD.encode(PNG)));
    }
    let inline_frame = call(&mut rig, "session.read", json!({})).await;
    let inline = result(&inline_frame);
    let blocks_frame = call(&mut rig, "session.read", json!({"media":"blocks"})).await;
    let blocks = result(&blocks_frame);
    let output = |page: &Value| {
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|entry| entry["message"]["content"].as_array().unwrap())
            .find(|block| block["tool_call_id"] == "photo" && block["type"] == "tool_result")
            .unwrap()["output"]
            .clone()
    };
    assert_eq!(output(&inline)["kind"], "text");
    assert!(output(&inline)["text"]
        .as_str()
        .unwrap()
        .contains("reason=not_requested"));
    assert_eq!(output(&blocks)["kind"], "parts");
    assert_eq!(output(&blocks)["parts"][1]["media"]["sha256"], digest(PNG));
    // The image a tool returned reads back by its digest, as a photo the person sent does.
    let media_frame = call(
        &mut rig,
        "session.media_read",
        json!({"sha256": digest(PNG), "offset": 0, "length": PNG.len()}),
    )
    .await;
    assert_eq!(
        result(&media_frame)["data"],
        json!(STANDARD.encode(PNG)),
        "the tool's image reads back whole"
    );
    let refs_frame = call(&mut rig, "session.read", json!({"media":"media_refs"})).await;
    // `media_refs` keeps a tool result's inline text and markers: only media the inline read
    // serves in place becomes a reference, and a tool's image is a marker there.
    assert_eq!(
        output(&result(&refs_frame)),
        output(&inline),
        "{}",
        String::from_utf8_lossy(&refs_frame.body)
    );
    // With `tool_media: "refs"` the tool result keeps its parts, its image served as the
    // reference blocks serves, never its bytes.
    let tool_refs_frame = call(
        &mut rig,
        "session.read",
        json!({"media":"media_refs","tool_media":"refs"}),
    )
    .await;
    let tool_refs = result(&tool_refs_frame);
    assert_eq!(output(&tool_refs), output(&blocks), "{tool_refs}");
    assert!(!tool_refs.to_string().contains(&STANDARD.encode(PNG)));
    // Only the tool outputs change: every other member of the page, the messages' content
    // identities included, is the media_refs read's.
    let without_outputs = |mut page: Value| {
        for message in page["messages"].as_array_mut().into_iter().flatten() {
            for part in message["message"]["content"]
                .as_array_mut()
                .into_iter()
                .flatten()
            {
                if part["type"] == "tool_result" {
                    part["output"] = Value::Null;
                }
            }
        }
        page
    };
    assert_eq!(
        without_outputs(tool_refs.clone()),
        without_outputs(result(&refs_frame))
    );
    // The member rides only on a media_refs read, and only as `refs`.
    for params in [
        json!({"tool_media":"refs"}),
        json!({"media":"blocks","tool_media":"refs"}),
        json!({"media":"media_refs","tool_media":null}),
        json!({"media":"media_refs","tool_media":"inline"}),
    ] {
        let refused = call(&mut rig, "session.read", params.clone()).await;
        let body: Value = serde_json::from_slice(&refused.body).unwrap();
        assert_eq!(
            (body["code"].as_str(), body["detail"]["field"].as_str()),
            (Some("invalid_params"), Some("tool_media")),
            "{params}: {body}"
        );
    }
    if accepts_images {
        sample("tool-image", "session-read-default", &[inline_frame]);
        sample("tool-image", "session-read-media-refs", &[refs_frame]);
        sample(
            "tool-image",
            "session-read-tool-media-refs",
            &[tool_refs_frame],
        );
        sample("tool-image", "session-read-blocks", &[blocks_frame]);
        sample("tool-image", "session-media-read", &[media_frame]);
    }
    let configs = rig.run_configs().await;
    assert_eq!(configs.len(), 1);
    assert_eq!(
        configs[0].frozen_render_config.get("media").is_some(),
        accepts_images
    );
    rig.finish().await;
}

#[test]
fn shipping_runtime_media_on() {
    child_case("full");
}

#[test]
fn media_on_upload_refusals_keep_contract_codes() {
    child_case("upload-refusals");
}
#[test]
fn media_on_append_replay_is_offset_mismatch() {
    child_case("strict-append");
}
#[test]
fn media_on_head_mime_facts_match_admission() {
    child_case("head-mime");
}
#[test]
fn media_on_blocks_identity_matches_content() {
    child_case("blocks-identity");
}

#[tokio::test]
#[ignore = "launched in isolation by the media runtime cases"]
async fn media_runtime_child() {
    let case = std::env::var("BROCA_MEDIA_TEST_CASE").unwrap_or_else(|_| "full".into());
    let mode = "on";
    if let Some(dir) = std::env::var_os("BROCA_MEDIA_SAMPLE_DIR") {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(format!("{mode}-family-matrix.jsonl")), []).unwrap();
    }
    let mut rig = Rig::start(&format!("runtime-media-{mode}")).await;
    broca_core::media_uploads::create_upload_directories(&rig.dir).unwrap();
    *rig.script.media_frozen.lock().unwrap() = Some(frozen(WireFamilyId::AnthropicMessages));
    *rig.script.tool_plane.lock().unwrap() = Some(Arc::new(ImageTool));
    refusals::configure(&rig, &case);
    rig.script.push(&[Step::Text("ready")]);
    rig.send("init", "ready", None).await;
    rig.wait_idle().await;
    if refusals::run(&mut rig, &case).await {
        rig.finish().await;
        return;
    }
    let describe = call(&mut rig, "role.describe", json!({})).await;
    let checked = cortexkit_role_llm_runner::describe::check_describe(&result(&describe)).unwrap();
    assert!(checked.declares(cortexkit_role_llm_runner::capabilities::ATTACHMENTS));
    assert!(result(&describe)["majors"][0]["ops"]
        .as_array()
        .unwrap()
        .contains(&json!("session.media_read")));
    sample(mode, "describe", &[describe]);
    let id = upload(&mut rig, "image/png", PERSON_PNG).await;
    rig.script.push(&[Step::Call("photo"), Step::Text("seen")]);
    rig.script.hold_model(true);
    let sent = rig
        .send_with(
            "media",
            "look",
            None,
            json!({"content":[{"type":"upload","upload_id":id}]}),
        )
        .await;
    result(&sent);
    let script = rig.script.clone();
    let live = rig
        .subscribe_collect_after_attach(11, json!({}), Duration::from_millis(100), move || {
            script.hold_model(false)
        })
        .await;
    rig.wait_idle().await;
    sample(mode, "subscribe-live", &live);
    let read = call(&mut rig, "session.read", json!({"media":"blocks"})).await;
    let read_json = result(&read).to_string();
    assert!(read_json.contains(&digest(PNG)), "{read_json}");
    assert!(read_json.contains(&digest(TOOL_PDF)), "{read_json}");
    assert!(read_json.contains(&digest(PERSON_PNG)), "{read_json}");
    sample(mode, "session-read", &[read]);
    let descriptors = call(&mut rig, "session.read", json!({"media":"descriptors"})).await;
    let descriptors_json = result(&descriptors).to_string();
    assert!(descriptors_json.contains("media_ref"), "{descriptors_json}");
    assert!(
        descriptors_json.contains(&digest(PERSON_PNG)),
        "{descriptors_json}"
    );
    assert!(
        descriptors_json.contains(&digest(PNG)),
        "{descriptors_json}"
    );
    assert!(!descriptors_json.contains(&STANDARD.encode(PNG)));
    sample(mode, "session-read-descriptors", &[descriptors]);
    let history = call(&mut rig, "session.history", json!({"form":"display"})).await;
    result(&history);
    sample(mode, "session-history", &[history]);
    default_reader_samples(&mut rig, &result(&sent)["run_id"]).await;
    let replay = rig
        .subscribe_collect(13, json!({"from":"start"}), Duration::from_millis(100))
        .await;
    sample(mode, "subscribe-replay", &replay);
    let media = call(
        &mut rig,
        "session.media_read",
        json!({"sha256":digest(PNG),"offset":0,"length":2097152}),
    )
    .await;
    assert_eq!(
        result(&media),
        json!({"data":STANDARD.encode(PNG),"size":PNG.len(),"mime":"image/png"})
    );
    assert!(rig
        .script
        .rendered
        .lock()
        .unwrap()
        .iter()
        .any(|bytes| String::from_utf8_lossy(bytes).contains(&STANDARD.encode(PNG))));
    sample(mode, "media-read-success", &[media]);
    let missing_digest = "0".repeat(64);
    let missing = call(
        &mut rig,
        "session.media_read",
        json!({"sha256":missing_digest,"offset":0,"length":0}),
    )
    .await;
    assert_eq!(
        refusal(&missing),
        json!({
            "code":"unknown_media",
            "message":format!("This session does not contain the attachment {missing_digest}. Check which attachment you requested and try again."),
            "detail":{}
        })
    );
    sample(mode, "media-read-refusal", &[missing]);
    media_read_boundaries(&mut rig).await;
    assert!(rig.registry().stop_and_seal().await);
    let mut rig = rig.restart().await;
    *rig.script.media_frozen.lock().unwrap() = Some(frozen(WireFamilyId::AnthropicMessages));
    let media = call(
        &mut rig,
        "session.media_read",
        json!({"sha256":digest(PERSON_PNG),"offset":0,"length":2097152}),
    )
    .await;
    assert_eq!(result(&media)["data"], STANDARD.encode(PERSON_PNG));
    result(&rig.send("restarted", "look again", None).await);
    rig.wait_idle().await;
    assert!(
        rig.script
            .rendered
            .lock()
            .unwrap()
            .iter()
            .any(|bytes| String::from_utf8_lossy(bytes).contains(&STANDARD.encode(PNG))),
        "rendered={:?}; failures={:?}",
        rig.script
            .rendered
            .lock()
            .unwrap()
            .iter()
            .map(|body| String::from_utf8_lossy(body).into_owned())
            .collect::<Vec<_>>(),
        rig.script.failures.lock().unwrap()
    );
    rig.finish().await;
    for family in [
        WireFamilyId::AnthropicMessages,
        WireFamilyId::BedrockConverse,
        WireFamilyId::OpenAiChat,
        WireFamilyId::OpenAiResponses,
        WireFamilyId::OpenAiResponsesChatgpt,
        WireFamilyId::Gemini,
        WireFamilyId::GoogleCodeAssist,
    ] {
        family_roundtrip(family).await;
    }
}

async fn default_reader_samples(rig: &mut Rig, run_id: &Value) {
    let read = call(rig, "session.read", json!({})).await;
    let read_json = result(&read).to_string();
    let mut markers = Vec::new();
    for (kind, mime, bytes) in [
        ("image", "image/png", PERSON_PNG),
        ("image", "image/png", PNG),
        ("document", "application/pdf", TOOL_PDF),
    ] {
        let marker = cortexkit_role_llm_runner::attachments::marker(
            kind,
            mime,
            bytes.len() as u64,
            &digest(bytes),
            "not_requested",
        );
        assert!(read_json.contains(&marker), "{read_json}");
        markers.push(marker);
    }
    sample("on", "session-read-default", &[read]);
    let history = call(rig, "session.history", json!({})).await;
    let history_json = result(&history).to_string();
    assert!(
        markers.iter().all(|marker| history_json.contains(marker)),
        "{history_json}"
    );
    sample("on", "session-history-default", &[history]);
    let status = call(rig, "run.status", json!({"run_id":run_id})).await;
    let status_json = result(&status);
    assert_eq!(status_json["state"], "completed");
    assert!(!status_json.to_string().contains("media"));
    sample("on", "run-status", &[status]);
    let result_frame = call(rig, "run.result", json!({"run_id":run_id})).await;
    let result_json = result(&result_frame);
    assert_eq!(result_json["final_message"]["text"], "seen");
    assert!(!result_json.to_string().contains("media"));
    sample("on", "run-result", &[result_frame]);
}

async fn family_roundtrip(family: WireFamilyId) {
    use broca_provider::media_profile::MediaCarrier;
    let config = frozen(family);
    let mut rig = Rig::start(&format!("media-family-{family:?}")).await;
    broca_core::media_uploads::create_upload_directories(&rig.dir).unwrap();
    *rig.script.media_frozen.lock().unwrap() = Some(config.clone());
    *rig.script.tool_plane.lock().unwrap() = Some(Arc::new(ImageTool));
    rig.send("init", "ready", None).await;
    rig.wait_idle().await;
    for (mime, bytes, kind) in [
        ("image/png", PERSON_PNG, broca_protocol::MediaKind::Image),
        (
            "application/pdf",
            include_bytes!("../../broca-provider/examples/media-live/fixtures/document.pdf")
                .as_slice(),
            broca_protocol::MediaKind::Document,
        ),
    ] {
        let id = upload(&mut rig, mime, bytes).await;
        let before = rig.records().await;
        let supported =
            config.media.as_ref().unwrap().kind(kind).user_message != MediaCarrier::Marker;
        rig.script
            .push(&[Step::Call("image"), Step::Text("answer")]);
        let sent = rig
            .send_with(
                mime,
                "inspect",
                None,
                json!({"content":[{"type":"upload","upload_id":id}]}),
            )
            .await;
        if supported {
            result(&sent);
            rig.wait_idle().await;
            assert!(
                rig.script
                    .rendered
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|body| String::from_utf8_lossy(body).contains(&STANDARD.encode(bytes))),
                "{family:?}: missing {mime}"
            );
        } else {
            assert_eq!(refusal(&sent)["code"], "media_unsupported");
            assert_eq!(rig.records().await, before);
            assert!(refusal(&sent)["message"]
                .as_str()
                .unwrap()
                .contains("model"));
        }
        family_sample(true, family, mime, &sent, &rig);
    }
    if matches!(
        family,
        WireFamilyId::OpenAiResponses | WireFamilyId::OpenAiResponsesChatgpt
    ) {
        use broca_provider::media_profile::set_frozen_media_profile;

        let mut without_audio = config.clone();
        let mut profile = without_audio.media.take().unwrap();
        profile.modalities.audio = Some(false);
        without_audio.wire_model_id = "gpt-6.2-astra".into();
        set_frozen_media_profile(&mut without_audio, profile);
        *rig.script.media_frozen.lock().unwrap() = Some(without_audio);
        let bytes = include_bytes!("../../broca-provider/examples/media-live/fixtures/user.wav");
        let id = upload(&mut rig, "audio/wav", bytes).await;
        let before = rig.records().await;
        let sent = rig
            .send_with(
                "audio-unsupported",
                "listen",
                None,
                json!({"content":[{"type":"upload","upload_id":id}]}),
            )
            .await;
        assert_eq!(refusal(&sent)["code"], "media_unsupported");
        assert_eq!(rig.records().await, before);
        assert!(refusal(&sent)["message"]
            .as_str()
            .unwrap()
            .contains("audio"));
        family_sample(true, family, "audio/wav (model without audio)", &sent, &rig);

        let mut with_audio = config;
        let profile = with_audio.media.take().unwrap();
        with_audio.wire_model_id = "gpt-6.3-astra".into();
        set_frozen_media_profile(&mut with_audio, profile);
        *rig.script.media_frozen.lock().unwrap() = Some(with_audio);
        rig.script.push(&[Step::Text("heard")]);
        let sent = rig
            .send_with(
                "audio",
                "listen",
                None,
                json!({"content":[{"type":"upload","upload_id":id}]}),
            )
            .await;
        result(&sent);
        rig.wait_idle().await;
        let rendered = rig.script.rendered.lock().unwrap().last().unwrap().clone();
        let body: Value = serde_json::from_slice(&rendered).unwrap();
        let expected = json!({"type":"input_audio", "audio_url":format!("data:audio/wav;base64,{}", STANDARD.encode(bytes))});
        assert!(
            body["input"].as_array().unwrap().iter().any(|message| {
                message["role"] == "user"
                    && message["content"]
                        .as_array()
                        .is_some_and(|parts| parts.contains(&expected))
            }),
            "{family:?} did not render the WAV as a user's input_audio part"
        );
        family_sample(true, family, "audio/wav", &sent, &rig);
    }
    rig.finish().await;
}

async fn media_read_boundaries(rig: &mut Rig) {
    for (offset, length, data) in [
        (0, 0, None),
        (PNG.len(), 1, Some(String::new())),
        (
            PNG.len() - 1,
            100,
            Some(STANDARD.encode(&PNG[PNG.len() - 1..])),
        ),
    ] {
        let reply = result(
            &call(
                rig,
                "session.media_read",
                json!({"sha256":digest(PNG),"offset":offset,"length":length}),
            )
            .await,
        );
        assert_eq!(reply["size"], PNG.len());
        assert_eq!(reply.get("data").and_then(Value::as_str), data.as_deref());
    }
    for (offset, length, field) in [(PNG.len() + 1, 1, "offset"), (0, 2097153, "length")] {
        let before = rig.records().await;
        let reply = call(
            rig,
            "session.media_read",
            json!({"sha256":digest(PNG),"offset":offset,"length":length}),
        )
        .await;
        assert_eq!(refusal(&reply)["code"], "invalid_params");
        assert_eq!(refusal(&reply)["detail"]["field"], field);
        assert_eq!(rig.records().await, before);
    }
    let other = b"unreferenced committed bytes";
    upload(rig, "image/png", other).await;
    let reply = call(
        rig,
        "session.media_read",
        json!({"sha256":digest(other),"offset":0,"length":0}),
    )
    .await;
    assert_eq!(refusal(&reply)["code"], "unknown_media");
    rig.bind_session(19, "other").await;
    let reply = rig.request(19, json!({"method":"session.media_read","params":{"sha256":digest(PNG),"offset":0,"length":0}})).await;
    assert_eq!(refusal(&reply)["code"], "unknown_media");
}

/// An old file's `media` key, whatever its value, is removed with one note when broca reads its
/// settings, and never refuses the start. broca reads the file once it has registered with a
/// daemon that doesn't manage its settings, here a stand-in that answers only its HELLO.
#[tokio::test]
async fn obsolete_media_does_not_refuse_boot() {
    let root =
        broca_test_support::scratch_root().join(format!("media-boot-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let config = root.join("broca.jsonc");
    let connection = root.join("subc-connection.json");
    let daemon = ungated_daemon::spawn(&connection).await;
    for text in [
        r#"{"media":{"enabeld":true}}"#,
        r#"{"media":{"enabled":"yes"}}"#,
        r#"{"media":null}"#,
    ] {
        std::fs::write(&config, text).unwrap();
        let tag = digest(text.as_bytes());
        let data_home = root.join(format!("data-{tag}"));
        let logs = data_home.join("cortexkit/broca/logs");
        let stderr = root.join(format!("stderr-{tag}.log"));
        let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_ck-broca"))
            .arg("--subc")
            .arg(&connection)
            .env("BROCA_CONFIG_PATH", &config)
            .env("BROCA_STATE_ROOT", root.join(format!("state-{tag}")))
            .env("XDG_DATA_HOME", &data_home)
            .env("XDG_CONFIG_HOME", root.join("config"))
            .env("HOME", root.join("home"))
            .env_remove("SUBC_LAUNCH_NONCE_FD")
            .env_remove("SUBC_LAUNCH_NONCE")
            .env_remove("SUBC_MODULE_ID")
            .stdout(std::process::Stdio::null())
            .stderr(std::fs::File::create(&stderr).unwrap())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let fixed_message = "broca.jsonc in an older shape";
        let note = "removed media:";
        let read_logs = || {
            std::fs::read_dir(&logs)
                .map(|entries| {
                    entries
                        .map(|entry| std::fs::read_to_string(entry.unwrap().path()).unwrap())
                        .collect::<String>()
                })
                .unwrap_or_default()
        };
        broca_test_support::wait_until("broca to read its settings", || async {
            let text = read_logs();
            if text.contains(fixed_message) && text.contains(note) {
                Ok(())
            } else {
                Err(std::fs::read_to_string(&stderr).unwrap_or_default())
            }
        })
        .await;
        let _ = child.kill().await;
        let error = std::fs::read_to_string(&stderr).unwrap_or_default();
        assert!(!error.contains("parse media"), "{error}");
        let log_text = read_logs();
        assert_eq!(log_text.matches(fixed_message).count(), 1, "{log_text}");
        assert_eq!(log_text.matches(note).count(), 1, "{log_text}");
    }
    daemon.abort();
    std::fs::remove_dir_all(root).unwrap();
}

async fn runner_media_rig(tag: &str, family: WireFamilyId, held: bool) -> Rig {
    let mut rig = Rig::start(tag).await;
    broca_core::media_uploads::create_upload_directories(&rig.dir).unwrap();
    *rig.script.media_frozen.lock().unwrap() = Some(frozen(family));
    rig.script.hold_model(held);
    rig.script.push(&[Step::Text("ready")]);
    result(&rig.send("init", "ready", None).await);
    if held {
        rig.wait_entered().await;
    } else {
        rig.wait_idle().await;
    }
    rig
}

#[tokio::test]
async fn runner_media_only_send_stores_media_without_empty_text() {
    let mut rig = runner_media_rig(
        "synthetic-photo-only",
        WireFamilyId::AnthropicMessages,
        false,
    )
    .await;
    let describe = call(&mut rig, "role.describe", json!({})).await;
    sample("runner", "role.describe", &[describe]);
    for (index, explicit_empty) in [false, true].into_iter().enumerate() {
        let id = upload(&mut rig, "image/png", PERSON_PNG).await;
        rig.script.push(&[Step::Text("seen")]);
        let mut params = json!({"send_id":format!("photo-{index}"), "delivery":["idle_start"],
            "model":{"provider":"fake","model":"fake"},
            "content":[{"type":"upload","upload_id":id}]});
        if explicit_empty {
            params["prompt"] = json!("");
        }
        let sent = call(&mut rig, "session.send", params).await;
        if index == 0 {
            sample("runner", "photo-only.send", std::slice::from_ref(&sent));
        }
        if sent.header.ty == subc_protocol::FrameType::Response {
            rig.wait_idle().await;
        }
        let read = call(
            &mut rig,
            "session.read",
            json!({"from_ordinal":3 + index * 2,"limit":1,"media":"blocks"}),
        )
        .await;
        if index == 0 {
            sample(
                "runner",
                "photo-only.stored-message",
                std::slice::from_ref(&read),
            );
        }
        assert_eq!(
            sent.header.ty,
            subc_protocol::FrameType::Response,
            "{sent:?}"
        );
        let page = result(&read);
        let message: broca_protocol::Message =
            serde_json::from_value(page["messages"][0]["message"].clone()).unwrap();
        assert_eq!(message.content.len(), 1);
        assert!(
            matches!(&message.content[0], broca_protocol::ContentBlock::Media(media) if media.sha256 == digest(PERSON_PNG))
        );
    }
    let before = rig.records().await;
    let empty = call(
        &mut rig,
        "session.send",
        json!({"send_id":"empty","model":{"provider":"fake","model":"fake"}}),
    )
    .await;
    let error: Value = serde_json::from_slice(&empty.body).unwrap();
    assert_eq!(empty.header.ty, subc_protocol::FrameType::Error);
    assert_eq!(error["code"], "invalid_params");
    assert_eq!(error["detail"]["field"], "template");
    assert_eq!(rig.records().await, before);
    rig.finish().await;
}

/// An accepted send notes its attachments as sent, whether it starts a run or waits behind one,
/// and a refused one doesn't.
#[tokio::test]
async fn an_accepted_send_stops_its_uploads_from_counting() {
    let mut rig = runner_media_rig("sent-uploads", WireFamilyId::AnthropicMessages, false).await;
    let sent = |rig: &Rig, id: &str| rig.dir.join("media-uploads/sent").join(id).exists();
    let photo = |send_id: &str, id: &str| {
        json!({"send_id":send_id, "prompt":"look", "model":{"provider":"fake","model":"fake"},
            "content":[{"type":"upload","upload_id":id}]})
    };
    let large = upload(&mut rig, "image/png", &padded_png(PERSON_PNG, 7_500_001)).await;
    let refused = call(&mut rig, "session.send", photo("large", &large)).await;
    assert_eq!(refusal(&refused)["code"], "media_too_large");
    assert!(!sent(&rig, &large));

    rig.script.hold_model(true);
    rig.script.push(&[Step::Text("seen")]);
    rig.script.push(&[Step::Text("seen, too")]);
    for (send_id, state) in [("first", "active"), ("behind", "pending")] {
        let id = upload(&mut rig, "image/png", PERSON_PNG).await;
        assert!(!sent(&rig, &id));
        let reply = result(&call(&mut rig, "session.send", photo(send_id, &id)).await);
        assert_eq!(reply["state"], state);
        assert!(sent(&rig, &id), "{send_id}");
    }
    rig.script.hold_model(false);
    rig.wait_idle().await;
    rig.finish().await;
}

#[tokio::test]
async fn runner_head_reports_known_image_limits_and_omits_unknown_limits() {
    for (name, family, known) in [
        ("unknown-limits", WireFamilyId::OpenAiChat, false),
        ("known-limits", WireFamilyId::AnthropicMessages, true),
    ] {
        let mut rig = runner_media_rig(name, family, true).await;
        let before = rig.records().await;
        let head = call(&mut rig, "session.head", json!({})).await;
        sample(
            "runner",
            &format!("session.head.{name}"),
            std::slice::from_ref(&head),
        );
        let answer = result(&head);
        assert_eq!(rig.records().await, before);
        rig.script.hold_model(false);
        rig.wait_idle().await;
        rig.finish().await;
        assert_eq!(answer["input"]["attachments"], "yes");
        if known {
            assert_eq!(answer["input"]["max_image_bytes"], 7_500_000);
            assert_eq!(answer["input"]["max_image_dimension"], 8_000);
        } else {
            assert!(answer["input"].get("max_image_bytes").is_none());
            assert!(answer["input"].get("max_image_dimension").is_none());
        }
    }
}

/// Every file under the session store's roots in `state_root`, with its bytes: two readings
/// are equal exactly when nothing was published to any session in between, media included.
fn stored_snapshot(state_root: &Path) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
    fn visit(path: &Path, out: &mut std::collections::BTreeMap<std::path::PathBuf, Vec<u8>>) {
        let Ok(entries) = std::fs::read_dir(path) else {
            return;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                visit(&path, out);
            } else {
                out.insert(path.clone(), std::fs::read(&path).unwrap());
            }
        }
    }
    let mut out = Default::default();
    for class in broca_records::session_storage::StorageClass::ALL {
        visit(&class.store_root(state_root), &mut out);
    }
    out
}

fn padded_png(bytes: &[u8], size: usize) -> Vec<u8> {
    assert_eq!(&bytes[bytes.len() - 8..bytes.len() - 4], b"IEND");
    let padding = size.checked_sub(bytes.len() + 12).unwrap();
    let mut out = Vec::with_capacity(size);
    out.extend_from_slice(&bytes[..bytes.len() - 12]);
    out.extend_from_slice(&u32::try_from(padding).unwrap().to_be_bytes());
    let chunk_start = out.len();
    out.extend_from_slice(b"npAD");
    out.resize(out.len() + padding, 0);
    let mut crc = flate2::Crc::new();
    crc.update(&out[chunk_start..]);
    out.extend_from_slice(&crc.sum().to_be_bytes());
    out.extend_from_slice(&bytes[bytes.len() - 12..]);
    assert_eq!(out.len(), size);
    out
}

#[tokio::test]
async fn runner_committed_image_limits_refuse_before_any_session_or_media_write() {
    let wide = STANDARD.decode("iVBORw0KGgoAAAANSUhEUgAAIygAAAABCAYAAACzIwVFAAAAOklEQVR4nO3BMQEAAADCoPVPbQ0PoAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAACAGwOMoQABZriCzQAAAABJRU5ErkJggg==").unwrap();
    let mut rig = runner_media_rig(
        "synthetic-large-image",
        WireFamilyId::AnthropicMessages,
        false,
    )
    .await;
    let mut errors = Vec::new();
    for (name, mut bytes, byte_limit, dimension_limit) in [
        ("dimension", wide.clone(), false, true),
        ("bytes", PERSON_PNG.to_vec(), true, false),
        ("both", wide, true, true),
        ("store-ceiling", PERSON_PNG.to_vec(), true, false),
    ] {
        if byte_limit {
            bytes = padded_png(
                &bytes,
                if name == "store-ceiling" {
                    33_554_433
                } else {
                    7_500_001
                },
            );
        }
        let id = upload(&mut rig, "image/png", &bytes).await;
        let before = rig.records().await;
        let media = stored_snapshot(&rig.dir);
        let refused = call(
            &mut rig,
            "session.send",
            json!({"send_id":name,"prompt":"look","model":{"provider":"fake","model":"fake"},
            "content":[{"type":"upload","upload_id":id}]}),
        )
        .await;
        if name != "store-ceiling" {
            sample(
                "runner",
                &format!("media_too_large.{name}"),
                std::slice::from_ref(&refused),
            );
        }
        assert_eq!(
            refused.header.ty,
            subc_protocol::FrameType::Error,
            "{refused:?}"
        );
        let error: Value = serde_json::from_slice(&refused.body).unwrap();
        let mut expected = json!({});
        if byte_limit {
            expected["max_image_bytes"] = json!(7_500_000);
        }
        if dimension_limit {
            expected["max_image_dimension"] = json!(8_000);
        }
        errors.push((error, expected));
        assert_eq!(rig.records().await, before);
        assert_eq!(stored_snapshot(&rig.dir), media);
    }
    rig.finish().await;
    for (error, expected) in errors {
        assert_eq!(error["code"], "media_too_large");
        assert_eq!(error["detail"], expected);
    }
}

#[tokio::test]
async fn runner_media_refs_records_photo_and_matches_descriptor_reference() {
    let mut rig = runner_media_rig(
        "media-refs-recorded-photo",
        WireFamilyId::AnthropicMessages,
        false,
    )
    .await;
    let upload_id = upload(&mut rig, "image/png", PERSON_PNG).await;
    rig.script.push(&[Step::Text("seen")]);
    let sent = call(&mut rig, "session.send", json!({"send_id":"recorded-photo","model":{"provider":"fake","model":"fake"},"prompt":"A recorded test photograph","content":[{"type":"upload","upload_id":upload_id}]})).await;
    assert_eq!(
        sent.header.ty,
        subc_protocol::FrameType::Response,
        "{}",
        String::from_utf8_lossy(&sent.body)
    );
    rig.wait_idle().await;
    let refs = call(
        &mut rig,
        "session.read",
        json!({"from_ordinal":3,"limit":1,"media":"media_refs"}),
    )
    .await;
    sample(
        "runner-0821",
        "photo-media-refs",
        std::slice::from_ref(&refs),
    );
    let refs = result(&refs);
    let content = &refs["messages"][0]["message"]["content"];
    assert_eq!(
        content[0],
        json!({"type":"text","text":"A recorded test photograph"})
    );
    let media = &content[1];
    assert_eq!(media["type"], "media_ref", "{refs}");
    assert_eq!(media["sha256"], digest(PERSON_PNG));
    assert_eq!(media["mime"], "image/png");
    assert_eq!(media["byte_size"], PERSON_PNG.len());
    let described = result(
        &call(
            &mut rig,
            "session.read",
            json!({"from_ordinal":3,"limit":1,"media":"descriptors"}),
        )
        .await,
    );
    assert_eq!(media, &described["messages"][0]["message"]["content"][1]);
    // The session's own id for the message, as its reads name it.
    let mid = refs["messages"][0]["mid"].as_str().unwrap().to_owned();
    let history = result(
        &call(
            &mut rig,
            "session.history",
            json!({"from_mid":mid,"limit":1,"media":"media_refs"}),
        )
        .await,
    );
    assert_eq!(history["messages"][0]["message"]["content"][1], *media);
    rig.finish().await;
}

#[tokio::test]
async fn runner_media_refs_tool_result_keeps_inline_text_without_parts() {
    let mut rig = runner_media_rig(
        "media-refs-tool-result",
        WireFamilyId::AnthropicMessages,
        false,
    )
    .await;
    *rig.script.tool_plane.lock().unwrap() = Some(Arc::new(ImageTool));
    rig.script
        .push(&[Step::Call("media-tool"), Step::Text("seen")]);
    let sent = call(&mut rig, "session.send", json!({"send_id":"media-tool","model":{"provider":"fake","model":"fake"},"prompt":"show tool media"})).await;
    assert_eq!(sent.header.ty, subc_protocol::FrameType::Response);
    rig.wait_idle().await;
    let inline = call(&mut rig, "session.read", json!({"media":"inline"})).await;
    sample(
        "runner-0821",
        "tool-result-inline",
        std::slice::from_ref(&inline),
    );
    let refs = call(&mut rig, "session.read", json!({"media":"media_refs"})).await;
    sample(
        "runner-0821",
        "tool-result-media-refs",
        std::slice::from_ref(&refs),
    );
    assert_eq!(
        refs.body, inline.body,
        "tool-result refs have no wire position; keep every inline byte"
    );
    let refs = result(&refs);
    let output = refs["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|entry| {
            entry["message"]["content"]
                .as_array()
                .unwrap()
                .iter()
                .find(|part| part["type"] == "tool_result")
                .map(|part| part["output"].clone())
        })
        .expect("the recorded read contains a tool result");
    assert_eq!(output["kind"], "text");
    assert!(output.get("parts").is_none());
    let text = output["text"].as_str().unwrap();
    assert!(text.starts_with("before-media\n[media not shown: kind=image mime=image/png"));
    assert!(text.contains("kind=document mime=application/pdf"));
    assert!(text.ends_with("\nafter-media"));
    rig.finish().await;
}
