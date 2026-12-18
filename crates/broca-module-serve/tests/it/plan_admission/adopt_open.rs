use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use subc_protocol::Frame;

const PNG: &[u8] =
    include_bytes!("../../../../broca-provider/examples/media-live/fixtures/tool-image.png");
// One grayscale pixel, with application metadata stripped.
const JPEG: &str = concat!(
    "/9j/4AAQSkZJRgABAQAAYABgAAD/wAALCAABAAEBAREA/8QAHwAAAQUBAQEBAQEAAAAAAAAAAAECAwQFBgcICQoL",
    "/8QAtRAAAgEDAwIEAwUFBAQAAAF9AQIDAAQRBRIhMUEGE1FhByJxFDKBkaEII0KxwRVS0fAkM2JyggkKFhcYGRol",
    "JicoKSo0NTY3ODk6Q0RFRkdISUpTVFVWV1hZWmNkZWZnaGlqc3R1dnd4eXqDhIWGh4iJipKTlJWWl5iZmqKjpKWm",
    "p6ipqrKztLW2t7i5usLDxMXGx8jJytLT1NXW19jZ2uHi4+Tl5ufo6erx8vP09fb3+Pn6/9sAQwACAgICAgIDAgID",
    "BQMDAwUGBQUFBQYIBgYGBgYICggICAgICAoKCgoKCgoKDAwMDAwMDg4ODg4PDw8PDw8PDw8P/90ABAAB/9oACAEBAAA/AP3Er//Z",
);

#[derive(Default)]
struct Samples(Vec<Value>);

impl Samples {
    async fn call(&mut self, rig: &mut Rig, channel: u16, method: &str, params: Value) -> Frame {
        let request = json!({"method":method, "params":params});
        let reply = rig.request(channel, request.clone()).await;
        self.0.push(json!({
            "channel": channel,
            "request": request,
            "reply": serde_json::from_slice::<Value>(&reply.body).unwrap(),
        }));
        reply
    }

    async fn begin(&mut self, rig: &mut Rig, metadata: Value) -> String {
        result(&self.call(rig, 7, "session.upload_begin", metadata).await)["upload_id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    async fn upload(&mut self, rig: &mut Rig, mime: &str, bytes: &[u8]) -> String {
        let sha = sha256_hex(bytes);
        let id = self
            .begin(rig, json!({"mime":mime,"bytes":bytes.len(),"sha256":sha}))
            .await;
        let appended = self
            .call(
                rig,
                7,
                "session.upload_append",
                json!({
                    "upload_id": id, "offset": 0, "data": STANDARD.encode(bytes),
                }),
            )
            .await;
        assert_eq!(result(&appended), json!({"received":bytes.len()}));
        let committed = self
            .call(rig, 7, "session.upload_commit", json!({"upload_id":id}))
            .await;
        assert_eq!(
            result(&committed),
            json!({"state":"committed","mime":mime,"bytes":bytes.len(),"sha256":sha})
        );
        id
    }

    fn write(self) {
        if let Some(path) = std::env::var_os("BROCA_ADOPT_OPEN_SAMPLES") {
            use std::io::Write as _;
            let path = std::path::Path::new(&path);
            if let Some(parent) = path
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
            {
                std::fs::create_dir_all(parent).unwrap();
            }
            let mut out = std::fs::File::create(path).unwrap();
            for row in self.0 {
                writeln!(out, "{row}").unwrap();
            }
        }
    }
}

#[tokio::test]
async fn adopt_open_uploads_survive_restart_and_reach_the_first_model_request() {
    let (mut rig, _admitter) = worker_plan_rig("adopt-open-uploads").await;
    broca_core::media_uploads::create_upload_directories(&rig.dir).unwrap();
    let mut samples = Samples::default();
    let describe = result(&samples.call(&mut rig, 7, "role.describe", json!({})).await);
    let capabilities = describe["capabilities"].as_array().unwrap();
    for group in ["adopt", "adopt_open", "attachments"] {
        assert!(capabilities.contains(&json!(group)), "{group}");
    }
    let major = describe["majors"]
        .as_array()
        .unwrap()
        .iter()
        .find(|major| major["version"] == "llm-runner/v1")
        .unwrap();
    let ops = major["ops"].as_array().unwrap();
    for op in [
        "session.adopt",
        "session.upload_begin",
        "session.upload_append",
        "session.upload_status",
        "session.upload_commit",
    ] {
        assert!(ops.contains(&json!(op)), "{op}");
    }
    rig.bind_session(23, "unknown-session").await;
    let metadata = json!({"mime":"image/png","bytes":PNG.len(),"sha256":sha256_hex(PNG)});
    let unknown = samples
        .call(&mut rig, 23, "session.upload_begin", metadata.clone())
        .await;
    assert_eq!(error_body(&unknown)["code"], "unknown_session");

    let composition = json!({"providers":[]});
    let plan = json!({
        "tool_items":[], "system_text_items":[], "step_transform_items":[],
        "composition": composition,
        "composition_digest": cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),
    });
    let policy =
        json!({"keep":"forever", "archive_after_days":0, "backup":false, "request_dumps":false});
    let adopt = json!({"send_id":"open", "plan":plan, "retention_policy":policy});
    let open = result(
        &samples
            .call(&mut rig, 7, "session.adopt", adopt.clone())
            .await,
    );
    assert_eq!(open["owner_bound"], true);
    assert!(open.get("last_ordinal").is_none());
    let head = result(
        &rig.request(7, json!({"method":"session.head","params":{}}))
            .await,
    );
    let snapshot: cortexkit_role_llm_runner::read::HeadMeta =
        serde_json::from_value(head.clone()).unwrap();
    assert!(snapshot.snapshot_consistent(), "{head}");
    assert_eq!(snapshot.first_ordinal, Some(1));
    assert_eq!(snapshot.last_ordinal, None);
    assert!(snapshot.updated_at.is_some());
    assert_eq!(head["retention_policy"], policy);
    assert_eq!(head["retention_state"]["source"], "starter");

    let mut too_big = metadata.clone();
    too_big["bytes"] = json!(broca_core::media_uploads::UPLOAD_MAX + 1);
    let too_big = samples
        .call(&mut rig, 7, "session.upload_begin", too_big)
        .await;
    assert_eq!(error_body(&too_big)["code"], "upload_size_mismatch");
    let jpeg = STANDARD.decode(JPEG).unwrap();
    let png_id = samples.upload(&mut rig, "image/png", PNG).await;
    let jpeg_id = samples.upload(&mut rig, "image/jpeg", &jpeg).await;
    assert!(rig.script.rendered.lock().unwrap().is_empty());
    // Keep an extra reservation's ID only as a control for a caller who lost its begin reply.
    let lost_id = samples.begin(&mut rig, metadata.clone()).await;
    assert_ne!(lost_id, png_id);

    assert!(rig.registry().stop_and_seal().await);
    let mut rig = rig.restart().await;
    rig.bind_with_scope(7, Some(scope_owner()), Some(scope_stamp(false)))
        .await;
    let replay = samples
        .call(&mut rig, 7, "session.adopt", adopt.clone())
        .await;
    assert_eq!(result(&replay), open);
    let mut changed_plan = adopt.clone();
    changed_plan["plan"]["turn_end_word"] = json!("END_TURN");
    let plan_reuse = samples
        .call(&mut rig, 7, "session.adopt", changed_plan)
        .await;
    assert_eq!(error_body(&plan_reuse)["code"], "send_id_reuse");
    assert_eq!(error_body(&plan_reuse)["detail"]["field"], "plan");
    let uncommitted = check_lost_begin(&mut rig, &mut samples, metadata, &lost_id, &png_id).await;
    for (id, bytes) in [(&png_id, PNG.len()), (&jpeg_id, jpeg.len())] {
        let status = samples
            .call(
                &mut rig,
                7,
                "session.upload_status",
                json!({"upload_id":id}),
            )
            .await;
        assert_eq!(
            result(&status),
            json!({"state":"committed","received":bytes})
        );
    }
    assert_first_request(&mut rig, &mut samples, &png_id, &jpeg_id, &uncommitted).await;
    let mut changed = adopt.clone();
    changed["retention_policy"]["keep"] = json!({"days":2});
    let reuse = samples
        .call(&mut rig, 7, "session.adopt", changed.clone())
        .await;
    assert_eq!(error_body(&reuse)["code"], "send_id_reuse");
    assert_eq!(error_body(&reuse)["detail"]["field"], "retention_policy");
    changed["send_id"] = json!("refused");
    let conflict = rig
        .request(7, json!({"method":"session.adopt","params":changed}))
        .await;
    assert_eq!(error_body(&conflict)["code"], "retention_conflict");
    assert_eq!(error_body(&conflict)["detail"]["frozen"], policy);
    let mut confirmed = adopt.clone();
    confirmed["send_id"] = json!("refused");
    let confirmation = rig
        .request(7, json!({"method":"session.adopt","params":confirmed}))
        .await;
    assert_eq!(
        result(&confirmation)["applied_plan_digest"],
        open["applied_plan_digest"]
    );
    assert_eq!(result(&confirmation)["last_ordinal"], 2);
    let replay = rig
        .request(7, json!({"method":"session.adopt","params":adopt}))
        .await;
    assert_eq!(result(&replay), open);
    rig.finish().await;
    adopted_panel_uses_its_plan(&mut samples).await;
    samples.write();
}

async fn check_lost_begin(
    rig: &mut Rig,
    samples: &mut Samples,
    metadata: Value,
    lost_id: &str,
    png_id: &str,
) -> String {
    let digest = metadata["sha256"].clone();
    let retry_id = samples.begin(rig, metadata).await;
    assert_ne!(retry_id, lost_id);
    assert_ne!(retry_id, png_id);
    let by_hash = samples
        .call(rig, 7, "session.upload_status", json!({"sha256":digest}))
        .await;
    assert_eq!(error_body(&by_hash)["code"], "invalid_params");
    for (id, state) in [
        (digest.as_str().unwrap(), "gone"),
        (lost_id, "open"),
        (&retry_id, "open"),
    ] {
        let status = samples
            .call(rig, 7, "session.upload_status", json!({"upload_id":id}))
            .await;
        assert_eq!(result(&status), json!({"state":state,"received":0}));
    }
    // Put the staging fixture past its deadline without waiting an hour or changing the clock.
    let path = rig.dir.join("media-uploads/refs").join(lost_id);
    let mut stored: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    stored["expires"] = json!(0);
    std::fs::write(&path, serde_json::to_vec(&stored).unwrap()).unwrap();
    let expired = samples
        .call(
            rig,
            7,
            "session.upload_status",
            json!({"upload_id":lost_id}),
        )
        .await;
    assert_eq!(result(&expired), json!({"state":"gone","received":0}));
    retry_id
}

async fn assert_first_request(
    rig: &mut Rig,
    samples: &mut Samples,
    png_id: &str,
    jpeg_id: &str,
    uncommitted: &str,
) {
    use broca_provider::{families::frozen_config_for_family, media_profile::select_media_profile};
    use broca_provider::{
        media_profile::MediaQuirk,
        spec::{InputModalities, WireFamilyId},
    };
    let family = WireFamilyId::AnthropicMessages;
    let mut model = frozen_config_for_family(family, "fake");
    model.media = Some(select_media_profile(
        family,
        Some(MediaQuirk::Anthropic),
        "fake",
        InputModalities::from_value(&json!(["text", "image"])),
        Some(128_000),
    ));
    *rig.script.media_frozen.lock().unwrap() = Some(model);
    let first_send = json!({
        "prompt":"Compare these two images.", "send_id":"first",
        "model":{"provider":"fake","model":"fake"},
        "content":[{"type":"upload","upload_id":png_id},{"type":"upload","upload_id":jpeg_id}],
    });
    let mut unfinished = first_send.clone();
    unfinished["content"] = json!([{"type":"upload","upload_id":uncommitted}]);
    let unfinished = samples.call(rig, 7, "session.send", unfinished).await;
    assert_eq!(error_body(&unfinished)["code"], "upload_not_committed");
    let pdf = samples
        .upload(
            rig,
            "application/pdf",
            include_bytes!(
                "../../../../broca-provider/examples/media-live/fixtures/tool-document.pdf"
            ),
        )
        .await;
    let mut wrong_media = first_send.clone();
    wrong_media["content"] = json!([{"type":"upload","upload_id":pdf}]);
    let wrong = samples.call(rig, 7, "session.send", wrong_media).await;
    assert_eq!(error_body(&wrong)["code"], "media_unsupported");
    let status = samples
        .call(rig, 7, "session.send_status", json!({"send_id":"first"}))
        .await;
    assert_eq!(error_body(&status)["code"], "unknown_send");
    assert!(!rig
        .records()
        .await
        .iter()
        .any(|record| matches!(record, Record::RunStart(_) | Record::QueuedSend(_))));
    let view = rig
        .registry()
        .store_runtime()
        .unwrap()
        .current_view(&rig.session)
        .await
        .unwrap()
        .expect("the adopted session still exists");
    assert!(view
        .find_id(broca_session_store::idindex::IdKind::SendId, "first")
        .await
        .unwrap()
        .is_empty());

    rig.script
        .push(&[Step::Text("The two images are both small.")]);
    let sent = samples.call(rig, 7, "session.send", first_send).await;
    let run_id = result(&sent)["run_id"].as_str().unwrap().to_owned();
    rig.wait_for_finished(1).await;
    let admitted = samples
        .call(rig, 7, "run.admission", json!({"run_id":run_id}))
        .await;
    assert_eq!(result(&admitted)["run_id"], run_id);
    let requests = rig.script.rendered.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let request: Value = serde_json::from_slice(&requests[0]).unwrap();
    let messages = request["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0]["role"], "user");
    let parts = messages[0]["content"].as_array().unwrap();
    assert_eq!(parts.len(), 3);
    assert_eq!(parts[0]["text"], "Compare these two images.");
    for (part, mime, data) in [
        (&parts[1], "image/png", STANDARD.encode(PNG)),
        (&parts[2], "image/jpeg", JPEG.into()),
    ] {
        assert_eq!(part["type"], "image");
        assert_eq!(
            part["source"],
            json!({"type":"base64","media_type":mime,"data":data})
        );
    }
}

async fn adopted_panel_uses_its_plan(samples: &mut Samples) {
    let mut rig = Rig::start_with_scopes("adopt-open-panel").await;
    rig.registry()
        .set_plan_admitter(Arc::new(CountingAdmitter::default()));
    rig.bind_as(9, Some(scope_owner())).await;
    let plan = vector("plans/broca-head-no-compaction.json");
    let open = json!({"send_id":"panel-open","plan":plan});
    let unscoped = samples
        .call(&mut rig, 9, "session.adopt", open.clone())
        .await;
    assert_eq!(error_body(&unscoped)["code"], "plan_drift");
    assert!(!rig.session_stored().await);

    rig.bind_with_scope(10, Some(scope_owner()), Some(scope_stamp(false)))
        .await;
    let opened = samples.call(&mut rig, 10, "session.adopt", open).await;
    assert_eq!(result(&opened)["owner_bound"], true);
    let send = json!({
        "prompt":"Review the proposed specification.", "send_id":"panel-first",
        "model":{"provider":"fake","model":"fake"},
    });
    let mut inline = send.clone();
    inline["system"] = json!("Review the spec as an accessibility expert.");
    inline["tools"] = json!([{
        "name":"submit", "description":"Submit the review", "input_schema":{"type":"object"},
    }]);
    let refused = samples
        .call(&mut rig, 10, "session.send", inline.clone())
        .await;
    assert_eq!(error_body(&refused)["code"], "scoped_tools_require_plan");
    inline.as_object_mut().unwrap().remove("tools");
    let refused = samples.call(&mut rig, 10, "session.send", inline).await;
    let refused = error_body(&refused);
    assert_eq!(refused["code"], "open_failed");
    assert!(refused["message"]
        .as_str()
        .unwrap()
        .contains("frozen from its fetch plan"));

    rig.script.push(&[Step::Text("Review complete.")]);
    let sent = samples.call(&mut rig, 10, "session.send", send).await;
    let run_id = result(&sent)["run_id"].as_str().unwrap().to_owned();
    rig.wait_for_finished(1).await;
    let admitted = samples
        .call(&mut rig, 10, "run.admission", json!({"run_id":run_id}))
        .await;
    assert_eq!(result(&admitted)["run_id"], run_id);
    let view = result(
        &samples
            .call(&mut rig, 10, "session.plan_view", json!({}))
            .await,
    );
    let system = ["prefrontal-core", "aft", "magic-context"]
        .map(text_of)
        .join("\n\n");
    assert_eq!(view["system"]["text"], system);
    let tools: Vec<_> = view["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(tools, HEAD_TOOLS);
    assert_eq!(
        rig.script.offered_tools.lock().unwrap()[0],
        HEAD_TOOLS.map(String::from)
    );
    {
        use broca_protocol::content::{ContentBlock, Role};
        let prompts = rig.script.prompts.lock().unwrap();
        assert_eq!(prompts[0][0].role, Role::System);
        assert_eq!(
            prompts[0][0].content,
            vec![ContentBlock::Text {
                text: system.into()
            }]
        );
    }
    rig.finish().await;
}
