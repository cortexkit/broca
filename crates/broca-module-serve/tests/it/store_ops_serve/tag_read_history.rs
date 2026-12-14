use broca_module::serve::{
    CancelResponse, RetractResponse, RunStatusResponse, SendRequest, SendResponse, ServeError,
    ServeHandler, SessionReadRequest, SessionReadResponse, StatusResponse, SubscribeFrom,
};
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::record::{Marker, Placement, Record};

use super::*;

const WORDS: &str = "the person's words";
const CLIENT_ID: &str = "app-message-7";

fn owned_request(text: &str) -> SubmissionRequest {
    let mut request = request(text);
    request.principal = Some(broca_protocol::BindPrincipal::Reserved {
        module_id: "prefrontal-core".into(),
    });
    request
}

fn numbered_plan() -> SendPlan {
    let mut plan = compacting_plan();
    let manifest = Arc::make_mut(plan.manifest.as_mut().unwrap());
    manifest.plan =
        broca_records::record::OpaqueJson::from_json_text(
            json!({"compaction_item": {"provider": PROVIDER, "preset": "default"}, "render_tags": true})
                .to_string(),
        )
        .unwrap();
    manifest.tools = Arc::new(vec![serde_json::from_value(json!({
        "name": "read",
        "description": "Read a synthetic file",
        "input_schema": {"type": "object"},
    }))
    .unwrap()]);
    plan
}

/// A synthetic app send with two text parts and independent app/send ids.
async fn seed_person(rig: &Rig, run: &str, marker: &str, client_id: &str, plan: Option<SendPlan>) {
    let mut request = owned_request("earlier part");
    request.input[0].content.push(ContentBlock::Text {
        text: marker.into(),
    });
    request.client_message_id = Some(client_id.into());
    rig.send_request(run, request, SendKey::SendId("app-send-7".into()), plan)
        .await;
}

/// Close the actor before installing the cut and sealing the prefix, so the next run opens
/// the same history through the real store reader.
async fn cut_at(rig: &Rig, run: &str) -> u64 {
    broca_test_support::wait_until("the session closes for compaction", || async {
        rig.registry
            .slot_state(&rig.key)
            .map_or(Ok(()), |state| Err(state.to_owned()))
    })
    .await;
    let mut session = broca_session_store::session::Session::load(
        LocalBackend::for_state_root(rig.dir.join(broca_records::SESSION_STORAGE_DIR), &rig.dir),
        SessionAddr(broca_core::session_addr(&rig.key)),
        &SessionTriple {
            project_root: rig.key.project_root.display().to_string(),
            harness: rig.key.harness.clone(),
            session: rig.key.session.clone(),
        },
        &broca_session_store::keys::DeploymentKey::new(1, &[7; 32]),
    )
    .await
    .unwrap();
    let records = session.records_from(1).await.unwrap();
    let (seq, facts) = records
        .windows(2)
        .find_map(|pair| match pair {
            [(seq, Record::Input(input)), (_, Record::EntryFacts(facts))]
                if input.run_id == run && input.placement == Placement::RunInput =>
            {
                Some((*seq, facts))
            }
            _ => None,
        })
        .expect("the kept run's input and numbered entry facts");
    let ordinal = facts.ordinal;
    session
        .append(
            &[Record::Marker(Marker {
                view_version: 0,
                first_kept_mid: facts.mid.to_string(),
                first_kept_ordinal: ordinal,
                checkpoint: facts.tag_base,
                harness: Some(rig.key.harness.clone()),
                session: Some(rig.key.session.clone()),
            })],
            true,
        )
        .await
        .unwrap();
    session.seal(Some(seq), 1).await.unwrap();
    assert_eq!(session.conversation.window_start(), ordinal);
    session.close().await.unwrap();
    ordinal
}

/// Get the number shown immediately before the marked text in an actual provider request.
fn shown_tag(body: &[u8], marker: &str) -> Option<u64> {
    let (before, _) = std::str::from_utf8(body).ok()?.split_once(marker)?;
    let prefix = before.strip_suffix("\u{a7} ")?;
    prefix.rsplit_once('\u{a7}')?.1.parse().ok()
}

/// A runner that serves the original tag selector but has not implemented its window member.
struct RequestWindowOnly(Arc<LineageRegistry>);

#[async_trait]
impl ServeHandler for RequestWindowOnly {
    async fn tag_read(
        &self,
        session: &BindIdentity,
        request: &cortexkit_role_llm_runner::tag_read::TagReadRequest,
        principal: Option<&broca_protocol::BindPrincipal>,
        scope: &broca_protocol::SendScope,
    ) -> Result<Option<cortexkit_role_llm_runner::tag_read::TagReadAnswer>, ServeError> {
        assert!(
            request.window.is_none(),
            "capability gate runs before lookup"
        );
        self.0.tag_read(session, request, principal, scope).await
    }

    async fn head_for(
        &self,
        session: &BindIdentity,
        principal: Option<&broca_protocol::BindPrincipal>,
        scope: &broca_protocol::SendScope,
    ) -> Result<broca_wire::HeadResponse, ServeError> {
        self.0.head_for(session, principal, scope).await
    }

    async fn read(&self, req: SessionReadRequest) -> Result<SessionReadResponse, ServeError> {
        self.0.read(req).await
    }

    async fn send(&self, _: SendRequest) -> Result<SendResponse, ServeError> {
        unreachable!("this fixture only reads")
    }

    async fn retract(
        &self,
        _: &BindIdentity,
        _: broca_protocol::SubmissionId,
    ) -> Result<RetractResponse, ServeError> {
        unreachable!("this fixture only reads")
    }

    async fn subscribe(
        &self,
        _: &BindIdentity,
        _: SubscribeFrom,
        _: mpsc::Sender<broca_module::fanout::Delivery>,
    ) -> Result<(), ServeError> {
        unreachable!("this fixture only reads")
    }

    async fn cancel(&self, _: &BindIdentity, _: RunId) -> Result<CancelResponse, ServeError> {
        unreachable!("this fixture only reads")
    }

    async fn status(&self, _: &BindIdentity) -> Result<StatusResponse, ServeError> {
        unreachable!("this fixture only reads")
    }

    async fn run_status(
        &self,
        _: &BindIdentity,
        _: RunId,
    ) -> Result<RunStatusResponse, ServeError> {
        unreachable!("this fixture only reads")
    }
}

async fn request_window_only(rig: &mut Rig) {
    (rig.reader, rig.writer, rig._serve) = open_wire(
        Arc::new(RequestWindowOnly(rig.registry.clone())),
        rig.registry.clone(),
    )
    .await;
    rig.bind_session(1, core()).await;
}

async fn tag_request(rig: &mut Rig, params: Value) -> Frame {
    rig.request(1, json!({"method": "session.read", "params": params}))
        .await
}

fn assert_refusal(reply: &Frame, code: &str, field: Option<&str>) {
    let body: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(reply.header.ty, FrameType::Error, "{body}");
    assert_eq!(body["code"], code, "{body}");
    if let Some(field) = field {
        assert_eq!(body["detail"]["field"], field, "{body}");
    }
}

/// The shared window vectors use illustrative tags and call keys. Substitute the fixture's real
/// identifiers without changing any selector members, and save the exact reply bytes if asked.
#[tokio::test]
async fn tag_read_history_window_vectors() {
    let mut rig = Rig::start(
        "tag-read-history",
        vec![
            text_step("a1", "Remembered."),
            text_step("a2", "Ready."),
            read_step("a3"),
            text_step("a4", "Done."),
        ],
    )
    .await;
    seed_person(&rig, "r1", WORDS, CLIENT_ID, Some(numbered_plan())).await;
    for (run, text) in [("r2", "keep this"), ("r3", "make the citing call")] {
        if run == "r3" {
            assert_eq!(cut_at(&rig, "r2").await, 3);
        }
        rig.send_request(
            run,
            owned_request(text),
            SendKey::Minted,
            Some(SendPlan {
                manifest: None,
                ..numbered_plan()
            }),
        )
        .await;
    }
    let tag = {
        let captured = rig.requests.lock().unwrap();
        let tag = shown_tag(&captured[1], WORDS)
            .expect("the request before the cut showed the part number");
        assert!(
            shown_tag(&captured[2], WORDS).is_none(),
            "the citing request did not show the part"
        );
        tag
    };

    rig.bind_session(1, core()).await;
    let calls = rig
        .result(1, "run.tool_calls", json!({"run_id":"r3"}))
        .await;
    let key = calls["calls"][0]["call_key"]
        .as_str()
        .expect("dispatched call key");
    let read = rig
        .result(
            1,
            "session.read",
            json!({"from_ordinal":1,"limit":1,"include_display_facts":true}),
        )
        .await;
    let row = &read["messages"][0];
    assert_eq!(row["client_message_id"], CLIENT_ID);
    let before = rig.result(1, "session.head", json!({})).await;
    let vectors: Value = serde_json::from_str(include_str!("tag-read-windows.json")).unwrap();
    let capture = std::env::var_os("BROCA_TAG_READ_HISTORY_SAMPLES").map(PathBuf::from);
    if let Some(dir) = &capture {
        std::fs::create_dir_all(dir).unwrap();
    }
    for group in ["window_requests", "window_invalid", "window_refusals"] {
        if group == "window_refusals" {
            request_window_only(&mut rig).await;
            let describe = rig.result(1, "role.describe", json!({})).await;
            let capabilities = describe["capabilities"].as_array().unwrap();
            assert!(capabilities.contains(&json!("tag_read")));
            assert!(!capabilities.contains(&json!("tag_read_history")));
        }
        for (i, vector) in vectors[group].as_array().unwrap().iter().enumerate() {
            let mut params = vector.get("request").unwrap_or(vector).clone();
            params["tag"] = json!(tag);
            params["call_key"] = json!(key);
            let reply = tag_request(&mut rig, params.clone()).await;
            match (group, params["window"].as_str()) {
                ("window_requests", Some("history")) => {
                    let body: Value = serde_json::from_slice(&reply.body).unwrap();
                    assert_eq!(reply.header.ty, FrameType::Response, "{body}");
                    assert_eq!(body["result"], json!({"entry":row, "part":1}));
                }
                ("window_requests", Some("request")) => {
                    assert_refusal(&reply, "unknown_tag", None);
                    params.as_object_mut().unwrap().remove("window");
                    let omitted = tag_request(&mut rig, params).await;
                    assert_eq!(reply.body, omitted.body);
                }
                ("window_invalid" | "window_refusals", _) => {
                    assert_refusal(&reply, "invalid_params", vector["field"].as_str());
                }
                _ => panic!("unexpected window vector: {vector}"),
            }
            if let Some(dir) = &capture {
                std::fs::write(dir.join(format!("{group}-{i}.json")), &reply.body).unwrap();
            }
        }
        assert_eq!(
            rig.result(1, "session.head", json!({})).await,
            before,
            "tag reads don't write"
        );
    }
}
