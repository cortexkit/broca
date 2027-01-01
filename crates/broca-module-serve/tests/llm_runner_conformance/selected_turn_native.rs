use super::*;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use sha2::{Digest, Sha256};

const OLD: &str = "native-old";
const NEW: &str = "native-selected";
const PROMPT: &str = "Please send this message again on the selected model.";

struct Rig {
    scratch: PathBuf,
    subject: BrocaSubject,
    main: Live,
    session: String,
}

impl Rig {
    async fn start(name: &str) -> Option<(Self, BrocaRoute)> {
        for (bin, key) in [
            ("ck-subc", "SUBC_CORE_BIN"),
            ("fake-aft-stub", "FAKE_AFT_STUB_BIN"),
        ] {
            if !sibling_bin(bin, key).exists() {
                assert!(!require_subc(), "{bin} is missing");
                println!("SKIP: {bin} is missing; BROCA_REQUIRE_SUBC=1 makes that a failure");
                return None;
            }
        }
        let session = format!("native-selected-turn-{name}");
        let scratch =
            broca_test_support::scratch_root().join(format!("{session}-{}", std::process::id()));
        broca_test_support::remove_rig_dir(&scratch);
        std::fs::create_dir_all(&scratch).unwrap();
        let mut subject = BrocaSubject::new(&scratch).await;
        subject.test_tool_routes = false;
        let main = subject.start(&scratch.join("root")).await.unwrap();
        subject
            .install_script(
                &session,
                Script {
                    turns: vec![
                        text_turn(),
                        ScriptedTurn::new(vec![
                            ScriptedPart::Text("answer first part".into()),
                            ScriptedPart::Text("answer last part".into()),
                        ]),
                    ],
                },
            )
            .await
            .unwrap();
        subject
            .shared
            .failure_turns
            .lock()
            .unwrap()
            .insert(session.clone(), 0);
        let rig = Self {
            scratch,
            subject,
            main,
            session,
        };
        let route = rig.route().await;
        Some((rig, route))
    }

    async fn route(&self) -> BrocaRoute {
        self.subject
            .session_route(&self.main, &self.session, &self.subject.owner_stamp())
            .await
            .unwrap()
    }

    fn cut(&self, route: BrocaRoute, force: bool) {
        let handle = route._private_live.as_ref().expect("a real routed runner");
        if force {
            assert!(handle.stop(true), "the process cut must hit the runner");
        } else {
            handle.shut_down();
        }
        drop(route);
    }

    async fn prove_old(&self, route: &BrocaRoute, old: Value, refusal: Option<Refusal>) -> Value {
        refused_old_send(&self.subject, route, route, &self.session, old, refusal)
            .await
            .unwrap()
    }

    fn old_send(&self) -> Value {
        send_params(PROMPT, OLD, Some(model(&self.session, "refused")))
    }

    fn successor(&self) -> Value {
        let selected = model(&self.session, "selected");
        json!({"prompt":PROMPT,"send_id":NEW,"delivery":"selected_turn",
            "model":selected,"replaces":{"send_id":OLD}})
    }

    async fn enqueue_and_hold(&self, route: &BrocaRoute, params: &Value) {
        let folder = self.subject.held_queues();
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join(&self.session), []).unwrap();
        let receipt = ok(route, "session.send", params.clone()).await.unwrap();
        assert_eq!(receipt["state"], states::PENDING, "{receipt}");
        let records = self
            .subject
            .call_yield_records(&self.session)
            .await
            .unwrap();
        assert!(records
            .iter()
            .any(|record| matches!(record, Record::QueuedSend(send)
            if send.send_id.as_deref() == Some(NEW) && send.is_selected_turn())));
        assert!(!records
            .iter()
            .any(|record| matches!(record, Record::RunStart(start)
            if start.send_id.as_deref() == Some(NEW))));
        assert_eq!(
            self.request_models().await,
            [model(&self.session, "selected").model]
        );
    }

    async fn request_models(&self) -> Vec<String> {
        self.subject
            .model_requests(&self.session)
            .await
            .unwrap()
            .into_iter()
            .map(|request| request.model.expect("the wire request has a model").model)
            .collect()
    }

    fn finish(self, route: BrocaRoute) {
        drop(route);
        let Self {
            scratch,
            subject,
            main,
            ..
        } = self;
        drop(main);
        drop(subject);
        broca_test_support::remove_rig_dir(&scratch);
    }
}

async fn upload_photo(route: &BrocaRoute, photo: &[u8]) -> String {
    let begin = ok(route, "session.upload_begin", json!({
        "mime":"image/png", "bytes":photo.len(), "sha256":format!("{:x}", Sha256::digest(photo)),
    })).await.unwrap();
    let id = begin["upload_id"].as_str().unwrap();
    for (index, chunk) in photo.chunks(1_000_000).enumerate() {
        ok(
            route,
            "session.upload_append",
            json!({"upload_id":id,"offset":index * 1_000_000,"data":STANDARD.encode(chunk)}),
        )
        .await
        .unwrap();
    }
    ok(route, "session.upload_commit", json!({"upload_id":id}))
        .await
        .unwrap();
    id.into()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn selected_turn_reuses_an_uploaded_photo_after_refusal_and_restart() {
    let Some((rig, route)) = Rig::start("photo").await else {
        return;
    };
    // The upload route needs an owner on this session, so give the session its plan first.
    ok(
        &route,
        "session.send",
        opening(&rig.subject, &rig.session, &rig.session),
    )
    .await
    .unwrap();
    terminal(&route, "fixture-open").await;
    let photo = include_bytes!("../../../broca-provider/examples/media-live/fixtures/image.png");
    let upload_id = upload_photo(&route, photo).await;
    let unused_id = upload_photo(&route, photo).await;
    assert_ne!(unused_id, upload_id);
    let content = json!([{"type":"upload","upload_id":upload_id}]);
    let mut old = rig.old_send();
    old["content"] = content.clone();
    // Hold a real turn ahead of the picture so the account refusal is recorded against a
    // queued send, not returned as a refusal to accept anything under the old ID.
    let answer = text_turn();
    rig.subject
        .shared
        .scripts
        .lock()
        .unwrap()
        .get_mut(&rig.session)
        .unwrap()
        .turns
        .insert(1, answer);
    rig.subject
        .hold_next_model_step(&rig.session)
        .await
        .unwrap();
    ok(
        &route,
        "session.send",
        send_params("Hold the queue.", "fixture-lead", None),
    )
    .await
    .unwrap();
    rig.subject.await_model_step(&rig.session).await.unwrap();
    set_refusal(&rig.subject.shared, &rig.session, Refusal::PlacementChanged);
    let queued = ok(&route, "session.send", old).await.unwrap();
    assert_eq!(queued["state"], states::PENDING, "{queued}");
    rig.subject.release_model_step(&rig.session).await.unwrap();
    let refused = terminal(&route, OLD).await;
    assert_eq!(refused["state"], states::NOT_DELIVERED, "{refused}");
    assert_eq!(refused["reason"], "start_refused", "{refused}");
    assert!(refused["delivered"].is_null(), "{refused}");
    let records = rig.subject.call_yield_records(&rig.session).await.unwrap();
    assert!(!records
        .iter()
        .any(|record| matches!(record, Record::RunStart(start)
        if start.send_id.as_deref() == Some(OLD))));
    let run = ok(&route, "run.status", json!({"run_id":refused["run_id"]}))
        .await
        .unwrap();
    assert_eq!(
        run["error"]["provider_code"], "account_selection_final",
        "{run}"
    );
    assert_eq!(
        run["error"]["detail"]["routing_detail"],
        json!({"reason":"spending_placement_changed"}),
        "{run}"
    );
    let chosen = model(&rig.session, "selected").model;
    assert_eq!(rig.request_models().await, [chosen.clone(), chosen.clone()]);
    rig.subject
        .advance_fork_time(&rig.session, 3_601_000)
        .await
        .unwrap();
    rig.cut(route, false);

    let route = rig.route().await;
    let mut unlinked = rig.successor();
    unlinked["send_id"] = "expired-unlinked".into();
    unlinked["content"] = json!([{"type":"upload","upload_id":unused_id}]);
    let Reply::Error(expired) = route.request("session.send", unlinked).await.unwrap() else {
        panic!("a committed upload without a durable link must expire");
    };
    assert_eq!(expired.code, "upload_gone");
    // Unlike a malformed request, an expired upload names no invalid field.
    assert_eq!(expired.detail, Some(json!({"class":"permanent"})));
    let mut params = rig.successor();
    params["content"] = content;
    ok(&route, "session.send", params).await.unwrap();
    assert_eq!(terminal(&route, NEW).await["delivered"]["as"], "turn");
    stage(&rig.subject, &rig.session, SelectedTurnStage::Settle)
        .await
        .unwrap();
    assert_eq!(
        rig.request_models().await,
        [chosen.clone(), chosen.clone(), chosen]
    );
    let bodies = rig.subject.shared.raw_bodies.lock().unwrap()[&rig.session].clone();
    let mut images = Vec::new();
    for (index, body) in bodies.iter().enumerate() {
        let request: Value = serde_json::from_slice(body).unwrap();
        for message in request["messages"].as_array().unwrap() {
            for part in message["content"].as_array().into_iter().flatten() {
                if part["type"] == "image_url" {
                    assert_eq!(index, 2, "only the successor may send an image");
                    assert_eq!(message["role"], "user");
                    let url = part["image_url"]["url"].as_str().unwrap();
                    images.push(
                        STANDARD
                            .decode(url.strip_prefix("data:image/png;base64,").unwrap())
                            .unwrap(),
                    );
                }
            }
        }
    }
    assert_eq!(images, [photo.to_vec()]);
    rig.finish(route);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn selected_turn_starts_once_across_queue_and_mid_answer_crash_cuts() {
    let Some((rig, route)) = Rig::start("crash").await else {
        return;
    };
    rig.prove_old(&route, rig.old_send(), None).await;
    let params = rig.successor();
    rig.enqueue_and_hold(&route, &params).await;
    {
        let mut scripts = rig.subject.shared.scripts.lock().unwrap();
        let turns = &mut scripts.get_mut(&rig.session).unwrap().turns;
        turns.push(turns[1].clone());
    }
    rig.cut(route, true);
    rig.subject
        .hold_next_model_stream(&rig.session, 1)
        .await
        .unwrap();
    rig.subject.release_queue(&rig.session).unwrap();

    let route = rig.route().await;
    // Opening after the cut must drain the stored successor without a fresh send.
    let _ = status(&route, NEW).await.unwrap();
    if let Err(error) = rig.subject.await_model_step(&rig.session).await {
        panic!(
            "{error}: successor after restart: {:?}",
            status(&route, NEW).await
        );
    }
    let started = status(&route, NEW).await.unwrap();
    assert_eq!(started["delivered"]["as"], "turn", "{started}");
    let chosen = model(&rig.session, "selected").model;
    assert_eq!(rig.request_models().await, [chosen.clone(), chosen.clone()]);
    rig.cut(route, true);
    rig.subject.release_model_step(&rig.session).await.unwrap();

    let route = rig.route().await;
    let repeated = ok(&route, "session.send", params).await.unwrap();
    assert_eq!(repeated["delivered"], started["delivered"], "{repeated}");
    assert_eq!(repeated["run_id"], started["run_id"], "{repeated}");
    let ended = terminal(&route, NEW).await;
    assert_eq!(ended["run_id"], started["run_id"], "{ended}");
    stage(&rig.subject, &rig.session, SelectedTurnStage::Settle)
        .await
        .unwrap();
    assert_eq!(
        rig.request_models().await,
        [chosen.clone(), chosen.clone(), chosen]
    );
    {
        // Restart resends the cut step, not the turn. Compare the requests as received by
        // the provider so a different render or a second dispatch cannot pass as a retry.
        let raw = rig.subject.shared.raw_bodies.lock().unwrap();
        let requests = &raw[&rig.session];
        assert_eq!(requests[1], requests[2]);
    }
    let records = rig.subject.call_yield_records(&rig.session).await.unwrap();
    assert_eq!(
        records
            .iter()
            .filter(|record| matches!(record, Record::RunStart(start)
        if start.send_id.as_deref() == Some(NEW)))
            .count(),
        1
    );
    let transcript = ok(&route, "session.read", json!({})).await.unwrap();
    let messages = transcript["messages"].as_array().unwrap();
    assert_eq!(
        messages
            .iter()
            .filter(|row| row["message"]["role"] == "user"
                && row["message"].to_string().contains(PROMPT))
            .count(),
        1,
        "{transcript}"
    );
    rig.finish(route);
}

fn assert_describe(wire: &[u8], on: bool) {
    let raw = std::str::from_utf8(wire).unwrap();
    let base = include_str!("../golden/served_role_describe.json");
    let golden: Value =
        serde_json::from_str(include_str!("../golden/selected_turn_role_describe.json")).unwrap();
    let added = golden[if on { "on" } else { "off" }].as_array().unwrap();
    let (left, caps) = base.split_once("\"capabilities\":[").unwrap();
    let (existing, right) = caps.split_once(']').unwrap();
    let added: String = added.iter().map(|name| format!(",{name}")).collect();
    assert_eq!(
        raw,
        format!("{left}\"capabilities\":[{existing}{added}]{right}")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn selected_turn_changed_on_reader_only_restart_never_reaches_a_model() {
    let Some((mut rig, route)) = Rig::start("choice").await else {
        return;
    };
    assert_describe(&route.describe_golden_bytes().await, true);
    rig.prove_old(&route, rig.old_send(), None).await;
    let params = rig.successor();
    rig.enqueue_and_hold(&route, &params).await;
    rig.cut(route, true);
    rig.subject.release_queue(&rig.session).unwrap();

    // Reopen with just the reader, as a person going back a version and then forward can do.
    // That runner can save a new choice, but must not start a selected send left by the writer.
    rig.subject.only_reads_selected_turns = true;
    let route = rig.route().await;
    assert_describe(&route.describe_golden_bytes().await, false);
    change_choice(&rig.subject, &route, &rig.session)
        .await
        .unwrap();
    let held = status(&route, NEW).await.unwrap();
    assert_eq!(held["state"], states::PENDING, "{held}");
    let chosen = model(&rig.session, "selected").model;
    assert_eq!(rig.request_models().await, std::slice::from_ref(&chosen));
    rig.cut(route, false);

    rig.subject.only_reads_selected_turns = false;
    let route = rig.route().await;
    let refused = terminal(&route, NEW).await;
    assert_eq!(refused["state"], states::NOT_DELIVERED, "{refused}");
    assert_eq!(refused["reason"], "selection_changed", "{refused}");
    assert!(refused["delivered"].is_null(), "{refused}");
    assert_eq!(ok(&route, "session.send", params).await.unwrap(), refused);
    stage(&rig.subject, &rig.session, SelectedTurnStage::Settle)
        .await
        .unwrap();
    assert_eq!(rig.request_models().await, [chosen]);
    rig.finish(route);
}
