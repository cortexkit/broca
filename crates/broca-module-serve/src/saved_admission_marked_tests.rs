use super::*;
use broca_records::admission_id::second_admission_id;
use broca_session_loop::parts::Parts;
use broca_session_store::codec::{Raw, Value as _};
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::{
    AccountQuestion, AuthRefrozen, PartKind, QueuedAdmission, QueuedSend, Resumed,
};
use broca_session_store::setup::SetupStore;

fn evidence(envelope: &Value) -> Box<RoutingAdmission> {
    Box::new(RoutingAdmission::read(Raw::Len(envelope.to_string().as_bytes())).unwrap())
}

fn queued(submission_id: &str, question: &Value, previous_id: Option<String>) -> Record {
    Record::QueuedAdmission(QueuedAdmission {
        submission_id: submission_id.into(),
        previous_id,
        question: Box::new(
            AccountQuestion::read(Raw::Len(question.to_string().as_bytes())).unwrap(),
        ),
    })
}

impl Rig {
    async fn save_marked_replacement(&mut self) -> Value {
        // Borrow an ordinary run's frozen config and post-negotiation request. The marked start
        // below is written to a new session, only after three separate queue installs.
        self.refused_fresh(None).await;
        let mut start = self
            .session
            .operations
            .run
            .as_ref()
            .unwrap()
            .start
            .clone()
            .unwrap();
        let (_, mut pause) = self.latest_pause().await;
        let original = self.routing.asked()[0].1.clone();
        let key = DeploymentKey::new(1, &[7; 32]);
        self.session = store_session().await;
        let render = start
            .setup
            .iter()
            .position(|part| part.kind == PartKind::RenderConfig)
            .unwrap();
        // Freeze a tier with its own wire-model id so replay requires a recorded wire mode.
        let original_part = self.parts.get(&start.setup[render]).unwrap();
        let mut part_value =
            Arc::unwrap_or_clone(start.render_config(Arc::new(original_part)).unwrap());
        part_value["wire_model_id"] = json!("example-ultrafast-wire-model");
        part_value["wire_mode"] = json!("ultrafast");
        part_value.as_object_mut().unwrap().remove("service_tier");
        start.render_identity = None;
        let memory_part = self.parts.put(PartKind::RenderConfig, &part_value).unwrap();
        let setup_key = key.setup_key_for(key.new_sessions()).unwrap();
        let (stored, _) = SetupStore::new(self.session.backend(), &setup_key)
            .put(
                PartKind::RenderConfig,
                &serde_jcs::to_vec(&part_value).unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(stored.digest, memory_part.digest);
        start.setup[render] = stored;

        // The suffix is preserved even when the full run id is cut short.
        self.run_id = format!("{}-run-a", "a".repeat(112));
        let r1 = second_admission_id(&self.run_id, 1);
        let r2 = second_admission_id(&self.run_id, 2);
        let submission = format!("sub-{}", self.run_id);
        let send_id = "example-send";
        let mut saved = json!({
            "admission": {
                "params": original,
                "auth_method": "apikey",
                "base_wire_model_id": MODEL,
                "conversation_key_source": "caller",
            },
            "provider": start.run_choices.as_ref().unwrap()["config"]["served_provider"]
                .as_str().unwrap_or(&start.model.provider_module_id),
            "model": start.model.model_id,
        });
        let offer = json!({"view_digest":"offer-a", "accounts":[
            {"account_id": REMOVED_KEY, "credential_id": REMOVED_KEY},
            {"account_id": OPENAI_ALIAS_KEY, "credential_id": OPENAI_ALIAS_KEY},
        ]});
        saved["admission"]["params"]["candidates"] = offer.clone();
        saved["admission"]["params"]["admission_id"] = json!(self.run_id);
        self.session
            .append(
                &[
                    Record::QueuedSend(QueuedSend {
                        replaces_send_id: None,
                        refuse_spend_limit: None,
                        wait_for_account: Some(true),
                        media: Vec::new(),
                        named_speaker: None,
                        kept_notice: None,
                        message_marks: None,
                        submission_id: submission.clone(),
                        send_id: Some(send_id.into()),
                        input: Vec::new(),
                        setup: Vec::new(),
                        written_at_ms: None,
                        ts_ms: Some(40),
                        request: None,
                        receipt: None,
                        delivery: None,
                    }),
                    queued(&submission, &saved, None),
                ],
                true,
            )
            .await
            .unwrap();
        saved["admission"]["params"]["candidates"]["accounts"]
            .as_array_mut()
            .unwrap()
            .reverse();
        saved["admission"]["params"]["candidates"]["view_digest"] = json!("offer-b");
        saved["admission"]["params"]["admission_id"] = json!(r1);
        self.session
            .append(
                &[queued(&submission, &saved, Some(self.run_id.clone()))],
                true,
            )
            .await
            .unwrap();
        saved["admission"]["params"]["admission_id"] = json!(r2);
        saved["admission"]["params"]["candidates"] = offer;
        self.session
            .append(&[queued(&submission, &saved, Some(r1))], true)
            .await
            .unwrap();

        start.run_id = self.run_id.clone();
        start.submission_id = Some(submission);
        start.send_id = Some(send_id.into());
        start.principal = Some(json!({"kind":"direct"}));
        start.run_choices.as_mut().unwrap()["record"]["queued_placement_id"] = json!(r2);
        pause.run_id = self.run_id.clone();
        pause.spend_limit.as_mut().unwrap().request_id = r2;
        pause.routing_admission = Some(evidence(&saved["admission"]));
        self.session
            .append(
                &[Record::RunStart(Box::new(start)), Record::Pause(pause)],
                true,
            )
            .await
            .unwrap();
        saved["admission"].take()
    }

    async fn check_replay(&mut self, label: &str, expected: Option<&Value>) {
        let before = self.session.next_seq();
        let asks = self.routing.asked().len();
        if expected.is_some() {
            self.routing.answer(spend_refusal(21));
        }
        let end = self.recheck(None).await.result.unwrap();
        assert_eq!(end.paused, Some(PauseReason::SpendLimit), "{label}");
        let asked = self.routing.asked();
        // The stand-in records only `route.account_for`, with the entire body of `params`.
        match expected {
            Some(params) => assert_eq!(&asked[asks..], &[(None, params.clone())], "{label}"),
            None => assert_eq!(asked.len(), asks, "{label}: no request to Routing"),
        }
        assert_eq!(self.session.next_seq(), before, "{label}: no new records");
        assert!(self.owner.verdicts.lock().unwrap().is_empty(), "{label}");
        assert!(self.http.requests.lock().unwrap().is_empty(), "{label}");
    }
}

#[tokio::test]
async fn marked_replay_keeps_the_replacement_request_across_a_seal_and_reopen() {
    if !run_catalog_drift_child(
        "saved_admission::marked::marked_replay_keeps_the_replacement_request_across_a_seal_and_reopen",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let mut rig = Rig::start("marked-replay-seal").await;
    let saved = rig.save_marked_replacement().await;
    rig.check_replay("open log", Some(&saved["params"])).await;
    rig.session.seal(None, NOW).await.unwrap();
    assert!(!rig
        .session
        .open_log_records()
        .await
        .unwrap()
        .iter()
        .any(|(_, record)| matches!(record, Record::Pause(_))));
    let backend = *rig.session.backend();
    let old = std::mem::replace(&mut rig.session, store_session().await);
    old.close().await.unwrap();
    rig.session = Rig::reopened(backend).await;
    rig.restart_executor().await;
    rig.check_replay("sealed pause after reopen", Some(&saved["params"]))
        .await;
    rig.close().await;
}

fn alternate_pause(pause: &Pause, envelope: &Value, id: &str) -> Pause {
    let mut pause = pause.clone();
    pause.spend_limit.as_mut().unwrap().request_id = id.into();
    let mut envelope = envelope.clone();
    envelope["params"]["admission_id"] = json!(id);
    pause.routing_admission = Some(evidence(&envelope));
    pause
}

#[tokio::test]
async fn marked_replay_does_not_reconstruct_or_use_an_older_pause() {
    if !run_catalog_drift_child(
        "saved_admission::marked::marked_replay_does_not_reconstruct_or_use_an_older_pause",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let mut rig = Rig::start("marked-replay-evidence").await;
    let saved = rig.save_marked_replacement().await;
    let (seq, pause) = rig.latest_pause().await;
    let id = saved["params"]["admission_id"].as_str().unwrap();
    let retired = second_admission_id(&rig.run_id, 1);
    let foreign = format!("{}-run-b", "a".repeat(112));
    assert_ne!(rig.run_id, foreign);
    assert_eq!(id, second_admission_id(&foreign, 2));
    let mut changed_evidence = pause.clone();
    changed_evidence.routing_admission =
        alternate_pause(&pause, &saved, &retired).routing_admission;
    let mut only_queued = saved.clone();
    only_queued["params"]["service_tier"] = json!("priority");
    for (label, replacement) in [
        ("no pause", None),
        (
            "no spending boundary",
            Some(Pause {
                spend_limit: None,
                unsettled: None,
                routing_admission: None,
                ..pause.clone()
            }),
        ),
        (
            "no saved request",
            Some(Pause {
                routing_admission: None,
                ..pause.clone()
            }),
        ),
        (
            "bare request id",
            Some(alternate_pause(&pause, &saved, &rig.run_id)),
        ),
        (
            "retired request id",
            Some(alternate_pause(&pause, &saved, &retired)),
        ),
        ("mismatched evidence id", Some(changed_evidence)),
        (
            "same shortened id from another run",
            Some(Pause {
                run_id: foreign,
                ..pause.clone()
            }),
        ),
        (
            "queued-only service tier",
            Some(Pause {
                routing_admission: Some(evidence(&only_queued)),
                ..pause.clone()
            }),
        ),
    ] {
        rig.pause_reply = Some(PauseReply::Newest(
            replacement.map(|pause| (seq + 1, pause)),
        ));
        rig.check_replay(label, None).await;
    }
    rig.pause_reply = None;
    rig.check_replay("the original pause still works", Some(&saved["params"]))
        .await;

    let original = rig
        .session
        .operations
        .run
        .as_ref()
        .unwrap()
        .start
        .clone()
        .unwrap();
    for granted in [false, true] {
        let run = rig.session.operations.run.as_mut().unwrap();
        let start = run.start.as_mut().unwrap();
        start.run_choices.as_mut().unwrap()["record"]
            .as_object_mut()
            .unwrap()
            .remove("queued_placement_id");
        start.auth_selection = granted.then(|| chosen_auth(id, OPENAI_ALIAS_KEY));
        rig.pause_reply = Some(PauseReply::Open(seq + 1, pause.clone()));
        rig.check_replay(
            if granted {
                "unmarked with a grant"
            } else {
                "unmarked without a grant"
            },
            None,
        )
        .await;
    }
    let mut invalid = original;
    invalid.run_choices.as_mut().unwrap()["record"]["queued_placement_id"] = Value::Null;
    rig.session.operations.run.as_mut().unwrap().start = Some(invalid);
    rig.pause_reply = None;
    rig.check_replay("invalid marker", None).await;
    rig.close().await;
}

fn chosen_auth(id: &str, credential: &str) -> Value {
    json!({
        "credential_id": credential, "auth_method": "apikey",
        "account_decision": {"path": "routed", "admission_id": id},
    })
}

#[tokio::test]
async fn marked_replay_requires_wire_mode_and_a_real_move_for_another_decision() {
    if !run_catalog_drift_child(
        "saved_admission::marked::marked_replay_requires_wire_mode_and_a_real_move_for_another_decision",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let mut rig = Rig::start("marked-replay-move").await;
    let saved = rig.save_marked_replacement().await;
    let (seq, pause) = rig.latest_pause().await;
    let config = broca_session_loop::run::run_config_of_run(
        rig.session.operations.run.as_ref().unwrap(),
        &rig.parts,
    )
    .unwrap();
    for (label, mode) in [
        ("absent wire mode", None),
        ("null wire mode", Some(Value::Null)),
        ("numeric wire mode", Some(json!(7))),
    ] {
        let mut render = config.frozen_render_config.clone();
        let members = render.as_object_mut().unwrap();
        match mode {
            Some(mode) => {
                members.insert("wire_mode".into(), mode);
            }
            None => {
                members.remove("wire_mode");
            }
        }
        rig.session.operations.run.as_mut().unwrap().refrozen_render = Some(json!({
            "renderer_version": config.renderer_version, "render_config": render,
        }));
        rig.check_replay(label, None).await;
    }
    let run = rig.session.operations.run.as_mut().unwrap();
    run.refrozen_render = None;
    let mut changed = saved.clone();
    changed["params"]["decision_id"] = json!("readmission-decision");
    let mut readmission = pause.clone();
    readmission.routing_admission = Some(evidence(&changed));
    rig.pause_reply = Some(PauseReply::Newest(Some((seq + 1, readmission.clone()))));
    rig.check_replay("another decision before approval", None)
        .await;
    rig.session.operations.run.as_mut().unwrap().refrozen_render = Some(json!({
        "renderer_version": config.renderer_version, "render_config": config.frozen_render_config,
    }));
    rig.check_replay("render-only refreeze", None).await;
    rig.session.operations.run.as_mut().unwrap().refrozen_render = None;

    let id = saved["params"]["admission_id"].as_str().unwrap();
    let run_id = rig.run_id.clone();
    let refreeze = |credential| {
        Record::AuthRefrozen(AuthRefrozen {
            replaces: None,
            run_id: run_id.clone(),
            ts_ms: Some(NOW),
            auth_selection: chosen_auth(id, credential),
        })
    };
    rig.session
        .append(
            &[
                refreeze(OPENAI_ALIAS_KEY),
                Record::Resumed(Resumed {
                    run_id: run_id.clone(),
                    resumed_from_seq: seq,
                    messages: 0,
                    model_steps: 0,
                    tool_results: 0,
                    redone: Vec::new(),
                    indeterminate: Vec::new(),
                    terminal_batch: None,
                }),
                Record::Pause(pause.clone()),
            ],
            true,
        )
        .await
        .unwrap();
    rig.pause_reply = Some(PauseReply::Newest(Some((
        rig.session.next_seq(),
        readmission.clone(),
    ))));
    rig.check_replay("the approval recorded an account but did not move", None)
        .await;

    rig.session
        .append(&[refreeze(REMOVED_KEY), Record::Pause(readmission)], true)
        .await
        .unwrap();
    rig.pause_reply = None;
    rig.check_replay("after a move", Some(&changed["params"]))
        .await;
    rig.pause_reply = Some(PauseReply::Newest(Some((
        rig.session.next_seq(),
        alternate_pause(&pause, &changed, &run_id),
    ))));
    rig.check_replay("bare readmission after a move", None)
        .await;
    rig.close().await;
}
