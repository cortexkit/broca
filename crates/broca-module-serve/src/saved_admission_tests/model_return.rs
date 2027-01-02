use super::*;
use broca_session_store::record::{ModelChange, ModelChangePhase, ModelReturnWait, RunSettings};

fn set_clock(rig: &Rig, at_ms: u64) {
    std::fs::write(
        rig.root.join("test-clock"),
        json!({"now_ms":at_ms}).to_string(),
    )
    .unwrap();
    if let Some(clock) = &rig.clock {
        clock.refresh().unwrap();
    }
}

/// Stop the fixture at the stored refusal. The live executor must then ask
/// for the old model's new admission, write each pause, and send its request.
async fn save_trial_refusal(rig: &mut Rig) -> (String, Value) {
    let a = rig
        .session
        .operations
        .run
        .as_ref()
        .unwrap()
        .start
        .as_ref()
        .unwrap()
        .clone();
    assert!(a.model_follow.is_some());
    let params = rig.routing.asked()[0].1.clone();
    let trial_id = broca_records::admission_id::second_admission_id(RUN, 1);
    let return_id = broca_records::admission_id::second_admission_id(RUN, 2);
    let return_question = model_asked::question(params.clone(), MODEL, &return_id);
    let checked = return_question
        .validated(&format!("sub-{RUN}"), true)
        .unwrap();
    let exact = checked.admission.params_json();
    let asked = ModelChange {
        run_id: RUN.into(),
        generation: 1,
        phase: ModelChangePhase::Asked,
        step_id: 1,
        attempt: 0,
        at_ms: NOW - 1000,
        question: Some(Box::new(model_asked::question(
            params,
            "trial-model",
            &trial_id,
        ))),
        settings: None,
        causes: Vec::new(),
    };
    let sending = ModelChange {
        phase: ModelChangePhase::Sending,
        question: None,
        settings: Some(Box::new(RunSettings {
            model: broca_protocol::ModelHandle::new(OPENAI_ALIAS, "trial-model"),
            setup: a.setup,
            renderer_version: a.renderer_version,
            render_identity: a.render_identity,
            context_limit: a.context_limit,
            service_tier: a.service_tier,
            auth_selection: None,
            refusal_schedule: a.refusal_schedule,
            choices: None,
            admission_id: Some(trial_id),
            render_key: broca_session_loop::parts::render_key(
                &rig.run_config().await.frozen_render_config,
            )
            .unwrap(),
        })),
        ..asked.clone()
    };
    let failed = ModelChange {
        phase: ModelChangePhase::Failed,
        question: Some(Box::new(return_question)),
        causes: vec![
            json!({"module":"broca","group":"account","code":"account_limit_exhausted","values":{}}),
        ],
        ..asked.clone()
    };
    rig.session
        .append(
            &[asked, sending, failed].map(|change| Record::ModelChange(Box::new(change))),
            true,
        )
        .await
        .unwrap();
    (return_id, exact)
}

#[tokio::test]
async fn mid_run_model_a_live_return_keeps_one_question_through_two_wakes() {
    if !run_catalog_drift_child(
        "saved_admission::model_return::mid_run_model_a_live_return_keeps_one_question_through_two_wakes",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    for (encrypted, label) in [
        (false, "model-return-plain"),
        (true, "model-return-encrypted"),
    ] {
        let mut rig = Rig::start(label).await;
        if !encrypted {
            rig.session = store_session_with_encryption(false).await;
        }
        let first = NOW - 240_000;
        set_clock(&rig, first);
        rig.clock = Some(broca_core::Clock::for_state_root(&rig.root).unwrap());
        rig.follows_model = true;
        rig.refused_fresh(None).await;
        let (id, exact) = save_trial_refusal(&mut rig).await;
        rig.routing.model_admissions.store(true, SeqCst);

        let mut at = first;
        for delay in [60_000, 120_000] {
            set_clock(&rig, at);
            rig.routing.answer(Ok(Err(
                br#"{"code":"no_eligible_account","message":"The pool is full."}"#.to_vec(),
            )));
            let end = rig
                .run(StoreRunMode::Resume, None, Stop::Never, false)
                .await;
            let finished = end
                .result
                .expect("the live executor parks a returning placement");
            assert_eq!(finished.paused, Some(PauseReason::AccountLimit));
            assert!(finished.usage.is_none());
            let (_, pause) = rig.latest_pause().await;
            let error = pause.error.as_ref().unwrap().parse();
            let wait = ModelReturnWait::from_pause(&pause, &error).unwrap();
            assert_eq!(wait.admission_id, id);
            assert_eq!(wait.wake_ms, at + delay);
            assert_eq!(wait.fallback_ms, Some(delay));
            assert!(rig.http.requests.lock().unwrap().is_empty());
            at = wait.wake_ms;
        }
        set_clock(&rig, at);
        let mut answer = approval(OPENAI_ALIAS_KEY, "ultrafast", None);
        answer["admission"]["id"] = json!(id);
        rig.routing.answer(reply(answer));
        let end = rig
            .run(StoreRunMode::Resume, None, Stop::Never, false)
            .await;
        let finished = end
            .result
            .expect("the second wake can admit the returning model");
        assert_eq!(
            finished.reason,
            broca_protocol::RunFinishReason::Completed,
            "{finished:?}; {:?}",
            rig.public
        );
        assert!(finished.paused.is_none());
        {
            let requests = rig.http.requests.lock().unwrap();
            assert_eq!(
                requests.len(),
                1,
                "A sends only after its new admission is granted"
            );
            assert_eq!(body(&requests[0])["model"], MODEL);
        }

        let requests = rig.routing.requests.lock().unwrap().clone();
        let returns: Vec<_> = requests
            .iter()
            .enumerate()
            .filter(|(_, bytes)| {
                let value: Value = serde_json::from_slice(bytes).unwrap();
                value["method"] == "route.account_for" && value["params"]["admission_id"] == id
            })
            .collect();
        assert_eq!(returns.len(), 3);
        let first_question = returns[0].1;
        let saved: Value = serde_json::from_slice(first_question).unwrap();
        assert_eq!(saved["params"], exact);
        assert!(returns.iter().all(|(_, bytes)| *bytes == first_question));
        let mut previous = 0;
        for (index, _) in returns {
            assert!(
                requests[previous..index].iter().any(|bytes| {
                    let value: Value = serde_json::from_slice(bytes).unwrap();
                    value["method"] == "route.account_observe"
                        && value["params"]["admission_id"]
                            == broca_records::admission_id::second_admission_id(RUN, 1)
                }),
                "B's placement finish was sent before A's question at each wake"
            );
            previous = index + 1;
        }
        let records = rig.records().await;
        assert!(records.windows(2).any(|pair| matches!(
            (&pair[0].1, &pair[1].1),
            (Record::AuthRefrozen(auth), Record::Resumed(_)) if
                auth.auth_selection.pointer("/account_decision/admission_id").and_then(Value::as_str) == Some(id.as_str())
        )), "the return is approved as part of the durable resume");
        assert_eq!(records.iter().filter(|(_, record)| matches!(record, Record::ModelChange(change) if change.phase == ModelChangePhase::Failed)).count(), 1);
        drop(records);
        rig.close().await;
    }
}

#[tokio::test]
async fn mid_run_model_stop_during_return_gives_back_the_asked_admission() {
    if !run_catalog_drift_child(
        "saved_admission::model_return::mid_run_model_stop_during_return_gives_back_the_asked_admission",
    ) { return; }
    let _catalog = install_queued_ultrafast_catalog();
    for encrypted in [false, true] {
        let mut rig = Rig::start("model-return-stop").await;
        rig.session = store_session_with_encryption(encrypted).await;
        rig.follows_model = true;
        rig.refused_fresh(None).await;
        let (id, _) = save_trial_refusal(&mut rig).await;
        rig.routing.model_admissions.store(true, SeqCst);
        rig.routing.ack_model_release.store(true, SeqCst);
        let mut answer = approval(OPENAI_ALIAS_KEY, "ultrafast", None);
        answer["admission"]["id"] = json!(id);
        rig.routing.answer(reply(answer));

        let stopped = rig
            .run(StoreRunMode::Resume, None, Stop::WhenRoutingAnswers, false)
            .await
            .result
            .unwrap();
        assert_eq!(stopped.reason, broca_protocol::RunFinishReason::Cancelled);
        assert!(stopped.paused.is_none());
        assert!(rig.http.requests.lock().unwrap().is_empty());
        let requests: Vec<Value> = rig
            .routing
            .requests
            .lock()
            .unwrap()
            .iter()
            .map(|bytes| serde_json::from_slice(bytes).unwrap())
            .collect();
        let asked = requests
            .iter()
            .position(|request| {
                request["method"] == "route.account_for" && request["params"]["admission_id"] == id
            })
            .unwrap();
        assert!(requests[asked + 1..]
            .iter()
            .any(|request| request["method"] == "route.account_release"
                && request["params"]["admission_id"] == id));
        broca_test_support::wait_until(
            "release of the returning admission's unused hold",
            || async {
                let releases = rig.owner.released.lock().unwrap();
                releases
                    .iter()
                    .any(|hold| hold == HOLD)
                    .then_some(())
                    .ok_or_else(|| format!("released {releases:?}"))
            },
        )
        .await;
        let records = rig.records().await;
        assert!(!records.iter().any(|(_, record)| matches!(record,
            Record::AuthRefrozen(auth) if auth.auth_selection.pointer("/account_decision/admission_id").and_then(Value::as_str) == Some(id.as_str())
        )));
        rig.close().await;
    }
}

#[tokio::test]
async fn mid_run_model_a_cut_before_the_return_approval_replays_without_sending() {
    if !run_catalog_drift_child(
        "saved_admission::model_return::mid_run_model_a_cut_before_the_return_approval_replays_without_sending",
    ) { return; }
    let _catalog = install_queued_ultrafast_catalog();
    for encrypted in [false, true] {
        let mut rig = Rig::start("model-return-cut").await;
        rig.session = store_session_with_encryption(encrypted).await;
        let first = NOW - 240_000;
        set_clock(&rig, first);
        rig.clock = Some(broca_core::Clock::for_state_root(&rig.root).unwrap());
        rig.follows_model = true;
        rig.refused_fresh(None).await;
        let (id, _) = save_trial_refusal(&mut rig).await;
        rig.routing.model_admissions.store(true, SeqCst);
        rig.routing.answer(Err("the router is away".into()));
        let parked = rig
            .run(StoreRunMode::Resume, None, Stop::Never, false)
            .await
            .result
            .unwrap();
        assert_eq!(parked.paused, Some(PauseReason::AccountLimit));
        set_clock(&rig, first + 60_000);

        let mut answer = approval(OPENAI_ALIAS_KEY, "ultrafast", None);
        answer["admission"]["id"] = json!(id);
        rig.routing.answer(reply(answer.clone()));
        let cut = rig.run(StoreRunMode::Resume, None, Stop::Never, true).await;
        assert!(
            cut.result.is_err(),
            "approval cannot survive a refused durable resume"
        );
        assert!(rig.http.requests.lock().unwrap().is_empty());

        let backend: &'static MemoryBackend = rig.session.backend();
        rig.session = Session::load(
            backend,
            rig.session.address().clone(),
            &rig.session.head().triple,
            &broca_session_store::keys::DeploymentKey::new(1, &[7; 32]),
        )
        .await
        .unwrap();
        rig.routing.answer(reply(answer));
        let resumed = rig
            .run(StoreRunMode::Resume, None, Stop::Never, false)
            .await
            .result
            .unwrap();
        assert_eq!(resumed.reason, broca_protocol::RunFinishReason::Completed);
        assert_eq!(rig.http.requests.lock().unwrap().len(), 1);
        let asks: Vec<_> = rig
            .routing
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|bytes| {
                let value: Value = serde_json::from_slice(bytes).unwrap();
                value["method"] == "route.account_for" && value["params"]["admission_id"] == id
            })
            .cloned()
            .collect();
        assert_eq!(asks.len(), 3);
        assert!(asks.iter().all(|body| body == &asks[0]));
        rig.close().await;
    }
}
