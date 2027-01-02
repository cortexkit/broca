const PAID_ADMISSION: &str =
    include_str!("../tests/samples/route-paid-credits-v1/03-admission-no-limit.reply.json");
const PLAN_ADMISSION: &str =
    include_str!("../tests/samples/route-paid-credits-v1/04-run-on-plan.reply.json");
const PAID_OFFER: &str = include_str!("../tests/samples/route-paid-credits-v1/08-offer.reply.json");
#[cfg(feature = "test-clock")]
const REPLAYED_OFFER: &str =
    include_str!("../tests/samples/route-paid-credits-v1/09-resumed-after-offer.reply.json");

fn credit_admission(fixture: &str, run: &str, account: &str, credential: &str) -> Value {
    let mut reply: Value = serde_json::from_str(fixture).unwrap();
    let result = &mut reply["result"];
    result["admission"]["id"] = json!(run);
    result["account"]["provider"] = json!("openai");
    result["account"]["account_id"] = json!(account);
    result["account"]["credential_id"] = json!(credential);
    reply
}

fn credit_offer(account: &str, credential: &str) -> Value {
    let mut reply: Value = serde_json::from_str(PAID_OFFER).unwrap();
    reply["result"]["account"] = json!(account);
    reply["result"]["credential_id"] = json!(credential);
    reply["result"].clone()
}

fn frozen_credit_selection(session: &StoreSession) -> broca_core::AuthSelection {
    let run = session.operations().run.as_ref().unwrap();
    let auth = run
        .refrozen_auth
        .as_ref()
        .or_else(|| run.start.as_ref()?.auth_selection.as_ref());
    serde_json::from_value(auth.unwrap().clone()).unwrap()
}

async fn cut_at_send(rig: &SignedOutRig, account: &str) -> StoreSession {
    let durable = rig
        .request_cuts
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .1
        .remove(account)
        .unwrap();
    let durable = Box::leak(Box::new(durable));
    rig.reopen(durable).await
}

#[cfg(feature = "test-clock")]
async fn restart_choice_cut(rig: &SignedOutRig, run_id: &str) -> StoreSession {
    let mut session = cut_at_send(rig, B).await;
    session
        .append(
            &[Record::Pause(broca_session_store::record::Pause {
                run_id: run_id.into(),
                reason: PauseReason::Restart,
                ts_ms: None,
                error: None,
                account_limit: None,
                spend_limit: None,
                unsettled: None,
                routing_admission: None,
            })],
            true,
        )
        .await
        .unwrap();
    *rig.request_cuts.lock().unwrap() = Some((session.backend(), Default::default()));
    session
}

#[tokio::test]
#[cfg(feature = "test-clock")]
async fn a_paid_credit_mark_change_refreezes_before_the_resumed_send_without_moving() {
    use broca_module::executor::StoreRunMode;

    let mut unmarked_offer = credit_offer(B, CRED_B);
    unmarked_offer
        .as_object_mut()
        .unwrap()
        .remove("paid_credits");
    let mut rig = SignedOutRig::new(
        "credit-choice-refreeze",
        false,
        None,
        vec![answer(unmarked_offer)],
    )
    .await;
    // Disable the same-account wait so earlier sends cannot change the readmission question.
    Arc::get_mut(&mut rig.executor)
        .unwrap()
        .max_same_account_wait = broca_core::SameAccountWait::Minutes(0);
    std::fs::write(rig.root.join("test-clock"), r#"{"now_ms":1800000000000}"#).unwrap();
    let clock = broca_core::Clock::for_state_root(&rig.root).unwrap();
    let control = || broca_core::run::RunControl {
        clock: Some(clock.clone()),
        ..Default::default()
    };
    rig.script_a(vec![token(A, false), versioned_token(A, 2)]);
    let mut req = drift_request(&rig.root);
    req.run_id = broca_protocol::RunId("credit-choice-run".into());
    req.model = broca_protocol::request::ModelHandle::new("openai", "gpt-5");
    req.input = vec![broca_protocol::Message::new(
        broca_protocol::Role::User,
        vec![broca_protocol::ContentBlock::Text {
            text: "hello".into(),
        }],
    )];
    rig.routing.admissions.lock().unwrap().push_back(answer(
        credit_admission(PAID_ADMISSION, &req.run_id.0, A, CRED_A)["result"].clone(),
    ));
    let (backend, mut session) = rig.session().await;
    *rig.request_cuts.lock().unwrap() = Some((backend, Default::default()));
    let finished = serve_store_run_with_control(
        &rig.executor,
        &mut session,
        &rig.parts,
        req.clone(),
        StoreRunMode::Fresh,
        control(),
        Some(broca_protocol::AuthRequest {
            method: "chatgpt".into(),
            account: None,
            pool: None,
            credential_id: None,
        }),
    )
    .await
    .result
    .unwrap();
    assert_eq!(finished.reason, RunFinishReason::Completed);
    let first_send = frozen_credit_selection(&cut_at_send(&rig, A).await);
    assert_eq!(first_send.credential_id, CRED_A);
    assert_eq!(
        first_send.account_decision.unwrap().paid_credits,
        Some(broca_records::PaidCredits)
    );

    let mut session = restart_choice_cut(&rig, &req.run_id.0).await;
    let offered = frozen_credit_selection(&session);
    assert_eq!(offered.credential_id, CRED_B);
    assert_eq!(
        offered.account_decision.as_ref().unwrap().paid_credits,
        None
    );

    let mut replay = credit_admission(REPLAYED_OFFER, &req.run_id.0, B, CRED_B);
    assert_eq!(
        replay["result"]["reason"]["decision_id"].as_str(),
        offered.account_decision.unwrap().decision_id.as_deref()
    );
    let result = replay["result"].as_object_mut().unwrap();
    result.remove("budget_hold");
    let mark = result.remove("paid_credits").unwrap();
    // The first readmission records the resolver's current diagnostics. Reopen at that send
    // so the only difference on the next readmission is the mark on routing's answer.
    rig.routing
        .admissions
        .lock()
        .unwrap()
        .push_back(answer(replay["result"].clone()));
    let completed = serve_store_run_with_control(
        &rig.executor,
        &mut session,
        &rig.parts,
        req.clone(),
        StoreRunMode::Resume,
        control(),
        None,
    )
    .await
    .result
    .unwrap();
    assert_eq!(completed.reason, RunFinishReason::Completed);
    let mut session = restart_choice_cut(&rig, &req.run_id.0).await;
    let mut expected = frozen_credit_selection(&session);
    let decision = expected.account_decision.as_mut().unwrap();
    assert_eq!(decision.paid_credits, None);
    decision.paid_credits = Some(broca_records::PaidCredits);
    let (pause_seq, _) = records(&session).await.pop().unwrap();
    replay["result"]["paid_credits"] = mark;
    rig.routing
        .admissions
        .lock()
        .unwrap()
        .push_back(answer(replay["result"].clone()));
    let completed = serve_store_run_with_control(
        &rig.executor,
        &mut session,
        &rig.parts,
        req.clone(),
        StoreRunMode::Resume,
        control(),
        None,
    )
    .await
    .result
    .unwrap();
    assert_eq!(completed.reason, RunFinishReason::Completed);

    let durable = cut_at_send(&rig, B).await;
    assert_eq!(frozen_credit_selection(&durable), expected);
    let resumed: Vec<_> = records(&durable)
        .await
        .into_iter()
        .filter(|(seq, _)| *seq > pause_seq)
        .collect();
    assert!(matches!(resumed.as_slice(), [
        (auth_seq, Record::AuthRefrozen(_)), (resume_seq, Record::Resumed(resumed)), ..
    ] if *auth_seq == pause_seq + 1 && *resume_seq == pause_seq + 2 && resumed.resumed_from_seq == pause_seq));

    let log = records(&session).await;
    let segments = |log| {
        let inputs = broca_session_loop::billing::billing_records(
            log,
            &req.run_id.0,
            &req.session,
            &rig.parts,
        )
        .unwrap();
        broca_core::billing::compute_segments_for_run(&inputs, &req.run_id, "fixture-source")
    };
    let segments_at_pause = log.partition_point(|(seq, _)| *seq <= pause_seq);
    let before = segments(&log[..segments_at_pause]);
    let after = segments(&log);
    assert_eq!(after.len(), before.len() + 1);
    assert!(before
        .iter()
        .zip(&after)
        .all(|(before, after)| before.fact_id == after.fact_id));

    wait_for_choice_routing_finishes(&rig, 3).await;
    let asks = rig.routing.requests.lock().unwrap();
    let account_for: Vec<_> = asks
        .iter()
        .map(|(_, request)| request)
        .filter(|request| request["method"] == "route.account_for")
        .collect();
    assert_eq!(
        account_for
            .iter()
            .map(|ask| ask["params"]["mode"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["admit", "continue", "admit", "admit"]
    );
    assert_eq!(
        account_for[2], account_for[3],
        "the resent question is unchanged"
    );
    let used = asks
        .iter()
        .filter(|(_, request)| {
            request["method"] == "route.account_observe"
                && request["params"]["kind"] == "admission_started"
                && request["params"]["served_account_id"] == B
        })
        .count();
    assert_eq!(used, 1, "only the original offer was reported as used");
    for (_, request) in asks.iter() {
        assert_no_credit_members(request);
    }
    let bodies = rig.sent_bodies.lock().unwrap();
    assert_eq!(bodies[bodies.len() - 2], bodies[bodies.len() - 1]);
}

async fn wait_for_choice_routing_finishes(rig: &SignedOutRig, finished: usize) {
    broca_test_support::wait_until("routing receives terminal observations", || async {
        let observed = rig
            .routing
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, request)| {
                request["method"] == "route.account_observe"
                    && request["params"]["kind"] == "run_finished"
            })
            .count();
        (observed >= finished)
            .then_some(())
            .ok_or_else(|| format!("{observed} terminal observations, want {finished}"))
    })
    .await;
}

#[track_caller]
fn assert_no_credit_members(value: &Value) {
    match value {
        Value::Object(object) => {
            for key in ["paid_credits", "provider_paid_credits"] {
                assert!(!object.contains_key(key), "private {key} in {value}");
            }
            for field in object.values() {
                assert_no_credit_members(field);
            }
        }
        Value::Array(values) => values.iter().for_each(assert_no_credit_members),
        _ => {}
    }
}

#[tokio::test]
async fn a_marked_run_keeps_credit_members_out_of_routing_model_and_read_payloads() {
    use broca_module::{serve::SessionReadRequest, store_read, store_status};

    let run_id = "internal-credits-run";
    let rig = SignedOutRig::new("internal-credits", false, None, vec![]).await;
    rig.status_a.store(200, Ordering::SeqCst);
    rig.routing.admissions.lock().unwrap().push_back(answer(
        credit_admission(PAID_ADMISSION, run_id, A, CRED_A)["result"].clone(),
    ));
    let (backend, session) = rig.session().await;
    let (commands, task) = rig.actor(session);
    send_signed_out_named(&commands, false, run_id).await;
    actor_idle(&commands).await;
    wait_for_choice_routing_finishes(&rig, 1).await;
    drop(commands);
    drop(task.await.unwrap());

    let session = rig.reopen(backend).await;
    assert_eq!(
        frozen_credit_selection(&session)
            .account_decision
            .unwrap()
            .paid_credits,
        Some(broca_records::PaidCredits)
    );

    let mut read =
        SessionReadRequest::new(BindIdentity::new(&rig.root, "test", "session"), None, None);
    read.include_tools = true;
    read.include_display_facts = true;
    read.include_rich_ui = true;
    read.include_reply_method = true;
    let page = store_read::serve_view(&session, &rig.parts, &read)
        .await
        .unwrap();
    let page = serde_json::to_value(page).unwrap();
    assert!(!page["messages"].as_array().unwrap().is_empty());
    assert_no_credit_members(&page);

    let status = store_status::Reader {
        labels: Default::default(),
        parts: &rig.parts,
        live: false,
        settled: None,
        session_name: "session",
        live_step: None,
    }
    .run_status_reply(&session, &broca_protocol::RunId(run_id.into()))
    .await
    .unwrap();
    let status = serde_json::to_value(status).unwrap();
    assert_eq!(status["auth_selection"], CRED_A);
    assert_no_credit_members(&status);

    let requests = rig.routing.requests.lock().unwrap();
    assert!(requests
        .iter()
        .any(|(_, request)| request["method"] == "route.account_for"
            && request["params"]["mode"] == "admit"));
    for kind in ["admission_started", "attempt", "run_finished"] {
        assert!(requests
            .iter()
            .any(|(_, request)| request["method"] == "route.account_observe"
                && request["params"]["kind"] == kind));
    }
    for (_, request) in requests.iter() {
        assert_no_credit_members(request);
    }
    let bodies = rig.sent_bodies.lock().unwrap();
    let [body] = bodies.as_slice() else {
        panic!("expected one provider request, got {}", bodies.len());
    };
    let body: Value = serde_json::from_slice(body).unwrap();
    assert_no_credit_members(&body);
}

#[tokio::test]
async fn an_unused_paid_offer_does_not_change_the_frozen_choice() {
    let rig = SignedOutRig::new(
        "ignore-paid-offer",
        true,
        None,
        vec![answer(credit_offer(A, CRED_A))],
    )
    .await;
    let (_, session) = rig.session().await;
    let (commands, task) = rig.actor(session);
    send_signed_out(&commands).await;
    actor_idle(&commands).await;
    drop(commands);
    let session = task.await.unwrap();
    assert_signed_out_question(&rig.routing, 1);
    assert!(rig.sent.lock().unwrap().is_empty());
    let run = session.operations().run.as_ref().unwrap();
    assert_eq!(run.paused, Some(PauseReason::AuthRequired));
    assert!(run.refrozen_auth.is_none());
    assert_eq!(
        frozen_credit_selection(&session)
            .account_decision
            .unwrap()
            .paid_credits,
        None
    );
}

#[tokio::test]
async fn a_marked_account_limit_pause_keeps_its_choice_when_the_same_login_resumes() {
    let rig = SignedOutRig::new("marked-account-limit", false, None, vec![]).await;
    let (backend, session) = rig.session().await;
    let (commands, task) = rig.actor(session);
    rig.status_a.store(200, Ordering::SeqCst);
    send_signed_out_named(&commands, false, "cache-seed").await;
    actor_idle(&commands).await;
    rig.status_a.store(429, Ordering::SeqCst);
    rig.reset_after_s.store(3, Ordering::SeqCst);
    rig.routing.admissions.lock().unwrap().push_back(answer(
        credit_admission(PAID_ADMISSION, "signed-out-run", A, CRED_A)["result"].clone(),
    ));
    send_signed_out(&commands).await;
    actor_idle(&commands).await;
    drop(commands);
    let session = task.await.unwrap();
    assert_eq!(
        session.operations().run.as_ref().unwrap().paused,
        Some(PauseReason::AccountLimit)
    );
    let frozen = frozen_credit_selection(&session);
    assert_eq!(
        frozen.account_decision.as_ref().unwrap().paid_credits,
        Some(broca_records::PaidCredits)
    );
    let mut unmarked = frozen.clone();
    unmarked.account_decision.as_mut().unwrap().paid_credits = None;
    assert!(broca_core::account_limit_pause::same_selection(
        &unmarked,
        Some(&frozen)
    ));
    drop(session);

    rig.status_a.store(200, Ordering::SeqCst);
    rig.routing.admissions.lock().unwrap().push_back(answer(
        credit_admission(PLAN_ADMISSION, "different-login", B, CRED_B)["result"].clone(),
    ));
    *rig.request_cuts.lock().unwrap() = Some((backend, Default::default()));
    let (commands, task) = rig.actor(rig.reopen(backend).await);
    wait_for_choice_routing_finishes(&rig, 2).await;
    actor_idle(&commands).await;
    assert_eq!(
        rig.routing.admissions.lock().unwrap().len(),
        1,
        "the quota wake does not reask"
    );
    let durable = cut_at_send(&rig, A).await;
    assert_eq!(frozen_credit_selection(&durable), frozen);
    assert!(durable
        .operations()
        .run
        .as_ref()
        .unwrap()
        .refrozen_auth
        .is_none());
    // With no refreeze, the resume record need not sync before the send. The completed
    // step has now synced it, while the send-time snapshot already retained the choice.
    let completed = rig.reopen(Box::leak(Box::new(backend.power_loss()))).await;
    assert!(records(&completed)
        .await
        .iter()
        .any(|(_, record)| matches!(record,
        Record::Resumed(resumed) if resumed.run_id == "signed-out-run")));
    assert!(rig.routing.questions().is_empty());

    send_signed_out_named(&commands, false, "different-login").await;
    actor_idle(&commands).await;
    drop(commands);
    let session = task.await.unwrap();
    let new_choice = frozen_credit_selection(&session);
    assert_eq!(new_choice.credential_id, CRED_B);
    assert_eq!(new_choice.account_decision.unwrap().paid_credits, None);
    assert_eq!(*rig.sent.lock().unwrap(), [A, A, A, B]);
}
