use super::*;
use broca_protocol::RunFinishReason;
use broca_records::record::RunCancelAt;
use broca_session_store::codec::{Raw, Value as _};
use broca_session_store::record::{
    AccountQuestion, AuthRefrozen, PartKind, QueuedAdmission, QueuedSend, Resumed,
    RoutingAdmission, RunEnd, RunStart,
};
use broca_session_store::setup::SetupStore;

#[path = "withdrawal/first_card_stop.rs"]
mod first_card_stop;
#[path = "withdrawal/marked_closeout.rs"]
mod marked_closeout;

fn pending() -> Vec<BudgetReply> {
    vec![
        BudgetReply::answer(Verdict::allow_with_hold("run-hold", RESET + 600_000)),
        BudgetReply::answer(Verdict::Pending {
            limit: limit(21),
            card_id: "approval-card".into(),
        }),
    ]
}

pub(super) async fn withdrawn(fixture: &Fixture) -> SpendLimitPause {
    let budget = &fixture.executor.budget;
    broca_test_support::wait_for(
        "withdrawal of the ended run's spending card",
        budget.withdrawal_seen.notified(),
        || {
            format!(
                "run at withdrawal: {:?}",
                fixture.actor.session.operations().run
            )
        },
    )
    .await;
    let withdrawals = budget.withdrawals.lock().unwrap();
    assert_eq!(withdrawals.len(), 1);
    withdrawals[0].clone()
}

async fn cancel(fixture: &mut Fixture) {
    assert_eq!(
        fixture
            .actor
            .cancel(&RunId(RUN.into()), RunCancelAt::Now)
            .await,
        CancelOutcome::Ack
    );
    // The cancel request is durable but the actor has not served the job's terminal write.
    tokio::task::yield_now().await;
    assert!(fixture
        .executor
        .budget
        .withdrawals
        .lock()
        .unwrap()
        .is_empty());
    fixture.actor.run_current_to_end().await;
    assert_eq!(
        fixture
            .actor
            .session
            .operations()
            .run
            .as_ref()
            .unwrap()
            .finished,
        Some(RunFinishReason::Cancelled)
    );
}

#[tokio::test]
async fn spending_card_withdraws_only_the_newest_budget_request_after_cancel() {
    let root = broca_test_support::scratch_root().join("legacy-card-withdrawal");
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join("late-results.db");
    let store = crate::late_results_store::LateResultsStore::open(&path).unwrap();
    let mut fixture = Fixture::new("withdraw-budget", Lane::Api, pending()).await;
    assert!(fixture.executor.spending_cards().is_none());
    fixture.start().await;
    let (_, pause) = fixture
        .actor
        .session
        .newest_pause(RUN)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        pause.spend_limit.as_ref().unwrap().request_id,
        format!("{RUN}:step-1")
    );
    let mut newer = (*pause).clone();
    // A later refusal may carry a different question; the first card is not the one owed.
    newer.spend_limit.as_mut().unwrap().request_id = "newer-step-request".into();
    fixture
        .actor
        .session
        .append(&[Record::Pause(newer)], true)
        .await
        .unwrap();
    cancel(&mut fixture).await;
    let answer = withdrawn(&fixture).await;
    assert_eq!(answer.request_id, "newer-step-request");
    assert_eq!(answer.question, SpendLimitQuestion::BudgetOwner);
    fixture
        .actor
        .release_finished_budget(&RunId(RUN.into()))
        .await;
    tokio::task::yield_now().await;
    assert_eq!(fixture.executor.budget.withdrawals.lock().unwrap().len(), 1);
    let connection = rusqlite::Connection::open(path).unwrap();
    assert!(!connection
        .query_row(
            "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'spending_withdrawals')",
            [],
            |row| row.get::<_, bool>(0),
        )
        .unwrap());
    drop(connection);
    drop(store);
    broca_test_support::remove_rig_dir(&root);
}

#[tokio::test]
async fn spending_card_withdraws_the_routing_admission_when_ending_the_pause() {
    let mut fixture = Fixture::new("withdraw-admission", Lane::Admission, vec![]).await;
    fixture.start().await;
    fixture.actor.end_paused().await;
    fixture.actor.run_current_to_end().await;
    let answer = withdrawn(&fixture).await;
    assert_eq!(answer.request_id, RUN);
    assert_eq!(answer.question, SpendLimitQuestion::RoutingAdmission);
}

#[tokio::test]
async fn spending_card_withdraws_the_admission_used_for_a_refused_continuation() {
    let admission_id = broca_records::admission_id::second_admission_id(RUN, 2);
    let mut fixture = Fixture::admitted_under(
        &admission_id,
        "withdraw-continuation",
        Lane::Continuation,
        vec![BudgetReply::answer(Verdict::allow())],
    )
    .await;
    fixture.start().await;
    cancel(&mut fixture).await;
    let answer = withdrawn(&fixture).await;
    assert_eq!(answer.request_id, admission_id);
    assert!(matches!(
        answer.question,
        SpendLimitQuestion::RoutingContinuation { .. }
    ));
}

#[tokio::test]
async fn spending_card_is_not_withdrawn_after_the_run_continues() {
    let mut replies = pending();
    replies.push(BudgetReply::answer(Verdict::allow()));
    let mut fixture = Fixture::new("withdraw-continued", Lane::Api, replies).await;
    fixture.start().await;
    fixture.tick(RESET).await;
    assert_eq!(fixture.count_sends(), 1);
    assert_eq!(
        fixture
            .actor
            .session
            .operations()
            .run
            .as_ref()
            .unwrap()
            .finished,
        Some(RunFinishReason::Completed)
    );
    assert!(fixture
        .actor
        .session
        .newest_pause(RUN)
        .await
        .unwrap()
        .is_some());
    tokio::task::yield_now().await;
    assert!(fixture
        .executor
        .budget
        .withdrawals
        .lock()
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn spending_card_withdrawal_does_not_hold_up_an_interrupting_message() {
    let mut replies = pending();
    replies.push(BudgetReply::answer(Verdict::allow()));
    let mut fixture = Fixture::new("withdraw-silent", Lane::Api, replies).await;
    fixture.start().await;
    let (release, gate) = oneshot::channel();
    *fixture.executor.budget.withdrawal_gate.lock().unwrap() = Some(gate);
    let next = fixture
        .begin("replacement", broca_protocol::Delivery::Interrupt)
        .await;
    assert!(matches!(next.await.unwrap(), SendOutcome::Pending { .. }));
    fixture.actor.run_current_to_end().await;
    let answer = withdrawn(&fixture).await;
    assert_eq!(answer.request_id, format!("{RUN}:step-1"));
    fixture.actor.run_current_to_end().await;
    let run = fixture.actor.session.operations().run.as_ref().unwrap();
    assert_eq!(run.run_id, "replacement");
    assert_eq!(run.finished, Some(RunFinishReason::Completed));
    assert_eq!(fixture.count_sends(), 1);
    release
        .send(())
        .expect("the withdrawal is still waiting for its answer");
}

/// Use the actor's recorded start as a template, then install two questions in a session cut
/// before that start. The replacement and the eventual start go through the store writer.
async fn replacement_fixture(name: &str) -> (Fixture, Box<RunStart>, Value, String) {
    let mut fixture = Fixture::new(name, Lane::Admission, vec![]).await;
    fixture.start().await;
    let mut start = fixture
        .actor
        .session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .find_map(|(_, record)| match record {
            Record::RunStart(start) => Some(start),
            _ => None,
        })
        .unwrap();
    audit::cut_at(
        &mut fixture,
        |record| matches!(record, Record::RunStart(_)),
        vec![],
    )
    .await;
    let submission = format!("sub-{RUN}");
    let send = "replacement-send";
    start.submission_id = Some(submission.clone());
    start.send_id = Some(send.into());
    start.principal = Some(json!({"kind":"direct"}));
    start.scope = None;
    start.route_decision_id = None;
    let current = broca_records::admission_id::second_admission_id(RUN, 2);
    let previous = broca_records::admission_id::second_admission_id(RUN, 1);
    let mut saved: Value = serde_json::from_str(include_str!(
        "../../../../broca-session-store/src/record/account_question/account_question.golden.json"
    ))
    .unwrap();
    saved.as_object_mut().unwrap().remove("scope");
    saved["provider"] = json!(start.model.provider_module_id);
    saved["model"] = json!(start.model.model_id);
    let admission = saved["admission"].as_object_mut().unwrap();
    admission.remove("base_wire_model_id");
    let params = admission["params"].as_object_mut().unwrap();
    for member in ["card", "decision_id", "service_tier"] {
        params.remove(member);
    }
    let queued = |id: &str, prior: Option<String>, mut question: Value| {
        question["admission"]["params"]["admission_id"] = json!(id);
        Record::QueuedAdmission(QueuedAdmission {
            submission_id: submission.clone(),
            previous_id: prior,
            question: Box::new(
                AccountQuestion::read(Raw::Len(question.to_string().as_bytes())).unwrap(),
            ),
        })
    };
    fixture
        .actor
        .session
        .append(
            &[
                Record::QueuedSend(QueuedSend {
                    submission_id: submission.clone(),
                    replaces_send_id: None,
                    refuse_spend_limit: None,
                    send_id: Some(send.into()),
                    wait_for_account: Some(true),
                    media: Vec::new(),
                    named_speaker: None,
                    kept_notice: None,
                    message_marks: None,
                    input: Vec::new(),
                    setup: Vec::new(),
                    written_at_ms: None,
                    ts_ms: Some(START),
                    request: None,
                    receipt: None,
                    delivery: None,
                }),
                queued(&previous, None, saved.clone()),
                queued(&current, Some(previous.clone()), saved.clone()),
            ],
            true,
        )
        .await
        .unwrap();
    saved["admission"]["params"]["admission_id"] = json!(current);
    (fixture, start, saved["admission"].take(), current)
}

pub(super) async fn marked_fixture(name: &str) -> (Fixture, String) {
    let (mut fixture, mut start, admission, current) = replacement_fixture(name).await;
    let key = deployment();
    let setup_key = key.setup_key_for(key.new_sessions()).unwrap();
    let (part, _) = SetupStore::new(fixture.backend, &setup_key)
        .put(PartKind::RenderConfig, b"{}")
        .await
        .unwrap();
    assert_eq!(
        fixture
            .parts
            .put(PartKind::RenderConfig, &json!({}))
            .unwrap(),
        part
    );
    start.render_identity = None;
    start
        .setup
        .retain(|part| part.kind != PartKind::RenderConfig);
    start.setup.push(part);
    let choices = start.run_choices.as_mut().unwrap();
    choices["record"] = json!({"queued_placement_id": current});
    if let Some(config) = choices["config"].as_object_mut() {
        config.remove("served_provider");
    }
    fixture
        .actor
        .session
        .append(
            &[
                Record::RunStart(start),
                Record::Pause(Pause {
                    run_id: RUN.into(),
                    reason: broca_protocol::PauseReason::SpendLimit,
                    ts_ms: Some(START),
                    error: None,
                    account_limit: None,
                    spend_limit: Some(Box::new(SpendLimitPause {
                        detail: SpendLimitReached::new(limit(21)),
                        request_id: current.clone(),
                        question: SpendLimitQuestion::RoutingAdmission,
                    })),
                    unsettled: None,
                    routing_admission: Some(Box::new(
                        RoutingAdmission::read(Raw::Len(admission.to_string().as_bytes())).unwrap(),
                    )),
                }),
            ],
            true,
        )
        .await
        .unwrap();
    (fixture, current)
}

#[tokio::test]
async fn spending_marked_admission_cancels_the_replacement_live_and_after_seal() {
    for sealed in [false, true] {
        let (mut fixture, current) = marked_fixture(&format!("withdraw-marked-{sealed}")).await;
        if sealed {
            fixture.actor.session.seal(None, START + 1).await.unwrap();
            fixture = fixture.reopen().await;
        }
        cancel(&mut fixture).await;
        let answer = withdrawn(&fixture).await;
        assert_eq!(answer.request_id, current);
        assert_eq!(answer.question, SpendLimitQuestion::RoutingAdmission);
        assert_eq!(fixture.count_sends(), 0);
        assert!(fixture.executor.budget.requests.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn spending_marked_hold_cleanup_keeps_its_id_beyond_a_later_step_pause() {
    for sealed in [false, true] {
        let (mut fixture, current) = marked_fixture(&format!("marked-step-stop-{sealed}")).await;
        let budget = fixture.executor.budget.clone();
        let (seq, pause) = fixture
            .actor
            .session
            .newest_pause(RUN)
            .await
            .unwrap()
            .unwrap();
        let mut step_pause = (*pause).clone();
        step_pause.routing_admission = None;
        let step_id = format!("{RUN}:step-1");
        let spend = step_pause.spend_limit.as_mut().unwrap();
        spend.request_id.clone_from(&step_id);
        spend.question = SpendLimitQuestion::BudgetOwner;
        let selection = fixture.executor.selection("approved");
        fixture
            .actor
            .session
            .append(
                &[
                    Record::AuthRefrozen(AuthRefrozen {
                        replaces: None,
                        run_id: RUN.into(),
                        ts_ms: Some(START + 1),
                        auth_selection: serde_json::to_value(selection).unwrap(),
                    }),
                    Record::Resumed(Resumed {
                        run_id: RUN.into(),
                        resumed_from_seq: seq,
                        messages: 0,
                        model_steps: 0,
                        tool_results: 0,
                        redone: Vec::new(),
                        indeterminate: Vec::new(),
                        terminal_batch: None,
                    }),
                    Record::Pause(step_pause),
                ],
                true,
            )
            .await
            .unwrap();
        budget
            .release_lookups
            .lock()
            .unwrap()
            .push_back(BudgetReply::answer(Verdict::allow_with_hold(
                "replacement-hold",
                RESET,
            )));
        if sealed {
            fixture.actor.session.seal(None, START + 2).await.unwrap();
            fixture = fixture.reopen().await;
        }
        cancel(&mut fixture).await;
        assert_eq!(fixture.count_sends(), 0);
        let answer = withdrawn(&fixture).await;
        assert_eq!(answer.request_id, step_id);
        assert_eq!(answer.question, SpendLimitQuestion::BudgetOwner);
        let requests = budget.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].request_id, current);
        assert_eq!(requests[0].est_cost_nanos, 0);
        assert_eq!(
            *budget.released.lock().unwrap(),
            [(RUN.into(), "replacement-hold".into())]
        );
    }
}

#[tokio::test]
async fn spending_premodel_terminal_recovers_only_a_granted_hold() {
    for reason in [RunFinishReason::Error, RunFinishReason::Cancelled] {
        for granted in [false, true] {
            let (mut fixture, mut start, _, current) =
                replacement_fixture(&format!("premodel-{reason:?}-{granted}")).await;
            if granted {
                let mut selection =
                    serde_json::to_value(fixture.executor.selection("approved")).unwrap();
                selection["account_decision"] = json!({
                    "path": "routed", "admission_id": current, "decision_id": "fixture-decision",
                });
                start.auth_selection = Some(selection);
            }
            fixture
                .actor
                .session
                .append(
                    &[
                        Record::RunStart(start),
                        Record::RunEnd(RunEnd {
                            run_id: RUN.into(),
                            reason,
                            usage: None,
                            ts_ms: Some(START),
                            retries_used: 0,
                            interrupt_reason: None,
                            error: None,
                        }),
                    ],
                    true,
                )
                .await
                .unwrap();
            for cold in [false, true] {
                if cold {
                    fixture = fixture.reopen().await;
                }
                let budget = &fixture.executor.budget;
                budget.requests.lock().unwrap().clear();
                budget.released.lock().unwrap().clear();
                if granted {
                    budget
                        .release_lookups
                        .lock()
                        .unwrap()
                        .push_back(BudgetReply::answer(Verdict::allow_with_hold(
                            "granted-hold",
                            RESET,
                        )));
                }
                fixture
                    .actor
                    .release_finished_budget(&RunId(RUN.into()))
                    .await;
                assert_eq!(fixture.count_sends(), 0);
                let requests = budget.requests.lock().unwrap();
                let releases = budget.released.lock().unwrap();
                if granted {
                    assert_eq!(requests.len(), 1);
                    assert_eq!(requests[0].request_id, current);
                    assert_eq!(requests[0].est_cost_nanos, 0);
                    assert_eq!(*releases, [(RUN.into(), "granted-hold".into())]);
                } else {
                    assert!(requests.is_empty());
                    assert!(releases.is_empty());
                }
            }
        }
    }
}
