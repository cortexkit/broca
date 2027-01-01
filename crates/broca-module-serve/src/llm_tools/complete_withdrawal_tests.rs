use super::*;

fn rig_with_sessions(sessions: Arc<FakeSessions>) -> Rig {
    rig(
        FakeSelect::answering(Ok(route("anthropic", "claude-sonnet", Some(metered())))),
        sessions,
    )
}

/// Every recorded end of a queued send that was never delivered, as the session runtime names it.
pub(super) fn undelivered_ends() -> Vec<ServeError> {
    use cortexkit_role_llm_runner::send;
    let ended = |outcome, reason| ServeError::SendEnded {
        submission_id: "sub-ended".into(),
        outcome,
        reason,
        cause: None,
        detail: None,
    };
    vec![
        ended("superseded", None),
        ended("expired", None),
        ended("not_delivered", Some(send::REASON_CATALOG_WITHDRAWN)),
        ended("not_delivered", Some(send::REASON_ROUTING_REFUSED)),
        ended("not_delivered", Some("start_refused")),
        ended("not_delivered", Some("spend_check_unavailable")),
        ended("not_delivered", Some("spend_limit_reached")),
        ended(
            "not_delivered",
            Some(send::REASON_CREDENTIAL_VAULT_UNAVAILABLE),
        ),
        ended("not_delivered", Some(send::REASON_SESSION_MOVED)),
    ]
}

async fn assert_final_unspent(rig: &Rig, call_key: &str) -> Value {
    let first = rig.call(text_call(), Some(call_key)).await.unwrap_err();
    let answer = refusal(&first);
    assert_eq!(answer["code"], "provider_error", "{answer}");
    assert_eq!(answer["detail"]["class"], "transient", "{answer}");
    assert_eq!(answer["detail"]["no_spend"], true, "{answer}");
    assert!(answer["detail"].get("cost_unknown").is_none());

    let row = rig
        .store
        .lookup(STORE_ROLE, &key_of(call_key))
        .unwrap()
        .unwrap();
    assert_eq!(row.spent_nanos, 0);
    assert_eq!(row.outcomes.len(), 1);
    let replay = rig.call(text_call(), Some(call_key)).await.unwrap_err();
    assert_eq!(replay, first);
    assert_eq!(rig.select.asked.lock().unwrap().len(), 1);
    answer
}

#[tokio::test(start_paused = true)]
async fn completion_records_unspent_end_when_send_returns_the_queued_outcome() {
    for end in undelivered_ends() {
        let sessions = Arc::new(FakeSessions::default());
        sessions.refusals.lock().unwrap().push_back(end);
        let rig = rig_with_sessions(sessions.clone());

        assert_final_unspent(&rig, "ended-send").await;
        assert!(sessions.refusals.lock().unwrap().is_empty());
        assert!(sessions.sent().is_empty());
        assert!(sessions.reads.lock().unwrap().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn completion_records_unspent_end_when_status_finds_the_queued_outcome() {
    for end in undelivered_ends() {
        let sessions = Arc::new(FakeSessions {
            queue_retraction: Some(RetractResponse::NotPending),
            status_refusal: Mutex::new(Some(end)),
            ..Default::default()
        });
        let rig = rig_with_sessions(sessions.clone());

        assert_final_unspent(&rig, "ended-status").await;
        assert!(sessions.status_refusal.lock().unwrap().is_none());
        assert_eq!(sessions.sent().len(), 1);
        assert_eq!(sessions.retracted.lock().unwrap().len(), 1);
        assert!(sessions.reads.lock().unwrap().is_empty());
    }
}

/// A repeat whose own send meets a transient refusal still learns from the session's records that
/// the earlier send ended undelivered, and that end is final.
#[tokio::test(start_paused = true)]
async fn completion_records_unspent_end_when_a_refused_repeat_finds_the_queued_outcome() {
    for end in undelivered_ends() {
        let sessions = Arc::new(FakeSessions::default());
        for _ in 0..2 {
            sessions
                .refusals
                .lock()
                .unwrap()
                .push_back(ServeError::HistoryRewriting);
        }
        let rig = rig_with_sessions(sessions.clone());
        rig.call(text_call(), Some("ended-earlier"))
            .await
            .unwrap_err();
        assert!(!rig.complete.recorded(&key_of("ended-earlier")).await);
        *sessions.status_refusal.lock().unwrap() = Some(end);

        assert_final_unspent(&rig, "ended-earlier").await;
        assert!(sessions.refusals.lock().unwrap().is_empty());
        assert!(sessions.sent().is_empty());
    }
}

/// A completion whose queued send ended in a damaged session is answered as one that may have run:
/// for good, with its spend unknown, and as neither unstarted nor still running. Nothing is
/// recorded, and a repeat gets the same answer.
#[tokio::test(start_paused = true)]
async fn completion_of_unknown_delivery_says_so_and_is_not_made_again() {
    let unknown = || ServeError::SendEnded {
        submission_id: "sub-damaged".into(),
        outcome: cortexkit_role_llm_runner::send::states::FINISHED,
        reason: None,
        cause: None,
        detail: None,
    };
    let sessions = Arc::new(FakeSessions::default());
    sessions
        .refusals
        .lock()
        .unwrap()
        .extend([unknown(), unknown()]);
    let rig = rig_with_sessions(sessions.clone());
    let first = rig.call(text_call(), Some("damaged")).await.unwrap_err();
    let answer = refusal(&first);
    assert_eq!(answer["detail"]["class"], "permanent", "{answer}");
    assert_eq!(answer["detail"]["cost_unknown"], true, "{answer}");
    assert!(answer["detail"].get("no_spend").is_none(), "{answer}");
    let message = answer["message"].as_str().unwrap();
    assert!(message.contains("can't tell whether it ran"), "{answer}");
    let row = rig.store.lookup(STORE_ROLE, &key_of("damaged")).unwrap();
    assert!(row.unwrap().outcomes.is_empty());

    let repeat = rig.call(text_call(), Some("damaged")).await.unwrap_err();
    assert_eq!(repeat, first);
    assert!(sessions.sent().is_empty());
}

#[tokio::test(start_paused = true)]
async fn completion_reports_replaced_chat_outcome_unknown_without_recording_no_spend() {
    for from_status in [false, true] {
        let error = ServeError::ReplacedChatOutcomeUnknown;
        let sessions = Arc::new(if from_status {
            FakeSessions {
                queue_retraction: Some(RetractResponse::NotPending),
                status_refusal: Mutex::new(Some(error)),
                ..Default::default()
            }
        } else {
            let sessions = FakeSessions::default();
            sessions.refuse_next(error);
            sessions
        });
        let rig = rig_with_sessions(sessions.clone());
        let err = rig.call(text_call(), Some("displaced")).await.unwrap_err();
        let answer = refusal(&err);

        assert_eq!(answer["detail"]["class"], "permanent", "{answer}");
        assert_eq!(answer["detail"]["cost_unknown"], true, "{answer}");
        assert!(answer["detail"].get("no_spend").is_none(), "{answer}");
        assert_eq!(
            answer["message"],
            "This chat was replaced. The message may already have run."
        );
        let row = rig
            .store
            .lookup(STORE_ROLE, &key_of("displaced"))
            .unwrap()
            .unwrap();
        assert!(row.outcomes.is_empty());
        assert_eq!(sessions.sent().len(), usize::from(from_status));
        assert!(sessions.reads.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn completion_on_a_replaced_chat_leaves_delivery_and_spend_unknown() {
    let call_key = "replaced-completion";
    let key = key_of(call_key);
    let now = 1_000_000;
    let session = session_of(&key, now, 0);
    let rig = crate::serve::ReplacedChatRig::new(&session, SEND_ID, &principal()).await;
    let store = Arc::new(SystemOneStore::open_in_memory().unwrap());
    let complete = Arc::new(
        Complete::new(
            store.clone(),
            "test-owner",
            FakeSelect::answering(Ok(route("anthropic", "claude-sonnet", Some(metered())))),
            rig.registry.clone(),
            "broca",
        )
        .with_clock(Arc::new(move || now)),
    );

    // Even a completion key the billing store has just admitted can name a send from a
    // replaced chat. A repeat must neither replay a zero-spend result nor start a new run.
    for _ in 0..2 {
        let err = complete
            .answer(
                Some(&principal()),
                &flow_scope(),
                &arguments(text_call()),
                Some(call_key),
                &Allow,
                None,
            )
            .await
            .unwrap_err();
        let answer = refusal(&err);
        assert_eq!(answer["detail"]["class"], "permanent", "{answer}");
        assert_eq!(answer["detail"]["cost_unknown"], true, "{answer}");
        assert!(answer["detail"].get("no_spend").is_none(), "{answer}");
        assert_eq!(
            answer["message"],
            "This chat was replaced. The message may already have run."
        );
        let row = store.lookup(STORE_ROLE, &key).unwrap().unwrap();
        assert!(row.outcomes.is_empty());
    }
    drop(complete);
    rig.close().await;
}

#[tokio::test(start_paused = true)]
async fn completion_run_ending_without_a_model_list_is_not_billed() {
    let error = broca_module::serve::admission_refusal::no_catalog_error();
    let sessions = FakeSessions::ending(vec![json!({"state": "error", "error": error})]);
    let rig = rig_with_sessions(sessions.clone());

    let answer = assert_final_unspent(&rig, "no-model-list").await;
    assert_eq!(answer["message"], error.message);
    assert_eq!(sessions.sent().len(), 1);
}

/// broca takes a queued call back when only a restart kept it from starting, also when it learns of
/// the withdrawal only from the session's records. That is not the key's answer: a repeat of the
/// key makes the call in its next session, and that run's answer is the key's.
#[tokio::test(start_paused = true)]
async fn completion_withdrawn_for_a_restart_runs_when_its_key_is_repeated() {
    for retraction in [RetractResponse::Retracted, RetractResponse::NotPending] {
        let recorded =
            (retraction == RetractResponse::NotPending).then(|| ServeError::SendRetracted {
                submission_id: "sub-ended".into(),
            });
        let sessions = Arc::new(FakeSessions {
            ends: Mutex::new(vec![
                Value::Null,
                completed("Teal.", Some(1_000), Some(500)),
            ]),
            queue_retraction: Some(retraction),
            queues_once: true,
            status_refusal: Mutex::new(recorded),
            ..Default::default()
        });
        let rig = rig_with_sessions(sessions.clone());
        let first = refusal(&rig.call(text_call(), Some("retracted")).await.unwrap_err());
        assert_eq!(first["detail"]["no_spend"], true, "{first}");
        assert_eq!(first["detail"]["class"], "transient", "{first}");
        assert!(!rig.complete.recorded(&key_of("retracted")).await);

        let answer = rig.call(text_call(), Some("retracted")).await.unwrap();
        let text: Value = serde_json::from_str(answer.get()).unwrap();
        assert_eq!(text["text"], "Teal.");
        let sent = sessions.sent();
        assert_eq!(sent.len(), 2);
        assert_ne!(sent[0].session, sent[1].session);

        let again = rig.call(text_call(), Some("retracted")).await.unwrap();
        assert_eq!(again.get(), answer.get());
        assert_eq!(sessions.sent().len(), 2);
    }
}
