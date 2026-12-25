use super::*;

fn rig_with_sessions(sessions: Arc<FakeSessions>) -> Rig {
    rig(
        FakeSelect::answering(Ok(route("anthropic", "claude-sonnet", Some(metered())))),
        sessions,
    )
}

fn withdrawn_queue_entry() -> ServeError {
    ServeError::SendEnded {
        submission_id: "sub-withdrawn".into(),
        outcome: "not_delivered",
        reason: Some(cortexkit_role_llm_runner::send::REASON_CATALOG_WITHDRAWN),
    }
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
async fn completion_records_unspent_withdrawal_when_send_returns_the_queued_outcome() {
    let sessions = Arc::new(FakeSessions::default());
    sessions
        .refusals
        .lock()
        .unwrap()
        .push_back(withdrawn_queue_entry());
    let rig = rig_with_sessions(sessions.clone());

    assert_final_unspent(&rig, "withdrawn-send").await;
    assert!(sessions.refusals.lock().unwrap().is_empty());
    assert!(sessions.sent().is_empty());
    assert!(sessions.reads.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn completion_records_unspent_withdrawal_when_status_finds_the_queued_outcome() {
    let sessions = Arc::new(FakeSessions {
        queue_retraction: Some(RetractResponse::NotPending),
        status_refusal: Mutex::new(Some(withdrawn_queue_entry())),
        ..Default::default()
    });
    let rig = rig_with_sessions(sessions.clone());

    assert_final_unspent(&rig, "withdrawn-status").await;
    assert!(sessions.status_refusal.lock().unwrap().is_none());
    assert_eq!(sessions.sent().len(), 1);
    assert_eq!(sessions.retracted.lock().unwrap().len(), 1);
    assert!(sessions.reads.lock().unwrap().is_empty());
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
