use super::*;
use broca_session_store::{
    codec::{Raw, Value as _},
    record::{AccountQuestion, ModelChange, ModelChangePhase},
};

pub(super) fn question(mut params: Value, model: &str, id: &str) -> AccountQuestion {
    params["run_id"] = json!(RUN);
    params["request_input_tokens"] = json!(100);
    params["admission_id"] = json!(id);
    params["card"] = json!("never");
    let envelope = json!({
        "provider": OPENAI_ALIAS,
        "model": model,
        "admission": {"params": params, "auth_method": "apikey", "conversation_key_source": "session"},
    });
    AccountQuestion::read(Raw::Len(envelope.to_string().as_bytes())).unwrap()
}

enum Cut {
    Asked,
    RoutingAway,
    Dropped,
}

async fn cut_question(encrypted: bool, case: Cut) {
    let _catalog = install_queued_ultrafast_catalog();
    let routing_answers_on_reopen = !matches!(case, Cut::RoutingAway);
    let mut rig = Rig::start("model-asked-cut").await;
    rig.session = store_session_with_encryption(encrypted).await;
    rig.follows_model = true;
    rig.refused_fresh(None).await;
    let id = broca_records::admission_id::second_admission_id(RUN, 1);
    let mut params = rig.routing.asked()[0].1.clone();
    params["model"] = json!("test-other-fast");
    params["affinity_model"] = params["model"].clone();
    let question = question(params, "test-other-fast", &id);
    let saved = question.validated(&format!("sub-{RUN}"), true).unwrap();
    let body = serde_json::to_vec(
        &json!({"method":"route.account_for", "params":saved.admission.params_json()}),
    )
    .unwrap();
    let asked = ModelChange {
        run_id: RUN.into(),
        generation: 1,
        phase: ModelChangePhase::Asked,
        step_id: 1,
        attempt: 0,
        at_ms: NOW - 1000,
        question: Some(Box::new(question)),
        settings: None,
        causes: Vec::new(),
    };
    rig.session
        .append(&[Record::ModelChange(Box::new(asked.clone()))], true)
        .await
        .unwrap();
    let route = Route {
        routing: rig.routing.clone(),
        scope: None,
    };
    let mut answer = approval(OPENAI_ALIAS_KEY, "ultrafast", None);
    answer["admission"]["id"] = json!(id);
    answer["budget_hold"] = json!({"hold_id":"recovered-trial-hold", "expires_at_ms":NOW + 600_000, "owner":"fixture-budget"});
    rig.routing.answer(reply(answer.clone()));
    // Drop the reply to simulate a cut before storing the chosen credential.
    assert!(route.request(body.clone()).await.unwrap().is_ok());
    if matches!(case, Cut::Dropped) {
        let dropped = ModelChange {
            phase: ModelChangePhase::Dropped,
            question: None,
            ..asked
        };
        rig.session
            .append(&[Record::ModelChange(Box::new(dropped))], true)
            .await
            .unwrap();
    }

    let executor = Rig::executor(&rig.root, &rig.vault, &rig.http, &rig.routing, rig.target)
        .await
        .with_spend_budget(rig.owner.clone());
    rig.routing.model_admissions.store(true, SeqCst);
    rig.routing.ack_model_release.store(true, SeqCst);
    let abandoned = rig
        .records()
        .await
        .into_iter()
        .find_map(|(_, record)| match record {
            Record::ModelChange(asked) if asked.phase == ModelChangePhase::Asked => {
                asked.validated_question(true).unwrap()
            }
            _ => None,
        })
        .unwrap();
    rig.routing.answer(if routing_answers_on_reopen {
        reply(answer)
    } else {
        Err("routing is away".into())
    });
    if matches!(case, Cut::Dropped) {
        rig.executor = executor;
        let resumed = rig
            .run(StoreRunMode::Resume, None, Stop::Never, false)
            .await;
        assert_eq!(
            resumed.result.unwrap().paused,
            Some(PauseReason::SpendLimit)
        );
    } else {
        let session = rig.request(None).session;
        let released = executor
            .release_unanswered_model_admission(&session, abandoned)
            .await;
        assert_eq!(released, routing_answers_on_reopen);
    }
    let replayed = rig.routing.requests.lock().unwrap().clone();
    assert_eq!(replayed[1], body);
    assert_eq!(replayed[2], body);
    let unused = rig.owner.unused_releases.lock().unwrap().clone();
    if routing_answers_on_reopen {
        assert_eq!(
            unused,
            [(
                id.clone(),
                "recovered-trial-hold".into(),
                "fixture-budget".into()
            )]
        );
        assert_eq!(replayed.len(), 4);
        let release: Value = serde_json::from_slice(&replayed[3]).unwrap();
        assert_eq!(release["method"], "route.account_release");
        assert_eq!(release["params"]["admission_id"], id);
    } else {
        assert!(
            unused.is_empty(),
            "the absent reply is not evidence that a hold was released"
        );
        assert_eq!(
            replayed.len(),
            3,
            "keep the admission id available for another replay"
        );
    }
    assert!(rig.http.requests.lock().unwrap().is_empty());
    rig.close().await;
}

#[tokio::test]
async fn mid_run_model_asked_cut_replays_to_return_the_issuers_unused_hold() {
    if !run_catalog_drift_child("saved_admission::model_asked::mid_run_model_asked_cut_replays_to_return_the_issuers_unused_hold") {
        return;
    }
    for encrypted in [false, true] {
        cut_question(encrypted, Cut::Asked).await;
    }
}

#[tokio::test]
async fn mid_run_model_asked_cut_with_routing_away_does_not_claim_a_release() {
    if !run_catalog_drift_child("saved_admission::model_asked::mid_run_model_asked_cut_with_routing_away_does_not_claim_a_release") {
        return;
    }
    for encrypted in [false, true] {
        cut_question(encrypted, Cut::RoutingAway).await;
    }
}

#[tokio::test]
async fn mid_run_model_dropped_cut_replays_to_return_the_issuers_unused_hold() {
    if !broca_module::model_change::changes_model_in_a_run() || !run_catalog_drift_child(
        "saved_admission::model_asked::mid_run_model_dropped_cut_replays_to_return_the_issuers_unused_hold",
    ) { return; }
    for encrypted in [false, true] {
        cut_question(encrypted, Cut::Dropped).await;
    }
}
