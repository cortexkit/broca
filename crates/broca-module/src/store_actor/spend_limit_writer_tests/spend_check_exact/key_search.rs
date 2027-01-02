use super::*;

#[path = "key_search/rollback_reader.rs"]
mod rollback_reader;
use broca_session_store::codec::{Digest, Raw, Value as _};
use broca_session_store::record::{
    Attempt, KeySearch, KeySearchGrant, KeySearchLimit, KeySearchOutcome, KeySearchStage,
    RoutingAdmission, StepSpendQuestion, StepSpendQuestionInput, StepSpendTerms,
};

const PRESENT: &str = "credential-first-sign-in";
const PRICE: u64 = 123;

fn search(stage: KeySearchStage) -> Record {
    use KeySearchStage::*;
    let terms = |json: &[u8]| StepSpendTerms::read(Raw::Len(json)).unwrap();
    let question = || {
        let saved = json!({
            "auth_method": "apikey",
            "conversation_key_source": "session",
            "params": {
                "admission_id": "searched-admission",
                "affinity_model": "test-model",
                "candidates": {"accounts": [], "view_digest": "test-view"},
                "conversation_key": "test-conversation",
                "hold_wait_max_s": 0,
                "initial_input_bytes": 1,
                "initial_input_estimated": true,
                "mode": "admit",
                "model": "test-model",
                "other_key": {"admission_id": RUN, "limited_keys": [PRESENT]},
                "provider": "test-provider"
            }
        });
        Box::new(RoutingAdmission::read(Raw::Len(saved.to_string().as_bytes())).unwrap())
    };
    Record::KeySearch(Box::new(KeySearch {
        run_id: RUN.into(),
        step_id: 1,
        round: 1,
        terms: terms(br#"{"card":"never","est_cost_nanos":123,"kind":"model"}"#),
        limited: vec![KeySearchLimit {
            credential_id: PRESENT.into(),
            limit: json!({"scope": "sign_in", "id": PRESENT}).into(),
        }],
        stage,
        question: (stage == Asking).then(question),
        grant: matches!(stage, Placing | Returning).then(|| {
            Box::new(KeySearchGrant {
                auth_selection: json!({"credential_id": "searched-credential"}).into(),
                admission_id: "searched-admission".into(),
                hold_id: Some("searched-hold".into()),
                issuer: Some("tracker".into()),
            })
        }),
        grant_terms: (stage == Placing).then(|| terms(br#"{"est_cost_nanos":789,"kind":"model"}"#)),
        outcome: (stage == Over).then(|| {
            Box::new(KeySearchOutcome {
                limit: None,
                keys_exhausted: Some(true),
            })
        }),
    }))
}

async fn cut_before_first_answer(name: &str, cipher: Cipher) -> Fixture {
    let mut f = fixture(
        name,
        Lane::Api,
        cipher,
        vec![SpendCheckReply::Unanswered, allow(Some("ordinary-hold"))],
    )
    .await;
    let cut = Arc::new(tokio::sync::Notify::new());
    f.executor.budget.exact.lock().unwrap().cut = Some(cut.clone());
    let receipt = f.begin(RUN, broca_protocol::Delivery::Queue).await;
    broca_test_support::wait_for(
        "the step reached its spending check before sending to the model",
        async {
            tokio::select! {
                () = cut.notified() => {},
                () = f.actor.run_current_to_end() => panic!("the run got through the cut"),
            }
        },
        || "the executor has not reached the spending check".into(),
    )
    .await;
    assert!(matches!(receipt.await.unwrap(), SendOutcome::Active { .. }));
    let active = f.actor.run.take().unwrap();
    active.done.abort();
    assert!(matches!(active.done.await, Err(error) if error.is_cancelled()));
    assert_eq!(f.count_sends(), 0);
    assert!(f
        .actor
        .unfinished_run()
        .unwrap()
        .step_spend_question()
        .is_none());
    f.executor.budget.exact.lock().unwrap().asked.clear();
    f
}

fn step_question(cardless: bool) -> StepSpendQuestion {
    let mut terms = json!({"kind": "model", "est_cost_nanos": PRICE});
    if cardless {
        terms["card"] = json!("never");
    }
    StepSpendQuestion::new(
        StepSpendQuestionInput {
            run_id: RUN.into(),
            step_id: 1,
            placement_id: RUN.into(),
            issuer: "tracker".into(),
            started_at_ms: START,
            credential_id: PRESENT.into(),
            phase: StepSpendPhase::Placement,
        },
        &terms.to_string(),
    )
    .unwrap()
}

async fn put_question(f: &mut Fixture, cardless: bool) {
    f.actor
        .session
        .append(
            &[Record::StepSpendQuestion(Box::new(step_question(cardless)))],
            true,
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn key_search_reader_after_an_attempt_uses_only_one_present_key_question() {
    for (name, cipher) in [
        ("plain", Cipher::None),
        ("encrypted", Cipher::XChaCha20Poly1305),
    ] {
        let mut f =
            cut_before_first_answer(&format!("key-search-after-attempt-{name}"), cipher).await;
        let attempt = Record::Attempt(Box::new(Attempt {
            run_id: RUN.into(),
            step_id: 1,
            attempt: 0,
            attempt_id: None,
            outcome: "connect_failed".into(),
            http_status: None,
            request_body_len: 0,
            request_body_sha256: Digest([0; 32]),
            response_body_len: 0,
            response_body_sha256: Digest([0; 32]),
            ts_ms: START,
            sent_at_ms: None,
            first_content_at_ms: None,
            last_content_at_ms: None,
            transport: None,
            served_account_ref: None,
            billing: None,
            telemetry: None,
            reached_cache: None,
            requested_cache_ttl_ms: None,
            tools_digest: None,
            system_digest: None,
            signed_floor: None,
            removed_reasoning: vec![],
            stopped_usage: None,
            estimated: vec![],
            stopped_after_start: None,
            prepaid_refusal: None,
        }));
        f.actor.session.append(&[attempt], true).await.unwrap();
        let question = Record::StepSpendQuestion(Box::new(step_question(true)));
        let row = search(KeySearchStage::Asking);
        f.actor
            .session
            .append(&[question, row], true)
            .await
            .unwrap();
        let run = f.actor.unfinished_run().unwrap();
        assert!(run.step_spend_question().is_none());
        assert_eq!(run.key_search().unwrap().stage, KeySearchStage::Asking);
        f.actor.session.seal(None, START).await.unwrap();
        let f = finish_after_reopening(f).await;
        assert!(f.actor.unfinished_run().is_none());
    }
}

async fn finish_after_reopening(f: Fixture) -> Fixture {
    let mut f = f.reopen().await;
    if f.actor
        .unfinished_run()
        .is_some_and(|run| run.paused == Some(PauseReason::SpendCheck))
    {
        let deadline = f
            .actor
            .spend_deadline()
            .expect("the spending wake was armed");
        f.tick(deadline).await;
    } else if f.actor.run.is_none() {
        let start = f
            .actor
            .recovery_start(f.actor.unfinished_run().unwrap())
            .unwrap();
        f.actor
            .start_run(start, None, None, StoreRunMode::Resume)
            .await;
    }
    f.actor.run_current_to_end().await;
    assert_eq!(f.count_sends(), 1);
    assert!(f.executor.walls.lock().unwrap().is_empty());
    assert_eq!(
        *f.executor.budget.released.lock().unwrap(),
        vec![(RUN.into(), "ordinary-hold".into())]
    );
    let questions = asked(&f);
    assert_eq!(questions.len(), 1);
    assert!(questions[0].get("card").is_none());
    assert_eq!(questions[0]["credential_id"], PRESENT);
    f
}

#[tokio::test]
async fn key_search_reader_recovers_both_wait_pauses_without_a_saved_spend_question() {
    for (name, cipher) in [
        ("plain", Cipher::None),
        ("encrypted", Cipher::XChaCha20Poly1305),
    ] {
        for reason in [PauseReason::SpendCheck, PauseReason::Restart] {
            let mut f =
                cut_before_first_answer(&format!("key-search-{name}-{reason:?}"), cipher).await;
            let pause = Record::Pause(Pause {
                run_id: RUN.into(),
                reason,
                ts_ms: Some(START),
                error: None,
                account_limit: None,
                spend_limit: None,
                unsettled: None,
                routing_admission: None,
            });
            f.actor
                .session
                .append(&[search(KeySearchStage::Asking), pause], true)
                .await
                .unwrap();
            let run = f.actor.unfinished_run().unwrap();
            assert_eq!(run.paused, Some(reason));
            assert!(run.key_search().is_some());
            assert!(run.step_spend_question().is_none());
            f.actor.session.seal(None, START).await.unwrap();
            let f = finish_after_reopening(f).await;
            assert!(f.actor.unfinished_run().is_none());
        }
    }
}

#[tokio::test]
async fn key_search_recovery_asks_once_on_the_present_key_at_every_stage() {
    for (name, cipher) in [
        ("plain", Cipher::None),
        ("encrypted", Cipher::XChaCha20Poly1305),
    ] {
        let mut old = cut_before_first_answer(&format!("key-search-{name}-legacy"), cipher).await;
        old.actor.session.seal(None, START).await.unwrap();
        let old = finish_after_reopening(old).await;
        let ordinary = asked(&old);
        for stage in [
            KeySearchStage::Asking,
            KeySearchStage::Placing,
            KeySearchStage::Returning,
            KeySearchStage::Over,
        ] {
            let mut f =
                cut_before_first_answer(&format!("key-search-{name}-{stage:?}"), cipher).await;
            put_question(&mut f, true).await;
            f.actor
                .session
                .append(&[search(stage)], true)
                .await
                .unwrap();
            let run = f.actor.unfinished_run().unwrap();
            assert_eq!(run.key_search().unwrap().stage, stage);
            assert!(run.step_spend_question().is_none());
            f.actor.session.seal(None, START).await.unwrap();
            let f = finish_after_reopening(f).await;
            assert_eq!(
                asked(&f),
                ordinary,
                "the open search does not alter the ordinary check"
            );
        }
    }
}

#[tokio::test]
async fn key_search_recovery_keeps_and_repeats_ordinary_saved_question() {
    for (name, cipher) in [
        ("plain", Cipher::None),
        ("encrypted", Cipher::XChaCha20Poly1305),
    ] {
        let mut f = cut_before_first_answer(&format!("key-search-{name}-saved"), cipher).await;
        put_question(&mut f, false).await;
        f.actor
            .session
            .append(&[search(KeySearchStage::Over)], true)
            .await
            .unwrap();
        let run = f.actor.unfinished_run().unwrap();
        assert!(run.key_search().is_some());
        assert_eq!(
            run.step_spend_question().unwrap().terms().est_cost_nanos(),
            Some(PRICE)
        );
        f.actor.session.seal(None, START).await.unwrap();
        let f = finish_after_reopening(f).await;
        assert_eq!(asked(&f)[0]["est_cost_nanos"], PRICE);
        assert_eq!(asked(&f)[0]["request_id"], RUN);
    }
}
