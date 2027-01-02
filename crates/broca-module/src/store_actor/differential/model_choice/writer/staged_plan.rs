use super::*;
use broca_session_loop::parts::{MemoryParts, SharedParts};

#[tokio::test]
async fn mid_run_model_renders_the_waiting_plan_only_with_the_apply_capability() {
    if crate::model_change::changes_model_in_a_run() {
        for declared in [true, false] {
            with_waiting_plan(declared, TrialAnswer::Complete).await;
        }
    }
}

#[tokio::test]
async fn mid_run_model_a_definite_sign_in_refusal_keeps_the_trial_plan_pending() {
    if crate::model_change::changes_model_in_a_run() {
        with_waiting_plan(true, TrialAnswer::Refused).await;
    }
}

#[tokio::test]
async fn mid_run_model_a_refusal_after_a_cut_attempt_keeps_the_trial_model() {
    if crate::model_change::changes_model_in_a_run() {
        with_waiting_plan(true, TrialAnswer::Uncertain).await;
    }
}

enum TrialAnswer {
    Complete,
    Refused,
    Uncertain,
}

async fn with_waiting_plan(declared: bool, answer: TrialAnswer) {
    let returns = matches!(answer, TrialAnswer::Refused);
    let uncertain = matches!(answer, TrialAnswer::Uncertain);
    let mut response = if returns || uncertain {
        vec![NormalizedEvent::Control(broca_protocol::ProviderControl::Error {
            error: serde_json::from_value(json!({
                "class": "auth_required", "message": "Fixture account needs sign-in.", "provider_code": "needs_reauth",
            })).unwrap(),
            retries_used: 0,
        })]
    } else {
        text_step("m2", "new answer")
    };
    if uncertain {
        response.insert(
            0,
            NormalizedEvent::Control(broca_protocol::ProviderControl::AttemptFinished {
                attempt: serde_json::from_value(json!({
                    "attempt":1, "request_body_len":12, "request_body_sha256":"0".repeat(64),
                    "response_body_len":0, "response_body_sha256":"0".repeat(64),
                    "outcome":"header_timeout", "ts_ms":1200, "sent_at_ms":1100,
                }))
                .unwrap(),
            }),
        );
    }
    let b = executor(vec![response], None).provider;
    let routes = Arc::new(Routes {
        grants: true,
        provider: b.clone(),
        asked: Mutex::default(),
        released: Mutex::default(),
        proposed: AtomicU64::default(),
        unavailable_at_step: None,
        wait: Mutex::default(),
    });
    let reached = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut script = executor(vec![tests::read_step("m1")], None);
    script.batch_close_gate = Some((reached.clone(), release.clone()));
    script.model_trial = Some(routes.clone());
    let a = script.provider.clone();
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let session = Session::create(
        backend,
        SessionAddr(tests::ADDR.into()),
        tests::triple(),
        &tests::deployment(),
        false,
    )
    .await
    .unwrap();
    let mut actor = StoreActor::new(
        tests::bind(),
        session,
        Arc::new(script),
        Box::new(parts.clone()),
    )
    .with_readers(Arc::new(move || backend));
    actor.admit_mid_run_apply = declared;
    let (commands, receiver) = mpsc::unbounded_channel();
    let served = tokio::spawn(actor.serve(receiver));
    let commands = Commands::over(commands, backend);
    start_following(&commands).await;
    wait_for(&reached).await;
    let basis = cost_basis(&commands, backend, &parts, Cipher::None, "other").await;
    apply_choice(&commands, basis).await;
    let mut events = subscribe(&commands, true).await;
    release.notify_one();
    outcome(&mut events, !returns).await;
    if !uncertain {
        tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, idle(&commands))
            .await
            .unwrap();
    }

    let a_calls = a.inner.calls();
    let b_calls = b.inner.calls();
    assert_eq!(a_calls.len(), 1);
    assert_eq!(b_calls.len(), 1);
    let before = serde_json::to_string(&a_calls[0].prompt).unwrap();
    let after = serde_json::to_string(&b_calls[0].prompt).unwrap();
    assert!(before.contains("write an answer"));
    assert!(!before.contains("use the replacement instructions"));
    assert_eq!(
        after.contains("use the replacement instructions"),
        declared,
        "{after}"
    );
    assert_eq!(after.contains("write an answer"), !declared, "{after}");
    drop(commands);
    let session = served.await.unwrap();
    let ledger = session.ledger_tail_until(|_| false).await.unwrap();
    let at_step = ledger
        .iter()
        .filter_map(|(_, record)| match record {
            Record::RefreshApplied(applied) if applied.generation == 1 => applied.at_step,
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        at_step,
        if declared && !returns {
            vec![2]
        } else {
            vec![]
        }
    );
    if uncertain {
        let run = session.operations.run.as_ref().unwrap();
        assert_eq!(run.start.as_ref().unwrap().model.model_id, "other");
        assert_eq!(
            phases(&session).await,
            [
                ModelChangePhase::Asked,
                ModelChangePhase::Sending,
                ModelChangePhase::Done
            ]
        );
        assert_eq!(routes.proposed.load(Ordering::Relaxed), 1);
    }
    if returns {
        let operations = &session.operations;
        assert_eq!(
            operations
                .plan
                .as_ref()
                .unwrap()
                .pending
                .as_ref()
                .unwrap()
                .generation,
            1
        );
        let run = operations.run.as_ref().unwrap();
        assert_eq!(run.start.as_ref().unwrap().model.model_id, "m");
        let failure = ledger
            .iter()
            .find_map(|(_, record)| match record {
                Record::ModelChange(change) if change.phase == ModelChangePhase::Failed => {
                    Some(change)
                }
                _ => None,
            })
            .expect("the refusal was stored before the fake executor ended the run");
        let saved = failure.validated_question(true).unwrap().unwrap();
        assert_eq!(saved.model, "m");
        let asked = routes.asked.lock().unwrap();
        assert_eq!(asked.len(), 1);
        assert_ne!(saved.admission.params.admission_id, asked[0]);
        assert!(saved.admission.params.card_never());
    }
}

pub(super) async fn apply_choice(commands: &Commands, basis: Option<String>) {
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::SessionRefresh {
            generation: 1,
            policy: "immediately".into(),
            manifest: Box::new(manifest(
                &plan(
                    "use the replacement instructions",
                    &[],
                    None,
                    Some(json!({"provider":"stub", "model":"other"})),
                ),
                "other",
            )),
            refetch: vec![],
            system_note: None,
            model_change: RefreshChoice {
                from: Some(ModelMoment::NextStep),
                basis,
            },
            reply,
        })
        .unwrap();
    let result = answer.await.unwrap();
    assert!(
        matches!(result, SessionRefreshOutcome::Accepted { .. }),
        "{result:?}"
    );
}
