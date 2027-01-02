use super::*;
use broca_protocol::{ProviderControl, ToolCallId};
use broca_session_loop::parts::{MemoryParts, SharedParts};

#[tokio::test]
async fn mid_run_model_a_choice_after_invocation_waits_for_the_next_step() {
    if !crate::model_change::changes_model_in_a_run() {
        return;
    }
    let mut trial_call = tests::read_step("m2");
    let NormalizedEvent::Control(ProviderControl::AssistantMessage { message }) =
        &mut trial_call[0]
    else {
        panic!("a read step starts with a tool call");
    };
    let ContentBlock::ToolCall(call) = &mut message.content[0] else {
        panic!("the read step calls a tool");
    };
    call.tool_call_id = ToolCallId("c2".into());
    let provider_gate = Arc::new(Notify::new());
    let provider_hold = Arc::new(tests::Hold::default());
    let mut trial = executor(
        vec![trial_call, text_step("m3", "third answer")],
        Some(provider_gate.clone()),
    )
    .provider;
    trial.hold = Some(provider_hold.clone());
    let routes = Arc::new(Routes {
        grants: true,
        provider: trial.clone(),
        asked: Mutex::default(),
        released: Mutex::default(),
        proposed: AtomicU64::default(),
        unavailable_at_step: None,
        wait: Mutex::default(),
    });
    let tools_reached = Arc::new(Notify::new());
    let tools_release = Arc::new(Notify::new());
    let mut original = executor(vec![tests::read_step("m1")], None);
    original.batch_close_gate = Some((tools_reached.clone(), tools_release.clone()));
    original.model_trial = Some(routes.clone());
    let a = original.provider.clone();
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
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
        Arc::new(original),
        Box::new(parts.clone()),
    )
    .with_readers(Arc::new(move || backend));
    actor.admit_mid_run_apply = false;
    let (commands, receiver) = mpsc::unbounded_channel();
    let served = tokio::spawn(actor.serve(receiver));
    let commands = Commands::over(commands, backend);
    start_following(&commands).await;
    wait_for(&tools_reached).await;
    select_at_step(&commands, backend, &parts, Cipher::None, 1, "other").await;
    tools_release.notify_one();
    wait_for(&provider_hold.reached).await;
    let basis = cost_basis(&commands, backend, &parts, Cipher::None, "third").await;
    let accepted = change(
        &commands,
        2,
        "third",
        RefreshChoice {
            from: Some(ModelMoment::NextStep),
            basis,
        },
    )
    .await;
    assert!(
        matches!(
            accepted,
            SessionRefreshOutcome::Accepted {
                model_from: Some(ModelMoment::NextStep),
                ..
            }
        ),
        "{accepted:?}"
    );
    assert_eq!(routes.asked.lock().unwrap().len(), 1);
    let mut events = subscribe(&commands, true).await;
    provider_gate.notify_one();
    let first = outcome(&mut events, true).await;
    wait_for(&tools_reached).await;
    assert_eq!(routes.asked.lock().unwrap().len(), 1);
    tools_release.notify_one();
    wait_for(&provider_hold.reached).await;
    assert_eq!(routes.asked.lock().unwrap().len(), 2);
    provider_gate.notify_one();
    assert!(outcome(&mut events, true).await > first);
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, idle(&commands))
        .await
        .unwrap();
    assert_eq!(a.inner.calls().len(), 1);
    assert!(routes.released.lock().unwrap().is_empty());
    let sent = trial.inner.calls();
    assert_eq!(
        sent.iter()
            .map(|call| call.target_model.as_ref().unwrap().model_id.as_str())
            .collect::<Vec<_>>(),
        ["other", "third"]
    );
    drop(commands);
    let session = served.await.unwrap();
    let ledger = session.ledger_tail_until(|_| false).await.unwrap();
    let asked: Vec<_> = ledger
        .iter()
        .rev()
        .filter_map(|(_, record)| match record {
            Record::ModelChange(change) if change.phase == ModelChangePhase::Asked => Some((
                change.step_id,
                change.validated_question(true).unwrap().unwrap().model,
            )),
            _ => None,
        })
        .collect();
    assert_eq!(
        asked,
        [(2, String::from("other")), (3, String::from("third"))]
    );
    let step_models: Vec<_> = ledger
        .iter()
        .rev()
        .filter_map(|(_, record)| match record {
            Record::StepEnd(step) if step.step_id > 1 => Some((
                step.step_id,
                step.by_model
                    .iter()
                    .map(|usage| usage.model.as_str())
                    .collect::<Vec<_>>(),
            )),
            _ => None,
        })
        .collect();
    assert_eq!(step_models, [(2, vec!["other"]), (3, vec!["third"])]);
}
