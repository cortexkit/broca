use super::{staged_plan::apply_choice, *};
use broca_session_loop::parts::{MemoryParts, SharedParts};

#[tokio::test]
async fn mid_run_model_replays_the_synced_question_after_power_loss() {
    if crate::model_change::changes_model_in_a_run() {
        for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
            replay_question(cipher).await;
        }
    }
}

async fn replay_question(cipher: Cipher) {
    let b = executor(vec![text_step("m2", "new answer")], None).provider;
    let routing_reached = Arc::new(Notify::new());
    let routing_reply = Arc::new(Notify::new());
    let routes = Arc::new(Routes {
        grants: true,
        provider: b.clone(),
        asked: Mutex::default(),
        released: Mutex::default(),
        proposed: AtomicU64::default(),
        unavailable_at_step: None,
        wait: Mutex::new(Some((routing_reached.clone(), routing_reply.clone()))),
    });
    let tool_reached = Arc::new(Notify::new());
    let tool_result = Arc::new(Notify::new());
    let mut script = executor(vec![tests::read_step("m1")], None);
    script.batch_close_gate = Some((tool_reached.clone(), tool_result.clone()));
    script.model_trial = Some(routes.clone());
    let mut reopened_script = executor(vec![text_step("m2", "unexpected old answer")], None);
    reopened_script.model_trial = Some(routes.clone());
    let reopened_a = reopened_script.provider.clone();
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let deployment = tests::deployment().creating(cipher);
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let addr = SessionAddr(tests::ADDR.into());
    let session = Session::create(backend, addr.clone(), tests::triple(), &deployment, false)
        .await
        .unwrap();
    let (commands, first) = serve_writer(backend, session, script, parts.clone(), false);
    start_following(&commands).await;
    wait_for(&tool_reached).await;
    select_at_step(&commands, backend, &parts, cipher, 1, "other").await;
    tool_result.notify_one();
    wait_for(&routing_reached).await;
    let asked = routes.asked.lock().unwrap()[0].clone();

    let cut: &'static MemoryBackend = Box::leak(Box::new(backend.power_loss()));
    first.abort();
    drop(commands);
    let _ = first.await;
    let session = Session::load(cut, addr, &tests::triple(), &deployment)
        .await
        .unwrap();
    assert_eq!(phases(&session).await, [ModelChangePhase::Asked]);

    let (commands, reopened) = serve_writer(cut, session, reopened_script, parts, false);
    let mut events = subscribe(&commands, true).await;
    outcome(&mut events, true).await;
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, idle(&commands))
        .await
        .unwrap();
    assert_eq!(*routes.asked.lock().unwrap(), [asked.clone(), asked]);
    assert_eq!(routes.proposed.load(Ordering::Relaxed), 1);
    assert!(routes.released.lock().unwrap().is_empty());
    assert!(reopened_a.inner.calls().is_empty());
    assert_eq!(b.inner.calls().len(), 1);
    drop(commands);
    let session = reopened.await.unwrap();
    assert_eq!(
        phases(&session).await,
        [
            ModelChangePhase::Asked,
            ModelChangePhase::Sending,
            ModelChangePhase::Done
        ]
    );
}

#[tokio::test]
async fn mid_run_model_reopens_sending_on_the_trial_model_without_asking_again() {
    if crate::model_change::changes_model_in_a_run() {
        for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
            replay_sending(cipher, false).await;
        }
    }
}

#[tokio::test]
async fn mid_run_model_reopens_sending_with_the_matching_plan_once() {
    if crate::model_change::changes_model_in_a_run() {
        for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
            replay_sending(cipher, true).await;
        }
    }
}

async fn replay_sending(cipher: Cipher, apply: bool) {
    let hold = Arc::new(tests::Hold {
        begin_attempt: true,
        ..Default::default()
    });
    let mut trial = executor(
        vec![text_step("m2", "late answer")],
        Some(Arc::new(Notify::new())),
    )
    .provider;
    trial.hold = Some(hold.clone());
    let routes = Arc::new(Routes {
        grants: true,
        provider: trial,
        asked: Mutex::default(),
        released: Mutex::default(),
        proposed: AtomicU64::default(),
        unavailable_at_step: None,
        wait: Mutex::default(),
    });
    let tool_reached = Arc::new(Notify::new());
    let tool_result = Arc::new(Notify::new());
    let mut original = executor(vec![tests::read_step("m1")], None);
    original.batch_close_gate = Some((tool_reached.clone(), tool_result.clone()));
    original.model_trial = Some(routes.clone());
    let mut reopened_script = executor(vec![text_step("m2", "recovered answer")], None);
    reopened_script.provider.render_config =
        Some(json!({"render_config":"stateless", "model":"other"}));
    let reopened_trial = reopened_script.provider.clone();
    reopened_script.model_trial = Some(routes.clone());
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let deployment = tests::deployment().creating(cipher);
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let addr = SessionAddr(tests::ADDR.into());
    let session = Session::create(backend, addr.clone(), tests::triple(), &deployment, false)
        .await
        .unwrap();
    let (commands, first) = serve_writer(backend, session, original, parts.clone(), apply);
    start_following(&commands).await;
    wait_for(&tool_reached).await;
    if apply {
        let basis = cost_basis(&commands, backend, &parts, cipher, "other").await;
        apply_choice(&commands, basis).await;
    } else {
        select_at_step(&commands, backend, &parts, cipher, 1, "other").await;
    }
    tool_result.notify_one();
    wait_for(&hold.reached).await;

    let cut: &'static MemoryBackend = Box::leak(Box::new(backend.power_loss()));
    first.abort();
    drop(commands);
    let _ = first.await;
    let session = Session::load(cut, addr, &tests::triple(), &deployment)
        .await
        .unwrap();
    assert_eq!(
        phases(&session).await,
        [ModelChangePhase::Asked, ModelChangePhase::Sending]
    );
    if apply {
        assert!(applied_plans(&session).await.is_empty());
    }
    let (commands, reopened) = serve_writer(cut, session, reopened_script, parts, apply);
    let mut events = subscribe(&commands, true).await;
    outcome(&mut events, true).await;
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, idle(&commands))
        .await
        .unwrap();
    assert_eq!(routes.asked.lock().unwrap().len(), 1);
    assert!(routes.released.lock().unwrap().is_empty());
    let calls = reopened_trial.inner.calls();
    assert_eq!(calls.len(), 1);
    let prompt = serde_json::to_string(&calls[0].prompt).unwrap();
    assert!(prompt.contains("file contents"));
    assert_eq!(
        prompt.contains("use the replacement instructions"),
        apply,
        "{prompt}"
    );
    drop(commands);
    let session = reopened.await.unwrap();
    assert_eq!(
        phases(&session).await,
        [
            ModelChangePhase::Asked,
            ModelChangePhase::Sending,
            ModelChangePhase::Done
        ]
    );
    assert_eq!(
        applied_plans(&session).await,
        if apply { vec![2] } else { vec![] }
    );
}

async fn applied_plans(session: &Session<&'static MemoryBackend>) -> Vec<u64> {
    session
        .ledger_tail_until(|_| false)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::RefreshApplied(applied) if applied.generation == 1 => applied.at_step,
            _ => None,
        })
        .collect()
}

fn serve_writer(
    backend: &'static MemoryBackend,
    session: Session<&'static MemoryBackend>,
    script: tests::LoopExecutor,
    parts: SharedParts,
    apply: bool,
) -> (
    Commands,
    tokio::task::JoinHandle<Session<&'static MemoryBackend>>,
) {
    let script = Arc::new(script);
    let registry = crate::store_actor::sign_in_probe_tests::registry_over(
        "model-change-restart",
        script.clone(),
    );
    registry.enable_restart_resumes();
    let mut actor = StoreActor::new(tests::bind(), session, script, Box::new(parts))
        .with_readers(Arc::new(move || backend));
    actor.admit_mid_run_apply = apply;
    actor.registry = Some(registry.handle());
    let (commands, receiver) = mpsc::unbounded_channel();
    let served = tokio::spawn(async move {
        let session = actor.serve(receiver).await;
        drop(registry);
        session
    });
    (Commands::over(commands, backend), served)
}
