use super::super::super::spend_check_exact::{configure, declined::refused};
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "writes persistent chats for an older reader; set BROCA_ROLLBACK_OUT"]
async fn write_declined_spending_rollback_fixtures() {
    let output = std::env::var_os("BROCA_ROLLBACK_OUT")
        .map(std::path::PathBuf::from)
        .expect("set BROCA_ROLLBACK_OUT to a new fixture directory");
    assert!(output.is_absolute());
    std::fs::create_dir(&output).expect("refusing to overwrite an existing fixture directory");
    for (name, cipher) in [
        ("plain", Cipher::None),
        ("encrypted", Cipher::XChaCha20Poly1305),
    ] {
        let output = output.join(name);
        std::fs::create_dir(&output).unwrap();
        std::fs::write(
            output.join("test-key.json"),
            json!({"key_id":1, "key_hex":"07".repeat(32)}).to_string(),
        )
        .unwrap();
        for scenario in ["first", "middle", "waiting", "restart", "broken-first"] {
            let root = output.join(scenario);
            std::fs::create_dir(&root).unwrap();
            write_declined_chat(&root, scenario, cipher).await;
        }
    }
    println!("Declined spending rollback chats: {}", output.display());
}

async fn write_declined_chat(root: &std::path::Path, scenario: &str, cipher: Cipher) {
    let backend: &'static LocalBackend = Box::leak(Box::new(LocalBackend::for_state_root(
        root.join("session-store-durable"),
        root,
    )));
    let deployment =
        Arc::new(broca_session_store::keys::DeploymentKey::new(1, &KEY).creating(cipher));
    let mut triple = triple();
    triple.session = scenario.into();
    let bind = broca_protocol::BindIdentity::new(&triple.project_root, &triple.harness, scenario);
    let address = SessionAddr(broca_core::session_addr(&bind));
    let session = Session::create(backend, address.clone(), triple.clone(), &deployment, false)
        .await
        .unwrap();
    let lane = match scenario {
        "middle" => Lane::Tool,
        "broken-first" => Lane::Continuation,
        _ => Lane::Admission,
    };
    let replies = if scenario == "broken-first" {
        let hold = || BudgetReply::answer(Verdict::allow_with_hold("run-hold", RESET + 600_000));
        vec![hold(), hold()]
    } else {
        vec![]
    };
    let fixture = Fixture::new(
        &format!(
            "rollback-declined-{scenario}-{}",
            root.parent()
                .unwrap()
                .file_name()
                .unwrap()
                .to_string_lossy()
        ),
        lane,
        replies,
    )
    .await;
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let actor = |session| {
        StoreActor::new(
            bind.clone(),
            session,
            fixture.executor.clone(),
            Box::new(parts.clone()),
        )
        .with_deployment_storage(backend, deployment.clone(), cipher)
        .with_readers(Arc::new(move || backend))
        .with_retention_clock(fixture.clock.clone())
    };
    let mut writer = actor(session);
    if scenario == "first" {
        *fixture.executor.decline_admission.lock().unwrap() = Some(StoreRunMode::Fresh);
    } else if scenario == "middle" {
        configure(
            &fixture,
            vec![
                broca_session_loop::spend_limit::SpendCheckReply::Answer(Box::new(
                    Verdict::allow_with_hold("run-hold", RESET + 600_000),
                )),
                refused("declined"),
            ],
        );
    }
    let first = send(&mut writer, RUN).await;
    writer.run_current_to_end().await;
    assert!(matches!(first.await.unwrap(), SendOutcome::Active { .. }));
    if scenario == "waiting" {
        let reply = send(&mut writer, "next").await;
        let SendOutcome::Pending { submission_id, .. } = reply.await.unwrap() else {
            panic!("the second message must wait behind the first");
        };
        let detail = super::super::super::declined::detail();
        let refusal =
            broca_core::RunError::AccountSelectionRefused(broca_core::AccountSelectionRefusal {
                routing_code: "spend_limit_reached".into(),
                retry_after_s: None,
                resets_at_ms: None,
                routing_detail: Some(Box::new(json!(detail))),
                decision_id: None,
                class: ErrorClass::Permanent,
            });
        writer
            .settle_refused_send(&submission_id, &RunId("next".into()), refusal, None, None)
            .await
            .unwrap();
    } else if scenario == "restart" {
        writer.session.close().await.unwrap();
        let reopened = Session::load(backend, address, &triple, &deployment)
            .await
            .unwrap();
        writer = actor(reopened);
        writer.recover().await;
        *fixture.executor.decline_admission.lock().unwrap() = Some(StoreRunMode::RecheckSpendLimit);
        fixture.set_time(RESET);
        writer.wake_spend_limit().await;
        writer.run_current_to_end().await;
    } else if scenario == "broken-first" {
        fixture
            .executor
            .decline_continuation
            .store(true, Ordering::SeqCst);
        fixture.set_time(RESET);
        writer.wake_spend_limit().await;
        writer.run_current_to_end().await;
        assert_eq!(fixture.count_sends(), 1);
        let run = writer.session.operations().run.as_ref().unwrap();
        assert_eq!(run.completed_steps, 0);
        assert!(run.end_usage.is_none());
    }
    let records = writer.session.open_log_records().await.unwrap();
    let error = records
        .into_iter()
        .find_map(|(_, record)| match record {
            Record::RunEnd(end) => end.error.as_ref().map(broca_protocol::json::Json::parse),
            Record::Retraction(retraction) => {
                retraction.failure.map(|failure| failure["error"].clone())
            }
            _ => None,
        })
        .unwrap();
    assert_eq!(error["detail"]["limit"]["reason"], "declined");
    let subject = RunId(if scenario == "waiting" { "next" } else { RUN }.into());
    let reader = crate::store_status::Reader {
        parts: &parts,
        live: false,
        labels: Default::default(),
        settled: None,
        session_name: scenario,
        live_step: None,
    };
    let status = reader.run_status(&writer.session, &subject).await.unwrap();
    let result = reader.run_result(&writer.session, &subject).await.unwrap();
    let head = crate::store_head::build(&writer.session, &parts, false)
        .await
        .unwrap();
    std::fs::write(
        root.join("expected.json"),
        serde_json::to_vec_pretty(&json!({
            "session": {"project_root": triple.project_root, "harness": triple.harness, "session": triple.session},
            "error": error,
            "run_status": status, "run_result": result, "head": head.reply,
        })).unwrap(),
    )
    .unwrap();
    writer.session.close().await.unwrap();
}
