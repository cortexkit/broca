use super::*;
use broca_session_store::{backend::LocalBackend, keys::Cipher};

const KEY: [u8; 32] = [7; 32];

#[path = "rollback_fixture_tests/declined.rs"]
mod declined;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "writes persistent chats for an older reader; set BROCA_ROLLBACK_OUT"]
async fn write_spending_rollback_fixtures() {
    let root = std::env::var_os("BROCA_ROLLBACK_OUT")
        .map(std::path::PathBuf::from)
        .expect("set BROCA_ROLLBACK_OUT to a new fixture directory");
    assert!(root.is_absolute());
    std::fs::create_dir(&root).expect("refusing to overwrite an existing fixture directory");
    for (name, cipher) in [
        ("plain", Cipher::None),
        ("encrypted", Cipher::XChaCha20Poly1305),
    ] {
        let output = root.join(name);
        std::fs::create_dir(&output).unwrap();
        std::fs::write(
            output.join("test-key.json"),
            json!({"key_id":1, "key_hex":"07".repeat(32)}).to_string(),
        )
        .unwrap();
        for scenario in ["paused", "queued", "immediate_wait", "immediate_expired"] {
            let fixture = Fixture::new(
                &format!("rollback-{name}-{scenario}"),
                Lane::Continuation,
                pending(),
            )
            .await;
            let session_root = output.join(scenario);
            std::fs::create_dir(&session_root).unwrap();
            write_chat(&fixture, &session_root, scenario, cipher).await;
        }
    }
    println!("Spending rollback chats: {}", root.display());
}

async fn write_chat(fixture: &Fixture, root: &std::path::Path, scenario: &str, cipher: Cipher) {
    let backend: &'static LocalBackend = Box::leak(Box::new(LocalBackend::for_state_root(
        root.join("session-store-durable"),
        root,
    )));
    let deployment =
        Arc::new(broca_session_store::keys::DeploymentKey::new(1, &KEY).creating(cipher));
    let mut triple = triple();
    triple.session = scenario.into();
    let key = broca_protocol::BindIdentity::new(&triple.project_root, &triple.harness, scenario);
    let address = SessionAddr(broca_core::session_addr(&key));
    let session = Session::create(backend, address.clone(), triple.clone(), &deployment, false)
        .await
        .unwrap();
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let immediate = scenario.starts_with("immediate_");
    let executor: Arc<dyn crate::executor::RunExecutor> = if immediate {
        Arc::new(Unanswered)
    } else {
        fixture.executor.clone()
    };
    let mut actor = StoreActor::new(key, session, executor, Box::new(parts))
        .with_deployment_storage(backend, deployment.clone(), cipher)
        .with_readers(Arc::new(move || backend))
        .with_retention_clock(fixture.clock.clone());
    actor.test_waits_for_spending_checks = immediate;
    let initial = send(&mut actor, RUN).await;
    actor.run_current_to_end().await;
    let initial = initial.await.unwrap();
    let mut expected = if immediate {
        let SendOutcome::Pending {
            submission_id,
            send_awaits: Some(awaits),
        } = initial
        else {
            panic!("a spending wait must be queued: {initial:?}")
        };
        if scenario == "immediate_expired" {
            fixture.set_time(START + 60_000);
            actor.wake_queued_send().await;
            assert!(actor.session.operations().queue.is_empty());
            json!({"run_id":RUN, "run_state":"error", "provider_code":"spend_check_unavailable", "submission_id":submission_id.0, "send_state":"not_delivered", "reason":"start_refused"})
        } else {
            json!({"run_id":RUN, "submission_id":submission_id.0, "send_state":"pending", "send_awaits":awaits})
        }
    } else if scenario == "paused" {
        assert!(matches!(initial, SendOutcome::Active { .. }));
        let mut end = end();
        end.reason = RunFinishReason::Error;
        end.interrupt_reason = None;
        end.error = Some(json!({"provider_code":"account_selection_final", "class":"permanent", "message":broca_wire::SPENDING_PLACEMENT_MESSAGE, "cause":"spending_placement_changed"}).into());
        *fixture.executor.terminal_script.lock().unwrap() = Some(Script {
            mode: StoreRunMode::RecheckSpendLimit,
            records: vec![Record::RunEnd(end)],
        });
        fixture.set_time(RESET);
        actor.wake_spend_limit().await;
        actor.run_current_to_end().await;
        json!({"run_id":RUN, "run_state":"error", "provider_code":"account_selection_final", "cause":"spending_placement_changed"})
    } else {
        assert!(matches!(initial, SendOutcome::Active { .. }));
        let submission = broca_protocol::SubmissionId("sub-next".into());
        assert!(
            matches!(send(&mut actor, "next").await.await.unwrap(), SendOutcome::Pending { submission_id, .. } if submission_id == submission)
        );
        actor
            .end_refused_drain(
                &submission,
                &RunId("next".into()),
                broca_core::RunError::AccountSelectionRefused(
                    broca_core::AccountSelectionRefusal {
                        routing_code: "account_unservable".into(),
                        retry_after_s: None,
                        resets_at_ms: None,
                        routing_detail: Some(Box::new(
                            json!({"reason":"spending_placement_changed"}),
                        )),
                        decision_id: None,
                        class: ErrorClass::Permanent,
                    },
                ),
            )
            .await
            .unwrap();
        json!({"run_id":"next", "run_state":"error", "provider_code":"account_selection_final", "cause":"spending_placement_changed", "submission_id":submission.0, "send_state":"not_delivered", "reason":"start_refused"})
    };
    actor.session.close().await.unwrap();
    let reopened = Session::load(backend, address, &triple, &deployment)
        .await
        .unwrap();
    expected["session"] = json!({"project_root":triple.project_root, "harness":triple.harness, "session":triple.session});
    expected["message_ids"] = json!(reopened
        .entries(1, usize::MAX)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|row| row.state.facts.as_ref().map(|facts| facts.mid.clone()))
        .collect::<Vec<_>>());
    std::fs::write(
        root.join("expected.json"),
        serde_json::to_vec_pretty(&expected).unwrap(),
    )
    .unwrap();
    reopened.close().await.unwrap();
}

struct Unanswered;

#[async_trait::async_trait]
impl crate::executor::RunExecutor for Unanswered {
    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        _out: mpsc::Sender<broca_core::OutputEvent>,
    ) -> StoreRunEnd {
        StoreRunEnd {
            parts: job.parts,
            result: Err(StoreRunError::Admission(
                broca_core::RunError::AccountSelectionRefused(
                    broca_core::AccountSelectionRefusal {
                        routing_code: "spend_check_unavailable".into(),
                        retry_after_s: None,
                        resets_at_ms: None,
                        routing_detail: None,
                        decision_id: None,
                        class: ErrorClass::Transient,
                    },
                ),
            )),
        }
    }
}

async fn send(
    actor: &mut StoreActor<&'static LocalBackend>,
    id: &str,
) -> oneshot::Receiver<SendOutcome> {
    let (reply, result) = oneshot::channel();
    actor
        .handle(LineageCmd::Send {
            send: crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId(id.into())),
                request: Box::new(request("Keep the spending rollback example.")),
                kind: RunKind::FreshOrResume,
                key: crate::session_cmd::SendKey::RunId,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: None,
            },
            reply,
        })
        .await;
    result
}
