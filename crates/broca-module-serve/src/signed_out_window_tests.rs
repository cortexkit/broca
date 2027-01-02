#[derive(Default)]
struct SetupRecorder(Mutex<Vec<(u64, u64)>>);

#[async_trait::async_trait]
impl broca_core::CompactionPlane for SetupRecorder {
    async fn setup(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        _: broca_core::compaction_provider::setup::SetupRequest,
    ) -> Result<broca_core::compaction_provider::setup::SetupAnswer, broca_core::CompactionUnavailable> {
        panic!("a run enrolled in the current compaction contract must use its Setup")
    }

    async fn call_v2(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        method: &str,
        params: Value,
        _: u64,
    ) -> Result<Box<serde_json::value::RawValue>, broca_core::compaction_v2::runtime::CallError> {
        let response = match method {
            "compaction.setup" => {
                self.0.lock().unwrap().push((params["context_window"].as_u64().unwrap(), params["output_reserve"].as_u64().unwrap()));
                json!({"answer": "ready"})
            }
            "compaction.notice" => json!({"answer": "received"}),
            "compaction.ride" => json!({"answer": "nothing"}),
            other => panic!("unexpected compaction method {other}"),
        };
        Ok(serde_json::value::to_raw_value(&response).unwrap())
    }
}

#[tokio::test]
async fn signed_out_continue_records_the_lower_window_before_the_new_accounts_request() {
    use broca_module::executor::StoreRunMode;

    for offered_window in [200_000, 600_000] {
        let rig = SignedOutRig::new(
            "signed-out-routed-context",
            false,
            None,
            vec![answer(json!({"kind":"offer", "credential_id":CRED_B, "account":B,
                "decision_id":"decision-b", "valid_until_ms":now_ms() + 60_000,
                "limits":{"context_tokens":offered_window,"output_tokens":80_000,
                    "source":{"context_tokens":{"from":"catalog"},"output_tokens":{"from":"catalog"}}}}))],
        ).await;
        *rig.routing.admission_limits.lock().unwrap() = Some(json!({
            "context_tokens":400_000, "output_tokens":64_000,
            "source":{"context_tokens":{"from":"catalog"},"output_tokens":{"from":"catalog"}}
        }));
        rig.script_a(vec![token(A, false), versioned_token(A, 2)]);
        let (backend, mut session) = rig.session().await;
        *rig.request_cuts.lock().unwrap() = Some((backend, Default::default()));
        let setup = Arc::new(SetupRecorder::default());
        let manifest = broca_records::record::PlanManifest {
            route_providers: Vec::new(),
            rich_ui: None,
            plan: broca_records::record::OpaqueJson::from_json_text(
                json!({"compaction_item": {"provider": "magic-context", "preset": "head", "params": {}}}).to_string(),
            ).unwrap(),
            plan_identity: "plan".into(),
            composition_digest: "composition".into(),
            tools: Default::default(),
            system_text: "Help the person.".into(),
            system_digest: "system".into(),
            join_version: 1,
            role_versions: Default::default(),
            fetches: Vec::new(),
            declarations: Vec::new(),
        };
        let control = broca_core::run::RunControl {
            manifest: Some(Arc::new(manifest)),
            new_log_compaction_plan_version: Some(broca_core::compaction_v2::conditions::RECORDED_PLAN_VERSION),
            compaction_plane: Some(setup.clone()),
            ..Default::default()
        };
        let mut req = drift_request(&rig.root);
        req.model = broca_protocol::request::ModelHandle::new("openai", "gpt-5");
        req.input = vec![broca_protocol::Message::new(broca_protocol::Role::User,
            vec![broca_protocol::ContentBlock::Text { text: "hello".into() }])];
        req.generation.max_output_tokens = Some(99_000);
        let resume_req = req.clone();
        let finished = serve_store_run_with_control(
            &rig.executor, &mut session, &rig.parts, req, StoreRunMode::Fresh, control,
            Some(broca_protocol::AuthRequest { method: "chatgpt".into(), account: None, pool: None, credential_id: None }),
        ).await.result.unwrap();
        assert_eq!(finished.reason, RunFinishReason::Completed);
        assert_eq!(*rig.sent.lock().unwrap(), [A, A, B]);

        let expected_window = offered_window.min(400_000);
        let (_, cuts) = rig.request_cuts.lock().unwrap().take().unwrap();
        let cut = Session::view(&cuts[B], session.address().clone(), &rig.triple(),
            &broca_session_store::keys::DeploymentKey::new(1, &[7; 32])).await.unwrap();
        let config = broca_session_loop::run::run_config_of_run(cut.operations.run.as_ref().unwrap(), &rig.parts).unwrap();
        assert_eq!(config.context_limit, Some(expected_window), "power loss before the reply on the new account must retain the lowered window");
        assert_eq!(config.frozen_render_config["max_output_tokens"], 64_000);
        assert_eq!(config.generation.max_output_tokens, Some(99_000));
        let mut setups = vec![(400_000, 64_000)];
        if expected_window < 400_000 {
            setups.push((expected_window, 64_000));
        }
        assert_eq!(*setup.0.lock().unwrap(), setups);
        let lowered = expected_window < 400_000;
        assert_eq!(cut.head().features.iter().any(|name| name == broca_records::floor::ROUTED_CONTEXT_WINDOW_FEATURE), lowered);
        let log = records(&session).await;
        assert_eq!(log.iter().filter(|(_, record)| matches!(record,
            Record::ConfigRefrozen(refrozen) if refrozen.context_limit == Some(expected_window))).count(), usize::from(lowered));
        let resumed_backend = Box::leak(Box::new(cuts[B].snapshot()));
        let mut resumed = rig.reopen(resumed_backend).await;
        let end = serve_store_run_with_control(&rig.executor, &mut resumed, &rig.parts, resume_req,
            StoreRunMode::Resume, broca_core::run::RunControl { compaction_plane: Some(setup.clone()), ..Default::default() }, None).await;
        assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
        assert_eq!(*rig.sent.lock().unwrap(), [A, A, B, B]);
        setups.push((expected_window, 64_000));
        assert_eq!(*setup.0.lock().unwrap(), setups, "the resumed run starts Setup with the durable limits");
        rig.daemon.assert_healthy();
    }
}

#[tokio::test]
async fn a_paused_routed_run_records_a_lower_window_only_for_a_different_account() {
    use broca_module::executor::StoreRunMode;

    for (same_account, expected_window, account) in [(false, 200_000, A), (true, 400_000, B)] {
        let rig = SignedOutRig::new("resume-routed-window", false, None, vec![offer()]).await;
        *rig.routing.admission_limits.lock().unwrap() = Some(json!({
            "context_tokens":400_000, "output_tokens":64_000,
            "source":{"context_tokens":{"from":"catalog"},"output_tokens":{"from":"catalog"}}
        }));
        rig.script_a(vec![token(A, false), versioned_token(A, 2)]);
        let (backend, mut session) = rig.session().await;
        *rig.request_cuts.lock().unwrap() = Some((backend, Default::default()));
        let mut req = drift_request(&rig.root);
        req.model = broca_protocol::request::ModelHandle::new("openai", "gpt-5");
        req.input = vec![broca_protocol::Message::new(broca_protocol::Role::User,
            vec![broca_protocol::ContentBlock::Text { text: "hello".into() }])];
        let finished = serve_store_run_with_control(&rig.executor, &mut session, &rig.parts,
            req.clone(), StoreRunMode::Fresh, Default::default(), Some(broca_protocol::AuthRequest {
                method: "chatgpt".into(), account: None, pool: None, credential_id: None,
            })).await.result.unwrap();
        assert_eq!(finished.reason, RunFinishReason::Completed);
        assert_eq!(rig.sent.lock().unwrap().last().unwrap(), B);

        let (_, cuts) = rig.request_cuts.lock().unwrap().take().unwrap();
        let resumed_backend = Box::leak(Box::new(cuts[B].snapshot()));
        let mut session = rig.reopen(resumed_backend).await;
        session.append(&[Record::Pause(broca_session_store::record::Pause {
            run_id: req.run_id.0.clone(), reason: PauseReason::Restart,
            ts_ms: None, error: None, account_limit: None, spend_limit: None,
            unsettled: None,
            routing_admission: None,
        })], true).await.unwrap();
        rig.status_a.store(200, Ordering::SeqCst);
        rig.routing.replay_b.store(same_account, Ordering::SeqCst);
        *rig.routing.admission_limits.lock().unwrap() = Some(json!({
            "context_tokens":200_000, "output_tokens":64_000,
            "source":{"context_tokens":{"from":"rule"},"output_tokens":{"from":"catalog"}}
        }));
        let finished = serve_store_run(&rig.executor, &mut session, &rig.parts, req, StoreRunMode::Resume).await.result.unwrap();
        assert_eq!(finished.reason, RunFinishReason::Completed);
        assert_eq!(rig.sent.lock().unwrap().last().unwrap(), account);
        let config = broca_session_loop::run::run_config_of_run(session.operations.run.as_ref().unwrap(), &rig.parts).unwrap();
        assert_eq!(config.context_limit, Some(expected_window));
        assert_eq!(session.head().features.iter().any(|name| name == broca_records::floor::ROUTED_CONTEXT_WINDOW_FEATURE), !same_account);
        rig.daemon.assert_healthy();
    }
}
