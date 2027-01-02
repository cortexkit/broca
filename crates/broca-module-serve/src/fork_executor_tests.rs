use broca_module::executor::{ForkCallJob, ForkCallOutcome, ForkCallRefusal, ForkReleaseJob};

// The same RoutingTransport seam as the account-selection tests: only network IO is replaced.
struct ForkRouting {
    requests: Mutex<Vec<serde_json::Value>>,
    /// No reply means routing receives the request but does not answer before the deadline.
    reply: Option<broca_module_serve::account_routing::RoutingReply>,
    release_fails: bool,
    /// Whether the router declares `account_fork_of`; otherwise its description is unknown.
    fork_of: bool,
}

#[async_trait]
impl broca_module_serve::account_routing::RoutingTransport for ForkRouting {
    async fn capability(
        &self,
        name: &str,
    ) -> broca_module_serve::routing_capabilities::CapabilitySupport {
        use broca_module_serve::routing_capabilities::CapabilitySupport;
        match (
            self.fork_of,
            matches!(
                name,
                cortexkit_role_routing::capabilities::ACCOUNT_FORK_OF
                    | cortexkit_role_routing::capabilities::ACCOUNT_FOR_CARD
            ),
        ) {
            (true, true) => CapabilitySupport::Declared,
            (true, false) => CapabilitySupport::NotDeclared,
            (false, _) => CapabilitySupport::Unknown,
        }
    }
    async fn service_tier_supported(&self) -> Result<bool, String> {
        Ok(true)
    }
    async fn request(&self, bytes: Vec<u8>) -> broca_module_serve::account_routing::RoutingReply {
        let request: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let observe = request["method"] == "route.account_observe";
        self.requests.lock().unwrap().push(request);
        if observe {
            if self.release_fails {
                Err("routing disconnected".into())
            } else {
                Ok(Ok(br#"{"result":{}}"#.to_vec()))
            }
        } else {
            match &self.reply {
                Some(reply) => reply.clone(),
                None => std::future::pending().await,
            }
        }
    }
}

fn fork_routing(reply: broca_module_serve::account_routing::RoutingReply) -> Arc<ForkRouting> {
    Arc::new(ForkRouting {
        requests: Mutex::new(Vec::new()),
        reply: Some(reply),
        release_fails: false,
        fork_of: false,
    })
}

fn fork_chosen(
    account: &str,
    credential: &str,
    tier: Option<&str>,
) -> broca_module_serve::account_routing::RoutingReply {
    Ok(Ok(serde_json::to_vec(&serde_json::json!({"result": {
        "account":{"account_id":account,"credential_id":credential},
        "service_tier_chosen":tier
    }}))
    .unwrap()))
}

fn fork_job(root: &std::path::Path, url: &str) -> ForkCallJob {
    fork_job_with_render(root, url, |_| {})
}

fn fork_job_with_render(
    root: &std::path::Path,
    url: &str,
    configure: impl FnOnce(&mut broca_provider::wire::FrozenRenderConfig),
) -> ForkCallJob {
    let req = drift_request(root);
    let mut config = plain_run_config();
    let mut frozen = broca_provider::families::anthropic_frozen_config("claude-test");
    frozen.base_url = Some(url.into());
    configure(&mut frozen);
    config.model = broca_protocol::ModelHandle::new("anthropic", "claude-test");
    config.renderer_version = frozen.renderer_version;
    config.frozen_render_config = serde_json::to_value(&frozen).unwrap();
    config.auth_selection = Some(serde_json::from_value(serde_json::json!({
        "credential_id":"apikey:anthropic", "auth_method":"apikey", "account_ref":"head-account",
        "account_decision":{"path":"routed", "admission_id":"head-admission", "decision_id":"head-decision", "conversation_key":"head-key"}
    })).unwrap());
    config.account_route = Some(
        serde_json::from_value(
            serde_json::json!({"provider":"routing-provider", "model":"routing-model"}),
        )
        .unwrap(),
    );
    let opts: broca_protocol::CallOptions = serde_json::from_value(
        serde_json::json!({"prompt":[{"role":"user","content":[{"type":"text","text":"head"}]}]}),
    )
    .unwrap();
    let provider = broca_catalog::live::provider_for_recorded_config_with_quota_observer(
        "anthropic",
        "claude-test",
        frozen,
        &AuthMode::Secret("stand-in-token".into()),
        &Default::default(),
        Some(AuthMethod::ApiKey),
        Some("head-account"),
        None,
        build_provider_http_client(),
        &broca_core::clock::Clock::default(),
        None,
    )
    .unwrap();
    let digest =
        broca_core::render::request_digest_hex(&provider.try_render_request(&opts).unwrap());
    let mut request = opts.clone();
    request.prompt.push(
        serde_json::from_value(
            serde_json::json!({"role":"user","content":[{"type":"text","text":"fork question"}]}),
        )
        .unwrap(),
    );
    ForkCallJob {
        reservation: Arc::default(),
        head: req.session,
        head_scope: None,
        fork_id: "fork-test".into(),
        ask_id: "ask-test".into(),
        attempt: 1,
        run_id: "fork-run".into(),
        admission_id: "fork-admission".into(),
        conversation_key: Some("fork-key".into()),
        base: Box::new(broca_core::RecordedRequest {
            run_id: broca_protocol::RunId("head-run".into()),
            step_id: broca_protocol::StepId(1),
            config,
            opts,
            request_body_sha256: digest,
            route: None,
        }),
        request,
        media: None,
        on_usage: None,
        on_step: None,
    }
}

async fn fork_fixture(
    name: &str,
    router: Arc<ForkRouting>,
) -> (
    std::path::PathBuf,
    CapturingVaultDaemon,
    LiveLoopExecutor,
    ResumeHttpFixture,
) {
    let root =
        broca_test_support::scratch_root().join(format!("fork-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let vault = CapturingVaultDaemon::start(&root).await;
    let executor = executor_with_capturing_vault(&root, &vault)
        .await
        .with_routing(Arc::new(RoutingClient::new(router, Default::default())));
    let server = resume_http_fixture().await;
    (root, vault, executor, server)
}

macro_rules! fork_refusal_test {
    ($name:ident, $code:literal, $held:expr) => {
        #[tokio::test]
        async fn $name() {
            let router = fork_routing(Ok(Err(serde_json::to_vec(&serde_json::json!({"code":$code,"message":"refused"})).unwrap())));
            let (root, _vault, executor, server) = fork_fixture(stringify!($name), router.clone()).await;
            let result = executor.fork_call(fork_job(&root, &server.url)).await;
            let refusal = if $held { ForkCallRefusal::AccountHeld {routing_code:Some($code.into()), mismatch:None, retry_after_s:None} }
                else { ForkCallRefusal::AccountBlocked {routing_code:$code.into()} };
            assert_eq!(result, ForkCallOutcome::Refused(refusal));
            assert_eq!(router.requests.lock().unwrap().len(), 1, "refusals hold no admission");
            assert!(server.requests.lock().unwrap().is_empty());
        }
    }
}
fork_refusal_test!(fork_account_hold, "account_hold", true);
fork_refusal_test!(fork_account_pool_exhausted, "account_pool_exhausted", true);
fork_refusal_test!(
    fork_account_selection_unavailable,
    "account_selection_unavailable",
    true
);
fork_refusal_test!(fork_account_auth_required, "auth_required", false);
fork_refusal_test!(
    fork_account_selection_disabled,
    "account_selection_disabled",
    false
);
fork_refusal_test!(fork_account_unknown_refusal, "future_refusal", false);
fork_refusal_test!(
    fork_account_pool_reserve_limited,
    "account_pool_reserve_limited",
    true
);

fork_refusal_test!(fork_withdrawn_list, "catalog_withdrawn", true);

/// An executor that checks its own model list says that the list is withdrawn.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_fork_that_routing_refuses_for_its_list_is_refused_as_withdrawn() {
    use broca_module_serve::catalog_trust::TestTrust;
    let router = fork_routing(Ok(Err(serde_json::to_vec(
        &serde_json::json!({"code": "catalog_withdrawn", "detail": {"state": "withdrawn"}}),
    )
    .unwrap())));
    let (root, _vault, executor, server) = fork_fixture("list-withdrawn", router.clone()).await;
    let trust = TestTrust::open(&root, fork_trust_record("verified", 'a'));
    let executor = executor.with_catalog_trust(trust.reader.clone());
    assert_eq!(
        executor.fork_call(fork_job(&root, &server.url)).await,
        fork_list_block(None)
    );
    assert_eq!(router.requests.lock().unwrap().len(), 1);
    assert!(server.requests.lock().unwrap().is_empty());

    // Routing's refusal invalidates a current permit but must not be remembered as a withdrawal.
    assert_eq!(trust.reads(), 1);
    trust.answer_legacy();
    let mut retry = fork_job(&root, &server.url);
    retry
        .base
        .config
        .auth_selection
        .as_mut()
        .unwrap()
        .account_decision
        .as_mut()
        .unwrap()
        .path = "legacy_static".into();
    assert!(matches!(
        executor.fork_call(retry).await,
        ForkCallOutcome::Answered { .. }
    ));
    assert_eq!(trust.reads(), 2);
    assert_eq!(server.requests.lock().unwrap().len(), 1);
}

#[cfg(feature = "test-clock")]
fn fork_trust_record(state: &str, digit: char) -> fusiform_protocol::CatalogTrust {
    serde_json::from_value(serde_json::json!({"format": "cortexkit-catalog-trust/v1",
        "state": state, "id": digit.to_string().repeat(32), "since_ms": 0,
        "key_list_seq": 0, "reason": ""}))
    .unwrap()
}

#[cfg(feature = "test-clock")]
fn fork_list_block(cause: Option<&str>) -> ForkCallOutcome {
    ForkCallOutcome::Refused(ForkCallRefusal::CatalogWithdrawn(
        broca_core::run::CatalogWithdrawn {
            cause: cause.map(str::to_owned),
        },
    ))
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn fork_trust_refuses_before_routing_and_does_not_replace_the_frozen_base() {
    use broca_module_serve::catalog_trust::TestTrust;
    use cortexkit_role_llm_runner::errors::causes;

    let router = fork_routing(fork_chosen("head-account", "apikey:anthropic", None));
    let (root, _vault, executor, server) = fork_fixture("frozen-list", router.clone()).await;
    let a = fork_trust_record("verified", 'a');
    let b = fork_trust_record("verified", 'b');
    let trust = TestTrust::open(&root, a.clone());
    let executor = executor.with_catalog_trust(trust.reader.clone());
    let job = |id: Option<&str>| {
        let mut job = fork_job(&root, &server.url);
        job.base.config.trust_id = id.map(str::to_owned);
        job
    };

    assert!(matches!(
        executor.fork_call(job(Some(&a.id))).await,
        ForkCallOutcome::Answered { .. }
    ));
    assert_eq!(server.requests.lock().unwrap().len(), 1);
    router.requests.lock().unwrap().clear();

    trust.answer(Some(b.clone()));
    trust.expire_permission();
    let replaced = fork_list_block(Some(causes::MODEL_LIST_REPLACED));
    assert_eq!(executor.fork_call(job(Some(&a.id))).await, replaced);
    assert_eq!(executor.fork_call(job(Some(&a.id))).await, replaced);

    trust.answer_legacy();
    trust.expire_permission();
    assert_eq!(executor.fork_call(job(Some(&a.id))).await, replaced);

    trust.answer(None);
    trust.expire_permission();
    assert_eq!(
        executor.fork_call(job(Some(&a.id))).await,
        fork_list_block(Some(causes::TRUST_RECORD_UNREADABLE))
    );

    trust.refuse_as_withdrawn();
    assert_eq!(
        executor.fork_call(job(Some(&a.id))).await,
        fork_list_block(None)
    );

    trust.answer(Some(fork_trust_record("first_release_pending", 'c')));
    trust.expire_permission();
    assert_eq!(executor.fork_call(job(Some(&a.id))).await, replaced);
    assert!(matches!(
        executor.fork_call(job(None)).await,
        ForkCallOutcome::Refused(ForkCallRefusal::Transient(_))
    ));
    assert!(router.requests.lock().unwrap().is_empty());
    assert_eq!(server.requests.lock().unwrap().len(), 1);

    trust.answer(Some(b.clone()));
    trust.expire_permission();
    assert!(matches!(
        executor.fork_call(job(Some(&b.id))).await,
        ForkCallOutcome::Answered { .. }
    ));
    assert_eq!(server.requests.lock().unwrap().len(), 2);
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn fork_trust_block_at_the_transport_releases_admission_without_a_request() {
    use broca_module_serve::catalog_trust::TestTrust;
    let router = fork_routing(fork_chosen("head-account", "apikey:anthropic", None));
    let (root, _vault, executor, server) =
        fork_fixture("list-withdrawn-at-send", router.clone()).await;
    let trust = TestTrust::open(&root, fork_trust_record("verified", 'a'));
    let executor = executor.with_catalog_trust(trust.reader.clone());
    trust.withdraw_after_answers(1);
    assert_eq!(
        executor.fork_call(fork_job(&root, &server.url)).await,
        fork_list_block(None)
    );
    assert_fork_release(&router, 1);
    assert!(server.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn fork_no_route_is_held_only_when_routing_reports_concurrency_full() {
    for (reason, expected) in [
        (
            "concurrency_full",
            ForkCallRefusal::AccountHeld {
                routing_code: Some("no_route".into()),
                mismatch: None,
                retry_after_s: None,
            },
        ),
        (
            "no_match",
            ForkCallRefusal::AccountBlocked {
                routing_code: "no_route".into(),
            },
        ),
    ] {
        let router = fork_routing(Ok(Err(serde_json::to_vec(&serde_json::json!({
            "code": "no_route", "detail": {"reason": reason}
        }))
        .unwrap())));
        let (root, _vault, executor, server) = fork_fixture(reason, router.clone()).await;
        assert_eq!(
            executor.fork_call(fork_job(&root, &server.url)).await,
            ForkCallOutcome::Refused(expected),
            "{reason}"
        );
        assert_eq!(router.requests.lock().unwrap().len(), 1);
        assert!(server.requests.lock().unwrap().is_empty());
    }
}

/// An account can be held for hours. Routing says until when, and the caller of the side question
/// hears it.
#[tokio::test]
async fn a_held_fork_says_how_long_routing_holds_the_account() {
    let hours_ahead = now_ms() + 2 * 3_600_000;
    for (code, detail, expected) in [
        (
            "account_hold",
            serde_json::json!({"until_ms": hours_ahead}),
            7_140..=7_200,
        ),
        (
            "account_hold",
            serde_json::json!({"retry_after_s": 5_400}),
            5_400..=5_400,
        ),
        (
            "account_pool_exhausted",
            serde_json::json!({"retry_after_s": 900}),
            900..=900,
        ),
    ] {
        let router = fork_routing(Ok(Err(serde_json::to_vec(
            &serde_json::json!({"code": code, "message": "held", "detail": detail}),
        )
        .unwrap())));
        let (root, _vault, executor, server) = fork_fixture("held-until", router.clone()).await;
        let outcome = executor.fork_call(fork_job(&root, &server.url)).await;
        let ForkCallOutcome::Refused(ForkCallRefusal::AccountHeld {
            routing_code,
            mismatch: None,
            retry_after_s: Some(seconds),
        }) = outcome
        else {
            panic!("{code} {detail}: {outcome:?}")
        };
        assert_eq!(routing_code.as_deref(), Some(code));
        assert!(expected.contains(&seconds), "{code} {detail}: {seconds}");
        assert!(server.requests.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn a_fork_admission_without_a_usable_reply_stays_owed() {
    for (case, reply) in [
        ("lost-reply", Some(Err("disconnected".into()))),
        ("invalid-reply", Some(Ok(Ok(br#"{"result":{}}"#.to_vec())))),
        ("timed-out", None),
    ] {
        let router = Arc::new(ForkRouting {
            requests: Mutex::new(Vec::new()),
            reply,
            release_fails: false,
            fork_of: false,
        });
        let (root, _vault, executor, server) = fork_fixture(case, router.clone()).await;
        assert_eq!(
            executor.fork_call(fork_job(&root, &server.url)).await,
            ForkCallOutcome::Refused(ForkCallRefusal::AccountHeld {
                routing_code: None,
                mismatch: None,
                retry_after_s: None,
            }),
            "{case}"
        );
        assert_eq!(router.requests.lock().unwrap().len(), 1);
        assert!(server.requests.lock().unwrap().is_empty());
        assert!(
            executor.fork_release_failed("fork-admission"),
            "{case}: without a definite refusal, the manager must not record Released"
        );
    }
}

macro_rules! fork_mismatch_test {
    ($name:ident, $account:literal, $credential:literal, $tier:expr, $mismatch:literal) => {
        #[tokio::test]
        async fn $name() {
            let router = fork_routing(fork_chosen($account, $credential, $tier));
            let (root, _vault, executor, server) =
                fork_fixture(stringify!($name), router.clone()).await;
            assert_eq!(
                executor.fork_call(fork_job(&root, &server.url)).await,
                ForkCallOutcome::Refused(ForkCallRefusal::AccountHeld {
                    routing_code: None,
                    mismatch: Some($mismatch.into()),
                    retry_after_s: None,
                })
            );
            assert_fork_release(&router, 1);
            assert!(server.requests.lock().unwrap().is_empty());
        }
    };
}
fork_mismatch_test!(
    fork_account_mismatch_first,
    "other",
    "other-credential",
    Some("fast"),
    "account"
);
fork_mismatch_test!(
    fork_credential_mismatch_second,
    "head-account",
    "other",
    Some("fast"),
    "credential"
);
fork_mismatch_test!(
    fork_service_tier_mismatch,
    "head-account",
    "apikey:anthropic",
    Some("fast"),
    "service_tier"
);

#[tokio::test]
async fn fork_refuses_a_step_down_from_the_heads_frozen_fast_tier() {
    let router = fork_routing(fork_chosen(
        "head-account",
        "apikey:anthropic",
        Some("standard"),
    ));
    let (root, _vault, executor, server) = fork_fixture("tier-step-down", router.clone()).await;
    // A send at fast records its speed in the provider render config, not the legacy tier field.
    let job = fork_job_with_render(&root, &server.url, |frozen| {
        frozen.speed = Some("fast".into());
    });
    assert_eq!(job.base.config.service_tier, None);

    let outcome = executor.fork_call(job).await;
    let asked_tier = router.requests.lock().unwrap()[0]["params"]
        .get("service_tier")
        .cloned();
    let wire_speeds: Vec<_> = server
        .requests
        .lock()
        .unwrap()
        .iter()
        .map(|request| {
            let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
            body["speed"].clone()
        })
        .collect();
    assert_eq!(
        outcome,
        ForkCallOutcome::Refused(ForkCallRefusal::AccountHeld {
            routing_code: None,
            mismatch: Some("service_tier".into()),
            retry_after_s: None,
        }),
        "fork admission asked for {asked_tier:?}; model speeds sent: {wire_speeds:?}"
    );
    assert_eq!(asked_tier, Some(serde_json::json!("fast")));
    assert!(
        wire_speeds.is_empty(),
        "the refusal must not call the model"
    );
    assert_fork_release(&router, 1);
}

#[tokio::test]
async fn fork_sends_at_the_heads_frozen_fast_tier_when_routing_matches() {
    let router = fork_routing(fork_chosen(
        "head-account",
        "apikey:anthropic",
        Some("fast"),
    ));
    let (root, _vault, executor, server) = fork_fixture("tier-fast", router.clone()).await;
    let job = fork_job_with_render(&root, &server.url, |frozen| {
        frozen.speed = Some("fast".into());
    });

    assert!(matches!(
        executor.fork_call(job).await,
        ForkCallOutcome::Answered { .. }
    ));
    assert_eq!(
        router.requests.lock().unwrap()[0]["params"]["service_tier"],
        "fast"
    );
    assert_fork_release(&router, 1);
    let requests = server.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(body["speed"], "fast");
}

#[tokio::test]
async fn fork_on_a_standard_head_omits_service_tier() {
    let router = fork_routing(fork_chosen(
        "head-account",
        "apikey:anthropic",
        Some("standard"),
    ));
    let (root, _vault, executor, server) = fork_fixture("tier-standard", router.clone()).await;

    assert!(matches!(
        executor.fork_call(fork_job(&root, &server.url)).await,
        ForkCallOutcome::Answered { .. }
    ));
    assert!(router.requests.lock().unwrap()[0]["params"]
        .get("service_tier")
        .is_none());
    assert_fork_release(&router, 1);
    let requests = server.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert!(body.get("speed").is_none());
}

#[test]
fn fork_keeps_a_legacy_service_tier_spelling() {
    let mut config = plain_run_config();
    config.service_tier = Some(broca_protocol::request::ServiceTier::Priority);
    config.frozen_render_config = serde_json::json!({"speed":"fast"});

    assert_eq!(fork_service_tier(&config), Some("priority"));
}

#[test]
fn fork_uses_the_logical_service_tier_after_a_step_down() {
    let mut config = plain_run_config();
    config.frozen_render_config = serde_json::json!({
        "service_tier_requested": "ultrafast",
        "service_tier_applied": "fast",
        "service_tier": "priority"
    });
    assert_eq!(fork_service_tier(&config), Some("fast"));
    config.frozen_render_config = serde_json::json!({
        "service_tier_requested": "fast",
        "service_tier_applied": "standard"
    });
    assert_eq!(fork_service_tier(&config), Some("standard"));
}

#[test]
fn fork_of_a_head_that_asked_for_no_level_asks_for_none() {
    let mut config = plain_run_config();
    config.frozen_render_config = serde_json::json!({"service_tier_applied": "standard"});
    assert_eq!(fork_service_tier(&config), None);
}

fn assert_fork_release(router: &ForkRouting, admissions: usize) {
    let requests = router.requests.lock().unwrap();
    assert_eq!(requests.len(), admissions + 1);
    let release = &requests[admissions];
    assert_eq!(release["method"], "route.account_observe");
    assert_eq!(release["params"]["kind"], "run_finished");
    assert_eq!(release["params"]["admission_id"], "fork-admission");
    assert_eq!(release["params"]["run_id"], "fork-run");
}

#[tokio::test]
async fn fork_digest_refusal_releases_without_model_call() {
    let router = fork_routing(fork_chosen("head-account", "apikey:anthropic", None));
    let (root, _vault, executor, server) = fork_fixture("digest", router.clone()).await;
    let mut job = fork_job(&root, &server.url);
    job.base.request_body_sha256 = "not-the-recorded-digest".into();
    assert!(matches!(
        executor.fork_call(job).await,
        ForkCallOutcome::Refused(ForkCallRefusal::BaseUnavailable(_))
    ));
    assert_fork_release(&router, 1);
    assert!(server.requests.lock().unwrap().is_empty());
}

/// A release routing couldn't be told of stays owed. After the attempt, the fork manager asks
/// the executor once whether its release may not have reached routing (`fork_release_failed`).
/// The answer is yes, so the manager records no release and asks routing again when the fork next
/// opens. A second question answers no, since the first took the answer.
#[tokio::test]
async fn a_fork_release_routing_never_received_is_reported_once() {
    let router = Arc::new(ForkRouting {
        requests: Mutex::new(Vec::new()),
        reply: Some(fork_chosen("head-account", "apikey:anthropic", None)),
        release_fails: true,
        fork_of: false,
    });
    let (root, _vault, executor, server) = fork_fixture("unreleased", router.clone()).await;
    let mut job = fork_job(&root, &server.url);
    job.base.request_body_sha256 = "not-the-recorded-digest".into();
    assert!(matches!(
        executor.fork_call(job).await,
        ForkCallOutcome::Refused(ForkCallRefusal::BaseUnavailable(_))
    ));
    assert_fork_release(&router, 1);
    assert!(executor.fork_release_failed("fork-admission"));
    assert!(
        !executor.fork_release_failed("fork-admission"),
        "asking takes the answer"
    );
}

#[tokio::test]
async fn fork_restart_release_only_routed_and_reports_delivery_failure() {
    let router = fork_routing(fork_chosen("head-account", "apikey:anthropic", None));
    let (root, _vault, executor, server) = fork_fixture("restart", router.clone()).await;
    let config = fork_job(&root, &server.url).base.config;
    let job = |config| ForkReleaseJob {
        head: broca_protocol::BindIdentity::new(&root, "test", "session"),
        config,
        admission_id: "fork-admission".into(),
        run_id: "fork-run".into(),
    };
    executor.fork_release(job(config.clone())).await.unwrap();
    assert_fork_release(&router, 0);
    let mut static_config = config.clone();
    static_config
        .auth_selection
        .as_mut()
        .unwrap()
        .account_decision
        .as_mut()
        .unwrap()
        .path = "legacy_static".into();
    executor.fork_release(job(static_config)).await.unwrap();
    assert_fork_release(&router, 0);
    let failed = Arc::new(ForkRouting {
        requests: Mutex::new(Vec::new()),
        reply: None,
        release_fails: true,
        fork_of: false,
    });
    let executor = executor.with_routing(Arc::new(RoutingClient::new(
        failed.clone(),
        Default::default(),
    )));
    assert!(executor.fork_release(job(config)).await.is_err());
    assert_fork_release(&failed, 0);
}

const FORK_LENGTH_REPLY: &str = concat!(
    "data: {\"type\":\"message_start\",\"message\":{\"id\":\"fork\",\"role\":\"assistant\",\"content\":[],\"usage\":{\"input_tokens\":3}}}\n\n",
    "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"short\"}}\n\n",
    "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
    "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"max_tokens\"},\"usage\":{\"output_tokens\":2}}\n\n",
    "data: {\"type\":\"message_stop\"}\n\n"
);
const FORK_TOOL_REPLY: &str = concat!(
    "data: {\"type\":\"message_start\",\"message\":{\"id\":\"fork\",\"role\":\"assistant\",\"content\":[],\"usage\":{\"input_tokens\":3}}}\n\n",
    "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"before\"}}\n\n",
    "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
    "data: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"call\",\"name\":\"never_dispatch\",\"input\":{}}}\n\n",
    "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{}\"}}\n\n",
    "data: {\"type\":\"content_block_stop\",\"index\":1}\n\n",
    "data: {\"type\":\"content_block_start\",\"index\":2,\"content_block\":{\"type\":\"text\",\"text\":\"after\"}}\n\n",
    "data: {\"type\":\"content_block_stop\",\"index\":2}\n\n",
    "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":2}}\n\n",
    "data: {\"type\":\"message_stop\"}\n\n"
);

async fn fork_answer_fixture(
    name: &str,
    script: Option<&'static str>,
    expected_answer: &str,
    finish: &str,
) {
    let router = fork_routing(fork_chosen("head-account", "apikey:anthropic", None));
    let (root, _vault, executor, _server) = fork_fixture(name, router.clone()).await;
    let server = resume_http_fixture_with_body(script).await;
    let mut job = fork_job(&root, &server.url);
    let reports = Arc::new(Mutex::new(Vec::new()));
    let captured = reports.clone();
    job.on_usage = Some(Arc::new(move |usage| captured.lock().unwrap().push(usage)));
    let steps = Arc::new(Mutex::new(Vec::new()));
    let step_capture = steps.clone();
    job.on_step = Some(Arc::new(move |step| {
        step_capture.lock().unwrap().push(step)
    }));
    let result = executor.fork_call(job).await;
    // The provider's own account of the call came with every usage report, for the export.
    let steps = steps.lock().unwrap().clone();
    assert_eq!(steps.len(), reports.lock().unwrap().len());
    assert_eq!(
        steps.last().map(|step| step.usage.output_tokens),
        Some(Some(if script.is_some() { 2 } else { 1 }))
    );
    let ForkCallOutcome::Answered {
        answer,
        finish: actual_finish,
        usage,
    } = result
    else {
        panic!("{result:?}")
    };
    assert_eq!(answer, expected_answer);
    assert_eq!(actual_finish, finish);
    assert_eq!(
        usage.output_tokens,
        Some(if script.is_some() { 2 } else { 1 })
    );
    assert_eq!(reports.lock().unwrap().last(), Some(&usage));
    assert_fork_release(&router, 1);
    let routing = router.requests.lock().unwrap();
    let params = &routing[0]["params"];
    assert_eq!(params["provider"], "routing-provider");
    assert_eq!(params["model"], "routing-model");
    assert_eq!(params["affinity_model"], "routing-model");
    assert_eq!(
        params["requested_account"],
        serde_json::json!({"account_id":"head-account", "credential_id":"apikey:anthropic"})
    );
    assert_eq!(params["conversation_key"], "fork-key");
    assert_eq!(params["admission_id"], "fork-admission");
    assert_eq!(params["hold_wait_max_s"], 0);
    assert!(params.get("decision_id").is_none());
    assert!(params.get("parent_conversation_key").is_none());
    assert!(params.get("pool").is_none());
    let requests = server.requests.lock().unwrap();
    assert_eq!(requests.len(), 1, "exactly one fork step");
    let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert!(body.to_string().contains("fork question"));
}

#[tokio::test]
async fn fork_finish_end_turn() {
    fork_answer_fixture("stop", None, "done", "end_turn").await;
}

#[tokio::test]
async fn fork_finish_max_tokens() {
    fork_answer_fixture("length", Some(FORK_LENGTH_REPLY), "short", "max_tokens").await;
}

#[tokio::test]
async fn fork_finish_tool_call_refused_only_text_before_call() {
    fork_answer_fixture("tool", Some(FORK_TOOL_REPLY), "before", "tool_call_refused").await;
}

/// A router declaring `account_fork_of` is asked for the head admission's account by that
/// admission's id, never for an account by name: the contract refuses `requested_account`
/// beside `fork_of`, and only the admission tells routing which account the head moved to.
#[tokio::test]
async fn fork_names_the_head_admission_when_routing_declares_fork_of() {
    let router = Arc::new(ForkRouting {
        requests: Mutex::new(Vec::new()),
        reply: Some(fork_chosen("head-account", "apikey:anthropic", None)),
        release_fails: false,
        fork_of: true,
    });
    let (root, _vault, executor, server) = fork_fixture("fork-of", router.clone()).await;
    assert!(matches!(
        executor.fork_call(fork_job(&root, &server.url)).await,
        ForkCallOutcome::Answered { .. }
    ));
    let routing = router.requests.lock().unwrap();
    let params = &routing[0]["params"];
    assert_eq!(
        params["fork_of"],
        serde_json::json!({"admission_id": "head-admission"})
    );
    assert!(params.get("requested_account").is_none(), "{params}");
    assert_eq!(params["admission_id"], "fork-admission");
    assert_eq!(params["mode"], "admit");
    assert_eq!(params["card"], "never");
    let checked = cortexkit_role_routing::account::parse_account_for_request_serving(
        params,
        &[
            cortexkit_role_routing::capabilities::ACCOUNT_FORK_OF,
            cortexkit_role_routing::capabilities::ACCOUNT_FOR_CARD,
        ],
    );
    assert!(
        checked.is_ok(),
        "routing's own parser refuses it: {checked:?}"
    );
}

#[tokio::test]
async fn fork_credit_estimate_comes_only_from_its_pinned_admission() {
    use broca_records::PaidCredits;
    use serde_json::{json, Value};

    for (name, head_mark, fork_mark) in [("paid", false, true), ("unmarked", true, false)] {
        let mut reply: Value = serde_json::from_str(include_str!(
            "../tests/samples/route-paid-credits-v1/06-side-question.reply.json"
        ))
        .unwrap();
        let result = reply["result"].as_object_mut().unwrap();
        result.get_mut("account").unwrap()["account_id"] = json!("head-account");
        result.get_mut("account").unwrap()["credential_id"] = json!("apikey:anthropic");
        result.get_mut("admission").unwrap()["id"] = json!("fork-admission");
        if !fork_mark {
            result.remove("paid_credits");
            result.remove("budget_hold");
        }
        let router = fork_routing(Ok(Ok(serde_json::to_vec(&reply).unwrap())));
        let (root, _vault, executor, server) = fork_fixture(name, router.clone()).await;
        let mut job = fork_job(&root, &server.url);
        job.base
            .config
            .auth_selection
            .as_mut()
            .unwrap()
            .account_decision
            .as_mut()
            .unwrap()
            .paid_credits = head_mark.then_some(PaidCredits);

        let expected = fork_mark.then_some(PaidCredits);
        let latest = Arc::new(Mutex::new(None));
        job.on_step = Some(Arc::new({
            let latest = latest.clone();
            move |spend| *latest.lock().unwrap() = Some(spend)
        }));
        job.on_usage = Some(Arc::new({
            let latest = latest.clone();
            move |_| {
                let latest = latest.lock().unwrap();
                let spend: &broca_module::executor::ForkStepSpend = latest.as_ref().unwrap();
                assert_eq!(spend.paid_credits, expected);
                assert_eq!(spend.provider_paid_credits, None);
            }
        }));
        assert!(matches!(
            executor.fork_call(job).await,
            ForkCallOutcome::Answered { .. }
        ));
        assert_eq!(
            latest.lock().unwrap().as_ref().unwrap().paid_credits,
            expected
        );
        assert_fork_release(&router, 1);
        let requests = router.requests.lock().unwrap();
        assert_eq!(requests.len(), 2, "one admission and one release");
        assert_eq!(requests[0]["params"]["admission_id"], "fork-admission");
        for request in requests.iter() {
            assert!(request["params"].get("paid_credits").is_none());
            assert!(request["params"].get("provider_paid_credits").is_none());
        }
        assert_eq!(server.requests.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn fork_static_account_skips_routing() {
    let router = fork_routing(Err("must not route".into()));
    let (root, _vault, executor, server) = fork_fixture("static", router.clone()).await;
    let mut job = fork_job(&root, &server.url);
    let head_choice = job
        .base
        .config
        .auth_selection
        .as_mut()
        .unwrap()
        .account_decision
        .as_mut()
        .unwrap();
    head_choice.path = "legacy_static".into();
    head_choice.paid_credits = Some(broca_records::PaidCredits);
    let steps = Arc::new(Mutex::new(Vec::new()));
    let captured = steps.clone();
    job.on_step = Some(Arc::new(move |step| captured.lock().unwrap().push(step)));
    assert!(matches!(
        executor.fork_call(job).await,
        ForkCallOutcome::Answered { .. }
    ));
    assert!(router.requests.lock().unwrap().is_empty());
    assert_eq!(server.requests.lock().unwrap().len(), 1);
    let steps = steps.lock().unwrap();
    assert_eq!(steps.len(), 1);
    assert_eq!(steps[0].paid_credits, None);
}

#[cfg(all(debug_assertions, feature = "test-hooks"))]
mod paid_extras {
    use super::*;
    include!("paid_extras_sends_tests.rs");
}

#[tokio::test]
async fn fork_credential_failure_is_zero_usage_and_releases() {
    let router = fork_routing(fork_chosen("head-account", "apikey:anthropic", None));
    let (root, _vault, mut executor, server) =
        fork_fixture("credential-failure", router.clone()).await;
    executor.vault = None;
    let outcome = executor.fork_call(fork_job(&root, &server.url)).await;
    assert!(
        matches!(outcome, ForkCallOutcome::ModelFailed {usage, ..} if usage == Default::default())
    );
    assert_fork_release(&router, 1);
    assert!(server.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn fork_unsendable_config_is_unsupported_and_releases() {
    let router = fork_routing(fork_chosen("head-account", "apikey:anthropic", None));
    let (root, _vault, executor, server) = fork_fixture("unsupported", router.clone()).await;
    let mut job = fork_job(&root, &server.url);
    job.base.config.frozen_render_config = serde_json::Value::Null;
    assert!(matches!(
        executor.fork_call(job).await,
        ForkCallOutcome::Refused(ForkCallRefusal::Unsupported(_))
    ));
    assert_fork_release(&router, 1);
    assert!(server.requests.lock().unwrap().is_empty());
}

struct ForkUsageErrorProvider;

#[tokio::test]
async fn fork_credit_statements_cover_only_sends_counted_in_each_report() {
    use broca_module::executor::ForkStepSpend;
    use broca_protocol::provider::StoppedAttemptUsage;
    use broca_protocol::{
        AttemptTierObservation, FinishReason, ModelAttempt, NormalizedEvent, ProviderControl, Usage,
    };
    use broca_records::PaidCredits;
    use serde_json::json;

    let counts = |input_tokens| Usage {
        input_tokens,
        ..Usage::default()
    };
    let finished_attempt = |ordinal, outcome, statement, input_tokens: Option<u64>| {
        let mut attempt: ModelAttempt = serde_json::from_value(json!({
            "attempt": ordinal, "request_body_len": 10, "request_body_sha256": "aa",
            "response_body_len": 8, "response_body_sha256": "bb", "ts_ms": 1_000,
            "sent_at_ms": 900, "outcome": outcome,
        }))
        .unwrap();
        attempt.tier_observation = Some(Box::new(AttemptTierObservation {
            service_tier_used: None,
            speed_used: None,
            provider_paid_credits: statement,
        }));
        attempt.stopped_usage = input_tokens.map(|input| {
            Box::new(StoppedAttemptUsage {
                began: true,
                usage: counts(Some(input)),
                estimated: Vec::new(),
            })
        });
        NormalizedEvent::Control(ProviderControl::AttemptFinished { attempt })
    };
    let root = broca_test_support::scratch_root();
    for (stopped_count, stopped_statement, completed_statement, expected) in [
        (Some(3), Some(false), Some(false), Some(false)),
        (Some(3), Some(true), Some(false), None),
        (Some(3), None, Some(false), None),
        (Some(3), Some(false), None, None),
        (None, Some(true), Some(false), Some(false)),
        (None, Some(true), None, None),
    ] {
        let mut job = fork_job(&root, "http://unused.invalid");
        let provider = broca_core::provider::StubProvider::new(vec![vec![
            finished_attempt(0, "http_error", stopped_statement, stopped_count),
            finished_attempt(1, "complete", completed_statement, None),
            NormalizedEvent::Control(ProviderControl::StepFinished {
                step_id: job.base.step_id,
                usage: Usage::default(),
                finish_reason: FinishReason::Stop,
                raw_finish_reason: None,
                service_tier_used: None,
                speed_used: None,
                served_model: None,
                usage_iterations: None,
            }),
            NormalizedEvent::Control(ProviderControl::AssistantMessage {
                message: fork_reply_message(vec![fork_reply_text("answer")]),
            }),
            NormalizedEvent::Control(ProviderControl::Finished {
                usage: counts(Some(7)),
                finish_reason: FinishReason::Stop,
                retries_used: 1,
            }),
        ]]);
        let steps = Arc::new(Mutex::new(Vec::<ForkStepSpend>::new()));
        job.on_step = Some(Arc::new({
            let steps = steps.clone();
            move |step| steps.lock().unwrap().push(step)
        }));
        let result = fork_step_noting(&provider, &job, None, &mut None, Some(PaidCredits)).await;
        let ForkCallOutcome::Answered { usage, .. } = result else {
            panic!("{result:?}")
        };
        let total = Some(stopped_count.unwrap_or(0) + 7);
        assert_eq!(usage.input_tokens, total);
        assert_eq!(provider.calls().len(), 1);
        let steps = steps.lock().unwrap();
        assert_eq!(steps.len(), 2);
        assert_eq!(steps[0].usage.input_tokens, stopped_count);
        assert_eq!(
            steps[0].provider_paid_credits,
            stopped_count.and(stopped_statement)
        );
        assert_eq!(steps[1].usage.input_tokens, total);
        assert_eq!(steps[1].provider_paid_credits, expected);
        assert!(steps
            .iter()
            .all(|step| step.paid_credits == Some(PaidCredits)));
    }
}

#[async_trait]
impl broca_core::Provider for ForkUsageErrorProvider {
    fn render_config_blob(&self) -> serde_json::Value {
        serde_json::Value::Null
    }
    fn renderer_version(&self) -> u32 {
        1
    }
    async fn step(
        &self,
        id: broca_protocol::StepId,
        _: &broca_protocol::CallOptions,
    ) -> mpsc::Receiver<broca_protocol::NormalizedEvent> {
        use broca_protocol::{NormalizedEvent, ProviderControl};
        let (tx, rx) = mpsc::channel(3);
        tx.send(NormalizedEvent::Control(ProviderControl::StepFinished {
            step_id: id,
            usage: serde_json::from_value(serde_json::json!({"input_tokens":5,"output_tokens":2}))
                .unwrap(),
            finish_reason: broca_protocol::FinishReason::Stop,
            raw_finish_reason: None,
            service_tier_used: None,
            speed_used: None,
            served_model: None,
            usage_iterations: None,
        }))
        .await
        .unwrap();
        tx.send(NormalizedEvent::Control(ProviderControl::Error {
            error: serde_json::from_value(
                serde_json::json!({"class":"permanent","message":"synthetic failure"}),
            )
            .unwrap(),
            retries_used: 0,
        }))
        .await
        .unwrap();
        rx
    }
}

#[tokio::test]
async fn fork_model_error_keeps_reported_step_usage() {
    let root = broca_test_support::scratch_root();
    let mut job = fork_job(&root, "http://unused.invalid");
    let reports = Arc::new(Mutex::new(Vec::new()));
    let capture = reports.clone();
    job.on_usage = Some(Arc::new(move |usage| capture.lock().unwrap().push(usage)));
    let result = fork_step(&ForkUsageErrorProvider, &job).await;
    let ForkCallOutcome::ModelFailed { usage, error } = result else {
        panic!("{result:?}")
    };
    assert_eq!(usage.input_tokens, Some(5));
    assert_eq!(usage.output_tokens, Some(2));
    assert_eq!(error, "synthetic failure");
    assert_eq!(*reports.lock().unwrap(), vec![usage]);
}

/// A fork step refused as a retired model: two refused attempts, each carrying the provider's
/// statement when `retired`, then the step's error.
struct ForkRetiredProvider {
    retired: bool,
}

#[async_trait]
impl broca_core::Provider for ForkRetiredProvider {
    fn render_config_blob(&self) -> serde_json::Value {
        serde_json::Value::Null
    }
    fn renderer_version(&self) -> u32 {
        1
    }
    async fn step(
        &self,
        _: broca_protocol::StepId,
        _: &broca_protocol::CallOptions,
    ) -> mpsc::Receiver<broca_protocol::NormalizedEvent> {
        use broca_protocol::{NormalizedEvent, ProviderControl};
        let (tx, rx) = mpsc::channel(3);
        for ordinal in 0u32..2 {
            let mut attempt: broca_protocol::ModelAttempt =
                serde_json::from_value(serde_json::json!({
                    "attempt": ordinal, "request_body_len": 10, "request_body_sha256": "aa",
                    "http_status": 410, "response_body_len": 0, "response_body_sha256": "bb",
                    "ts_ms": 1_000, "outcome": "http_error",
                }))
                .unwrap();
            if self.retired {
                attempt.account_observation.model_retired =
                    Some(broca_protocol::AttemptModelRetired {
                        target: broca_protocol::ModelHandle::new("opencode-go", "muse-spark"),
                        status: 410,
                        provider_code: "ModelDeprecated",
                        observed_at_ms: 900 + u64::from(ordinal),
                        replacement: None,
                    });
            }
            tx.send(NormalizedEvent::Control(ProviderControl::AttemptFinished {
                attempt,
            }))
            .await
            .unwrap();
        }
        tx.send(NormalizedEvent::Control(ProviderControl::Error {
            error: serde_json::from_value(
                serde_json::json!({"class":"permanent","message":"gone","status":410}),
            )
            .unwrap(),
            retries_used: 0,
        }))
        .await
        .unwrap();
        rx
    }
}

/// A fork step keeps the first attempt the provider refused as a retired model, for the fork's
/// own report, and answers exactly as the same step without the statement does.
#[tokio::test]
async fn a_fork_step_keeps_its_first_retired_attempt_and_answers_unchanged() {
    let root = broca_test_support::scratch_root();
    let job = fork_job(&root, "http://unused.invalid");
    let mut retired = None;
    let outcome = fork_step_noting(
        &ForkRetiredProvider { retired: true },
        &job,
        None,
        &mut retired,
        None,
    )
    .await;
    let attempt = retired.expect("the refused attempt is kept");
    assert_eq!(attempt.attempt, 0);
    assert_eq!(
        attempt
            .account_observation
            .model_retired
            .as_ref()
            .map(|retired| retired.observed_at_ms),
        Some(900)
    );
    assert_eq!(
        outcome,
        fork_step(&ForkRetiredProvider { retired: false }, &job).await
    );
    let mut none = None;
    fork_step_noting(
        &ForkRetiredProvider { retired: false },
        &job,
        None,
        &mut none,
        None,
    )
    .await;
    assert!(none.is_none());
}

fn fork_reply_message(
    blocks: Vec<broca_protocol::content::ContentBlock>,
) -> broca_protocol::content::AssistantMessage {
    broca_protocol::content::AssistantMessage {
        message_id: broca_protocol::MessageId("fork-reply".into()),
        content: blocks,
    }
}

fn fork_reply_text(text: &str) -> broca_protocol::content::ContentBlock {
    broca_protocol::content::ContentBlock::Text { text: text.into() }
}

fn fork_reply_text_with_state(text: &str) -> broca_protocol::content::ContentBlock {
    use broca_protocol::content::{ContentBlock, TextProviderFormat, TextProviderState};
    ContentBlock::TextWithState {
        text: text.into(),
        provider_state: TextProviderState {
            format: TextProviderFormat::OpenAiResponses,
            data: r#"{"phase":"final_answer"}"#.into(),
        },
    }
}

fn fork_reply_call() -> broca_protocol::content::ContentBlock {
    broca_protocol::content::ContentBlock::ToolCall(broca_protocol::content::ToolCall {
        tool_call_id: broca_protocol::ToolCallId("call-1".into()),
        tool_name: "forbidden".into(),
        input: serde_json::json!({}).into(),
        thought_signature: None,
        provider_state: None,
    })
}

fn fork_reply_answer(outcome: ForkCallOutcome) -> (String, String) {
    match outcome {
        ForkCallOutcome::Answered { answer, finish, .. } => (answer, finish),
        ForkCallOutcome::ModelFailed { .. } | ForkCallOutcome::ModelBlockedAfterSend { .. } => {
            (String::new(), "model_error".into())
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_fork_reply_without_a_named_stop_reason_is_a_completed_answer() {
    use broca_protocol::FinishReason;
    let reply = fork_reply_message(vec![fork_reply_text("the answer")]);
    let answer = |reason, raw: Option<&str>| {
        fork_reply_answer(fork_reply(
            &reply,
            reason,
            raw,
            &StreamedText::default(),
            Default::default(),
        ))
    };
    // A chat stream that ended with a token the family doesn't name, or with none, as a head
    // run would take it.
    for raw in [Some("end_turn"), Some("pause_turn"), None] {
        assert_eq!(
            answer(FinishReason::Other, raw),
            ("the answer".into(), "end_turn".into()),
            "{raw:?}"
        );
    }
    assert_eq!(answer(FinishReason::Stop, Some("stop")).1, "end_turn");
    assert_eq!(answer(FinishReason::Length, Some("length")).1, "max_tokens");
    // Failed and refused calls stay failures, named or riding on `Other`.
    for (reason, raw) in [
        (FinishReason::ContentFilter, Some("content_filter")),
        (FinishReason::Error, None),
        (FinishReason::ToolCalls, Some("MALFORMED_FUNCTION_CALL")),
        (FinishReason::Other, Some("failed")),
        (FinishReason::Other, Some("cancelled")),
        (FinishReason::Other, Some("IMAGE_SAFETY")),
        (FinishReason::Other, Some("IMAGE_PROHIBITED_CONTENT")),
        (FinishReason::Other, Some("IMAGE_RECITATION")),
    ] {
        assert_eq!(
            answer(reason, raw),
            (String::new(), "model_error".into()),
            "{reason:?} {raw:?}"
        );
    }
}

#[test]
fn a_fork_end_turn_keeps_responses_text_with_state() {
    let reply = fork_reply_message(vec![fork_reply_text_with_state("the answer")]);
    let result = fork_reply(
        &reply,
        broca_protocol::FinishReason::Stop,
        None,
        &StreamedText::default(),
        Default::default(),
    );
    assert_eq!(
        fork_reply_answer(result),
        ("the answer".into(), "end_turn".into())
    );
}

#[test]
fn a_refused_tool_call_answers_with_the_text_streamed_before_it() {
    use broca_protocol::display::DisplayEvent;
    use broca_protocol::FinishReason;
    let text = |delta: &str| DisplayEvent::TextDelta {
        mid: None,
        part: None,
        message_id: broca_protocol::MessageId("fork-reply".into()),
        tool_call_id: None,
        delta: delta.into(),
    };
    let input = DisplayEvent::ToolInputDelta {
        mid: None,
        part: None,
        tool_call_id: broca_protocol::ToolCallId("call-1".into()),
        tool_name: None,
        delta: "{}".into(),
    };
    // OpenAI Chat assembles every text of the reply into one block ahead of its calls.
    let chat = fork_reply_message(vec![
        fork_reply_text("before toolafter tool"),
        fork_reply_call(),
    ]);
    let stream = |events: &[DisplayEvent]| {
        let mut streamed = StreamedText::default();
        for event in events {
            streamed.observe(event);
        }
        streamed
    };
    let answer = |message, streamed: &StreamedText| {
        fork_reply_answer(fork_reply(
            message,
            FinishReason::Other,
            None,
            streamed,
            Default::default(),
        ))
    };
    let ordered = stream(&[text("before tool"), input.clone(), text("after tool")]);
    assert_eq!(
        answer(&chat, &ordered),
        ("before tool".into(), "tool_call_refused".into())
    );
    // Without the complete streamed order, the assembled text ahead of the first call.
    let gapped = stream(&[
        text("before tool"),
        input.clone(),
        DisplayEvent::DisplayGap { dropped: 1 },
    ]);
    assert_eq!(answer(&chat, &gapped).0, "before toolafter tool");
    assert_eq!(
        answer(&chat, &StreamedText::default()).0,
        "before toolafter tool"
    );
    // Formats that keep block order answer the same either way.
    let ordered_blocks = fork_reply_message(vec![
        fork_reply_text("before tool"),
        fork_reply_call(),
        fork_reply_text("after tool"),
    ]);
    assert_eq!(answer(&ordered_blocks, &ordered).0, "before tool");
    assert_eq!(
        answer(&ordered_blocks, &StreamedText::default()).0,
        "before tool"
    );

    let stateful = fork_reply_message(vec![
        fork_reply_text_with_state("before toolafter tool"),
        fork_reply_call(),
    ]);
    assert_eq!(answer(&stateful, &ordered).0, "before tool");
    assert_eq!(
        answer(&stateful, &StreamedText::default()).0,
        "before toolafter tool"
    );
}
