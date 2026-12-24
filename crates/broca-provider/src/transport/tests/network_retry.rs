use super::*;
use crate::transport::{attempt_trace_cases, drive_step_attempts, RetryClock, StepSeal};

fn success() -> ScriptResponse {
    ScriptResponse::Http {
        status: 200,
        headers: Vec::new(),
        body: b"success",
    }
}

async fn assert_recovers(family: WireFamilyId, steps: usize) {
    let server = ScriptedServer::start(vec![success(); steps]).await;
    let mut provider = family_retry_test_provider(&server, family);
    let waits = use_virtual_retry_waits(&mut provider);
    let failures = super::super::MAX_ATTEMPTS + 2;
    for step in 1..=steps {
        provider
            .client
            .fail_connects
            .store(failures, Ordering::SeqCst);
        let hook = Arc::new(TestAttemptHook::new(server.order.clone()));
        let mut rx = provider.start_step_under_seal(
            StepId(1),
            Arc::new(CallOptions::new(Vec::new())),
            CancellationToken::new(),
            None,
            None,
            None,
            0,
            Some(hook.clone()),
        );
        let mut events = Vec::new();
        while let Some(event) = rx.recv().await {
            events.push(event);
        }
        assert!(
            terminal_error_if_any(&events).is_none(),
            "{family:?}: {events:?}"
        );
        assert!(events.iter().any(|event| matches!(
            event,
            NormalizedEvent::Control(ProviderControl::Finished { retries_used, .. })
                if *retries_used == failures as u32
        )));
        let attempts = attempt_records(&events);
        assert_eq!(attempts.len(), failures + 1);
        for (ordinal, attempt) in attempts.iter().enumerate() {
            assert_eq!(attempt.attempt, ordinal as u32);
            let expected = if ordinal < failures {
                AttemptOutcome::ConnectFailed
            } else {
                AttemptOutcome::Complete
            };
            assert_eq!(attempt.outcome, expected);
        }
        let digests = attempt_digests(&events);
        assert!(digests.iter().all(|digest| digest == &digests[0]));
        assert_eq!(
            server.request_bodies().len(),
            step,
            "one request per completed step"
        );
        let settled = hook.finished.lock().unwrap();
        assert_eq!(settled.len(), failures + 1);
        assert_eq!(
            settled
                .iter()
                .filter(|(_, attempt, _)| attempt.sent_at_ms.is_some())
                .count(),
            1
        );
        let first_wait = waits.lock().unwrap()[(step - 1) * failures];
        let initial = if CODEX_FAMILIES.contains(&family) {
            5.0
        } else {
            2.0
        };
        assert!((initial * 0.8..=initial * 1.2).contains(&first_wait.as_secs_f64()));
    }
    assert_eq!(provider.family.render_calls.load(Ordering::SeqCst), steps);
    assert_eq!(waits.lock().unwrap().len(), steps * failures);
}

struct RefuseGzipFallback {
    fail_connects: Arc<AtomicUsize>,
    receipts: TestAttemptHook,
}

#[async_trait::async_trait]
impl broca_core::run::AttemptHook for RefuseGzipFallback {
    async fn before_send(
        &self,
        send: broca_core::run::PhysicalSend,
        cancel: CancellationToken,
    ) -> Result<AttemptId, ProviderError> {
        if send.send_index == 1 && !send.compressed {
            // The escape client does not carry the fixture's DNS override. Stop at the
            // next reservation, after observing which retry path chose that client.
            return Err(transport_error("stop before a second attempt can send"));
        }
        if send.send_index == 2 {
            self.fail_connects.store(1, Ordering::SeqCst);
        }
        self.receipts.before_send(send, cancel).await
    }

    async fn finished(
        &self,
        id: AttemptId,
        attempt: ModelAttempt,
        outcome: BillingAttemptOutcome,
        response: Option<AttemptEnvelope>,
    ) -> Result<(), ProviderError> {
        self.receipts.finished(id, attempt, outcome, response).await
    }
}

#[tokio::test]
async fn network_retry_keeps_ordinary_backoff_when_gzip_fallback_connect_fails() {
    let server = ScriptedServer::start(vec![ScriptResponse::Http {
        status: 415,
        headers: Vec::new(),
        body: b"",
    }])
    .await;
    let address: std::net::SocketAddr =
        server.url.strip_prefix("http://").unwrap().parse().unwrap();
    let client = ProviderHttpClient::resolving_anthropic_api_to(address, true);
    let mut request = PreparedHttpRequest::from(HttpRequest {
        method: HttpMethod::Post,
        url: format!("http://api.anthropic.com:{}/messages", address.port()),
        headers: Vec::new(),
        body: vec![b'x'; 100_000],
    });
    request.attempt_hook = Some(Arc::new(RefuseGzipFallback {
        fail_connects: client.fail_connects.clone(),
        receipts: TestAttemptHook::new(server.order.clone()),
    }));
    let digest = RequestDigest::of(&request.body);
    let waits = Arc::new(Mutex::new(Vec::new()));
    let (tx, mut rx) = mpsc::channel(32);
    let escapes = AtomicUsize::new(0);
    let (_, retries_used) = drive_step_attempts(
        &client,
        &Clock::default(),
        request,
        &digest,
        None,
        None,
        || SuccessAttemptNormalizer,
        &tx,
        &CancellationToken::new(),
        None,
        attempt_trace_cases::seal(),
        &RetryClock {
            virtual_waits: Some(waits.clone()),
            ..Default::default()
        },
        None,
        &escapes,
    )
    .await
    .unwrap_err();
    drop(tx);
    let mut events = Vec::new();
    while let Some(event) = rx.recv().await {
        events.push(event);
    }
    let attempts = attempt_records(&events);
    assert_eq!(attempts[0].outcome, AttemptOutcome::ConnectFailed);
    assert_eq!(attempts[1].outcome, AttemptOutcome::ProviderError);
    assert_eq!(
        server.request_header("content-encoding"),
        [Some("gzip".into())]
    );
    assert_eq!(retries_used, 1);
    assert_eq!(
        escapes.load(Ordering::SeqCst),
        1,
        "only ordinary backoff escapes the pool"
    );
    assert_eq!(waits.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn network_retry_recovers_generic_after_the_ordinary_attempt_limit() {
    assert_recovers(WireFamilyId::OpenAiChat, 1).await;
}

#[tokio::test]
async fn network_retry_recovers_responses_and_resets_for_the_next_step() {
    for family in CODEX_FAMILIES {
        assert_recovers(family, 2).await;
    }
}

#[tokio::test]
async fn network_retry_exhausts_at_thirty_minutes_without_sending() {
    for family in [
        WireFamilyId::OpenAiChat,
        CODEX_FAMILIES[0],
        CODEX_FAMILIES[1],
    ] {
        let server = ScriptedServer::start(Vec::new()).await;
        let mut provider = family_retry_test_provider(&server, family);
        provider.client.fail_connects.store(128, Ordering::SeqCst);
        let waits = use_virtual_retry_waits(&mut provider);
        provider.retry_clock.virtual_wait_overhead = Some(Duration::ZERO);
        let events = collect_step_events(&provider, CancellationToken::new(), None).await;
        let waits = waits.lock().unwrap();
        assert_eq!(
            waits.iter().sum::<Duration>(),
            Duration::from_secs(1800),
            "{family:?}"
        );
        assert!(waits.iter().all(|wait| *wait <= Duration::from_secs(60)));
        let attempts = attempt_records(&events);
        assert_eq!(attempts.len(), waits.len(), "no dial at the cutoff");
        assert!(attempts.len() > super::super::MAX_ATTEMPTS);
        for (ordinal, attempt) in attempts.iter().enumerate() {
            assert_eq!(attempt.attempt, ordinal as u32);
            assert_eq!(attempt.outcome, AttemptOutcome::ConnectFailed);
        }
        assert_eq!(provider.family.render_calls.load(Ordering::SeqCst), 1);
        assert!(server.request_bodies().is_empty());
        let digests = attempt_digests(&events);
        assert!(digests.iter().all(|digest| digest == &digests[0]));
        let error = terminal_error(&events);
        assert_eq!(error.class, ErrorClass::Transient);
        assert_eq!(error.provider_code.as_deref(), Some("connection_failed"));
    }
}

#[tokio::test]
async fn network_retry_does_not_spend_the_ordinary_budgets_before_a_500() {
    let server = ScriptedServer::start(vec![
        ScriptResponse::Http {
            status: 500,
            headers: Vec::new(),
            body: br#"{"error":{"message":"server refused"}}"#,
        };
        super::super::MAX_ATTEMPTS
    ])
    .await;
    let mut provider = retry_test_provider(&server, 0);
    let waits = use_virtual_retry_waits(&mut provider);
    let failures = 10;
    provider
        .client
        .fail_connects
        .store(failures, Ordering::SeqCst);
    let events = collect_step_events(&provider, CancellationToken::new(), None).await;
    assert_eq!(server.request_bodies().len(), super::super::MAX_ATTEMPTS);
    assert_eq!(terminal_error(&events).status, Some(500));
    let waits = waits.lock().unwrap();
    assert!(waits[..failures].iter().sum::<Duration>() > Duration::from_secs(240));
    let ordinary = &waits[failures..];
    assert_eq!(ordinary.len(), super::super::MAX_ATTEMPTS - 1);
    for (delay, nominal) in ordinary.iter().zip([2.0, 4.0, 8.0, 16.0, 30.0]) {
        assert!((nominal * 0.8..=nominal * 1.2).contains(&delay.as_secs_f64()));
    }
}

#[tokio::test(start_paused = true)]
async fn network_retry_cancel_interrupts_the_wait_without_model_deadlines() {
    use broca_protocol::provider::InFlightStep;

    let progress = Arc::new(Mutex::new(Some(InFlightStep {
        report_awaits: true,
        retry_awaits: None,
        step_id: StepId(1),
        started_at_ms: 1,
        attempt: 0,
        attempt_started_at_ms: 1,
        liveness: Default::default(),
        last_content_at_ms: None,
        max_content_gap_ms: None,
        max_content_gap_ended_at_ms: None,
        request: Default::default(),
    })));
    let cancel = CancellationToken::new();
    let (tx, mut rx) = mpsc::channel(8);
    let caller_deadline = Instant::now() + Duration::from_secs(60);
    let task = tokio::spawn({
        let progress = progress.clone();
        let cancel = cancel.clone();
        async move {
            let client = build_provider_http_client();
            client.fail_connects.store(128, Ordering::SeqCst);
            let mut request = PreparedHttpRequest::from(HttpRequest {
                method: HttpMethod::Post,
                url: "http://127.0.0.1:1/unused".into(),
                headers: Vec::new(),
                body: Vec::new(),
            });
            request.run_id = Some("run-retrying".into());
            let digest = RequestDigest::of(&request.body);
            drive_step_attempts(
                &client,
                &Clock::default(),
                request,
                &digest,
                None,
                None,
                || CountingNormalizer(Arc::new(AtomicUsize::new(0))),
                &tx,
                &cancel,
                Some(caller_deadline),
                StepSeal {
                    seal: None,
                    progress: Some(&progress),
                    step_id: StepId(1),
                    cache_ttl_ms: None,
                    first_attempt: 0,
                    route: broca_core::refusal_fallback::StepRoute::Source,
                    notes_sends: true,
                    stages_sends: false,
                },
                &RetryClock::default(),
                None,
                &AtomicUsize::new(0),
            )
            .await
        }
    });
    let target = super::super::MAX_ATTEMPTS as u32 + 2;
    loop {
        rx.recv()
            .await
            .expect("step ended before reaching the extended network wait");
        let progress = progress.lock().unwrap();
        let step = progress.as_ref().unwrap();
        if step.retry_awaits.as_ref().and_then(|wait| wait.attempt) == Some(target) {
            assert_eq!(step.liveness.phase.as_ref().unwrap().as_str(), "retrying");
            assert!(step.liveness.idle_deadline_ms.is_none());
            assert!(step.liveness.content_deadline_ms.is_none());
            break;
        }
    }
    let cancelled_at = Instant::now();
    assert!(cancelled_at > caller_deadline);
    cancel.cancel();
    let (events, retries_used) = task.await.unwrap().unwrap();
    assert!(events.is_empty());
    assert_eq!(retries_used, 0);
    assert_eq!(
        Instant::now(),
        cancelled_at,
        "cancel must not wait for the backoff timer"
    );
    assert!(progress
        .lock()
        .unwrap()
        .as_ref()
        .unwrap()
        .retry_awaits
        .is_none());
}

/// A whole step that can't connect says so in its run status each time it waits.
#[tokio::test]
async fn a_step_that_cant_connect_says_it_waits_for_the_network() {
    let server = ScriptedServer::start(Vec::new()).await;
    let mut provider = retry_test_provider(&server, 0);
    provider.client.fail_connects.store(128, Ordering::SeqCst);
    let _waits = use_virtual_retry_waits(&mut provider);
    provider.retry_clock.virtual_wait_overhead = Some(Duration::ZERO);
    let progress = Arc::new(Mutex::new(Some(broca_protocol::provider::InFlightStep {
        report_awaits: true,
        retry_awaits: None,
        step_id: StepId(1),
        started_at_ms: 1,
        attempt: 0,
        attempt_started_at_ms: 1,
        liveness: Default::default(),
        last_content_at_ms: None,
        max_content_gap_ms: None,
        max_content_gap_ended_at_ms: None,
        request: Default::default(),
    })));
    let mut opts = CallOptions::new(Vec::new());
    opts.step_context = Some(StepContext {
        run_id: "r1".into(),
        step_index: 1,
        session_address: None,
        credential_id: None,
        account_ref: None,
        max_output_tokens: None,
    });
    let mut rx = broca_core::Provider::step_with_runtime(
        &provider,
        StepId(1),
        Arc::new(opts),
        broca_core::provider::StepRuntime {
            cancel: CancellationToken::new(),
            deadline: None,
            seal: None,
            progress: Some(progress),
            first_attempt: 0,
            attempt_hook: None,
            before_attempt: None,
        },
    )
    .await;
    let mut waits = 0;
    while let Some(event) = rx.recv().await {
        if let NormalizedEvent::Display(DisplayEvent::RunStatus {
            awaits: Some(awaits),
            ..
        }) = event
        {
            waits += 1;
            assert_eq!(
                serde_json::to_value(awaits).unwrap()["message"],
                serde_json::json!({"text": "Waiting for the network.", "from": "runner"})
            );
        }
    }
    assert!(waits > super::super::MAX_ATTEMPTS, "{waits}");
}
