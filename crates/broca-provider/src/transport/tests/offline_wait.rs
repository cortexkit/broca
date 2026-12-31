//! Whole steps on a computer without a network. Time is Tokio's paused clock, and nothing
//! connects to a real host: a scripted dialler says whether there is a network.

use super::*;
use crate::transport::{
    network::{no_proxy, Dial, Network},
    provider_client_builder, request_gzip,
};
use broca_core::{provider::BeforeAttempt, ShutdownSeal};

#[path = "lost_connection.rs"]
pub(in crate::transport) mod lost_connection;

/// Which hosts can be reached, from when on.
#[derive(Clone)]
struct Reachable {
    /// From when on the provider's own host, and any other one, can be reached.
    provider_at: Option<Instant>,
    others_at: Option<Instant>,
    /// Called when a host is reached: the outage is over for the requests too.
    back: Arc<dyn Fn() + Send + Sync>,
    dials: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl Dial for Reachable {
    async fn connects(&self, host: &str, _: u16) -> bool {
        self.dials.fetch_add(1, Ordering::SeqCst);
        let at = if host == "api.anthropic.com" {
            self.provider_at
        } else {
            self.others_at
        };
        let reached = at.is_some_and(|at| Instant::now() >= at);
        if reached {
            (self.back)();
        }
        reached
    }
}

/// Notes when the transport asks for a token that is valid now, as it does before each attempt.
#[derive(Default)]
struct AskedForToken(Mutex<Vec<Instant>>);

impl crate::transport::CredentialRefresher for AskedForToken {
    fn refresh_rejected(
        &self,
        _: u16,
    ) -> crate::credential_refresh::RefreshFuture<'_, crate::credential_refresh::RefreshedCredential>
    {
        unreachable!("no request is refused")
    }

    fn refresh_expiring(
        &self,
    ) -> crate::credential_refresh::ExpiringRefreshFuture<
        '_,
        crate::credential_refresh::RefreshedCredential,
    > {
        self.0.lock().unwrap().push(Instant::now());
        Box::pin(async { crate::credential_refresh::ExpiringRefresh::Unavailable })
    }
}

/// A provider that can't be connected to, on a computer whose network is as `Reachable` says.
struct Offline {
    provider: LiveProvider<RetryTestFamily>,
    server: ScriptedServer,
    asked: Arc<AskedForToken>,
    dials: Arc<AtomicUsize>,
    started: Instant,
    run: &'static str,
}

const MINUTE: Duration = Duration::from_secs(60);

impl Offline {
    /// The network comes back after `others` for every host but the provider's, whose requests
    /// go through again after `provider`. Without a time it stays away.
    async fn new(provider: Option<Duration>, others: Option<Duration>) -> Self {
        let server = ScriptedServer::start(vec![success()]).await;
        let port = server.url.rsplit(':').next().unwrap().to_owned();
        let address = format!("127.0.0.1:{port}").parse().unwrap();
        let mut test = retry_test_provider_at(format!("http://api.anthropic.com:{port}"));
        test.client = ProviderHttpClient::resolving_anthropic_api_to(address, false);
        test.client
            .fail_connects
            .store(usize::MAX, Ordering::SeqCst);
        let started = Instant::now();
        let dials = Arc::new(AtomicUsize::new(0));
        let fail_connects = Arc::clone(&test.client.fail_connects);
        test.client.network = Arc::new(Network::new(
            Reachable {
                provider_at: provider.map(|after| started + after),
                others_at: others.map(|after| started + after),
                back: Arc::new(move || {
                    if provider.is_some() {
                        fail_connects.store(0, Ordering::SeqCst);
                        // From here on real sockets are used, which the paused clock would run
                        // away from.
                        tokio::time::resume();
                    }
                }),
                dials: Arc::clone(&dials),
            },
            no_proxy(),
        ));
        let asked = Arc::new(AskedForToken::default());
        Self {
            provider: test.with_credential_refresher(asked.clone()),
            server,
            asked,
            dials,
            started,
            run: "r1",
        }
    }

    async fn step(&self, seal: ShutdownSeal, cancel: CancellationToken) -> Step {
        let opts = CallOptions::new(Vec::new());
        Step::start(&self.provider, self.run, opts, seal, cancel).await
    }
}

pub(in crate::transport) struct Step {
    events: mpsc::Receiver<NormalizedEvent>,
    progress: broca_core::provider::LiveStepProgress,
}

pub(in crate::transport) struct NoNetworkWait;

#[async_trait::async_trait]
impl BeforeAttempt for NoNetworkWait {
    async fn check(&self) -> Result<(), ProviderError> {
        Ok(())
    }

    fn allows_network_wait(&self) -> bool {
        false
    }
}

impl Step {
    /// Starts a step as a run does, whose status can be read while it goes on.
    pub(in crate::transport) async fn start(
        provider: &impl broca_core::Provider,
        run: &str,
        opts: CallOptions,
        seal: ShutdownSeal,
        cancel: CancellationToken,
    ) -> Self {
        Self::start_with_gate(provider, run, opts, seal, cancel, None).await
    }

    pub(in crate::transport) async fn start_with_gate(
        provider: &impl broca_core::Provider,
        run: &str,
        mut opts: CallOptions,
        seal: ShutdownSeal,
        cancel: CancellationToken,
        before_attempt: Option<Arc<dyn BeforeAttempt>>,
    ) -> Self {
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
        opts.step_context = Some(StepContext {
            run_id: run.into(),
            step_index: 1,
            session_address: None,
            credential_id: None,
            account_ref: None,
            max_output_tokens: None,
        });
        let events = broca_core::Provider::step_with_runtime(
            provider,
            StepId(1),
            Arc::new(opts),
            broca_core::provider::StepRuntime {
                cancel,
                deadline: None,
                seal: Some(seal),
                progress: Some(progress.clone()),
                first_attempt: 0,
                attempt_hook: None,
                before_attempt,
            },
        )
        .await;
        Self { events, progress }
    }

    /// Every event until the step ends.
    pub(in crate::transport) async fn ended(mut self) -> Vec<NormalizedEvent> {
        let mut events = Vec::new();
        while let Some(event) = self.events.recv().await {
            events.push(event);
        }
        events
    }

    /// Reads events until the step says that it waits for a network; that wait and the number
    /// of attempts before it.
    async fn waits(&mut self) -> (serde_json::Value, usize) {
        let mut attempts = 0;
        loop {
            match self.events.recv().await.expect("the step goes on") {
                NormalizedEvent::Control(ProviderControl::AttemptFinished { .. }) => attempts += 1,
                NormalizedEvent::Display(DisplayEvent::RunStatus {
                    awaits: Some(awaits),
                    ..
                }) => {
                    let awaits = serde_json::to_value(awaits).unwrap();
                    if awaits["reason"] == "no_network" {
                        return (awaits, attempts);
                    }
                }
                _ => {}
            }
        }
    }
}

fn success() -> ScriptResponse {
    ScriptResponse::Http {
        status: 200,
        headers: Vec::new(),
        body: b"success",
    }
}

pub(in crate::transport) fn chat() -> ShutdownSeal {
    ShutdownSeal::default().waiting_out_outages()
}

/// The waits a step showed, as their status said them.
pub(in crate::transport) fn awaits(events: &[NormalizedEvent]) -> Vec<serde_json::Value> {
    events
        .iter()
        .filter_map(|event| match event {
            NormalizedEvent::Display(DisplayEvent::RunStatus {
                awaits: Some(awaits),
                ..
            }) => Some(serde_json::to_value(awaits).unwrap()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn https_connect_failure_ends_without_waiting_when_the_request_opts_out() {
    for opt_out in [true, false] {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let hello = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            // End the handshake before it can carry a model request.
            socket.read_u8().await.unwrap()
        });
        let mut provider =
            retry_test_provider_at(format!("https://provider.example:{}", address.port()));
        provider.client = ProviderHttpClient::build(
            move || {
                provider_client_builder()
                    .no_proxy()
                    .resolve("provider.example", address)
            },
            request_gzip::RequestGzipPolicy::isolated(false),
        );
        let dials = Arc::new(AtomicUsize::new(0));
        provider.client.network = Arc::new(Network::new(
            Reachable {
                provider_at: None,
                others_at: None,
                back: Arc::new(|| unreachable!("both network probes fail")),
                dials: dials.clone(),
            },
            no_proxy(),
        ));
        let before_attempt = opt_out.then(|| Arc::new(NoNetworkWait) as Arc<dyn BeforeAttempt>);
        let cancel = CancellationToken::new();
        let mut step = Step::start_with_gate(
            &provider,
            "r1",
            CallOptions::new(Vec::new()),
            chat(),
            cancel.clone(),
            before_attempt,
        )
        .await;
        let guard = Duration::from_secs(5);
        if opt_out {
            let events = tokio::time::timeout(guard, step.ended())
                .await
                .expect("an opted-out connect failure must end instead of waiting");
            assert!(awaits(&events).is_empty());
            assert_eq!(dials.load(Ordering::SeqCst), 0);
            let attempts = attempt_records(&events);
            let [attempt] = attempts.as_slice() else {
                panic!("expected one failed attempt: {attempts:?}");
            };
            assert_eq!(attempt.attempt, 0);
            assert_eq!(attempt.outcome, AttemptOutcome::ConnectFailed);
            assert_eq!(attempt.transport.as_deref(), Some("https"));
            assert_eq!(attempt.http_status, None);
            let Some(NormalizedEvent::Control(ProviderControl::Error {
                error,
                retries_used,
            })) = events.last()
            else {
                panic!("expected a terminal connection error: {events:?}");
            };
            assert_eq!(*retries_used, 0);
            assert_eq!(error.class, ErrorClass::Transient);
            assert_eq!(error.provider_code.as_deref(), Some("connection_failed"));
        } else {
            let (awaits, attempts) = tokio::time::timeout(guard, step.waits())
                .await
                .expect("the default request must wait for the offline network");
            assert_eq!(attempts, 1);
            assert_eq!(awaits["reason"], "no_network");
            assert!(dials.load(Ordering::SeqCst) > 0);
            cancel.cancel();
            assert!(terminal_error_if_any(&step.ended().await).is_none());
        }
        // A TLS handshake record reached the peer in both cases; this is not a fake connect error.
        assert_eq!(
            tokio::time::timeout(guard, hello).await.unwrap().unwrap(),
            22
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_step_waits_out_an_outage_and_its_request_goes_out_at_once_after_it() {
    const RUN: &str = "r-waits-out-an-outage";
    let outage = 31 * MINUTE;
    let offline = Offline {
        run: RUN,
        ..Offline::new(Some(outage), Some(outage)).await
    };
    // The step runs in a task of its own, so its lines are told apart by the run they name.
    let logs = broca_test_support::LogCapture::observe(|event| {
        event.fields.get("run_id").is_some_and(|run| run == RUN)
            && event.message().starts_with("a model step")
    });
    let events = offline.step(chat(), Default::default()).await.ended().await;
    let took = offline.started.elapsed();
    assert!(
        (outage..outage + Duration::from_secs(20)).contains(&took),
        "{took:?}"
    );
    assert!(terminal_error_if_any(&events).is_none(), "{events:?}");
    // One attempt found no network, one succeeded, and none was made in between.
    let attempts = attempt_records(&events);
    let outcomes: Vec<_> = attempts.iter().map(|attempt| &attempt.outcome).collect();
    assert_eq!(
        outcomes,
        [&AttemptOutcome::ConnectFailed, &AttemptOutcome::Complete]
    );
    assert_eq!(attempts[1].attempt, 1);
    let digests = attempt_digests(&events);
    assert_eq!(digests[0], digests[1], "the bytes rendered at first");
    assert_eq!(offline.server.request_bodies().len(), 1);
    assert_eq!(
        offline.provider.family.render_calls.load(Ordering::SeqCst),
        1
    );
    // The token is asked for again when the request goes out, not with the first attempt only.
    let asked = offline.asked.0.lock().unwrap().clone();
    assert_eq!(asked.len(), 2);
    assert!(asked[1] - asked[0] >= outage);
    // The status names no time: nobody knows one.
    let awaits = awaits(&events);
    assert_eq!(awaits.len(), 1, "{awaits:?}");
    let since_ms = awaits[0]["since_ms"].clone();
    assert!(since_ms.as_u64().is_some_and(|since| since > 1));
    assert_eq!(
        awaits[0],
        serde_json::json!({
            "party": "runner", "reason": "no_network", "since_ms": since_ms,
            "message": {"text": "Waiting for the network.", "from": "runner"},
        })
    );
    let lines: Vec<_> = logs
        .events()
        .iter()
        .map(|event| event.message().to_owned())
        .collect();
    assert_eq!(
        lines,
        [
            "a model step waits until this computer has a network",
            "a model step stopped waiting for a network"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_provider_that_alone_is_out_of_reach_ends_the_step_after_thirty_minutes() {
    let offline = Offline::new(None, Some(Duration::ZERO)).await;
    let events = offline.step(chat(), Default::default()).await.ended().await;
    assert_eq!(offline.started.elapsed(), 30 * MINUTE);
    let error = terminal_error(&events);
    assert_eq!(error.class, ErrorClass::Transient);
    assert_eq!(error.provider_code.as_deref(), Some("connection_failed"));
    let awaits = awaits(&events);
    assert!(awaits.len() > super::super::MAX_ATTEMPTS, "{awaits:?}");
    for awaits in &awaits {
        assert_eq!(awaits["reason"], "provider_retry");
        assert!(awaits["next_ms"].is_u64(), "{awaits}");
    }
}

/// The time without a network doesn't count, and the provider gets its whole time after it.
#[tokio::test(start_paused = true)]
async fn the_thirty_minutes_start_anew_once_there_is_a_network() {
    let offline = Offline::new(None, Some(60 * MINUTE)).await;
    let events = offline.step(chat(), Default::default()).await.ended().await;
    let took = offline.started.elapsed();
    assert!(
        (90 * MINUTE..91 * MINUTE).contains(&took),
        "an hour without a network, then thirty minutes: {took:?}"
    );
    assert!(terminal_error(&events)
        .message
        .contains("connection failed"));
    let reasons: Vec<_> = awaits(&events)
        .iter()
        .map(|awaits| awaits["reason"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(reasons[0], "no_network");
    assert!(reasons[1..].iter().all(|reason| reason == "provider_retry"));
}

#[tokio::test(start_paused = true)]
async fn an_hour_without_a_network_makes_no_attempt_and_a_cancel_ends_it_at_once() {
    let offline = Offline::new(None, None).await;
    let cancel = CancellationToken::new();
    let mut step = offline.step(chat(), cancel.clone()).await;
    assert_eq!(step.waits().await.1, 1, "the attempt that found no network");
    {
        let live = step.progress.lock().unwrap();
        let live = live.as_ref().unwrap();
        assert!(live.retry_awaits.is_some(), "run.status shows the wait");
        // No time limit of a request runs while none is out.
        assert_eq!(live.liveness.idle_deadline_ms, None);
        assert_eq!(live.liveness.content_deadline_ms, None);
    }
    // Between two of its questions.
    tokio::time::sleep(60 * MINUTE + Duration::from_secs(7)).await;
    assert!(step.events.try_recv().is_err(), "nothing happens meanwhile");
    let dials = offline.dials.load(Ordering::SeqCst);
    assert!(
        (480..=484).contains(&dials),
        "two hosts every 15 s: {dials}"
    );
    let cancelled = Instant::now();
    cancel.cancel();
    let progress = step.progress.clone();
    let events = step.ended().await;
    assert_eq!(Instant::now(), cancelled, "the cancel is heard at once");
    assert!(attempt_records(&events).is_empty());
    assert!(terminal_error_if_any(&events).is_none(), "{events:?}");
    let live = progress.lock().unwrap();
    assert!(live.as_ref().unwrap().retry_awaits.is_none());
}

/// A restart takes the waiting step back. The network that comes back afterwards doesn't send
/// its request any more: the run sends the step again after the restart.
#[tokio::test(start_paused = true)]
async fn a_step_taken_back_while_it_waits_never_sends_its_request() {
    let offline = Offline::new(None, Some(10 * MINUTE)).await;
    let seal = chat();
    let mut step = offline.step(seal.clone(), Default::default()).await;
    step.waits().await;
    let asked = Instant::now();
    seal.take_back_unsent().await;
    assert_eq!(Instant::now(), asked, "nothing has to end first");
    tokio::time::sleep(11 * MINUTE).await;
    let mut events = Vec::new();
    while let Ok(event) = step.events.try_recv() {
        events.push(event);
    }
    assert!(attempt_records(&events).is_empty());
    assert!(offline.server.request_bodies().is_empty());
}

/// The shutdown seal of a hand stop ends the wait too, with no attempt to hand over.
#[tokio::test(start_paused = true)]
async fn the_shutdown_seal_finds_no_attempt_in_flight() {
    let offline = Offline::new(None, None).await;
    let seal = chat();
    let mut step = offline.step(seal.clone(), Default::default()).await;
    step.waits().await;
    let asked = Instant::now();
    assert!(!seal.seal_and_wait(MINUTE).await);
    assert_eq!(Instant::now(), asked);
}

/// Behind a proxy a step waits out an outage as any other. The time runs as soon as the proxy can
/// be reached, or only the common host: then the computer has a network, and the proxy or the
/// provider is what is missing.
#[tokio::test(start_paused = true)]
async fn a_proxied_step_waits_only_while_neither_the_proxy_nor_the_common_host_answers() {
    let behind_a_proxy = |proxy: bool, common: bool| async move {
        let mut offline = Offline::new(None, None).await;
        offline.provider.client.network = Arc::new(Network::new(
            OnlyThese { proxy, common },
            Box::new(|_| Some(("proxy.example".to_owned(), 3128))),
        ));
        offline
    };
    let offline = behind_a_proxy(false, false).await;
    let mut step = offline.step(chat(), Default::default()).await;
    assert_eq!(step.waits().await.1, 1, "the attempt that found no network");
    tokio::time::sleep(60 * MINUTE).await;
    assert!(step.events.try_recv().is_err(), "still waiting");

    for (proxy, common) in [(true, false), (false, true)] {
        let offline = behind_a_proxy(proxy, common).await;
        let events = offline.step(chat(), Default::default()).await.ended().await;
        assert_eq!(offline.started.elapsed(), 30 * MINUTE);
        assert_eq!(terminal_error(&events).class, ErrorClass::Transient);
    }
}

/// Reaches the proxy or the common host, and must not be asked for another one.
struct OnlyThese {
    proxy: bool,
    common: bool,
}

#[async_trait::async_trait]
impl Dial for OnlyThese {
    async fn connects(&self, host: &str, port: u16) -> bool {
        match (host, port) {
            ("proxy.example", 3128) => self.proxy,
            ("models.cortexkit.io", 443) => self.common,
            other => panic!("asked for {other:?}"),
        }
    }
}

/// A one-shot run and a model server at home get the plain thirty minutes, and nobody is asked
/// about the network.
#[tokio::test(start_paused = true)]
async fn thirty_minutes_hold_without_a_question_for_one_shots_and_local_servers() {
    for case in ["one_shot", "local"] {
        let mut offline = Offline::new(None, None).await;
        let mut seal = chat();
        match case {
            "one_shot" => seal = ShutdownSeal::default(),
            _ => {
                Arc::make_mut(&mut offline.provider.frozen).base_url =
                    Some("http://127.0.0.1:9".into());
            }
        }
        let started = Instant::now();
        let events = offline.step(seal, Default::default()).await.ended().await;
        assert_eq!(started.elapsed(), 30 * MINUTE, "{case}");
        assert_eq!(
            terminal_error(&events).provider_code.as_deref(),
            Some("connection_failed"),
            "{case}"
        );
        assert_eq!(offline.dials.load(Ordering::SeqCst), 0, "{case}");
    }
}

/// Says that no host can be reached, and stops the step that asks.
struct NobodyToAsk {
    asked: Arc<AtomicUsize>,
    stop: CancellationToken,
}

#[async_trait::async_trait]
impl Dial for NobodyToAsk {
    async fn connects(&self, _: &str, _: u16) -> bool {
        self.asked.fetch_add(1, Ordering::SeqCst);
        self.stop.cancel();
        false
    }
}

/// Whoever showed the refused certificate could be reached, so this is no outage: nobody is asked
/// about the network, and the step keeps the two minutes of a refused certificate although the
/// answer would be that there is no network.
#[tokio::test]
async fn a_refused_certificate_is_no_outage_even_when_no_host_can_be_reached() {
    let port = super::certificate::untrusted_server()
        .rsplit(':')
        .next()
        .unwrap()
        .to_owned();
    let mut offline = Offline::new(None, None).await;
    let provider = &mut offline.provider;
    // A name that isn't local, or the question wouldn't be asked anyway.
    Arc::make_mut(&mut provider.frozen).base_url =
        Some(format!("https://api.anthropic.com:{port}"));
    provider.client = ProviderHttpClient::resolving_anthropic_api_to(
        format!("127.0.0.1:{port}").parse().unwrap(),
        false,
    );
    let asked = Arc::new(AtomicUsize::new(0));
    let stop = CancellationToken::new();
    provider.client.network = Arc::new(Network::new(
        NobodyToAsk {
            asked: Arc::clone(&asked),
            stop: stop.clone(),
        },
        no_proxy(),
    ));
    let waits = use_virtual_retry_waits(provider);
    provider.retry_clock.virtual_wait_overhead = Some(Duration::ZERO);

    let events = offline.step(chat(), stop).await.ended().await;
    assert_eq!(
        asked.load(Ordering::SeqCst),
        0,
        "a refused certificate made the step ask whether there is a network"
    );
    let error = terminal_error(&events);
    assert_eq!(error.provider_code.as_deref(), Some("tls_untrusted"));
    assert_eq!(error.class, ErrorClass::Permanent);
    assert_eq!(waits.lock().unwrap().iter().sum::<Duration>(), 2 * MINUTE);
    let awaits = awaits(&events);
    assert!(!awaits.is_empty());
    for awaits in &awaits {
        assert_eq!(awaits["reason"], "provider_retry", "{awaits}");
    }
}
