//! A run's check on its HTTP client: asked right before every request, again after a journal
//! reservation, and never about a request that is already on its way. `websocket_send_check.rs`
//! tests the same check on Responses websockets.

use super::*;
use crate::families::anthropic_frozen_config;
use broca_core::{
    provider::{BeforeAttempt, StepRuntime},
    run::{AttemptHook, PhysicalSend},
    Provider, ShutdownSeal, WarmFailure, WarmSent,
};
use broca_records::record::AttemptSent;

pub(in crate::transport) type Order = Arc<Mutex<Vec<&'static str>>>;

pub(in crate::transport) fn withdrawn() -> ProviderError {
    serde_json::from_value(serde_json::json!({
        "class": "transient",
        "message": "The model list was withdrawn. The next request was not sent.",
        "provider_code": "catalog_withdrawn",
        "cause": "example_cause",
    }))
    .unwrap()
}

/// Says yes to the first `yes` questions and no to every later one.
pub(in crate::transport) struct YesFor {
    yes: usize,
    asked: AtomicUsize,
    order: Order,
}

impl YesFor {
    pub(in crate::transport) fn new(yes: usize, order: &Order) -> Arc<Self> {
        Arc::new(Self {
            yes,
            asked: AtomicUsize::new(0),
            order: order.clone(),
        })
    }
}

#[async_trait::async_trait]
impl BeforeAttempt for YesFor {
    async fn check(&self) -> Result<(), ProviderError> {
        tokio::task::yield_now().await;
        self.order.lock().unwrap().push("check");
        if self.asked.fetch_add(1, Ordering::SeqCst) < self.yes {
            Ok(())
        } else {
            Err(withdrawn())
        }
    }
}

/// One reservation, and how it was closed.
type Entry = (AttemptId, PhysicalSend, Option<AttemptEnvelope>);

/// Journals steps and warms alike, as a reader would find them: an entry without a close is open.
pub(in crate::transport) struct Journal {
    order: Order,
    entries: Mutex<Vec<Entry>>,
    /// How each step's attempt had ended when its reservation was closed.
    ended: Mutex<Vec<AttemptOutcome>>,
}

impl Journal {
    pub(in crate::transport) fn new(order: &Order) -> Arc<Self> {
        Arc::new(Self {
            order: order.clone(),
            entries: Default::default(),
            ended: Default::default(),
        })
    }

    fn close(&self, id: AttemptId, envelope: AttemptEnvelope) {
        self.order.lock().unwrap().push("closed");
        let mut entries = self.entries.lock().unwrap();
        let entry = entries.iter_mut().find(|entry| entry.0 == id).unwrap();
        assert!(entry.2.is_none(), "a reservation is closed once");
        entry.2 = Some(envelope);
    }

    /// The closes in reservation order, read back from their serialized records.
    pub(in crate::transport) fn closes(&self) -> Vec<AttemptEnvelope> {
        let entries = self.entries.lock().unwrap();
        entries
            .iter()
            .map(|(_, _, close)| {
                let close = close.as_ref().expect("no reservation stays open");
                serde_json::from_value(serde_json::to_value(close).unwrap())
                    .expect("the close is a valid record")
            })
            .collect()
    }
}

#[async_trait::async_trait]
impl AttemptHook for Journal {
    async fn before_send(
        &self,
        send: PhysicalSend,
        _cancel: CancellationToken,
    ) -> Result<AttemptId, ProviderError> {
        self.order.lock().unwrap().push("reserved");
        let id = broca_core::attempt_id::mint_attempt_id().unwrap();
        let mut entries = self.entries.lock().unwrap();
        entries.push((id.clone(), send, None));
        Ok(id)
    }

    async fn finished(
        &self,
        id: AttemptId,
        attempt: ModelAttempt,
        outcome: BillingAttemptOutcome,
        response: Option<AttemptEnvelope>,
    ) -> Result<(), ProviderError> {
        let response = response.unwrap();
        self.ended.lock().unwrap().push(attempt.outcome.clone());
        self.close(
            id,
            AttemptEnvelope {
                sent: match (attempt.sent_at_ms, response.sent) {
                    (Some(_), AttemptSent::Unknown) => AttemptSent::Yes,
                    (_, said) => said,
                },
                outcome,
                sent_at_ms: attempt.sent_at_ms,
                http_status: attempt.http_status,
                response_bytes: attempt.response_body_len,
                ..response
            },
        );
        Ok(())
    }

    async fn warm_finished(
        &self,
        id: AttemptId,
        envelope: AttemptEnvelope,
        sent: Option<WarmSent>,
        _warm_body_sha256: String,
    ) -> Result<(), ProviderError> {
        assert_eq!(
            sent.is_some(),
            envelope.outcome == BillingAttemptOutcome::Complete
        );
        self.close(id, envelope);
        Ok(())
    }
}

/// The journal is told that a request held back after its reservation was cancelled, never that
/// the provider answered it with an error.
#[tokio::test]
async fn a_no_after_the_reservation_tells_the_journal_the_attempt_was_cancelled() {
    let server = ScriptedServer::start(vec![]).await;
    let mut provider = retry_test_provider(&server, 0);
    let check = YesFor::new(1, &server.order);
    provider.client = provider.client.clone().with_send_check(check);
    let journal = Journal::new(&server.order);
    let events = step(
        &provider,
        CallOptions::new(vec![]),
        Some(journal.clone()),
        CancellationToken::new(),
    )
    .await;
    assert_blocked(&events, 0);
    assert_eq!(*journal.ended.lock().unwrap(), [AttemptOutcome::Cancelled]);
}

/// Closed as never sent: nothing a reader could take for a request that may have been billed.
pub(in crate::transport) fn assert_never_sent(close: &AttemptEnvelope) {
    let finished_at_ms = close.finished_at_ms;
    assert_eq!(
        *close,
        AttemptEnvelope {
            sent: AttemptSent::No,
            outcome: BillingAttemptOutcome::Cancelled,
            finished_at_ms,
            ..Default::default()
        }
    );
}

pub(super) fn answer(status: u16, body: &'static [u8]) -> ScriptResponse {
    ScriptResponse::Http {
        status,
        headers: vec![],
        body,
    }
}

pub(in crate::transport) async fn step<F: WireFamily + 'static>(
    provider: &LiveProvider<F>,
    opts: CallOptions,
    journal: Option<Arc<Journal>>,
    cancel: CancellationToken,
) -> Vec<NormalizedEvent> {
    sealed_step(provider, opts, journal, cancel, None).await
}

async fn sealed_step<F: WireFamily + 'static>(
    provider: &LiveProvider<F>,
    opts: CallOptions,
    journal: Option<Arc<Journal>>,
    cancel: CancellationToken,
    seal: Option<ShutdownSeal>,
) -> Vec<NormalizedEvent> {
    let mut stream = provider
        .step_with_runtime(
            StepId(1),
            Arc::new(opts),
            StepRuntime {
                cancel,
                seal,
                attempt_hook: journal.map(|journal| journal as Arc<dyn AttemptHook>),
                ..before_attempt_tests::runtime(None)
            },
        )
        .await;
    let mut events = Vec::new();
    while let Some(event) = stream.recv().await {
        events.push(event);
    }
    events
}

/// The step ended with exactly the check's error, after `retries` retries.
pub(in crate::transport) fn assert_blocked(events: &[NormalizedEvent], retries: u32) {
    let errors: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            NormalizedEvent::Control(ProviderControl::Error {
                error,
                retries_used,
            }) => Some((error, *retries_used)),
            _ => None,
        })
        .collect();
    assert_eq!(errors, [(&withdrawn(), retries)]);
}

/// A step against `script` whose check says yes `yes` times. Returns its events, the order of
/// what happened and how often the transport waited to retry.
async fn http_step(
    script: Vec<ScriptResponse>,
    yes: usize,
    journaled: bool,
) -> (
    Vec<NormalizedEvent>,
    Vec<&'static str>,
    usize,
    Vec<AttemptEnvelope>,
) {
    let server = ScriptedServer::start(script).await;
    let mut provider = retry_test_provider(&server, 0);
    let waits = use_virtual_retry_waits(&mut provider);
    let journal = Journal::new(&server.order);
    provider.client = provider
        .client
        .clone()
        .with_send_check(YesFor::new(yes, &server.order));
    let events = step(
        &provider,
        CallOptions::new(vec![]),
        journaled.then(|| journal.clone()),
        CancellationToken::new(),
    )
    .await;
    let order = server.order.lock().unwrap().clone();
    let waited = waits.lock().unwrap().len();
    (events, order, waited, journal.closes())
}

#[tokio::test]
async fn every_attempt_is_checked_before_it_starts_and_again_after_its_reservation() {
    let script = || {
        vec![
            answer(503, b"busy"),
            answer(503, b"busy"),
            answer(200, b"ok"),
        ]
    };
    let (events, order, waited, _) = http_step(script(), usize::MAX, false).await;
    assert!(terminal_error_if_any(&events).is_none(), "{events:?}");
    assert_eq!(order, ["check", "write"].repeat(3));
    assert_eq!(waited, 2);

    let (events, order, _, closes) = http_step(script(), usize::MAX, true).await;
    assert!(terminal_error_if_any(&events).is_none(), "{events:?}");
    assert_eq!(
        order,
        ["check", "reserved", "check", "write", "closed"].repeat(3)
    );
    assert!(closes.iter().all(|close| close.sent == AttemptSent::Yes));
}

/// Both without and with a journal: no request, no reservation, no attempt record, no wait.
#[tokio::test]
async fn a_no_before_the_attempt_sends_and_reserves_nothing() {
    for journaled in [false, true] {
        let (events, order, waited, closes) = http_step(vec![], 0, journaled).await;
        assert_blocked(&events, 0);
        assert!(attempt_records(&events).is_empty(), "{events:?}");
        assert_eq!(order, ["check"]);
        assert_eq!(waited, 0);
        assert!(closes.is_empty());
    }
}

/// The reservation outlasts the permission. The request is not sent, the reservation is closed
/// as never sent, and neither an ordinary retry nor the wait for a network follows.
#[tokio::test]
async fn a_no_after_the_reservation_closes_it_as_never_sent() {
    let (events, order, waited, closes) = http_step(vec![], 1, true).await;
    assert_blocked(&events, 0);
    assert!(attempt_records(&events).is_empty(), "{events:?}");
    assert_eq!(order, ["check", "reserved", "check", "closed"]);
    assert_eq!(waited, 0);
    assert_eq!(closes.len(), 1);
    assert_never_sent(&closes[0]);
}

#[tokio::test]
async fn a_no_during_the_backoff_stops_the_retry_and_keeps_the_sent_attempt() {
    for (journaled, yes) in [(false, 1), (true, 2), (true, 3)] {
        let (events, order, waited, closes) =
            http_step(vec![answer(503, b"busy")], yes, journaled).await;
        assert_blocked(&events, 0);
        let sends = order.iter().filter(|event| **event == "write").count();
        assert_eq!((sends, waited), (1, 1), "{order:?}");
        let records = attempt_records(&events);
        assert_eq!(records.len(), 1, "{records:?}");
        assert_eq!(records[0].http_status, Some(503));
        if journaled {
            assert_eq!(closes[0].http_status, Some(503));
            assert_eq!(closes[0].sent, AttemptSent::Yes);
            // The second reservation exists only when the check before it still said yes.
            assert_eq!(closes.len(), yes - 1);
            closes[1..].iter().for_each(assert_never_sent);
        }
    }
}

/// The attempt after a broken connection goes through a client built for it alone, which must
/// ask the same check.
#[tokio::test]
async fn the_http1_client_asks_the_same_check() {
    for (yes, sent) in [(usize::MAX, 2), (1, 1)] {
        let server =
            ScriptedServer::start(vec![ScriptResponse::Disconnect, answer(200, b"ok")]).await;
        let mut provider = retry_test_provider(&server, 0);
        use_virtual_retry_waits(&mut provider);
        let check = YesFor::new(yes, &server.order);
        provider.client = provider.client.clone().with_send_check(check.clone());
        let events = step(
            &provider,
            CallOptions::new(vec![]),
            None,
            CancellationToken::new(),
        )
        .await;
        assert_eq!(provider.escape_client_builds.load(Ordering::SeqCst), 1);
        assert_eq!(check.asked.load(Ordering::SeqCst), 2);
        assert_eq!(server.request_bodies().len(), sent);
        if sent == 1 {
            assert_blocked(&events, 0);
        }
    }
}

/// A step that goes to its refusal fallback uses the run's client, and so its check.
#[tokio::test]
async fn a_fallback_step_asks_the_check() {
    for yes in [0, 1] {
        let server = ScriptedServer::start(vec![answer(400, b"{}")]).await;
        let mut frozen = anthropic_frozen_config("claude-test");
        frozen.base_url = Some(server.url.clone());
        let mut fallback = anthropic_frozen_config("claude-fallback");
        fallback.base_url = Some(server.url.clone());
        frozen.refusal_fallback = Some(Box::new(crate::wire::RefusalFallbackConfig {
            model: ModelHandle::new("anthropic", "claude-fallback"),
            frozen: fallback,
            context_limit: None,
        }));
        let mut provider = LiveProvider::new(AnthropicMessages, frozen, AuthHandle::None);
        provider.client = provider
            .client
            .clone()
            .with_send_check(YesFor::new(yes, &server.order));
        provider.set_step_route(broca_core::refusal_fallback::StepRoute::Fallback);
        let events = step(
            &provider,
            CallOptions::new(vec![]),
            None,
            CancellationToken::new(),
        )
        .await;
        let sent = server.request_bodies();
        assert_eq!(sent.len(), yes);
        match sent.first() {
            Some(body) => {
                let body: Value = serde_json::from_slice(body).unwrap();
                assert_eq!(body["model"], "claude-fallback");
            }
            None => assert_blocked(&events, 0),
        }
    }
}

/// A request that was handed over is not asked about again, and its answer counts.
#[tokio::test]
async fn an_answer_already_on_its_way_is_kept() {
    let (events, order, _, _) = http_step(vec![answer(200, b"ok")], 1, false).await;
    assert!(terminal_error_if_any(&events).is_none(), "{events:?}");
    assert_eq!(order, ["check", "write"]);
    assert_eq!(
        attempt_records(&events)[0].outcome,
        AttemptOutcome::Complete
    );
}

/// Never answers after the reservation.
struct StuckAfter(Arc<YesFor>, Arc<tokio::sync::Notify>);

#[async_trait::async_trait]
impl BeforeAttempt for StuckAfter {
    async fn check(&self) -> Result<(), ProviderError> {
        if self.0.check().await.is_err() {
            self.1.notify_one();
            std::future::pending::<()>().await;
        }
        Ok(())
    }
}

#[tokio::test]
async fn a_cancel_during_the_last_check_closes_the_reservation_as_never_sent() {
    let server = ScriptedServer::start(vec![]).await;
    let mut provider = retry_test_provider(&server, 0);
    let stuck = Arc::new(tokio::sync::Notify::new());
    let check = StuckAfter(YesFor::new(1, &server.order), stuck.clone());
    provider.client = provider.client.clone().with_send_check(Arc::new(check));
    let journal = Journal::new(&server.order);
    let cancel = CancellationToken::new();
    let (_, _) = tokio::join!(
        step(
            &provider,
            CallOptions::new(vec![]),
            Some(journal.clone()),
            cancel.clone(),
        ),
        async {
            stuck.notified().await;
            cancel.cancel();
        }
    );
    assert!(server.request_bodies().is_empty());
    let entries = journal.entries.lock().unwrap();
    let close = entries[0].2.as_ref().expect("the reservation is closed");
    assert_eq!(close.outcome, BillingAttemptOutcome::Cancelled);
    assert_eq!((close.sent_at_ms, close.http_status), (None, None));
}

pub(super) const NOT_ACCEPTED: ScriptResponse = ScriptResponse::Http {
    status: 415,
    headers: vec![],
    body: br#"{"usage":{"input_tokens":7,"output_tokens":0}}"#,
};

pub(super) fn long_prompt() -> CallOptions {
    CallOptions::new(vec![Message::new(
        Role::User,
        vec![ContentBlock::Text {
            text: "n".repeat(20_000).into(),
        }],
    )])
}

/// A provider for `api.anthropic.com`, which `server` answers, with compression on.
pub(super) fn compressing_provider(
    server: &ScriptedServer,
    check: Arc<dyn BeforeAttempt>,
) -> LiveProvider<AnthropicMessages> {
    let address: std::net::SocketAddr =
        server.url.strip_prefix("http://").unwrap().parse().unwrap();
    let mut frozen = anthropic_frozen_config("claude-test");
    frozen.base_url = Some(format!("http://api.anthropic.com:{}", address.port()));
    // A warm can't carry the default config's thinking budget.
    frozen.reasoning = crate::policy::ReasoningPolicy::None;
    LiveProvider::with_client_and_clock(
        ProviderHttpClient::resolving_anthropic_api_to(address, true).with_send_check(check),
        AnthropicMessages,
        frozen,
        AuthHandle::None,
        broca_core::clock::Clock::default(),
    )
}

/// Compression is refused, and the uncompressed resend is held back before or after its own
/// reservation. Either way the refused send stays the step's one recorded attempt.
#[tokio::test]
async fn a_held_back_uncompressed_resend_keeps_the_refused_steps_record() {
    for (journaled, yes) in [(false, 1), (true, 2), (true, 3)] {
        let server = ScriptedServer::start(vec![NOT_ACCEPTED]).await;
        let mut provider = compressing_provider(&server, YesFor::new(yes, &server.order));
        let waits = use_virtual_retry_waits(&mut provider);
        let journal = Journal::new(&server.order);
        let events = step(
            &provider,
            long_prompt(),
            journaled.then(|| journal.clone()),
            CancellationToken::new(),
        )
        .await;
        assert_blocked(&events, 0);
        assert_eq!(server.request_bodies().len(), 1);
        assert!(waits.lock().unwrap().is_empty());
        let records = attempt_records(&events);
        assert_eq!(records.len(), 1, "{records:?}");
        assert_eq!(records[0].outcome, AttemptOutcome::HttpError);
        assert_eq!(records[0].http_status, Some(415));
        assert!(records[0].sent_at_ms.is_some());
        let closes = journal.closes();
        assert_eq!(closes.len(), if journaled { yes - 1 } else { 0 });
        if journaled {
            assert_eq!(closes[0].outcome, BillingAttemptOutcome::CompressionRefused);
            assert_eq!(closes[0].sent, AttemptSent::Yes);
            closes[1..].iter().for_each(assert_never_sent);
        }
    }
}

/// How each attempt of a step goes, one answer at a time.
#[derive(Clone, Copy, PartialEq)]
enum Next {
    /// Allowed, and the provider answers 503.
    Busy,
    /// Allowed, but no connection to the provider opens.
    Unreachable,
    Held,
}

struct Plan {
    next: Mutex<std::collections::VecDeque<Next>>,
    fail_connects: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl BeforeAttempt for Plan {
    async fn check(&self) -> Result<(), ProviderError> {
        match self.next.lock().unwrap().pop_front().unwrap() {
            Next::Busy => Ok(()),
            Next::Unreachable => {
                self.fail_connects.store(1, Ordering::SeqCst);
                Ok(())
            }
            Next::Held => Err(withdrawn()),
        }
    }
}

/// The retries reported at a refusal are the requests that were sent, minus one. An attempt that
/// never connected sent none, and neither did the refused one, though both were counted when
/// their retry was scheduled.
#[tokio::test]
async fn a_refusal_reports_one_retry_less_than_the_requests_sent() {
    use Next::*;
    for (plan, retries) in [
        (&[Unreachable, Held][..], 0),
        (&[Unreachable, Unreachable, Unreachable, Held], 0),
        (&[Busy, Unreachable, Held], 0),
        (&[Unreachable, Busy, Held], 0),
        (&[Busy, Busy, Held], 1),
        (&[Busy, Unreachable, Busy, Busy, Held], 2),
    ] {
        let sent = plan.iter().filter(|next| **next == Busy).count();
        let server = ScriptedServer::start(
            std::iter::repeat_with(|| answer(503, b"busy"))
                .take(sent)
                .collect(),
        )
        .await;
        let mut provider = retry_test_provider(&server, 0);
        use_virtual_retry_waits(&mut provider);
        let check = Plan {
            next: Mutex::new(plan.iter().copied().collect()),
            fail_connects: provider.client.fail_connects.clone(),
        };
        provider.client = provider.client.clone().with_send_check(Arc::new(check));
        let events = step(
            &provider,
            CallOptions::new(vec![]),
            None,
            CancellationToken::new(),
        )
        .await;
        assert_eq!(server.request_bodies().len(), sent);
        assert_blocked(&events, retries);
        assert_eq!(attempt_records(&events).len(), plan.len() - 1);
    }
}

/// The held-back attempt had already sent its request once, with a gzip body the provider
/// refused. That send counts as a request too.
#[tokio::test]
async fn a_held_back_uncompressed_resend_counts_the_refused_send() {
    let server = ScriptedServer::start(vec![answer(503, b"busy"), NOT_ACCEPTED]).await;
    let mut provider = compressing_provider(&server, YesFor::new(2, &server.order));
    use_virtual_retry_waits(&mut provider);
    let events = step(&provider, long_prompt(), None, CancellationToken::new()).await;
    assert_eq!(server.request_bodies().len(), 2);
    assert_blocked(&events, 1);
    let records = attempt_records(&events);
    let statuses: Vec<_> = records
        .iter()
        .map(|record| (record.attempt, record.http_status))
        .collect();
    assert_eq!(statuses, [(0, Some(503)), (1, Some(415))]);
}

/// The module stops right after a request was held back: before its attempt, after its
/// reservation, or as an uncompressed resend. The stop finds nothing in flight. Were the attempt
/// still open, the stop would wait its full time for a record that nobody hands over.
#[tokio::test]
async fn a_stop_after_a_held_back_attempt_has_nothing_to_wait_for() {
    for (journaled, yes, sent) in [(false, 0, 0), (true, 1, 0), (false, 1, 1), (true, 3, 1)] {
        let server = ScriptedServer::start(vec![NOT_ACCEPTED]).await;
        let provider = compressing_provider(&server, YesFor::new(yes, &server.order));
        let journal = Journal::new(&server.order);
        let seal = ShutdownSeal::default();
        let events = sealed_step(
            &provider,
            long_prompt(),
            journaled.then(|| journal.clone()),
            CancellationToken::new(),
            Some(seal.clone()),
        )
        .await;
        assert_blocked(&events, 0);
        assert_eq!(server.request_bodies().len(), sent);
        let stop = seal.seal_and_wait(Duration::from_secs(10));
        assert_eq!(
            futures::poll!(Box::pin(stop)),
            std::task::Poll::Ready(false),
            "journaled {journaled}, held back at check {}",
            yes + 1
        );
        assert_eq!(seal.take_handed_over(), None);
    }
}

async fn warm(
    provider: &LiveProvider<AnthropicMessages>,
    journal: Option<Arc<Journal>>,
) -> Result<WarmSent, WarmFailure> {
    let base = provider.render_request(&long_prompt());
    match journal {
        Some(journal) => provider.warm_with_hook(&base, Some(journal)).await,
        None => provider.warm(&base).await,
    }
}

fn assert_warm_blocked(result: Result<WarmSent, WarmFailure>) {
    let Err(WarmFailure::Withheld(error)) = result else {
        panic!("the warm was held back: {result:?}");
    };
    assert_eq!(*error, withdrawn());
}

#[tokio::test]
async fn a_warm_is_checked_before_and_after_its_reservation() {
    const ANSWER: &[u8] = br#"{"usage":{"input_tokens":1,"output_tokens":1}}"#;
    for (journaled, yes, expected) in [
        (false, usize::MAX, &["check", "write"][..]),
        (false, 0, &["check"]),
        (
            true,
            usize::MAX,
            &["check", "reserved", "check", "write", "closed"],
        ),
        (true, 0, &["check"]),
        (true, 1, &["check", "reserved", "check", "closed"]),
    ] {
        let server = ScriptedServer::start(vec![answer(200, ANSWER)]).await;
        let provider = compressing_provider(&server, YesFor::new(yes, &server.order));
        let journal = Journal::new(&server.order);
        let result = warm(&provider, journaled.then(|| journal.clone())).await;
        assert_eq!(*server.order.lock().unwrap(), expected);
        let closes = journal.closes();
        if yes == usize::MAX {
            result.unwrap();
            assert!(closes
                .iter()
                .all(|close| close.outcome == BillingAttemptOutcome::Complete));
        } else {
            assert_warm_blocked(result);
            closes.iter().for_each(assert_never_sent);
        }
    }
}

#[tokio::test]
async fn a_held_back_uncompressed_warm_keeps_the_refused_warms_record_and_usage() {
    for (journaled, yes) in [(false, 1), (true, 2), (true, 3)] {
        let server = ScriptedServer::start(vec![NOT_ACCEPTED]).await;
        let provider = compressing_provider(&server, YesFor::new(yes, &server.order));
        let journal = Journal::new(&server.order);
        assert_warm_blocked(warm(&provider, journaled.then(|| journal.clone())).await);
        assert_eq!(server.request_bodies().len(), 1);
        let closes = journal.closes();
        assert_eq!(closes.len(), if journaled { yes - 1 } else { 0 });
        if journaled {
            assert_eq!(closes[0].outcome, BillingAttemptOutcome::CompressionRefused);
            assert_eq!(closes[0].http_status, Some(415));
            assert_eq!(closes[0].usage.unwrap().input_tokens, Some(7));
            closes[1..].iter().for_each(assert_never_sent);
        }
    }
}

/// The warm's own time runs out while the check after a reservation is still being asked, for the
/// first send and for the uncompressed resend. That reservation is closed as never sent, not as
/// a request whose response never came.
#[tokio::test]
async fn a_warm_that_times_out_during_the_last_check_is_closed_as_never_sent() {
    for (yes, sent) in [(1, 0), (3, 1)] {
        let server = ScriptedServer::start(vec![NOT_ACCEPTED]).await;
        let stuck = Arc::new(tokio::sync::Notify::new());
        let check = StuckAfter(YesFor::new(yes, &server.order), stuck.clone());
        let provider = compressing_provider(&server, Arc::new(check));
        let journal = Journal::new(&server.order);
        let (result, ()) = tokio::join!(warm(&provider, Some(journal.clone())), async {
            stuck.notified().await;
            tokio::time::pause();
            tokio::time::advance(super::super::WARM_TIMEOUT).await;
            tokio::time::resume();
        });
        let Err(WarmFailure::Provider(error)) = result else {
            panic!("the warm timed out: {result:?}");
        };
        assert_eq!(error.message, "warm timed out waiting for its answer");
        assert_eq!(server.request_bodies().len(), sent);
        let closes = journal.closes();
        assert_eq!(closes.len(), sent + 1);
        if sent == 1 {
            assert_eq!(closes[0].outcome, BillingAttemptOutcome::CompressionRefused);
        }
        assert_never_sent(closes.last().unwrap());
    }
}

/// Each kind of client hands one request over for each time it is asked to: a dropped connection
/// brings no second request, and neither does a redirect. Reqwest repeats by itself only
/// requests refused over HTTP/2 or HTTP/3, which this build's clients don't speak, so no server
/// here can set that off. The clients turn those retries off as well.
#[tokio::test]
async fn no_client_repeats_a_request_by_itself() {
    let client = build_provider_http_client();
    let escape = client.http1_escape();
    let clients = [
        ("identity", client.for_model_host(false, false)),
        ("decoding", client.for_model_host(true, false)),
        ("journaled identity", client.for_model_host(false, true)),
        ("journaled decoding", client.for_model_host(true, true)),
        ("http/1.1", escape.for_model_host(false, false)),
    ];
    for (name, client) in clients {
        let server = ScriptedServer::start(vec![ScriptResponse::Disconnect]).await;
        client
            .post(&server.url)
            .body("synthetic")
            .send()
            .await
            .unwrap_err();
        assert_eq!(server.request_bodies().len(), 1, "{name}: dropped");

        let target = ScriptedServer::start(vec![]).await;
        let (url, source) = one_post_redirect(307, target.url.clone()).await;
        let response = client.post(url).body("synthetic").send().await.unwrap();
        assert_eq!(response.status(), 307, "{name}");
        source.await.unwrap();
        assert!(target.request_bodies().is_empty(), "{name}: redirected");
    }
}
