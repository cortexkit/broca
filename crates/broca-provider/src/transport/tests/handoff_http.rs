use std::sync::{
    atomic::{AtomicUsize, Ordering::SeqCst},
    Arc, Mutex,
};
use std::time::Duration;

use super::handoff_check::{ask_both, claim_refused, preparation_refused, Counts, TestGate};
use super::send_check::{
    answer, assert_never_sent, compressing_provider, long_prompt, withdrawn, Journal, Order,
    YesFor, NOT_ACCEPTED,
};
use super::{
    attempt_records, before_attempt_tests, build_provider_http_client, use_virtual_retry_waits,
    AttemptEnvelope, AttemptId, AttemptOutcome, AttemptTrace, BillingAttemptOutcome, LiveProvider,
    ModelAttempt, NormalizedEvent, ProviderControl, ScriptResponse, ScriptedServer, StepId,
};
use broca_core::{
    provider::{BeforeAttempt, StepRuntime},
    run::{AttemptHook, PhysicalSend},
    Provider, WarmFailure, WarmSent,
};
use broca_protocol::ProviderError;
use broca_records::record::AttemptSent;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::{
    families::{anthropic_frozen_config, AnthropicMessages},
    wire::{AuthHandle, WireFamily},
    HandoffCheck, HandoffClaim,
};

#[tokio::test]
async fn endpoint_and_http1_clients_keep_both_checks() {
    let order = Order::default();
    let gate = Arc::new(TestGate::new(&order));
    let source = build_provider_http_client()
        .with_send_check(YesFor::new(3, &order))
        .with_handoff_check(gate.clone());
    for endpoint in ["http://127.0.0.1:3100", "http://127.0.0.1:3200"] {
        let mut frozen = anthropic_frozen_config("claude-test");
        frozen.base_url = Some(endpoint.to_owned());
        let provider = LiveProvider::with_client_and_clock(
            source.clone(),
            AnthropicMessages,
            frozen,
            AuthHandle::None,
            Default::default(),
        );
        let request = provider
            .family
            .endpoint(&provider.frozen, &AuthHandle::None, Vec::new());
        assert_eq!(request.url, format!("{endpoint}/v1/messages"));
        ask_both(&provider.client).await;
    }
    let escape = source.http1_escape();
    assert!(!Arc::ptr_eq(&escape.pools, &source.pools));
    ask_both(&escape).await;
    assert_eq!(
        *order.lock().unwrap(),
        ["check", "prepare", "claim"].repeat(3)
    );
    assert_eq!(gate.counts(), Counts::successful(3));
}

#[tokio::test]
async fn attempt_trace_withholds_a_refused_preparation_with_the_original_error() {
    let order = Order::default();
    let gate = Arc::new(TestGate::new(&order).refuse_at(1));
    let client = build_provider_http_client()
        .with_send_check(YesFor::new(0, &order))
        .with_handoff_check(gate.clone());
    let mut trace = AttemptTrace::default();

    let failure = trace
        .prepare_handoff(&client)
        .await
        .err()
        .expect("the gate refused its first preparation");
    assert_eq!(failure.error, preparation_refused());
    assert!(failure.retry_forbidden);
    assert_eq!(failure.outcome, AttemptOutcome::Cancelled);
    assert!(trace.withheld);
    assert!(trace.never_sent());
    assert!(trace.sent_at_ms.is_none());
    assert!(trace.http_status.is_none());
    assert_eq!(
        gate.counts(),
        Counts {
            preparations: 1,
            ..Counts::default()
        }
    );
    assert_eq!(*order.lock().unwrap(), ["prepare"]);
}

#[tokio::test]
async fn attempt_trace_returns_an_unused_claim_on_successful_preparation() {
    let order = Order::default();
    let gate = Arc::new(TestGate::new(&order));
    let client = build_provider_http_client()
        .with_send_check(YesFor::new(0, &order))
        .with_handoff_check(gate.clone());
    let mut trace = AttemptTrace::default();

    let claim = trace.prepare_handoff(&client).await.unwrap().unwrap();
    assert!(!trace.withheld);
    assert!(trace.sent_at_ms.is_none());
    assert!(trace.http_status.is_none());
    assert_eq!(
        gate.counts(),
        Counts {
            preparations: 1,
            ..Counts::default()
        }
    );
    claim.claim().unwrap();
    assert_eq!(gate.counts(), Counts::successful(1));
    assert_eq!(*order.lock().unwrap(), ["prepare", "claim"]);
}

#[derive(Clone, Copy, Debug)]
enum Sender {
    Step,
    Warm,
}

impl Sender {
    fn answer(self) -> ScriptResponse {
        match self {
            Self::Step => answer(
                200,
                b"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_test\",\"content\":[],\"usage\":{\"input_tokens\":7,\"output_tokens\":0}}}\n\n\
                  event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\n\
                  event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
            ),
            Self::Warm => answer(200, br#"{"usage":{"input_tokens":7,"output_tokens":1}}"#),
        }
    }
}

enum Outcome {
    Step(Vec<NormalizedEvent>),
    Warm(Result<WarmSent, WarmFailure>),
}

impl Outcome {
    fn assert_allowed(&self, retries: u32) {
        match self {
            Self::Step(events) => {
                let terminals = terminals(events);
                let [NormalizedEvent::Control(ProviderControl::Finished {
                    retries_used,
                    usage,
                    ..
                })] = terminals.as_slice()
                else {
                    panic!("expected one successful step: {events:?}");
                };
                assert_eq!(*retries_used, retries);
                assert_eq!(usage.output_tokens, Some(1));
            }
            Self::Warm(result) => {
                let sent = result.as_ref().unwrap();
                assert_eq!(sent.http_status, 200);
                assert_eq!(sent.usage.output_tokens, Some(1));
            }
        }
    }

    fn assert_refused(self, expected: ProviderError, records: &[(AttemptOutcome, Option<u16>)]) {
        match self {
            Self::Step(events) => {
                assert_step_error(&events, &expected);
                let actual = attempt_records(&events);
                assert_eq!(actual.len(), records.len(), "{actual:?}");
                for (record, (outcome, status)) in actual.into_iter().zip(records) {
                    assert_eq!((&record.outcome, &record.http_status), (outcome, status));
                    assert!(record.sent_at_ms.is_some());
                }
            }
            Self::Warm(Err(WarmFailure::Withheld(error))) => assert_eq!(*error, expected),
            Self::Warm(other) => panic!("expected a withheld warm: {other:?}"),
        }
    }
}

fn terminals(events: &[NormalizedEvent]) -> Vec<&NormalizedEvent> {
    events
        .iter()
        .filter(|event| {
            matches!(
                event,
                NormalizedEvent::Control(
                    ProviderControl::Error { .. } | ProviderControl::Finished { .. }
                )
            )
        })
        .collect()
}

fn assert_step_error(events: &[NormalizedEvent], expected: &ProviderError) {
    let terminals = terminals(events);
    let [NormalizedEvent::Control(ProviderControl::Error {
        error,
        retries_used,
    })] = terminals.as_slice()
    else {
        panic!("expected one terminal error: {events:?}");
    };
    assert_eq!(error, expected);
    assert_eq!(*retries_used, 0);
    assert!(!events.iter().any(|event| matches!(
        event,
        NormalizedEvent::Control(ProviderControl::StepFinished { .. })
    )));
}

struct Case {
    server: ScriptedServer,
    provider: LiveProvider<AnthropicMessages>,
    waits: Arc<Mutex<Vec<Duration>>>,
    sender: Sender,
}

impl Case {
    async fn new(sender: Sender, script: Vec<ScriptResponse>) -> Self {
        let server = ScriptedServer::start(script).await;
        let mut provider = compressing_provider(&server, YesFor::new(usize::MAX, &server.order));
        let waits = use_virtual_retry_waits(&mut provider);
        Self {
            server,
            provider,
            waits,
            sender,
        }
    }

    fn set_gate(&mut self, gate: Arc<dyn HandoffCheck>) {
        self.provider.client = self.provider.client.clone().with_handoff_check(gate);
    }

    fn set_catalog(&mut self, catalog: Arc<dyn BeforeAttempt>) {
        self.provider.client = self.provider.client.clone().with_send_check(catalog);
    }

    fn assert_wire(&self, writes: usize, waits: usize, order: &[&str]) {
        assert_eq!(*self.server.order.lock().unwrap(), order);
        assert_eq!(self.server.request_bodies().len(), writes);
        assert_eq!(self.waits.lock().unwrap().len(), waits);
    }

    async fn send(&self, hook: Option<Arc<dyn AttemptHook>>) -> Outcome {
        self.send_cancel(hook, CancellationToken::new()).await
    }

    async fn send_cancel(
        &self,
        hook: Option<Arc<dyn AttemptHook>>,
        cancel: CancellationToken,
    ) -> Outcome {
        let opts = long_prompt();
        match self.sender {
            Sender::Step => {
                let mut stream = self
                    .provider
                    .step_with_runtime(
                        StepId(1),
                        Arc::new(opts),
                        StepRuntime {
                            cancel,
                            attempt_hook: hook,
                            ..before_attempt_tests::runtime(None)
                        },
                    )
                    .await;
                let mut events = Vec::new();
                while let Some(event) = stream.recv().await {
                    events.push(event);
                }
                Outcome::Step(events)
            }
            Sender::Warm => {
                let base = self.provider.render_request(&opts);
                Outcome::Warm(match hook {
                    Some(hook) => self.provider.warm_with_hook(&base, Some(hook)).await,
                    None => self.provider.warm(&base).await,
                })
            }
        }
    }
}

#[derive(Default)]
struct Pause {
    held: Notify,
    release: Notify,
}

impl Pause {
    async fn hold(&self) {
        self.held.notify_one();
        self.release.notified().await;
    }
}

async fn reached(held: &Notify) {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, held.notified())
        .await
        .expect("the request reached the expected barrier");
}

struct CatalogAt {
    yes: Arc<YesFor>,
    asked: AtomicUsize,
    ordinal: usize,
    pause: Arc<Pause>,
}

impl CatalogAt {
    fn new(order: &Order, ordinal: usize, allow: bool) -> (Arc<Self>, Arc<Pause>) {
        let pause = Arc::new(Pause::default());
        (
            Arc::new(Self {
                yes: YesFor::new(if allow { usize::MAX } else { ordinal - 1 }, order),
                asked: AtomicUsize::new(0),
                ordinal,
                pause: pause.clone(),
            }),
            pause,
        )
    }
}

#[async_trait::async_trait]
impl BeforeAttempt for CatalogAt {
    async fn check(&self) -> Result<(), ProviderError> {
        let ordinal = self.asked.fetch_add(1, SeqCst) + 1;
        let result = self.yes.check().await;
        if ordinal == self.ordinal {
            self.pause.hold().await;
        }
        result
    }
}

fn close_failed() -> ProviderError {
    serde_json::from_value(serde_json::json!({
        "class": "permanent",
        "message": "The journal could not close the reservation.",
        "provider_code": "journal_close_failed",
    }))
    .unwrap()
}

struct Hook {
    // Record what the sender tried to close even when the close returns an error.
    journal: Arc<Journal>,
    reserve: Option<Arc<Pause>>,
    fail_close: bool,
}

impl Hook {
    fn close_result(&self) -> Result<(), ProviderError> {
        if self.fail_close {
            Err(close_failed())
        } else {
            Ok(())
        }
    }
}

#[async_trait::async_trait]
impl AttemptHook for Hook {
    async fn before_send(
        &self,
        send: PhysicalSend,
        cancel: CancellationToken,
    ) -> Result<AttemptId, ProviderError> {
        if let Some(pause) = &self.reserve {
            pause.hold().await;
        }
        self.journal.before_send(send, cancel).await
    }

    async fn finished(
        &self,
        id: AttemptId,
        attempt: ModelAttempt,
        outcome: BillingAttemptOutcome,
        response: Option<AttemptEnvelope>,
    ) -> Result<(), ProviderError> {
        self.journal
            .finished(id, attempt, outcome, response)
            .await?;
        self.close_result()
    }

    async fn warm_finished(
        &self,
        id: AttemptId,
        envelope: AttemptEnvelope,
        sent: Option<WarmSent>,
        hash: String,
    ) -> Result<(), ProviderError> {
        self.journal.warm_finished(id, envelope, sent, hash).await?;
        self.close_result()
    }
}

fn journal_hook(journaled: bool, journal: &Arc<Journal>) -> Option<Arc<dyn AttemptHook>> {
    journaled.then(|| journal.clone() as Arc<dyn AttemptHook>)
}

fn order_for(journaled: bool, tail: &[&'static str]) -> Vec<&'static str> {
    let mut order = vec!["check"];
    if journaled {
        order.push("reserved");
    }
    order.extend_from_slice(tail);
    if journaled {
        order.push("closed");
    }
    order
}

#[tokio::test]
async fn steps_and_warms_claim_after_the_final_check_and_before_the_write() {
    for sender in [Sender::Step, Sender::Warm] {
        for journaled in [false, true] {
            let mut case = Case::new(sender, vec![sender.answer()]).await;
            let journal = Journal::new(&case.server.order);
            let gate = Arc::new(TestGate::new(&case.server.order));
            case.set_gate(gate.clone());

            case.send(journal_hook(journaled, &journal))
                .await
                .assert_allowed(0);
            case.assert_wire(
                1,
                0,
                &order_for(journaled, &["prepare", "check", "claim", "write"]),
            );
            assert_eq!(gate.counts(), Counts::successful(1));
            let closes = journal.closes();
            assert_eq!(closes.len(), usize::from(journaled));
            if journaled {
                assert_eq!(closes[0].sent, AttemptSent::Yes);
                assert_eq!(closes[0].outcome, BillingAttemptOutcome::Complete);
                assert_eq!(closes[0].http_status, Some(200));
                assert!(closes[0].sent_at_ms.is_some());
            }
        }
    }
}

#[tokio::test]
async fn steps_and_warms_do_not_prepare_while_the_journal_is_reserving() {
    for sender in [Sender::Step, Sender::Warm] {
        let mut case = Case::new(sender, vec![]).await;
        let journal = Journal::new(&case.server.order);
        let gate = Arc::new(TestGate::new(&case.server.order));
        case.set_gate(gate.clone());
        let pause = Arc::new(Pause::default());
        let hook = Arc::new(Hook {
            journal: journal.clone(),
            reserve: Some(pause.clone()),
            fail_close: false,
        });
        let (outcome, ()) = tokio::join!(case.send(Some(hook)), async {
            reached(&pause.held).await;
            assert_eq!(gate.counts(), Counts::default());
            case.assert_wire(0, 0, &["check"]);
            gate.revoke();
            pause.release.notify_one();
        });
        outcome.assert_refused(preparation_refused(), &[]);
        case.assert_wire(0, 0, &["check", "reserved", "prepare", "closed"]);
        assert_eq!(gate.counts().preparations, 1);
        assert_eq!(gate.counts().claims, 0);
        let closes = journal.closes();
        assert_eq!(closes.len(), 1);
        assert_never_sent(&closes[0]);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Refusal {
    Prepare,
    Catalog,
    Claim,
}

impl Refusal {
    fn error(self) -> ProviderError {
        match self {
            Self::Prepare => preparation_refused(),
            Self::Catalog => withdrawn(),
            Self::Claim => claim_refused(),
        }
    }

    fn tail(self) -> &'static [&'static str] {
        match self {
            Self::Prepare => &["prepare"],
            Self::Catalog => &["prepare", "check"],
            Self::Claim => &["prepare", "check", "claim"],
        }
    }
}

#[tokio::test]
async fn refusing_at_preparation_catalog_or_claim_withholds_the_step_or_warm() {
    for sender in [Sender::Step, Sender::Warm] {
        for journaled in [false, true] {
            for refusal in [Refusal::Prepare, Refusal::Catalog, Refusal::Claim] {
                let mut case = Case::new(sender, vec![]).await;
                let journal = Journal::new(&case.server.order);
                let gate = TestGate::new(&case.server.order);
                let gate = Arc::new(if refusal == Refusal::Prepare {
                    gate.refuse_at(1)
                } else {
                    gate
                });
                case.set_gate(gate.clone());
                let hook = journal_hook(journaled, &journal);
                let outcome = if refusal == Refusal::Prepare {
                    case.send(hook).await
                } else {
                    let (catalog, pause) =
                        CatalogAt::new(&case.server.order, 2, refusal == Refusal::Claim);
                    case.set_catalog(catalog);
                    let (outcome, ()) = tokio::join!(case.send(hook), async {
                        reached(&pause.held).await;
                        assert_eq!(gate.counts().preparations, 1);
                        assert_eq!(gate.counts().claims, 0);
                        if refusal == Refusal::Claim {
                            gate.revoke();
                        }
                        pause.release.notify_one();
                    });
                    outcome
                };
                outcome.assert_refused(refusal.error(), &[]);
                case.assert_wire(0, 0, &order_for(journaled, refusal.tail()));
                assert_eq!(
                    gate.counts(),
                    Counts {
                        preparations: 1,
                        claims: usize::from(refusal == Refusal::Claim),
                        dropped_unused: usize::from(refusal == Refusal::Catalog),
                        ..Counts::default()
                    }
                );
                let closes = journal.closes();
                assert_eq!(closes.len(), usize::from(journaled));
                closes.iter().for_each(assert_never_sent);
            }
        }
    }
}

#[tokio::test]
async fn a_close_error_replaces_the_refusal_without_repeating_the_send_or_close() {
    for sender in [Sender::Step, Sender::Warm] {
        let mut case = Case::new(sender, vec![]).await;
        let gate = Arc::new(TestGate::new(&case.server.order).refuse_at(1));
        case.set_gate(gate.clone());
        let journal = Journal::new(&case.server.order);
        let hook = Arc::new(Hook {
            journal: journal.clone(),
            reserve: None,
            fail_close: true,
        });
        match case.send(Some(hook)).await {
            Outcome::Step(events) => {
                assert_step_error(&events, &close_failed());
                assert!(attempt_records(&events).is_empty());
            }
            Outcome::Warm(Err(WarmFailure::Provider(error))) => assert_eq!(*error, close_failed()),
            Outcome::Warm(other) => panic!("expected a journal close error: {other:?}"),
        }
        case.assert_wire(0, 0, &["check", "reserved", "prepare", "closed"]);
        assert_eq!(gate.counts().preparations, 1);
        assert_eq!(gate.counts().claims, 0);
        let closes = journal.closes();
        assert_eq!(closes.len(), 1);
        assert_never_sent(&closes[0]);
    }
}

fn assert_cancelled_step(outcome: Outcome, status: Option<u16>) {
    let Outcome::Step(events) = outcome else {
        panic!("expected a cancelled step");
    };
    assert!(terminals(&events).is_empty());
    let records = attempt_records(&events);
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0].outcome, AttemptOutcome::Cancelled);
    assert_eq!(records[0].http_status, status);
    assert_eq!(records[0].sent_at_ms.is_some(), status.is_some());
}

fn assert_cancelled_http_close(close: &AttemptEnvelope) {
    assert_eq!(close.outcome, BillingAttemptOutcome::Cancelled);
    assert_eq!(close.sent, AttemptSent::Unknown);
    assert_eq!((close.sent_at_ms, close.http_status), (None, None));
}

#[tokio::test]
async fn cancellation_during_the_first_step_preparation_keeps_http_sent_unknown() {
    for journaled in [false, true] {
        let mut case = Case::new(Sender::Step, vec![]).await;
        let gate = Arc::new(TestGate::new(&case.server.order).hold_at(1));
        case.set_gate(gate.clone());
        let journal = Journal::new(&case.server.order);
        let cancel = CancellationToken::new();
        let (outcome, ()) = tokio::join!(
            case.send_cancel(journal_hook(journaled, &journal), cancel.clone()),
            async {
                reached(&gate.held).await;
                cancel.cancel();
            }
        );
        assert_cancelled_step(outcome, None);
        case.assert_wire(0, 0, &order_for(journaled, &["prepare"]));
        assert_eq!(
            gate.counts(),
            Counts {
                preparations: 1,
                ..Counts::default()
            }
        );
        let closes = journal.closes();
        assert_eq!(closes.len(), usize::from(journaled));
        closes.iter().for_each(assert_cancelled_http_close);
    }
}

#[tokio::test]
async fn warm_timeout_during_preparation_keeps_the_request_never_sent() {
    for journaled in [false, true] {
        let mut case = Case::new(Sender::Warm, vec![]).await;
        let gate = Arc::new(TestGate::new(&case.server.order).hold_at(1));
        case.set_gate(gate.clone());
        let journal = Journal::new(&case.server.order);

        let (outcome, ()) = tokio::join!(case.send(journal_hook(journaled, &journal)), async {
            reached(&gate.held).await;
            tokio::time::pause();
            tokio::time::advance(super::super::WARM_TIMEOUT).await;
            tokio::time::resume();
        });
        let Outcome::Warm(Err(WarmFailure::Provider(error))) = outcome else {
            panic!("expected the warm's original timeout error");
        };
        assert_eq!(error.message, "warm timed out waiting for its answer");
        assert_eq!(
            gate.counts(),
            Counts {
                preparations: 1,
                ..Counts::default()
            }
        );
        case.assert_wire(0, 0, &order_for(journaled, &["prepare"]));
        let closes = journal.closes();
        assert_eq!(closes.len(), usize::from(journaled));
        closes.iter().for_each(assert_never_sent);
    }
}

#[tokio::test]
async fn ordinary_retry_prepares_again_and_keeps_the_previous_503_if_refused() {
    for journaled in [false, true] {
        let mut case = Case::new(Sender::Step, vec![answer(503, b"busy")]).await;
        let gate = Arc::new(TestGate::new(&case.server.order).refuse_at(2));
        case.set_gate(gate.clone());
        let journal = Journal::new(&case.server.order);

        case.send(journal_hook(journaled, &journal))
            .await
            .assert_refused(
                preparation_refused(),
                &[(AttemptOutcome::HttpError, Some(503))],
            );
        let mut expected = order_for(journaled, &["prepare", "check", "claim", "write"]);
        expected.extend(order_for(journaled, &["prepare"]));
        case.assert_wire(1, 1, &expected);
        assert_eq!(
            gate.counts(),
            Counts {
                preparations: 2,
                ..Counts::successful(1)
            }
        );
        let closes = journal.closes();
        assert_eq!(closes.len(), 2 * usize::from(journaled));
        if journaled {
            assert_eq!(closes[0].sent, AttemptSent::Yes);
            assert_eq!(closes[0].outcome, BillingAttemptOutcome::HttpError);
            assert_eq!(closes[0].http_status, Some(503));
            assert!(closes[0].sent_at_ms.is_some());
            assert_never_sent(&closes[1]);
        }
    }
}

#[tokio::test]
async fn a_known_connect_refusal_drops_its_claim_and_the_retry_claims_its_own() {
    for journaled in [false, true] {
        let mut case = Case::new(Sender::Step, vec![Sender::Step.answer()]).await;
        let gate = Arc::new(TestGate::new(&case.server.order));
        case.set_gate(gate.clone());
        case.provider.client.fail_connects.store(1, SeqCst);
        let journal = Journal::new(&case.server.order);

        let outcome = case.send(journal_hook(journaled, &journal)).await;
        outcome.assert_allowed(1);
        let Outcome::Step(events) = outcome else {
            unreachable!();
        };
        let records = attempt_records(&events);
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].outcome, AttemptOutcome::ConnectFailed);
        assert_eq!(
            (records[0].sent_at_ms, records[0].http_status),
            (None, None)
        );
        assert_eq!(records[1].outcome, AttemptOutcome::Complete);
        assert!(records[1].sent_at_ms.is_some());
        let mut expected = order_for(journaled, &["prepare", "check"]);
        expected.extend(order_for(
            journaled,
            &["prepare", "check", "claim", "write"],
        ));
        case.assert_wire(1, 1, &expected);
        assert_eq!(
            gate.counts(),
            Counts {
                preparations: 2,
                dropped_unused: 1,
                ..Counts::successful(1)
            }
        );
        let closes = journal.closes();
        assert_eq!(closes.len(), 2 * usize::from(journaled));
        if journaled {
            assert_eq!(closes[0].outcome, BillingAttemptOutcome::ConnectFailed);
            assert_eq!((closes[0].sent_at_ms, closes[0].http_status), (None, None));
            assert_eq!(closes[1].sent, AttemptSent::Yes);
            assert_eq!(closes[1].outcome, BillingAttemptOutcome::Complete);
        }
    }
}

fn assert_compression_close(close: &AttemptEnvelope) {
    assert_eq!(close.outcome, BillingAttemptOutcome::CompressionRefused);
    assert_eq!(close.sent, AttemptSent::Yes);
    assert_eq!(close.http_status, Some(415));
    assert!(close.sent_at_ms.is_some());
}

#[tokio::test]
async fn the_identity_resend_of_a_step_or_warm_has_its_own_preparation_and_claim() {
    for sender in [Sender::Step, Sender::Warm] {
        for journaled in [false, true] {
            for refusal in [None, Some(Refusal::Prepare), Some(Refusal::Claim)] {
                let mut case = Case::new(sender, vec![NOT_ACCEPTED, sender.answer()]).await;
                let journal = Journal::new(&case.server.order);
                let gate = TestGate::new(&case.server.order);
                let gate = Arc::new(if refusal == Some(Refusal::Prepare) {
                    gate.refuse_at(2)
                } else {
                    gate
                });
                case.set_gate(gate.clone());
                let hook = journal_hook(journaled, &journal);
                let outcome = if refusal == Some(Refusal::Claim) {
                    let (catalog, pause) = CatalogAt::new(&case.server.order, 4, true);
                    case.set_catalog(catalog);
                    let (outcome, ()) = tokio::join!(case.send(hook), async {
                        reached(&pause.held).await;
                        assert_eq!(gate.counts().preparations, 2);
                        assert_eq!(gate.counts().claims, 1);
                        gate.revoke();
                        pause.release.notify_one();
                    });
                    outcome
                } else {
                    case.send(hook).await
                };
                let allowed = refusal.is_none();
                let written = &["prepare", "check", "claim", "write"];
                let mut expected = order_for(journaled, written);
                expected.extend(order_for(journaled, refusal.map_or(written, Refusal::tail)));
                case.assert_wire(1 + usize::from(allowed), 0, &expected);
                let encodings = case.server.request_header("content-encoding");
                assert_eq!(encodings[0].as_deref(), Some("gzip"));
                assert_eq!(
                    gate.counts(),
                    Counts {
                        preparations: 2,
                        claims: 1 + usize::from(refusal != Some(Refusal::Prepare)),
                        successful_claims: 1 + usize::from(allowed),
                        dropped_unused: 0,
                    }
                );
                if let Some(refusal) = refusal {
                    outcome
                        .assert_refused(refusal.error(), &[(AttemptOutcome::HttpError, Some(415))]);
                } else {
                    outcome.assert_allowed(0);
                    assert_eq!(encodings[1], None);
                }
                let closes = journal.closes();
                assert_eq!(closes.len(), 2 * usize::from(journaled));
                if journaled {
                    assert_compression_close(&closes[0]);
                    if allowed {
                        assert_eq!(closes[1].outcome, BillingAttemptOutcome::Complete);
                        assert_eq!(closes[1].sent, AttemptSent::Yes);
                        assert!(closes[1].sent_at_ms.is_some());
                    } else {
                        assert_never_sent(&closes[1]);
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn cancelling_the_identity_resend_preserves_the_compressed_send() {
    for journaled in [false, true] {
        for during_prepare in [false, true] {
            let mut case = Case::new(Sender::Step, vec![NOT_ACCEPTED]).await;
            let journal = Journal::new(&case.server.order);
            let gate = TestGate::new(&case.server.order);
            let gate = Arc::new(if during_prepare {
                gate.hold_at(2)
            } else {
                gate
            });
            case.set_gate(gate.clone());
            let (catalog, pause) = CatalogAt::new(&case.server.order, 4, true);
            case.set_catalog(catalog);
            let held = if during_prepare {
                &gate.held
            } else {
                &pause.held
            };
            let cancel = CancellationToken::new();
            let (outcome, ()) = tokio::join!(
                case.send_cancel(journal_hook(journaled, &journal), cancel.clone()),
                async {
                    reached(held).await;
                    assert_eq!(gate.counts().preparations, 2);
                    assert_eq!(gate.counts().claims, 1);
                    cancel.cancel();
                }
            );
            assert_cancelled_step(outcome, (!journaled).then_some(415));
            let mut expected = order_for(journaled, &["prepare", "check", "claim", "write"]);
            expected.extend(order_for(
                journaled,
                if during_prepare {
                    &["prepare"]
                } else {
                    &["prepare", "check"]
                },
            ));
            case.assert_wire(1, 0, &expected);
            assert_eq!(
                gate.counts(),
                Counts {
                    preparations: 2,
                    dropped_unused: usize::from(!during_prepare),
                    ..Counts::successful(1)
                }
            );
            let closes = journal.closes();
            assert_eq!(closes.len(), 2 * usize::from(journaled));
            if journaled {
                assert_compression_close(&closes[0]);
                assert_cancelled_http_close(&closes[1]);
            }
        }
    }
}

struct RevokeSecond(TestGate);

#[async_trait::async_trait]
impl HandoffCheck for RevokeSecond {
    async fn prepare(&self) -> Result<Box<dyn HandoffClaim>, ProviderError> {
        let claim = self.0.prepare().await?;
        if self.0.counts().preparations == 2 {
            self.0.revoke();
        }
        Ok(claim)
    }
}

#[tokio::test]
async fn a_gate_without_a_catalog_allows_then_withholds_a_step_and_a_warm() {
    for sender in [Sender::Step, Sender::Warm] {
        let mut case = Case::new(sender, vec![sender.answer()]).await;
        case.provider.client.send_check = Default::default();
        let gate = Arc::new(RevokeSecond(TestGate::new(&case.server.order)));
        case.set_gate(gate.clone());

        case.send(None).await.assert_allowed(0);
        case.send(None).await.assert_refused(claim_refused(), &[]);
        case.assert_wire(1, 0, &["prepare", "claim", "write", "prepare", "claim"]);
        assert_eq!(
            gate.0.counts(),
            Counts {
                preparations: 2,
                claims: 2,
                ..Counts::successful(1)
            }
        );
    }
}
