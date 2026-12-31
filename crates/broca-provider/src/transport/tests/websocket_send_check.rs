//! Catalog and handoff checks on Responses websockets. A request the pump never began to write
//! is closed as never sent; one it began to write stays possibly sent.

use super::super::tests::{
    attempt_records,
    handoff_check::{claim_refused, preparation_refused, Counts, TestGate},
    send_check::{assert_blocked, assert_never_sent, step, withdrawn, Journal, Order, YesFor},
    terminal_error_if_any, use_virtual_retry_waits,
};
use super::*;
use crate::families::OpenAiResponsesChatgpt;
use broca_core::{
    provider::{BeforeAttempt, StepRuntime},
    run::{AttemptHook, PhysicalSend},
    WarmSent,
};
use broca_protocol::content::{ContentBlock, Message as ChatMessage, Role};
use broca_records::record::AttemptSent;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Notify;

/// More records than the pump can queue while no attempt reads them.
const FLOOD: usize = 300;
/// The 256 records the pump's channel holds, and the one it then waits to deliver.
const STALLED_AFTER: u64 = 257;

/// Answers every `response.create` with a finished response. What happens goes to `order`:
/// "handshake", "refused", "write", "pong", "ended" and, for a request over HTTPS, "https".
struct Server {
    url: String,
    order: Order,
    /// Sends [`FLOOD`] records nobody asked for on the open socket.
    flood: Arc<Notify>,
    ping: Arc<Notify>,
    stop: CancellationToken,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

impl Server {
    async fn start(refuses_upgrades: bool) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = Self {
            url: format!("http://{}", listener.local_addr().unwrap()),
            order: Order::default(),
            flood: Arc::default(),
            ping: Arc::default(),
            stop: CancellationToken::new(),
        };
        let (order, flood, ping) = (
            server.order.clone(),
            server.flood.clone(),
            server.ping.clone(),
        );
        let stop = server.stop.clone();
        tokio::spawn(stop.run_until_cancelled_owned(async move {
            let mut clients = tokio::task::JoinSet::new();
            while let Ok((tcp, _)) = listener.accept().await {
                clients.spawn(serve(
                    tcp,
                    refuses_upgrades,
                    order.clone(),
                    flood.clone(),
                    ping.clone(),
                ));
            }
        }));
        server
    }

    fn order(&self) -> Vec<&'static str> {
        self.order.lock().unwrap().clone()
    }

    fn count(&self, event: &str) -> usize {
        self.order().iter().filter(|seen| **seen == event).count()
    }
}

async fn serve(
    mut tcp: tokio::net::TcpStream,
    refuses_upgrades: bool,
    order: Order,
    flood: Arc<Notify>,
    ping: Arc<Notify>,
) {
    let note = |event| order.lock().unwrap().push(event);
    let mut method = [0; 4];
    tcp.peek(&mut method).await.unwrap();
    if method.starts_with(b"POST") || refuses_upgrades {
        note(if refuses_upgrades { "refused" } else { "https" });
        let _ = tcp
            .write_all(b"HTTP/1.1 503 Busy\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
            .await;
        return;
    }
    note("handshake");
    let mut config = tungstenite::protocol::WebSocketConfig::default();
    config.extensions.permessage_deflate = Some(DeflateConfig::default());
    let mut socket = tokio_tungstenite::accept_async_with_config(tcp, Some(config))
        .await
        .unwrap();
    loop {
        let message = tokio::select! {
            _ = flood.notified() => {
                for _ in 0..FLOOD {
                    socket.send(Message::Text(r#"{"type":"unasked"}"#.into())).await.unwrap();
                }
                continue;
            }
            _ = ping.notified() => {
                socket.send(Message::Ping(Default::default())).await.unwrap();
                continue;
            }
            message = socket.next() => message,
        };
        match message {
            Some(Ok(Message::Text(_))) => {
                note("write");
                for event in [
                    r#"{"type":"response.output_text.delta","delta":"done"}"#,
                    r#"{"type":"response.completed","response":{"id":"r","status":"completed","usage":{"input_tokens":1,"output_tokens":1}}}"#,
                ] {
                    if socket.send(Message::Text(event.into())).await.is_err() {
                        break;
                    }
                }
            }
            Some(Ok(Message::Pong(_))) => note("pong"),
            Some(Ok(_)) => {}
            Some(Err(_)) | None => return note("ended"),
        }
    }
}

/// Says yes until `withdrawn` is set, as when the run's model list is withdrawn. Question number `hold_at` is only answered once
/// `release` is notified.
struct Trust {
    withdrawn: AtomicBool,
    asked: AtomicUsize,
    hold_at: usize,
    held: Notify,
    release: Notify,
    order: Order,
}

impl Trust {
    fn held_at(hold_at: usize, order: &Order) -> Arc<Self> {
        Arc::new(Self {
            withdrawn: AtomicBool::new(false),
            asked: AtomicUsize::new(0),
            hold_at,
            held: Notify::new(),
            release: Notify::new(),
            order: order.clone(),
        })
    }
}

#[async_trait::async_trait]
impl BeforeAttempt for Trust {
    async fn check(&self) -> Result<(), ProviderError> {
        self.order.lock().unwrap().push("check");
        if self.asked.fetch_add(1, Ordering::SeqCst) + 1 == self.hold_at {
            self.held.notify_one();
            self.release.notified().await;
        }
        match self.withdrawn.load(Ordering::SeqCst) {
            true => Err(withdrawn()),
            false => Ok(()),
        }
    }
}

type Waits = Arc<Mutex<Vec<Duration>>>;

/// A ChatGPT sign-in as production uses it, whose retries don't wait in real time.
fn chatgpt(
    server: &Server,
    check: Arc<dyn BeforeAttempt>,
) -> (LiveProvider<OpenAiResponsesChatgpt>, Waits) {
    let (mut provider, waits) = chatgpt_without_check(server);
    provider.client = provider.client.clone().with_send_check(check);
    (provider, waits)
}

fn chatgpt_without_check(server: &Server) -> (LiveProvider<OpenAiResponsesChatgpt>, Waits) {
    let mut provider = super::super::websocket_tests::provider_at_url(server.url.clone());
    let mut frozen = (*provider.frozen).clone();
    let identity = include_str!("../../../tests/fixtures/chatgpt_codex_0_163_identity.json");
    frozen.chatgpt_wire = Some(serde_json::from_str(identity).unwrap());
    provider.frozen = Arc::new(frozen);
    let waits = use_virtual_retry_waits(&mut provider);
    (provider, waits)
}

fn prompt(text: String) -> CallOptions {
    CallOptions::new(vec![ChatMessage::new(
        Role::User,
        vec![ContentBlock::Text { text: text.into() }],
    )])
}

async fn send(
    provider: &LiveProvider<OpenAiResponsesChatgpt>,
    journal: Option<&Arc<Journal>>,
    cancel: &CancellationToken,
) -> Vec<NormalizedEvent> {
    step(
        provider,
        prompt("hi".into()),
        journal.cloned(),
        cancel.clone(),
    )
    .await
}

async fn answered(provider: &LiveProvider<OpenAiResponsesChatgpt>, journal: Option<&Arc<Journal>>) {
    let events = send(provider, journal, &CancellationToken::new()).await;
    assert!(terminal_error_if_any(&events).is_none(), "{events:?}");
    assert_eq!(attempt_records(&events).len(), 1);
}

async fn until(event: &str, mut happened: impl FnMut() -> bool) {
    broca_test_support::wait_until(event, || {
        std::future::ready(happened().then_some(()).ok_or_else(String::new))
    })
    .await;
}

fn socket(provider: &LiveProvider<OpenAiResponsesChatgpt>) -> Arc<Socket> {
    let state = provider.websocket.state.lock().unwrap();
    state.socket.clone().expect("the socket is connected")
}

/// The check's error with its code and cause, no attempt record, no retry, no wait, and no
/// switch to HTTPS now or for the rest of the run.
fn assert_stopped(
    provider: &LiveProvider<OpenAiResponsesChatgpt>,
    waits: &Waits,
    server: &Server,
    events: &[NormalizedEvent],
) {
    assert_blocked(events, 0);
    assert!(attempt_records(events).is_empty(), "{events:?}");
    assert_no_socket_fallback(provider, waits, server);
}

fn assert_no_socket_fallback(
    provider: &LiveProvider<OpenAiResponsesChatgpt>,
    waits: &Waits,
    server: &Server,
) {
    assert!(waits.lock().unwrap().is_empty());
    assert_eq!(server.count("https"), 0);
    assert_eq!(provider.websocket.state.lock().unwrap().failures, 0);
    assert!(!provider.websocket.forced_https());
}

fn assert_withheld(
    provider: &LiveProvider<OpenAiResponsesChatgpt>,
    waits: &Waits,
    server: &Server,
    events: &[NormalizedEvent],
    expected: &ProviderError,
) {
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
    assert_eq!(errors, [(expected, 0)]);
    assert!(attempt_records(events).is_empty(), "{events:?}");
    assert!(!events.iter().any(|event| matches!(
        event,
        NormalizedEvent::Control(
            ProviderControl::StepFinished { .. } | ProviderControl::Finished { .. }
        )
    )));
    assert_no_socket_fallback(provider, waits, server);
}

fn assert_gate(gate: &TestGate, expected: (usize, usize, usize, usize)) {
    let (preparations, claims, successful_claims, dropped_unused) = expected;
    assert_eq!(
        gate.counts(),
        Counts {
            preparations,
            claims,
            successful_claims,
            dropped_unused,
        }
    );
}

fn install_gate(provider: &mut LiveProvider<OpenAiResponsesChatgpt>, gate: &Arc<TestGate>) {
    provider.client = provider.client.clone().with_handoff_check(gate.clone());
}

#[tokio::test]
async fn handoff_order_on_new_and_reused_sockets() {
    for journaled in [false, true] {
        let server = Server::start(false).await;
        let (mut provider, waits) = chatgpt(&server, YesFor::new(usize::MAX, &server.order));
        let gate = Arc::new(TestGate::new(&server.order));
        install_gate(&mut provider, &gate);
        let journal = Journal::new(&server.order);
        let hook = journaled.then_some(&journal);

        answered(&provider, hook).await;
        assert_gate(&gate, (1, 1, 1, 0));
        server.ping.notify_one();
        until("the idle pong", || server.count("pong") == 1).await;
        assert_gate(&gate, (1, 1, 1, 0));
        answered(&provider, hook).await;

        let request: &[_] = if journaled {
            &[
                "check", "reserved", "prepare", "check", "claim", "write", "closed",
            ]
        } else {
            &["check", "prepare", "check", "claim", "write"]
        };
        assert_eq!(
            server.order(),
            [&["check", "handshake"], request, &["pong"], request].concat()
        );
        assert_gate(&gate, (2, 2, 2, 0));
        let closes = journal.closes();
        assert_eq!(closes.len(), if journaled { 2 } else { 0 });
        assert!(closes.iter().all(|close| close.sent == AttemptSent::Yes));
        assert_no_socket_fallback(&provider, &waits, &server);
    }
}

#[tokio::test]
async fn handoff_refusals_do_not_send_or_retry() {
    enum Refusal {
        Prepare,
        Catalog,
        Claim,
    }
    for journaled in [false, true] {
        for refusal in [Refusal::Prepare, Refusal::Catalog, Refusal::Claim] {
            let server = Server::start(false).await;
            let trust = Trust::held_at(3, &server.order);
            let (mut provider, waits) = chatgpt(&server, trust.clone());
            let gate = TestGate::new(&server.order);
            let gate = Arc::new(if matches!(refusal, Refusal::Prepare) {
                gate.refuse_at(1)
            } else {
                gate
            });
            install_gate(&mut provider, &gate);
            let journal = Journal::new(&server.order);
            let hook = journaled.then_some(&journal);
            let cancel = CancellationToken::new();
            let (events, ()) = tokio::join!(send(&provider, hook, &cancel), async {
                match refusal {
                    Refusal::Prepare => return,
                    Refusal::Catalog | Refusal::Claim => trust.held.notified().await,
                }
                assert_gate(&gate, (1, 0, 0, 0));
                match refusal {
                    Refusal::Prepare => unreachable!(),
                    Refusal::Catalog => trust.withdrawn.store(true, Ordering::SeqCst),
                    Refusal::Claim => gate.revoke(),
                }
                trust.release.notify_one();
            });

            let mut expected = vec!["check", "handshake", "check"];
            expected.extend(journaled.then_some("reserved"));
            expected.push("prepare");
            let error = match refusal {
                Refusal::Prepare => {
                    assert_gate(&gate, (1, 0, 0, 0));
                    preparation_refused()
                }
                Refusal::Catalog => {
                    expected.push("check");
                    assert_gate(&gate, (1, 0, 0, 1));
                    withdrawn()
                }
                Refusal::Claim => {
                    expected.extend(["check", "claim"]);
                    assert_gate(&gate, (1, 1, 0, 0));
                    claim_refused()
                }
            };
            expected.extend(journaled.then_some("closed"));
            assert_withheld(&provider, &waits, &server, &events, &error);
            until("the denied socket to retire", || server.count("ended") == 1).await;
            assert_eq!(
                server
                    .order()
                    .into_iter()
                    .filter(|event| *event != "ended")
                    .collect::<Vec<_>>(),
                expected
            );
            let closes = journal.closes();
            assert_eq!(closes.len(), usize::from(journaled));
            closes.iter().for_each(assert_never_sent);
        }
    }
}

/// A journal that can pause after writing the reservation or report a failed close.
struct SocketJournal {
    journal: Arc<Journal>,
    held: Notify,
    release: Notify,
    hold_reservation: bool,
    close_error: Option<ProviderError>,
}

#[async_trait::async_trait]
impl AttemptHook for SocketJournal {
    async fn before_send(
        &self,
        send: PhysicalSend,
        cancel: CancellationToken,
    ) -> Result<AttemptId, ProviderError> {
        let id = self.journal.before_send(send, cancel).await?;
        if self.hold_reservation {
            self.held.notify_one();
            self.release.notified().await;
        }
        Ok(id)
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
        self.close_error.clone().map_or(Ok(()), Err)
    }

    async fn warm_finished(
        &self,
        _id: AttemptId,
        _envelope: AttemptEnvelope,
        _sent: Option<WarmSent>,
        _warm_body_sha256: String,
    ) -> Result<(), ProviderError> {
        unreachable!("socket steps do not warm the cache")
    }
}

async fn send_with_socket_journal(
    provider: &LiveProvider<OpenAiResponsesChatgpt>,
    journal: Arc<SocketJournal>,
) -> Vec<NormalizedEvent> {
    let mut stream = broca_core::Provider::step_with_runtime(
        provider,
        StepId(1),
        Arc::new(prompt("hi".into())),
        StepRuntime {
            cancel: CancellationToken::new(),
            deadline: None,
            seal: None,
            progress: None,
            first_attempt: 0,
            before_attempt: None,
            attempt_hook: Some(journal),
        },
    )
    .await;
    let mut events = Vec::new();
    while let Some(event) = stream.recv().await {
        events.push(event);
    }
    events
}

#[tokio::test]
async fn handoff_waits_for_reservation_and_a_failed_close_replaces_refusal() {
    for fail_close in [false, true] {
        let server = Server::start(false).await;
        let (mut provider, waits) = chatgpt(&server, YesFor::new(usize::MAX, &server.order));
        let gate = Arc::new(TestGate::new(&server.order));
        install_gate(&mut provider, &gate);
        let close_error = transport_error("Socket reservation could not be closed.");
        let journal = Arc::new(SocketJournal {
            journal: Journal::new(&server.order),
            held: Notify::new(),
            release: Notify::new(),
            hold_reservation: true,
            close_error: fail_close.then(|| close_error.clone()),
        });
        let (events, ()) = tokio::join!(
            send_with_socket_journal(&provider, journal.clone()),
            async {
                journal.held.notified().await;
                assert_gate(&gate, (0, 0, 0, 0));
                assert_eq!(server.order(), ["check", "handshake", "check", "reserved"]);
                gate.revoke();
                journal.release.notify_one();
            }
        );
        let expected = if fail_close {
            close_error
        } else {
            preparation_refused()
        };
        assert_withheld(&provider, &waits, &server, &events, &expected);
        assert_gate(&gate, (1, 0, 0, 0));
        until("the denied socket to retire", || server.count("ended") == 1).await;
        assert_eq!(server.count("closed"), 1);
        assert_eq!(server.count("write"), 0);
        assert_eq!(server.count("check"), 2);
        let closes = journal.journal.closes();
        assert_eq!(closes.len(), 1);
        assert_never_sent(&closes[0]);
    }
}

#[tokio::test]
async fn handoff_cancellation_during_preparation_or_catalog_check_never_writes() {
    for journaled in [false, true] {
        for preparing in [true, false] {
            let server = Server::start(false).await;
            let trust = Trust::held_at(if preparing { usize::MAX } else { 3 }, &server.order);
            let (mut provider, waits) = chatgpt(&server, trust.clone());
            let gate = Arc::new(TestGate::new(&server.order).hold_at(if preparing {
                1
            } else {
                usize::MAX
            }));
            install_gate(&mut provider, &gate);
            let journal = Journal::new(&server.order);
            let cancel = CancellationToken::new();
            let (events, ()) = tokio::join!(
                send(&provider, journaled.then_some(&journal), &cancel),
                async {
                    if preparing {
                        gate.held.notified().await;
                        assert_eq!(socket(&provider).send.capacity(), 1);
                        // Incoming control frames are served even while preparation is waiting.
                        server.ping.notify_one();
                        until("a pong during preparation", || server.count("pong") == 1).await;
                    } else {
                        trust.held.notified().await;
                    }
                    assert_gate(&gate, (1, 0, 0, 0));
                    cancel.cancel();
                }
            );
            until("the cancelled socket to retire", || {
                server.count("ended") == 1
            })
            .await;
            assert_gate(&gate, (1, 0, 0, usize::from(!preparing)));
            assert_eq!(server.count("check"), if preparing { 2 } else { 3 });
            assert_eq!(server.count("write"), 0);
            assert_no_socket_fallback(&provider, &waits, &server);
            let records = attempt_records(&events);
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].outcome, AttemptOutcome::Cancelled);
            assert_eq!(
                (records[0].sent_at_ms, records[0].http_status),
                (None, None)
            );
            let closes = journal.closes();
            assert_eq!(closes.len(), usize::from(journaled));
            closes.iter().for_each(assert_never_sent);
        }
    }
}

#[tokio::test]
async fn handoff_gate_only_stops_a_queued_write_without_retaining_the_gate() {
    let server = Server::start(false).await;
    let (mut provider, waits) = chatgpt_without_check(&server);
    let gate = Arc::new(TestGate::new(&server.order));
    install_gate(&mut provider, &gate);
    answered(&provider, None).await;
    assert_eq!(server.order(), ["handshake", "prepare", "claim", "write"]);
    assert_gate(&gate, (1, 1, 1, 0));
    assert_eq!(
        Arc::strong_count(&gate),
        2,
        "only the test and the provider own the idle gate"
    );

    let socket = socket(&provider);
    let received = || socket.frames.text_received.load(Ordering::Relaxed);
    let before = received();
    server.flood.notify_one();
    until("the pump to stall", || received() - before == STALLED_AFTER).await;
    let cancel = CancellationToken::new();
    let (events, ()) = tokio::join!(send(&provider, None, &cancel), async {
        until("the request to be queued", || socket.send.capacity() == 0).await;
        assert_gate(&gate, (2, 1, 1, 0));
        assert_eq!(
            Arc::strong_count(&gate),
            3,
            "the step owns a client clone; the command does not own the gate"
        );
        gate.revoke();
        socket.recv.lock().await.recv().await.unwrap().unwrap();
    });
    assert_withheld(&provider, &waits, &server, &events, &claim_refused());
    assert_gate(&gate, (2, 2, 1, 0));
    assert!(socket.closed.load(Ordering::Acquire));
    assert_eq!(server.count("handshake"), 1);
    assert_eq!(server.count("write"), 1);
    assert_eq!(server.count("check"), 0);

    let next = Arc::new(TestGate::new(&server.order));
    install_gate(&mut provider, &next);
    answered(&provider, None).await;
    assert_gate(&gate, (2, 2, 1, 0));
    assert_gate(&next, (1, 1, 1, 0));
    assert_eq!(server.count("handshake"), 2);
    assert_eq!(server.count("write"), 2);
    assert_eq!(server.count("check"), 0);
    assert_no_socket_fallback(&provider, &waits, &server);
}

/// Only what connects or carries a model request is asked about: the pong between the two steps
/// is not. The handshake reserves nothing.
#[tokio::test]
async fn a_connection_and_each_request_are_checked_but_a_pong_is_not() {
    for journaled in [false, true] {
        let server = Server::start(false).await;
        let (provider, _) = chatgpt(&server, YesFor::new(usize::MAX, &server.order));
        let journal = Journal::new(&server.order);
        answered(&provider, journaled.then_some(&journal)).await;
        server.ping.notify_one();
        until("the idle pong", || server.count("pong") == 1).await;
        answered(&provider, journaled.then_some(&journal)).await;
        let request: &[_] = if journaled {
            &["check", "reserved", "check", "write", "closed"]
        } else {
            &["check", "check", "write"]
        };
        let expected = [&["check", "handshake"], request, &["pong"], request].concat();
        assert_eq!(server.order(), expected);
        assert!(journal
            .closes()
            .iter()
            .all(|close| close.sent == AttemptSent::Yes));
    }
}

/// Every refusal ends the step where it was given. Only the pump's comes after a reservation.
#[tokio::test]
async fn a_no_stops_the_connection_the_attempt_or_the_write() {
    for (journaled, yes, expected) in [
        (true, 0, &["check"][..]),
        (true, 1, &["check", "handshake", "check"]),
        (false, 2, &["check", "handshake", "check", "check"]),
        (
            true,
            2,
            &["check", "handshake", "check", "reserved", "check", "closed"],
        ),
    ] {
        let server = Server::start(false).await;
        let (provider, waits) = chatgpt(&server, YesFor::new(yes, &server.order));
        let journal = Journal::new(&server.order);
        let events = send(
            &provider,
            journaled.then_some(&journal),
            &CancellationToken::new(),
        )
        .await;
        assert_stopped(&provider, &waits, &server, &events);
        let mut seen = server.order();
        // The server may or may not have noticed yet that the retired socket ended.
        seen.retain(|event| *event != "ended");
        assert_eq!(seen, expected);
        let closes = journal.closes();
        assert_eq!(closes.len(), usize::from(journaled && yes == 2));
        closes.iter().for_each(assert_never_sent);
    }
}

/// A refused upgrade sends the request over HTTPS instead, which is checked like any other.
#[tokio::test]
async fn a_no_after_a_refused_upgrade_stops_the_request_over_https() {
    let server = Server::start(true).await;
    let (provider, waits) = chatgpt(&server, YesFor::new(1, &server.order));
    let journal = Journal::new(&server.order);
    let events = send(&provider, Some(&journal), &CancellationToken::new()).await;
    assert_blocked(&events, 0);
    assert!(attempt_records(&events).is_empty(), "{events:?}");
    assert!(waits.lock().unwrap().is_empty());
    assert_eq!(server.order(), ["check", "refused", "check"]);
    assert!(journal.closes().is_empty());
}

/// The pump is busy delivering records nobody reads yet, so the request waits in its queue. The
/// run's model list is withdrawn meanwhile. The pump then asks the check and writes nothing.
#[tokio::test]
async fn a_request_queued_behind_a_stalled_pump_is_checked_when_its_turn_comes() {
    for reused in [false, true] {
        let server = Server::start(false).await;
        // The question asked before the attempt starts: the second on a new socket, and the
        // fourth of the run on the socket an earlier step connected.
        let trust = Trust::held_at(if reused { 4 } else { 2 }, &server.order);
        let (provider, waits) = chatgpt(&server, trust.clone());
        let journal = Journal::new(&server.order);
        if reused {
            answered(&provider, Some(&journal)).await;
        }
        let cancel = CancellationToken::new();
        let (events, ()) = tokio::join!(send(&provider, Some(&journal), &cancel), async {
            trust.held.notified().await;
            let socket = socket(&provider);
            let received = || socket.frames.text_received.load(Ordering::Relaxed);
            let before = received();
            server.flood.notify_one();
            until("the pump to stall", || received() - before == STALLED_AFTER).await;
            trust.release.notify_one();
            until("the request to be queued", || socket.send.capacity() == 0).await;
            trust.withdrawn.store(true, Ordering::SeqCst);
            socket.recv.lock().await.recv().await.unwrap().unwrap();
        });
        assert_stopped(&provider, &waits, &server, &events);
        assert_eq!(server.count("handshake"), 1);
        assert_eq!(server.count("write"), usize::from(reused));
        assert_eq!(
            trust.asked.load(Ordering::SeqCst),
            if reused { 5 } else { 3 }
        );
        let closes = journal.closes();
        assert_eq!(closes.len(), 1 + usize::from(reused));
        assert_never_sent(closes.last().unwrap());
        if reused {
            assert_eq!(closes[0].sent, AttemptSent::Yes);
        }
    }
}

/// The pump is still asking when the attempt's time runs out. That request is never written, so
/// its reservation is closed as never sent. The ordinary retry reserves and sends its own.
#[tokio::test]
async fn a_request_that_expires_while_the_pump_asks_is_never_written() {
    let server = Server::start(false).await;
    let trust = Trust::held_at(3, &server.order);
    let (provider, waits) = chatgpt(&server, trust.clone());
    let journal = Journal::new(&server.order);
    let cancel = CancellationToken::new();
    let (events, ()) = tokio::join!(send(&provider, Some(&journal), &cancel), async {
        trust.held.notified().await;
        tokio::time::pause();
        tokio::time::advance(STREAM_IDLE_TIMEOUT).await;
        tokio::time::resume();
        // A yes that comes once the attempt has ended has nothing left to send.
        until("the reservation to close", || server.count("closed") > 0).await;
        trust.release.notify_one();
    });
    assert!(terminal_error_if_any(&events).is_none(), "{events:?}");
    assert_eq!(waits.lock().unwrap().len(), 1);
    assert_eq!(server.count("write"), 1);
    assert_eq!(server.count("https"), 0);
    let records = attempt_records(&events);
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].outcome, AttemptOutcome::ChunkError);
    assert_eq!(
        (records[0].sent_at_ms, records[0].http_status),
        (None, None)
    );
    let closes = journal.closes();
    assert_eq!(closes.len(), 2);
    assert_never_sent(&closes[0]);
    assert_eq!(closes[1].sent, AttemptSent::Yes);
    assert_eq!(closes[1].outcome, BillingAttemptOutcome::Complete);
}

#[tokio::test]
async fn a_request_cancelled_while_the_pump_asks_is_never_written() {
    for journaled in [false, true] {
        let server = Server::start(false).await;
        let trust = Trust::held_at(3, &server.order);
        let (provider, _) = chatgpt(&server, trust.clone());
        let journal = Journal::new(&server.order);
        let cancel = CancellationToken::new();
        let hook = journaled.then_some(&journal);
        let (events, ()) = tokio::join!(send(&provider, hook, &cancel), async {
            trust.held.notified().await;
            cancel.cancel();
        });
        // A yes that comes once the attempt has ended has nothing left to send.
        trust.release.notify_one();
        until("the socket to end", || server.count("ended") == 1).await;
        assert_eq!(server.count("write"), 0);
        assert_eq!(server.count("https"), 0);
        let records = attempt_records(&events);
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].outcome, AttemptOutcome::Cancelled);
        assert_eq!(
            (records[0].sent_at_ms, records[0].http_status),
            (None, None)
        );
        let closes = journal.closes();
        assert_eq!(closes.len(), usize::from(journaled));
        closes.iter().for_each(assert_never_sent);
    }
}

/// A connected socket with the identity of `like`, so that the next attempt reuses it. Its other
/// end is returned, and takes in `capacity` bytes before someone reads it.
async fn small_socket(like: &Socket, capacity: usize) -> (Arc<Socket>, tokio::io::DuplexStream) {
    let (io, peer) = tokio::io::duplex(capacity);
    let stream = tokio_tungstenite::WebSocketStream::from_raw_socket(
        io,
        tungstenite::protocol::Role::Client,
        None,
    )
    .await;
    let (send, commands) = mpsc::channel(1);
    let (messages, recv) = mpsc::channel(8);
    let (attempt_active, activity) = tokio::sync::watch::channel(false);
    let socket = Arc::new(Socket {
        auth_revision: like.auth_revision,
        credential_id: like.credential_id.clone(),
        account_ref: like.account_ref.clone(),
        url: like.url.clone(),
        continuation: Mutex::new(None),
        send,
        recv: tokio::sync::Mutex::new(recv),
        shutdown: CancellationToken::new(),
        closed: Arc::default(),
        close_code: Arc::default(),
        frames: Arc::default(),
        headers: like.headers.clone(),
        generation: like.generation + 1,
        established_at: SleepAwareInstant::now(),
        last_completed_at: Mutex::new(None),
        attempt_active,
    });
    spawn_pump(
        stream,
        commands,
        messages,
        socket.shutdown.clone(),
        (
            socket.closed.clone(),
            socket.close_code.clone(),
            socket.frames.clone(),
        ),
        activity,
        None,
    );
    (socket, peer)
}

/// The pump has written the first bytes of a request when it is stopped, so the attempt never
/// hears whether the write succeeded. That attempt stays recorded as sent. The ordinary retry
/// has its own reservation and goes over a new socket, and nothing goes over HTTPS.
#[tokio::test]
async fn a_lost_answer_after_the_write_began_stays_possibly_sent() {
    let server = Server::start(false).await;
    let (provider, waits) = chatgpt(&server, YesFor::new(usize::MAX, &server.order));
    let journal = Journal::new(&server.order);
    answered(&provider, Some(&journal)).await;
    let (stopped, mut peer) = small_socket(&socket(&provider), 16).await;
    provider.websocket.state.lock().unwrap().socket = Some(stopped.clone());
    let cancel = CancellationToken::new();
    let (events, ()) = tokio::join!(send(&provider, Some(&journal), &cancel), async {
        peer.read_exact(&mut [0; 4]).await.unwrap();
        stopped.shutdown.cancel();
    });
    assert!(terminal_error_if_any(&events).is_none(), "{events:?}");
    assert_eq!(waits.lock().unwrap().len(), 1);
    assert_eq!(server.count("handshake"), 2);
    assert_eq!(server.count("write"), 2);
    assert_eq!(server.count("https"), 0);
    let records = attempt_records(&events);
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].outcome, AttemptOutcome::ChunkError);
    assert!(records[0].sent_at_ms.is_some());
    let closes = journal.closes();
    assert_eq!(closes.len(), 3);
    assert_eq!(closes[1].sent, AttemptSent::Yes);
    assert_eq!(closes[1].outcome, BillingAttemptOutcome::ChunkError);
    assert_eq!(closes[1].http_status, Some(101));
    assert_eq!(closes[2].outcome, BillingAttemptOutcome::Complete);
}

/// The pump settles that a request may have been written before its first byte leaves, and skips
/// a request that was given up, even one its check would allow.
#[tokio::test]
async fn the_claim_is_settled_before_the_write_and_a_revoked_command_is_skipped() {
    let server = Server::start(false).await;
    let (provider, _) = chatgpt(&server, YesFor::new(usize::MAX, &server.order));
    answered(&provider, None).await;
    let (socket, mut peer) = small_socket(&socket(&provider), 4096).await;
    let queue = |text: &str, claim: &Arc<FrameClaim>| {
        let (result, answer) = oneshot::channel();
        let command = SendCommand {
            quota_observer: None,
            text: text.into(),
            response_create: true,
            check: Default::default(),
            handoff_claim: None,
            claim: claim.clone(),
            result,
        };
        socket.send.try_send(command).ok().unwrap();
        answer
    };
    let client = build_provider_http_client();
    let revoked = Arc::new(FrameClaim::default());
    let mut trace = AttemptTrace::default();
    drop(QueuedRequest::new(&mut trace, &client, &revoked));
    assert!(!trace.model_request_may_be_written);
    // Its receiver is still there, so only the claim tells the pump to skip it.
    queue("given up", &revoked).await.unwrap_err();
    assert_eq!(socket.frames.snapshot()[0], 0);

    let written = Arc::new(FrameClaim::default());
    queue("wanted", &written).await.unwrap().unwrap();
    drop(QueuedRequest::new(&mut trace, &client, &written));
    assert!(trace.model_request_may_be_written);
    socket.shutdown.cancel();
    drop(socket);
    let mut wire = Vec::new();
    peer.read_to_end(&mut wire).await.unwrap();
    // One masked frame of six bytes, then the close frame.
    assert_eq!(wire[..2], [0x81, 0x80 | 6]);
    assert_eq!(wire[2 + 4 + 6], 0x88);
}

async fn queue_handoff(
    socket: &Socket,
    frame: &Arc<FrameClaim>,
    handoff_claim: Box<dyn HandoffClaim>,
    check: send_check::SendCheck,
    text: &str,
) -> oneshot::Receiver<Result<Instant, SendFailure>> {
    let (result, answer) = oneshot::channel();
    socket
        .send
        .send(SendCommand {
            quota_observer: None,
            text: text.into(),
            response_create: true,
            check,
            handoff_claim: Some(handoff_claim),
            claim: frame.clone(),
            result,
        })
        .await
        .ok()
        .unwrap();
    answer
}

#[tokio::test]
async fn handoff_frame_claim_can_still_lose_and_the_pump_serves_the_next_command() {
    let server = Server::start(false).await;
    let (provider, _) = chatgpt_without_check(&server);
    answered(&provider, None).await;
    let (socket, peer) = small_socket(&socket(&provider), 4096).await;
    let mut peer = tokio_tungstenite::WebSocketStream::from_raw_socket(
        peer,
        tungstenite::protocol::Role::Server,
        None,
    )
    .await;

    let frame = Arc::new(FrameClaim::default());
    let lost = Arc::new(TestGate::new(&server.order).on_claim({
        let frame = frame.clone();
        move || assert!(frame.revoke(), "the pump must not have begun the write")
    }));
    let client = build_provider_http_client().with_handoff_check(lost.clone());
    let mut trace = AttemptTrace {
        http_status: Some(101),
        sent_at_ms: Some(42),
        transport: Some("websocket".into()),
        ..Default::default()
    };
    let queued = QueuedRequest::new(&mut trace, &client, &frame);
    let claim = lost.prepare().await.unwrap();
    let answer = queue_handoff(&socket, &frame, claim, Default::default(), "lost").await;
    assert!(answer.await.is_err());
    drop(queued);
    assert_gate(&lost, (1, 1, 1, 0));
    assert!(trace.never_sent());
    assert_eq!((trace.sent_at_ms, trace.http_status), (None, None));

    // Keep the receiver live, so only the frame claim tells the pump not to call the gate.
    let frame = Arc::new(FrameClaim::default());
    let trust = Trust::held_at(1, &server.order);
    let check = build_provider_http_client().with_send_check(trust.clone());
    let claim = lost.prepare().await.unwrap();
    let answer = queue_handoff(&socket, &frame, claim, check.send_check, "given up").await;
    trust.held.notified().await;
    assert!(frame.revoke());
    trust.release.notify_one();
    assert!(answer.await.is_err());
    assert_gate(&lost, (2, 1, 1, 1));

    let denied = TestGate::new(&server.order);
    let frame = Arc::new(FrameClaim::default());
    let claim = denied.prepare().await.unwrap();
    denied.revoke();
    let answer = queue_handoff(&socket, &frame, claim, Default::default(), "denied").await;
    assert!(
        matches!(answer.await.unwrap(), Err(SendFailure::NotAllowed(error)) if *error == claim_refused())
    );
    assert!(frame.revoke());
    assert_gate(&denied, (1, 1, 0, 0));

    let allowed = TestGate::new(&server.order);
    let frame = Arc::new(FrameClaim::default());
    let claim = allowed.prepare().await.unwrap();
    let answer = queue_handoff(&socket, &frame, claim, Default::default(), "allowed").await;
    answer.await.unwrap().unwrap();
    assert!(
        !frame.revoke(),
        "a frame with a write begun stays possibly sent"
    );
    assert_gate(&allowed, (1, 1, 1, 0));
    assert_gate(&denied, (1, 1, 0, 0));
    assert_eq!(socket.frames.snapshot()[0], 1);
    assert_eq!(
        peer.next().await.unwrap().unwrap(),
        Message::Text("allowed".into())
    );
}
