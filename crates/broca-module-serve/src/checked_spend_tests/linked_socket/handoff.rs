use super::*;
use broca_core::provider::{BeforeAttempt, StepRuntime};
use broca_core::run::{AttemptHook, PhysicalSend};
use broca_core::Provider;
use broca_protocol::provider::{AttemptOutcome, ModelAttempt, NormalizedEvent, ProviderControl};
use broca_protocol::{CallOptions, ContentBlock, ErrorClass, Message, ProviderError, Role, StepId};
use broca_provider::families::anthropic_apikey_frozen_config;
use broca_provider::wire::AuthHandle;
use broca_provider::{
    live_provider_with_options, HandoffCheck, ProviderHttpClient, ProviderOptions,
};
use broca_records::record::{AttemptEnvelope, AttemptId, AttemptSent, BillingAttemptOutcome};
use broca_session_loop::payer_handoff::PayerHandoff;
use std::io::Read;
use std::net::SocketAddr;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

const MODEL: &str = "claude-fixture";

#[derive(Default)]
struct Catalog {
    checks: AtomicUsize,
    gate: Option<Arc<CatalogGate>>,
}

#[derive(Default)]
struct CatalogGate {
    prepared: Notify,
    resume: Notify,
}

#[async_trait::async_trait]
impl BeforeAttempt for Catalog {
    async fn check(&self) -> Result<(), ProviderError> {
        if self.checks.fetch_add(1, Ordering::SeqCst) == 1 {
            if let Some(gate) = &self.gate {
                gate.prepared.notify_one();
                gate.resume.notified().await;
            }
        }
        Ok(())
    }
}

#[derive(Default)]
struct Journal(Mutex<Vec<Receipt>>);

struct Receipt {
    id: AttemptId,
    compressed: bool,
    settlement: Option<(AttemptSent, BillingAttemptOutcome, Option<u16>)>,
}

#[async_trait::async_trait]
impl AttemptHook for Journal {
    async fn before_send(
        &self,
        send: PhysicalSend,
        _: CancellationToken,
    ) -> Result<AttemptId, ProviderError> {
        let mut receipts = self.0.lock().unwrap();
        let index = u32::try_from(receipts.len()).unwrap() + 1;
        assert_eq!(send.send_index, index);
        let id = AttemptId::from_bytes(u128::from(index).to_be_bytes());
        receipts.push(Receipt {
            id: id.clone(),
            compressed: send.compressed,
            settlement: None,
        });
        Ok(id)
    }

    async fn finished(
        &self,
        id: AttemptId,
        attempt: ModelAttempt,
        outcome: BillingAttemptOutcome,
        response: Option<AttemptEnvelope>,
    ) -> Result<(), ProviderError> {
        let reported = response
            .expect("settlement includes response evidence")
            .sent;
        // A send is timed on the attempt. A refusal must say explicitly that it never sent.
        let sent = if attempt.sent_at_ms.is_some() {
            assert_ne!(reported, AttemptSent::No);
            AttemptSent::Yes
        } else {
            reported
        };
        let mut receipts = self.0.lock().unwrap();
        let receipt = receipts
            .iter_mut()
            .find(|receipt| receipt.id == id)
            .unwrap();
        assert!(receipt
            .settlement
            .replace((sent, outcome, attempt.http_status))
            .is_none());
        Ok(())
    }
}

impl Journal {
    fn assert_settled(&self, expected: &[(bool, AttemptSent, BillingAttemptOutcome, Option<u16>)]) {
        let actual: Vec<_> = self
            .0
            .lock()
            .unwrap()
            .iter()
            .map(|receipt| {
                let (sent, outcome, status) =
                    receipt.settlement.expect("every reservation settles");
                (receipt.compressed, sent, outcome, status)
            })
            .collect();
        assert_eq!(actual, expected);
    }
}

fn provider(
    address: SocketAddr,
    gzip: bool,
    catalog: Arc<Catalog>,
    handoff: Arc<PayerHandoff<Client>>,
) -> Box<dyn Provider> {
    let mut frozen = anthropic_apikey_frozen_config(MODEL);
    let client = if gzip {
        frozen.base_url = Some(format!("http://api.anthropic.com:{}", address.port()));
        ProviderHttpClient::resolving_anthropic_api_to(address, true)
    } else {
        frozen.base_url = Some(format!("http://{address}"));
        broca_provider::build_provider_http_client()
    };
    live_provider_with_options(
        Some(client.with_send_check(catalog).with_handoff_check(handoff)),
        frozen,
        AuthHandle::None,
        ProviderOptions::default(),
    )
    .unwrap()
}

async fn send(
    provider: &dyn Provider,
    journal: Arc<Journal>,
    prompt: String,
) -> Vec<NormalizedEvent> {
    let mut stream = provider
        .step_with_runtime(
            StepId(1),
            Arc::new(CallOptions::new(vec![Message::new(
                Role::User,
                vec![ContentBlock::Text {
                    text: prompt.into(),
                }],
            )])),
            StepRuntime {
                cancel: CancellationToken::new(),
                deadline: None,
                seal: None,
                progress: None,
                first_attempt: 0,
                attempt_hook: Some(journal),
                before_attempt: None,
            },
        )
        .await;
    let mut events = Vec::new();
    while let Some(event) = stream.recv().await {
        events.push(event);
    }
    events
}

#[derive(Debug)]
struct ModelRequest {
    gzip: bool,
    body: Vec<u8>,
}

async fn answer(stream: TcpStream, refuse_gzip: bool) -> ModelRequest {
    let mut stream = BufReader::new(stream);
    let mut line = String::new();
    stream.read_line(&mut line).await.unwrap();
    assert_eq!(line, "POST /v1/messages HTTP/1.1\r\n");
    let mut length = None;
    let mut gzip = false;
    loop {
        line.clear();
        assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                length = Some(value.trim().parse::<usize>().unwrap());
            } else if name.eq_ignore_ascii_case("content-encoding") {
                assert_eq!(value.trim(), "gzip");
                gzip = true;
            }
        }
    }
    let mut body = vec![0; length.expect("model request has a body")];
    stream.read_exact(&mut body).await.unwrap();
    if gzip {
        let mut plain = Vec::new();
        flate2::read::GzDecoder::new(body.as_slice())
            .read_to_end(&mut plain)
            .unwrap();
        body = plain;
    }

    let sse = concat!(
        "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_fixture\",\"content\":[],\"usage\":{\"input_tokens\":7,\"output_tokens\":0}}}\n\n",
        "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\n",
        "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
    );
    let (status, kind, reply) = if refuse_gzip {
        assert!(gzip, "only the first, compressed request gets a 415");
        ("415 Unsupported Media Type", "application/json", "{}")
    } else {
        ("200 OK", "text/event-stream", sse)
    };
    stream.get_mut().write_all(format!(
        "HTTP/1.1 {status}\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
        reply.len()
    ).as_bytes()).await.unwrap();
    ModelRequest { gzip, body }
}

async fn model_requests(
    listener: TcpListener,
    refuse_gzip: bool,
    mut finished: oneshot::Receiver<()>,
) -> Vec<ModelRequest> {
    let mut requests = Vec::new();
    loop {
        tokio::select! {
            // Count a connection already waiting to be accepted even if the caller is done.
            biased;
            stream = listener.accept() => {
                assert!(requests.len() < 2, "unexpected third model request");
                requests.push(answer(stream.unwrap().0, refuse_gzip && requests.is_empty()).await);
            }
            result = &mut finished => {
                result.unwrap();
                return requests;
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Boundary {
    FinalObservation,
    FinalCatalog,
    GzipResend,
}

struct StepResult {
    events: Vec<NormalizedEvent>,
    requests: Vec<ModelRequest>,
    journal: Arc<Journal>,
}

impl StepResult {
    fn terminal(&self) -> &ProviderControl {
        let terminals: Vec<_> = self
            .events
            .iter()
            .filter_map(|event| match event {
                NormalizedEvent::Control(
                    end @ (ProviderControl::Finished { .. } | ProviderControl::Error { .. }),
                ) => Some(end),
                _ => None,
            })
            .collect();
        let [terminal] = terminals.as_slice() else {
            panic!("expected one provider terminal: {:?}", self.events);
        };
        terminal
    }

    fn success(&self) {
        assert!(
            matches!(
                self.terminal(),
                ProviderControl::Finished {
                    retries_used: 0,
                    ..
                }
            ),
            "{:?}",
            self.events
        );
    }

    fn withheld(&self) -> &ProviderError {
        let ProviderControl::Error {
            error,
            retries_used: 0,
        } = self.terminal()
        else {
            panic!("expected a refusal without a retry: {:?}", self.events);
        };
        error
    }

    fn attempts(&self) -> Vec<&ModelAttempt> {
        self.events
            .iter()
            .filter_map(|event| match event {
                NormalizedEvent::Control(ProviderControl::AttemptFinished { attempt }) => {
                    Some(attempt)
                }
                _ => None,
            })
            .collect()
    }
}

fn assert_owner_changed(error: &ProviderError) {
    assert_eq!(error.class, ErrorClass::Permanent);
    assert_eq!(
        error.provider_code.as_deref(),
        Some("billing_owner_changed")
    );
    assert_eq!(error.status, None);
    assert_eq!(error.retry_after_secs, None);
}

async fn run_handoff(cipher: Cipher, boundary: Boundary, change_payer: bool) -> StepResult {
    let mut stamps = vec![original(), original()];
    let changed = if change_payer {
        linked_stamp(Some(OTHER_AGENT), Some(PROJECT))
    } else {
        original()
    };
    if boundary != Boundary::FinalObservation {
        // The provider must prepare against the original payer before the later observation.
        stamps.push(original());
    }
    stamps.push(changed);
    let observations = stamps.len();
    let mut socket = Socket::new(
        &format!(
            "linked-handoff-{}-{boundary:?}-{change_payer}",
            cipher.label()
        ),
        stamps,
        BudgetSocketReplies::default(),
        true,
    )
    .await;
    let memory = MemoryBackend::default();
    let mut session = socket.bound(&memory, cipher, original()).await;
    let selected = selection(CREDENTIAL);
    let budget = socket.start(&mut session, &selected).await;
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    drive(&mut session, &mut link, writer.arm_payer_lane())
        .await
        .unwrap();
    ready(
        drive(
            &mut session,
            &mut link,
            socket.check(&budget, &mut writer, &selected, PRICE, false),
        )
        .await,
    );
    let before = session.next_seq();
    socket.trace(2, 2, &[(ADMISSION, false), (FIRST_EXTENSION, false)]);
    let opener = opener();
    let extension = payer_request(FIRST_EXTENSION, Some(PRICE), Some(HOLD), true);
    socket.requests(2, 2, &[opener.clone(), extension.clone()]);
    assert!(budget.has_hold());

    let handoff = Arc::new(PayerHandoff::new(
        writer
            .payer_handle(triple(&socket.identity), socket.scope.clone(), RUN.into())
            .unwrap(),
        socket.client.clone(),
    ));
    let catalog = Arc::new(Catalog {
        gate: (boundary == Boundary::FinalCatalog).then(|| Arc::new(CatalogGate::default())),
        ..Default::default()
    });
    let gzip = boundary == Boundary::GzipResend;
    let prompt = if gzip {
        "n".repeat(20_000)
    } else {
        "linked service proof".into()
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let provider = provider(
        listener.local_addr().unwrap(),
        gzip,
        catalog.clone(),
        handoff.clone(),
    );
    let journal = Arc::new(Journal::default());
    let (finished, stop) = oneshot::channel();
    let (events, requests, ()) = drive(&mut session, &mut link, async {
        tokio::join!(
            async {
                let events = send(provider.as_ref(), journal.clone(), prompt.clone()).await;
                finished.send(()).unwrap();
                events
            },
            model_requests(listener, gzip, stop),
            async {
                if let Some(gate) = &catalog.gate {
                    gate.prepared.notified().await;
                    assert_eq!(socket.describes.count(), 3);
                    // The transport already holds permission to send from the payer check.
                    // A fresh decision can revoke it while the catalog check is still held.
                    match handoff.prepare().await {
                        Err(error) if change_payer => assert_owner_changed(&error),
                        Ok(_) if !change_payer => {}
                        _ => panic!("the second preparation disagreed with the observed payer"),
                    }
                    gate.resume.notify_one();
                }
            },
        )
    })
    .await;
    let expected_checks = match boundary {
        Boundary::FinalObservation if change_payer => 1,
        Boundary::FinalObservation | Boundary::FinalCatalog => 2,
        Boundary::GzipResend if change_payer => 3,
        Boundary::GzipResend => 4,
    };
    assert_eq!(catalog.checks.load(Ordering::SeqCst), expected_checks);
    for request in &requests {
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        assert_eq!(body["model"], MODEL);
        assert_eq!(body["messages"][0]["content"][0]["text"], prompt);
    }

    let binding = session.operations.owner.billing_binding().unwrap().clone();
    assert_eq!(binding.changed(), change_payer);
    assert_eq!(binding.agent_id(), Some(AGENT));
    assert_eq!(binding.project_id(), Some(PROJECT));
    assert_eq!(session.next_seq(), before + u64::from(change_payer));
    if change_payer {
        // Simulate power loss before closing the session can make the payer lock durable.
        let durable = memory.power_loss();
        let view = Session::view(&durable, addr(), &triple(&socket.identity), &key())
            .await
            .unwrap();
        assert_eq!(view.operations.owner.billing_binding(), Some(&binding));
        let locks: Vec<_> = view
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .filter_map(|(seq, record)| match record {
                Record::BillingBinding(binding) if binding.changed() => Some((seq, binding)),
                _ => None,
            })
            .collect();
        assert_eq!(locks, [(before, binding)]);
    }

    for _ in 2..observations {
        assert!(
            matches!(socket.events.try_recv(), Ok(CheckedEvent::Observation(scope, _)) if *scope == socket.scope)
        );
    }
    assert!(
        socket.events.try_recv().is_err(),
        "handoff only observes; it does not ask the budget owner"
    );
    socket.requests(2, observations, &[opener.clone(), extension.clone()]);
    assert!(
        budget.latest().is_none(),
        "handoff did not create a budget pause or card"
    );
    assert!(budget.has_hold());
    budget
        .release(RUN, || async {
            panic!("cleanup already has the original hold")
        })
        .await;
    socket.requests(3, observations, &[opener, extension, release()]);
    drop((budget, writer, link, provider, handoff));
    socket.finish(true).await;
    StepResult {
        events,
        requests,
        journal,
    }
}

const COMPLETE: (bool, AttemptSent, BillingAttemptOutcome, Option<u16>) = (
    false,
    AttemptSent::Yes,
    BillingAttemptOutcome::Complete,
    Some(200),
);
const WITHHELD: (bool, AttemptSent, BillingAttemptOutcome, Option<u16>) = (
    false,
    AttemptSent::No,
    BillingAttemptOutcome::Cancelled,
    None,
);
const REFUSED_GZIP: (bool, AttemptSent, BillingAttemptOutcome, Option<u16>) = (
    true,
    AttemptSent::Yes,
    BillingAttemptOutcome::CompressionRefused,
    Some(415),
);

#[tokio::test]
async fn final_observation_gates_an_allowed_reservation_in_both_session_ciphers() {
    for cipher in Cipher::ALL {
        let same = run_handoff(cipher, Boundary::FinalObservation, false).await;
        same.success();
        assert!(matches!(
            same.requests.as_slice(),
            [ModelRequest { gzip: false, .. }]
        ));
        same.journal.assert_settled(&[COMPLETE]);

        let changed = run_handoff(cipher, Boundary::FinalObservation, true).await;
        assert_owner_changed(changed.withheld());
        assert!(changed.requests.is_empty());
        assert!(changed.attempts().is_empty());
        changed.journal.assert_settled(&[WITHHELD]);
    }
}

#[tokio::test]
async fn payer_change_behind_the_final_catalog_check_revokes_the_prepared_send() {
    let same = run_handoff(Cipher::None, Boundary::FinalCatalog, false).await;
    same.success();
    assert!(matches!(
        same.requests.as_slice(),
        [ModelRequest { gzip: false, .. }]
    ));
    same.journal.assert_settled(&[COMPLETE]);

    let changed = run_handoff(Cipher::None, Boundary::FinalCatalog, true).await;
    let error = changed.withheld();
    assert_eq!(error.class, ErrorClass::Transient);
    assert_eq!(error.provider_code, None);
    assert!(changed.requests.is_empty());
    assert!(changed.attempts().is_empty());
    changed.journal.assert_settled(&[WITHHELD]);
}

#[tokio::test]
async fn withholding_the_uncompressed_resend_retains_the_first_physical_send() {
    let same = run_handoff(Cipher::None, Boundary::GzipResend, false).await;
    same.success();
    let [compressed, identity] = same.requests.as_slice() else {
        panic!("expected a compressed send and an identity resend");
    };
    assert!(compressed.gzip);
    assert!(!identity.gzip);
    // The compressed form pads the JSON with whitespace; the resend uses the identity bytes.
    let padding = compressed
        .body
        .strip_prefix(identity.body.as_slice())
        .and_then(|tail| tail.strip_prefix(b"\n"))
        .expect("the compressed send contains the identity body followed by padding");
    assert!(padding.iter().all(|&byte| matches!(byte, b' ' | b'\t')));
    same.journal.assert_settled(&[REFUSED_GZIP, COMPLETE]);

    let changed = run_handoff(Cipher::None, Boundary::GzipResend, true).await;
    assert_owner_changed(changed.withheld());
    assert!(matches!(
        changed.requests.as_slice(),
        [ModelRequest { gzip: true, .. }]
    ));
    changed.journal.assert_settled(&[REFUSED_GZIP, WITHHELD]);
    let attempts = changed.attempts();
    let [first] = attempts.as_slice() else {
        panic!("expected telemetry for the first physical send only: {attempts:?}");
    };
    assert_eq!(first.outcome, AttemptOutcome::HttpError);
    assert_eq!(first.http_status, Some(415));
    assert!(first.sent_at_ms.is_some());
}
