use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};

use broca_core::provider::{BeforeAttempt, StepRuntime};
use broca_core::run::{AttemptHook, PhysicalSend};
use broca_core::Provider;
use broca_protocol::provider::{ModelAttempt, NormalizedEvent, ProviderControl};
use broca_protocol::{CallOptions, ContentBlock, Message, Role, StepId};
use broca_provider::families::anthropic_apikey_frozen_config;
use broca_provider::wire::AuthHandle;
use broca_provider::{build_provider_http_client, live_provider_with_options, ProviderOptions};
use broca_records::record::{AttemptEnvelope, AttemptId, AttemptSent, BillingAttemptOutcome};
use broca_session_store::record::{PartKind, PartRef};
use broca_session_store::session::SessionError;
use broca_test_support::capture_logs;
use futures::poll;
use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::durable::{Durable, PartStore};
use crate::parts::{DeploymentParts, Parts, SharedParts};
use crate::session_payer::tests::end;

#[derive(Default)]
struct Journal(Mutex<Option<(AttemptId, Option<AttemptEnvelope>)>>);

#[async_trait]
impl AttemptHook for Journal {
    async fn before_send(
        &self,
        _: PhysicalSend,
        _: CancellationToken,
    ) -> Result<AttemptId, ProviderError> {
        let id = broca_core::attempt_id::mint_attempt_id().unwrap();
        assert!(self.0.lock().unwrap().replace((id.clone(), None)).is_none());
        Ok(id)
    }

    async fn finished(
        &self,
        id: AttemptId,
        attempt: ModelAttempt,
        outcome: BillingAttemptOutcome,
        response: Option<AttemptEnvelope>,
    ) -> Result<(), ProviderError> {
        let mut entry = self.0.lock().unwrap();
        let (reserved, close) = entry.as_mut().expect("send reserved before settlement");
        assert_eq!(*reserved, id);
        let response = response.expect("settlement reports whether anything was sent");
        assert!(close
            .replace(AttemptEnvelope {
                outcome,
                sent_at_ms: attempt.sent_at_ms,
                http_status: attempt.http_status,
                ..response
            })
            .is_none());
        Ok(())
    }
}

impl Journal {
    fn assert_withheld(&self) {
        let entry = self.0.lock().unwrap();
        let close = entry.as_ref().unwrap().1.as_ref().unwrap();
        assert_eq!(
            *close,
            AttemptEnvelope {
                sent: AttemptSent::No,
                outcome: BillingAttemptOutcome::Cancelled,
                finished_at_ms: close.finished_at_ms,
                ..Default::default()
            }
        );
    }
}

#[derive(Default)]
struct Barrier {
    reached: Notify,
    release: Notify,
}

#[derive(Default)]
struct Catalog {
    asks: AtomicUsize,
    barrier: Option<Arc<Barrier>>,
    refusal: Option<ProviderError>,
}

#[async_trait]
impl BeforeAttempt for Catalog {
    async fn check(&self) -> Result<(), ProviderError> {
        match self.asks.fetch_add(1, Ordering::SeqCst) {
            0 => Ok(()),
            1 => {
                if let Some(barrier) = &self.barrier {
                    barrier.reached.notify_one();
                    barrier.release.notified().await;
                }
                self.refusal.clone().map_or(Ok(()), Err)
            }
            _ => panic!("the transport asked the catalog more than twice"),
        }
    }
}

fn provider(
    addr: SocketAddr,
    gate: PayerHandoff<Source>,
    catalog: Arc<Catalog>,
) -> Box<dyn Provider> {
    let mut frozen = anthropic_apikey_frozen_config("claude-fixture");
    frozen.base_url = Some(format!("http://{addr}"));
    live_provider_with_options(
        Some(
            build_provider_http_client()
                .with_send_check(catalog)
                .with_handoff_check(Arc::new(gate)),
        ),
        frozen,
        AuthHandle::ApiKeyHeader {
            header: "x-api-key".into(),
            value: CREDENTIAL.into(),
        },
        ProviderOptions::default(),
    )
    .unwrap()
}

async fn send(provider: &dyn Provider, journal: Arc<Journal>) -> Vec<NormalizedEvent> {
    let mut stream = provider
        .step_with_runtime(
            StepId(1),
            Arc::new(CallOptions::new(vec![Message::new(
                Role::User,
                vec![ContentBlock::Text {
                    text: "hello".into(),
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

fn terminals(events: &[NormalizedEvent]) -> Vec<&NormalizedEvent> {
    events
        .iter()
        .filter(|event| {
            matches!(
                event,
                NormalizedEvent::Control(
                    ProviderControl::Finished { .. } | ProviderControl::Error { .. }
                )
            )
        })
        .collect()
}

fn withheld(events: &[NormalizedEvent]) -> &ProviderError {
    let [NormalizedEvent::Control(ProviderControl::Error {
        error,
        retries_used,
    })] = terminals(events).as_slice()
    else {
        panic!("expected one terminal refusal: {events:?}");
    };
    assert_eq!(*retries_used, 0);
    error
}

fn assert_no_provider_facts(error: &ProviderError) {
    let json = serde_json::to_value(error).unwrap();
    let fields = json.as_object().unwrap();
    assert_eq!(
        fields.len(),
        2 + usize::from(error.provider_code.is_some()),
        "{json}"
    );
    assert!(fields.contains_key("message") && fields.contains_key("class"));
    assert_eq!(error.status, None);
    assert_eq!(error.retry_after_secs, None);
    assert!(error.media_failure.is_none());
}

#[tokio::test]
async fn settled_refusals_reach_the_provider_caller_with_their_own_class_and_code() {
    let rows = [
        (
            changed(),
            false,
            true,
            ErrorClass::Permanent,
            Some("billing_owner_changed"),
        ),
        (
            same(),
            true,
            false,
            ErrorClass::Permanent,
            Some("billing_owner_changed"),
        ),
        (
            live(ObservedPayer::ParentPending),
            false,
            false,
            ErrorClass::Transient,
            Some("scope_parent_pending"),
        ),
        (
            PayerObservationKind::ScopeEnded,
            false,
            false,
            ErrorClass::Permanent,
            Some("scope_ended"),
        ),
        (
            live(ObservedPayer::ParentEnded),
            false,
            false,
            ErrorClass::Permanent,
            Some("scope_ended"),
        ),
        (
            PayerObservationKind::Unverified,
            false,
            false,
            ErrorClass::Transient,
            Some("scope_parent_pending"),
        ),
    ];
    let mut ended_messages = Vec::new();
    for (answer, locked_before, appends_lock, class, code) in rows {
        let store = MemoryBackend::default();
        let (mut session, client, mut link) = armed(&store).await;
        if locked_before {
            let lock = session
                .operations
                .owner
                .billing_binding()
                .unwrap()
                .locked_copy()
                .unwrap();
            session
                .append(&[Record::BillingBinding(lock)], true)
                .await
                .unwrap();
        }
        let before = session.next_seq();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let catalog = Arc::new(Catalog::default());
        let provider = provider(
            listener.local_addr().unwrap(),
            adapter(&client, Source::new(answer, true)),
            catalog.clone(),
        );
        let journal = Arc::new(Journal::default());
        let (events, ()) = guarded(async {
            tokio::join!(
                send(provider.as_ref(), journal.clone()),
                serve_one(&mut link, &mut session)
            )
        })
        .await;
        let error = withheld(&events);
        assert_eq!(error.class, class);
        assert_eq!(error.provider_code.as_deref(), code);
        assert_no_provider_facts(error);
        if code.is_none() {
            assert_local(error);
        }
        if code == Some("scope_ended") {
            ended_messages.push(error.message.clone());
        }
        journal.assert_withheld();
        assert_eq!(catalog.asks.load(Ordering::SeqCst), 1);
        assert!(poll!(Box::pin(listener.accept()).as_mut()).is_pending());
        assert_eq!(session.next_seq(), before + u64::from(appends_lock));
        assert_eq!(locked(&session), locked_before || appends_lock);
        let saved = store.power_loss();
        assert_eq!(
            locked(&crate::session_payer::tests::reopen(&saved, Cipher::None).await),
            locked_before || appends_lock
        );
    }
    assert_eq!(
        ended_messages,
        [
            "The session scope ended, so this model send was withheld.",
            "The parent scope ended, so this model send was withheld."
        ]
    );
}

struct BrokenPartStore;

impl PartStore for BrokenPartStore {
    async fn store(&self, _: &PartRef, _: &[u8]) -> Result<(), SessionError> {
        Err(SessionError::Backend(io::Error::other(STORAGE).into()))
    }
}

async fn check_local<W: Writer>(
    client: &ActorWriter,
    link: &mut RunLink,
    writer: &mut W,
) -> ProviderError {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let provider = provider(
        listener.local_addr().unwrap(),
        adapter(client, Source::new(same(), true)),
        Arc::new(Catalog::default()),
    );
    let journal = Arc::new(Journal::default());
    let (events, ()) = guarded(async {
        tokio::join!(
            send(provider.as_ref(), journal.clone()),
            serve_one(link, writer)
        )
    })
    .await;
    let error = withheld(&events);
    assert_local(error);
    assert_no_provider_facts(error);
    journal.assert_withheld();
    assert!(poll!(Box::pin(listener.accept()).as_mut()).is_pending());
    error.clone()
}

#[tokio::test]
async fn ineligible_and_storage_errors_are_local_and_redacted() {
    let store = MemoryBackend::default();
    let (mut session, client, mut link) = armed(&store).await;
    let handle = handle(&client);
    let source = Source::new(same(), true);
    let (claim, ()) = guarded(async {
        tokio::join!(
            handle.prepare(&*source, Instant::now() + CHECK_BOUND),
            serve_one(&mut link, &mut session)
        )
    })
    .await;
    let claim = claim.unwrap();
    let mut parts = SharedParts::new(Box::new(DeploymentParts::default()));
    parts
        .put(PartKind::Plan, &json!({"fixture": true}))
        .unwrap();
    assert_eq!(parts.unstored().len(), 1);
    let before = session.next_seq();
    let mut durable = Durable {
        writer: &mut session,
        parts: &mut parts,
        store: Some(&BrokenPartStore),
        media: None,
    };
    let (storage_error, logs) = capture_logs(check_local(&client, &mut link, &mut durable)).await;
    let debug = format!(
        "{handle:?} {claim:?} {storage_error:?} {:?} {logs:?}",
        PayerRefusal::LocalFailure
    );
    for secret in [AGENT, PROJECT, SCOPE, CREDENTIAL, STORAGE] {
        assert!(!debug.contains(secret));
        assert!(!storage_error.message.contains(secret));
    }
    assert_eq!(claim.claim(), Err(PayerRefusal::LocalFailure));
    assert!(!session.poisoned());
    assert!(!locked(&session));
    assert_eq!(session.next_seq(), before);

    let store = MemoryBackend::default();
    let (mut session, client, mut link) = armed(&store).await;
    session.append(&[end(RUN)], true).await.unwrap();
    let before = session.next_seq();
    assert_eq!(
        check_local(&client, &mut link, &mut session).await,
        storage_error
    );
    assert!(!locked(&session));
    assert_eq!(session.next_seq(), before);
}

fn catalog_refusal() -> ProviderError {
    serde_json::from_value(json!({
        "class": "permanent",
        "message": "The catalog withdrew this model.",
        "provider_code": "catalog_withdrawn",
        "cause": "fixture_catalog_cause"
    }))
    .unwrap()
}

#[tokio::test]
async fn revocation_behind_the_catalog_is_local_and_catalog_refusal_stays_original() {
    for revoke in [true, false] {
        let store = MemoryBackend::default();
        let (mut session, client, mut link) = armed(&store).await;
        let before = session.next_seq();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let barrier = Arc::new(Barrier::default());
        let catalog = Arc::new(Catalog {
            barrier: Some(barrier.clone()),
            refusal: (!revoke).then(catalog_refusal),
            ..Default::default()
        });
        let provider = provider(
            listener.local_addr().unwrap(),
            adapter(&client, Source::new(same(), true)),
            catalog.clone(),
        );
        let journal = Arc::new(Journal::default());
        let (events, ()) = guarded(async {
            tokio::join!(send(provider.as_ref(), journal.clone()), async {
                serve_one(&mut link, &mut session).await;
                barrier.reached.notified().await;
                assert_eq!(session.next_seq(), before);
                if revoke {
                    let mismatch = adapter(&client, Source::new(changed(), true));
                    let error = refused(prepared(&mismatch, &mut link, &mut session).await);
                    assert_eq!(
                        error.provider_code.as_deref(),
                        Some("billing_owner_changed")
                    );
                    assert_eq!(error.class, ErrorClass::Permanent);
                }
                barrier.release.notify_one();
            })
        })
        .await;
        let error = withheld(&events);
        if revoke {
            assert_local(error);
            assert_no_provider_facts(error);
        } else {
            assert_eq!(*error, catalog_refusal());
        }
        assert_eq!(catalog.asks.load(Ordering::SeqCst), 2);
        journal.assert_withheld();
        assert!(poll!(Box::pin(listener.accept()).as_mut()).is_pending());
        assert_eq!(session.next_seq(), before + u64::from(revoke));
        assert_eq!(locked(&session), revoke);
    }
}

async fn answer_one_request(listener: &TcpListener) {
    let (stream, _) = listener.accept().await.unwrap();
    let mut stream = BufReader::new(stream);
    let mut line = String::new();
    stream.read_line(&mut line).await.unwrap();
    assert_eq!(line, "POST /v1/messages HTTP/1.1\r\n");
    let mut length: Option<usize> = None;
    loop {
        line.clear();
        assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                length = Some(value.trim().parse().unwrap());
            }
        }
    }
    let mut body = vec![0; length.expect("model request has a body")];
    stream.read_exact(&mut body).await.unwrap();
    assert!(std::str::from_utf8(&body).unwrap().contains("hello"));
    let sse = concat!(
        "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_fixture\",\"content\":[],\"usage\":{\"input_tokens\":7,\"output_tokens\":0}}}\n\n",
        "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\n",
        "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
    );
    stream.get_mut().write_all(format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{sse}",
        sse.len()
    ).as_bytes()).await.unwrap();
}

#[tokio::test]
async fn matching_payer_and_catalog_permit_one_physical_send() {
    let store = MemoryBackend::default();
    let (mut session, client, mut link) = armed(&store).await;
    let before = session.next_seq();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let catalog = Arc::new(Catalog::default());
    let provider = provider(
        listener.local_addr().unwrap(),
        adapter(&client, Source::new(same(), true)),
        catalog.clone(),
    );
    let journal = Arc::new(Journal::default());
    let (events, (), ()) = guarded(async {
        tokio::join!(
            send(provider.as_ref(), journal.clone()),
            serve_one(&mut link, &mut session),
            answer_one_request(&listener)
        )
    })
    .await;
    assert!(
        matches!(
            terminals(&events).as_slice(),
            [NormalizedEvent::Control(ProviderControl::Finished {
                retries_used: 0,
                ..
            })]
        ),
        "{events:?}"
    );
    assert_eq!(catalog.asks.load(Ordering::SeqCst), 2);
    {
        let entry = journal.0.lock().unwrap();
        let close = entry.as_ref().unwrap().1.as_ref().unwrap();
        assert_eq!(close.outcome, BillingAttemptOutcome::Complete);
        assert!(close.sent_at_ms.is_some());
        assert_eq!(close.http_status, Some(200));
    }
    assert!(poll!(Box::pin(listener.accept()).as_mut()).is_pending());
    assert_eq!(session.next_seq(), before);
    assert!(!locked(&session));
}
