use super::*;
use async_nats::Message;
use broca_test_support::{wait_for, wait_until};
use std::sync::atomic::AtomicUsize;
use tokio::sync::{mpsc, oneshot, Notify, RwLock};
use tokio_util::sync::CancellationToken;

const SUBJECT: &str = "ck.box_test.live.striatum.preferences_changed.v1";
const VALID: &str = r#"{"revision":"0123456789abcdef0123456789abcdef"}"#;
const LOWER: &str = r#"{"revision":"00000000000000000000000000000000"}"#;

#[derive(Default)]
pub(super) struct LiveSubscriptions {
    attempts: AtomicUsize,
    pending: StdMutex<VecDeque<Attempt>>,
    attempted: Notify,
    deny: AtomicBool,
    gate: RwLock<()>,
}

enum Input {
    Message(Message),
    Barrier(oneshot::Sender<()>),
    End,
}

struct Attempt {
    subject: String,
    input: mpsc::UnboundedSender<Input>,
}

impl LiveSubscriptions {
    pub(super) async fn attach(&self, subject: &str) -> Result<LiveMessages, String> {
        let (input, messages) = mpsc::unbounded_channel();
        self.attempts.fetch_add(1, Ordering::SeqCst);
        self.pending.lock().unwrap().push_back(Attempt {
            subject: subject.into(),
            input,
        });
        self.attempted.notify_one();

        let _ready = self.gate.read().await;
        if self.deny.load(Ordering::SeqCst) {
            return Err("test broker denied live subscription".into());
        }
        Ok(Box::pin(futures::stream::unfold(
            messages,
            |mut messages| async {
                loop {
                    match messages.recv().await? {
                        Input::Message(message) => return Some((message, messages)),
                        Input::Barrier(done) => {
                            let _ = done.send(());
                        }
                        Input::End => return None,
                    }
                }
            },
        )))
    }

    async fn attempt(&self) -> Attempt {
        wait_for(
            "one live subscription attempt",
            async {
                loop {
                    if let Some(attempt) = self.pending.lock().unwrap().pop_front() {
                        assert_eq!(attempt.subject, SUBJECT);
                        return attempt;
                    }
                    self.attempted.notified().await;
                }
            },
            || format!("{} attempts", self.attempts.load(Ordering::SeqCst)),
        )
        .await
    }
}

impl Attempt {
    fn send(&self, subject: &str, body: &'static str) {
        assert!(
            self.input
                .send(Input::Message(Message {
                    subject: subject.to_owned().into(),
                    reply: None,
                    payload: body.as_bytes().into(),
                    headers: None,
                    status: None,
                    description: None,
                    length: body.len(),
                }))
                .is_ok(),
            "message reaches the current reader"
        );
    }

    async fn read_through(&self) {
        // The stream sees the barrier only once the reader has handled every earlier message.
        let (done, read) = oneshot::channel();
        assert!(self.input.send(Input::Barrier(done)).is_ok());
        wait_for("all earlier messages to be handled", read, String::new)
            .await
            .unwrap();
    }

    async fn dropped(&self) {
        wait_for("the live stream to drop", self.input.closed(), String::new).await;
    }
}

fn fixture() -> (Arc<NatsConnector>, Arc<Broker>) {
    let ckbus = Arc::new(CkBus::default());
    let broker = Broker::new(ckbus.clone());
    let connector = Arc::new(NatsConnector {
        holder: CredentialHolder::with_route(ckbus),
        dialer: Arc::new(broker.clone()),
        publisher: Mutex::new(None),
        publisher_changed: watch::Sender::default(),
        try_again: Arc::default(),
    });
    (connector, broker)
}

async fn publish(publisher: &dyn BusPublisher) -> Result<(), String> {
    publisher
        .publish(&Publication {
            event_key: "fixture-publication".into(),
            subject: "ck.box_test.event.broca.run.started.v1".into(),
            headers: Default::default(),
            body: Vec::new(),
            digest: None,
            inline: false,
        })
        .await
        .map(|receipt| assert!(!receipt.duplicate()))
}

struct Reader {
    stop: CancellationToken,
    task: tokio::task::JoinHandle<()>,
    hints: Arc<AtomicUsize>,
}

/// Use the same authenticated link that just drained the outbox. The first distinct
/// revision proves the subscription is live; the last is a barrier for the duplicates.
pub(super) async fn check_live_link(
    connector: &Arc<NatsConnector>,
    admin: &NatsConnection,
    names: &AccountNames,
) {
    let subject = names
        .live_subject("striatum", "preferences_changed", 1)
        .unwrap();
    let publisher = admin.client();
    let publish = |body: &'static str| {
        let publisher = &publisher;
        let subject = subject.clone();
        async move {
            publisher.publish(subject, body.into()).await.unwrap();
            publisher.flush().await.unwrap();
        }
    };
    publish(r#"{"revision":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}"#).await;
    let reader = Reader::start(connector);
    wait_until("a live hint on the publisher link", || async {
        publish(VALID).await;
        if reader.hints() != 0 {
            Ok(())
        } else {
            Err("not attached yet".to_owned())
        }
    })
    .await;
    publish(VALID).await;
    publish(r#"{"revision":"11111111111111111111111111111111","extra":1}"#).await;
    publish(LOWER).await;
    wait_until("the second distinct live revision", || async {
        if reader.hints() >= 2 {
            Ok(())
        } else {
            Err("second hint missing".to_owned())
        }
    })
    .await;
    assert_eq!(reader.hints(), 2);
    reader.stop().await;
}

#[tokio::test]
async fn only_exact_valid_hints_are_delivered_once_on_the_existing_link() {
    let (connector, broker) = fixture();
    let bus = connector.connect().await.unwrap();
    publish(bus.publisher.as_ref()).await.unwrap();
    let reader = Reader::start(&connector);
    let attempt = broker.routing.attempt().await;

    for (subject, body) in [
        ("ck.other.live.striatum.preferences_changed.v1", VALID),
        ("ck.box_test.event.striatum.preferences_changed.v1", VALID),
        ("ck.box_test.live.striatum.preferences_changed.v2", VALID),
        (SUBJECT, r#"["0123456789abcdef0123456789abcdef"]"#),
        (SUBJECT, r#"{}"#),
        (
            SUBJECT,
            r#"{"revision":"0123456789abcdef0123456789abcdef","extra":1}"#,
        ),
        (
            SUBJECT,
            r#"{"revision":"0123456789abcdef0123456789abcdef","revision":"00000000000000000000000000000000"}"#,
        ),
        (SUBJECT, r#"{"revision":123}"#),
        (SUBJECT, r#"{"revision":"0123456789abcdef0123456789abcde"}"#),
        (
            SUBJECT,
            r#"{"revision":"0123456789abcdef0123456789abcdef0"}"#,
        ),
        (
            SUBJECT,
            r#"{"revision":"0123456789abcdeF0123456789abcdef"}"#,
        ),
        (
            SUBJECT,
            r#"{"revision":"0123456789abcdeg0123456789abcdef"}"#,
        ),
        (SUBJECT, r#"{"revision":"0123456789abcdef0123456789abcdef""#),
    ] {
        attempt.send(subject, body);
    }
    attempt.read_through().await;
    assert_eq!(reader.hints(), 0);

    attempt.send(SUBJECT, VALID);
    attempt.send(SUBJECT, VALID);
    attempt.send(SUBJECT, LOWER);
    attempt.read_through().await;
    assert_eq!(reader.hints(), 2, "distinct revisions have no ordering");
    assert_eq!(broker.routing.attempts.load(Ordering::SeqCst), 1);
    assert_eq!(broker.connections.lock().unwrap().len(), 1);
    assert_eq!(broker.ckbus.issued(), 1);
    reader.stop().await;
    attempt.dropped().await;
    publish(bus.publisher.as_ref()).await.unwrap();
    assert_eq!(broker.connections.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn replacement_drops_a_retiring_stream_and_keeps_recent_revisions() {
    let (connector, broker) = fixture();
    let reader = Reader::start(&connector);
    let bus = connector.connect().await.unwrap();
    publish(bus.publisher.as_ref()).await.unwrap();
    let old = broker.routing.attempt().await;
    old.send(SUBJECT, VALID);
    old.read_through().await;
    assert_eq!(reader.hints(), 1);

    broker.close_pending.store(true, Ordering::SeqCst);
    broker.ckbus.issue_elsewhere();
    assert!(publish(bus.publisher.as_ref()).await.is_err());
    publish(bus.publisher.as_ref()).await.unwrap();
    let new = broker.routing.attempt().await;
    old.dropped().await;
    assert!(!broker.connections.lock().unwrap()[0]
        .closed
        .load(Ordering::SeqCst));

    new.send(SUBJECT, VALID);
    new.send(SUBJECT, LOWER);
    new.read_through().await;
    assert_eq!(reader.hints(), 2);
    assert_eq!(broker.routing.attempts.load(Ordering::SeqCst), 2);
    reader.stop().await;
}

#[tokio::test]
async fn attachment_denial_does_not_retry_or_redial_the_shared_publisher() {
    let (connector, broker) = fixture();
    let bus = connector.connect().await.unwrap();
    publish(bus.publisher.as_ref()).await.unwrap();
    broker.routing.deny.store(true, Ordering::SeqCst);
    let reader = Reader::start(&connector);
    let denied = broker.routing.attempt().await;
    denied.dropped().await;

    publish(bus.publisher.as_ref()).await.unwrap();
    assert_eq!(broker.connections.lock().unwrap().len(), 1);
    assert_eq!(broker.routing.attempts.load(Ordering::SeqCst), 1);
    assert_eq!(reader.hints(), 0);
    reader.stop().await;
}

#[tokio::test]
async fn stream_closure_waits_for_a_replacement_without_redialing() {
    let (connector, broker) = fixture();
    let reader = Reader::start(&connector);
    let bus = connector.connect().await.unwrap();
    publish(bus.publisher.as_ref()).await.unwrap();
    let old = broker.routing.attempt().await;
    assert!(old.input.send(Input::End).is_ok());
    old.dropped().await;

    publish(bus.publisher.as_ref()).await.unwrap();
    assert_eq!(broker.connections.lock().unwrap().len(), 1);
    assert_eq!(broker.routing.attempts.load(Ordering::SeqCst), 1);

    broker.connections.lock().unwrap()[0]
        .closed
        .store(true, Ordering::SeqCst);
    assert!(publish(bus.publisher.as_ref()).await.is_err());
    publish(bus.publisher.as_ref()).await.unwrap();
    let new = broker.routing.attempt().await;
    new.send(SUBJECT, VALID);
    new.read_through().await;
    assert_eq!(reader.hints(), 1);
    assert_eq!(broker.routing.attempts.load(Ordering::SeqCst), 2);
    reader.stop().await;
}

#[tokio::test]
async fn cancellation_while_waiting_does_not_open_a_connection() {
    let (connector, broker) = fixture();
    let reader = Reader::start(&connector);
    wait_until("reader to watch for the first publisher", || async {
        let count = connector.publisher_changed.receiver_count();
        if count == 1 {
            Ok(())
        } else {
            Err(format!("{count} watchers"))
        }
    })
    .await;
    assert!(broker.connections.lock().unwrap().is_empty());
    assert_eq!(broker.ckbus.issued(), 0);
    reader.stop().await;
    assert_eq!(connector.publisher_changed.receiver_count(), 0);
}

#[tokio::test]
async fn cancellation_drops_pending_attachment_without_blocking_publication() {
    let (connector, broker) = fixture();
    let bus = connector.connect().await.unwrap();
    publish(bus.publisher.as_ref()).await.unwrap();
    let _hold_attachment = broker.routing.gate.write().await;
    let reader = Reader::start(&connector);
    let pending = broker.routing.attempt().await;
    assert!(!pending.input.is_closed());
    wait_for(
        "publishing during pending attachment",
        publish(bus.publisher.as_ref()),
        String::new,
    )
    .await
    .unwrap();
    reader.stop().await;
    pending.dropped().await;
    assert_eq!(broker.connections.lock().unwrap().len(), 1);
}

impl Reader {
    fn start(connector: &Arc<NatsConnector>) -> Self {
        let stop = CancellationToken::new();
        let hints = Arc::new(AtomicUsize::new(0));
        let count = hints.clone();
        let task = connector.spawn_routing_hints(stop.clone(), move || {
            count.fetch_add(1, Ordering::SeqCst);
        });
        Self { stop, task, hints }
    }

    fn hints(&self) -> usize {
        self.hints.load(Ordering::SeqCst)
    }

    async fn stop(self) {
        self.stop.cancel();
        wait_for("the routing reader to stop", self.task, String::new)
            .await
            .unwrap();
    }
}
