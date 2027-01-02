//! A subscriber keeps an idle session open past its ordinary idle deadline, before it is old
//! enough to park. If the subscriber leaves first, the actor closes on the next deadline.
//! A module stop closes the actor and ends the subscription.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use broca_core::FileLeaseStore;
use broca_protocol::caller::ControlUnit;
use broca_protocol::display::DisplayEvent;
use broca_records::session_storage::StorageClass;
use tokio::sync::{mpsc, Notify};

use super::new_heads_tests::{module, module_opened_by, send, Module, IDLE};
use super::tests::{request, text_step};
use crate::actor::{SendOutcome, SubscribeOutcome};
use crate::fanout::{Delivery, FromCursor, SubscribeMode};
use crate::opener::DefaultOpener;
use crate::registry::{
    ActorHandle, LineageKey, LineageOpener, OpenError, RegistryHandle, StoreCreation,
    HEAD_SESSION_CLASS,
};

/// A subscription to the module's head from the start of its stream, through the registry.
async fn subscribed(module: &Module) -> mpsc::Receiver<Delivery> {
    let (sink, deliveries) = mpsc::channel(4096);
    let attached = module
        .registry
        .route_subscribe(&module.key, FromCursor::Start, sink)
        .await
        .expect("the head's actor opens");
    assert_eq!(attached, SubscribeOutcome::Attached);
    deliveries
}

/// Reads the subscription until run `run` has finished on it, which it must before it ends.
async fn finished(deliveries: &mut mpsc::Receiver<Delivery>, run: &str) {
    broca_test_support::wait_for(
        &format!("run {run} to finish on the subscription"),
        async {
            loop {
                match deliveries.recv().await {
                    None => panic!("the subscription ended before run {run} finished"),
                    Some(Delivery::Control(event)) => {
                        if matches!(
                            &event.1,
                            Some(ControlUnit::RunFinished { run_id: Some(id), .. }) if id.0 == run
                        ) {
                            return;
                        }
                    }
                    Some(_) => {}
                }
            }
        },
        String::new,
    )
    .await;
}

/// Watches the head for `deadlines` idle deadlines: its actor stays open all along, and the
/// subscription with it.
async fn stays_open(module: &Module, deliveries: &mut mpsc::Receiver<Delivery>, deadlines: u32) {
    let until = tokio::time::Instant::now() + IDLE * deadlines;
    while tokio::time::Instant::now() < until {
        assert_eq!(
            module.registry.slot_state(&module.key),
            Some("open"),
            "the subscribed head closed idle"
        );
        assert!(
            !matches!(
                deliveries.try_recv(),
                Err(mpsc::error::TryRecvError::Disconnected)
            ),
            "the subscription ended"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// An idle head with a subscriber stays open across several idle deadlines, and the registry
/// hears that a subscriber holds it, which is what `session.restore_from_backup` tells an
/// operator. The subscriber gets the next run's units on the stream it already holds.
/// Once it drops its stream, the head closes at an idle deadline.
#[tokio::test]
async fn a_subscriber_holds_an_idle_head_open_until_it_leaves() {
    let module = module(
        vec![text_step("a1", "hello"), text_step("a2", "again")],
        None,
    )
    .await;
    let first = send(
        &module,
        "r1",
        request("first"),
        Some(HEAD_SESSION_CLASS),
        None,
        None,
    )
    .await
    .unwrap();
    assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
    let mut deliveries = subscribed(&module).await;
    finished(&mut deliveries, "r1").await;
    broca_test_support::wait_until("the registry to hear the subscriber holds the head", || {
        let holds = module.registry.idle_holds(&module.key);
        std::future::ready(if holds == ["live_subscriber"] {
            Ok(())
        } else {
            Err(format!("{holds:?}"))
        })
    })
    .await;
    stays_open(&module, &mut deliveries, 3).await;

    let mut later = request("second");
    later.tools = None;
    let second = send(&module, "r2", later, Some(HEAD_SESSION_CLASS), None, None)
        .await
        .unwrap();
    assert!(matches!(second, SendOutcome::Active { .. }), "{second:?}");
    finished(&mut deliveries, "r2").await;

    drop(deliveries);
    module.closed().await;
}

/// A subscriber to a session no send has created yet waits for its first send, then follows it
/// from its start: the first run's units reach it on the stream it already holds. A subscriber
/// that names a cursor can't wait: a cursor only names a session that exists. One that asked for
/// no live words gets none, and no reset of them either.
#[tokio::test]
async fn a_subscriber_before_the_first_send_follows_the_session_once_it_exists() {
    let module = module(vec![text_step("a1", "hello")], None).await;
    let mut deliveries = subscribed(&module).await;
    let (quiet_sink, mut quiet) = mpsc::channel(4096);
    let attached = module.registry.route_subscribe_mode(
        &module.key,
        FromCursor::Start,
        false,
        SubscribeMode::Control,
        quiet_sink,
    );
    assert_eq!(attached.await.unwrap(), SubscribeOutcome::Attached);
    let (cursor_sink, _cursor_deliveries) = mpsc::channel(16);
    let refused = module
        .registry
        .route_subscribe(
            &module.key,
            FromCursor::After(broca_core::Cursor::new(1, 0)),
            cursor_sink,
        )
        .await;
    assert!(
        matches!(refused, Err(crate::registry::OpenError::UnknownSession)),
        "{refused:?}"
    );
    assert_eq!(
        module
            .registry
            .store_holding(&module.key)
            .unwrap()
            .map(|_| ()),
        None,
        "a waiting subscriber creates nothing"
    );
    let first = send(
        &module,
        "r1",
        request("first"),
        Some(HEAD_SESSION_CLASS),
        None,
        None,
    )
    .await
    .unwrap();
    assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
    assert!(matches!(
        deliveries.recv().await,
        Some(Delivery::Display(event)) if matches!(*event, DisplayEvent::DisplayReset)
    ));
    finished(&mut deliveries, "r1").await;
    broca_test_support::wait_for(
        "run r1 to finish on the quiet subscription",
        async {
            loop {
                match quiet.recv().await.expect("the subscription ended early") {
                    Delivery::Display(event) => panic!("unasked words: {event:?}"),
                    Delivery::Control(event)
                        if matches!(&event.1, Some(ControlUnit::RunFinished { .. })) =>
                    {
                        return
                    }
                    _ => {}
                }
            }
        },
        String::new,
    )
    .await;
    drop((deliveries, quiet));
    module.closed().await;
}

/// A module stop closes a head a subscriber holds open, and ends the subscription.
#[tokio::test]
async fn a_module_stop_ends_a_subscription_holding_a_head_open() {
    let module = module(vec![text_step("a1", "hello")], None).await;
    let first = send(
        &module,
        "r1",
        request("first"),
        Some(HEAD_SESSION_CLASS),
        None,
        None,
    )
    .await
    .unwrap();
    assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
    let mut deliveries = subscribed(&module).await;
    finished(&mut deliveries, "r1").await;
    stays_open(&module, &mut deliveries, 2).await;

    assert!(
        module.registry.stop_and_seal().await,
        "the stop closes every actor"
    );
    assert_eq!(module.registry.slot_state(&module.key), None);
    broca_test_support::wait_for(
        "the subscription to end",
        async { while deliveries.recv().await.is_some() {} },
        String::new,
    )
    .await;
}

/// Where a [`HeldOpener`] holds an open: before it decides whether the session exists, or
/// with that decided and not yet told to the callers waiting for it.
#[derive(Clone, Copy, PartialEq)]
enum HeldAt {
    Undecided,
    Decided,
}

/// The module's opener, holding its first opens until the test lets them go on, oldest first.
struct HeldOpener {
    opener: DefaultOpener<FileLeaseStore>,
    /// Where each of the next opens is held; the opens after them aren't.
    holds: Mutex<VecDeque<HeldAt>>,
    reached: Notify,
    go_on: Notify,
}

impl HeldOpener {
    async fn hold(&self) {
        self.reached.notify_one();
        self.go_on.notified().await;
    }
}

#[async_trait::async_trait]
impl LineageOpener for HeldOpener {
    fn store_slot(&self) -> &Arc<crate::store_open::StoreSlot> {
        self.opener.store_slot()
    }

    async fn open(
        &self,
        key: &LineageKey,
        gen: u64,
        registry: RegistryHandle,
    ) -> Result<ActorHandle, OpenError> {
        self.open_with_class(key, gen, registry, None, None).await
    }

    async fn open_with_class(
        &self,
        key: &LineageKey,
        gen: u64,
        registry: RegistryHandle,
        retention: Option<u64>,
        session_class: Option<String>,
    ) -> Result<ActorHandle, OpenError> {
        let held_at = self.holds.lock().unwrap().pop_front();
        if held_at == Some(HeldAt::Undecided) {
            self.hold().await;
        }
        let opened = self
            .opener
            .open_with_class(key, gen, registry, retention, session_class)
            .await;
        if held_at == Some(HeldAt::Decided) {
            self.hold().await;
        }
        opened
    }
}

/// The module, whose registry's first open is held at `at`.
async fn holding_its_first_open(at: HeldAt) -> (Module, Arc<HeldOpener>) {
    holding_its_first_opens([at]).await
}

/// The module, whose registry's first opens are held where `holds` says, one after the other.
async fn holding_its_first_opens(holds: impl Into<VecDeque<HeldAt>>) -> (Module, Arc<HeldOpener>) {
    let mut held = None;
    let module = module_opened_by(vec![text_step("a1", "hello")], None, |opener| {
        let opener = Arc::new(HeldOpener {
            opener,
            holds: Mutex::new(holds.into()),
            reached: Notify::new(),
            go_on: Notify::new(),
        });
        held = Some(Arc::clone(&opener));
        opener
    })
    .await;
    (module, held.unwrap())
}

/// A head's first send, arriving while a subscriber to the head still waits for the registry to
/// find that the head doesn't exist, as when an app subscribes to a new chat and sends to it at
/// once. The subscriber's open is held at `at` until the send waits on that open.
async fn first_send_joins_a_subscribers_open(at: HeldAt) {
    let (module, held) = holding_its_first_open(at).await;
    let (mut deliveries, first) = tokio::join!(subscribed(&module), async {
        held.reached.notified().await;
        let mut first = std::pin::pin!(send(
            &module,
            "r1",
            request("first"),
            Some(HEAD_SESSION_CLASS),
            None,
            None,
        ));
        assert!(futures::poll!(first.as_mut()).is_pending());
        held.go_on.notify_one();
        first.await
    });
    assert!(
        matches!(first, Ok(SendOutcome::Active { .. })),
        "the first send of a new head: {first:?}"
    );
    finished(&mut deliveries, "r1").await;
    assert_eq!(
        module.store_class(),
        Some(StorageClass::Durable),
        "a head starts in the folder backups copy"
    );
}

#[tokio::test]
async fn a_first_send_that_joins_a_subscribers_decided_open_creates_the_head() {
    first_send_joins_a_subscribers_open(HeldAt::Decided).await;
}

#[tokio::test]
async fn a_first_send_that_joins_a_subscribers_undecided_open_creates_the_head() {
    first_send_joins_a_subscribers_open(HeldAt::Undecided).await;
}

/// An import or an adoption, like a send, says where the session it creates belongs. It too
/// opens the session itself when it arrives during a subscriber's open, which can't know that.
#[tokio::test]
async fn an_import_that_joins_a_subscribers_open_places_the_session_itself() {
    for at in [HeldAt::Undecided, HeldAt::Decided] {
        let (module, held) = holding_its_first_open(at).await;
        let creation = Some(StoreCreation::Import);
        let (_deliveries, opened) = tokio::join!(subscribed(&module), async {
            held.reached.notified().await;
            let mut importing = std::pin::pin!(module.registry.actor_for_mode(
                &module.key,
                None,
                None,
                false,
                creation
            ));
            assert!(futures::poll!(importing.as_mut()).is_pending());
            held.go_on.notify_one();
            importing.await
        });
        assert!(opened.is_ok(), "{:?}", opened.err());
        assert_eq!(module.store_class(), Some(StorageClass::Durable));
    }
}

/// A chat's first send starts opening it while an earlier creating open hasn't returned yet,
/// though the actor it opened has already closed again and deleted the chat nobody wrote to. The
/// earlier open then ends: it clears away what its own request would have created the chat with,
/// and must leave the send's, or the send is refused as if the chat were unknown.
#[tokio::test]
async fn an_ended_open_leaves_the_creation_of_the_open_after_it() {
    let (module, held) = holding_its_first_opens([HeldAt::Decided, HeldAt::Undecided]).await;
    let earlier_ended = Notify::new();
    let (_, first) = tokio::join!(
        async {
            let creation = Some(StoreCreation::Send);
            let opened = module
                .registry
                .actor_for_mode(&module.key, None, None, false, creation)
                .await;
            assert!(opened.is_ok(), "{:?}", opened.err());
            earlier_ended.notify_one();
        },
        async {
            held.reached.notified().await;
            module.closed().await;
            assert_eq!(module.store_class(), None, "nobody wrote to the chat");
            let (first, ()) = tokio::join!(
                send(
                    &module,
                    "r1",
                    request("first"),
                    Some(HEAD_SESSION_CLASS),
                    None,
                    None,
                ),
                async {
                    held.reached.notified().await;
                    held.go_on.notify_one();
                    earlier_ended.notified().await;
                    held.go_on.notify_one();
                }
            );
            first
        }
    );
    assert!(
        matches!(first, Ok(SendOutcome::Active { .. })),
        "the chat's first send: {first:?}"
    );
    assert_eq!(module.store_class(), Some(StorageClass::Durable));
}
