use broca_session_store::record::{PartKind, PartRef};

use super::*;
use crate::durable::{Durable, PartStore};
use crate::parts::{DeploymentParts, Parts, SharedParts};
use PayerRefusal::{LocalFailure, OwnerChanged};

#[tokio::test(start_paused = true)]
async fn expiry_remembers_only_an_observation_accepted_in_time() {
    for timely in [false, true] {
        let store = MemoryBackend::default();
        let mut session = session(&store).await;
        let before = session.next_seq();
        let (mut client, mut link) = ActorWriter::new(&session, None);
        arm(&mut client, &mut link, &mut session).await.unwrap();
        let handle = handle(&client);
        let entered = AtomicUsize::new(0);
        let release = Semaphore::new(usize::from(timely));
        let source = HeldAnswer {
            entered: &entered,
            release: &release,
        };
        let mut preparation = Box::pin(handle.prepare(&source, Instant::now() + WINDOW));
        assert!(poll!(preparation.as_mut()).is_pending());
        assert_eq!(entered.load(Ordering::SeqCst), 1);
        assert_eq!(
            link.payer
                .as_ref()
                .unwrap()
                .receiver
                .as_ref()
                .unwrap()
                .len(),
            usize::from(timely)
        );
        tokio::time::advance(WINDOW).await;
        release.add_permits(1);
        assert_eq!(preparation.await.unwrap_err(), LocalFailure);
        if timely {
            guarded(serve_one(&mut link, &mut session)).await;
        } else {
            assert!(poll!(Box::pin(link.next()).as_mut()).is_pending());
        }
        assert_eq!(session.next_seq(), before + u64::from(timely));
        let next = prepare(&handle, live(1, a()), &mut link, &mut session).await;
        if timely {
            assert_eq!(next.unwrap_err(), OwnerChanged);
        } else {
            next.unwrap().claim().unwrap();
        }
    }
}

#[tokio::test(start_paused = true)]
async fn claim_expiry_with_both_ends_alive_withholds_send() {
    let store = MemoryBackend::default();
    let mut session = session(&store).await;
    let (mut client, mut link) = ActorWriter::new(&session, None);
    arm(&mut client, &mut link, &mut session).await.unwrap();
    let handle = handle(&client);
    let fresh = prepare(&handle, live(1, a()), &mut link, &mut session)
        .await
        .unwrap();
    let expires = prepare(&handle, live(1, a()), &mut link, &mut session)
        .await
        .unwrap();
    fresh.claim().unwrap();
    tokio::time::advance(WINDOW).await;
    assert!(handle.lifetimes.live() && expires.validity.is_valid());
    assert_eq!(expires.claim(), Err(LocalFailure));
}

#[tokio::test]
async fn dropping_a_preparer_cannot_interrupt_the_lock() {
    for during_append in [false, true] {
        let store = MemoryBackend::default();
        let mut session = session(&store).await;
        let (mut client, mut link) = ActorWriter::new(&session, None);
        arm(&mut client, &mut link, &mut session).await.unwrap();
        let handle = handle(&client);
        let claim = prepare(&handle, live(1, a()), &mut link, &mut session)
            .await
            .unwrap();
        let before = session.next_seq();
        let source = Answer::new(live(1, b()));
        let mut preparation = Box::pin(handle.prepare(&source, Instant::now() + WINDOW));
        assert!(poll!(preparation.as_mut()).is_pending());
        if during_append {
            let (release, queued) = oneshot::channel();
            session
                .append_waits()
                .push(Box::pin(async { queued.await.unwrap() }));
            let mut work = Box::pin(serve_one(&mut link, &mut session));
            assert!(
                poll!(work.as_mut()).is_pending(),
                "actor is waiting inside the lock append"
            );
            assert_eq!(
                claim.claim(),
                Err(LocalFailure),
                "the append already revoked its generation"
            );
            drop(preparation);
            release.send(()).unwrap();
            guarded(work).await;
        } else {
            drop(preparation);
            guarded(serve_one(&mut link, &mut session)).await;
            assert_eq!(claim.claim(), Err(LocalFailure));
        }
        assert_eq!(session.next_seq(), before + 1);
        assert_eq!(link.missed.len(), 1);
        assert_eq!(link.missed[0].0, before);
        let saved = store.power_loss();
        assert!(reopen(&saved, Cipher::None)
            .await
            .operations
            .owner
            .billing_binding()
            .unwrap()
            .changed());
    }
}

struct RefusePart;

impl PartStore for RefusePart {
    async fn store(&self, _: &PartRef, _: &[u8]) -> Result<(), SessionError> {
        Err(SessionError::NotInMemory)
    }
}

#[tokio::test]
async fn pre_append_failure_closes_the_lane_even_without_a_waiting_caller() {
    let store = MemoryBackend::default();
    let mut session = session(&store).await;
    let (mut client, mut link) = ActorWriter::new(&session, None);
    arm(&mut client, &mut link, &mut session).await.unwrap();
    let handle = handle(&client);
    let claim = prepare(&handle, live(1, a()), &mut link, &mut session)
        .await
        .unwrap();
    let before = session.next_seq();
    let mut parts = SharedParts::new(Box::new(DeploymentParts::default()));
    parts
        .put(PartKind::Plan, &serde_json::json!({"fixture": true}))
        .unwrap();
    assert_eq!(
        parts.unstored().len(),
        1,
        "the comparison will need to store a setup part"
    );
    let foreign = SessionScope {
        scope_ref: "foreign".into(),
        ..scope(1)
    };
    let wrong = client.payer_handle(triple(), foreign, RUN.into()).unwrap();
    let mut durable = Durable {
        writer: &mut session,
        parts: &mut parts,
        store: Some(&RefusePart),
        media: None,
    };
    assert_eq!(
        prepare(&wrong, live(1, b()), &mut link, &mut durable)
            .await
            .unwrap_err(),
        LocalFailure
    );
    assert!(
        handle.lifetimes.live(),
        "wrong scope refused before the failing store write"
    );

    let source = Answer::new(live(1, b()));
    let mut preparation = Box::pin(handle.prepare(&source, Instant::now() + WINDOW));
    assert!(poll!(preparation.as_mut()).is_pending());
    drop(preparation);

    guarded(serve_one(&mut link, &mut durable)).await;
    assert_eq!(session.next_seq(), before);
    assert!(link.missed.is_empty());
    assert!(!session.poisoned());
    assert!(!session
        .operations
        .owner
        .billing_binding()
        .unwrap()
        .changed());
    assert!(claim.validity.is_valid(), "the store never began an append");
    assert_eq!(
        claim.claim(),
        Err(LocalFailure),
        "the lane revoked its own witness"
    );
    assert_eq!(
        handle
            .prepare(&Answer::new(live(1, a())), Instant::now() + WINDOW)
            .await
            .unwrap_err(),
        LocalFailure
    );
    append_and_read(&mut client, &mut link, &mut session).await;
}

#[derive(Clone, Copy)]
enum Publication {
    Confirmed,
    SnapshotFailure,
    BarrierFailure,
}

#[tokio::test]
async fn only_acknowledged_locks_are_noted_in_actor_sequence_order() {
    for outcome in [
        Publication::Confirmed,
        Publication::SnapshotFailure,
        Publication::BarrierFailure,
    ] {
        let store = MemoryBackend::default();
        let mut session = session(&store).await;
        let (mut client, mut link) = ActorWriter::new(&session, None);
        arm(&mut client, &mut link, &mut session).await.unwrap();
        let handle = handle(&client);
        let first = session.append(&[event()], true).await.unwrap();
        link.note_own(first, &[event()]);
        let lock_seq = session.next_seq();
        assert!(
            lock_seq > first,
            "the comparison's callback receives the actual next seq"
        );
        let result = match outcome {
            Publication::Confirmed => prepare(&handle, live(1, b()), &mut link, &mut session).await,
            Publication::BarrierFailure => {
                store.fail_once(0);
                prepare(&handle, live(1, b()), &mut link, &mut session).await
            }
            Publication::SnapshotFailure => {
                // Relay the comparison to the store, refusing only the last snapshot. The
                // first snapshot and the synced append both use the real writer.
                let (mut proxy, mut relay) = ActorWriter::new(&session, None);
                let (result, ()) = guarded(async {
                    tokio::join!(
                        prepare(&handle, live(1, b()), &mut link, &mut proxy),
                        async {
                            serve_one(&mut relay, &mut session).await;
                            serve_one(&mut relay, &mut session).await;
                            match relay.next().await.unwrap() {
                                Request::WriterSnapshot { reply, held: None } => {
                                    reply.send(Err(SessionError::NotInMemory)).ok().unwrap()
                                }
                                _ => panic!("expected a snapshot after the barrier"),
                            }
                        }
                    )
                })
                .await;
                result
            }
        };
        assert_eq!(
            result.unwrap_err(),
            if matches!(outcome, Publication::Confirmed) {
                OwnerChanged
            } else {
                LocalFailure
            }
        );
        let durable = !matches!(outcome, Publication::BarrierFailure);
        let saved = store.power_loss();
        assert_eq!(
            reopen(&saved, Cipher::None)
                .await
                .operations
                .owner
                .billing_binding()
                .unwrap()
                .changed(),
            durable
        );
        assert_eq!(link.missed.len(), if durable { 2 } else { 1 });
        assert!(matches!(&link.missed[0], (seq, Record::Event(_)) if *seq == first));
        if durable {
            assert!(
                matches!(&link.missed[1], (seq, Record::BillingBinding(binding)) if *seq == lock_seq && binding.changed())
            );
            let (result, ()) = guarded(async {
                tokio::join!(client.caught_up(), serve_one(&mut link, &mut session))
            })
            .await;
            result.unwrap();
            assert!(client
                .operations()
                .owner
                .billing_binding()
                .unwrap()
                .changed());
            assert_eq!(client.next_seq(), lock_seq + 1);
            assert!(link.missed.is_empty());
        }
    }
}
