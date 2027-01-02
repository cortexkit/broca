use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use broca_core::{ImportError, ImportOrigin, ImportRequest};
use broca_protocol::{ErrorClass, RunId, SendScope};
use broca_session_store::record::{Retention, RetentionEvent};
use futures::future::BoxFuture;
use tokio::sync::Notify;

use super::*;
use crate::registry::{CutLockMode, LineageOpener, OpenError, RegistryHandle};
use crate::session_cmd::{ImportOutcome, LineageStatus};
use crate::store_actor::import_tests::inline::ReadFault;
use crate::store_actor::Lifecycle;
use crate::LineageRegistry;

type Serve = Box<dyn FnOnce(Lifecycle) -> BoxFuture<'static, ()> + Send>;

struct Opener {
    slot: Arc<crate::store_open::StoreSlot>,
    start: Arc<Notify>,
    done: Arc<Notify>,
    reopened: Notify,
    opens: AtomicUsize,
    actor: Mutex<Option<(ActorHandle, Serve)>>,
}

impl Opener {
    fn new<F: Future<Output = ()> + Send + 'static>(
        handle: ActorHandle,
        serve: impl FnOnce(Lifecycle) -> F + Send + 'static,
    ) -> Arc<Self> {
        let absent = broca_test_support::scratch_root().join("payer-mailbox-no-store");
        Arc::new(Self {
            slot: Arc::new(crate::store_open::StoreSlot::awaiting_key(&absent, 1)),
            start: Arc::default(),
            done: Arc::default(),
            reopened: Notify::new(),
            opens: AtomicUsize::new(0),
            actor: Mutex::new(Some((handle, Box::new(move |life| Box::pin(serve(life)))))),
        })
    }
}

#[async_trait::async_trait]
impl LineageOpener for Opener {
    fn store_slot(&self) -> &Arc<crate::store_open::StoreSlot> {
        &self.slot
    }

    async fn open(
        &self,
        key: &broca_protocol::BindIdentity,
        gen: u64,
        registry: RegistryHandle,
    ) -> Result<ActorHandle, OpenError> {
        self.opens.fetch_add(1, Ordering::SeqCst);
        let Some((mut handle, serve)) = self.actor.lock().unwrap().take() else {
            self.reopened.notify_one();
            return Err(OpenError::Classified {
                reason: "fixture has no second writer".into(),
                class: ErrorClass::Transient,
            });
        };
        assert_eq!(&fixtures::bind(), key);
        handle.gen = gen;
        let life = Lifecycle {
            registry,
            gen,
            lease: Box::new(()),
            idle_ttl: WINDOW,
            run_in_flight: handle.run_in_flight.clone(),
        };
        // Keep the registry slot open before the command under test lets the actor start closing.
        let start = self.start.clone();
        let done = self.done.clone();
        tokio::spawn(async move {
            start.notified().await;
            serve(life).await;
            done.notify_one();
        });
        Ok(handle)
    }
}

fn prepend(commands: &mut Commands, command: LineageCmd) {
    commands.deferred.push_back(command);
}

fn submit_deferred<B: SessionBackend + Send + Sync + 'static>(
    actor: &StoreActor<B>,
    handle: &ActorHandle,
    commands: &mut Commands,
    payer: &str,
    linked: bool,
) -> oneshot::Receiver<OwnerPayerReply> {
    let answer = try_submit(&handle.tx, request(actor, payer, linked)).unwrap();
    // Take it straight from the channel without popping any earlier deferred commands.
    let mut earlier = std::mem::take(&mut commands.deferred);
    earlier.push_back(commands.try_recv().unwrap());
    commands.deferred = earlier;
    answer
}

fn failed_import() -> (LineageCmd, oneshot::Receiver<ImportOutcome>) {
    let (reply, answer) = oneshot::channel();
    (
        LineageCmd::Import {
            request: Box::new(ImportRequest {
                project_id: None,
                principal: None,
                run_id: RunId("unknown-run".into()),
                session: fixtures::bind(),
                messages: Vec::new(),
                origin: ImportOrigin {
                    source_ref: "fixture:transcript".into(),
                },
            }),
            reply,
        },
        answer,
    )
}

fn status() -> (LineageCmd, oneshot::Receiver<LineageStatus>) {
    let (reply, answer) = oneshot::channel();
    (LineageCmd::Status { reply }, answer)
}

async fn sealed(seed_kind: Seed) -> StoreActor<&'static ReadFault> {
    let backend: &'static ReadFault = Box::leak(Box::default());
    let mut session = create(backend, &fixtures::deployment()).await;
    seed(&mut session, seed_kind).await;
    session.seal(None, 1).await.unwrap();
    assert!(session.head().id_index.is_some());
    actor(session)
}

async fn assert_failed_import(answer: oneshot::Receiver<ImportOutcome>, fault: &ReadFault) {
    let outcome = answer.await.unwrap();
    assert!(
        matches!(outcome, ImportOutcome::Error(ImportError::Log(ref error)) if error.contains("import lookup failed once")),
        "{outcome:?}"
    );
    assert_eq!(fault.failures(), 1);
}

#[tokio::test]
async fn standalone_idle_close_drains_both_queues_without_other_commands_or_waiting_for_a_permit() {
    for (seed, linked, first_status, records) in [
        (Seed::Bound, true, OwnerPayerReply::Locked, 1),
        (Seed::Used, true, OwnerPayerReply::Locked, 1),
        (Seed::Used, false, OwnerPayerReply::Matched, 1),
    ] {
        let actor = sealed(seed).await;
        let fault = *actor.session.backend();
        let before = actor.session.next_seq();
        let (handle, mut commands) = mailbox(3);
        let (import, imported) = failed_import();
        prepend(&mut commands, import);
        let deferred = submit_deferred(&actor, &handle, &mut commands, "b", linked);
        let deferred = if matches!(seed, Seed::Bound) {
            // The queued observation matches the existing binding unless the deferred mismatch locks it.
            drop(deferred);
            None
        } else {
            Some(deferred)
        };
        let (ordinary, ordinary_answer) = status();
        prepend(&mut commands, ordinary);
        let queued = try_submit(&handle.tx, request(&actor, "a", linked)).unwrap();
        let permit = handle.tx.try_reserve().unwrap();
        let stale = request(&actor, "b", true);
        fault.arm();

        let session = guarded(actor.serve_with_idle(commands, None)).await;
        assert_failed_import(imported, fault).await;
        if let Some(deferred) = deferred {
            assert_eq!(deferred.await.unwrap(), first_status);
        }
        assert_eq!(queued.await.unwrap(), first_status);
        assert!(
            ordinary_answer.await.is_err(),
            "ordinary status was not served"
        );
        assert!(!session.poisoned());
        assert_eq!(session.next_seq(), before + records);
        assert_eq!(
            handle.observe_owner_payer(stale).await,
            OwnerPayerReply::Closed
        );
        drop(permit);
    }
}

#[tokio::test]
async fn registry_idle_close_drains_before_reopening_other_commands_and_recovers_a_poisoned_drain()
{
    for refuse_write in [false, true] {
        let actor = sealed(Seed::Bound).await;
        let fault = *actor.session.backend();
        let (handle, mut commands) = mailbox(3);
        let (import, imported) = failed_import();
        prepend(&mut commands, import);
        let deferred = submit_deferred(&actor, &handle, &mut commands, "b", true);
        let (ordinary, ordinary_answer) = status();
        prepend(&mut commands, ordinary);
        let queued = try_submit(&handle.tx, request(&actor, "a", true)).unwrap();
        let stale = request(&actor, "b", true);
        let permit = handle.tx.try_reserve().unwrap();
        let opener = Opener::new(handle.clone(), move |life| {
            actor.serve_in_registry(commands, life)
        });
        let registry = LineageRegistry::new(opener.clone());
        #[cfg(feature = "test-clock")]
        registry.reopen_soon_for_test();
        guarded(registry.actor_for(&fixtures::bind()))
            .await
            .unwrap();
        fault.arm();
        if refuse_write {
            fault.refuse_next_write();
        }
        opener.start.notify_one();
        guarded(opener.done.notified()).await;
        assert_failed_import(imported, fault).await;
        assert_eq!(ordinary_answer.await.unwrap(), LineageStatus::Closing);
        if refuse_write {
            assert_eq!(deferred.await.unwrap(), OwnerPayerReply::LocalFailure);
            assert_eq!(queued.await.unwrap(), OwnerPayerReply::Closed);
            #[cfg(feature = "test-clock")]
            {
                assert_eq!(registry.reopens_for_test(), 1);
                guarded(opener.reopened.notified()).await;
                assert_eq!(opener.opens.load(Ordering::SeqCst), 2);
            }
        } else {
            assert_eq!(deferred.await.unwrap(), OwnerPayerReply::Locked);
            assert_eq!(queued.await.unwrap(), OwnerPayerReply::Locked);
            assert_eq!(opener.opens.load(Ordering::SeqCst), 1);
            assert!(registry.slot_state(&fixtures::bind()).is_none());
            #[cfg(feature = "test-clock")]
            assert_eq!(registry.reopens_for_test(), 0);
        }
        assert_eq!(
            handle.observe_owner_payer(stale).await,
            OwnerPayerReply::Closed
        );
        drop(permit);
        let stored = Session::load(
            fault,
            SessionAddr(fixtures::ADDR.into()),
            &fixtures::triple(),
            &fixtures::deployment(),
        )
        .await
        .unwrap();
        assert_eq!(
            stored.operations.owner.billing_binding().unwrap().changed(),
            !refuse_write
        );
    }
}

#[tokio::test]
async fn registry_stop_finishes_observations_with_or_without_an_active_run_and_never_reopens() {
    for (seed, active, linked, poison, status_expected, records) in [
        (Seed::Bound, false, true, false, OwnerPayerReply::Locked, 1),
        (Seed::Bound, true, true, false, OwnerPayerReply::Locked, 1),
        (
            Seed::Bound,
            false,
            true,
            true,
            OwnerPayerReply::LocalFailure,
            0,
        ),
        (Seed::Plan, false, true, false, OwnerPayerReply::Matched, 1),
        (Seed::Used, false, false, false, OwnerPayerReply::Matched, 1),
        (Seed::Used, false, true, false, OwnerPayerReply::Locked, 1),
    ] {
        let mut actor = memory_actor(seed).await;
        // A run's task and link can still be active after its RunEnd is durable. Recovery
        // must not start another task for that run before we exercise shutdown.
        let _client = active.then(|| running::attach(&mut actor));
        let run_task = actor.run.as_ref().map(|run| run.done.abort_handle());
        let backend = *actor.session.backend();
        let (handle, mut commands) = mailbox(3);
        let first = submit_deferred(&actor, &handle, &mut commands, "b", linked);
        let (ordinary, ordinary_answer) = status();
        prepend(&mut commands, ordinary);
        let second = try_submit(&handle.tx, request(&actor, "a", linked)).unwrap();
        let permit = handle.tx.try_reserve().unwrap();
        let stale = request(&actor, "b", true);
        let before = actor
            .session
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .filter(|(_, r)| matches!(r, Record::BillingBinding(_)))
            .count();
        let opener = Opener::new(handle.clone(), move |life| {
            actor.serve_in_registry(commands, life)
        });
        let registry = LineageRegistry::new(opener.clone());
        guarded(registry.actor_for(&fixtures::bind()))
            .await
            .unwrap();
        if poison {
            backend.fail_once(0);
        }
        let seal = registry.handle().seal_signal();
        let (stopped, ()) = guarded(async {
            tokio::join!(registry.stop_and_seal(), async {
                seal.cancelled().await;
                opener.start.notify_one();
                opener.done.notified().await;
            })
        })
        .await;
        assert!(stopped);
        assert!(run_task.is_none_or(|task| task.is_finished()));
        assert_eq!(first.await.unwrap(), status_expected);
        if poison {
            assert!(second.await.is_err());
        } else {
            // A second linked payer differs from the first on the zero-episode session.
            let expected = if matches!(seed, Seed::Plan) {
                OwnerPayerReply::Locked
            } else {
                status_expected
            };
            assert_eq!(second.await.unwrap(), expected);
        }
        assert!(
            ordinary_answer.await.is_err(),
            "ordinary status was not served"
        );
        assert_eq!(opener.opens.load(Ordering::SeqCst), 1);
        assert!(registry.slot_state(&fixtures::bind()).is_none());
        #[cfg(feature = "test-clock")]
        assert_eq!(registry.reopens_for_test(), 0);
        assert_eq!(
            handle.observe_owner_payer(stale).await,
            OwnerPayerReply::Closed
        );
        drop(permit);
        let stored = Session::load(
            backend,
            SessionAddr(fixtures::ADDR.into()),
            &fixtures::triple(),
            &fixtures::deployment(),
        )
        .await
        .unwrap();
        let additional_lock = usize::from(matches!(seed, Seed::Plan));
        assert_eq!(
            stored
                .open_log_records()
                .await
                .unwrap()
                .into_iter()
                .filter(|(_, r)| matches!(r, Record::BillingBinding(_)))
                .count(),
            before + records + additional_lock
        );
    }
}

#[tokio::test]
async fn a_mutating_cut_and_a_leave_cut_do_not_drain_or_retry_on_the_old_handle() {
    for mode in [CutLockMode::Mutate, CutLockMode::Leave] {
        let mut actor = memory_actor(Seed::Bound).await;
        if mode == CutLockMode::Leave {
            actor
                .session
                .append(
                    &[Record::HarnessFrozen(HarnessFrozen {
                        move_id: "fixture-move".into(),
                        request_key: "fixture-freeze".into(),
                    })],
                    true,
                )
                .await
                .unwrap();
        }
        let backend = *actor.session.backend();
        let before = actor.session.next_seq();
        let (handle, mut commands) = mailbox(3);
        let (reply, cut) = oneshot::channel();
        prepend(&mut commands, LineageCmd::CutLock { reply, mode });
        let pending = submit_deferred(&actor, &handle, &mut commands, "b", true);
        let stale = request(&actor, "b", true);
        let opener = Opener::new(handle.clone(), move |life| {
            actor.serve_in_registry(commands, life)
        });
        let registry = LineageRegistry::new(opener.clone());
        guarded(registry.actor_for(&fixtures::bind()))
            .await
            .unwrap();
        opener.start.notify_one();
        let cut = guarded(cut).await.unwrap();
        assert!(cut.retired.is_some(), "cut refused: {:?}", cut.busy);
        guarded(opener.done.notified()).await;
        assert_eq!(pending.await.unwrap(), OwnerPayerReply::Closed);
        assert_eq!(
            handle.observe_owner_payer(stale).await,
            OwnerPayerReply::Closed
        );
        drop(cut);
        assert_eq!(opener.opens.load(Ordering::SeqCst), 1);
        let stored = Session::load(
            backend,
            SessionAddr(fixtures::ADDR.into()),
            &fixtures::triple(),
            &fixtures::deployment(),
        )
        .await
        .unwrap();
        assert_eq!(stored.next_seq(), before + 1, "only the new writer opened");
        assert_eq!(
            stored.operations.owner.billing_binding(),
            Some(&incumbent())
        );
    }
}

#[tokio::test]
async fn the_drain_stops_after_an_unpoisoned_feature_failure() {
    let mut actor = memory_actor(Seed::Plan).await;
    let backend = *actor.session.backend();
    let before = actor.session.next_seq();
    let (handle, mut commands) = mailbox(2);
    let first = submit_deferred(&actor, &handle, &mut commands, "a", true);
    let second = try_submit(&handle.tx, request(&actor, "b", true)).unwrap();
    backend.refuse_features(true);
    let exit = guarded(actor.drain_owner_observations(&mut commands, Exit::Idle)).await;
    assert!(matches!(exit, Exit::Idle));
    assert_eq!(first.await.unwrap(), OwnerPayerReply::LocalFailure);
    assert!(!actor.session.poisoned());
    assert_eq!(actor.session.next_seq(), before);
    backend.refuse_features(false);
    drop(commands);
    assert!(second.await.is_err());
}

#[tokio::test]
async fn terminal_expiry_and_terminal_release_do_not_drain() {
    use cortexkit_role_llm_runner::session_retention::{Keep, RetentionPolicy};

    for release in [false, true] {
        let mut actor = memory_actor(Seed::Bound)
            .await
            .with_retention_clock(broca_core::clock::Clock::default());
        let (handle, mut commands) = mailbox(2);
        let _release_answer = if release {
            let (reply, answer) = oneshot::channel();
            prepend(
                &mut commands,
                LineageCmd::Release {
                    principal: Some(scope().owner),
                    scope: SendScope::Internal,
                    expect: None,
                    reply,
                },
            );
            Some(answer)
        } else {
            actor
                .session
                .append(
                    &[Record::Retention(Retention {
                        event: RetentionEvent::Set,
                        at_ms: 2,
                        policy: Some(json!(RetentionPolicy::new(Keep::days(1), 0, false, false))),
                    })],
                    true,
                )
                .await
                .unwrap();
            let deadline = actor
                .retention_timer
                .deadline(&actor.session, false, actor.retention_clock.as_ref())
                .await;
            assert!(actor
                .expires(deadline, actor.retention_clock.as_ref().unwrap())
                .is_ok());
            None
        };
        let before = actor.session.next_seq();
        let waiting = try_submit(&handle.tx, request(&actor, "b", true)).unwrap();
        let stale = request(&actor, "b", true);
        let session = guarded(actor.serve_with_idle(commands, None)).await;
        assert!(waiting.await.is_err());
        assert_eq!(
            handle.observe_owner_payer(stale).await,
            OwnerPayerReply::Closed
        );
        assert_eq!(session.next_seq(), before + u64::from(release));
        assert_eq!(
            session.operations.owner.billing_binding(),
            Some(&incumbent())
        );
        assert_eq!(session.operations.released_at_ms.is_some(), release);
    }
}

#[tokio::test]
async fn a_failed_parked_drain_retains_its_subscribers_for_the_failed_write_exit() {
    let mut actor = memory_actor(Seed::Bound).await;
    let (handle, mut commands) = mailbox(2);
    let first = submit_deferred(&actor, &handle, &mut commands, "b", true);
    let second = try_submit(&handle.tx, request(&actor, "a", true)).unwrap();
    let (sink, deliveries) = mpsc::channel(1);
    let parked = crate::store_fanout::ParkedSubscription {
        sink,
        from: crate::fanout::AttachFrom::Live,
        mode: crate::fanout::SubscribeMode::BlockOrder,
    };
    actor.session.backend().fail_once(0);
    let exit =
        guarded(actor.drain_owner_observations(&mut commands, Exit::Parked(vec![parked]))).await;
    let Exit::WriteFailed(parked) = exit else {
        panic!("a poisoned parked writer must reopen as failed")
    };
    assert_eq!(parked.len(), 1);
    assert_eq!(parked[0].mode, crate::fanout::SubscribeMode::BlockOrder);
    assert!(!deliveries.is_closed());
    assert_eq!(first.await.unwrap(), OwnerPayerReply::LocalFailure);
    drop(commands);
    assert!(second.await.is_err());
}

#[tokio::test]
async fn an_append_already_in_progress_finishes_before_the_next_mutating_cut() {
    let actor = sealed(Seed::Bound).await;
    let backend = *actor.session.backend();
    let (handle, mut commands) = mailbox(3);
    let mut first = submit_deferred(&actor, &handle, &mut commands, "b", true);
    let (reply, cut) = oneshot::channel();
    let pending = request(&actor, "a", true);
    let opener = Opener::new(handle.clone(), move |life| {
        actor.serve_in_registry(commands, life)
    });
    let registry = LineageRegistry::new(opener.clone());
    guarded(registry.actor_for(&fixtures::bind()))
        .await
        .unwrap();
    let (reached, proceed) = backend.hold_next_append();
    opener.start.notify_one();
    guarded(reached.notified()).await;
    assert!(handle
        .tx
        .try_send(LineageCmd::CutLock {
            reply,
            mode: CutLockMode::Mutate
        })
        .is_ok());
    let pending = try_submit(&handle.tx, pending).unwrap();
    assert!(futures::poll!(&mut first).is_pending());
    proceed.notify_one();
    assert_eq!(guarded(first).await.unwrap(), OwnerPayerReply::Locked);
    let cut = guarded(cut).await.unwrap();
    assert!(cut.retired.is_some(), "cut refused: {:?}", cut.busy);
    assert_eq!(guarded(pending).await.unwrap(), OwnerPayerReply::Closed);
    guarded(opener.done.notified()).await;
    drop(cut);
    let stored = Session::load(
        backend,
        SessionAddr(fixtures::ADDR.into()),
        &fixtures::triple(),
        &fixtures::deployment(),
    )
    .await
    .unwrap();
    assert!(stored.operations.owner.billing_binding().unwrap().changed());
    assert_eq!(
        stored
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .filter(|(_, r)| matches!(r, Record::BillingBinding(_)))
            .count(),
        1
    );
}
