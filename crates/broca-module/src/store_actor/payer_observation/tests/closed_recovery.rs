use std::sync::Mutex;

use broca_core::FileLeaseStore;
use broca_records::session_storage::StorageClass;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::executor::{RunExecutor, StoreRunEnd, StoreRunJob, StoreRunMode};
use crate::opener::DefaultOpener;
use crate::registry::{ClosedOwnerPayerSlot, ClosedOwnerRead, LineageKey, LineageRegistry};
use crate::store_open::{triple, StoreRuntime, StoreSlot};

struct CountRecovery {
    loop_executor: fixtures::LoopExecutor,
    modes: Mutex<Vec<StoreRunMode>>,
}

#[async_trait::async_trait]
impl RunExecutor for CountRecovery {
    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<broca_core::OutputEvent>,
    ) -> StoreRunEnd {
        self.modes.lock().unwrap().push(job.mode);
        self.loop_executor.execute_on_store(job, out).await
    }
}

#[tokio::test]
async fn closed_bind_operation_locks_crash_orphan_without_recovering_until_next_open() {
    if !crate::billing_owner::switch_tests::both_billing_modes_in_children(concat!(
        module_path!(),
        "::closed_bind_operation_locks_crash_orphan_without_recovering_until_next_open"
    )) {
        return;
    }
    let enabled = crate::billing_owner::bills_linked_chats();
    let root = broca_test_support::scratch_root().join("closed-payer-crash-orphan");
    let deployment = fixtures::deployment();
    let executor = Arc::new(CountRecovery {
        loop_executor: fixtures::executor(vec![], None),
        modes: Mutex::default(),
    });
    let runtime = Arc::new(
        StoreRuntime::open(&root, fixtures::deployment(), executor.clone(), WINDOW)
            .await
            .unwrap(),
    );
    let registry = LineageRegistry::new(Arc::new(DefaultOpener::new(
        Arc::new(FileLeaseStore::new(root.join("leases"))),
        executor.clone(),
        Arc::new(StoreSlot::loaded(runtime.clone())),
    )));
    let mut histories = Vec::new();
    let class = StorageClass::Ordinary;
    for closed in [true, false] {
        let key = LineageKey::new(
            root.join("project"),
            "runner",
            if closed { "closed" } else { "open" },
        );
        let addr = SessionAddr(broca_core::session_addr(&key));
        let mut session = Session::create(
            runtime.backend(class),
            addr.clone(),
            triple(&key),
            &deployment,
            false,
        )
        .await
        .unwrap();
        let session_id = session.head().session_id;
        session
            .append(
                &[Record::BillingBinding(incumbent()), run_start(false)],
                true,
            )
            .await
            .unwrap();
        let stamp = presented(scope());
        let request = OwnerPayerObservation {
            principal: stamp.scope.owner.clone(),
            presented: stamp.clone(),
            observation: PayerObservation::from_service(
                stamp.scope.clone(),
                Instant::now() + WINDOW,
                live(stamp.scope.scope_epoch, "new", true),
            ),
            session_id,
            identity: key.clone(),
        };
        if closed {
            drop(session);
            let ClosedOwnerPayerSlot::Closed(target) =
                registry.capture_closed_owner_payer_target(&key)
            else {
                panic!("expected a closed session");
            };
            let auth = registry
                .bind_adoption_refusal_closed(&key, Some(&stamp.scope.owner), &stamp, target)
                .await
                .unwrap();
            assert_eq!(auth.read(), ClosedOwnerRead::SameOwner);
            let confirmed = registry
                .observe_closed_owner_payer(auth, request, None, CancellationToken::new())
                .await
                .unwrap();
            assert_eq!(confirmed.payer_status(), Some(OwnerPayerReply::Locked));
            registry
                .publish_closed_bind(confirmed, || ())
                .unwrap()
                .1
                .wait()
                .await
                .unwrap();
        } else {
            // Dispatch only the observation to the control actor. Polling its main loop would
            // recover the run before the observation, so it would not be the same stored input.
            let _lease = registry.try_recovery_lease(&key).unwrap();
            let mut actor = StoreActor::new(
                key.clone(),
                session,
                executor.clone(),
                Box::new(MemoryParts::default()),
            );
            let (handle, mut commands) = mailbox(1);
            let answer = handle.try_submit_owner_payer(request).unwrap();
            let LineageCmd::ObserveOwnerPayer { request, reply } = commands.try_recv().unwrap()
            else {
                panic!("expected observation");
            };
            reply
                .send(actor.observe_owner_payer(*request).await)
                .unwrap();
            assert_eq!(answer.await.unwrap(), OwnerPayerReply::Locked);
            actor.into_session().close().await.unwrap();
        }
        let view = Session::view(
            runtime.backend(class),
            addr.clone(),
            &triple(&key),
            &deployment,
        )
        .await
        .unwrap();
        assert_eq!(
            view.operations.run.as_ref().unwrap().finished,
            (enabled && !closed).then_some(broca_protocol::RunFinishReason::Error)
        );
        assert!(executor.modes.lock().unwrap().is_empty());
        assert!(registry.slot_state(&key).is_none());
        let locks = view
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .filter(|(_, row)| matches!(row, Record::BillingBinding(binding) if binding.changed()))
            .count();
        assert_eq!(locks, 1);
        drop(view);

        let actor = registry.actor_for(&key).await.unwrap();
        let (reply, result) = oneshot::channel();
        actor.tx.send(LineageCmd::Status { reply }).await.unwrap();
        guarded(result).await.unwrap();
        let view = broca_test_support::wait_until("crash orphan recovered", || async {
            let view = Session::view(
                runtime.backend(class),
                addr.clone(),
                &triple(&key),
                &deployment,
            )
            .await
            .unwrap();
            if view.operations.run.as_ref().unwrap().finished.is_some() {
                Ok(view)
            } else {
                Err("run is still unfinished".into())
            }
        })
        .await;
        let loaded_run = view.operations.run.as_ref().unwrap();
        assert_eq!(loaded_run.start.as_ref().unwrap().run_id, RUN);
        let records = view.open_log_records().await.unwrap();
        let saved = records
            .into_iter()
            .find_map(|(_, row)| match row {
                Record::RunEnd(end) => Some((end.reason, end.interrupt_reason, end.error)),
                _ => None,
            })
            .expect("the interrupted run has a durable end");
        if enabled {
            assert_eq!(saved.0, broca_protocol::RunFinishReason::Error);
            assert_eq!(
                saved.2.as_ref().unwrap().parse()["provider_code"],
                "billing_owner_changed"
            );
        }
        histories.push((loaded_run.finished, saved));
        assert!(view
            .operations
            .owner
            .billing_binding()
            .is_some_and(BillingBinding::changed));
        let modes = std::mem::take(&mut *executor.modes.lock().unwrap());
        if enabled {
            assert!(modes.is_empty(), "the payer lock settles without resuming");
        } else {
            assert_eq!(
                modes,
                [StoreRunMode::Seal(broca_core::seal::SealCause::CrashOrphan)]
            );
        }
        assert!(executor.loop_executor.provider.inner.calls().is_empty());
    }
    assert_eq!(histories[0], histories[1]);
    assert!(registry.stop_and_seal().await);
    drop(registry);
    drop(runtime);
    broca_test_support::remove_rig_dir(root);
}
