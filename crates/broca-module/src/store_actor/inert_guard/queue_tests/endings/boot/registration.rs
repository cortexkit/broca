use super::*;
use crate::store_open::{recovery, recovery_index, triple as triple_of, StoreRuntime};
use broca_protocol::BindIdentity;
use broca_session_store::backend::LocalBackend;
use broca_session_store::session::SessionView;

mod refusal_orders;

const CLASS: StorageClass = StorageClass::Ordinary;
const ORDINARY: &str = "sub-ordinary";

struct DiskRig {
    runtime: Arc<StoreRuntime>,
    runner: Arc<LoopExecutor>,
    root: Root,
}

impl DiskRig {
    async fn new(billing: bool) -> Self {
        let root = Root(broca_test_support::scratch_root().join(format!(
            "marked-registration-{}",
            broca_session_store::codec::hex(&broca_session_store::keys::random_id().0),
        )));
        std::fs::create_dir_all(&root.0).unwrap();
        let runner = Arc::new(executor(
            vec![text_step("a1", "first"), text_step("a2", "second")],
            None,
        ));
        let mut runtime = StoreRuntime::open(
            &root.0,
            deployment().creating(Cipher::None),
            runner.clone(),
            Duration::from_secs(60),
        )
        .await
        .unwrap();
        if billing {
            runtime = runtime.with_billing(crate::store_billing::StoreBilling {
                index: Arc::new(broca_store::SqliteStore::open_in_memory().unwrap()),
            });
        }
        Self {
            runtime: Arc::new(runtime),
            runner,
            root,
        }
    }

    fn registry(&self) -> crate::LineageRegistry {
        crate::LineageRegistry::new(Arc::new(crate::opener::DefaultOpener::new(
            Arc::new(broca_core::FileLeaseStore::new(self.root.0.join("leases"))),
            self.runner.clone(),
            Arc::new(crate::store_open::StoreSlot::loaded(self.runtime.clone())),
        )))
    }

    async fn seed(&self, name: &str, actor: &Actor, installed: bool) -> BindIdentity {
        let records = actor
            .session
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .filter_map(|(_, record)| {
                (!matches!(record, Record::WriterOpened(_))).then_some(record)
            })
            .collect::<Vec<_>>();
        self.seed_records(name, records, &actor.parts, installed)
            .await
    }

    async fn seed_records(
        &self,
        name: &str,
        records: Vec<Record>,
        source: &SharedParts,
        installed: bool,
    ) -> BindIdentity {
        let key = BindIdentity::new(&self.root.0, "marked-boot", name);
        let addr = addr(&key);
        let store = CLASS.store_root(&self.root.0);
        let staging = self.root.0.join("staging");
        let backend = if installed {
            LocalBackend::for_state_root(&staging, &self.root.0)
        } else {
            self.runtime.backend(CLASS)
        };
        let mut parts = self.runtime.parts_for(CLASS, Cipher::None).clone();
        for record in &records {
            for part in record.setup_parts().refs() {
                assert_eq!(
                    parts.put(part.kind, &source.get(part).unwrap()).unwrap(),
                    *part
                );
            }
        }
        let storage = SetupParts {
            backend: self.runtime.backend(CLASS),
            key: SetupKey::plain(),
        };
        store_unstored(&mut parts, Some(&storage)).await.unwrap();
        let mut session = Session::create(
            backend,
            addr.clone(),
            triple_of(&key),
            self.runtime.deployment(),
            false,
        )
        .await
        .unwrap();
        session.append(&records, true).await.unwrap();
        session.close().await.unwrap();
        if installed {
            use crate::registry::store_move::MoveRefusal;
            use crate::store_publish::{publish_data_at, publish_head_at, PublicationDirs};
            publish_data_at::<MoveRefusal>(
                &self.root.0,
                &staging,
                &store,
                &addr.0,
                &mut PublicationDirs::default(),
                |_| Ok(()),
            )
            .unwrap();
            publish_head_at::<MoveRefusal>(&staging, &store, &addr.0, None)
                .await
                .unwrap();
        }
        key
    }

    async fn view(&self, key: &BindIdentity) -> SessionView<LocalBackend> {
        Session::view(
            self.runtime.backend(CLASS),
            addr(key),
            &triple_of(key),
            self.runtime.deployment(),
        )
        .await
        .unwrap()
    }

    fn registered(&self, key: &BindIdentity) -> bool {
        recovery_index::registered_for_test(&CLASS.store_root(&self.root.0), &addr(key))
    }
}

fn addr(key: &BindIdentity) -> SessionAddr {
    SessionAddr(broca_core::session_addr(key))
}

async fn sweep(registry: &crate::LineageRegistry) -> recovery::StoreRecoverySweep {
    let result = tokio::time::timeout(EVENT_HANG_GUARD, registry.recover_store_crash_orphans())
        .await
        .unwrap()
        .unwrap();
    assert!(
        result.failed.is_empty() && result.unfinished.is_empty(),
        "{result:?}"
    );
    result
}

async fn status(actor: &crate::registry::ActorHandle) -> LineageStatus {
    let (reply, answer) = oneshot::channel();
    assert!(actor.send(LineageCmd::Status { reply }).await.is_ok());
    answer.await.unwrap()
}

async fn actor_idle(actor: &crate::registry::ActorHandle) {
    broca_test_support::wait_until("the recovered actor's run ends", || async {
        let status = status(actor).await;
        if status == LineageStatus::Idle {
            Ok(())
        } else {
            Err(format!("{status:?}"))
        }
    })
    .await;
}

#[tokio::test]
async fn marked_registration_survives_rebuild_actor_close_and_install() {
    let disk = DiskRig::new(false).await;
    let registry = disk.registry();

    let (_, mut blocked) = Rig::new(Cipher::None).await;
    let mut records = queued(&mut blocked, MARKED, true, None);
    records.extend(queued(&mut blocked, ORDINARY, false, None));
    append(&mut blocked, &records).await;
    let blocked = disk.seed("blocked", &blocked, false).await;
    assert!(!disk.registered(&blocked));

    let (_, mut held) = fixture(Cut::Unpaused).await;
    let records = queued(&mut held, ORDINARY, false, None);
    append(&mut held, &records).await;
    let held = disk.seed("held", &held, false).await;
    assert!(!disk.registered(&held));

    let (_, mut pass) = Rig::new(Cipher::None).await;
    let mut records = queued(
        &mut pass,
        MARKED,
        true,
        Some(json!({"modes":["tool_result"]})),
    );
    records.extend(queued(&mut pass, ORDINARY, false, None));
    append(&mut pass, &records).await;
    let pass = disk.seed("pass", &pass, true).await;
    assert!(disk.registered(&pass));

    for (key, changes) in [(&blocked, false), (&held, false), (&pass, true)] {
        assert_eq!(
            crate::store_actor::recovery_changes_reads(&disk.view(key).await.operations),
            changes
        );
    }
    let first = sweep(&registry).await;
    assert_eq!(
        (first.inspected, first.recovered, first.retired),
        (3, 1, 0),
        "{first:?}"
    );
    assert_eq!(first.opened_for.get("queued_sends"), Some(&1));
    let index = CLASS.store_root(&disk.root.0);
    let candidates = recovery_index::candidates(&index).unwrap().unwrap();
    for key in [&blocked, &held, &pass] {
        assert!(candidates.contains(&addr(key)));
    }
    for key in [&blocked, &held] {
        assert_eq!(registry.slot_state(key), None);
    }

    // The installed marked send can only join a running turn, so the ordinary starter runs.
    let actor = registry.actor_for(&pass).await.unwrap();
    actor_idle(&actor).await;
    let view = disk.view(&pass).await;
    assert_eq!(
        view.operations.run.as_ref().unwrap().finished,
        Some(RunFinishReason::Completed)
    );
    assert_eq!(view.operations.queue[0].submission_id, MARKED);
    assert_eq!(disk.runner.provider.inner.calls().len(), 1);

    // Opening and closing a held actor must not make it disappear from the next boot.
    let actor = registry.actor_for(&held).await.unwrap();
    status(&actor).await;
    assert!(registry.stop_and_seal().await);
    assert!(disk.registered(&held));
    let reboot = disk.registry();
    let next = sweep(&reboot).await;
    assert_eq!(
        (next.inspected, next.recovered, next.retired),
        (3, 0, 0),
        "{next:?}"
    );

    let actor = reboot.actor_for(&held).await.unwrap();
    let (reply, answer) = oneshot::channel();
    assert!(actor
        .send(LineageCmd::Cancel {
            run_id: RunId(RUN.into()),
            at: RunCancelAt::Now,
            reply
        })
        .await
        .is_ok());
    assert!(matches!(answer.await.unwrap(), CancelOutcome::Ack));
    actor_idle(&actor).await;
    assert!(reboot.stop_and_seal().await);
    let view = disk.view(&held).await;
    assert!(view.operations.queue.is_empty());
    assert_eq!(disk.runner.provider.inner.calls().len(), 2);
    let ends = view
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| {
            if let Record::RunEnd(end) = record {
                Some(end.reason)
            } else {
                None
            }
        })
        .collect::<Vec<_>>();
    assert_eq!(
        ends,
        [RunFinishReason::Cancelled, RunFinishReason::Completed]
    );
    assert!(!disk.registered(&held));
}

#[tokio::test]
async fn marked_registration_billing_only_sweep_does_not_wait_for_routes() {
    use crate::store_actor::inert_guard::tests::restart_billing_fixture;

    let disk = DiskRig::new(true).await;
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let records = restart_billing_fixture(&parts).await;
    let key = disk.seed_records("billing", records, &parts, false).await;
    let view = disk.view(&key).await;
    let before = view.next_seq();
    assert_eq!(view.operations.billing_owed.len(), 1);
    let registry = disk.registry();
    let first = sweep(&registry).await;
    assert_eq!((first.recovered, first.retired), (1, 0), "{first:?}");
    assert_eq!(first.opened_for.get("billing_owed"), Some(&1));

    let actor = registry.actor_for(&key).await.unwrap();
    let (reply, answer) = oneshot::channel();
    assert!(actor
        .send(LineageCmd::ResumeRestart { reply })
        .await
        .is_ok());
    assert!(matches!(
        answer.await.unwrap(),
        Ok(RestartRecovery::NotResumed)
    ));
    let (reply, answer) = oneshot::channel();
    assert!(actor.send(LineageCmd::ResumeHeld { reply }).await.is_ok());
    assert_eq!(
        answer.await.unwrap(),
        Err(unserved("resuming this stored run"))
    );
    assert!(registry.stop_and_seal().await);

    let view = disk.view(&key).await;
    let records = view
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(seq, record)| {
            (seq >= before && !matches!(record, Record::WriterOpened(_))).then_some(record)
        })
        .collect::<Vec<_>>();
    assert!(
        matches!(records.as_slice(), [Record::Billed(bill)] if bill.run_id == "r1"),
        "{records:?}"
    );
    assert_eq!(
        view.operations.run.as_ref().unwrap().paused,
        Some(PauseReason::Restart)
    );
    assert!(disk.runner.provider.inner.calls().is_empty());
    assert!(disk.registered(&key));
    let reboot = disk.registry();
    let next = sweep(&reboot).await;
    assert_eq!(
        (next.inspected, next.recovered, next.retired),
        (1, 0, 0),
        "{next:?}"
    );
    assert!(reboot.stop_and_seal().await);
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn marked_registration_boot_counts_only_the_ordinary_deadline() {
    const FUTURE: u64 = 4_102_444_800_000;
    const CLOCK_STEP_SECS: u64 = 600;
    let disk = DiskRig::new(false).await;
    let registry = disk.registry();
    let mut inert = Vec::new();
    for (name, expires, vault) in [
        ("past-expiry", Some(1), None),
        ("future-expiry", Some(FUTURE), None),
        ("past-vault", None, Some(1)),
        ("future-vault", None, Some(FUTURE)),
    ] {
        let (_, mut actor) = Rig::new(Cipher::None).await;
        let order = expires.map(|at| json!({"modes":["idle_start"], "expires_at_ms": at}));
        let mut records = queued(&mut actor, MARKED, true, order);
        if let Some(first) = vault {
            let Record::SendWaiting(mut wait) = vault_wait(MARKED) else {
                unreachable!()
            };
            wait.first_refused_ms = first;
            wait.at_ms = first;
            records.push(Record::SendWaiting(wait));
        }
        append(&mut actor, &records).await;
        inert.push(disk.seed(name, &actor, false).await);
    }

    // A send that cannot start a run waits with or without a marked starter. An ordinary starter
    // behind the marked one also waits, but its expiry still ends it at the same point.
    let expires = broca_core::clock::epoch_millis().unwrap() + CLOCK_STEP_SECS * 1000;
    let mut expiring = Vec::new();
    for (name, marked, mode) in [
        ("future-control", false, "tool_result"),
        ("future-behind-marked", true, "tool_result"),
        ("future-blocked-starter", true, "idle_start"),
    ] {
        let (_, mut actor) = Rig::new(Cipher::None).await;
        let mut records = if marked {
            queued(&mut actor, MARKED, true, None)
        } else {
            Vec::new()
        };
        records.extend(queued(
            &mut actor,
            ORDINARY,
            false,
            Some(json!({"modes":[mode], "expires_at_ms": expires})),
        ));
        append(&mut actor, &records).await;
        let key = disk.seed(name, &actor, false).await;
        let view = disk.view(&key).await;
        assert!(!crate::store_actor::recovery_changes_reads(
            &view.operations
        ));
        assert!(!recovery::opening_drains(
            &view.operations,
            Some(expires - 1)
        ));
        assert!(recovery::opening_drains(&view.operations, Some(expires)));
        expiring.push((key, marked));
    }
    let first = sweep(&registry).await;
    assert_eq!((first.recovered, first.retired), (3, 0), "{first:?}");
    assert_eq!(first.opened_for.get("queued_sends"), Some(&3));
    for key in inert {
        assert_eq!(registry.slot_state(&key), None);
        assert!(disk.registered(&key));
        assert!(!crate::store_actor::recovery_changes_reads(
            &disk.view(&key).await.operations
        ));
    }
    assert!(registry.stop_and_seal().await);
    for (key, marked) in &expiring {
        assert_eq!(
            disk.view(key).await.operations.queue.len(),
            1 + usize::from(*marked)
        );
    }
    broca_core::clock::pretend_sleep(Duration::from_secs(CLOCK_STEP_SECS));
    for (key, _) in &expiring {
        assert!(crate::store_actor::recovery_changes_reads(
            &disk.view(key).await.operations
        ));
    }
    let reboot = disk.registry();
    let second = sweep(&reboot).await;
    assert_eq!(
        second.opened_for.get("queued_sends"),
        Some(&3),
        "{second:?}"
    );
    assert!(reboot.stop_and_seal().await);
    for (key, marked) in expiring {
        let view = disk.view(&key).await;
        assert_eq!(view.operations.queue.len(), usize::from(marked));
        let records = view.open_log_records().await.unwrap();
        let ends: Vec<_> = records
            .iter()
            .filter_map(|(_, record)| match record {
                Record::SendEnded(end) => Some((end.submission_id.as_str(), end.reason.as_ref())),
                _ => None,
            })
            .collect();
        assert_eq!(ends, [(ORDINARY, Some(&json!({"kind":"expired"})))]);
    }
    assert!(disk.runner.provider.inner.calls().is_empty());
}

#[tokio::test]
async fn marked_registration_deadlines_match_an_ordinary_pause() {
    let disk = DiskRig::new(false).await;
    let registry = disk.registry();
    let mut cases = Vec::new();
    for (marked, vault) in [(true, false), (false, false), (true, true), (false, true)] {
        let (_, mut actor, mut start) = ordinary_start(Cipher::None).await;
        start.refuse_spend_limit = marked.then_some(true);
        let now = broca_core::clock::epoch_millis().unwrap();
        start.ts_ms = Some(now);
        let mut records = vec![
            Record::RunStart(start),
            Record::Pause(Pause {
                run_id: RUN.into(),
                reason: PauseReason::AuthRequired,
                ts_ms: Some(now),
                error: None,
                account_limit: None,
                spend_limit: None,
                routing_admission: None,
            }),
        ];
        let order = (!vault).then(|| json!({"modes":["idle_start"], "expires_at_ms": 1}));
        records.extend(queued(&mut actor, ORDINARY, false, order));
        if vault {
            records.push(vault_wait(ORDINARY));
        }
        append(&mut actor, &records).await;
        let key = disk
            .seed(&format!("deadline-{marked}-{vault}"), &actor, false)
            .await;
        let cold = disk.view(&key).await;
        assert!(!crate::store_actor::recovery_changes_reads(
            &cold.operations
        ));
        assert!(!recovery::opening_drains(&cold.operations, Some(now)));
        assert_eq!(cold.operations.queue[0].submission_id, ORDINARY);

        // First run open-time recovery without a timer firing. Both queues stay untouched.
        actor.recover().await;
        assert_eq!(queue_ids(&actor), [ORDINARY]);
        assert_eq!(actor.vault_wait_deadline().is_some(), vault);
        assert!(actor.queued_send_deadline().is_none());
        cases.push((key, vault));
    }
    let first = sweep(&registry).await;
    assert_eq!((first.recovered, first.retired), (4, 0), "{first:?}");
    assert_eq!(first.opened_for.get("queued_sends"), Some(&4));
    for (key, vault) in cases {
        let actor = registry.actor_for(&key).await.unwrap();
        if vault {
            // This actor's actual vault wake ends the wait, while the paused run remains.
            broca_test_support::wait_until("the overdue vault wait ends", || async {
                disk.view(&key)
                    .await
                    .operations
                    .queue
                    .is_empty()
                    .then_some(())
                    .ok_or_else(|| "the queued send still waits for the vault".to_owned())
            })
            .await;
        }
        let before = disk.view(&key).await;
        assert_eq!(before.operations.queue.len(), usize::from(!vault));
        let (reply, answer) = oneshot::channel();
        assert!(actor
            .send(LineageCmd::Cancel {
                run_id: RunId(RUN.into()),
                at: RunCancelAt::Now,
                reply
            })
            .await
            .is_ok());
        assert!(matches!(answer.await.unwrap(), CancelOutcome::Ack));
        actor_idle(&actor).await;
        let after = disk.view(&key).await;
        assert!(after.operations.queue.is_empty());
        let records = after.open_log_records().await.unwrap();
        let ends = records.iter().filter(|(_, record)| matches!(record,
            Record::RunEnd(end) if end.run_id == RUN && end.reason == RunFinishReason::Cancelled
        )).count();
        assert_eq!(ends, 1);
        if vault {
            assert!(records.iter().any(|(seq, record)| (*seq < before.next_seq()) && matches!(record,
                Record::Retraction(end) if end.submission_id == ORDINARY && end.ended.is_some()
            )));
        } else {
            assert!(records.iter().any(|(seq, record)| (*seq >= before.next_seq()) && matches!(record,
                Record::SendEnded(end) if end.submission_id == ORDINARY && end.reason == Some(json!({"kind":"expired"}))
            )));
        }
    }
    assert!(disk.runner.provider.inner.calls().is_empty());
    assert!(registry.stop_and_seal().await);
}
