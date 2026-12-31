//! A new message starts its run while an automatic warm of the finished run before it is still on
//! its way. The run doesn't wait for the warm, and the warm is recorded and billed when it ends.

use super::*;
use broca_core::billing::BillingRecord;
use broca_core::{ExportCursor, ExportError, ExportIndex, ExportPage};

cipher_tests!(
    a_warm_a_new_run_overtakes_is_billed_once,
    a_warm_whose_insert_failed_stays_owed_through_the_next_run,
    a_released_session_is_deleted_only_after_its_warm_is_billed,
);

/// The runs `export` holds a warm's measured cache reads for.
fn warmed_runs(export: &broca_store::SqliteStore) -> Vec<String> {
    let page = export.read_export_page(None, 1000).unwrap();
    page.facts
        .iter()
        .filter_map(|fact| {
            let segment = serde_json::to_value(fact.segment.as_session()?).unwrap();
            (segment["usage"]["cached_input_tokens"] == 1000)
                .then(|| segment["run_id"].as_str().unwrap().to_owned())
        })
        .collect()
}

/// Starts the run `r2` on the next message.
async fn start_next(actor: &mut StoreActor<LocalBackend>) {
    let mut start = actor
        .recovery_start(actor.session.operations().run.as_ref().unwrap())
        .unwrap();
    start.run_id = RunId("r2".into());
    start.request = super::super::super::super::request("again");
    start.request.model = broca_protocol::ModelHandle::new("anthropic", "claude-opus-4-8");
    start.session_class = Some("head".into());
    actor
        .start_run(start, None, None, StoreRunMode::Fresh)
        .await;
}

/// A usage export that takes no facts of the run `refused`, as a full disk takes none.
struct Refusing {
    store: broca_store::SqliteStore,
    refused: Mutex<Option<&'static str>>,
}

impl ExportIndex for Refusing {
    fn emit_run(&self, records: &[BillingRecord], run: &RunId) -> Result<(), ExportError> {
        if *self.refused.lock().unwrap() == Some(run.0.as_str()) {
            return Err(ExportError::Storage("disk full".into()));
        }
        self.store.emit_export_run(records, run)
    }

    fn read_page(
        &self,
        since: Option<ExportCursor>,
        limit: u64,
    ) -> Result<ExportPage, ExportError> {
        self.store.read_export_page(since, limit)
    }

    fn high_water(&self) -> u64 {
        self.store.high_water()
    }

    fn source_epoch(&self) -> u64 {
        self.store.source_epoch()
    }

    fn source_instance_id(&self) -> &str {
        self.store.source_instance_id()
    }
}

async fn a_warm_a_new_run_overtakes_is_billed_once(cipher: Cipher) {
    // Whether the process stops between the warm's record and its spend fact.
    for cut in [false, true] {
        let side = super::super::super::side(cipher).await;
        let (started, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let mut store = super::super::super::super::executor(
            vec![crate::store_actor::tests::text_step("next", "done")],
            None,
        );
        store.provider.render_config = Some(serde_json::to_value(warmable()).unwrap());
        store.provider.notes_sends = true;
        let executor = Arc::new(Warming {
            store: Some(store),
            gate: Some((started.clone(), release.clone())),
            ..Default::default()
        });
        let clock = Arc::new(AtomicU64::new(crate::actor::epoch_ms()));
        let mut actor = head(&side, cipher, executor, converted("finished-head"), clock).await;
        let export = Arc::new(broca_store::SqliteStore::open_in_memory().unwrap());
        let billing = crate::store_billing::StoreBilling {
            index: export.clone(),
        };
        actor.billing = Some(billing.clone());

        let (reply, answer) = tokio::sync::oneshot::channel();
        actor.warm(None, reply, true).await;
        finish_media(&mut actor).await;
        started.notified().await;
        start_next(&mut actor).await;
        actor.run_current_to_end().await;
        let run = actor.session.operations().run.as_ref().unwrap();
        assert_eq!(run.run_id, "r2");
        assert!(run.finished.is_some(), "the run didn't wait for the warm");
        assert!(actor.warm.is_some(), "the warm is still on its way");
        assert!(warmed_runs(&export).is_empty());

        if cut {
            actor.billing = None;
        }
        release.notify_one();
        actor.finish_pending_warm().await;
        let outcome = answer.await.unwrap();
        assert!(
            matches!(outcome, crate::actor::WarmOutcome::Warmed(_)),
            "{outcome:?}"
        );
        if cut {
            assert!(warmed_runs(&export).is_empty());
            actor.billing = Some(billing);
            actor.bill_recorded_idle_warms().await;
        }
        assert_eq!(warmed_runs(&export), ["r1"], "cut {cut}");
        actor.bill_recorded_idle_warms().await;
        assert_eq!(warmed_runs(&export), ["r1"], "never twice");
        assert!(
            side.registry.handle().has_idle_warm(&bind()),
            "the new run's cache is warmed in its turn"
        );
        side.registry.stop_and_seal().await;
    }
}

/// The export refuses the warm of `r1`, whether it ended before the next run started or while that
/// one ran. The next run's own spend is exported all the same, and the warm's follows when the
/// session opens again, once.
async fn a_warm_whose_insert_failed_stays_owed_through_the_next_run(cipher: Cipher) {
    for overtaken in [false, true] {
        let side = super::super::super::side(cipher).await;
        let (started, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let mut store = super::super::super::super::executor(
            vec![crate::store_actor::tests::text_step("next", "done")],
            None,
        );
        store.provider.render_config = Some(serde_json::to_value(warmable()).unwrap());
        store.provider.notes_sends = true;
        let executor = Arc::new(Warming {
            store: Some(store),
            gate: Some((started.clone(), release.clone())),
            ..Default::default()
        });
        let clock = Arc::new(AtomicU64::new(crate::actor::epoch_ms()));
        let history = converted("finished-head");
        let mut actor = head(&side, cipher, executor.clone(), history, clock).await;
        let export = Arc::new(Refusing {
            store: broca_store::SqliteStore::open_in_memory().unwrap(),
            refused: Mutex::new(Some("r1")),
        });
        let billing = crate::store_billing::StoreBilling {
            index: export.clone(),
        };
        actor.billing = Some(billing.clone());

        let (reply, answer) = tokio::sync::oneshot::channel();
        actor.warm(None, reply, true).await;
        finish_media(&mut actor).await;
        started.notified().await;
        if overtaken {
            start_next(&mut actor).await;
        }
        release.notify_one();
        actor.finish_pending_warm().await;
        let outcome = answer.await.unwrap();
        assert!(
            matches!(outcome, crate::actor::WarmOutcome::Error(_)),
            "overtaken {overtaken}: {outcome:?}"
        );
        if !overtaken {
            start_next(&mut actor).await;
        }
        actor.run_current_to_end().await;
        let run = actor.session.operations().run.as_ref().unwrap();
        assert_eq!(run.run_id, "r2");
        assert!(run.finished.is_some());
        let facts = export.store.read_export_page(None, 1000).unwrap().facts;
        let segments = facts.iter().filter_map(|fact| fact.segment.as_session());
        let mut runs: Vec<_> = segments.map(|segment| segment.run_id.0.clone()).collect();
        runs.dedup();
        assert_eq!(runs, ["r2"], "overtaken {overtaken}: only `r1` waits");

        *export.refused.lock().unwrap() = None;
        let mut opened =
            super::billing_recovery::reopen(actor, &side, cipher, executor, billing).await;
        opened.recover().await;
        assert_eq!(warmed_runs(&export.store), ["r1"], "overtaken {overtaken}");
        assert!(opened.session.operations().billing_owed.is_empty());
        opened.recover().await;
        assert_eq!(warmed_runs(&export.store), ["r1"], "never twice");
        side.registry.stop_and_seal().await;
    }
}

/// The owner releases the session while the run that overtook the warm goes on. The run ends
/// without waiting for the warm, and the session is due at once. It waits for the warm that was
/// sent, which the provider bills, and what it cost is exported when the session is deleted.
async fn a_released_session_is_deleted_only_after_its_warm_is_billed(cipher: Cipher) {
    let side = super::super::super::side(cipher).await;
    let (started, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let mut store = super::super::super::super::executor(
        vec![crate::store_actor::tests::text_step("next", "done")],
        None,
    );
    store.provider.render_config = Some(serde_json::to_value(warmable()).unwrap());
    store.provider.notes_sends = true;
    let executor = Arc::new(Warming {
        store: Some(store),
        gate: Some((started.clone(), release.clone())),
        ..Default::default()
    });
    let class = broca_records::session_storage::StorageClass::Ephemeral;
    let clock = broca_core::clock::Clock::default();
    let now = clock.now_ms();
    let history = converted_at("finished-head", now);
    assert_eq!(
        history.records.iter().filter_map(Record::activity_ms).max(),
        Some(now),
        "future activity would keep the session open after release"
    );
    let root = class.store_root(&side.dir);
    let mut actor = super::super::reopened_in(root, &side, history, cipher, executor)
        .await
        .with_retention_clock(clock.clone());
    let export = Arc::new(broca_store::SqliteStore::open_in_memory().unwrap());
    actor.billing = Some(crate::store_billing::StoreBilling {
        index: export.clone(),
    });

    let (reply, answer) = tokio::sync::oneshot::channel();
    actor.warm(None, reply, true).await;
    finish_media(&mut actor).await;
    started.notified().await;
    start_next(&mut actor).await;
    finish_media(&mut actor).await;
    while actor.session.operations().run.as_ref().unwrap().run_id != "r2" {
        let next = actor.run.as_mut().expect("the run goes on").link.next();
        let request = next.await.expect("the run writes its start");
        actor.serve_request(request).await;
    }
    let owner = &actor.session.operations().owner;
    let owner = owner.first_principal.clone();
    let owner = owner.map(|owner| serde_json::from_value(owner).unwrap());
    actor
        .release(owner, &broca_protocol::SendScope::Internal, None)
        .await
        .unwrap_or_else(|refused| panic!("{refused:?}"));
    actor.run_current_to_end().await;
    assert!(actor.run.is_none(), "the run didn't wait for the warm");
    assert!(warmed_runs(&export).is_empty());
    // The computer may have set its clock back since the release, and the session isn't due then.
    let due = actor
        .retention_timer
        .deadline(&actor.session, false, actor.retention_clock.as_ref())
        .await;
    assert!(due.is_some(), "a released session has a deadline");
    crate::store_actor::expiry::wait(due, &clock).await;

    // The session that is due answers nobody any more, also while it waits for the warm: a message
    // that comes now belongs to the next session at its address.
    let (commands, receiver) = mpsc::unbounded_channel();
    let (reply, mut status) = tokio::sync::oneshot::channel();
    assert!(commands
        .send(crate::actor::LineageCmd::Status { reply })
        .is_ok());
    let mut receiver = crate::store_actor::Commands::from(receiver);
    let served = actor.serve_until_exit(&mut receiver, None, None, None, None);
    let exit = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, served)
        .await
        .expect("the session leaves at its deadline");
    assert!(matches!(exit, crate::store_actor::Exit::Expired(_)));
    assert!(status.try_recv().is_err(), "nothing is served after it");
    let life = crate::store_actor::Lifecycle {
        registry: side.registry.handle(),
        gen: 0,
        lease: Box::new(()),
        idle_ttl: std::time::Duration::from_secs(600),
        run_in_flight: Default::default(),
    };
    let served = tokio::spawn(actor.serve_in_registry(receiver, life));
    release.notify_one();
    served.await.unwrap();
    let outcome = answer.await;
    assert!(
        matches!(outcome, Ok(crate::actor::WarmOutcome::Warmed(_))),
        "{outcome:?}"
    );

    // The actor has no slot in the registry here, so the deletion is left to retention.
    let leases = Arc::new(broca_core::FileLeaseStore::new(side.dir.join("leases")));
    let service = crate::retention::RetentionService::new(&side.dir, leases).unwrap();
    let key = bind();
    let deleted = service.delete_store_under_lease(&side.runtime, &key, clock.now_ms());
    assert_eq!(deleted.await, Ok(true));
    assert_eq!(side.runtime.class_of(&key).unwrap(), None);
    assert_eq!(warmed_runs(&export), ["r1"]);
    side.registry.stop_and_seal().await;
}
