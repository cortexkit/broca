use super::*;
use crate::retention::store::{marks, session_deadline, OperatorDeletion};
use broca_session_store::backend::SessionBackend;
use broca_session_store::checkpoint::Checkpoint;
use broca_session_store::codec::Message as _;
use broca_session_store::log::{self, ChainBase, LogEncoder};
use broca_session_store::record::{HarnessFrozen, HarnessThawed, Retention, RetentionEvent};
use broca_session_store::session::{Position, SessionError};
use std::sync::atomic::{AtomicUsize, Ordering};

fn freeze() -> Record {
    Record::HarnessFrozen(HarnessFrozen {
        move_id: "move-one".into(),
        request_key: "freeze-one".into(),
    })
}

fn observe_withdrawals(
    service: &RetentionService,
    rig: &Rig,
    key: &BindIdentity,
) -> Arc<SeenWithdrawals> {
    let seen = Arc::new(SeenWithdrawals {
        runtime: rig.runtime.clone(),
        key: key.clone(),
        seen: Default::default(),
    });
    service.set_withdraw_before_delete(seen.clone());
    seen
}

async fn position(rig: &Rig, class: StorageClass, key: &BindIdentity) -> Position {
    Session::stored_position(
        &LocalBackend::for_state_root(class.store_root(&rig.root), &rig.root),
        &addr(key),
        &deployment(),
    )
    .await
    .unwrap()
    .unwrap()
}

fn expiry_markers(rig: &Rig, key: &BindIdentity) -> Vec<broca_session_store::expired::Marker> {
    broca_session_store::expired::read(&rig.ephemeral(), &addr(key), &triple(key), &deployment())
        .unwrap()
}

#[tokio::test]
async fn harness_freeze_keeps_ttl_due_sessions_without_taking_deletion_leases() {
    let rig = Rig::new("freeze-ttl", Duration::from_secs(600)).await;
    let class = StorageClass::Ephemeral;
    let frozen = rig.key("frozen");
    let control = rig.key("control");
    let mut records = finished_with_held_calls(Some(SECONDS)).to_vec();
    rig.seed_in(class, &control, &records, true).await;
    records.push(freeze());
    rig.seed_in(class, &frozen, &records, true).await;
    let before = position(&rig, class, &frozen).await;
    let view = rig.runtime.current_view(&frozen).await.unwrap().unwrap();
    let records = view.records_from(0).await.unwrap();
    assert_eq!(session_deadline(&records, &view.operations), Ok(None));

    let mut service = RetentionService::new(
        &rig.root,
        Arc::new(FileLeaseStore::new(rig.root.join("leases"))),
    )
    .unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let acquire = Arc::clone(&service.acquire);
    let count = Arc::clone(&attempts);
    service.acquire = Arc::new(move |key| {
        count.fetch_add(1, Ordering::SeqCst);
        acquire(key)
    });
    let seen = observe_withdrawals(&service, &rig, &control);
    assert_eq!(
        service
            .sweep_store(&rig.runtime, DEADLINE_MS, true)
            .await
            .as_slice(),
        std::slice::from_ref(&control)
    );
    assert!(service
        .sweep_due_store(&rig.runtime, DEADLINE_MS)
        .await
        .is_empty());
    assert!(service
        .sweep_store(&rig.runtime, DEADLINE_MS, false)
        .await
        .is_empty());
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        1,
        "only the control needs a deletion lease"
    );

    let _lease = service.lease(&frozen).unwrap();
    assert!(!service
        .delete_store_under_lease(&rig.runtime, &frozen, DEADLINE_MS)
        .await
        .unwrap());
    assert_eq!(
        seen.seen.lock().unwrap().len(),
        1,
        "only the control's held call is withdrawn"
    );
    assert_eq!(position(&rig, class, &frozen).await, before);
    assert!(expiry_markers(&rig, &frozen).is_empty());
    assert!(rig.runtime.class_of(&control).unwrap().is_none());
    assert_eq!(expiry_markers(&rig, &control).len(), 1);
}

/// A chat that moved as a whole copy leaves its old session frozen, and its owner then releases
/// that session. It comes due as any released session does. A note that only rides along with other
/// runs holds neither back, because no run comes any more; a message that starts its own run does.
#[tokio::test]
async fn harness_freeze_lets_a_released_session_come_due_like_any_other() {
    let rig = Rig::new("freeze-released", Duration::from_secs(600)).await;
    let class = StorageClass::Ordinary;
    let release = Record::Retention(Retention {
        event: RetentionEvent::Released,
        at_ms: DEADLINE_MS,
        policy: None,
    });
    let finished = finished_with_held_calls(None).to_vec();
    let note = [
        Record::DeliveryOrdered(broca_session_store::record::DeliveryOrdered {
            submission_id: "sub-note".into(),
            order: serde_json::json!({"modes": ["tool_result"]}),
            sent_by: None,
        }),
        {
            let Record::QueuedSend(mut queued) = store_queued(None, ENDED_MS) else {
                unreachable!("`store_queued` builds a queued send");
            };
            queued.submission_id = "sub-note".into();
            Record::QueuedSend(queued)
        },
    ];
    // The same message without an order to ride along with another run.
    let message = note[1..].to_vec();
    let mut due = Vec::new();
    for (name, middle, goes) in [
        ("plain", vec![], true),
        ("frozen", vec![freeze()], true),
        (
            "frozen-with-note",
            [note.to_vec(), vec![freeze()]].concat(),
            true,
        ),
        ("with-note", note.to_vec(), true),
        ("with-message", message, false),
    ] {
        let key = rig.key(name);
        let mut records = finished.clone();
        records.extend(middle);
        records.push(release.clone());
        rig.seed_in(class, &key, &records, true).await;
        marks::mark(&class.store_root(&rig.root), &addr(&key)).unwrap();
        let view = rig.runtime.current_view(&key).await.unwrap().unwrap();
        let records = view.records_from(0).await.unwrap();
        let deadline = goes.then_some(DEADLINE_MS);
        assert_eq!(
            session_deadline(&records, &view.operations),
            Ok(deadline),
            "{name}"
        );
        if goes {
            due.push(key);
        }
    }
    let swept = rig.service.sweep_store(&rig.runtime, DEADLINE_MS, true);
    let mut swept: Vec<_> = swept.await.into_iter().map(|key| key.session).collect();
    swept.sort();
    let mut expected: Vec<_> = due.into_iter().map(|key| key.session).collect();
    expected.sort();
    assert_eq!(swept, expected);
}

#[tokio::test]
async fn harness_freeze_blocks_operator_deletion_of_idle_and_overridden_paused_sessions() {
    let rig = Rig::new("freeze-operator", Duration::from_secs(600)).await;
    let class = StorageClass::Durable;
    let idle_control = rig.key("idle-control");
    let seen = observe_withdrawals(&rig.service, &rig, &idle_control);
    for (paused_run, control, mut records) in [
        (false, idle_control, finished_with_held_calls(None).to_vec()),
        (
            true,
            rig.key("paused-control"),
            vec![
                store_start("r1", None, STARTED_MS),
                store_paused_for("r1", ENDED_MS, PauseReason::AuthRequired),
            ],
        ),
    ] {
        let frozen = rig.key(if paused_run {
            "paused-frozen"
        } else {
            "idle-frozen"
        });
        rig.seed_in(class, &control, &records, false).await;
        records.push(freeze());
        rig.seed_in(class, &frozen, &records, false).await;
        let before = position(&rig, class, &frozen).await;
        for held in [false, true] {
            let _lease = held.then(|| rig.service.lease(&frozen).unwrap());
            assert_eq!(
                rig.service
                    .delete_store_session_for_operator(
                        &rig.runtime,
                        &frozen,
                        DEADLINE_MS,
                        paused_run
                    )
                    .await
                    .unwrap(),
                OperatorDeletion::Busy("the session is frozen for a harness move")
            );
        }
        assert_eq!(position(&rig, class, &frozen).await, before);
        assert!(expiry_markers(&rig, &frozen).is_empty());
        assert_eq!(
            rig.service
                .delete_store_session_for_operator(&rig.runtime, &control, DEADLINE_MS, paused_run)
                .await
                .unwrap(),
            OperatorDeletion::Deleted
        );
        assert!(rig.runtime.class_of(&control).unwrap().is_none());
        assert_eq!(expiry_markers(&rig, &control).len(), 1);
    }
    assert_eq!(
        seen.seen.lock().unwrap().len(),
        1,
        "only the control's held call is withdrawn"
    );
}

/// The owner ends a frozen session by releasing it, which deletes it at once when it is idle.
/// Until then the freeze keeps it.
#[tokio::test]
async fn harness_freeze_ends_when_the_owner_releases_the_session() {
    use crate::serve::ServeHandler;
    use cortexkit_role_llm_runner::session_retention::ReleaseState;

    let rig = Rig::new("freeze-record-release", Duration::from_secs(600)).await;
    let class = StorageClass::Ordinary;
    let key = rig.key("release");
    rig.seed_in(
        class,
        &key,
        &[
            store_start("r1", None, STARTED_MS),
            store_end("r1", ENDED_MS),
            store_billed("r1"),
            freeze(),
        ],
        false,
    )
    .await;
    let reply = rig
        .registry
        .session_release(&key, None, &Default::default(), None)
        .await
        .unwrap();
    assert_eq!(reply.state, ReleaseState::deleted());
    assert!(rig.runtime.class_of(&key).unwrap().is_none());
    assert_eq!(expiry_markers(&rig, &key).len(), 1);
}

/// Writes a contradictory record below the writer fold, using a complete WAL batch so that
/// opening the session fails on the transition, not on a torn or malformed frame.
async fn append_invalid_transition(rig: &Rig, key: &BindIdentity, invalid: Record) {
    let backend = LocalBackend::new(rig.ephemeral());
    let addr = addr(key);
    let (stored, version) = backend.read_stored_head(&addr).unwrap().unwrap();
    let (head, data_key) = broca_session_store::head::open(&stored, &deployment()).unwrap();
    let open = head.open_log.unwrap();
    let bind = [head.session_id.0, open.change.0].concat();
    let frame_key = data_key.frame_key();
    let end = backend.log_end(&addr, &open.change).await.unwrap();
    let bytes = backend.read_log(&addr, &open.change, 0..end).await.unwrap();
    let read = log::read(&bytes, &frame_key, &bind, open.synced_len, |body| {
        let checkpoint = Checkpoint::decode(body).map_err(|error| error.to_string())?;
        Ok(ChainBase {
            transcript: checkpoint.transcript_base,
            ledger: checkpoint.ledger_base,
        })
    })
    .unwrap();
    let next_seq = read.records.last().unwrap().0 + 1;
    let mut encoder = LogEncoder::resume(frame_key, bind, &read, next_seq);
    let batch = encoder.batch(&[invalid]).unwrap();
    let end = backend
        .append_log(&addr, &open.change, &batch.bytes, end, version, true)
        .await
        .unwrap();
    encoder.written(&batch);
    encoder.synced();
    let claim = encoder.claim().unwrap();
    backend
        .append_log(&addr, &open.change, &claim.bytes, end, version, true)
        .await
        .unwrap();
}

#[tokio::test]
async fn invalid_harness_freeze_transitions_keep_the_session_without_deletion_side_effects() {
    let rig = Rig::new("freeze-invalid", Duration::from_secs(600)).await;
    let class = StorageClass::Ephemeral;
    let thaw = |move_id: &str, request_key: &str| {
        Record::HarnessThawed(HarnessThawed {
            move_id: move_id.into(),
            request_key: request_key.into(),
        })
    };
    let seen = observe_withdrawals(&rig.service, &rig, &rig.key("orphan-thaw"));
    for (name, already_frozen, invalid, cause) in [
        (
            "orphan-thaw",
            false,
            thaw("move-one", "abort"),
            "HarnessNotFrozen",
        ),
        (
            "wrong-move",
            true,
            thaw("move-two", "abort"),
            "HarnessThawMoveMismatch",
        ),
        (
            "reused-key",
            true,
            thaw("move-one", "freeze-one"),
            "HarnessThawReusedFreezeKey",
        ),
        ("repeated-freeze", true, freeze(), "HarnessAlreadyFrozen"),
    ] {
        let key = rig.key(name);
        let mut records = finished_with_held_calls(Some(SECONDS)).to_vec();
        if already_frozen {
            records.push(freeze());
        }
        rig.seed(&key, &records, false).await;
        append_invalid_transition(&rig, &key, invalid).await;
        let before = position(&rig, class, &key).await;
        let backend = LocalBackend::new(rig.ephemeral());
        assert!(
            matches!(Session::view(&backend, addr(&key), &triple(&key), &deployment()).await,
            Err(SessionError::Fold(error)) if error == format!("operations: {cause}"))
        );

        assert!(rig
            .service
            .sweep_store(&rig.runtime, DEADLINE_MS, false)
            .await
            .is_empty());
        {
            let _lease = rig.service.lease(&key).unwrap();
            let error = rig
                .service
                .delete_store_under_lease(&rig.runtime, &key, DEADLINE_MS)
                .await
                .unwrap_err();
            assert!(error.contains(cause), "{error}");
        }
        for paused_run in [false, true] {
            let error = rig
                .service
                .delete_store_session_for_operator(&rig.runtime, &key, DEADLINE_MS, paused_run)
                .await
                .unwrap_err();
            assert!(error.contains(cause), "{error}");
        }
        assert_eq!(position(&rig, class, &key).await, before);
        assert!(expiry_markers(&rig, &key).is_empty());
    }
    assert!(seen.seen.lock().unwrap().is_empty());
    assert_eq!(rig.service.unreadable_sessions(), 4);
}
