use super::restore_boundary::{log_bytes, queued, run_end, run_start};
use super::session_hold::{assert_named, hold, Root};
use super::{addr, deployment, event, triple};
use crate::backend::{LocalBackend, SessionBackend as _};
use crate::fold::operations::{AccountWaitState, Operations, Pending};
use crate::keys::Cipher;
use crate::record::{
    AccountWait, AccountWaitReason, DeliveryOrdered, PromoteOutcome, Record, Retraction, SendEnded,
    SendPromoted, SendWaitReason, SendWaiting,
};
use crate::session::{Session, SessionError};
use broca_records::floor::{
    CATALOG_TRUST_FEATURE, FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME, SEND_WAITING_FEATURE,
    SESSION_HOLD_FEATURE, SPEND_CHECK_WAIT_FEATURE,
};
use futures::executor::block_on;
use serde_json::json;

cipher_tests!(
    spend_check_pause_alone_requires_the_reader_after_reopen_and_seal,
    spend_check_clocks_and_flags_survive_reopen_and_seal,
    spend_check_rejects_an_ineligible_batch_before_publication,
    spend_check_and_account_wait_keep_independent_clocks,
    spend_check_accepts_promoted_and_ordered_sends,
    spend_check_append_requires_its_floor_even_when_inactive,
    spend_check_checkpoint_and_move_preview_keep_an_inactive_origin,
);

fn spend_check_pause_alone_requires_the_reader_after_reopen_and_seal(cipher: Cipher) {
    use crate::record::Pause;
    use broca_protocol::PauseReason;

    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let pause = |reason| {
            Record::Pause(Pause {
                run_id: "run".into(),
                reason,
                ts_ms: Some(1_001),
                error: None,
                account_limit: None,
                spend_limit: None,
                unsettled: None,
                routing_admission: None,
            })
        };
        session
            .append(&[run_start("run"), pause(PauseReason::Restart)], true)
            .await
            .unwrap();
        assert!(root.features().is_empty());
        assert_named(&session, cipher, &[]).await;
        session
            .append(&[pause(PauseReason::SpendCheck)], true)
            .await
            .unwrap();
        let names = [SPEND_CHECK_WAIT_FEATURE];
        assert_eq!(root.features(), names);
        assert_named(&session, cipher, &names).await;
        session.seal(None, 1_002).await.unwrap();
        session.close().await.unwrap();

        let reopened = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(
            reopened.operations.run.as_ref().unwrap().paused,
            Some(PauseReason::SpendCheck)
        );
        assert!(reopened.operations.queue.is_empty());
        assert_named(&reopened, cipher, &names).await;
        assert!(reopened
            .features_after_move()
            .iter()
            .any(|name| name == SPEND_CHECK_WAIT_FEATURE));
        reopened.close().await.unwrap();
    });
}

fn waiting(id: &str, reason: SendWaitReason, first_ms: u64, active: bool, at_ms: u64) -> Record {
    Record::SendWaiting(SendWaiting {
        submission_id: id.into(),
        reason,
        first_refused_ms: first_ms,
        waiting: active,
        at_ms,
    })
}

fn spend(id: &str, first_ms: u64, active: bool, at_ms: u64) -> Record {
    waiting(id, SendWaitReason::SpendCheck, first_ms, active, at_ms)
}

fn vault(id: &str, first_ms: u64, active: bool, at_ms: u64) -> Record {
    waiting(
        id,
        SendWaitReason::CredentialVaultUnavailable,
        first_ms,
        active,
        at_ms,
    )
}

fn retract(id: &str) -> Record {
    Record::Retraction(Retraction {
        submission_id: id.into(),
        failure: None,
        ended: None,
    })
}

fn with_send_id(id: &str, send_id: &str, opt_in: bool) -> Record {
    let Record::QueuedSend(mut send) = queued(id) else {
        unreachable!()
    };
    send.send_id = Some(send_id.into());
    send.wait_for_account = opt_in.then_some(true);
    Record::QueuedSend(send)
}

fn account_wait(id: &str) -> Record {
    Record::AccountWait(AccountWait {
        submission_id: id.into(),
        since_ms: 500,
        cause_since_ms: 501,
        reason: AccountWaitReason::AccountLimit,
        next_ms: Some(550),
        pool_reset: None,
    })
}

fn ordered(id: &str, mode: &str) -> Record {
    Record::DeliveryOrdered(DeliveryOrdered {
        submission_id: id.into(),
        order: json!({"modes": [mode], "expires_at_ms": 100}),
        sent_by: None,
    })
}

fn promote(id: &str, request_id: &str, outcome: PromoteOutcome) -> Record {
    Record::SendPromoted(SendPromoted {
        request_id: request_id.into(),
        caller: "reserved:chat".into(),
        send_id: id.into(),
        submission_id: Some(id.into()),
        outcome,
        reason: None,
        run_id: Some("r1".into()),
        at_ms: 105,
    })
}

fn clocks(pending: &Pending) -> (Option<u64>, Option<u64>, Option<u64>, Option<u64>) {
    (
        pending.first_refused_ms,
        pending.vault_wait(),
        pending.first_spend_check_ms,
        pending.spend_check_wait(),
    )
}

#[test]
fn spend_check_ineligible_records_are_inert_in_the_operations_fold() {
    let mut ops = Operations::default();
    for active in [true, false] {
        ops.apply(&spend("missing", 50, active, 70)).unwrap();
        assert!(ops.queue.is_empty());
    }
    for record in [
        queued("duplicate"),
        queued("duplicate"),
        vault("duplicate", 5, true, 6),
    ] {
        ops.apply(&record).unwrap();
    }
    assert_eq!(ops.queue[0].vault_wait(), Some(5));
    assert_eq!(
        ops.queue[1].first_refused_ms, None,
        "vault still chooses the first match"
    );
    for active in [true, false] {
        let before = ops.queue.clone();
        ops.apply(&spend("duplicate", 90, active, 92)).unwrap();
        assert_eq!(ops.queue, before);
    }
    for record in [
        with_send_id("account", "elsewhere", true),
        spend("account", 25, true, 26),
        account_wait("account"),
    ] {
        ops.apply(&record).unwrap();
    }
    assert_eq!(ops.queue[2].spend_check_wait(), Some(25));
    let account = ops.queue[2].account_wait.clone();
    ops.apply(&spend("account", 101, false, 103)).unwrap();
    assert_eq!(clocks(&ops.queue[2]), (None, None, Some(25), None));
    assert_eq!(ops.queue[2].account_wait, account);
    let before = ops.queue.clone();
    ops.apply(&spend("account", 101, true, 104)).unwrap();
    assert_eq!(ops.queue, before);
}

fn spend_check_clocks_and_flags_survive_reopen_and_seal(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session
            .append(
                &[
                    ordered("target", "idle_start"),
                    queued("target"),
                    with_send_id("other", "target", false),
                ],
                true,
            )
            .await
            .unwrap();
        assert_eq!(session.operations.queue[0].send_id, None);
        let untouched = session.operations.queue[1].clone();
        assert_eq!(session.operations.queue[0].wait_for_account, None);
        assert_eq!(untouched.wait_for_account, None);
        assert_eq!(untouched.send_id.as_deref(), Some("target"));
        session.close().await.unwrap();
        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(root.features().is_empty());
        assert_named(&session, cipher, &[]).await;

        session
            .append(&[vault("target", 40, true, 100)], true)
            .await
            .unwrap();
        assert_named(&session, cipher, &[SEND_WAITING_FEATURE]).await;
        assert_eq!(root.features(), [SEND_WAITING_FEATURE]);
        assert_eq!(
            clocks(&session.operations.queue[0]),
            (Some(40), Some(40), None, None)
        );
        assert_eq!(session.operations.queue[1], untouched);
        for (record, vault_active, spend_active) in [
            (spend("target", 80, true, 101), None, Some(80)),
            (spend("target", 77, true, 90), None, Some(80)),
            (vault("target", 90, false, 103), None, Some(80)),
            (spend("target", 90, false, 104), None, None),
            (vault("target", 30, true, 105), Some(40), None),
            (spend("target", 91, true, 106), None, Some(80)),
        ] {
            session.append(&[record], true).await.unwrap();
            assert_eq!(
                clocks(&session.operations.queue[0]),
                (Some(40), vault_active, Some(80), spend_active)
            );
            assert_eq!(session.operations.queue[1], untouched);
        }
        let names = [SEND_WAITING_FEATURE, SPEND_CHECK_WAIT_FEATURE];
        assert_named(&session, cipher, &names).await;
        assert_eq!(root.features(), names);
        assert_eq!(root.format().unwrap(), b"{\"floors\":{\"sessions\":33}}\n");
        let expected = session.operations.queue.clone();
        session.close().await.unwrap();
        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(session.operations.queue, expected);
        let hot_before_seal = session.open_log().0;
        session.seal(None, 200).await.unwrap();
        assert_ne!(session.open_log().0, hot_before_seal);
        let (hot, _, checkpoint) = session.read_open_log().await.unwrap();
        assert!(!hot
            .iter()
            .any(|(_, record)| matches!(record, Record::SendWaiting(_))));
        assert_eq!(checkpoint.operational.queue, expected);
        session.close().await.unwrap();
        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(session.operations.queue, expected);
        session
            .append(&[vault("target", 3, true, 201)], true)
            .await
            .unwrap();
        assert_eq!(
            clocks(&session.operations.queue[0]),
            (Some(40), Some(40), Some(80), None)
        );
        session
            .append(&[spend("target", 2, true, 202)], true)
            .await
            .unwrap();
        assert_eq!(session.operations.queue, expected);
    });
}

async fn assert_spend_refused_unchanged(
    session: &mut Session<&LocalBackend>,
    root: &Root,
    records: &[Record],
    id: &str,
) {
    let before = session.operations.queue.clone();
    let head = session.backend.read_head(&addr()).await.unwrap();
    let log = log_bytes(session).await;
    let feature_path = root.0.join(FEATURE_FLOOR_FILENAME);
    let floor = std::fs::read(&feature_path).unwrap();
    let format = root.format().unwrap();

    let refused = session.append(records, true).await.unwrap_err();
    assert!(
        matches!(refused, SessionError::SpendCheckWaitRefused { ref submission_id } if submission_id == id),
        "expected a spending refusal for {records:?}, got {refused:?}"
    );
    assert_eq!(session.operations.queue, before);
    assert_eq!(session.backend.read_head(&addr()).await.unwrap(), head);
    assert_eq!(log_bytes(session).await, log);
    assert_eq!(std::fs::read(&feature_path).unwrap(), floor);
    assert_eq!(root.format().unwrap(), format);
    assert!(!session.poisoned());
}

fn spend_check_rejects_an_ineligible_batch_before_publication(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let ended = Record::SendEnded(SendEnded {
            submission_id: "ended".into(),
            reason: None,
        });
        session
            .append(
                &[
                    with_send_id("target", "caller", true),
                    queued("ambiguous"),
                    queued("ambiguous"),
                    queued("ended"),
                    ended,
                ],
                true,
            )
            .await
            .unwrap();
        assert_eq!(
            session
                .operations
                .queue
                .iter()
                .map(|entry| entry.submission_id.as_str())
                .collect::<Vec<_>>(),
            ["target", "ambiguous", "ambiguous"]
        );
        assert!(!root.features().iter().any(|name| matches!(
            name.as_str(),
            SESSION_HOLD_FEATURE | SPEND_CHECK_WAIT_FEATURE
        )));

        for (prefix, id, active) in [
            (vec![], "caller", true),
            (vec![], "missing", false),
            (vec![], "ambiguous", true),
            (vec![], "ambiguous", false),
            (vec![], "ended", true),
            (vec![], "ended", false),
            (vec![retract("target")], "target", true),
            (vec![retract("target")], "target", false),
            (vec![queued("target")], "target", true),
            (vec![queued("target")], "target", false),
            (vec![account_wait("target")], "target", true),
            (
                vec![spend("target", 20, true, 23), account_wait("target")],
                "target",
                true,
            ),
        ] {
            // A valid hold would raise a separate feature if validation came too late.
            let mut records = vec![hold(true, 1, None, 10)];
            records.extend(prefix);
            records.push(spend(id, 20, active, 30));
            assert_spend_refused_unchanged(&mut session, &root, &records, id).await;
            session
                .append(&[event("a batch without waiting")], true)
                .await
                .unwrap();
        }

        session
            .append(
                &[
                    queued("fresh"),
                    spend("fresh", 25, false, 30),
                    spend("fresh", 5, true, 32),
                ],
                true,
            )
            .await
            .unwrap();
        let fresh = session.operations.queue.last().unwrap();
        assert_eq!(fresh.submission_id, "fresh");
        assert_eq!(clocks(fresh), (None, None, Some(25), Some(25)));
    });
}

fn spend_check_and_account_wait_keep_independent_clocks(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let add = with_send_id("target", "caller", true);
        let start = spend("target", 65, true, 99);
        let wait = account_wait("target");
        let clear = spend("target", 60, false, 600);
        session
            .append(&[add.clone(), start.clone()], true)
            .await
            .unwrap();
        let before_account = &session.operations.queue[0];
        assert_eq!(clocks(before_account), (None, None, Some(65), Some(65)));
        assert!(before_account.account_wait.is_none());
        session
            .append(std::slice::from_ref(&wait), true)
            .await
            .unwrap();
        let active = session.operations.queue[0].clone();
        assert_eq!(clocks(&active), (None, None, Some(65), Some(65)));
        assert_eq!(
            active.account_wait.as_deref(),
            Some(&AccountWaitState {
                since_ms: 500,
                cause_since_ms: 501,
                reason: AccountWaitReason::AccountLimit,
                next_ms: Some(550),
                pool_reset: None,
            })
        );
        session.close().await.unwrap();
        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(
            session.operations.queue.as_slice(),
            std::slice::from_ref(&active)
        );
        assert_spend_refused_unchanged(
            &mut session,
            &root,
            &[spend("target", 55, true, 599)],
            "target",
        )
        .await;
        session
            .append(std::slice::from_ref(&clear), true)
            .await
            .unwrap();
        let inactive = session.operations.queue[0].clone();
        assert_eq!(clocks(&inactive), (None, None, Some(65), None));
        assert_eq!(inactive.account_wait, active.account_wait);
        session.close().await.unwrap();
        let session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(
            session.operations.queue.as_slice(),
            std::slice::from_ref(&inactive)
        );
        session.close().await.unwrap();

        let batch_root = Root::new();
        let batch_store = LocalBackend::new(&batch_root.0);
        let mut session = Session::create(&batch_store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session
            .append(&[add, start, wait, clear], true)
            .await
            .unwrap();
        assert_eq!(
            session.operations.queue.as_slice(),
            std::slice::from_ref(&inactive)
        );
        session.close().await.unwrap();
        let session = Session::load(&batch_store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(session.operations.queue, [inactive]);
    });
}

fn spend_check_accepts_promoted_and_ordered_sends(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let mut session = Session::create(&store, addr(), triple(), &deployment(cipher), false)
            .await
            .unwrap();
        session
            .append(
                &[
                    ordered("target", "steer"),
                    queued("target"),
                    spend("target", 20, false, 30),
                ],
                true,
            )
            .await
            .unwrap();
        assert_eq!(session.operations.queue[0].waits_for_run, Some(true));
        assert_eq!(
            clocks(&session.operations.queue[0]),
            (None, None, Some(20), None)
        );
        session
            .append(&[spend("target", 10, true, 32)], true)
            .await
            .unwrap();
        assert_eq!(
            clocks(&session.operations.queue[0]),
            (None, None, Some(20), Some(20))
        );
        assert!(session.operations.queue[0].expired_at(101));
        session
            .append(&[vault("target", 15, true, 101)], true)
            .await
            .unwrap();
        assert_eq!(
            clocks(&session.operations.queue[0]),
            (Some(15), Some(15), Some(20), None)
        );
        session
            .append(&[spend("target", 5, false, 102)], true)
            .await
            .unwrap();
        assert_eq!(
            clocks(&session.operations.queue[0]),
            (Some(15), Some(15), Some(20), None)
        );
        session
            .append(&[spend("target", 5, true, 103)], true)
            .await
            .unwrap();
        assert_eq!(
            clocks(&session.operations.queue[0]),
            (Some(15), None, Some(20), Some(20))
        );
        session
            .append(
                &[
                    queued("vault-active"),
                    spend("vault-active", 21, false, 104),
                    vault("vault-active", 16, true, 107),
                ],
                true,
            )
            .await
            .unwrap();
        assert_eq!(
            clocks(&session.operations.queue[1]),
            (Some(16), Some(16), Some(21), None)
        );
        let before = session.operations.queue.clone();
        session
            .append(
                &[
                    promote("target", "failed", PromoteOutcome::NotPromoted),
                    promote("vault-active", "vault-failed", PromoteOutcome::NotPromoted),
                ],
                true,
            )
            .await
            .unwrap();
        assert_eq!(session.operations.queue, before);

        session
            .append(
                &[
                    run_start("r1"),
                    promote("target", "success", PromoteOutcome::Promoted),
                    promote("vault-active", "vault-success", PromoteOutcome::Promoted),
                ],
                true,
            )
            .await
            .unwrap();
        assert!(session.operations.queue[0].joins_run("r1"));
        assert_eq!(
            clocks(&session.operations.queue[0]),
            (Some(15), None, Some(20), None)
        );
        assert!(session.operations.queue[1].joins_run("r1"));
        assert_eq!(
            clocks(&session.operations.queue[1]),
            (Some(16), None, Some(21), None)
        );
        let other = session.operations.queue[1].clone();

        assert!(session.operations.run.as_ref().unwrap().finished.is_none());
        session
            .append(&[spend("target", 2, true, 1_100)], true)
            .await
            .unwrap();
        assert_eq!(
            clocks(&session.operations.queue[0]),
            (Some(15), None, Some(20), Some(20))
        );
        session
            .append(&[run_end("r1"), spend("target", 1, false, 2_550)], true)
            .await
            .unwrap();
        assert!(session.operations.run.as_ref().unwrap().finished.is_some());
        assert!(session.operations.queue[0].joins_run("r1"));
        assert_eq!(
            clocks(&session.operations.queue[0]),
            (Some(15), None, Some(20), None)
        );
        session
            .append(&[spend("target", 0, true, 2_600)], true)
            .await
            .unwrap();
        assert_eq!(
            clocks(&session.operations.queue[0]),
            (Some(15), None, Some(20), Some(20))
        );

        session.append(&[retract("target")], true).await.unwrap();
        assert_eq!(
            session.operations.queue.as_slice(),
            std::slice::from_ref(&other)
        );
        session.append(&[queued("target")], true).await.unwrap();
        assert_eq!(session.operations.queue[0], other);
        let replacement = &session.operations.queue[1];
        assert_eq!(replacement.submission_id, "target");
        assert_eq!(clocks(replacement), (None, None, None, None));
        assert!(!replacement.was_promoted());
    });
}

fn spend_check_append_requires_its_floor_even_when_inactive(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let mut session = Session::create(&store, addr(), triple(), &deployment(cipher), false)
            .await
            .unwrap();
        session
            .append(&[queued("target"), vault("other", 8, false, 9)], true)
            .await
            .unwrap();
        assert_named(&session, cipher, &[SEND_WAITING_FEATURE]).await;
        assert_eq!(root.features(), [SEND_WAITING_FEATURE]);
        let head = store.read_head(&addr()).await.unwrap();
        let log = log_bytes(&session).await;
        let before = session.operations.queue.clone();
        let format = root.format().unwrap();
        let format_path = root.0.join(FORMAT_FLOOR_FILENAME);
        std::fs::remove_file(&format_path).unwrap();
        std::fs::create_dir(&format_path).unwrap();

        let result = session
            .append(&[spend("target", 80, false, 110)], true)
            .await;
        assert!(
            matches!(
                result,
                Err(SessionError::Backend(crate::backend::BackendError::Io(_)))
            ),
            "{result:?}"
        );
        assert_eq!(session.operations.queue, before);
        assert!(!session.poisoned());
        assert_eq!(store.read_head(&addr()).await.unwrap(), head);
        assert_eq!(log_bytes(&session).await, log);
        assert_eq!(root.features(), [SEND_WAITING_FEATURE]);

        std::fs::remove_dir(&format_path).unwrap();
        std::fs::write(&format_path, format).unwrap();
        session
            .append(&[spend("target", 80, false, 110)], true)
            .await
            .unwrap();
        let names = [SEND_WAITING_FEATURE, SPEND_CHECK_WAIT_FEATURE];
        assert_named(&session, cipher, &names).await;
        assert_eq!(root.features(), names);
        assert_eq!(
            clocks(&session.operations.queue[0]),
            (None, None, Some(80), None)
        );
    });
}

fn spend_check_checkpoint_and_move_preview_keep_an_inactive_origin(cipher: Cipher) {
    block_on(async {
        let original_root = Root::new();
        let fresh = Root::new();
        let original = LocalBackend::new(&original_root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&original, addr(), triple(), &key, false)
            .await
            .unwrap();
        session.append(&[queued("target")], true).await.unwrap();
        let names = session.features_after_move();
        for absent in [SPEND_CHECK_WAIT_FEATURE, CATALOG_TRUST_FEATURE] {
            assert!(!names.iter().any(|name| name == absent));
        }
        session
            .append(&[spend("target", 80, false, 110)], true)
            .await
            .unwrap();
        let expected = session.operations.queue.clone();
        session.seal(None, 200).await.unwrap();
        session.close().await.unwrap();
        let (bytes, version) = original.read_head(&addr()).await.unwrap().unwrap();
        let (mut head, data_key) = crate::head::open(&bytes, &key).unwrap();
        head.features
            .retain(|name| name != SPEND_CHECK_WAIT_FEATURE);
        original
            .write_head(
                &addr(),
                &crate::head::seal(&head, &data_key),
                Some(version),
                version + 1,
            )
            .await
            .unwrap();

        let restored = LocalBackend::for_state_root(&original_root.0, &fresh.0);
        let mut session = Session::load(&restored, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(session.operations.queue, expected);
        assert_eq!(
            clocks(&session.operations.queue[0]),
            (None, None, Some(80), None)
        );
        assert!(fresh.features().is_empty());
        assert_eq!(fresh.format(), None);
        assert_named(&session, cipher, &[SEND_WAITING_FEATURE]).await;
        let names = session.features_after_move();
        assert!(names.windows(2).all(|pair| pair[0] < pair[1]));
        for present in [SPEND_CHECK_WAIT_FEATURE, CATALOG_TRUST_FEATURE] {
            assert!(names.iter().any(|name| name == present));
        }
        assert!(
            fresh.features().is_empty(),
            "preview does not raise the floor"
        );
        let (hot, _, checkpoint) = session.read_open_log().await.unwrap();
        assert!(!hot
            .iter()
            .any(|(_, record)| matches!(record, Record::SendWaiting(_))));
        assert_eq!(checkpoint.operational.queue, expected);

        let names = [SEND_WAITING_FEATURE, SPEND_CHECK_WAIT_FEATURE];
        #[cfg(feature = "fs-override")]
        {
            let log = session.open_log().0;
            crate::backend::fill_disk_for_next_object_for_test();
            let result = session.seal(None, 201).await;
            assert!(
                matches!(result, Err(SessionError::Backend(crate::backend::BackendError::Io(ref error))) if error.kind() == std::io::ErrorKind::StorageFull),
                "{result:?}"
            );
            assert_eq!(session.open_log().0, log);
            assert!(!session.poisoned());
            assert_named(&session, cipher, &names).await;
            assert_eq!(fresh.features(), names);
        }
        session.seal(None, 202).await.unwrap();
        assert_named(&session, cipher, &names).await;
        assert_eq!(fresh.features(), names);
        assert_eq!(fresh.format().unwrap(), b"{\"floors\":{\"sessions\":33}}\n");
    });
}
