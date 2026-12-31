use super::restore_boundary::{log_bytes, queued, run_start};
use super::session_hold::{assert_named, hold, raw_append, Root};
use super::{addr, deployment, event, input, state, triple, Session, SessionError};
use crate::backend::{LocalBackend, MemoryBackend, SessionBackend};
use crate::codec::Message as _;
use crate::fold::operations::{AccountWaitState, Operations, Pending};
use crate::keys::Cipher;
use crate::record::{
    AccountWait, AccountWaitParty, AccountWaitReason, Delivery, PromoteOutcome, QueuedSend, Record,
    Retraction, SendEnded, SendPromoted, SendWaitReason, SendWaiting,
};
use crate::session::{AccountWaitRefusal, Carry};
use broca_records::floor::{ACCOUNT_WAIT_FEATURE, FORMAT_FLOOR_FILENAME, SESSION_HOLD_FEATURE};
use futures::executor::block_on;

mod codec;

cipher_tests!(
    account_wait_fences_and_preserves_chat_activity,
    account_wait_refuses_the_whole_batch_without_poisoning,
    account_wait_carry_checks_and_fences_before_the_intent,
    account_wait_checkpoint_without_the_floor_loads_and_fences_if_still_needed,
    account_wait_interrupted_append_keeps_only_complete_batches,
    account_wait_and_opt_in_survive_seal_reload_and_move,
);

fn send(id: &str, opt_in: Option<bool>) -> QueuedSend {
    let Record::QueuedSend(mut send) = queued(id) else {
        unreachable!()
    };
    send.send_id = Some(format!("send-{id}"));
    send.wait_for_account = opt_in;
    send
}

fn opted_in(id: &str) -> Record {
    Record::QueuedSend(send(id, Some(true)))
}

fn wait(
    id: &str,
    since_ms: u64,
    cause_since_ms: u64,
    reason: AccountWaitReason,
    next_ms: Option<u64>,
) -> Record {
    Record::AccountWait(AccountWait {
        submission_id: id.into(),
        since_ms,
        cause_since_ms,
        reason,
        next_ms,
        pool_reset: None,
    })
}

fn timed_wait(id: &str) -> Record {
    wait(id, 1000, 900, AccountWaitReason::AccountLimit, Some(800))
}

fn ended(id: &str) -> Record {
    Record::SendEnded(SendEnded {
        submission_id: id.into(),
        reason: None,
    })
}

fn folded(records: &[Record]) -> Operations {
    let mut operations = Operations::default();
    for record in records {
        operations.apply(record).unwrap();
    }
    operations
}

fn fold_entry(record: Record) -> Pending {
    folded(&[record]).queue.remove(0)
}

fn account_wait_fences_and_preserves_chat_activity(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session.close().await.unwrap();
        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(root.features().is_empty());
        session
            .append(&[event("legacy"), queued("ordinary")], true)
            .await
            .unwrap();
        assert_named(&session, cipher, &[]).await;
        assert!(root.features().is_empty());
        session
            .append(&[hold(true, 1, None, 100)], true)
            .await
            .unwrap();
        assert_named(&session, cipher, &[SESSION_HOLD_FEATURE]).await;
        assert_eq!(root.features(), [SESSION_HOLD_FEATURE]);
        assert_eq!(root.format().unwrap(), b"{\"floors\":{\"sessions\":30}}\n");

        session.append(&[opted_in("waiting")], true).await.unwrap();
        let names = [SESSION_HOLD_FEATURE, ACCOUNT_WAIT_FEATURE];
        assert_named(&session, cipher, &names).await;
        assert_eq!(root.features(), names);
        assert_eq!(root.format().unwrap(), b"{\"floors\":{\"sessions\":31}}\n");
        assert_eq!(session.open_log_activity_ms(), None);
        let watermark = session.operations.activity_watermark_ms;
        let wait = timed_wait("waiting");
        assert_eq!(wait.activity_ms(), None);
        session
            .append(std::slice::from_ref(&wait), true)
            .await
            .unwrap();
        assert_eq!(session.open_log_activity_ms(), None);
        assert_eq!(session.operations.activity_watermark_ms, watermark);

        let mut send = send("active", None);
        send.ts_ms = Some(20);
        session
            .append(&[Record::QueuedSend(send)], true)
            .await
            .unwrap();
        assert_eq!(session.open_log_activity_ms(), Some(20));
        let watermark = session.operations.activity_watermark_ms;
        session.append(&[wait], true).await.unwrap();
        assert_eq!(session.open_log_activity_ms(), Some(20));
        assert_eq!(session.operations.activity_watermark_ms, watermark);
        session.close().await.unwrap();
    });
}

fn account_wait_refuses_the_whole_batch_without_poisoning(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session
            .append(
                &[queued("ordinary"), queued("duplicate"), input("kept")],
                true,
            )
            .await
            .unwrap();
        let mut empty_id = send("empty-id", Some(true));
        empty_id.send_id = Some(String::new());
        let mut no_id = send("no-id", Some(true));
        no_id.send_id = None;
        let eligible = opted_in("eligible");
        let rejected = [
            (vec![Record::QueuedSend(no_id)], "QueuedSend.send_id"),
            (vec![Record::QueuedSend(empty_id)], "QueuedSend.send_id"),
            (
                vec![Record::QueuedSend(send("false", Some(false)))],
                "QueuedSend.wait_for_account",
            ),
            (
                vec![
                    eligible.clone(),
                    wait("eligible", 2, 1, AccountWaitReason::AuthRequired, Some(3)),
                ],
                "AccountWait.next_ms",
            ),
            (vec![timed_wait("absent")], ""),
            (vec![timed_wait("ordinary")], ""),
            (
                vec![eligible.clone(), ended("eligible"), timed_wait("eligible")],
                "",
            ),
            (vec![opted_in("duplicate"), timed_wait("duplicate")], ""),
            (
                vec![
                    eligible.clone(),
                    timed_wait("eligible"),
                    timed_wait("eligible"),
                    ended("eligible"),
                    timed_wait("eligible"),
                ],
                "",
            ),
        ];
        let before = log_bytes(&session).await;
        let before_state = state(&session);
        let before_head = store.read_head(&addr()).await.unwrap();
        for (mut batch, field) in rejected {
            // Either prefix would change durable state if a later refusal came too late.
            batch.splice(..0, [input("not written"), hold(true, 1, None, 100)]);
            let error = session.append(&batch, true).await.unwrap_err();
            match error {
                SessionError::AccountWaitRefused(AccountWaitRefusal::Invalid(error))
                    if !field.is_empty() =>
                {
                    assert_eq!(error.at, field)
                }
                SessionError::AccountWaitRefused(AccountWaitRefusal::IneligibleSubmission)
                    if field.is_empty() => {}
                error => panic!("expected a refusal for {field:?}, got {error:?}"),
            }
            assert_eq!(log_bytes(&session).await, before);
            assert_eq!(store.read_head(&addr()).await.unwrap(), before_head);
            assert_eq!(state(&session), before_state);
            assert!(root.features().is_empty());
            assert!(root.format().is_none());
            assert!(!session.poisoned());
        }

        // An interrupt is inserted ahead of the older plain entry with the same submission id.
        let mut interrupt = send("duplicate", Some(true));
        interrupt.delivery = Some("interrupt".into());
        session
            .append(
                &[
                    Record::QueuedSend(interrupt),
                    timed_wait("duplicate"),
                    timed_wait("duplicate"),
                    opted_in("second"),
                    timed_wait("second"),
                ],
                true,
            )
            .await
            .unwrap();
        assert!(session.operations.queue[0].account_wait.is_some());
        assert!(session.operations.queue[2].account_wait.is_none());
        assert!(session.operations.queue[3].account_wait.is_some());
        session
            .append(&[eligible, timed_wait("eligible")], true)
            .await
            .unwrap();
        session.append(&[ended("eligible")], true).await.unwrap();
        assert!(matches!(
            session.append(&[timed_wait("eligible")], true).await,
            Err(SessionError::AccountWaitRefused(
                AccountWaitRefusal::IneligibleSubmission
            ))
        ));
        let expected = state(&session);
        raw_append(
            &session,
            &[
                timed_wait("ordinary"),
                timed_wait("eligible"),
                timed_wait("absent"),
            ],
        )
        .await;
        drop(session);
        let session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(state(&session), expected);
        session.close().await.unwrap();
    });
}

fn account_wait_carry_checks_and_fences_before_the_intent(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let before = log_bytes(&session).await;
        let before_state = state(&session);
        let head_before = store.read_head(&addr()).await.unwrap();
        let carry = |records| Carry {
            records,
            ..Carry::default()
        };
        let invalid = [opted_in("queued"), ended("queued"), timed_wait("queued")];
        assert!(matches!(
            session.seal_carrying(None, &carry(&invalid), 12).await,
            Err(SessionError::AccountWaitRefused(
                AccountWaitRefusal::IneligibleSubmission
            ))
        ));
        assert!(root.features().is_empty());
        assert_eq!(root.format(), None);

        let records = [opted_in("queued"), timed_wait("queued")];
        let format = root.0.join(FORMAT_FLOOR_FILENAME);
        std::fs::create_dir(&format).unwrap();
        assert!(session
            .seal_carrying(None, &carry(&records), 13)
            .await
            .is_err());
        assert!(session.append(&records, true).await.is_err());
        assert_eq!(
            log_bytes(&session).await,
            before,
            "not even an intent was written"
        );
        assert_eq!(store.read_head(&addr()).await.unwrap(), head_before);
        assert_eq!(state(&session), before_state);
        std::fs::remove_dir(format).unwrap();

        session
            .seal_carrying(None, &carry(&records), 14)
            .await
            .unwrap();
        assert_named(&session, cipher, &[ACCOUNT_WAIT_FEATURE]).await;
        assert_eq!(root.features(), [ACCOUNT_WAIT_FEATURE]);
        assert_eq!(root.format().unwrap(), b"{\"floors\":{\"sessions\":31}}\n");
        assert_eq!(session.operations.queue, folded(&records).queue);
        let expected = state(&session);
        session.close().await.unwrap();
        let session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(state(&session), expected);
        let open = session.open_log_records().await.unwrap();
        assert!(records
            .iter()
            .all(|wanted| open.iter().any(|(_, got)| got == wanted)));
        session.close().await.unwrap();
    });
}

fn account_wait_checkpoint_without_the_floor_loads_and_fences_if_still_needed(cipher: Cipher) {
    block_on(async {
        let key = deployment(cipher);
        for (has_wait, action) in [
            (false, "seal"),
            (true, "seal"),
            (true, "clear"),
            (false, "append wait"),
            (false, "carry wait"),
        ] {
            let source = Root::new();
            let root = Root::new();
            let original = LocalBackend::new(&source.0);
            let mut session = Session::create(&original, addr(), triple(), &key, false)
                .await
                .unwrap();
            session.append(&[opted_in("queued")], true).await.unwrap();
            if has_wait {
                session.append(&[timed_wait("queued")], true).await.unwrap();
            }
            let expected = session.operations.queue.clone();
            session.seal(None, 11).await.unwrap();
            session.close().await.unwrap();

            // Rewrite only the head's declarations: the installed checkpoint still has opt-in.
            let (bytes, version) = original.read_head(&addr()).await.unwrap().unwrap();
            let (mut head, data_key) = crate::head::open(&bytes, &key).unwrap();
            head.features.clear();
            original
                .write_head(
                    &addr(),
                    &crate::head::seal(&head, &data_key),
                    Some(version),
                    version + 1,
                )
                .await
                .unwrap();
            let store = LocalBackend::for_state_root(&source.0, &root.0);
            let mut session = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_named(&session, cipher, &[]).await;
            assert!(root.features().is_empty());
            assert_eq!(session.operations.queue, expected);
            assert_eq!(session.operations.queue[0].account_wait.is_some(), has_wait);
            assert!(session
                .features_after_move()
                .iter()
                .any(|name| name == ACCOUNT_WAIT_FEATURE));

            let wait = timed_wait("queued");
            match action {
                "clear" => {
                    session.append(&[ended("queued")], true).await.unwrap();
                    assert!(session.operations.queue.is_empty());
                    assert!(!session
                        .features_after_move()
                        .iter()
                        .any(|name| name == ACCOUNT_WAIT_FEATURE));
                    session.seal(None, 12).await.unwrap();
                }
                "seal" => {
                    let format = root.0.join(FORMAT_FLOOR_FILENAME);
                    std::fs::create_dir(&format).unwrap();
                    let log = session.open_log().0;
                    assert!(session.seal(None, 12).await.is_err());
                    assert_eq!(session.open_log().0, log, "no new checkpoint was installed");
                    assert_named(&session, cipher, &[]).await;
                    std::fs::remove_dir(format).unwrap();
                    session.seal(None, 13).await.unwrap();
                }
                "append wait" => {
                    session.append(&[wait], true).await.unwrap();
                }
                "carry wait" => {
                    session
                        .seal_carrying(
                            None,
                            &Carry {
                                records: &[wait],
                                ..Carry::default()
                            },
                            12,
                        )
                        .await
                        .unwrap();
                }
                _ => unreachable!(),
            }
            let names: &[&str] = if action == "clear" {
                &[]
            } else {
                &[ACCOUNT_WAIT_FEATURE]
            };
            assert_named(&session, cipher, names).await;
            assert_eq!(root.features(), names);
            session.close().await.unwrap();
        }
    });
}

fn account_wait_interrupted_append_keeps_only_complete_batches(cipher: Cipher) {
    block_on(async {
        let store = MemoryBackend::default();
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let stable = [opted_in("stable"), timed_wait("stable")];
        session.append(&stable, true).await.unwrap();
        let expected = state(&session);
        let (log, end) = session.open_log();
        let interrupted = [
            ended("stable"),
            opted_in("interrupted"),
            timed_wait("interrupted"),
            input("not synced"),
        ];
        session.append(&interrupted, false).await.unwrap();
        let mut bytes = log_bytes(&session).await;
        drop(session);
        bytes.pop().unwrap();
        assert!(bytes.len() as u64 > end);
        store.set_log(&addr(), &log, bytes);

        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(state(&session), expected);
        let records = session.open_log_records().await.unwrap();
        assert!(stable
            .iter()
            .all(|want| records.iter().any(|(_, got)| got == want)));
        assert!(interrupted
            .iter()
            .all(|want| records.iter().all(|(_, got)| got != want)));
        assert_named(&session, cipher, &[ACCOUNT_WAIT_FEATURE]).await;
        session.append(&[ended("stable")], true).await.unwrap();
        session.close().await.unwrap();
    });
}

#[test]
fn account_wait_updates_preserve_the_right_clock_and_remain_bounded() {
    use AccountWaitParty::{PersonSignIn, Runner};
    use AccountWaitReason::{
        AccountFree, AccountLimit, AuthRequired, ConcurrencyFull, RoutingHold,
    };

    let mut ops = folded(&[opted_in("queued")]);
    let update = |ops: &mut Operations, since, cause, reason, next_ms| {
        ops.apply(&wait("queued", since, cause, reason, next_ms))
            .unwrap();
        let kept = ops.queue[0].account_wait.as_deref().unwrap();
        (
            kept.since_ms,
            kept.cause_since_ms,
            kept.reason,
            kept.next_ms,
            kept.reason.party(),
        )
    };
    for (since, cause, reason, next_ms, expected_cause, party) in [
        (100, 90, AccountLimit, Some(99), 90, Runner),
        (100, 90, AccountLimit, Some(99), 90, Runner),
        (110, 108, AccountLimit, Some(119), 90, Runner),
        (120, 115, AccountLimit, None, 90, Runner),
        (130, 125, AuthRequired, None, 125, PersonSignIn),
        (140, 80, AccountLimit, Some(75), 80, Runner),
        (150, 145, AccountFree, None, 145, Runner),
        (160, 155, ConcurrencyFull, Some(165), 155, Runner),
        (170, 170, RoutingHold, Some(179), 170, Runner),
    ] {
        assert_eq!(
            update(&mut ops, since, cause, reason, next_ms),
            (100, expected_cause, reason, next_ms, party)
        );
        assert_eq!(ops.queue[0].wait_for_account, Some(true));
        let encoded = ops.encode();
        ops = Operations::decode(&encoded).unwrap();
        assert_eq!(ops.encode(), encoded);
    }

    let entry_size = ops.queue[0].encode().len();
    let checkpoint_size = ops.encode().len();
    for n in 0..2048 {
        let next = Some(170 + n % 32);
        assert_eq!(
            update(&mut ops, n, n, RoutingHold, next),
            (100, 170, RoutingHold, next, Runner)
        );
    }
    assert_eq!(ops.queue.len(), 1);
    assert_eq!(ops.queue[0].encode().len(), entry_size);
    assert_eq!(ops.encode().len(), checkpoint_size);
}

#[test]
fn account_wait_stays_with_its_queue_entry_until_the_send_leaves() {
    let start = || {
        let Record::RunStart(mut start) = run_start("r") else {
            unreachable!()
        };
        start.submission_id = Some("b".into());
        Record::RunStart(start)
    };
    let delivery = Record::Delivery(Delivery {
        submission_id: "b".into(),
        run_id: "r".into(),
        mode: "steer".into(),
        input: vec![],
        tool_call_id: None,
        appended_text: None,
        written_at_ms: None,
        tags_v1: None,
        input_listed: None,
        message: None,
    });
    let retract = Record::Retraction(Retraction {
        submission_id: "b".into(),
        failure: None,
        ended: None,
    });
    let mut ops = folded(&[
        opted_in("a"),
        opted_in("b"),
        queued("c"),
        timed_wait("a"),
        wait("b", 28, 27, AccountWaitReason::AuthRequired, None),
    ]);
    assert_eq!(
        ops.queue
            .iter()
            .map(|p| p.submission_id.as_str())
            .collect::<Vec<_>>(),
        ["a", "b", "c"]
    );
    assert!(ops.queue[2].account_wait.is_none());
    let b_wait = ops.queue[1].account_wait.clone();
    assert_eq!(
        b_wait.as_ref().unwrap().reason,
        AccountWaitReason::AuthRequired
    );
    assert_eq!(
        ops.queue[0].account_wait.as_ref().unwrap().reason,
        AccountWaitReason::AccountLimit
    );
    ops.apply(&Record::SendPromoted(SendPromoted {
        request_id: "ask".into(),
        caller: "reserved:chat".into(),
        send_id: "send-b".into(),
        submission_id: Some("b".into()),
        outcome: PromoteOutcome::Promoted,
        reason: None,
        run_id: Some("r".into()),
        at_ms: 30,
    }))
    .unwrap();
    assert!(ops.queue[1].joins_run("r"));
    assert_eq!(ops.queue[1].account_wait, b_wait);
    assert_eq!(ops.queue[1].wait_for_account, Some(true));

    let survivors = [ops.queue[0].clone(), ops.queue[2].clone()];
    for removes in [start(), delivery, retract, ended("b")] {
        let mut ops = ops.clone();
        ops.apply(&removes).unwrap();
        ops.apply(&timed_wait("b")).unwrap();
        assert_eq!(ops.queue, survivors);
    }

    let repeated = folded(&[queued("same"), opted_in("same"), timed_wait("same")]);
    assert!(repeated.queue.iter().all(|p| p.account_wait.is_none()));
}

fn account_wait_and_opt_in_survive_seal_reload_and_move(cipher: Cipher) {
    use crate::session::moves::Export;

    block_on(async {
        let source = Root::new();
        let staging = Root::new();
        let destination = Root::new();
        let key = deployment(cipher);
        let from = LocalBackend::new(&source.0);
        let mut session = Session::create(&from, addr(), triple(), &key, false)
            .await
            .unwrap();
        let mut send = send("queued", Some(true));
        let receipt: broca_protocol::json::Json =
            serde_json::json!({"request_identity_digest": "unchanged"}).into();
        send.receipt = Some(receipt.clone());
        let mut legacy = send.clone();
        legacy.wait_for_account = None;
        assert_eq!(legacy.receipt, send.receipt);
        let mut legacy_entry = fold_entry(Record::QueuedSend(legacy));
        let entry = fold_entry(Record::QueuedSend(send.clone()));
        assert_eq!(entry.request_identity_digest.as_deref(), Some("unchanged"));
        assert!(entry.account_wait.is_none());
        legacy_entry.wait_for_account = Some(true);
        assert_eq!(entry, legacy_entry);
        let vault = |first_refused_ms| {
            Record::SendWaiting(SendWaiting {
                submission_id: "queued".into(),
                reason: SendWaitReason::CredentialVaultUnavailable,
                first_refused_ms,
                waiting: true,
                at_ms: first_refused_ms,
            })
        };
        let hint: broca_protocol::json::Json = serde_json::json!({
            "accounts":2, "resets_at_ms":2200, "limit_window":"monthly"
        })
        .into();
        let mut limited = timed_wait("queued");
        let Record::AccountWait(wait) = &mut limited else {
            unreachable!()
        };
        wait.pool_reset = Some(hint.clone());
        session
            .append(
                &[
                    Record::QueuedSend(send),
                    opted_in("no-wait"),
                    vault(5),
                    limited,
                ],
                true,
            )
            .await
            .unwrap();
        let expected_wait = session.operations.queue[0].account_wait.clone();
        assert_eq!(
            expected_wait.as_deref(),
            Some(&AccountWaitState {
                since_ms: 1000,
                cause_since_ms: 900,
                reason: AccountWaitReason::AccountLimit,
                next_ms: Some(800),
                pool_reset: Some(hint),
            })
        );
        for hold in [hold(true, 1, None, 10), hold(false, 2, None, 11)] {
            session.append(&[hold, vault(30)], true).await.unwrap();
            assert_eq!(session.operations.queue[0].vault_wait(), Some(5));
            assert_eq!(session.operations.queue[0].first_refused_ms, Some(5));
            assert_eq!(session.operations.queue[0].account_wait, expected_wait);
        }
        assert_eq!(session.operations.queue[1].wait_for_account, Some(true));
        assert!(session.operations.queue[1].account_wait.is_none());
        let expected = state(&session);
        session.close().await.unwrap();
        let mut session = Session::load(&from, addr(), &triple(), &key).await.unwrap();
        assert_eq!(state(&session), expected);
        assert!(session.open_log_records().await.unwrap().iter().any(|(_, r)| {
            matches!(r, Record::QueuedSend(s) if s.submission_id == "queued" && s.receipt.as_ref() == Some(&receipt))
        }));
        session.seal(None, 40).await.unwrap();
        session.close().await.unwrap();
        let session = Session::load(&from, addr(), &triple(), &key).await.unwrap();
        assert_eq!(state(&session), expected);
        session.close().await.unwrap();

        let (_, version) = from.read_head(&addr()).await.unwrap().unwrap();
        let export = Export::pinned(&from, &addr(), version, "durable", &key)
            .await
            .unwrap();
        let export = Export::decode(&export.encode(), &addr(), &key).unwrap();
        export.stage(&staging.0, &addr(), &key).await.unwrap();
        export
            .activate(&staging.0, &destination.0, &addr(), &key, &destination.0)
            .unwrap();
        let store = LocalBackend::new(&destination.0);
        let dest = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(dest.head().names(ACCOUNT_WAIT_FEATURE));
        assert!(destination
            .features()
            .iter()
            .any(|feature| feature == ACCOUNT_WAIT_FEATURE));
        assert_eq!(state(&dest), expected);
        assert_eq!(dest.operations.queue[0].account_wait, expected_wait);
        dest.close().await.unwrap();
    });
}
