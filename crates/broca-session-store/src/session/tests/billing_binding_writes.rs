use super::billing_binding::{assert_binding, binding, named_link};
use super::restore_boundary::{log_bytes, run_end, run_start};
use super::session_hold::{assert_named, hold, raw_append, Root};
use super::{addr, block_on, deployment, event, input, state, triple};
use crate::backend::{BackendError, LocalBackend, MemoryBackend, SessionBackend};
use crate::keys::Cipher;
use crate::record::{BillingBinding, Record};
use crate::segment::{ledger_body_fits, MAX_BLOCK};
use crate::session::{Appended, Carry, Cold, Session, SessionError};
use broca_records::floor::{BILLING_BINDING_FEATURE, FEATURE_FLOOR_FILENAME, SESSION_HOLD_FEATURE};

cipher_tests!(
    billing_binding_append_refusals_are_side_effect_free,
    billing_binding_carry_refusals_are_side_effect_free,
    billing_binding_states_use_actual_run_order,
    billing_binding_checked_records_use_actual_run_order,
    billing_binding_carry_publishes_before_the_seal_intent,
    billing_binding_checkpoint_publishes_on_an_unmarked_head,
    billing_binding_lock_survives_run_seal_cut_and_cold,
    billing_binding_interrupted_append_keeps_prior_state,
);

async fn assert_marked(session: &Session<&LocalBackend>, root: &Root, cipher: Cipher) {
    assert_eq!(root.features(), [BILLING_BINDING_FEATURE]);
    assert_eq!(root.format().unwrap(), b"{\"floors\":{\"sessions\":38}}\n");
    assert_named(session, cipher, &[BILLING_BINDING_FEATURE]).await;
}

async fn write_batch(
    session: &mut Session<&LocalBackend>,
    carry: bool,
    records: &[Record],
) -> Result<(), SessionError> {
    if carry {
        session
            .seal_carrying(
                None,
                &Carry {
                    records,
                    ..Carry::default()
                },
                10,
            )
            .await
            .map(|_| ())
    } else {
        session.append(records, true).await.map(|_| ())
    }
}

async fn assert_refused(
    session: &mut Session<&LocalBackend>,
    root: &Root,
    carry: bool,
    records: &[Record],
    expected: &str,
) {
    let head = session.backend.read_head(&addr()).await.unwrap();
    let log = log_bytes(session).await;
    let position = (session.open_log(), session.next_seq());
    let live = state(session);
    let floor_bytes = || {
        (
            std::fs::read(root.0.join(FEATURE_FLOOR_FILENAME)).ok(),
            root.format(),
        )
    };
    let floor = floor_bytes();
    let error = write_batch(session, carry, records).await.unwrap_err();
    assert!(
        matches!(error, SessionError::BillingBindingRefused(reason) if reason == expected),
        "{error:?}"
    );
    assert!(!session.poisoned());
    assert_eq!(session.backend.read_head(&addr()).await.unwrap(), head);
    assert_eq!(log_bytes(session).await, log);
    assert_eq!((session.open_log(), session.next_seq()), position);
    assert_eq!(state(session), live);
    assert_eq!(floor_bytes(), floor);
}

fn billing_binding_append_refusals_are_side_effect_free(cipher: Cipher) {
    refusals_are_side_effect_free(cipher, false);
}

fn billing_binding_carry_refusals_are_side_effect_free(cipher: Cipher) {
    refusals_are_side_effect_free(cipher, true);
}

fn refusals_are_side_effect_free(cipher: Cipher, carry: bool) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let raises_feature = hold(true, 1, None, 2);
        for (mut rejected, reason) in [
            (
                vec![binding(true, Some(" \t"), None, false)],
                "invalid billing binding members",
            ),
            (
                vec![binding(false, None, None, true)],
                "a first lock must be unnamed and unlinked on a previously used session",
            ),
            (
                vec![named_link(false), named_link(true), named_link(true)],
                "the billing binding is permanently locked",
            ),
        ] {
            rejected.insert(0, raises_feature.clone());
            assert_refused(&mut session, &root, carry, &rejected, reason).await;
        }

        // Fill a single-record segment group exactly: four length bytes and a one-byte field
        // tag above the identifier, then the 16 bytes the segment counts for each record.
        let len = MAX_BLOCK - (64 << 10) - 16 - 5;
        let huge = |changed| {
            Record::BillingBinding(BillingBinding::new_unchecked(
                false,
                Some("x".repeat(len)),
                None,
                changed,
            ))
        };
        assert!(!ledger_body_fits(huge(true).encode_body().len()));
        let first = huge(false);
        assert!(ledger_body_fits(first.encode_body().len()));
        assert_refused(
            &mut session,
            &root,
            carry,
            &[raises_feature.clone(), first],
            "the billing binding body is too large to lock",
        )
        .await;
        assert!(root.features().is_empty());
        assert!(root.format().is_none());

        let first = named_link(false);
        session
            .append(&[raises_feature, first.clone()], true)
            .await
            .unwrap();
        assert!(root.features().contains(&SESSION_HOLD_FEATURE.to_owned()));
        assert!(root
            .features()
            .contains(&BILLING_BINDING_FEATURE.to_owned()));
        assert_binding(&session.operations.owner, &first);
        session.close().await.unwrap();
    });
}

fn billing_binding_states_use_actual_run_order(cipher: Cipher) {
    block_on(async {
        let key = deployment(cipher);
        for (used, first) in [
            (false, named_link(false)),
            (false, binding(true, None, None, false)),
            (false, binding(true, None, Some(" project only "), false)),
            (false, binding(true, Some(" agent only "), None, false)),
            (true, binding(false, Some(" ordinary "), None, false)),
            (true, binding(false, None, None, true)),
        ] {
            let store = MemoryBackend::default();
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            assert!(session.operations.owner.billing_binding().is_none());
            if used {
                let start = run_start("legacy");
                assert!(matches!(
                    session
                        .append(&[start.clone(), named_link(false)], true)
                        .await,
                    Err(SessionError::BillingBindingRefused(
                        "a previously used session cannot take a first linked billing binding"
                    ))
                ));
                assert_eq!(session.operations.owner.episodes, 0);
                session.append(&[start], true).await.unwrap();
                assert_eq!(session.operations.owner.episodes, 1);
                assert!(session.operations.owner.billing_binding().is_none());
                assert!(matches!(
                    session.append(&[named_link(false)], true).await,
                    Err(SessionError::BillingBindingRefused(
                        "a previously used session cannot take a first linked billing binding"
                    ))
                ));
            }
            session
                .append(std::slice::from_ref(&first), true)
                .await
                .unwrap();
            assert_binding(&session.operations.owner, &first);
            session.close().await.unwrap();
            let reopened = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_binding(&reopened.operations.owner, &first);
            assert_named(&reopened, cipher, &[BILLING_BINDING_FEATURE]).await;
            reopened.close().await.unwrap();
        }

        let store = MemoryBackend::default();
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let lock = binding(false, None, None, true);
        session
            .append(&[run_start("legacy"), lock.clone()], true)
            .await
            .unwrap();
        assert_binding(&session.operations.owner, &lock);
        assert!(matches!(
            session.append(&[lock], true).await,
            Err(SessionError::BillingBindingRefused(
                "the billing binding is permanently locked"
            ))
        ));
        session.close().await.unwrap();
    });
}

fn billing_binding_checked_records_use_actual_run_order(cipher: Cipher) {
    block_on(async {
        for used in [false, true] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let key = deployment(cipher);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            let linked =
                Record::BillingBinding(BillingBinding::initial(true, None, None, 0).unwrap());
            let lock = Record::BillingBinding(BillingBinding::legacy_lock(1).unwrap());
            assert_refused(
                &mut session,
                &root,
                false,
                std::slice::from_ref(&lock),
                "a first lock must be unnamed and unlinked on a previously used session",
            )
            .await;
            let first = if used {
                session.append(&[run_start("legacy")], true).await.unwrap();
                assert_refused(
                    &mut session,
                    &root,
                    false,
                    std::slice::from_ref(&linked),
                    "a previously used session cannot take a first linked billing binding",
                )
                .await;
                lock
            } else {
                linked
            };
            assert!(root.features().is_empty());
            session
                .append(std::slice::from_ref(&first), true)
                .await
                .unwrap();
            assert_marked(&session, &root, cipher).await;
            assert_binding(&session.operations.owner, &first);
            session.close().await.unwrap();
        }
    });
}

fn billing_binding_carry_publishes_before_the_seal_intent(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        assert!(root.features().is_empty());
        assert_named(&session, cipher, &[]).await;
        let old_log = session.open_log().0;
        let path = root.0.clone();
        let (seen, reached) = std::sync::mpsc::channel();
        session.observe_appends(Box::new(move |appended| {
            if let Appended::Records {
                records: [Record::ChangeIntent(_)],
                durable: true,
                ..
            } = appended
            {
                let (stored, _) = LocalBackend::new(&path)
                    .read_stored_head(&addr())
                    .unwrap()
                    .unwrap();
                let (head, _) = crate::head::open(&stored, &deployment(cipher)).unwrap();
                assert!(head.names(BILLING_BINDING_FEATURE));
                assert_eq!(head.open_log.unwrap().change, old_log);
                assert!(
                    broca_records::floor::read_floor(&path.join(FEATURE_FLOOR_FILENAME))
                        .unwrap()
                        .contains(BILLING_BINDING_FEATURE)
                );
                seen.send(()).unwrap();
            }
        }));
        let first = named_link(false);
        write_batch(&mut session, true, std::slice::from_ref(&first))
            .await
            .unwrap();
        reached
            .try_recv()
            .expect("observed the seal intent before the new log");
        assert_ne!(session.open_log().0, old_log);
        assert_marked(&session, &root, cipher).await;
        session.close().await.unwrap();
        let reopened = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_binding(&reopened.operations.owner, &first);
        assert_marked(&reopened, &root, cipher).await;
        reopened.close().await.unwrap();
    });
}

fn billing_binding_checkpoint_publishes_on_an_unmarked_head(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let latch = named_link(true);
        // Write the records without publishing the billing-binding feature so only the
        // checkpoint can publish it.
        raw_append(&session, &[named_link(false), latch.clone()]).await;
        drop(session);

        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_binding(&session.operations.owner, &latch);
        assert_named(&session, cipher, &[]).await;
        assert!(root.features().is_empty());
        #[cfg(feature = "fs-override")]
        {
            // With no transcript or media to write, the first object is the ledger segment
            // that would hold the checkpoint. Stop before that object reaches storage.
            let old_log = session.open_log().0;
            crate::backend::fill_disk_for_next_object_for_test();
            let error = session.seal(None, 11).await.unwrap_err();
            assert!(
                matches!(error, SessionError::Backend(BackendError::Io(error)) if error.kind() == std::io::ErrorKind::StorageFull)
            );
            assert_eq!(session.open_log().0, old_log);
            assert_marked(&session, &root, cipher).await;
        }
        session.seal(None, 12).await.unwrap();
        let (open, _, checkpoint) = session.read_open_log().await.unwrap();
        assert!(!open
            .iter()
            .any(|(_, record)| matches!(record, Record::BillingBinding(_))));
        assert_binding(&checkpoint.operational.owner, &latch);
        assert_marked(&session, &root, cipher).await;
        session.close().await.unwrap();
    });
}

fn billing_binding_lock_survives_run_seal_cut_and_cold(cipher: Cipher) {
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
                    named_link(false),
                    run_start("r"),
                    input("first"),
                    run_end("r"),
                ],
                true,
            )
            .await
            .unwrap();
        let latch = named_link(true);
        session
            .append(std::slice::from_ref(&latch), true)
            .await
            .unwrap();
        assert_binding(&session.operations.owner, &latch);
        assert_marked(&session, &root, cipher).await;
        session.seal(None, 1_100).await.unwrap();
        assert_binding(&session.operations.owner, &latch);
        assert_marked(&session, &root, cipher).await;

        let Record::Input(mut second) = input("second") else {
            unreachable!()
        };
        second.run_id = "later".into();
        second.written_at_ms = Some(1_200);
        let start = session
            .append(
                &[run_start("later"), Record::Input(second), run_end("later")],
                true,
            )
            .await
            .unwrap();
        assert_eq!(session.operations.owner.episodes, 2);
        assert_binding(&session.operations.owner, &latch);
        assert_marked(&session, &root, cipher).await;
        let cut = session.seal(Some(start + 1), 1_300).await.unwrap();
        assert_eq!(cut.transcript_records, 1);
        assert_binding(&session.operations.owner, &latch);
        assert_marked(&session, &root, cipher).await;
        assert!(matches!(
            session.cold(1_500, 100, &Carry::default()).await.unwrap(),
            Cold::Applied { .. }
        ));
        assert_binding(&session.operations.owner, &latch);
        assert_marked(&session, &root, cipher).await;
        session.close().await.unwrap();
        let reopened = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_binding(&reopened.operations.owner, &latch);
        assert_marked(&reopened, &root, cipher).await;
        reopened.close().await.unwrap();
    });
}

fn billing_binding_interrupted_append_keeps_prior_state(cipher: Cipher) {
    block_on(async {
        let store = MemoryBackend::default();
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let first = named_link(false);
        for (record, prior) in [(&first, None), (&named_link(true), Some(&first))] {
            let version = session.head_version();
            let log = log_bytes(&session).await;
            // The first binding publishes a head. A lock on a head that already names the
            // billing-binding feature goes straight to append.
            store.fail_once(usize::from(prior.is_none()));
            assert!(matches!(
                session.append(std::slice::from_ref(record), true).await,
                Err(SessionError::Backend(BackendError::Io(_)))
            ));
            assert!(session.poisoned());
            assert_eq!(log_bytes(&session).await, log);
            assert_named(&session, cipher, &[BILLING_BINDING_FEATURE]).await;
            assert_eq!(session.head_version(), version + u64::from(prior.is_none()));
            drop(session);

            session = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            if let Some(prior) = prior {
                assert_binding(&session.operations.owner, prior);
            } else {
                assert!(session.operations.owner.billing_binding().is_none());
            }
            session
                .append(std::slice::from_ref(record), true)
                .await
                .unwrap();
            assert_binding(&session.operations.owner, record);
        }
        session.append(&[event("after latch")], true).await.unwrap();
        session.close().await.unwrap();
        let reopened = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_binding(&reopened.operations.owner, &named_link(true));
        reopened.close().await.unwrap();
    });
}
