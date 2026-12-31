use super::*;
use crate::head;
use crate::session::{moves::Export, restore};
use broca_records::floor::KNOWN_FEATURES;
use std::io::{Read as _, Seek as _, Write as _};

cipher_tests!(
    step_spend_question_transfer_requires_a_marked_pin_and_a_capable_receiver,
    step_spend_question_seal_detects_segment_and_checkpoint_independently,
    step_spend_question_restore_fences_only_retained_evidence,
    step_spend_question_debris_refuses_a_surviving_contradiction,
    step_spend_question_mixed_media_batch_never_writes_its_object,
    step_spend_question_readable_bad_checkpoint_is_not_rebuilt,
);

fn step_spend_question_transfer_requires_a_marked_pin_and_a_capable_receiver(cipher: Cipher) {
    block_on(async {
        let source = Root::new();
        let staging = Root::new();
        let receiver_root = Root::new();
        let store = LocalBackend::new(&source.0);
        let key = deployment(cipher);
        let mut session = eligible_session(&store, cipher).await;
        session.append(&[pause()], true).await.unwrap();
        let stale_pin = session.head_version();
        let lookup = question(Lookup);
        let at = session
            .append(std::slice::from_ref(&lookup), true)
            .await
            .unwrap();
        let marked_pin = session.head_version();
        drop(session);

        assert!(
            matches!(Export::pinned(&store, &addr(), stale_pin, "durable", &key).await,
            Err(crate::session::moves::Error::Invalid(reason)) if reason.contains("pinned head lacks format protection"))
        );
        let export = Export::pinned(&store, &addr(), marked_pin, "durable", &key)
            .await
            .unwrap();
        export.stage(&staging.0, &addr(), &key).await.unwrap();
        let class = receiver_root.0.join("session-store-durable");
        let older: Vec<_> = KNOWN_FEATURES
            .iter()
            .copied()
            .filter(|name| *name != STEP_SPEND_QUESTION_FEATURE)
            .collect();
        assert!(
            matches!(export.activate_with_features(&staging.0, &class, &addr(), &key, &receiver_root.0, &older),
            Err(crate::session::moves::Error::Invalid(reason)) if reason.contains(STEP_SPEND_QUESTION_FEATURE))
        );
        assert!(!class.exists());
        assert!(receiver_root.features().is_empty());

        export
            .activate_with_features(
                &staging.0,
                &class,
                &addr(),
                &key,
                &receiver_root.0,
                KNOWN_FEATURES,
            )
            .unwrap();
        let receiver = LocalBackend::for_state_root(&class, &receiver_root.0);
        let opened = Session::view(&receiver, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(receiver.has_feature(STEP_SPEND_QUESTION_FEATURE).unwrap());
        assert_eq!(
            opened.ledger_record(at).await.unwrap(),
            Some(lookup.clone())
        );
        assert_eq!(saved(&opened.operations), Some(body(&lookup)));
    });
}

#[derive(Clone, Copy)]
enum Evidence {
    Absent,
    Segment,
    Checkpoint,
}

async fn sealed<'a>(
    store: &'a LocalBackend,
    cipher: Cipher,
    evidence: Evidence,
) -> LocalSession<'a> {
    let mut session = eligible_session(store, cipher).await;
    match evidence {
        Evidence::Absent => {}
        Evidence::Segment => {
            // Put a discharged question only in the segment drawn from this actual ended run.
            // Write the fixture without publishing the format at append, so only the segment
            // scan can discover it at seal.
            let batch = [question(Extension), ended(RUN)];
            raw_append(&session, &batch).await;
            drop(session);
            session = Session::load(store, addr(), &triple(), &deployment(cipher))
                .await
                .unwrap();
            assert!(saved(&session.operations).is_none());
            session
                .append(&[start("replacement-run")], true)
                .await
                .unwrap();
        }
        Evidence::Checkpoint => {
            // Supply a validated fold without a source record in the segment, to isolate what
            // the checkpoint publication detects from what the segment scan detects.
            session.operations.apply(&question(Extension)).unwrap();
        }
    }
    assert!(!session.head().names(STEP_SPEND_QUESTION_FEATURE));
    session.seal(None, 52).await.unwrap();
    session
}

fn step_spend_question_seal_detects_segment_and_checkpoint_independently(cipher: Cipher) {
    block_on(async {
        for evidence in [Evidence::Absent, Evidence::Segment, Evidence::Checkpoint] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let session = sealed(&store, cipher, evidence).await;
            let expected = !matches!(evidence, Evidence::Absent);
            assert_eq!(
                store.has_feature(STEP_SPEND_QUESTION_FEATURE).unwrap(),
                expected
            );
            assert_eq!(session.head().names(STEP_SPEND_QUESTION_FEATURE), expected);
            let session = reopen(session, &store, cipher).await;
            assert_eq!(
                saved(&session.operations).is_some(),
                matches!(evidence, Evidence::Checkpoint)
            );
        }
    });
}

fn step_spend_question_restore_fences_only_retained_evidence(cipher: Cipher) {
    block_on(async {
        let key = deployment(cipher);
        for cut in [false, true] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let mut session = eligible_session(&store, cipher).await;
            let (before, before_version) = store.read_stored_head(&addr()).unwrap().unwrap();
            let first = session.next_seq();
            let placement = question(Placement);
            if cut {
                let missing = Record::SetupStub(crate::record::SetupStub {
                    parts: vec![crate::record::PartRef {
                        kind: crate::record::PartKind::SystemText,
                        digest: crate::codec::Digest([0x42; 32]),
                    }],
                    model: crate::synthetic::model(),
                    tool_names: vec![],
                    render_key: None,
                });
                raw_append(&session, &[placement.clone(), missing]).await;
            } else {
                session
                    .append(std::slice::from_ref(&placement), true)
                    .await
                    .unwrap();
            }
            drop(session);
            if !cut {
                let (_, marked) = store.read_stored_head(&addr()).unwrap().unwrap();
                assert!(marked > before_version);
                // Simulate a backup with the older head and the later log bytes.
                store
                    .write_head(&addr(), &before, Some(marked), marked + 1)
                    .await
                    .unwrap();
            }
            let backup_floor = Root::new();
            let store = LocalBackend::for_state_root(&root.0, &backup_floor.0);
            let restored = restore::restore(&store, &addr(), &key, 200).await.unwrap();
            assert!(
                matches!(restored, restore::Restored::Repaired { written: Some(_), cut: ref log_cut, .. }
                if log_cut.is_some() == cut),
                "{restored:?}"
            );
            assert_eq!(
                store.has_feature(STEP_SPEND_QUESTION_FEATURE).unwrap(),
                !cut
            );
            let opened = Session::view(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_eq!(opened.head().names(STEP_SPEND_QUESTION_FEATURE), !cut);
            assert_eq!(saved(&opened.operations), (!cut).then(|| body(&placement)));
            assert_eq!(opened.ledger_record(first).await.unwrap().is_some(), !cut);
        }

        for evidence in [Evidence::Segment, Evidence::Checkpoint] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            drop(sealed(&store, cipher, evidence).await);
            let (bytes, marked) = store.read_stored_head(&addr()).unwrap().unwrap();
            let (mut stripped, data_key) = head::open(&bytes, &key).unwrap();
            stripped
                .features
                .retain(|name| name != STEP_SPEND_QUESTION_FEATURE);
            store
                .write_head(
                    &addr(),
                    &head::seal(&stripped, &data_key),
                    Some(marked),
                    marked + 1,
                )
                .await
                .unwrap();
            let backup_floor = Root::new();
            let store = LocalBackend::for_state_root(&root.0, &backup_floor.0);
            assert!(matches!(
                restore::restore(&store, &addr(), &key, 201).await.unwrap(),
                restore::Restored::Repaired {
                    written: Some(_),
                    cut: None,
                    ..
                }
            ));
            let opened = Session::view(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert!(store.has_feature(STEP_SPEND_QUESTION_FEATURE).unwrap());
            assert!(opened.head().names(STEP_SPEND_QUESTION_FEATURE));
            assert_eq!(
                saved(&opened.operations).is_some(),
                matches!(evidence, Evidence::Checkpoint)
            );
        }
    });
}

fn flip_log_byte(root: &Root, log: crate::codec::Id128, at: u64) {
    let path = root
        .0
        .join("logs")
        .join(addr().0)
        .join(crate::codec::hex(&log.0));
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let position = std::io::SeekFrom::Start(at);
    file.seek(position).unwrap();
    let mut byte = [0];
    file.read_exact(&mut byte).unwrap();
    byte[0] ^= 0x40;
    file.seek(position).unwrap();
    file.write_all(&byte).unwrap();
    file.sync_all().unwrap();
}

fn step_spend_question_debris_refuses_a_surviving_contradiction(cipher: Cipher) {
    block_on(async {
        for scenario in ["missing start", "wrong closer", "matching closer"] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let key = deployment(cipher);
            let (mut session, broken, closer) = if scenario == "missing start" {
                let mut session = Session::create(&store, addr(), triple(), &key, false)
                    .await
                    .unwrap();
                session.append(&[start(RUN)], true).await.unwrap();
                (session, started(RUN, 1), question(Extension))
            } else {
                let mut session = eligible_session(&store, cipher).await;
                session.append(&[question(Extension)], true).await.unwrap();
                session.seal(None, 52).await.unwrap();
                // A missing unrelated event before a matching closer is not a contradiction.
                let run_id = if scenario == "matching closer" {
                    RUN
                } else {
                    "different-run"
                };
                (session, event("unrelated lost record"), ended(run_id))
            };
            let (log, at) = session.open_log();
            session.append(&[broken], false).await.unwrap();
            raw_append(&session, &[closer]).await;
            drop(session);
            flip_log_byte(&root, log, at + 60);
            let before = store.read_stored_head(&addr()).unwrap().unwrap();
            let result = Session::recover(&store, addr(), &triple(), &key, 200).await;
            if scenario == "matching closer" {
                assert!(
                    matches!(result, Ok(crate::session::Recovery::Recovered(_))),
                    "{result:?}"
                );
                let opened = Session::view(&store, addr(), &triple(), &key)
                    .await
                    .unwrap();
                assert!(saved(&opened.operations).is_none());
            } else {
                let error = result.unwrap_err();
                assert!(
                    matches!(error, SessionError::StepSpendQuestionFold(_)),
                    "{scenario}: {error:?}"
                );
                assert!(!format!("{error:?}").contains(SENTINEL));
                assert_eq!(store.read_stored_head(&addr()).unwrap().unwrap(), before);
            }
        }
    });
}

fn step_spend_question_mixed_media_batch_never_writes_its_object(cipher: Cipher) {
    use broca_protocol::content::{ContentBlock, Message, Role};
    use sha2::{Digest as _, Sha256};

    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let mut session = eligible_session(&store, cipher).await;
        let Record::QueuedSend(mut send) = super::super::restore_boundary::queued("media-fixture")
        else {
            unreachable!()
        };
        let bytes = b"synthetic-image".to_vec();
        let image = serde_json::from_value(json!({
            "kind": "image", "mime": "image/png", "byte_size": bytes.len(),
            "sha256": crate::codec::hex(&Sha256::digest(&bytes)), "width": 1, "height": 1,
        }))
        .unwrap();
        send.input = vec![Message::new(Role::User, vec![ContentBlock::Media(image)])];
        let batch = [Record::QueuedSend(send), question(Lookup)];
        let media = crate::session::NewInputMedia {
            record: 0,
            message: 0,
            block: 0,
            part: None,
            bytes,
        };
        let before = snapshot(&session, &root).await;
        let log = crate::codec::hex(&session.open_log().0 .0);
        let objects = root.0.join("objects").join(addr().0).join(log);
        assert!(!objects.exists());
        assert_refusal(
            session
                .append_input_media(&batch, vec![media.clone()], true)
                .await
                .unwrap_err(),
        );
        assert!(!objects.exists());
        assert_eq!(snapshot(&session, &root).await, before);
        assert!(!session.poisoned());
        let (_, appended) = session
            .append_input_media(&batch[..1], vec![media], true)
            .await
            .unwrap();
        assert_eq!(crate::session::media::stored_media(&appended[0]).len(), 1);
        assert!(objects.exists());
    });
}

fn step_spend_question_readable_bad_checkpoint_is_not_rebuilt(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = eligible_session(&store, cipher).await;
        session.append(&[question(Placement)], true).await.unwrap();
        // The frame will authenticate, but its local state cannot explain this question.
        session
            .operations
            .run
            .as_mut()
            .unwrap()
            .provider_call_started = false;
        session.seal(None, 52).await.unwrap();
        drop(session);
        let before = store.read_stored_head(&addr()).unwrap().unwrap();
        let error = Session::view(&store, addr(), &triple(), &key)
            .await
            .err()
            .expect("bad checkpoint");
        assert!(
            matches!(
                error,
                SessionError::Checkpoint(_)
                    | SessionError::Log(crate::log::LogError::Checkpoint(_))
            ),
            "{error:?}"
        );
        assert!(!format!("{error:?}").contains(SENTINEL));
        let error = Session::recover(&store, addr(), &triple(), &key, 200)
            .await
            .unwrap_err();
        assert!(
            matches!(
                error,
                SessionError::Checkpoint(_)
                    | SessionError::Log(crate::log::LogError::Checkpoint(_))
            ),
            "{error:?}"
        );
        assert!(!format!("{error:?}").contains(SENTINEL));
        assert_eq!(store.read_stored_head(&addr()).unwrap().unwrap(), before);
    });
}
