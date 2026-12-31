use super::super::session_hold::raw_append;
use super::{
    addr, assert_named, assert_root_requires_model_choice, block_on, carry, deployment, following,
    refresh, run_end, run_start, triple, Cipher, LocalBackend, ModelMoment, ModelTiming, Record,
    Root, Session, SessionError, MODEL_CHOICE_FEATURE,
};
use crate::codec::{self, DecodeErrorKind, Message as _};
use crate::idindex::IdKind;
use crate::log::{ChainBase, LogEncoder, LogError};
use crate::session::log_bind;
use broca_protocol::caller::RunFinishReason;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

cipher_tests!(
    malformed_live_start_refuses_without_changing_the_store,
    malformed_live_refresh_refuses_without_exposing_its_basis,
    malformed_first_checkpoint_start_refuses_without_changing_the_store,
    malformed_latest_checkpoint_start_refuses_without_changing_the_store,
    timing_is_recovered_by_generation_after_a_later_refresh_and_seal_with_carry,
    first_following_start_survives_reopen_and_seal,
    latest_following_start_survives_reopen_and_seal,
);

const BASIS: &str = "opaque-synthetic-basis-β-341";

// Snapshot all store files, including feature-floor and format-floor.json, before a refused read.
fn files(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                walk(root, &path, out);
            } else {
                out.insert(
                    path.strip_prefix(root).unwrap().into(),
                    fs::read(path).unwrap(),
                );
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

fn bad_live_record(cipher: Cipher, bad: Record, field: &str, reason: &'static str) {
    block_on(async {
        let root = Root::new();
        let key = deployment(cipher);
        let store = LocalBackend::new(&root.0);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session
            .append(&[following("first", "standard"), run_end("first")], true)
            .await
            .unwrap();
        assert_named(&session, cipher, &[MODEL_CHOICE_FEATURE]).await;
        assert_root_requires_model_choice(&root);
        let (_, offset) = session.open_log();
        // The normal writer refuses this batch. Store the frame so reopening must decode it.
        raw_append(&session, &[bad]).await;
        drop(session);

        let before = files(&root.0);
        let check = |error| {
            let diagnostic = format!("{error:?}");
            let SessionError::Log(LogError::Undecodable { offset: at, error }) = error else {
                panic!("expected a record decode error, got {diagnostic}");
            };
            assert_eq!(at, offset);
            assert_eq!(error.at, field);
            assert_eq!(error.kind, DecodeErrorKind::BadValue(reason));
            assert!(!diagnostic.contains(BASIS));
            assert!(!error.to_string().contains(BASIS));
        };
        check(
            Session::load(&store, addr(), &triple(), &key)
                .await
                .err()
                .unwrap(),
        );
        assert!(files(&root.0) == before, "opening changed stored bytes");
        check(
            Session::recover(&store, addr(), &triple(), &key, 20)
                .await
                .unwrap_err(),
        );
        assert!(files(&root.0) == before, "recovery changed stored bytes");
    });
}

fn malformed_live_start_refuses_without_changing_the_store(cipher: Cipher) {
    bad_live_record(
        cipher,
        following("next", "FAST"),
        "ModelFollow.tier",
        "invalid caller service tier",
    );
}

fn malformed_live_refresh_refuses_without_exposing_its_basis(cipher: Cipher) {
    let Record::SessionRefresh(mut bad) = refresh(1, true) else {
        unreachable!()
    };
    bad.model_timing.as_mut().unwrap().basis = Some(BASIS.into());
    bad_live_record(
        cipher,
        Record::SessionRefresh(bad),
        "ModelTiming.basis",
        "requires a next-step request",
    );
}

fn bad_checkpoint_start(cipher: Cipher, first: bool) {
    block_on(async {
        let root = Root::new();
        let key = deployment(cipher);
        let store = LocalBackend::new(&root.0);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session
            .append(
                &[
                    following("first", "fast"),
                    run_end("first"),
                    following("latest", "fast"),
                    run_end("latest"),
                ],
                true,
            )
            .await
            .unwrap();
        session.seal(None, 12).await.unwrap();
        assert_named(&session, cipher, &[MODEL_CHOICE_FEATURE]).await;
        assert_root_requires_model_choice(&root);

        let (records, _, mut checkpoint) = session.read_open_log().await.unwrap();
        assert!(records.is_empty());
        let start = if first {
            checkpoint.operational.owner.first_start.as_mut().unwrap()
        } else {
            checkpoint
                .operational
                .run
                .as_mut()
                .unwrap()
                .start
                .as_mut()
                .unwrap()
        };
        assert_eq!(start.run_id, if first { "first" } else { "latest" });
        start.model_follow.as_mut().unwrap().tier = Some("FAST".into());

        let (log, len) = session.open_log();
        let encoder = LogEncoder::new(
            session.key.frame_key(),
            log_bind(&session.head.session_id, &log),
            checkpoint.next_seq,
            ChainBase {
                transcript: checkpoint.transcript_base,
                ledger: checkpoint.ledger_base,
            },
        );
        // Replace the checkpoint with a complete frame of the same size, not a damaged frame
        // or a shortened log. The unchanged sealed ledger still contains the original starts.
        let bad = encoder.checkpoint(&checkpoint.encode()).unwrap().bytes;
        assert_eq!(bad.len() as u64, len);
        drop(session);
        drop(store);
        let path = root.0.join("logs").join(addr().0).join(codec::hex(&log.0));
        fs::write(path, bad).unwrap();

        let before = files(&root.0);
        let store = LocalBackend::new(&root.0);
        let check = |error| {
            let SessionError::Log(LogError::Checkpoint(detail)) = error else {
                panic!("expected a checkpoint decode error, got {error:?}");
            };
            assert_eq!(
                detail,
                "ModelFollow.tier: invalid value: invalid caller service tier"
            );
        };
        check(
            Session::load(&store, addr(), &triple(), &key)
                .await
                .err()
                .unwrap(),
        );
        assert!(files(&root.0) == before, "opening changed stored bytes");
        check(
            Session::recover(&store, addr(), &triple(), &key, 20)
                .await
                .unwrap_err(),
        );
        assert!(files(&root.0) == before, "recovery changed stored bytes");
    });
}

fn malformed_first_checkpoint_start_refuses_without_changing_the_store(cipher: Cipher) {
    bad_checkpoint_start(cipher, true);
}

fn malformed_latest_checkpoint_start_refuses_without_changing_the_store(cipher: Cipher) {
    bad_checkpoint_start(cipher, false);
}

fn timing_is_recovered_by_generation_after_a_later_refresh_and_seal_with_carry(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let Record::SessionRefresh(mut original) = refresh(41, false) else {
            unreachable!()
        };
        original.run_in_progress = true;
        original.applies_from_next_run = false;
        original.model_timing = Some(ModelTiming {
            requested: ModelMoment::NextStep,
            basis: Some(BASIS.into()),
            effective: ModelMoment::NextStep,
        });
        let original = Record::SessionRefresh(original);
        let seq = session
            .append(
                &[
                    run_start("run"),
                    original.clone(),
                    refresh(42, false),
                    run_end("run"),
                ],
                true,
            )
            .await
            .unwrap()
            + 1;
        session.close().await.unwrap();

        let mut reopened = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(
            reopened
                .operations
                .plan
                .as_ref()
                .unwrap()
                .accepted_generation,
            42
        );
        assert_eq!(
            reopened.operations.run.as_ref().unwrap().finished,
            Some(RunFinishReason::Completed)
        );
        assert_eq!(
            reopened
                .find_id(IdKind::RefreshGeneration, "41")
                .await
                .unwrap(),
            [(seq, original.clone())]
        );

        let carried = refresh(43, false);
        reopened
            .seal_carrying(None, &carry(std::slice::from_ref(&carried)), 21)
            .await
            .unwrap();
        reopened.close().await.unwrap();

        let sealed = Session::view(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        let open = sealed.open_log_records().await.unwrap();
        assert_eq!(open.len(), 1);
        assert!(open[0].0 > seq);
        assert_eq!(open[0].1, carried);
        assert_eq!(
            sealed.operations.plan.as_ref().unwrap().accepted_generation,
            43
        );
        // The original record now has to come from the sealed ledger, not the new log or the
        // checkpoint's latest plan. Compare the whole record, including the stored timing basis.
        assert_eq!(
            sealed
                .find_id(IdKind::RefreshGeneration, "41")
                .await
                .unwrap(),
            [(seq, original)]
        );
        assert_named(&sealed, cipher, &[MODEL_CHOICE_FEATURE]).await;
        assert_root_requires_model_choice(&root);
    });
}

fn following_start_survives(cipher: Cipher, first: bool) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let (first_record, latest_record) = if first {
            (following("first", "standard"), run_start("latest"))
        } else {
            (run_start("first"), following("latest", "flex"))
        };
        session
            .append(
                &[
                    first_record,
                    run_end("first"),
                    latest_record,
                    run_end("latest"),
                ],
                true,
            )
            .await
            .unwrap();
        session.close().await.unwrap();

        let check_starts = |operations: &crate::fold::operations::Operations| {
            let first_start = operations.owner.first_start.as_ref().unwrap();
            let latest = operations.run.as_ref().unwrap().start.as_ref().unwrap();
            let tier = |start: &crate::record::RunStart| {
                start
                    .model_follow
                    .as_ref()
                    .map(|follow| follow.tier.clone())
            };
            assert_eq!(first_start.run_id, "first");
            assert_eq!(latest.run_id, "latest");
            assert_eq!(tier(first_start), first.then(|| Some("standard".into())));
            assert_eq!(tier(latest), (!first).then(|| Some("flex".into())));
        };
        let mut reopened = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        check_starts(&reopened.operations);
        reopened.seal(None, 21).await.unwrap();
        reopened.close().await.unwrap();

        let sealed = Session::view(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(sealed.open_log_records().await.unwrap().is_empty());
        check_starts(&sealed.operations);
    });
}

fn first_following_start_survives_reopen_and_seal(cipher: Cipher) {
    following_start_survives(cipher, true);
}

fn latest_following_start_survives_reopen_and_seal(cipher: Cipher) {
    following_start_survives(cipher, false);
}
