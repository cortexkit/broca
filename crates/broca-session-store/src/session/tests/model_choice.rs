use super::restore_boundary::{log_bytes, run_end, run_start};
use super::session_hold::{assert_named, hold, Root};
use super::{addr, deployment, state, triple, Session, SessionError};
use crate::backend::{BackendError, LocalBackend, SessionBackend, Version};
use crate::head;
use crate::keys::Cipher;
use crate::record::{ModelFollow, ModelMoment, ModelTiming, Record, SessionRefresh};
use crate::session::Carry;
use broca_records::floor::{FEATURE_FLOOR_FILENAME, MODEL_CHOICE_FEATURE};
use futures::executor::block_on;
use serde_json::json;

mod move_compatibility;
mod recorded;

const CIPHER: Cipher = Cipher::None;

fn following(run: &str, tier: &str) -> Record {
    let Record::RunStart(mut start) = run_start(run) else {
        unreachable!()
    };
    start.model_follow = Some(Box::new(ModelFollow {
        tier: Some(tier.into()),
    }));
    Record::RunStart(start)
}

fn refresh(generation: u64, timed: bool) -> Record {
    Record::SessionRefresh(SessionRefresh {
        generation,
        policy: "immediately".into(),
        run_in_progress: false,
        applies_from_next_run: true,
        setup: vec![],
        manifest: None,
        selection: Some(json!({"provider": "synthetic", "model": "model"})),
        refetch: vec![],
        system_note: None,
        accepted_at_ms: Some(5_000 + generation),
        model_timing: timed.then_some(ModelTiming {
            requested: ModelMoment::NextRun,
            basis: None,
            effective: ModelMoment::NextRun,
        }),
    })
}

fn invalid_refresh() -> Record {
    let Record::SessionRefresh(mut refresh) = refresh(2, true) else {
        unreachable!()
    };
    refresh.accepted_at_ms = None;
    Record::SessionRefresh(refresh)
}

fn carry(records: &[Record]) -> Carry<'_> {
    Carry {
        records,
        ..Carry::default()
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
    head: (Vec<u8>, Version),
    names: Vec<String>,
    feature_floor: Option<Vec<u8>>,
    format_floor: Option<Vec<u8>>,
    state: (Vec<u8>, Vec<u8>),
    next_seq: u64,
    log: Vec<u8>,
}

impl Snapshot {
    async fn read(session: &Session<&LocalBackend>, root: &Root) -> Self {
        Self {
            head: session.backend.read_head(&addr()).await.unwrap().unwrap(),
            names: session.head().features.clone(),
            feature_floor: std::fs::read(root.0.join(FEATURE_FLOOR_FILENAME)).ok(),
            format_floor: root.format(),
            state: state(session),
            next_seq: session.next_seq(),
            log: log_bytes(session).await,
        }
    }
}

#[test]
fn invalid_model_choice_is_refused_before_any_append_or_seal_publication() {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(CIPHER);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        assert_named(&session, CIPHER, &[]).await;
        assert!(root.features().is_empty());
        assert!(root.format().is_none());
        let before = Snapshot::read(&session, &root).await;

        for (valid, invalid) in [
            (following("run", "standard"), invalid_refresh()),
            (refresh(1, true), following("run", "wrong")),
        ] {
            let expected = Record::decode(invalid.kind(), &invalid.encode_body()).unwrap_err();
            let single = session.append(std::slice::from_ref(&invalid), true).await;
            assert!(
                matches!(single, Err(SessionError::InvalidModelChoice(error)) if error == expected)
            );
            assert_eq!(Snapshot::read(&session, &root).await, before);

            // Even the earlier hold must not raise its own feature when the batch is refused.
            let batch = [hold(true, 1, None, 10), valid, invalid];
            let appended = session.append(&batch, true).await;
            assert!(
                matches!(appended, Err(SessionError::InvalidModelChoice(error)) if error == expected)
            );
            assert_eq!(Snapshot::read(&session, &root).await, before);
            let sealed = session.seal_carrying(None, &carry(&batch), 11).await;
            assert!(
                matches!(sealed, Err(SessionError::InvalidModelChoice(error)) if error == expected)
            );
            assert_eq!(Snapshot::read(&session, &root).await, before);
        }

        assert!(!session.poisoned());
        session
            .append(&[following("run", "standard")], true)
            .await
            .unwrap();
        assert_named(&session, CIPHER, &[MODEL_CHOICE_FEATURE]).await;
        session.close().await.unwrap();
    });
}

async fn publish(
    session: &mut Session<&LocalBackend>,
    record: &Record,
    carried: bool,
) -> Result<(), SessionError> {
    let records = std::slice::from_ref(record);
    if carried {
        session.seal_carrying(None, &carry(records), 12).await?;
    } else {
        session.append(records, true).await?;
    }
    Ok(())
}

fn assert_root_requires_model_choice(root: &Root) {
    assert_eq!(root.features(), [MODEL_CHOICE_FEATURE]);
    assert_eq!(root.format().unwrap(), b"{\"floors\":{\"sessions\":35}}\n");
}

#[test]
fn append_and_carry_fence_each_model_choice_field_before_visibility() {
    block_on(async {
        for record in [following("run", "standard"), refresh(1, true)] {
            for carried in [false, true] {
                let root = Root::new();
                let store = LocalBackend::new(&root.0);
                let key = deployment(CIPHER);
                let mut session = Session::create(&store, addr(), triple(), &key, false)
                    .await
                    .unwrap();
                let before = Snapshot::read(&session, &root).await;
                assert!(before.names.is_empty());
                assert!(before.format_floor.is_none());
                // The floor can advance, but the writer cannot publish the required name in the head.
                let blocked = root.0.join("heads").join(addr().0).join("head.tmp");
                std::fs::create_dir(&blocked).unwrap();
                let result = publish(&mut session, &record, carried).await;
                assert!(
                    matches!(result, Err(SessionError::Backend(BackendError::Io(_)))),
                    "{result:?}"
                );
                assert_root_requires_model_choice(&root);
                let after = Snapshot::read(&session, &root).await;
                assert_eq!(after.head, before.head);
                assert_eq!(after.log, before.log);
                assert_eq!(after.state, before.state);
                assert_eq!(after.next_seq, before.next_seq);
                assert_named(&session, CIPHER, &[]).await;

                std::fs::remove_dir(&blocked).unwrap();
                publish(&mut session, &record, carried).await.unwrap();
                assert_named(&session, CIPHER, &[MODEL_CHOICE_FEATURE]).await;
                let (records, _, _) = session.read_open_log().await.unwrap();
                assert!(records.iter().any(|(_, stored)| stored == &record));
                session.close().await.unwrap();
            }
        }
    });
}

fn seal_without_markers(history: &[Record], checkpoint_starts: (bool, bool)) {
    block_on(async {
        let source_root = Root::new();
        let source = LocalBackend::new(&source_root.0);
        let key = deployment(CIPHER);
        let mut session = Session::create(&source, addr(), triple(), &key, false)
            .await
            .unwrap();
        session.append(history, true).await.unwrap();
        let checkpoint_only = checkpoint_starts.0 || checkpoint_starts.1;
        if checkpoint_only {
            session.seal(None, 12).await.unwrap();
        }
        session.close().await.unwrap();

        // Remove the published name and use a new state root so the seal must find the evidence.
        let (bytes, version) = source.read_head(&addr()).await.unwrap().unwrap();
        let (mut head, data_key) = head::open(&bytes, &key).unwrap();
        assert_eq!(head.features, [MODEL_CHOICE_FEATURE]);
        head.features.clear();
        source
            .write_head(
                &addr(),
                &head::seal(&head, &data_key),
                Some(version),
                version + 1,
            )
            .await
            .unwrap();
        let root = Root::new();
        let store = LocalBackend::for_state_root(&source_root.0, &root.0);
        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_named(&session, CIPHER, &[]).await;
        assert!(root.features().is_empty());
        assert!(root.format().is_none());

        let (records, _, checkpoint) = session.read_open_log().await.unwrap();
        let state = checkpoint.operational;
        let first = state
            .owner
            .first_start
            .is_some_and(|start| start.model_follow.is_some());
        let latest = state
            .run
            .and_then(|run| run.start)
            .is_some_and(|start| start.model_follow.is_some());
        assert_eq!((first, latest), checkpoint_starts);
        assert_eq!(
            records
                .iter()
                .filter(|(_, record)| match record {
                    Record::RunStart(start) => start.model_follow.is_some(),
                    Record::SessionRefresh(refresh) => refresh.model_timing.is_some(),
                    _ => false,
                })
                .count(),
            usize::from(!checkpoint_only),
        );

        session.seal(None, 13).await.unwrap();
        assert_named(&session, CIPHER, &[MODEL_CHOICE_FEATURE]).await;
        assert_root_requires_model_choice(&root);
        session.close().await.unwrap();
    });
}

#[test]
fn seal_finds_model_choice_in_the_first_checkpoint_start_only() {
    seal_without_markers(
        &[
            following("first", "standard"),
            run_end("first"),
            run_start("latest"),
        ],
        (true, false),
    );
}

#[test]
fn seal_finds_model_choice_in_the_latest_checkpoint_start_only() {
    seal_without_markers(
        &[
            run_start("first"),
            run_end("first"),
            following("latest", "standard"),
        ],
        (false, true),
    );
}

#[test]
fn seal_finds_model_choice_in_a_start_only_in_the_ledger() {
    seal_without_markers(
        &[
            run_start("first"),
            run_end("first"),
            following("middle", "standard"),
            run_end("middle"),
            run_start("latest"),
        ],
        (false, false),
    );
}

#[test]
fn seal_finds_model_choice_in_an_earlier_refresh_only_in_the_ledger() {
    seal_without_markers(&[refresh(1, true), refresh(2, false)], (false, false));
}

#[test]
fn pinned_and_legacy_starts_do_not_require_model_choice() {
    block_on(async {
        // A numbered RunStart body predating the model-follow field.
        let old = Record::decode(64, b"\x12\x03run\x22\x06\x12\x01p\x22\x01m\x40\x01").unwrap();
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(CIPHER);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        for records in [
            [old, run_end("run")],
            [run_start("normal"), run_end("normal")],
        ] {
            session.append(&records, true).await.unwrap();
            assert_named(&session, CIPHER, &[]).await;
            session.seal(None, 12).await.unwrap();
            assert_named(&session, CIPHER, &[]).await;
            assert!(root.features().is_empty());
            assert!(root.format().is_none());
        }
        session.close().await.unwrap();
    });
}
