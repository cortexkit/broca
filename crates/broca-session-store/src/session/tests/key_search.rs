use std::path::Path;

use broca_protocol::PauseReason;
use broca_records::floor::{KEY_SEARCH_FEATURE, KNOWN_FEATURES};
use futures::executor::block_on;
use serde_json::json;

use super::restore_boundary::{attempt, run_start};
use super::session_hold::Root;
use super::{addr, deployment, triple};
use crate::backend::{LocalBackend, SessionBackend as _};
use crate::codec::Message as _;
use crate::fold::operations::{Operations, Run};
use crate::keys::Cipher;
use crate::record::key_search::tests::{fixture, returning_with_limit};
use crate::record::{AuthRefrozen, AuthReplaced, KeySearchStage, Pause, Record, RunEnd};
use crate::session::{moves::Export, restore, Session};

mod rollback_open;

const RUN: &str = "fixture-key-search";
const STAGES: [(KeySearchStage, &str); 4] = [
    (KeySearchStage::Asking, "asking"),
    (KeySearchStage::Placing, "placing"),
    (KeySearchStage::Returning, "returning"),
    (KeySearchStage::Over, "over"),
];

cipher_tests!(
    key_search_seal_reopen_and_move_require_the_reader_feature,
    key_search_restore_recovers_the_reader_feature_from_kept_records,
);

fn search(stage: KeySearchStage) -> Record {
    Record::KeySearch(Box::new(fixture(RUN, stage)))
}

fn searches() -> impl Iterator<Item = (Record, &'static str)> {
    STAGES
        .into_iter()
        .map(|(stage, name)| (search(stage), name))
        .chain([(
            Record::KeySearch(Box::new(returning_with_limit(RUN))),
            "returning-with-limit",
        )])
}

fn auth(run_id: &str, with_replaces: bool) -> Record {
    Record::AuthRefrozen(AuthRefrozen {
        run_id: run_id.into(),
        ts_ms: None,
        auth_selection: json!({"credential_id": "refrozen-key"}),
        replaces: with_replaces.then(|| {
            Box::new(AuthReplaced {
                admission_id: "old-admission".into(),
                hold_id: Some("old-hold".into()),
                issuer: Some("tracker".into()),
                used: true,
            })
        }),
    })
}

fn closers(run_id: &str) -> [Record; 4] {
    [
        auth(run_id, true),
        pause(run_id, PauseReason::SpendLimit),
        attempt(run_id, 1, 10),
        Record::RunEnd(RunEnd {
            run_id: run_id.into(),
            reason: broca_protocol::RunFinishReason::Completed,
            usage: None,
            ts_ms: None,
            retries_used: 0,
            interrupt_reason: None,
            error: None,
        }),
    ]
}

fn pause(run_id: &str, reason: PauseReason) -> Record {
    Record::Pause(Pause {
        run_id: run_id.into(),
        reason,
        ts_ms: None,
        error: None,
        account_limit: None,
        spend_limit: None,
        unsettled: None,
        routing_admission: None,
    })
}

#[test]
fn key_search_latest_is_closed_only_by_its_run_or_a_new_run() {
    let mut state = Operations::default();
    let stage = |state: &Operations| {
        state
            .run
            .as_ref()
            .and_then(Run::key_search)
            .map(|s| s.stage)
    };
    state.apply(&run_start(RUN)).unwrap();
    assert_eq!(stage(&state), None);
    for (phase, _) in STAGES {
        state.apply(&search(phase)).unwrap();
        assert_eq!(stage(&state), Some(phase));
    }
    for record in closers("another-run") {
        let mut copy = state.clone();
        copy.apply(&record).unwrap();
        assert_eq!(
            stage(&copy),
            Some(KeySearchStage::Over),
            "{}",
            record.name()
        );
    }
    for reason in [PauseReason::SpendCheck, PauseReason::Restart] {
        let mut copy = state.clone();
        copy.apply(&pause(RUN, reason)).unwrap();
        assert_eq!(stage(&copy), Some(KeySearchStage::Over), "{reason:?}");
    }
    for record in closers(RUN).into_iter().chain([
        run_start("another-run"),
        auth(RUN, false),
        pause(RUN, PauseReason::AccountLimit),
        pause(RUN, PauseReason::AuthRequired),
        pause(RUN, PauseReason::ToolHeld),
    ]) {
        let mut copy = state.clone();
        copy.apply(&record).unwrap();
        assert_eq!(stage(&copy), None, "{}", record.name());
    }
    let mut without = state.clone();
    without.apply(&auth(RUN, false)).unwrap();
    state.apply(&auth(RUN, true)).unwrap();
    assert_eq!(without.encode(), state.encode());
}

/// A row behind the run's end, or one that names another run, opens no search.
#[test]
fn key_search_opens_only_in_its_own_run_that_goes_on() {
    let mut ended = Operations::default();
    ended.apply(&run_start(RUN)).unwrap();
    let mut other = Operations::default();
    other.apply(&run_start("another-run")).unwrap();
    let [.., end] = closers(RUN);
    ended.apply(&end).unwrap();
    for (state, name) in [(&mut ended, "ended"), (&mut other, "another run")] {
        state.apply(&search(KeySearchStage::Asking)).unwrap();
        assert!(state.run.as_ref().unwrap().key_search().is_none(), "{name}");
    }
}

/// A checkpoint whose search names another run is refused, whichever of the two names is wrong.
#[test]
fn key_search_checkpoint_of_another_run_is_refused() {
    let mut state = Operations::default();
    state.apply(&run_start(RUN)).unwrap();
    state.apply(&search(KeySearchStage::Asking)).unwrap();
    let bytes = state.encode();
    let wrong = "x".repeat(RUN.len());
    let refused = bytes
        .windows(RUN.len())
        .enumerate()
        .filter(|(_, name)| *name == RUN.as_bytes())
        .filter(|(at, _)| {
            let mut bytes = bytes.clone();
            bytes[*at..at + RUN.len()].copy_from_slice(wrong.as_bytes());
            Operations::decode(&bytes).is_err_and(|error| {
                error
                    .to_string()
                    .contains("the key search belongs to another run")
            })
        })
        .count();
    assert_eq!(refused, 2, "the run's own name and the search's");
}

fn key_search_seal_reopen_and_move_require_the_reader_feature(cipher: Cipher) {
    block_on(async {
        let key = deployment(cipher);
        for (row, _) in searches() {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            session.append(&[run_start(RUN)], true).await.unwrap();
            assert!(!session.head().names(KEY_SEARCH_FEATURE));
            let Record::KeySearch(expected) = &row else {
                unreachable!()
            };
            let seq = session
                .append(std::slice::from_ref(&row), true)
                .await
                .unwrap();
            session.seal(None, 100).await.unwrap();
            session.close().await.unwrap();

            let opened = Session::view(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert!(opened.head().names(KEY_SEARCH_FEATURE));
            assert!(store.floor_covers(&[KEY_SEARCH_FEATURE]).unwrap());
            assert_eq!(
                opened.ledger_record(seq).await.unwrap().as_ref(),
                Some(&row)
            );
            assert_eq!(
                opened.operations.run.as_ref().and_then(Run::key_search),
                Some(expected.as_ref())
            );

            let staging = Root::new();
            let receiver = Root::new();
            let export = Export::pinned(&store, &addr(), opened.head_version(), "durable", &key)
                .await
                .unwrap();
            export.stage(&staging.0, &addr(), &key).await.unwrap();
            let class = receiver.0.join("session-store-durable");
            let previous: Vec<_> = KNOWN_FEATURES
                .iter()
                .copied()
                .filter(|name| *name != KEY_SEARCH_FEATURE)
                .collect();
            assert!(matches!(
                export.activate_with_features(&staging.0, &class, &addr(), &key, &receiver.0, &previous),
                Err(crate::session::moves::Error::Invalid(reason)) if reason.contains(KEY_SEARCH_FEATURE)
            ));
            assert!(!class.exists());
            export
                .activate_with_features(
                    &staging.0,
                    &class,
                    &addr(),
                    &key,
                    &receiver.0,
                    KNOWN_FEATURES,
                )
                .unwrap();
            let moved_store = LocalBackend::for_state_root(&class, &receiver.0);
            let moved = Session::view(&moved_store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_eq!(
                moved.operations.run.as_ref().and_then(Run::key_search),
                Some(expected.as_ref())
            );
            assert!(moved_store.floor_covers(&[KEY_SEARCH_FEATURE]).unwrap());
        }
    });
}

#[test]
#[ignore = "writes persistent chats for an older reader; set BROCA_ROLLBACK_OUT"]
fn write_key_search_rollback_fixtures() {
    let root = std::env::var_os("BROCA_ROLLBACK_OUT")
        .map(std::path::PathBuf::from)
        .expect("set BROCA_ROLLBACK_OUT to a new fixture directory");
    assert!(root.is_absolute());
    std::fs::create_dir(&root).expect("refusing to overwrite an existing fixture directory");
    block_on(async {
        for (name, cipher) in [
            ("plain", Cipher::None),
            ("encrypted", Cipher::XChaCha20Poly1305),
        ] {
            let output = root.join(name);
            std::fs::create_dir(&output).unwrap();
            for (row, name) in searches() {
                write_rollback_chat(&output.join(name), row, cipher).await;
            }
        }
    });
    println!("Key search rollback chats: {}", root.display());
}

async fn write_rollback_chat(root: &Path, row: Record, cipher: Cipher) {
    std::fs::create_dir(root).unwrap();
    let store = LocalBackend::for_state_root(root.join("session-store-durable"), root);
    let key = deployment(cipher);
    let mut session = Session::create(&store, addr(), triple(), &key, false)
        .await
        .unwrap();
    session.append(&[run_start(RUN)], true).await.unwrap();
    session
        .require_record_feature(KEY_SEARCH_FEATURE)
        .await
        .unwrap();
    session.append(&[row], true).await.unwrap();
    session.seal(None, 100).await.unwrap();
    session.close().await.unwrap();
}

fn key_search_restore_recovers_the_reader_feature_from_kept_records(cipher: Cipher) {
    block_on(async {
        let key = deployment(cipher);
        for sealed in [false, true] {
            let root = Root::new();
            let backup_floor = Root::new();
            let store = LocalBackend::new(&root.0);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            session.append(&[run_start(RUN)], true).await.unwrap();
            let row = search(KeySearchStage::Over);
            let seq = session
                .append(std::slice::from_ref(&row), true)
                .await
                .unwrap();
            if sealed {
                session.seal(None, 100).await.unwrap();
            }
            session.close().await.unwrap();

            let (bytes, marked) = store.read_stored_head(&addr()).unwrap().unwrap();
            let (mut old, data_key) = crate::head::open(&bytes, &key).unwrap();
            old.features.retain(|name| name != KEY_SEARCH_FEATURE);
            store
                .write_head(
                    &addr(),
                    &crate::head::seal(&old, &data_key),
                    Some(marked),
                    marked + 1,
                )
                .await
                .unwrap();
            let backup = LocalBackend::for_state_root(&root.0, &backup_floor.0);
            assert!(matches!(
                restore::restore(&backup, &addr(), &key, 200).await.unwrap(),
                restore::Restored::Repaired {
                    written: Some(_),
                    cut: None,
                    ..
                }
            ));
            let opened = Session::view(&backup, addr(), &triple(), &key)
                .await
                .unwrap();
            assert!(backup.floor_covers(&[KEY_SEARCH_FEATURE]).unwrap());
            assert!(opened.head().names(KEY_SEARCH_FEATURE));
            assert_eq!(opened.ledger_record(seq).await.unwrap(), Some(row));
        }
    });
}
