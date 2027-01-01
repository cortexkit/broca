use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};

use broca_records::floor::{
    raise_floor, read_floor, FEATURE_FLOOR_FILENAME, FORMAT_FEATURES, FORMAT_FLOOR_FILENAME,
    REPLACED_HISTORY_FEATURE, RESTORE_BOUNDARY_FEATURE, RESTORE_SENDS_FEATURE, SESSIONS_FORMAT,
    USAGE_FACTS_FEATURE,
};
use broca_session_store::keys::Cipher;
use serde_json::{json, Value};

use super::chats::{deployment, Chat};
use super::rig::{silent, Attempt, Rig, AT};
use super::{cut_at, CheckError, STOP};
use crate::store_replacement::command::UndoOutcome;

const DAMAGED: CheckError = CheckError::Refused("here_unreadable");
const CHILD_ROOT: &str = "BROCA_TRANSACTION_TEST_CHILD_ROOT";
const CHILD_CALLBACKS: &str = "BROCA_TRANSACTION_TEST_CHILD_CALLBACKS";
const CHILD_LOCAL_NAME: &str = "BROCA_TRANSACTION_TEST_CHILD_LOCAL_NAME";

#[test]
fn return_without_an_original_still_requires_a_checkpoint_reader() {
    use super::super::evidence::RecordedFloors;
    use super::super::intent::floors::raise_for_return;

    let rig = Rig::new(false);
    fs::create_dir(&rig.state).unwrap();
    let required = raise_for_return(&rig.state, &RecordedFloors::default(), None).unwrap();
    let names = read_floor(&files(&rig)[0]).unwrap();
    assert_eq!(names, [RESTORE_SENDS_FEATURE.to_owned()].into());
    assert_eq!(required.features, names);
    assert_eq!(required.formats["sessions"].get(), 44);
}

#[test]
fn key_search_in_a_settled_return_requires_the_v40_reader() {
    use super::super::evidence::RecordedFloors;
    use super::super::intent::floors::raise_for_return;
    use broca_records::floor::KEY_SEARCH_FEATURE;

    let rig = Rig::new(false);
    fs::create_dir(&rig.state).unwrap();
    let settled = rig.state.join("settled");
    fs::create_dir(&settled).unwrap();
    let names = [KEY_SEARCH_FEATURE.to_owned()].into();
    let required = raise_for_return(
        &rig.state,
        &RecordedFloors::default(),
        Some((&settled, &names)),
    )
    .unwrap();
    assert!(required.features.contains(KEY_SEARCH_FEATURE));
    assert_eq!(required.formats["sessions"].get(), 46);
    assert_eq!(read_floor(&files(&rig)[0]).unwrap(), required.features);
}

fn files(rig: &Rig) -> [PathBuf; 2] {
    [
        rig.state.join(FEATURE_FLOOR_FILENAME),
        rig.state.join(FORMAT_FLOOR_FILENAME),
    ]
}

fn floor_bytes(rig: &Rig) -> [Option<Vec<u8>>; 2] {
    files(rig).map(|p| fs::read(p).ok())
}

fn min_number() -> u64 {
    FORMAT_FEATURES
        .iter()
        .position(|name| *name == RESTORE_SENDS_FEATURE)
        .unwrap() as u64
        + 1
}

fn write_sessions(rig: &Rig, number: u64) {
    fs::write(
        &files(rig)[1],
        json!({"floors": {"sessions": number}}).to_string(),
    )
    .unwrap();
}

fn verify_files(rig: &Rig, require_local_name: bool) {
    let [names, format] = files(rig);
    let names = read_floor(&names).unwrap();
    assert!(names.contains(RESTORE_BOUNDARY_FEATURE));
    assert!(names.contains(REPLACED_HISTORY_FEATURE));
    assert!(names.contains(RESTORE_SENDS_FEATURE));
    assert_eq!(names.contains(USAGE_FACTS_FEATURE), require_local_name);
    let contents: Value = serde_json::from_slice(&fs::read(format).unwrap()).unwrap();
    assert!(contents["floors"]["sessions"].as_u64().unwrap() >= min_number());
}

async fn placed() -> Rig {
    let rig = Rig::new(true);
    Chat::create(
        &rig.entry(),
        "floor-incoming",
        &deployment(Cipher::None),
        &[],
    )
    .await;
    rig.seal();
    rig.place().await.unwrap();
    // Warm the process memo for every name the coming exchange needs. Otherwise the new name
    // would send the raise down the cold path and repair the damage before we could check it.
    raise_floor(
        &files(&rig)[0],
        &[
            USAGE_FACTS_FEATURE,
            RESTORE_BOUNDARY_FEATURE,
            REPLACED_HISTORY_FEATURE,
            RESTORE_SENDS_FEATURE,
        ],
    )
    .unwrap();
    verify_files(&rig, true);
    rig
}

#[derive(Clone, Copy, Debug)]
enum Damage {
    Missing,
    Low,
    Malformed,
}

fn damage(rig: &Rig, damage: Damage) {
    let [names, format] = files(rig);
    match damage {
        Damage::Missing => {
            fs::remove_file(names).unwrap();
            fs::remove_file(format).unwrap();
        }
        Damage::Low => write_sessions(rig, 1),
        Damage::Malformed => fs::write(format, b"{\"floors\":{\"sessions\":0}}").unwrap(),
    }
}

#[tokio::test]
async fn floor_damage_blocks_movement_callback_and_ack_until_a_fresh_process_repairs_it() {
    for (boundary, first_callbacks) in [
        (None, 0),
        (Some("after installing candidate"), 0),
        (Some("after complete receipt"), 1),
    ] {
        for damaged in [Damage::Missing, Damage::Low, Damage::Malformed] {
            let rig = placed().await;
            if let Some(step) = boundary {
                let first = Attempt::default();
                let _cut = cut_at(step);
                assert_eq!(rig.start(&first).await, Err(STOP), "{step}");
                assert_eq!(first.callbacks.get(), first_callbacks);
            }
            damage(&rig, damaged);
            let warm = Attempt::default();
            let expected = if matches!(damaged, Damage::Malformed) {
                DAMAGED
            } else {
                STOP
            };
            assert_eq!(
                rig.start(&warm).await,
                Err(expected),
                "{boundary:?} {damaged:?}"
            );
            assert_eq!(warm.callbacks.get(), 0);
            assert_eq!(rig.previous().is_dir(), boundary.is_some());
            assert!(rig.marker().is_file());
            assert!(rig.sentinel().is_file());
            if expected == DAMAGED {
                assert!(rig.refused().is_file());
            } else {
                assert!(!rig.refused().exists());
                // The exchange receipt records the local usage-facts/v1 requirement.
                // If both files vanished earlier, only the incoming chat's floors can be rebuilt.
                let keep_local_name = boundary.is_some() || !matches!(damaged, Damage::Missing);
                child(&rig, 1 - first_callbacks, keep_local_name);
                verify_files(&rig, keep_local_name);
                rig.acknowledged();
            }
            let before_undo = floor_bytes(&rig);
            let outcome = rig.undo(&Attempt::default()).await;
            if expected == DAMAGED && boundary.is_some() {
                assert_eq!(outcome, Err(DAMAGED));
                assert!(rig.sentinel().is_file());
            } else {
                assert_eq!(
                    outcome,
                    Ok(if expected == DAMAGED {
                        UndoOutcome::Completed
                    } else {
                        UndoOutcome::Staged
                    })
                );
            }
            assert_eq!(floor_bytes(&rig), before_undo);
        }
    }
}

#[tokio::test]
async fn recorded_local_names_and_higher_numbers_survive_intent_and_reset_cuts() {
    for step in [
        "intent journal synced",
        "intent receipt synced",
        "reset receipt synced",
    ] {
        for high_number in [false, true] {
            let rig = placed().await;
            if high_number {
                write_sessions(&rig, SESSIONS_FORMAT + 7);
            }
            {
                let _cut = cut_at(if step == "reset receipt synced" {
                    "intent receipt synced"
                } else {
                    step
                });
                assert_eq!(rig.start(&Attempt::default()).await, Err(STOP));
            }
            if step == "reset receipt synced" {
                let _cut = cut_at(step);
                assert_eq!(rig.start(&Attempt::default()).await, Err(STOP));
            }
            rig.pending();
            if high_number {
                write_sessions(&rig, 1);
                assert_eq!(rig.start(&Attempt::default()).await, Err(DAMAGED), "{step}");
                assert!(rig.refused().is_file());
                assert_eq!(
                    fs::read_to_string(&files(&rig)[1]).unwrap(),
                    r#"{"floors":{"sessions":1}}"#
                );
                rig.assert_original(true);
            } else {
                fs::remove_file(&files(&rig)[0]).unwrap();
                assert_eq!(rig.start(&Attempt::default()).await, Err(STOP), "{step}");
                child(&rig, 1, true);
                verify_files(&rig, true);
                rig.acknowledged();
            }
            let before_undo = floor_bytes(&rig);
            let outcome = rig.undo(&Attempt::default()).await.unwrap();
            assert_eq!(floor_bytes(&rig), before_undo);
            if outcome == UndoOutcome::Staged {
                rig.start_return(&Attempt::default(), AT + 1).await.unwrap();
                verify_files(&rig, true);
            }
            rig.assert_original(true);
            rig.acknowledged();
        }
    }
}

#[tokio::test]
async fn acknowledged_cleanup_never_reads_malformed_floors() {
    let rig = placed().await;
    {
        let _cut = cut_at("after acknowledgement");
        assert_eq!(rig.start(&Attempt::default()).await, Err(STOP));
    }
    damage(&rig, Damage::Malformed);
    fs::remove_dir_all(&rig.undo).unwrap();
    let bytes = floor_bytes(&rig);
    let cleanup = Attempt {
        answer: Some(&silent),
        ..Attempt::default()
    };
    rig.start(&cleanup).await.unwrap();
    assert_eq!(cleanup.counts(), (0, 0, 0));
    assert_eq!(floor_bytes(&rig), bytes);
    rig.acknowledged();
}

fn child(rig: &Rig, callbacks: usize, keep_local_name: bool) {
    struct KillOnDrop(Child);
    impl Drop for KillOnDrop {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let test = concat!(module_path!(), "::fresh_start_child");
    let mut process = KillOnDrop(
        Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                test.strip_prefix("broca_module_serve::").unwrap(),
                "--nocapture",
            ])
            .env(CHILD_ROOT, &rig.base)
            .env(CHILD_CALLBACKS, callbacks.to_string())
            .env(CHILD_LOCAL_NAME, keep_local_name.to_string())
            .spawn()
            .unwrap(),
    );
    broca_test_support::wait_until_sync("fresh transaction floor process", || {
        let status = process
            .0
            .try_wait()
            .unwrap()
            .ok_or("floor process still running")?;
        assert!(status.success(), "floor process failed: {status}");
        Ok(())
    });
}

#[tokio::test]
async fn fresh_start_child() {
    let Some(base) = std::env::var_os(CHILD_ROOT) else {
        return;
    };
    let base = PathBuf::from(base);
    let scratch = broca_test_support::scratch_root().canonicalize().unwrap();
    assert_eq!(base.parent().and_then(Path::parent), scratch.parent());
    assert!(base
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .starts_with("replacement-transaction-"));
    assert_eq!(base.canonicalize().unwrap(), base);
    let rig = Rig::at(base);
    let expected: usize = std::env::var(CHILD_CALLBACKS).unwrap().parse().unwrap();
    let keep_local_name: bool = std::env::var(CHILD_LOCAL_NAME).unwrap().parse().unwrap();
    let run = Attempt {
        project: Some(&|_| {
            verify_files(&rig, keep_local_name);
            Ok(())
        }),
        ..Attempt::default()
    };
    rig.start(&run).await.unwrap();
    assert_eq!(run.callbacks.get(), expected);
    verify_files(&rig, keep_local_name);
    rig.acknowledged();
}
