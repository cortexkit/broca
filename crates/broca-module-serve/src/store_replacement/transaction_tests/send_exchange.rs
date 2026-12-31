use std::cell::Cell;
use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::rc::Rc;

use cortexkit_restore::answer::codes;
use serde_json::{json, Value};

use super::rig::{snapshot, Attempt, Rig, RUN};
use super::{
    observe, Boundary, ScopedObserver, AFTER_SEND_CHECKPOINT_PUBLICATION, READ_OUTGOING_LEDGER,
    STOP,
};
use crate::store_replacement::evidence::send_pointer::{NAME as POINTER, TEMP as POINTER_TEMP};
use crate::store_replacement::evidence::{
    Evidence, ExchangeIntent, ExchangeState, JournalPhase, SendCheckpointSeal, JOURNAL_NAME,
    RECEIPT_NAME,
};
use crate::store_replacement::CheckError;

const DAMAGED: CheckError = CheckError::Refused(codes::HERE_UNREADABLE);
const UNSAFE: CheckError = CheckError::Refused(codes::NO_DESTINATION);
const ORPHAN_NAME: &str = "00000000000000000000000000000001.tmp";

async fn placed() -> Rig {
    let rig = Rig::new(true);
    rig.seal();
    rig.place().await.unwrap();
    fs::create_dir(rig.state.join("restore-sends")).unwrap();
    rig
}

fn interrupt(target: Boundary) -> (ScopedObserver, Rc<Cell<usize>>) {
    let hits = Rc::new(Cell::new(0));
    let seen = hits.clone();
    let guard = observe(move |at, _| {
        if at == target {
            seen.set(seen.get() + 1);
            return Err(STOP);
        }
        Ok(())
    });
    (guard, hits)
}

async fn stop_start(rig: &Rig, at: Boundary) {
    let (guard, hits) = interrupt(at);
    let result = rig.start(&Attempt::default()).await;
    drop(guard);
    assert_eq!((hits.get(), result), (1, Err(STOP)), "{at:?}");
}

fn checkpoint_file(rig: &Rig, seal: &SendCheckpointSeal) -> PathBuf {
    rig.state
        .join(format!("restore-sends/{:032x}.bin", seal.exchange().get()))
}

fn checkpoint_files(rig: &Rig) -> Vec<PathBuf> {
    match fs::read_dir(rig.state.join("restore-sends")) {
        Ok(entries) => entries.map(|entry| entry.unwrap().path()).collect(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(error) => panic!("reading checkpoint directory: {error}"),
    }
}

pub(super) fn assert_completed(rig: &Rig) {
    rig.acknowledged();
    assert!(rig.previous().is_dir());
    assert!(rig.live().is_dir());
    let ExchangeState::Complete(intent) = rig.receipt().exchange else {
        panic!("expected a complete receipt");
    };
    let lock = crate::state_root_lock::acquire(&rig.state).unwrap();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let pointer = evidence.read_send_pointer().unwrap().unwrap();
    let seal = pointer.seal().unwrap();
    assert_eq!(seal, &intent.send_checkpoint);
    assert_eq!(checkpoint_files(rig), [checkpoint_file(rig, seal)]);
    assert!(!rig.state.join(POINTER_TEMP).exists());
    evidence.reopen_send_checkpoint(seal).unwrap();
}

#[tokio::test]
async fn checkpoint_and_pointer_cuts_restart_without_an_orphan() {
    for boundary in [
        Boundary::Step("send checkpoint temporary created"),
        Boundary::Step("send checkpoint partial write"),
        Boundary::Step("send checkpoint file synced"),
        Boundary::Step("send checkpoint linked"),
        Boundary::Step("send checkpoint link synced"),
        Boundary::Step("send checkpoint temporary unlinked"),
        Boundary::Step("send checkpoint unlink synced"),
        Boundary::Step(AFTER_SEND_CHECKPOINT_PUBLICATION),
        Boundary::Step("intent receipt synced"),
        Boundary::Step("intent journal synced"),
        Boundary::Step("before saving original"),
        Boundary::Step("after saving original"),
        Boundary::Step("before installing candidate"),
        Boundary::Step("after installing candidate"),
        Boundary::Step("after installed callback"),
        Boundary::Record("temporary created", POINTER),
        Boundary::Record("temporary written", POINTER),
        Boundary::Record("temporary synced", POINTER),
        Boundary::Record("record renamed", POINTER),
        Boundary::Record("record synced", POINTER),
        Boundary::Step("after complete receipt"),
        Boundary::Step("after complete journal"),
        Boundary::Step("after sentinel unlink"),
        Boundary::Step("after sentinel removal"),
        Boundary::Step("after acknowledgement"),
    ] {
        let rig = placed().await;
        stop_start(&rig, boundary).await;
        let next = Attempt::default();
        if matches!(
            boundary,
            Boundary::Step("send checkpoint linked" | "send checkpoint link synced")
        ) {
            rig.assert_original(true);
            assert!(!rig.state.join(POINTER).exists());
            assert_eq!(checkpoint_files(&rig).len(), 2);
        }
        let retry_prepares = matches!(rig.journal().phase, JournalPhase::Placed);
        let _observer = observe(move |at, _| {
            if !retry_prepares {
                assert!(!matches!(
                    at,
                    Boundary::Step(READ_OUTGOING_LEDGER | "send checkpoint temporary created")
                ));
            }
            Ok(())
        });
        rig.start(&next)
            .await
            .unwrap_or_else(|error| panic!("{boundary:?}: {error:?}"));
        assert_eq!(
            next.key_requests.get(),
            usize::from(retry_prepares),
            "{boundary:?}"
        );
        assert_completed(&rig);
    }
}

#[tokio::test]
async fn restart_after_checkpoint_cleanup_finishes_with_only_the_new_checkpoint() {
    for boundary in [
        "unreferenced send checkpoint removed",
        "unreferenced send checkpoint removal synced",
    ] {
        for pair in [false, true] {
            let rig = placed().await;
            if pair {
                stop_start(&rig, Boundary::Step("send checkpoint linked")).await;
            } else {
                fs::write(rig.state.join("restore-sends").join(ORPHAN_NAME), b"orphan").unwrap();
            }
            stop_start(&rig, Boundary::Step(boundary)).await;
            assert!(matches!(rig.journal().phase, JournalPhase::Placed));
            rig.assert_original(true);
            let files = checkpoint_files(&rig);
            assert_eq!(files.len(), usize::from(pair));
            if pair {
                assert_eq!(files[0].extension().unwrap(), "bin");
            }
            rig.start(&Attempt::default()).await.unwrap();
            assert_completed(&rig);
        }
    }
}

fn exchanging(rig: &Rig) -> ExchangeIntent {
    let JournalPhase::Exchanging(intent) = rig.journal().phase else {
        panic!("expected a committed exchange intent");
    };
    assert!(matches!(rig.receipt().exchange, ExchangeState::Exchanging(saved) if saved == intent));
    intent
}

type ClassContents = BTreeMap<String, Vec<u8>>;

fn class_state(rig: &Rig, intent: &ExchangeIntent) -> [Option<ClassContents>; 3] {
    [
        rig.live(),
        rig.previous(),
        rig.private().join(&intent.candidate),
    ]
    .map(|path| path.is_dir().then(|| snapshot(&path)))
}

async fn assert_resume_refuses(rig: &Rig, intent: &ExchangeIntent) {
    let before = class_state(rig, intent);
    let attempt = Attempt::default();
    assert_eq!(rig.start(&attempt).await, Err(DAMAGED));
    assert_eq!(
        (attempt.key_requests.get(), attempt.callbacks.get()),
        (0, 0)
    );
    assert_eq!(class_state(rig, intent), before);
    assert!(!rig.state.join(POINTER).exists());
}

#[tokio::test]
async fn resume_refuses_missing_truncated_or_foreign_checkpoint_before_any_further_rename() {
    let other = placed().await;
    stop_start(&other, Boundary::Step("intent journal synced")).await;
    let foreign = fs::read(checkpoint_file(&other, &exchanging(&other).send_checkpoint)).unwrap();
    for boundary in ["before saving original", "after saving original"] {
        for damage in ["missing", "truncated", "foreign"] {
            let rig = placed().await;
            stop_start(&rig, Boundary::Step(boundary)).await;
            let intent = exchanging(&rig);
            let path = checkpoint_file(&rig, &intent.send_checkpoint);
            match damage {
                "missing" => fs::remove_file(path).unwrap(),
                "truncated" => fs::write(path, &foreign[..20]).unwrap(),
                "foreign" => fs::write(path, &foreign).unwrap(),
                _ => unreachable!(),
            }
            assert_resume_refuses(&rig, &intent).await;
        }
    }
}

#[tokio::test]
async fn fresh_install_reopens_the_checkpoint_after_its_last_confirmation() {
    let rig = placed().await;
    let confirm = |ordinal, _: &mut Value| {
        if ordinal == 1 {
            let files = checkpoint_files(&rig);
            assert_eq!(files.len(), 1);
            fs::remove_file(&files[0]).unwrap();
        }
        Ok(())
    };
    let attempt = Attempt {
        answer: Some(&confirm),
        ..Attempt::default()
    };
    assert_eq!(rig.start(&attempt).await, Err(DAMAGED));
    assert_eq!(attempt.counts(), (2, 1, 0));
    rig.assert_original(true);
    let intent = exchanging(&rig);
    assert!(rig.private().join(&intent.candidate).is_dir());
    assert!(!rig.state.join(POINTER).exists());
}

#[tokio::test]
async fn resume_refuses_a_required_or_changed_seal_member_even_when_both_records_agree() {
    for member in [
        "seal missing",
        "previous missing",
        "previous",
        "addresses",
        "binding",
    ] {
        let rig = placed().await;
        stop_start(&rig, Boundary::Step("intent journal synced")).await;
        let intent = exchanging(&rig);
        for (path, field) in [
            (rig.undo.join(RECEIPT_NAME), "exchange"),
            (rig.private().join(JOURNAL_NAME), "phase"),
        ] {
            let mut record: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
            let exchange = &mut record["data"][field]["exchanging"];
            let seal = &mut exchange["send_checkpoint"];
            match member {
                "seal missing" => {
                    exchange.as_object_mut().unwrap().remove("send_checkpoint");
                }
                "previous missing" => {
                    seal.as_object_mut().unwrap().remove("previous");
                }
                "previous" => {
                    seal[member] = json!({
                        "exchange": "00000000000000000000000000000001",
                        "commitment": "e".repeat(64),
                    })
                }
                _ => seal[member] = json!("e".repeat(64)),
            }
            fs::write(path, serde_json::to_vec(&record).unwrap()).unwrap();
        }
        assert_resume_refuses(&rig, &intent).await;
    }
}

#[tokio::test]
async fn unrelated_pointer_is_refused_before_first_rename_and_again_before_publication() {
    let other = placed().await;
    other.start(&Attempt::default()).await.unwrap();
    let pointer = fs::read(other.state.join(POINTER)).unwrap();
    for after_rename in [false, true] {
        let rig = placed().await;
        let original = snapshot(&rig.live());
        let mutate = || fs::write(rig.state.join(POINTER), &pointer).unwrap();
        let confirm = |ordinal, _: &mut Value| {
            if !after_rename && ordinal == 1 {
                mutate();
            }
            Ok(())
        };
        let project = |_| {
            if after_rename {
                mutate();
            }
            Ok(())
        };
        let attempt = Attempt {
            answer: Some(&confirm),
            project: Some(&project),
            ..Attempt::default()
        };
        assert_eq!(rig.start(&attempt).await, Err(DAMAGED));
        assert_eq!(attempt.counts(), (2, 1, usize::from(after_rename)));
        let intent = exchanging(&rig);
        assert_eq!(fs::read(rig.state.join(POINTER)).unwrap(), pointer);
        assert_eq!(rig.previous().is_dir(), after_rename);
        assert_eq!(
            rig.private().join(&intent.candidate).is_dir(),
            !after_rename
        );
        let old = if after_rename {
            rig.previous()
        } else {
            rig.live()
        };
        assert_eq!(snapshot(&old), original);
    }
}

#[tokio::test]
async fn completed_journal_without_a_pointer_is_refused_without_acknowledgement() {
    let rig = placed().await;
    stop_start(&rig, Boundary::Step("after complete journal")).await;
    let JournalPhase::Complete(intent) = rig.journal().phase else {
        panic!("expected a complete journal before acknowledgement");
    };
    assert!(matches!(rig.receipt().exchange, ExchangeState::Complete(saved) if saved == intent));
    let before = class_state(&rig, &intent);
    fs::remove_file(rig.state.join(POINTER)).unwrap();
    let _observe = observe(|point, _| {
        assert_ne!(point, Boundary::Step("after acknowledgement"));
        Ok(())
    });
    let retry = Attempt::default();
    assert_eq!(rig.start(&retry).await, Err(DAMAGED));
    assert_eq!(retry.counts(), (1, 0, 0));
    assert!(rig.marker().is_file());
    assert!(rig.sentinel().is_file());
    assert!(rig.refused().is_file());
    assert!(matches!(rig.journal().phase, JournalPhase::Complete(saved) if saved == intent));
    assert_eq!(class_state(&rig, &intent), before);
    assert!(!rig.state.join(POINTER).exists());
}

#[tokio::test]
async fn checkpoint_damaged_at_the_callback_cut_is_not_published() {
    for remove in [false, true] {
        let rig = placed().await;
        let original = snapshot(&rig.live());
        let state = rig.state.clone();
        let hits = Rc::new(Cell::new(0));
        let seen = hits.clone();
        let cut = observe(move |point, _| {
            if point == Boundary::Step("after installed callback") {
                seen.set(seen.get() + 1);
                assert!(!state.join(POINTER).exists());
                let mut files = fs::read_dir(state.join("restore-sends"))
                    .unwrap()
                    .map(|entry| entry.unwrap().path());
                let checkpoint = files.next().expect("intent's checkpoint");
                assert!(files.next().is_none());
                if remove {
                    fs::remove_file(checkpoint).unwrap();
                } else {
                    let mut bytes = fs::read(&checkpoint).unwrap();
                    bytes[0] ^= 1;
                    fs::write(checkpoint, bytes).unwrap();
                }
            }
            Ok(())
        });
        let attempt = Attempt::default();
        assert_eq!(rig.start(&attempt).await, Err(DAMAGED), "remove={remove}");
        drop(cut);
        assert_eq!(hits.get(), 1);
        assert_eq!(attempt.counts(), (2, 1, 1));
        assert!(!rig.state.join(POINTER).exists());
        let intent = exchanging(&rig);
        assert!(!rig.private().join(&intent.candidate).exists());
        assert_eq!(snapshot(&rig.previous()), original);
        assert!(rig.live().is_dir());
        assert!(rig.marker().is_file());
        assert!(rig.sentinel().is_file());
    }
}

#[tokio::test]
async fn damaged_pointer_refuses_before_the_key_request_and_before_cleanup() {
    for damage in ["directory", "invalid json", "version", "unknown member"] {
        let rig = placed().await;
        let pointer = rig.state.join(POINTER);
        let orphan = rig.state.join("restore-sends").join(ORPHAN_NAME);
        fs::write(&orphan, b"left alone").unwrap();
        match damage {
            "directory" => fs::create_dir(pointer).unwrap(),
            "invalid json" => fs::write(pointer, b"{").unwrap(),
            _ => {
                let mut record =
                    json!({"version":1,"exchanged_at_ms":0,"seal":SendCheckpointSeal::fixture()});
                if damage == "version" {
                    record["version"] = json!(2);
                } else {
                    record["extra"] = json!(null);
                }
                fs::write(pointer, serde_json::to_vec(&record).unwrap()).unwrap();
            }
        }
        let attempt = Attempt::default();
        assert_eq!(rig.start(&attempt).await, Err(DAMAGED), "{damage}");
        assert_eq!(attempt.counts(), (1, 0, 0));
        assert_eq!(fs::read(orphan).unwrap(), b"left alone");
        assert!(matches!(rig.journal().phase, JournalPhase::Placed));
        rig.assert_original(true);
    }
}

#[tokio::test]
async fn unreadable_receipt_or_journal_prevents_every_checkpoint_removal() {
    for damaged_record in [RECEIPT_NAME, JOURNAL_NAME] {
        let rig = placed().await;
        let orphan = rig.state.join("restore-sends").join(ORPHAN_NAME);
        fs::write(&orphan, b"orphan").unwrap();
        let parent = if damaged_record == RECEIPT_NAME {
            &rig.undo
        } else {
            &rig.private()
        };
        fs::write(parent.join(damaged_record), b"unreadable intent").unwrap();
        let attempt = Attempt::default();
        assert_eq!(rig.start(&attempt).await, Err(DAMAGED));
        assert_eq!(attempt.counts(), (0, 0, 0));
        assert_eq!(fs::read(orphan).unwrap(), b"orphan");
        rig.assert_original(true);
    }
}

#[tokio::test]
async fn cleanup_removes_exact_unreferenced_names_only_in_the_checkpoint_folder() {
    let rig = placed().await;
    let orphan = rig.state.join("restore-sends").join(ORPHAN_NAME);
    fs::write(&orphan, b"orphan temp").unwrap();
    let bin = rig
        .state
        .join("restore-sends/00000000000000000000000000000000.bin");
    fs::write(&bin, b"orphan bin").unwrap();
    let other = rig.state.join("not-at-the-root");
    fs::create_dir(&other).unwrap();
    let kept = [
        other.join(ORPHAN_NAME),
        rig.state
            .join("restore-sends/000000000000000000000000000000A1.bin"),
        rig.state
            .join("restore-sends/000000000000000000000000000000b1.bak"),
        rig.state
            .join("restore-sends/000000000000000000000000000002a.bin"),
    ];
    for path in &kept {
        fs::write(path, b"unrelated").unwrap();
    }
    rig.start(&Attempt::default()).await.unwrap();
    for path in kept {
        assert_eq!(fs::read(path).unwrap(), b"unrelated");
    }
    assert!(!orphan.exists());
    assert!(!bin.exists());
    rig.acknowledged();
}

async fn assert_cleanup_unsafe(rig: &Rig) {
    let orphan = rig.state.join("restore-sends").join(ORPHAN_NAME);
    fs::write(&orphan, b"safe but unreferenced").unwrap();
    let attempt = Attempt::default();
    assert_eq!(rig.start(&attempt).await, Err(UNSAFE));
    assert_eq!(attempt.counts(), (1, 0, 0));
    assert_eq!(fs::read(orphan).unwrap(), b"safe but unreferenced");
    rig.assert_original(true);
}

#[tokio::test]
async fn cleanup_refuses_and_leaves_linked_files_and_directories() {
    let link_rig = placed().await;
    let file = link_rig.state.join("other-name");
    let link = link_rig
        .state
        .join("restore-sends/11111111111111111111111111111111.bin");
    fs::write(&file, b"linked").unwrap();
    fs::hard_link(&file, &link).unwrap();
    assert_cleanup_unsafe(&link_rig).await;
    assert_eq!(fs::read(file).unwrap(), b"linked");
    assert_eq!(fs::read(link).unwrap(), b"linked");

    let dir_rig = placed().await;
    let dir = dir_rig
        .state
        .join("restore-sends/11111111111111111111111111111111.tmp");
    fs::create_dir(&dir).unwrap();
    assert_cleanup_unsafe(&dir_rig).await;
    assert!(dir.is_dir());
}

#[tokio::test]
async fn cleanup_refuses_different_inodes_extra_links_and_a_pointer_named_pair() {
    const ID: &str = "11111111111111111111111111111111";
    for pair in [
        "different files",
        "different IDs",
        "three links",
        "named by pointer",
    ] {
        let rig = placed().await;
        let temp = rig.state.join(format!("restore-sends/{ID}.tmp"));
        let bin_id = if pair == "different IDs" {
            "22222222222222222222222222222222"
        } else {
            ID
        };
        let bin = rig.state.join(format!("restore-sends/{bin_id}.bin"));
        let alias = rig.state.join("outside-checkpoint-pair");
        fs::write(&temp, b"temporary").unwrap();
        if pair == "different files" {
            fs::write(&bin, b"committed").unwrap();
            fs::hard_link(&temp, &alias).unwrap();
        } else {
            fs::hard_link(&temp, &bin).unwrap();
            if pair == "three links" {
                fs::hard_link(&temp, &alias).unwrap();
            } else if pair == "named by pointer" {
                let mut seal = serde_json::to_value(SendCheckpointSeal::fixture()).unwrap();
                seal["exchange"] = json!(ID);
                let pointer = json!({"version":1,"exchanged_at_ms":0,"seal":seal});
                fs::write(
                    rig.state.join(POINTER),
                    serde_json::to_vec(&pointer).unwrap(),
                )
                .unwrap();
            }
        }
        let bin_before = fs::read(&bin).unwrap();
        assert_cleanup_unsafe(&rig).await;
        assert_eq!(fs::read(&temp).unwrap(), b"temporary", "{pair}");
        assert_eq!(fs::read(&bin).unwrap(), bin_before, "{pair}");
        if matches!(pair, "different files" | "three links") {
            assert_eq!(fs::read(alias).unwrap(), b"temporary", "{pair}");
        }
    }
}

#[tokio::test]
async fn cleanup_keeps_the_pair_named_only_by_the_receipt_intent() {
    let rig = placed().await;
    stop_start(&rig, Boundary::Step("intent receipt synced")).await;
    assert!(matches!(rig.journal().phase, JournalPhase::Placed));
    let ExchangeState::Exchanging(intent) = rig.receipt().exchange else {
        panic!("expected the receipt to be ahead of the journal");
    };
    let bin = checkpoint_file(&rig, &intent.send_checkpoint);
    let temp = bin.with_extension("tmp");
    let bytes = fs::read(&bin).unwrap();
    fs::hard_link(&bin, &temp).unwrap();

    let lock = crate::state_root_lock::acquire(&rig.state).unwrap();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    assert_eq!(evidence.read_send_pointer().unwrap(), None);
    let undo = evidence.undo(&rig.undo).unwrap();
    assert_eq!(evidence.clean_send_checkpoints(&undo), Err(UNSAFE));
    assert_eq!(fs::read(bin).unwrap(), bytes);
    assert_eq!(fs::read(temp).unwrap(), bytes);
}

#[tokio::test]
async fn cleanup_and_resume_never_remove_a_pair_named_by_an_intent() {
    let rig = placed().await;
    stop_start(&rig, Boundary::Step("intent journal synced")).await;
    let intent = exchanging(&rig);
    let bin = checkpoint_file(&rig, &intent.send_checkpoint);
    let temp = bin.with_extension("tmp");
    fs::hard_link(&bin, &temp).unwrap();
    {
        let lock = crate::state_root_lock::acquire(&rig.state).unwrap();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        let undo = evidence.undo(&rig.undo).unwrap();
        assert_eq!(evidence.clean_send_checkpoints(&undo), Err(UNSAFE));
    }
    assert_resume_refuses(&rig, &intent).await;
    assert_eq!(fs::read(&bin).unwrap(), fs::read(&temp).unwrap());
}

#[cfg(unix)]
#[tokio::test]
async fn cleanup_refuses_a_symbolic_link_without_following_it() {
    let rig = placed().await;
    let target = rig.backup.join("external-target");
    let link = rig
        .state
        .join("restore-sends/11111111111111111111111111111111.bin");
    fs::write(&target, b"target bytes").unwrap();
    std::os::unix::fs::symlink(&target, &link).unwrap();
    assert_cleanup_unsafe(&rig).await;
    assert_eq!(fs::read_link(link).unwrap(), target);
    assert_eq!(fs::read(target).unwrap(), b"target bytes");
}

#[tokio::test]
async fn stopped_undo_does_not_remove_the_checkpoint_or_pointer() {
    for boundary in ["intent journal synced", "after complete receipt"] {
        let rig = placed().await;
        stop_start(&rig, Boundary::Step(boundary)).await;
        let pointer = rig.state.join(POINTER);
        let published = pointer.is_file().then(|| fs::read(&pointer).unwrap());
        let files = checkpoint_files(&rig);
        assert_eq!(files.len(), 1);
        let checkpoint = fs::read(&files[0]).unwrap();
        use crate::store_replacement::command::UndoOutcome;
        let outcome = rig.undo(&Attempt::default()).await.unwrap();
        if boundary == "after complete receipt" {
            assert_eq!(outcome, UndoOutcome::Staged);
            assert!(rig.sentinel().is_file());
        } else {
            assert_eq!(outcome, UndoOutcome::Completed);
            rig.acknowledged();
            rig.assert_original(true);
        }
        assert_eq!(
            pointer.is_file().then(|| fs::read(&pointer).unwrap()),
            published
        );
        assert_eq!(checkpoint_files(&rig), files);
        assert_eq!(fs::read(&files[0]).unwrap(), checkpoint);
    }
}
