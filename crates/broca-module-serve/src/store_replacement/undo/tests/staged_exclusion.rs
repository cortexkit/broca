use std::cell::Cell;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::rc::Rc;

use cortexkit_restore::answer::AnswerResult;
use cortexkit_restore::call::CallKind;
use cortexkit_restore::folder::{FolderEntry, Handoff, DOCUMENT_NAME};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::rig::{plan, plan_digest, storage, Forward, Original, Rig, OLD, RUN, STOPPED};
use super::*;
use crate::store_replacement::command::{from_service, receive, stage_undo_from_service};
use crate::store_replacement::evidence::return_record::{
    RETURN_NAME, RETURN_PREVIOUS, RETURN_TEMP,
};
use crate::store_replacement::evidence::{digest_tree, read_staged_return, TreeKind, RECEIPT_NAME};
use crate::store_replacement::handoff::ENTRY;
use crate::store_replacement::transaction_tests::{
    observe, Boundary, ScopedObserver, CONFIRM_RESTORE_STEP, PROBE_RETURN_NAME,
    RESOLVE_SERVICE_FOLDER,
};

const OTHER_RUN: &str = "fixture_next_restore";

async fn stage(rig: &Rig, cut: Option<Boundary>) {
    let counts = Rc::new(Cell::new((0, 0)));
    let seen = counts.clone();
    let _observer = observe(move |event, _| {
        let (resolved, confirmed) = seen.get();
        match event {
            Boundary::Step(RESOLVE_SERVICE_FOLDER) => seen.set((resolved + 1, confirmed)),
            Boundary::Step(CONFIRM_RESTORE_STEP) => seen.set((resolved, confirmed + 1)),
            Boundary::Step("reconcile restore projections") => panic!("staging cannot project"),
            _ => (),
        }
        if cut == Some(event) {
            Err(STOPPED)
        } else {
            Ok(())
        }
    });
    let result =
        stage_undo_from_service(&rig.call(), &mut |_| Ok(()), async || Ok(rig.answer())).await;
    assert_eq!(
        result,
        cut.map_or(Ok(UndoOutcome::Staged), |_| Err(STOPPED))
    );
    assert_eq!(counts.get().1, 1, "stopped Undo must confirm its step");
    assert!(
        counts.get().0 > 0,
        "stopped Undo must check the service path"
    );
}

async fn guarded_start(rig: &Rig) {
    let before = rig.snapshot();
    let counts = Rc::new(Cell::new((0, 0)));
    let seen = counts.clone();
    let _observer = observe(move |event, _| {
        let (resolved, confirmed) = seen.get();
        match event {
            Boundary::Step(RESOLVE_SERVICE_FOLDER) => seen.set((resolved + 1, confirmed)),
            Boundary::Step(CONFIRM_RESTORE_STEP) => seen.set((resolved, confirmed + 1)),
            _ => (),
        }
        Ok(())
    });
    assert_eq!(rig.start_without_service().await, Err(DAMAGED));
    assert_eq!(counts.get(), (0, 0));
    assert!(!rig.refused().exists());
    assert_eq!(rig.snapshot(), before);
}

fn handoff(rig: &Rig, run: &str) -> std::path::PathBuf {
    let folder = if run == RUN {
        rig.backup.clone()
    } else {
        rig.base.join("other-backup")
    };
    let entry = folder.join("entry");
    fs::create_dir_all(&entry).unwrap();
    let mut row = FolderEntry::new(ENTRY, "entry");
    row.digest = Some(
        digest_tree(&entry, TreeKind::Entry, |_| Ok(()))
            .unwrap()
            .sha256,
    );
    Handoff::new(MODULE, vec![row])
        .with_restore_run(run)
        .with_undo(rig.undo.to_str().unwrap())
        .write(&folder)
        .unwrap();
    folder
}

fn command(rig: &Rig, run: &str, phase: Phase, folder: Option<&Path>) -> (Call, RestoreRunReply) {
    let (kind, phase_name) = match phase {
        Phase::Here => (CallKind::Here, "here"),
        Phase::Check => (
            CallKind::Check {
                folder: folder.unwrap().to_owned(),
            },
            "check",
        ),
        Phase::Place => (
            CallKind::TakeOver {
                folder: folder.unwrap().to_owned(),
                replace: false,
            },
            "place",
        ),
        _ => panic!("unexpected phase"),
    };
    let plan = plan();
    let mut reply = json!({
        "op":"restore.run", "state":"running", "run":run, "confirmed_at_ms":200,
        "plan_sha256":plan_digest(&plan), "plan":plan,
        "step":{"module":MODULE, "phase":phase_name, "undo":rig.undo,
            "storage":storage(&rig.state, "run-index.db")}
    });
    if let Some(folder) = folder {
        let document = fs::read(folder.join(DOCUMENT_NAME)).unwrap();
        reply["step"]["folder"] = json!(folder);
        reply["step"]["document_sha256"] = json!(format!("{:x}", Sha256::digest(document)));
    }
    let call = Call {
        kind,
        run: Some(run.into()),
        json: true,
    };
    (call, RestoreRunReply::from_value(reply).unwrap())
}

async fn refuses_without_work(call: &Call, reply: RestoreRunReply, resolutions: usize) {
    let seen = Rc::new(Cell::new(0));
    let count = seen.clone();
    let _observer = observe(move |event, _| {
        match event {
            Boundary::Step(RESOLVE_SERVICE_FOLDER) => count.set(count.get() + 1),
            Boundary::Step("reconcile restore projections") => {
                panic!("a guarded command cannot project")
            }
            _ => (),
        }
        Ok(())
    });
    let reply = Cell::new(Some(reply));
    assert_eq!(
        from_service(
            call,
            0,
            &mut |_| panic!("a guarded command cannot make progress"),
            || {
                std::future::ready(Ok(reply
                    .take()
                    .expect("only the first service answer is needed")))
            }
        )
        .await,
        Err(DAMAGED),
        "{:?}",
        call.kind
    );
    assert!(reply.take().is_none());
    assert_eq!(seen.get(), resolutions);
}

#[tokio::test]
async fn pending_return_excludes_ordinary_commands() {
    for original in [Original::Absent, Original::Nonempty] {
        for cut in [
            Some(Boundary::Record("record synced", RECEIPT_NAME)),
            Some(Boundary::Step("after original handoff")),
            None,
        ] {
            let moved = cut != Some(Boundary::Record("record synced", RECEIPT_NAME));
            if cut.is_some() && moved && original == Original::Absent {
                continue;
            }
            let rig = Rig::new(original);
            rig.forward(Forward::Installed);
            fs::write(rig.live().join("later"), b"chat edit after restore").unwrap();
            stage(&rig, cut).await;
            let record: Value =
                serde_json::from_slice(&fs::read(rig.private().join(RETURN_NAME)).unwrap())
                    .unwrap();
            assert_eq!(
                record["data"]["phase"],
                if cut.is_none() { "staged" } else { "preparing" }
            );
            assert_eq!(
                rig.private().join(RETURN_PREVIOUS).exists(),
                moved && original == Original::Nonempty
            );
            assert!(rig.sentinel().is_file());
            let other = handoff(&rig, OTHER_RUN);
            for empty in [false, true] {
                if empty {
                    fs::remove_file(rig.receipt_path()).unwrap();
                    if original == Original::Nonempty && !moved {
                        assert_eq!(fs::read(rig.previous().join("old")).unwrap(), OLD);
                    } else {
                        assert_eq!(fs::read_dir(&rig.undo).unwrap().count(), 0);
                    }
                }
                assert_commands_guarded(&rig, &other).await;
            }
        }
    }
}

async fn assert_commands_guarded(rig: &Rig, other: &Path) {
    let before = rig.snapshot();
    guarded_start(rig).await;
    refuses_without_work(&rig.call(), rig.answer(), 3).await;
    assert_eq!(rig.snapshot(), before);

    let lock = acquire_transaction_lock(&rig.state).unwrap();
    let (here, reply) = command(rig, RUN, Phase::Here, None);
    refuses_without_work(&here, reply, 0).await;
    drop(lock);
    assert_eq!(rig.snapshot(), before);

    let lock = acquire_transaction_lock(&rig.state).unwrap();
    unsolicited_here(&rig.state, true);
    drop(lock);
    assert_eq!(rig.snapshot(), before);

    for (run, folder) in [(RUN, rig.backup.as_path()), (OTHER_RUN, other)] {
        let lock = acquire_transaction_lock(&rig.state).unwrap();
        let (call, reply) = command(rig, run, Phase::Check, Some(folder));
        refuses_without_work(&call, reply, 0).await;
        drop(lock);
        assert_eq!(rig.snapshot(), before);
    }

    for (run, folder) in [(RUN, rig.backup.as_path()), (OTHER_RUN, other)] {
        let (call, reply) = command(rig, run, Phase::Place, Some(folder));
        refuses_without_work(&call, reply, 1).await;
        assert_eq!(rig.snapshot(), before);
    }
}

const HERE_CHILD_ENV: &str = "BROCA_PENDING_RETURN_HERE_CHILD";

#[tokio::test]
async fn pending_return_here_child() {
    let Some(blocked) = std::env::var_os(HERE_CHILD_ENV) else {
        return;
    };
    let call = Call::parse(["--here", "--json"]).unwrap();
    let answer = receive(&call, broca_test_support::EVENT_HANG_GUARD, 0, &mut |_| {
        panic!("here cannot make progress")
    })
    .await;
    if blocked == "yes" {
        assert_eq!(answer, Err(DAMAGED));
    } else {
        assert_eq!(answer.unwrap().result, AnswerResult::Nothing);
    }
}

fn unsolicited_here(state: &Path, blocked: bool) {
    // Override the state root in the child only. The parent can keep the lock
    // held without changing the environment of the other tests in this process.
    let (_, test) = concat!(module_path!(), "::pending_return_here_child")
        .split_once("::")
        .unwrap();
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--test-threads=1"])
        .env(crate::state_root::STATE_ROOT_ENV, state)
        .env(HERE_CHILD_ENV, if blocked { "yes" } else { "no" })
        .output()
        .unwrap();
    assert!(
        output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn pending_return_precedes_forward_startup() {
    for (forward, journal_incomplete) in [
        (Forward::Installed, false),
        (Forward::Complete, true),
        (Forward::Complete, false),
        (Forward::Acknowledged, false),
    ] {
        let rig = Rig::new(Original::Absent);
        rig.forward(forward);
        if journal_incomplete {
            // The complete service receipt is published before the journal advances.
            let mut document: Value =
                serde_json::from_slice(&fs::read(rig.journal()).unwrap()).unwrap();
            let intent = document["data"]["phase"]["complete"].take();
            document["data"]["phase"] = json!({"exchanging": intent});
            fs::write(rig.journal(), serde_json::to_vec(&document).unwrap()).unwrap();
        }
        // Stop before the sentinel or service receipt can be updated by Undo.
        stage(&rig, Some(Boundary::Record("record synced", RETURN_NAME))).await;
        assert!(rig.receipt().undo_state == UndoState::None);
        guarded_start(&rig).await;
        stage(&rig, None).await;
        guarded_start(&rig).await;
    }

    for placing in [false, true] {
        let rig = Rig::new(Original::Absent);
        rig.place();
        if placing {
            // The marker can already be published when the Placed journal write stops.
            let mut document: Value =
                serde_json::from_slice(&fs::read(rig.journal()).unwrap()).unwrap();
            document["data"]["phase"] = json!("placing");
            fs::write(rig.journal(), serde_json::to_vec(&document).unwrap()).unwrap();
        }
        fs::write(rig.private().join(RETURN_TEMP), b"partial write").unwrap();
        guarded_start(&rig).await;
    }

    let rig = Rig::new(Original::Absent);
    rig.forward(Forward::Complete);
    fs::remove_file(rig.marker()).unwrap();
    fs::remove_file(rig.sentinel()).unwrap();
    fs::write(rig.private().join(RETURN_NAME), b"unreadable record").unwrap();
    guarded_start(&rig).await;
    fs::remove_file(rig.private().join(RETURN_NAME)).unwrap();
    assert_eq!(rig.start_without_service().await, Ok(()));
    assert!(
        !rig.private().exists(),
        "ordinary acknowledged startup cleans the journal"
    );
}

#[tokio::test]
async fn pending_return_excludes_on_any_reserved_name_even_without_a_record() {
    let rig = Rig::new(Original::Absent);
    // Without the guard, a restored marker with no journal makes startup write a refusal file.
    rig.place();
    fs::remove_file(rig.journal()).unwrap();
    for name in [RETURN_NAME, RETURN_TEMP, RETURN_PREVIOUS] {
        let path = rig.private().join(name);
        fs::create_dir(&path).unwrap();
        guarded_start(&rig).await;
        let (call, reply) = command(&rig, RUN, Phase::Here, None);
        refuses_without_work(&call, reply, 0).await;
        fs::remove_dir(path).unwrap();
    }
}

#[tokio::test]
async fn pending_return_scratch_and_invalid_entries_cover_the_refusal_rows() {
    for (name, bytes) in [
        (RETURN_TEMP, Some(&b""[..])),
        (RETURN_NAME, Some(&b"malformed"[..])),
        (RETURN_TEMP, None),
        (RETURN_PREVIOUS, None),
    ] {
        let rig = Rig::new(Original::Nonempty);
        rig.forward(Forward::Installed);
        let other = handoff(&rig, OTHER_RUN);
        let path = rig.private().join(name);
        if let Some(bytes) = bytes {
            fs::write(&path, bytes).unwrap();
        } else {
            fs::create_dir(&path).unwrap();
        }
        for empty in [false, true] {
            if empty {
                fs::remove_file(rig.receipt_path()).unwrap();
            }
            let before = rig.snapshot();
            {
                let lock = acquire_transaction_lock(&rig.state).unwrap();
                assert!(matches!(read_staged_return(&lock), Err(error) if error == DAMAGED));
            }
            assert_eq!(rig.snapshot(), before);
            if empty || name != RETURN_TEMP || bytes.is_none() {
                assert_eq!(
                    stage_undo_from_service(
                        &rig.call(),
                        &mut |_| Ok(()),
                        async || Ok(rig.answer())
                    )
                    .await,
                    Err(DAMAGED),
                    "{name} with empty service receipt: {empty}"
                );
                assert_eq!(rig.snapshot(), before);
            }
            assert_commands_guarded(&rig, &other).await;
        }
    }
}

#[tokio::test]
async fn pending_return_scan_tolerates_disappearing_evidence() {
    for remove_folder in [false, true] {
        let rig = Rig::new(Original::Absent);
        fs::create_dir_all(rig.private()).unwrap();
        fs::write(rig.private().join(RETURN_TEMP), b"scratch").unwrap();
        let private = rig.private();
        let count = Rc::new(Cell::new(0));
        let scanned = count.clone();
        let _observer = observe(move |event, _| {
            if event == Boundary::Step("inspect return directory") {
                scanned.set(scanned.get() + 1);
                if remove_folder {
                    fs::remove_dir_all(&private).unwrap();
                } else {
                    fs::remove_file(private.join(RETURN_TEMP)).unwrap();
                }
            }
            Ok(())
        });
        let (call, reply) = command(&rig, RUN, Phase::Here, None);
        let reply = Cell::new(Some(reply));
        let answer = from_service(&call, 0, &mut |_| panic!(), || {
            std::future::ready(Ok(reply.take().unwrap()))
        })
        .await
        .unwrap();
        assert_eq!(count.get(), 1);
        assert_eq!(answer.result, AnswerResult::Nothing);
    }
}

#[tokio::test]
async fn pending_return_exclusion_preserves_ordinary_command_results() {
    let rig = Rig::new(Original::Absent);
    unsolicited_here(&rig.state, false);
    let (here, reply) = command(&rig, RUN, Phase::Here, None);
    let reply = Cell::new(Some(reply));
    let answer = from_service(&here, 0, &mut |_| panic!(), || {
        std::future::ready(Ok(reply.take().unwrap()))
    })
    .await
    .unwrap();
    assert_eq!(answer.result, AnswerResult::Nothing);
    assert!(!rig.state.exists());

    let folder = handoff(&rig, RUN);
    let (check, _) = command(&rig, RUN, Phase::Check, Some(&folder));
    let checked = from_service(&check, 0, &mut |_| panic!(), || {
        std::future::ready(Ok(command(&rig, RUN, Phase::Check, Some(&folder)).1))
    })
    .await
    .unwrap();
    assert_eq!(checked.result, AnswerResult::WouldPlace);
    assert_eq!(rig.start_without_service().await, Ok(()));

    let rig = Rig::new(Original::Absent);
    let folder = handoff(&rig, RUN);
    let (place, _) = command(&rig, RUN, Phase::Place, Some(&folder));
    assert!(!rig.state.exists());
    let mut first = None;
    for _ in 0..2 {
        let answer = from_service(&place, 0, &mut |_| Ok(()), || {
            std::future::ready(Ok(command(&rig, RUN, Phase::Place, Some(&folder)).1))
        })
        .await
        .unwrap();
        assert_eq!(answer.result, AnswerResult::Placed);
        if let Some(first) = &first {
            assert_eq!(&answer, first);
        } else {
            first = Some(answer);
        }
    }
    fs::write(rig.private().join(RETURN_TEMP), b"partial write").unwrap();
    let before = rig.snapshot();
    refuses_without_work(&place, command(&rig, RUN, Phase::Place, Some(&folder)).1, 1).await;
    assert_eq!(rig.snapshot(), before);
}

fn fail_return_probe_once(
    rig: &Rig,
    pass: usize,
    counts: Rc<Cell<(usize, usize, usize)>>,
) -> ScopedObserver {
    let temp = rig.private().join(RETURN_TEMP);
    observe(move |event, path| {
        let (probes, resolves, confirms) = counts.get();
        match event {
            Boundary::Step(PROBE_RETURN_NAME) if path == Some(temp.as_path()) => {
                counts.set((probes + 1, resolves, confirms));
                if probes + 1 == pass {
                    return Err(STOPPED);
                }
            }
            Boundary::Step(RESOLVE_SERVICE_FOLDER) => counts.set((probes, resolves + 1, confirms)),
            Boundary::Step(CONFIRM_RESTORE_STEP) => counts.set((probes, resolves, confirms + 1)),
            _ => (),
        }
        Ok(())
    })
}

#[tokio::test]
async fn pending_return_startup_rechecks_unreadable_names_under_lock() {
    let rig = Rig::new(Original::Absent);
    rig.forward(Forward::Complete);
    fs::remove_file(rig.marker()).unwrap();
    fs::remove_file(rig.sentinel()).unwrap();
    let temp = rig.private().join(RETURN_TEMP);
    fs::write(&temp, b"uncommitted return").unwrap();

    for pass in 1..=2 {
        // Fail the read that looks for a staged return, then fail the final
        // absence check on the ordinary startup path.
        let before = rig.snapshot();
        let counts = Rc::new(Cell::new((0, 0, 0)));
        {
            let _fault = fail_return_probe_once(&rig, pass, counts.clone());
            assert_eq!(rig.start_without_service().await, Err(STOPPED));
        }
        assert_eq!(counts.get(), (pass, 0, 0));
        assert_eq!(rig.snapshot(), before);
        assert!(!rig.refused().exists());
        if pass == 1 {
            assert_eq!(rig.start_without_service().await, Err(DAMAGED));
            fs::remove_file(&temp).unwrap();
        }
    }

    assert_eq!(rig.start_without_service().await, Ok(()));
    assert!(
        !rig.private().exists(),
        "ordinary acknowledged startup cleans the journal"
    );
}

#[tokio::test]
async fn pending_return_place_rechecks_unreadable_names_under_lock() {
    let rig = Rig::new(Original::Absent);
    let folder = handoff(&rig, RUN);
    let (place, _) = command(&rig, RUN, Phase::Place, Some(&folder));
    let answer = || std::future::ready(Ok(command(&rig, RUN, Phase::Place, Some(&folder)).1));
    assert!(!rig.private().exists());
    let placed = from_service(&place, 0, &mut |_| Ok(()), answer)
        .await
        .unwrap();
    assert_eq!(placed.result, AnswerResult::Placed);

    let temp = rig.private().join(RETURN_TEMP);
    fs::write(&temp, b"uncommitted return").unwrap();
    for (pass, error) in [(1, DAMAGED), (2, STOPPED)] {
        let before = rig.snapshot();
        let counts = Rc::new(Cell::new((0, 0, 0)));
        {
            let _fault = fail_return_probe_once(&rig, pass, counts.clone());
            assert_eq!(
                from_service(&place, 0, &mut |_| panic!(), answer).await,
                Err(error)
            );
        }
        assert_eq!(
            counts.get(),
            (2, 1, 0),
            "only the pre-lock path check may resolve the service folder"
        );
        assert_eq!(rig.snapshot(), before);
        if pass == 1 {
            fs::remove_file(&temp).unwrap();
        }
    }

    assert_eq!(
        from_service(&place, 0, &mut |_| Ok(()), answer).await,
        Ok(placed)
    );
}
