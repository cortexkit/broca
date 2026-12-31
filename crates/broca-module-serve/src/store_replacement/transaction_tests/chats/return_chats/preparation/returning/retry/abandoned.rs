use std::ffi::OsString;
use std::process::Command;

use super::*;
use crate::store_replacement::evidence::return_record::RETURN_PREVIOUS;
use crate::store_replacement::transaction_tests::{observe, Boundary};

const CHILD: &str = "BROCA_SYNTHETIC_RETURN_TRIAL_CHILD";
const CUT: &str = "BROCA_SYNTHETIC_RETURN_TRIAL_CUT";
const EXIT: i32 = 83;

mod refusals;

pub(super) fn live_receipt(rig: &Rig, work: &Path) -> PathBuf {
    owner_path(rig, work, "json")
}

#[tokio::test]
async fn return_preparation_reclaims_each_abandoned_process_copy() {
    if let Some(state) = std::env::var_os(CHILD) {
        run_child(state).await;
    }

    let store = EditedStore::new(Cipher::None, true).await;
    let rig = &store.rig;
    stage(&store).await;
    retire_service(rig, false);
    let original = rig.private().join(RETURN_PREVIOUS);
    let source = snapshot(&original);
    let live = snapshot(&rig.live());
    let before = snapshot(&rig.base);
    assert!(!source.is_empty() && !live.is_empty());
    assert!(attempts(rig).is_empty());
    let mut previous = None;
    for pass in 1..=3 {
        exit_child(rig, "settled");
        let work = attempts(rig);
        let bytes: usize = work
            .iter()
            .flat_map(|p| snapshot(p).into_values())
            .map(|b| b.len())
            .sum();
        assert_eq!(work.len(), 1, "after process exit {pass}: {bytes} bytes");
        let latest = work.into_iter().next().unwrap();
        if let Some(old) = previous.replace(latest.clone()) {
            assert_ne!(old, latest);
            assert!(!old.exists());
        }
        assert!(bytes > 0);
        assert_eq!(source, snapshot(&original));
        assert_eq!(live, snapshot(&rig.live()));
    }
    let lock = acquire(&rig.state).unwrap();
    let prepared = prepare(&lock, &store).await;
    prepared.recheck().unwrap();
    drop(prepared);
    assert!(attempts(rig).is_empty());
    assert_eq!(snapshot(&rig.base), before);
}

async fn run_child(state: OsString) -> ! {
    let state = Path::new(&state).canonicalize().unwrap();
    assert_eq!(state.file_name().unwrap(), "state");
    let base = state.parent().unwrap();
    // The parent owns the fixture. The child has a separate process scratch root.
    let parent_root = std::env::current_dir().unwrap().canonicalize().unwrap();
    let child_root = broca_test_support::scratch_root().canonicalize().unwrap();
    assert_eq!(base.parent().unwrap(), parent_root);
    assert_eq!(parent_root.parent(), child_root.parent());
    assert_ne!(parent_root, child_root);
    assert!(base
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .starts_with("replacement-transaction-"));
    let cut = std::env::var(CUT).unwrap();
    let step = match cut.as_str() {
        "unpublished" => Some("return owner temporary created"),
        "linked" => Some("return owner linked"),
        "before copy" => Some("return work before copy"),
        "partial copy" => Some("return work copying data"),
        "class removed" => Some("return work class removed"),
        "settled" => None,
        _ => panic!("unknown synthetic cut: {cut}"),
    };
    let _cut = observe(move |event, _| {
        if matches!(event, Boundary::Step(at) if Some(at) == step) {
            std::process::exit(EXIT);
        }
        Ok(())
    });
    let lock = acquire(&state).unwrap();
    let key = deployment(Cipher::None);
    let prepared = prepare_return(&lock, AT, |_| ready(Ok(settled(&key))), |_| Ok(()))
        .await
        .unwrap()
        .unwrap();
    prepared.recheck().unwrap();
    assert!(prepared.working_path().unwrap().is_dir());
    if cut == "settled" {
        std::process::exit(EXIT);
    }
    drop(prepared);
    panic!("synthetic cut {cut} was not reached");
}

fn exit_child(rig: &Rig, cut: &str) {
    let parent_root = broca_test_support::scratch_root().canonicalize().unwrap();
    assert_eq!(rig.base.parent().unwrap(), parent_root);
    let test = concat!(
        module_path!(),
        "::return_preparation_reclaims_each_abandoned_process_copy"
    );
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test.split_once("::").unwrap().1])
        .current_dir(parent_root)
        .env(CHILD, &rig.state)
        .env(CUT, cut)
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(EXIT), "synthetic cut {cut}");
}

fn owner_path(rig: &Rig, work: &Path, extension: &str) -> PathBuf {
    let attempt = work
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .strip_prefix("return-work-")
        .unwrap();
    rig.private()
        .join(format!("return-owner-{attempt}.{extension}"))
}

fn cut_work(rig: &Rig, cut: &str) -> PathBuf {
    exit_child(rig, cut);
    let mut paths = attempts(rig);
    assert_eq!(paths.len(), 1);
    paths.pop().unwrap()
}

#[tokio::test]
async fn return_preparation_reclaims_cuts_before_and_during_copy() {
    for cut in ["unpublished", "linked", "before copy", "partial copy"] {
        let store = EditedStore::new(Cipher::None, true).await;
        let rig = &store.rig;
        stage(&store).await;
        let before = snapshot(&rig.base);
        let source = snapshot(&rig.private().join(RETURN_PREVIOUS));
        let work = cut_work(rig, cut);
        let files = snapshot(&class(&work));
        let receipt = owner_path(rig, &work, "json");
        let temp = owner_path(rig, &work, "tmp");
        assert_eq!(receipt.exists(), cut != "unpublished", "{cut}");
        assert_eq!(
            temp.exists(),
            matches!(cut, "unpublished" | "linked"),
            "{cut}"
        );
        if cut == "partial copy" {
            let bytes = |files: &super::super::super::super::Files| {
                files.values().map(Vec::len).sum::<usize>()
            };
            assert!(bytes(&files) > 0 && bytes(&files) < bytes(&source));
        } else {
            assert!(files.is_empty(), "data copied at {cut}");
        }

        let lock = acquire(&rig.state).unwrap();
        let prepared = prepare(&lock, &store).await;
        assert_ne!(prepared.working_path(), Some(class(&work).as_path()));
        prepared.recheck().unwrap();
        drop(prepared);
        assert!(!receipt.exists());
        if cut == "unpublished" {
            // Partial and unattested publication cannot authorize deletion of either name.
            assert_eq!(attempts(rig).as_slice(), std::slice::from_ref(&work));
            assert!(snapshot(&work).is_empty());
            assert_eq!(fs::metadata(&temp).unwrap().len(), 0);
            fs::remove_file(temp).unwrap();
        } else {
            assert!(!temp.exists());
            assert!(attempts(rig).is_empty());
        }
        assert_eq!(snapshot(&rig.base), before);
    }
}
