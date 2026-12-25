//! What `session.restore_from_backup` does with a session that was left.
use super::*;
use broca_module::registry::store_restore::StoreRestorer as _;
use broca_module::store_open::StoreSlot;
use broca_module_serve::store_restore::StoreRestore;

/// The files that hold the session itself, without the lists it is noted in.
fn files(rig: &Rig, session: &BindIdentity) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = rig.stored(session);
    files.retain(|file, _| {
        let holds = |name: std::path::Component| {
            ["heads", "logs", "objects"]
                .iter()
                .any(|kind| name.as_os_str() == *kind)
        };
        file.components().any(holds)
    });
    files
}

/// What the restore says of `session` on a computer whose files are those in `from`, without the file
/// `lacking`, and whether it changed any. With `left`, the session has the mark that it was left.
async fn restored(
    from: &Rig,
    session: &BindIdentity,
    lacking: &std::path::Path,
    left: bool,
) -> (Value, bool) {
    let here = root("part-restored-at");
    copy_tree(&from.root, &here);
    std::fs::remove_file(here.join(lacking)).unwrap();
    if !left {
        left::remove_left(&here, &addr(session).0).unwrap();
    }
    let rig = rig(here, from.door.clone(), deployment_key()).await;
    let slot = StoreSlot::loaded(rig.registry.store_runtime().unwrap());
    let leases = Arc::new(broca_core::FileLeaseStore::new(rig.root.join("leases")));
    let registry = rig.registry.as_ref().clone();
    let restore = StoreRestore::new(registry, &rig.root, Arc::new(slot), leases);
    let before = files(&rig, session);
    let report = restore.restore_from_backup(session, false).await.unwrap();
    let changed = files(&rig, session) != before;
    (report["sessions"][0].clone(), changed)
}

/// A backup that lacks a file of a session makes the restore go back to an older state of it. The
/// chat that needs a session which was left would then miss messages, and nobody would say so.
#[tokio::test]
async fn a_session_that_was_left_is_not_taken_back_to_an_older_state() {
    let chat = switched("part-restored").await;
    let mut repairable = 0;
    for file in files(&chat.away, &chat.lived).into_keys() {
        let lacking = file.strip_prefix(&chat.away.root).unwrap();
        if lacking.components().any(|name| name.as_os_str() == "heads") {
            continue;
        }
        let at = lacking.display();
        let (report, changed) = restored(&chat.away, &chat.lived, lacking, true).await;
        assert!(!changed, "{at}: {report}");
        // Without the mark, the restore repairs the session where it can.
        let (goes_on, changed) = restored(&chat.away, &chat.lived, lacking, false).await;
        if changed {
            repairable += 1;
            assert_eq!(report["outcome"], "refused", "{at}: {goes_on}");
            let reason = report["reason"].as_str().unwrap();
            assert!(reason.contains("files of it are missing"), "{at}: {reason}");
        }
    }
    assert!(repairable > 0, "no file whose loss is repaired");
}
