use super::*;
use crate::store_replacement::evidence::TreeKind;
use crate::store_replacement::paths::{identity, UNSAFE_PATH};
use crate::store_replacement::tree::copy_tree;

const DAMAGED: CheckError = CheckError::Refused(cortexkit_restore::answer::codes::HERE_UNREADABLE);

async fn refuse_without_changes(store: &EditedStore, expected: CheckError) {
    let lock = acquire(&store.rig.state).unwrap();
    let before = snapshot(&store.rig.base);
    let paths = attempts(&store.rig);
    let mut reports = 0;
    let result = prepare_return(
        &lock,
        AT,
        |_| ready(Ok(settled(&store.key))),
        |units| {
            assert_eq!(units, 3);
            reports += 1;
            Ok(())
        },
    )
    .await;
    assert_refused(result, expected);
    assert_eq!(reports, 1);
    assert_eq!(attempts(&store.rig), paths);
    assert_eq!(snapshot(&store.rig.base), before);
}

async fn retry_and_drop(store: &EditedStore) {
    let lock = acquire(&store.rig.state).unwrap();
    let prepared = prepare(&lock, store).await;
    assert_eq!(attempts(&store.rig).len(), 1);
    prepared.recheck().unwrap();
    drop(prepared);
    assert!(attempts(&store.rig).is_empty());
}

#[tokio::test]
async fn stale_return_ownership_refuses_equal_bytes_with_a_different_identity() {
    let store = EditedStore::new(Cipher::None, true).await;
    let rig = &store.rig;
    stage(&store).await;
    let before = snapshot(&rig.base);
    let work = cut_work(rig, "settled");
    for path in [class(&work), work.clone()] {
        let aside = rig.base.join("saved-work");
        let id = identity(&path).unwrap();
        fs::rename(&path, &aside).unwrap();
        copy_tree(&aside, &path, TreeKind::Class, |_| Ok(())).unwrap();
        assert_eq!(snapshot(&path), snapshot(&aside));
        assert_ne!(identity(&path).unwrap(), id);
        refuse_without_changes(&store, UNSAFE_PATH).await;
        fs::remove_dir_all(&path).unwrap();
        fs::rename(&aside, &path).unwrap();
    }
    retry_and_drop(&store).await;
    assert_eq!(snapshot(&rig.base), before);
}

#[tokio::test]
async fn stale_return_ownership_refuses_malformed_and_foreign_receipts() {
    let store = EditedStore::new(Cipher::None, true).await;
    let rig = &store.rig;
    stage(&store).await;
    let before = snapshot(&rig.base);
    let work = cut_work(rig, "settled");
    let receipt = owner_path(rig, &work, "json");
    let bytes = fs::read(&receipt).unwrap();
    let mut foreign: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let byte = &mut foreign["data"]["transaction"][0];
    *byte = (byte.as_u64().unwrap() ^ 1).into();
    let oversized = [vec![b' '; 1024], bytes.clone()].concat();
    for corrupted in [
        b"not an owner".to_vec(),
        oversized,
        foreign.to_string().into_bytes(),
    ] {
        fs::write(&receipt, corrupted).unwrap();
        refuse_without_changes(&store, DAMAGED).await;
    }
    fs::remove_file(&receipt).unwrap();
    fs::create_dir(&receipt).unwrap();
    refuse_without_changes(&store, UNSAFE_PATH).await;
    assert!(receipt.is_dir());
    fs::remove_dir(&receipt).unwrap();
    fs::write(&receipt, bytes).unwrap();
    retry_and_drop(&store).await;
    assert_eq!(snapshot(&rig.base), before);
}

#[tokio::test]
async fn stale_return_publication_refuses_three_links_or_a_foreign_temporary() {
    let store = EditedStore::new(Cipher::None, true).await;
    let rig = &store.rig;
    stage(&store).await;
    let before = snapshot(&rig.base);
    let work = cut_work(rig, "linked");
    let receipt = owner_path(rig, &work, "json");
    let temp = owner_path(rig, &work, "tmp");
    let extra = rig.private().join("unrelated-name");
    fs::hard_link(&receipt, &extra).unwrap();
    refuse_without_changes(&store, UNSAFE_PATH).await;
    assert_eq!(identity(&receipt).unwrap(), identity(&extra).unwrap());
    fs::remove_file(&extra).unwrap();
    fs::rename(&temp, &extra).unwrap();
    fs::copy(&receipt, &temp).unwrap();
    assert_ne!(identity(&receipt).unwrap(), identity(&temp).unwrap());
    refuse_without_changes(&store, UNSAFE_PATH).await;
    fs::remove_file(&temp).unwrap();
    fs::rename(&extra, &temp).unwrap();
    retry_and_drop(&store).await;
    assert_eq!(snapshot(&rig.base), before);
}

#[tokio::test]
async fn stale_return_cleanup_retires_only_the_original_empty_root() {
    let store = EditedStore::new(Cipher::None, true).await;
    let rig = &store.rig;
    stage(&store).await;
    let before = snapshot(&rig.base);
    let work = cut_work(rig, "class removed");
    assert_eq!(fs::read_dir(&work).unwrap().count(), 0);
    assert!(owner_path(rig, &work, "json").is_file());
    let unexpected = work.join("not-owned");
    fs::write(&unexpected, b"unrelated").unwrap();
    refuse_without_changes(&store, UNSAFE_PATH).await;
    fs::remove_file(unexpected).unwrap();
    let aside = rig.base.join("saved-empty-root");
    fs::rename(&work, &aside).unwrap();
    fs::create_dir(&work).unwrap();
    refuse_without_changes(&store, UNSAFE_PATH).await;
    assert!(work.is_dir());
    assert!(aside.is_dir());
    fs::remove_dir(&work).unwrap();
    fs::rename(aside, &work).unwrap();
    retry_and_drop(&store).await;
    assert_eq!(snapshot(&rig.base), before);
}

#[tokio::test]
async fn stale_return_cleanup_retires_a_valid_receipt_with_no_work_directory() {
    let store = EditedStore::new(Cipher::None, true).await;
    let rig = &store.rig;
    stage(&store).await;
    let before = snapshot(&rig.base);
    let work = cut_work(rig, "class removed");
    let receipt = owner_path(rig, &work, "json");
    assert!(receipt.is_file());
    fs::remove_dir(&work).unwrap();
    retry_and_drop(&store).await;
    assert!(!receipt.exists());
    assert_eq!(snapshot(&rig.base), before);
}

#[tokio::test]
async fn stale_return_cleanup_waits_for_the_outgoing_report_and_source_recheck() {
    let store = EditedStore::new(Cipher::None, true).await;
    let rig = &store.rig;
    stage(&store).await;
    let before = snapshot(&rig.base);
    let work = cut_work(rig, "settled");
    let abandoned = snapshot(&rig.base);
    let lock = acquire(&rig.state).unwrap();
    let local = rig.private().join(RETURN_PREVIOUS).join("local");
    let bytes = fs::read(&local).unwrap();
    for rejected_report in [true, false] {
        let mut reports = 0;
        let result = prepare_return(
            &lock,
            AT,
            |_| ready(Ok(settled(&store.key))),
            |_| {
                reports += 1;
                assert_eq!(attempts(rig).as_slice(), std::slice::from_ref(&work));
                if rejected_report {
                    Err(DAMAGED)
                } else {
                    fs::write(&local, b"changed at the report").unwrap();
                    Ok(())
                }
            },
        )
        .await;
        assert_refused(result, if rejected_report { STOPPED } else { DAMAGED });
        assert_eq!(reports, 1);
        fs::write(&local, &bytes).unwrap();
        assert_eq!(snapshot(&rig.base), abandoned);
    }
    drop(lock);
    retry_and_drop(&store).await;
    assert_eq!(snapshot(&rig.base), before);
}
