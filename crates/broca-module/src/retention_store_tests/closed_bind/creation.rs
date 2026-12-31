use super::*;
use crate::store_open::{closed_position_test_hook, next_head_probe_for_test};

const CLASS: StorageClass = StorageClass::Ephemeral;

fn creating(head: &mut head::Head) {
    head.residence = Residence::Creating(head.open_log.take().unwrap().change);
}

/// Stages a newer head that the test can publish without opening an actor in the registry.
/// Both versions use the same session's log and literal identity.
async fn staged_head(
    rig: &Rig,
    key: &BindIdentity,
    version: u64,
    edit: impl FnOnce(&mut head::Head),
) -> PathBuf {
    let (bytes, _) = rig
        .runtime
        .backend(CLASS)
        .read_head(&addr(key))
        .await
        .unwrap()
        .unwrap();
    let (mut head, cipher) = head::open(&bytes, &deployment()).unwrap();
    edit(&mut head);
    let root = rig.root.join("staged-head");
    LocalBackend::new(&root)
        .write_head(&addr(key), &head::seal(&head, &cipher), None, version)
        .await
        .unwrap();
    root.join("heads").join(addr(key).0).join("head")
}

async fn check_commit_after_missing_position(retention: bool) {
    let name = if retention {
        "with-retention"
    } else {
        "no-retention"
    };
    let rig = Rig::new(name, Duration::from_secs(600)).await;
    let key = rig.key("creating");
    let stamp = stamped("owner");
    let now = rig.service.clock.now_ms();
    rig.seed(
        &key,
        &episode("first", Some(&stamp), Some(SECONDS), now),
        false,
    )
    .await;
    let version = position(&rig, CLASS, &key).await.version + 2;
    let committed = staged_head(&rig, &key, version, |_| {}).await;
    alter_head(&rig, CLASS, &key, creating).await;

    let without_retention = no_retention(&rig).await;
    let registry = if retention {
        &rig.registry
    } else {
        &without_retention
    };
    assert_eq!(
        bind(registry, &key, &stamp).await.read(),
        ClosedOwnerRead::Absent
    );
    let head = head_file(&rig, CLASS, &key);
    closed_position_test_hook::after_next_probe(move |at| {
        assert_eq!(at, None, "the physical probe found no committed position");
        std::fs::copy(committed, head).unwrap();
    });
    let raced = bind(registry, &key, &stamp).await;
    assert_eq!(
        raced.read(),
        ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::Raced)
    );
    assert_eq!(registry.slot_state(&key), None);

    let retry = bind(registry, &key, &stamp).await;
    assert_eq!(retry.read(), ClosedOwnerRead::SameOwner);
    assert_eq!(retry.stored().unwrap().position().version, version);
}

#[tokio::test]
async fn closed_bind_refuses_commit_after_missing_authorization_position() {
    check_commit_after_missing_position(false).await;
}

#[tokio::test]
async fn closed_bind_refuses_commit_after_missing_expiry_position() {
    check_commit_after_missing_position(true).await;
}

fn publish_after_expiry_head_scan(head: PathBuf, replacement: PathBuf) {
    next_head_probe_for_test(head.clone(), move || {
        // Expiry first observes this class and reads its original head. The next root scan is
        // bind's store selection, so it sees the new version without any change of class.
        next_head_probe_for_test(head.clone(), move || {
            std::fs::copy(replacement, head).unwrap();
            Ok(true)
        });
        Ok(true)
    });
}

#[tokio::test]
async fn closed_bind_refuses_commit_after_expiry_checked_absence() {
    let rig = Rig::new("expiry-checked-absence", Duration::from_secs(600)).await;
    let key = rig.key("creating");
    let stamp = stamped("owner");
    let now = rig.service.clock.now_ms();
    rig.seed(
        &key,
        &episode("first", Some(&stamp), Some(SECONDS), now),
        false,
    )
    .await;
    let version = position(&rig, CLASS, &key).await.version + 2;
    let committed = staged_head(&rig, &key, version, |_| {}).await;
    alter_head(&rig, CLASS, &key, creating).await;
    publish_after_expiry_head_scan(head_file(&rig, CLASS, &key), committed);
    assert_eq!(
        bind(&rig.registry, &key, &stamp).await.read(),
        ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::Raced)
    );
    let retry = bind(&rig.registry, &key, &stamp).await;
    assert_eq!(retry.read(), ClosedOwnerRead::SameOwner);
    assert_eq!(retry.stored().unwrap().position().version, version);
}

#[tokio::test]
async fn closed_bind_refuses_disappearing_position_in_the_same_class() {
    let rig = Rig::new("expiry-position-disappears", Duration::from_secs(600)).await;
    let key = rig.key("committed");
    let stamp = stamped("owner");
    let now = rig.service.clock.now_ms();
    rig.seed(
        &key,
        &episode("first", Some(&stamp), Some(SECONDS), now),
        false,
    )
    .await;
    let version = position(&rig, CLASS, &key).await.version + 1;
    let draft = staged_head(&rig, &key, version, creating).await;
    publish_after_expiry_head_scan(head_file(&rig, CLASS, &key), draft);
    assert_eq!(
        bind(&rig.registry, &key, &stamp).await.read(),
        ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::Raced)
    );
    assert_eq!(
        bind(&rig.registry, &key, &stamp).await.read(),
        ClosedOwnerRead::Absent
    );
}
