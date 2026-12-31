use std::collections::BTreeMap;
use std::path::Path;

use broca_session_store::record::{ChangeIntent, ChangeKind};
use broca_session_store::session::SessionError;

use super::*;

#[tokio::test]
async fn closed_bind_operation_never_finishes_a_creation_substituted_after_planning() {
    let rig = Rig::new("closed-bind-substituted-draft", Duration::from_secs(600)).await;
    let key = rig.key("closed");
    let stamp = stamped("owner");
    seed(&rig, CLASS, &key, &stamp, Some(old(false)), None).await;
    let auth = bind(&rig.registry, &key, &stamp).await;
    let at = auth.stored().unwrap().position();
    let backend = rig.runtime.backend(CLASS);
    let (sealed, version) = backend.read_head(&addr(&key)).await.unwrap().unwrap();
    let (mut draft, cipher) = head::open(&sealed, &deployment()).unwrap();
    assert_eq!(version, at.version);
    draft.residence = Residence::Creating(draft.open_log.take().unwrap().change);
    draft.next_seq = 1;

    // Keep the address, session identity and version. The guarded read must see the draft
    // rather than relying on a version change to notice the substitution.
    let path = head_file(&rig, CLASS, &key);
    let bytes = std::fs::read(&path).unwrap();
    let mut draft_bytes = bytes.strip_suffix(sealed.as_slice()).unwrap().to_vec();
    draft_bytes.extend(head::seal(&draft, &cipher));
    let mut expected = files(&rig);
    assert!(expected.insert(path.clone(), draft_bytes.clone()).is_some());
    rig.runtime
        .closed_payer_test
        .cut(Probe::BeforeHeadRead, move || {
            std::fs::write(path, draft_bytes).unwrap();
        });

    assert_guarded_refusal(&rig, &key, &stamp, auth, false).await;
    assert!(
        Session::stored_position(&rig.runtime.backend(CLASS), &addr(&key), &deployment())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(files(&rig), expected);
}

#[tokio::test]
async fn closed_bind_operation_cached_change_rechecks_corruption_below_the_durable_bound() {
    use super::super::super::ledger_deadline::message;

    let rig = Rig::new("closed-bind-corrupt-proof", Duration::from_secs(600)).await;
    let key = rig.key("closed");
    let stamp = stamped("owner");
    seed(&rig, CLASS, &key, &stamp, Some(old(false)), None).await;
    let backend = rig.runtime.backend(CLASS);
    let mut writer = Session::load(&backend, addr(&key), &triple(&key), &deployment())
        .await
        .unwrap();
    writer
        .append(&message(1, ENDED_MS, 10), true)
        .await
        .unwrap();
    let (_, synced) = writer.open_log();
    writer.close().await.unwrap();
    let auth = bind(&rig.registry, &key, &stamp).await;
    let at = auth.stored().unwrap().position();
    drop(auth);

    // Close records the last synchronization point. Damage bytes in the message batch before
    // that point without moving the head or extending the log.
    let offset = usize::try_from(synced).unwrap() - 20;
    let log = log_file(&rig, CLASS, &key, at.log);
    let mut damaged = std::fs::read(&log).unwrap();
    damaged[offset] ^= 0x40;
    std::fs::write(log, damaged).unwrap();
    assert_eq!(position(&rig, CLASS, &key).await, at);
    let expected = files(&rig);
    assert!(matches!(
        Session::view(backend, addr(&key), &triple(&key), &deployment()).await,
        Err(SessionError::Corrupt { at, durable_bound }) if at < durable_bound
    ));

    rig.runtime.closed_payer_test.take_probes();
    let before = reads(&rig);
    let cached = bind(&rig.registry, &key, &stamp).await;
    assert_eq!(delta(before, reads(&rig)).1, 0);
    assert!(!rig
        .runtime
        .closed_payer_test
        .take_probes()
        .contains(&Probe::ProjectionSlot));
    assert_eq!(cached.read(), ClosedOwnerRead::SameOwner);
    assert_eq!(cached.stored().unwrap().position(), at);
    assert_guarded_refusal(&rig, &key, &stamp, cached, true).await;
    assert_eq!(files(&rig), expected);

    let cold = no_retention(&rig).await;
    let ordinary = cold
        .bind_adoption_refusal_with_owner(&key, Some(&stamp.scope.owner), &stamp)
        .await
        .unwrap_err();
    let candidate = cold
        .bind_adoption_refusal_closed(&key, Some(&stamp.scope.owner), &stamp, observe(&cold, &key))
        .await
        .err()
        .unwrap();
    assert!(
        matches!(&ordinary, crate::serve::ServeError::Open(message, Some(broca_protocol::ErrorClass::Transient))
        if message.contains("session history unreadable"))
    );
    assert_eq!(candidate.to_string(), ordinary.to_string());
    assert!(cold.slot_state(&key).is_none());
    assert_eq!(files(&rig), expected);
}

#[tokio::test]
async fn closed_bind_operation_cached_change_never_repairs_after_its_guarded_read() {
    use super::super::super::ledger_deadline::message;

    let rig = Rig::new("closed-bind-repair-proof", Duration::from_secs(600)).await;
    let key = rig.key("closed");
    let stamp = stamped("owner");
    seed(&rig, CLASS, &key, &stamp, Some(old(false)), None).await;
    let mut writer = Session::load(
        rig.runtime.backend(CLASS),
        addr(&key),
        &triple(&key),
        &deployment(),
    )
    .await
    .unwrap();
    let (_, synced) = writer.open_log();
    writer
        .append(&message(1, ENDED_MS, 10), false)
        .await
        .unwrap();
    drop(writer);
    let auth = bind(&rig.registry, &key, &stamp).await;
    let at = auth.stored().unwrap().position();
    assert!(auth.stored().unwrap().complete_tail());

    // Break the unsynced message's frame without changing the earlier durable records, the
    // head version or the log length.
    let log = log_file(&rig, CLASS, &key, at.log);
    let mut damaged = std::fs::read(&log).unwrap();
    damaged[usize::try_from(synced).unwrap() + 60] ^= 0x40;
    std::fs::write(log, damaged).unwrap();
    assert_eq!(position(&rig, CLASS, &key).await, at);
    assert!(matches!(
        Session::view(
            rig.runtime.backend(CLASS),
            addr(&key),
            &triple(&key),
            &deployment()
        )
        .await,
        Err(SessionError::NeedsRecovery)
    ));
    let expected = files(&rig);
    assert_guarded_refusal(&rig, &key, &stamp, auth, true).await;
    assert_eq!(files(&rig), expected);
}

#[tokio::test]
async fn closed_bind_operation_refuses_an_open_change_without_cleaning_its_files() {
    let rig = Rig::new("closed-bind-open-change", Duration::from_secs(600)).await;
    let key = rig.key("closed");
    let stamp = stamped("owner");
    let change = Id128([42; 16]);
    seed(
        &rig,
        CLASS,
        &key,
        &stamp,
        Some(old(false)),
        Some(Record::ChangeIntent(ChangeIntent {
            change,
            kind: ChangeKind::LedgerSeal,
            cut: None,
        })),
    )
    .await;
    let backend = rig.runtime.backend(CLASS);
    let at = position(&rig, CLASS, &key).await;
    backend
        .create_log(&addr(&key), &change, at.version)
        .await
        .unwrap();
    let object = format!("{}/unfinished", broca_session_store::codec::hex(&change.0));
    backend
        .put_object(
            &addr(&key),
            &object,
            b"unfinished change object",
            at.version,
        )
        .await
        .unwrap();
    let view = Session::view(backend, addr(&key), &triple(&key), &deployment())
        .await
        .unwrap();
    assert_eq!(view.operations.open_change, Some(change));
    assert_eq!(view.open_log(), (at.log, at.len));
    let expected = files(&rig);
    assert!(expected.contains_key(&log_file(&rig, CLASS, &key, change)));
    assert!(expected.contains_key(
        &CLASS
            .store_root(&rig.root)
            .join("objects")
            .join(addr(&key).0)
            .join(object)
    ));

    let auth = bind(&rig.registry, &key, &stamp).await;
    assert_eq!(
        auth.read(),
        ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::RepairDependent)
    );
    // The later guarded read must still reject an unfinished change even if the earlier
    // decision missed it.
    assert_guarded_refusal(
        &rig,
        &key,
        &stamp,
        auth.with_stale_same_owner_decision_for_test(),
        true,
    )
    .await;
    assert_eq!(files(&rig), expected);
}

async fn assert_guarded_refusal(
    rig: &Rig,
    key: &BindIdentity,
    stamp: &BindScope,
    auth: ClosedBindAuthorization,
    reads_tail: bool,
) {
    rig.runtime.closed_payer_test.take_probes();
    assert_eq!(
        submit(&rig.registry, auth, stamp, linked("changed"))
            .await
            .err(),
        Some(OwnerPayerReply::Refused)
    );
    let probes = rig.runtime.closed_payer_test.take_probes();
    for required in [
        Probe::WriteSlot,
        Probe::Gate,
        Probe::Lease,
        Probe::BeforeHeadRead,
        Probe::ReleaseLease,
    ] {
        assert!(probes.contains(&required), "did not reach {required:?}");
    }
    assert_eq!(probes.contains(&Probe::TailView), reads_tail);
    for forbidden in [Probe::LoadWriter, Probe::EmptyAppend, Probe::CloseWriter] {
        assert!(!probes.contains(&forbidden), "unexpected {forbidden:?}");
    }
    assert!(rig.registry.slot_state(key).is_none());
    assert_released(&rig.registry, key);
}

fn files(rig: &Rig) -> BTreeMap<PathBuf, Vec<u8>> {
    fn collect(dir: &Path, snapshot: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                collect(&entry.path(), snapshot);
            } else {
                let path = entry.path();
                snapshot.insert(path.clone(), std::fs::read(path).unwrap());
            }
        }
    }
    // The real lease lives outside the class root. Compare the stored files, including all
    // versioned heads, logs and change objects, not the lease's ownership bookkeeping.
    let mut snapshot = BTreeMap::new();
    collect(&CLASS.store_root(&rig.root), &mut snapshot);
    snapshot
}
