use broca_module::store_status::{outgoing::Fingerprints, StatusError};
use broca_session_store::session::{Recovery, SessionError};

use super::super::super::super::outgoing_fixture::{
    append_unsynced, assert_published_sends, log_path, sealed_part, tear_last_send,
};
use super::super::super::{Attempt, LocalBackend, Record, Session, CIPHERS};
use super::{
    acquire, assert_outgoing_damage, fs, last_chat, private_children, read_staged_return, sender,
    snapshot, stage, tracked_prepare, Cipher, EditedStore, AT,
};

fn backend(store: &EditedStore) -> LocalBackend {
    LocalBackend::for_state_root(store.rig.live(), &store.rig.state)
}

#[tokio::test]
async fn prepare_return_refuses_damage_below_the_synced_length() {
    for cipher in CIPHERS {
        let store = EditedStore::new(cipher, false).await;
        let last = last_chat(&store);
        let open = last.head(&store.rig.live(), &store.key).open_log.unwrap();
        let path = log_path(&store.rig, last, open.change);
        assert!(open.synced_len > 1);
        let mut bytes = fs::read(&path).unwrap();
        bytes.truncate(open.synced_len as usize - 1);
        fs::write(path, bytes).unwrap();
        assert!(
            Session::view(backend(&store), last.addr.clone(), &last.triple, &store.key)
                .await
                .is_err()
        );
        assert_outgoing_damage(&store).await;
    }
}

#[tokio::test]
async fn staged_undo_finishes_with_only_complete_sends_before_a_torn_tail() {
    for cipher in CIPHERS {
        let store = EditedStore::new(cipher, true).await;
        let rig = &store.rig;
        tear_last_send(rig, &store.local, &store.key).await;
        stage(&store).await;
        let run = Attempt {
            keys: Some(&|| Ok(super::settled(&store))),
            ..Attempt::default()
        };
        rig.start_return(&run, AT + 1).await.unwrap();
        assert_published_sends(rig, &store.local, &["before", "sealed", "open"]);
        assert_published_sends(rig, &store.later, &["new"]);
    }
}

#[tokio::test]
async fn prepare_return_refuses_a_missing_sealed_outgoing_ledger_segment() {
    let store = EditedStore::new(Cipher::None, false).await;
    let last = last_chat(&store);
    fs::remove_file(sealed_part(&store.rig, last, &store.key, "l").await).unwrap();
    let view = last.view(&store.rig.live(), &store.key).await;
    assert!(matches!(
        Fingerprints::collect(&view).await,
        Err(StatusError::Session(_))
    ));
    drop(view);
    assert_outgoing_damage(&store).await;
}

#[tokio::test]
async fn prepare_return_can_read_the_ledger_without_a_sealed_transcript_segment() {
    let store = EditedStore::new(Cipher::None, false).await;
    let last = last_chat(&store);
    fs::remove_file(sealed_part(&store.rig, last, &store.key, "t").await).unwrap();
    stage(&store).await;
    let lock = acquire(&store.rig.state).unwrap();
    assert!(read_staged_return(&lock).unwrap().is_some());
    let before = snapshot(&store.rig.state);
    let children = private_children(&store);
    let prepared = tracked_prepare(&lock, &store, 3, true, || Ok(()))
        .await
        .unwrap()
        .unwrap();
    let batch = &prepared.outgoing_batches()[&last.addr];
    for id in ["sealed-extra", "open-extra"] {
        assert!(batch.contains(&sender("fixture-sender"), id).unwrap());
    }
    prepared.recheck().unwrap();
    drop(prepared);
    assert_eq!(private_children(&store), children);
    assert_eq!(snapshot(&store.rig.state), before);
}

#[tokio::test]
async fn prepare_return_refuses_outgoing_log_debris_that_needs_recovery() {
    for cipher in CIPHERS {
        let store = EditedStore::new(cipher, false).await;
        add_debris(&store).await;
        assert_outgoing_damage(&store).await;
    }
}

async fn add_debris(store: &EditedStore) {
    let last = last_chat(store);
    let (log, start) = append_unsynced(&store.rig, last, &store.key).await;
    let mut bytes = fs::read(&log).unwrap();
    bytes[start..].fill(0xa5);
    fs::write(log, bytes).unwrap();
    assert!(matches!(
        Session::view(backend(store), last.addr.clone(), &last.triple, &store.key).await,
        Err(SessionError::NeedsRecovery)
    ));
}

#[tokio::test]
async fn prepare_return_refuses_a_recorded_recovery_with_unattributed_loss() {
    for cipher in CIPHERS {
        let store = EditedStore::new(cipher, false).await;
        let last = last_chat(&store);
        add_debris(&store).await;
        assert!(matches!(
            Session::recover(
                backend(&store),
                last.addr.clone(),
                &last.triple,
                &store.key,
                AT
            )
            .await,
            Ok(Recovery::Recovered(_))
        ));
        let view = last.view(&store.rig.live(), &store.key).await;
        let mut cut = false;
        view.visit_complete_ledger(|record| {
            cut |= matches!(record, Record::RecoveryCut(cut) if cut.unattributed_risk);
        })
        .await
        .unwrap();
        assert!(cut, "recovery did not record unattributed ledger loss");
        drop(view);
        assert_outgoing_damage(&store).await;
    }
}

#[tokio::test]
async fn prepare_return_recheck_refuses_a_same_length_rewrite_after_ledger_read() {
    for cipher in CIPHERS {
        let store = EditedStore::new(cipher, false).await;
        let last = last_chat(&store);
        stage(&store).await;
        let lock = acquire(&store.rig.state).unwrap();
        let open = last.head(&store.rig.live(), &store.key).open_log.unwrap();
        let path = log_path(&store.rig, last, open.change);
        let original = fs::read(&path).unwrap();
        let before = snapshot(&store.rig.state);
        let result = tracked_prepare(&lock, &store, 3, true, || {
            let mut changed = original.clone();
            *changed.last_mut().unwrap() ^= 1;
            assert_ne!(changed, original);
            fs::write(&path, changed).unwrap();
            assert_eq!(fs::metadata(&path).unwrap().len(), original.len() as u64);
            Ok(())
        })
        .await;
        super::assert_refused(result, super::DAMAGED);
        fs::write(&path, original).unwrap();
        assert_eq!(snapshot(&store.rig.state), before);
    }
}
