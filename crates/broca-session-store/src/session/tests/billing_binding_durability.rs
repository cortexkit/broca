use super::billing_binding::{assert_binding, named_link};
use super::session_hold::{assert_named, Root};
use super::{addr, block_on, deployment, input, state, triple};
use crate::backend::{BackendError, LocalBackend, MemoryBackend, SessionBackend};
use crate::codec::hex;
use crate::keys::Cipher;
use crate::session::{Session, SessionError};
use broca_records::floor::BILLING_BINDING_FEATURE;

cipher_tests!(
    billing_binding_crash_images_keep_whole_batches,
    billing_binding_marker_survives_a_stopped_log_write,
    billing_binding_torn_unrelated_tail_keeps_synced_latch,
);

#[cfg(feature = "fs-override")]
cipher_tests!(billing_binding_write_before_failed_sync_is_read_back,);

async fn prefix<B: SessionBackend>(backend: B, cipher: Cipher, latch: bool) -> Session<B> {
    let mut session = Session::create(backend, addr(), triple(), &deployment(cipher), false)
        .await
        .unwrap();
    session
        .append(&[input("synced prefix")], true)
        .await
        .unwrap();
    if latch {
        session.append(&[named_link(false)], true).await.unwrap();
    }
    session
}

async fn load<B: SessionBackend>(backend: B, cipher: Cipher) -> Session<B> {
    Session::load(backend, addr(), &triple(), &deployment(cipher))
        .await
        .unwrap()
}

// Retain the first frame and a length prefix from the second. Loading must not keep even
// the first, intact member of the uncommitted batch.
fn tear_second_frame(bytes: &mut Vec<u8>, batch_at: u64) {
    let at = batch_at as usize;
    let size = u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
    let cut = at + 4 + size + 4;
    assert!(cut < bytes.len());
    bytes.truncate(cut);
}

fn billing_binding_crash_images_keep_whole_batches(cipher: Cipher) {
    block_on(async {
        for latch in [false, true] {
            let store = MemoryBackend::default();
            let mut session = prefix(&store, cipher, latch).await;
            session
                .require_record_feature(BILLING_BINDING_FEATURE)
                .await
                .unwrap();
            let prior = state(&session);
            let (log, start) = session.open_log();
            let expected = named_link(latch);
            let batch = [expected.clone(), input("in the same batch")];

            // Write the bytes without a barrier to model a crash before the store's sync.
            let interrupted = store.snapshot();
            let encoded = session.encoder.batch(&batch).unwrap();
            let end = interrupted
                .append_log(&addr(), &log, &encoded.bytes, start, session.version, false)
                .await
                .unwrap();

            // Power loss drops everything after the last barrier; the process-crash snapshot
            // instead retains the complete write, even though its barrier never ran.
            let absent = interrupted.power_loss();
            assert_eq!(absent.log_end(&addr(), &log).await.unwrap(), start);
            assert_eq!(state(&load(&absent, cipher).await), prior);

            let torn = interrupted.snapshot();
            let mut bytes = torn.read_log(&addr(), &log, 0..end).await.unwrap();
            tear_second_frame(&mut bytes, start);
            torn.set_log(&addr(), &log, bytes);
            assert_eq!(state(&load(&torn, cipher).await), prior);

            // The public append now syncs the whole batch even without a requested barrier.
            session.append(&batch, false).await.unwrap();
            let written = state(&session);
            assert_ne!(written.0, prior.0);
            let reopened = load(&interrupted, cipher).await;
            assert_eq!(state(&reopened), written);
            assert_binding(&reopened.operations.owner, &expected);

            let durable = store.power_loss();
            let reopened = load(&durable, cipher).await;
            assert_eq!(state(&reopened), state(&session));
            assert_binding(&reopened.operations.owner, &expected);
        }
    });
}

fn billing_binding_marker_survives_a_stopped_log_write(cipher: Cipher) {
    use std::io::Write as _;

    block_on(async {
        for latch in [false, true] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let mut session = prefix(&store, cipher, latch).await;
            let before = store.read_stored_head(&addr()).unwrap().unwrap();
            let marker_before = root.features();
            let prior = state(&session);
            let (log, end) = session.open_log();
            let path = root.0.join("logs").join(&addr().0).join(hex(&log.0));
            let prefix = std::fs::read(&path).unwrap();
            assert_eq!(prefix.len() as u64, end);
            assert_eq!(
                marker_before.contains(&BILLING_BINDING_FEATURE.to_owned()),
                latch
            );

            // An out-of-band byte trips LocalBackend's expected-length fence before it writes
            // any of the attempted batch. Remove only that byte to reopen the synced prefix.
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap();
            file.write_all(&[0x5a]).unwrap();
            assert!(matches!(
                session.append(&[named_link(latch)], true).await,
                Err(SessionError::Backend(BackendError::Fenced))
            ));
            let mut blocked = prefix.clone();
            blocked.push(0x5a);
            assert_eq!(std::fs::read(&path).unwrap(), blocked);
            assert_eq!(root.features(), [BILLING_BINDING_FEATURE]);
            assert_named(&session, cipher, &[BILLING_BINDING_FEATURE]).await;
            let marked = store.read_stored_head(&addr()).unwrap().unwrap();
            if latch {
                assert_eq!(marked, before);
            } else {
                assert_eq!(marked.1, before.1 + 1);
            }
            drop(session);
            drop(store);
            drop(file);
            // Windows lets a handle that was opened for appending write only at the end.
            let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            file.set_len(end).unwrap();
            drop(file);

            let fresh = LocalBackend::new(&root.0);
            let reopened = load(&fresh, cipher).await;
            assert_eq!(state(&reopened), prior);
            assert_named(&reopened, cipher, &[BILLING_BINDING_FEATURE]).await;
            assert_eq!(root.features(), [BILLING_BINDING_FEATURE]);
        }
    });
}

fn billing_binding_torn_unrelated_tail_keeps_synced_latch(cipher: Cipher) {
    block_on(async {
        let store = MemoryBackend::default();
        let mut session = prefix(&store, cipher, true).await;
        let latch = named_link(true);
        session
            .append(std::slice::from_ref(&latch), true)
            .await
            .unwrap();
        let prior = state(&session);
        let (log, at) = session.open_log();
        session
            .append(&[input("torn one"), input("torn two")], false)
            .await
            .unwrap();
        let (_, end) = session.open_log();
        drop(session);
        let mut bytes = store.read_log(&addr(), &log, 0..end).await.unwrap();
        tear_second_frame(&mut bytes, at);
        store.set_log(&addr(), &log, bytes);
        let reopened = load(&store, cipher).await;
        assert_eq!(state(&reopened), prior);
        assert_binding(&reopened.operations.owner, &latch);
    });
}

#[cfg(feature = "fs-override")]
fn billing_binding_write_before_failed_sync_is_read_back(cipher: Cipher) {
    block_on(async {
        for latch in [false, true] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let mut session = prefix(&store, cipher, latch).await;
            let prior = state(&session);
            crate::backend::before_next_log_sync_for_test(root.0.clone(), || {
                Err(std::io::Error::other("stop before the WAL sync"))
            });
            let expected = named_link(latch);
            let error = session
                .append(&[expected.clone(), input("before the failed sync")], true)
                .await
                .unwrap_err();
            assert!(
                matches!(error, SessionError::Backend(BackendError::Io(error))
                if error.to_string() == "stop before the WAL sync")
            );
            let written = state(&session);
            assert_ne!(written.0, prior.0);
            drop(session);
            drop(store);
            let fresh = LocalBackend::new(&root.0);
            let reopened = load(&fresh, cipher).await;
            assert_eq!(state(&reopened), written);
            assert_binding(&reopened.operations.owner, &expected);
        }
    });
}
