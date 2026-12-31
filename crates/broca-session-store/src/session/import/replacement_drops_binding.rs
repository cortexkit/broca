use super::*;
use crate::session::tests::billing_binding::{assert_binding, named_link};
use broca_records::floor::BILLING_BINDING_FEATURE;

cipher_tests!(billing_gap_staged_replacement);

fn billing_gap_staged_replacement(cipher: Cipher) {
    let results = block_on(async {
        let mut results = Vec::new();
        let key = deployment(cipher);
        for latch in [false, true] {
            let live = MemoryBackend::default();
            let staging = MemoryBackend::default();
            let session = Session::create(&live, addr(), triple(), &key, true)
                .await
                .unwrap();
            let mut session = session;
            session.append(&[named_link(false)], true).await.unwrap();
            if latch {
                session.append(&[named_link(true)], true).await.unwrap();
            }
            let expected = named_link(latch);
            assert_binding(&session.operations.owner, &expected);
            assert!(session.head().ledger_dir.is_none());
            let staged = session.stage_replacement(&staging, 77, None).await.unwrap();
            assert_eq!(staged.head().session_id, session.head().session_id);
            assert!(staged.head().names(BILLING_BINDING_FEATURE));
            let (log, end) = staged.open_log();
            let bytes = staging.read_log(&addr(), &log, 0..end).await.unwrap();
            live.set_log(&addr(), &log, bytes);
            let (head, _) = staging.read_head(&addr()).await.unwrap().unwrap();
            let at = session.head_version();
            live.write_head(&addr(), &head, Some(at), at + 1)
                .await
                .unwrap();
            drop(staged);
            drop(session);

            let reopened = Session::load(&live, addr(), &triple(), &key).await.unwrap();
            let owner = &reopened.operations.owner;
            let present = owner.billing_binding().is_some();
            if present {
                assert_binding(owner, &expected);
            }
            assert!(reopened.head().names(BILLING_BINDING_FEATURE));
            results.push((latch, present));
        }
        results
    });
    assert!(results.iter().all(|(_, present)| *present),
        "staged replacement reopened without synced billing state (originally latched, binding present): {results:?}");
}
