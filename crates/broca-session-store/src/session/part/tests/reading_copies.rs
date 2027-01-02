//! A copy of an open session answers its readers as the stored session does. It's tested here
//! because this fixture has sealed history, calls, facts and media.

use futures::executor::block_on;

use super::*;
use crate::codec::Message as _;

cipher_tests!(
    a_copy_answers_what_the_stored_session_answers,
    a_copy_stays_as_it_was_when_the_session_goes_on,
    records_that_are_not_durable_give_no_copy,
);

/// Ten rounds, of which six are sealed, and all but the newest message of the rest released from
/// memory.
async fn half_sealed(backend: &MemoryBackend, cipher: Cipher) -> Session<&MemoryBackend> {
    let mut session = chat(backend, cipher, 6, 4).await;
    let blocks: Vec<_> = (session.conversation.window_start()..)
        .map_while(|ordinal| {
            let message = session.conversation.window_message(ordinal)?;
            Some((ordinal, (0..message.blocks().len()).collect()))
        })
        .collect();
    assert_eq!(blocks.len(), 16);
    session.release(&blocks);
    assert_eq!(session.conversation.released_ordinals().len(), 15);
    session
}

fn a_copy_answers_what_the_stored_session_answers(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let session = half_sealed(&backend, cipher).await;
        let copy = session.copy_for_reading(&backend).unwrap();
        let at = session.position();
        assert_eq!(copy.position(), at);
        let stored = Session::view_at(&backend, addr(), &triple(), &deployment(cipher), &at)
            .await
            .unwrap();
        assert_eq!(copy.head(), stored.head());
        // Across the border, and only behind and before it.
        for (from, limit) in [(1, ALL), (20, 10), (3, 2), (30, 4)] {
            assert_eq!(
                copy.entries(from, limit).await.unwrap(),
                stored.entries(from, limit).await.unwrap()
            );
            assert_eq!(
                copy.compaction_entries(from, limit).await.unwrap(),
                stored.compaction_entries(from, limit).await.unwrap()
            );
        }
        assert_eq!(copy.operations.encode(), stored.operations.encode());
        for mid in ["m0", "m23", "m24", "m39", "unknown"] {
            assert_eq!(
                copy.find_message(mid).await.unwrap(),
                stored.find_message(mid).await.unwrap(),
                "{mid}"
            );
        }
        for run in ["run-1", "run-8", "unknown"] {
            assert_eq!(
                copy.find_id(IdKind::RunId, run).await.unwrap(),
                stored.find_id(IdKind::RunId, run).await.unwrap(),
                "{run}"
            );
        }
        assert_eq!(
            copy.sealed_part().await.unwrap(),
            stored.sealed_part().await.unwrap()
        );
    });
}

fn a_copy_stays_as_it_was_when_the_session_goes_on(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let mut session = half_sealed(&backend, cipher).await;
        let before = session.entries(1, ALL).await.unwrap();
        let copy = session.copy_for_reading(&backend).unwrap();
        let ledger = copy.ledger_records_from(1).await.unwrap();
        rounds(&mut session, 10..12, "").await;
        assert_eq!(copy.entries(1, ALL).await.unwrap(), before);
        // The copy doesn't hold the earlier runs' records, so it reads the log, which is longer by
        // now.
        assert_eq!(copy.ledger_records_from(1).await.unwrap(), ledger);
        assert_eq!(session.entries(1, ALL).await.unwrap().len(), 48);
    });
}

/// What isn't on the disk yet must not reach a reader: a crash could take it back.
fn records_that_are_not_durable_give_no_copy(cipher: Cipher) {
    let backend = MemoryBackend::default();
    block_on(async {
        let mut session = half_sealed(&backend, cipher).await;
        session
            .append(&[start("run-20", false)], false)
            .await
            .unwrap();
        assert!(session.copy_for_reading(&backend).is_none());
        session.sync().await.unwrap();
        assert!(session.copy_for_reading(&backend).is_some());
    });
}
