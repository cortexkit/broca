use super::*;
use crate::codec::ByteBuf;
use crate::head::WrappedKey;
use crate::keys::{wrap_with_id, DeploymentKey};
use crate::session::tests::history_identity::{assert_preserved, install, read};
use crate::session::{collect_stored, Carry, Cold, GRACE_MS};

cipher_tests!(
    history_identity_survives_storage_changes_and_keeps_the_physical_part,
    history_identity_survives_an_archive_cut,
);

fn history_identity_survives_storage_changes_and_keeps_the_physical_part(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let key = deployment(cipher);
        let session = chat(&backend, cipher, 1, 2).await;
        let part = session.sealed_part().await.unwrap().unwrap();
        let before = read_whole(&backend, cipher, &part).await;
        assert_eq!(before.len(), ROUND as usize);
        drop(session);

        let expected = install(&backend, &addr(), &key, true).await;
        let mut session = load(&backend, cipher).await;
        assert_eq!(session.sealed_part().await.unwrap().unwrap(), part);
        assert_eq!(read_whole(&backend, cipher, &part).await, before);

        let old_log = session.open_log().0;
        let sealed = session.seal(None, 1).await.unwrap();
        assert_ne!(sealed.change, old_log);
        assert_eq!(session.open_log().0, sealed.change);
        assert!(sealed.ledger_records > 0);
        let (after_seal, sealed_version) = read(&backend, &addr(), &key).await;
        assert_preserved(&expected, &after_seal, "ledger seal and log rotation");

        seal_before(&mut session, 2).await;
        let (after_cut, cut_version) = read(&backend, &addr(), &key).await;
        assert!(cut_version > sealed_version);
        assert_eq!(
            session
                .sealed_part()
                .await
                .unwrap()
                .unwrap()
                .through
                .ordinal,
            2 * ROUND
        );
        assert_preserved(&expected, &after_cut, "transcript cut");

        undo_to_round_one(&mut session).await;
        let (after_revert, reverted_version) = read(&backend, &addr(), &key).await;
        assert_eq!(after_revert.history_version, expected.history_version + 1);
        assert_preserved(&expected, &after_revert, "revert");

        let cold = session.cold(10_000, 1, &Carry::default()).await.unwrap();
        assert!(matches!(cold, Cold::Applied { .. }), "{cold:?}");
        let (after_cold, cold_version) = read(&backend, &addr(), &key).await;
        assert!(cold_version > reverted_version);
        assert_preserved(&expected, &after_cold, "cold storage");
        drop(session);

        let collected = collect_stored(&backend, &addr(), &key, 10_000 + GRACE_MS)
            .await
            .unwrap();
        let (after_collect, collected_version) = read(&backend, &addr(), &key).await;
        assert!(collected > 0);
        assert!(after_collect.pending.len() < after_cold.pending.len());
        assert!(collected_version > cold_version);
        assert_preserved(&expected, &after_collect, "pending deletion collection");
        assert_eq!(read_whole(&backend, cipher, &part).await, before);

        if cipher == Cipher::XChaCha20Poly1305 {
            let other = DeploymentKey::new(2, &[6; 32]).creating(cipher);
            let (stored, _) = backend.read_head(&addr()).await.unwrap().unwrap();
            let (_, data) = head::open(&stored, &key).unwrap();
            rewrite_head(&backend, &key, |head| {
                let (deployment, wrapped) = wrap_with_id(&other, &head.session_id, &data).unwrap();
                head.keys = vec![WrappedKey {
                    id: data.id,
                    deployment,
                    wrapped: ByteBuf(wrapped),
                }];
            })
            .await;
            let (resigned, resigned_version) = read(&backend, &addr(), &other).await;
            assert!(resigned_version > collected_version);
            assert_preserved(&expected, &resigned, "deployment key rewrap");
            assert_eq!(
                reason(&backend, cipher, &part).await,
                PartError::KeyUnavailable
            );
            let opened = SealedPart::open(&backend, &other, &part).await.unwrap();
            assert_eq!(
                opened
                    .entries(1, PageDirection::Forward, ALL)
                    .await
                    .unwrap(),
                before
            );
        }
    });
}

fn history_identity_survives_an_archive_cut(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let key = deployment(cipher);
        let mut session = archive(&backend, cipher).await;
        import(&mut session, 0, &[(&call_key(0), Some(CARRIER))]).await;
        session.seal_import_end(1).await.unwrap();
        let part = session.sealed_part().await.unwrap().unwrap();
        let before = session.entries(0, ALL).await.unwrap();
        assert_eq!(before.len(), ROUND as usize);
        import(&mut session, 1, &[(&call_key(1), Some(CARRIER))]).await;
        drop(session);

        let expected = install(&backend, &addr(), &key, true).await;
        let mut session = load(&backend, cipher).await;
        let keep = part.through.ordinal;
        session.cut_import(keep, keep, 2).await.unwrap();
        let (after_cut, _) = read(&backend, &addr(), &key).await;
        assert_eq!(after_cut.history_version, expected.history_version + 1);
        assert_preserved(&expected, &after_cut, "archive cut");
        assert_eq!(session.entries(0, ALL).await.unwrap(), before);
        let opened = open(&backend, cipher, &part).await.unwrap();
        assert_eq!(
            opened
                .entries(0, PageDirection::Forward, ALL)
                .await
                .unwrap(),
            before
        );
    });
}
