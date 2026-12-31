use super::*;
use crate::record::SessionHold;
use broca_records::floor::SESSION_HOLD_FEATURE;

cipher_tests!(session_hold_moves_with_its_checkpoint);

fn session_hold_moves_with_its_checkpoint(cipher: Cipher) {
    block_on(async {
        let source = Root::new();
        let staging = Root::new();
        let destination = Root::new();
        let key = DeploymentKey::new(7, &[4; 32]).creating(cipher);
        let from = LocalBackend::new(&source.0);
        let mut session = Session::create(&from, addr(), triple(), &key, false)
            .await
            .unwrap();
        session
            .append(
                &[Record::SessionHold(SessionHold {
                    on: true,
                    rev: 5,
                    reason: Some("owner_hold".into()),
                    at_ms: 10,
                })],
                true,
            )
            .await
            .unwrap();
        let expected = session.operations.encode();
        session.seal(None, 11).await.unwrap();
        session.close().await.unwrap();
        let (_, version) = from.read_head(&addr()).await.unwrap().unwrap();
        let export = Export::pinned(&from, &addr(), version, "durable", &key)
            .await
            .unwrap();
        let export = Export::decode(&export.encode(), &addr(), &key).unwrap();
        export.stage(&staging.0, &addr(), &key).await.unwrap();
        export
            .activate(&staging.0, &destination.0, &addr(), &key, &destination.0)
            .unwrap();

        let store = LocalBackend::new(&destination.0);
        let dest = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(dest.head().names(SESSION_HOLD_FEATURE));
        assert_eq!(dest.operations.encode(), expected);
        dest.close().await.unwrap();
    });
}
