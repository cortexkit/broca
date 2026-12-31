use super::{addr, deployment, input, texts, triple, Session};
use crate::backend::{MemoryBackend, SessionAddr, SessionBackend};
use crate::codec::Id128;
use crate::head::{self, Head};
use crate::keys::{Cipher, DeploymentKey};
use crate::record::{PersistentNote, PersistentNoteKind, Record};
use broca_records::floor::{PERSISTENT_REASONING_FEATURE, REPLACED_HISTORY_FEATURE};
use futures::executor::block_on;

cipher_tests!(history_identity_survives_reopen_and_appends);

/// Installs a synthetic head that names the replaced-history feature, with or without the identity.
pub(in crate::session) async fn install(
    backend: &impl SessionBackend,
    addr: &SessionAddr,
    key: &DeploymentKey,
    marked: bool,
) -> Head {
    let (bytes, version) = backend.read_head(addr).await.unwrap().unwrap();
    let (mut head, data) = head::open(&bytes, key).unwrap();
    assert!(!head.names(REPLACED_HISTORY_FEATURE));
    assert_eq!(head.history_identity, None);
    head.features.push(REPLACED_HISTORY_FEATURE.into());
    head.features.sort_unstable();
    if marked {
        head.history_identity = Some(if head.incarnation == Id128([33; 16]) {
            Id128([34; 16])
        } else {
            Id128([33; 16])
        });
    }
    backend
        .write_head(addr, &head::seal(&head, &data), Some(version), version + 1)
        .await
        .unwrap();
    head
}

pub(in crate::session) fn assert_preserved(expected: &Head, actual: &Head, operation: &str) {
    assert_eq!(actual.session_id, expected.session_id, "{operation}");
    assert_eq!(actual.incarnation, expected.incarnation, "{operation}");
    assert_eq!(
        actual.history_identity, expected.history_identity,
        "{operation}"
    );
    assert_eq!(
        actual.served_incarnation(),
        expected.history_identity.unwrap_or(expected.incarnation),
        "{operation}"
    );
    assert_eq!(actual.features, expected.features, "{operation}");
}

pub(in crate::session) async fn read(
    backend: &impl SessionBackend,
    addr: &SessionAddr,
    key: &DeploymentKey,
) -> (Head, crate::backend::Version) {
    let (bytes, version) = backend.read_head(addr).await.unwrap().unwrap();
    (head::open(&bytes, key).unwrap().0, version)
}

fn history_identity_survives_reopen_and_appends(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let key = deployment(cipher);
        let addr = addr();
        Session::create(&backend, addr.clone(), triple(), &key, false)
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
        let mut expected = install(&backend, &addr, &key, true).await;
        let (_, before_reopen) = read(&backend, &addr, &key).await;
        let mut session = Session::load(&backend, addr.clone(), &triple(), &key)
            .await
            .unwrap();
        let (reopened, after_reopen) = read(&backend, &addr, &key).await;
        assert!(after_reopen > before_reopen);
        assert_preserved(&expected, &reopened, "writer reopen");

        session
            .append(&[input("a normal message")], true)
            .await
            .unwrap();
        let view = Session::view(&backend, addr.clone(), &triple(), &key)
            .await
            .unwrap();
        assert_eq!(
            texts(&view.conversation.held_messages().unwrap()),
            ["a normal message"]
        );
        assert_preserved(&expected, session.head(), "ordinary append in memory");
        assert_preserved(&expected, view.head(), "ordinary append on disk");

        assert!(!expected.names(PERSISTENT_REASONING_FEATURE));
        session
            .append(
                &[Record::PersistentNote(PersistentNote {
                    run_id: "r".into(),
                    anchor: 0,
                    kind: PersistentNoteKind::ApiRenewal,
                    text: None,
                    at_ms: 1,
                })],
                true,
            )
            .await
            .unwrap();
        expected.features.push(PERSISTENT_REASONING_FEATURE.into());
        expected.features.sort_unstable();
        let (updated, after_feature) = read(&backend, &addr, &key).await;
        assert!(after_feature > after_reopen);
        assert_preserved(&expected, &updated, "feature-adding append");
    });
}
