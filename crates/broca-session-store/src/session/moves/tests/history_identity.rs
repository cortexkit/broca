use super::*;
use crate::session::tests::history_identity::{assert_preserved, install, read};
use broca_records::floor::{
    read_floor, FEATURE_FLOOR_FILENAME, KNOWN_FEATURES, REPLACED_HISTORY_FEATURE,
};

cipher_tests!(history_identity_moves_unchanged_behind_the_receiver_floor);

fn history_identity_moves_unchanged_behind_the_receiver_floor(cipher: Cipher) {
    block_on(async {
        // A head naming the feature still requires a reader that supports it, even without the identity.
        for (names_feature, marked) in [(true, true), (true, false), (false, false)] {
            let source = Root::new();
            let staged = Root::new();
            let destination = Root::new();
            let key = DeploymentKey::new(7, &[4; 32]).creating(cipher);
            let store = LocalBackend::new(&source.0);
            let addr = addr();
            history(&store, &key).await.close().await.unwrap();
            let expected = if names_feature {
                install(&store, &addr, &key, marked).await
            } else {
                read(&store, &addr, &key).await.0
            };
            assert_eq!(expected.names(REPLACED_HISTORY_FEATURE), names_feature);
            assert_eq!(expected.history_identity.is_some(), marked);
            let (pinned, version) = store.read_head(&addr).await.unwrap().unwrap();
            let export = Export::pinned(&store, &addr, version, "durable", &key)
                .await
                .unwrap();
            let export = Export::decode(&export.encode(), &addr, &key).unwrap();
            export.stage(&staged.0, &addr, &key).await.unwrap();

            if marked {
                freeze(&store, &addr, version, "cut", &key).await.unwrap();
                let (frozen, frozen_version) = read(&store, &addr, &key).await;
                assert_eq!(frozen.residence, Residence::Moving("cut".into()));
                assert!(frozen_version > version);
                assert_preserved(&expected, &frozen, "freeze");

                abort(&store, &addr, "cut", &key).await.unwrap();
                let (aborted, aborted_version) = read(&store, &addr, &key).await;
                assert_eq!(aborted.residence, Residence::Local(()));
                assert!(aborted_version > frozen_version);
                assert_preserved(&expected, &aborted, "abort");

                freeze(&store, &addr, aborted_version, "cut", &key)
                    .await
                    .unwrap();
                release(&store, &addr, "cut", "destination", None, &key)
                    .await
                    .unwrap();
                let (released, released_version) = read(&store, &addr, &key).await;
                assert_eq!(
                    released.residence,
                    Residence::Moved(MoveResidence {
                        cut_id: "cut".into(),
                        holder: "destination".into(),
                        holder_box: None,
                    })
                );
                assert!(released_version > aborted_version);
                assert_preserved(&expected, &released, "release");
            }

            let floor = destination.0.join(FEATURE_FLOOR_FILENAME);
            let class = destination.0.join("session-store-durable");
            let old: Vec<_> = KNOWN_FEATURES
                .iter()
                .copied()
                .filter(|name| *name != REPLACED_HISTORY_FEATURE)
                .collect();
            let activate_old = || {
                export.activate_with_features(&staged.0, &class, &addr, &key, &destination.0, &old)
            };
            if names_feature {
                assert!(matches!(activate_old(), Err(Error::Invalid(reason))
                    if reason.contains("unsupported reader feature") && reason.contains(REPLACED_HISTORY_FEATURE)));
                assert!(
                    !floor.exists(),
                    "refusal must not raise the receiving floor"
                );
                assert!(!class.exists(), "refusal must not publish files");

                let activate = || export.activate(&staged.0, &class, &addr, &key, &destination.0);
                stops::after(&destination.0, Some(0));
                let stopped = activate();
                stops::after(&destination.0, None);
                assert!(
                    matches!(stopped, Err(Error::Backend(BackendError::Io(error)))
                    if error.to_string().contains("the activation was stopped by a test"))
                );
                assert!(read_floor(&floor)
                    .unwrap()
                    .contains(REPLACED_HISTORY_FEATURE));
                assert!(
                    !class.exists(),
                    "the floor must exist before any file is published"
                );
                activate().unwrap();
            } else {
                activate_old().unwrap();
            }

            assert_eq!(
                read_floor(&floor)
                    .unwrap()
                    .contains(REPLACED_HISTORY_FEATURE),
                names_feature
            );
            let receiver = LocalBackend::for_state_root(&class, &destination.0);
            assert_eq!(
                receiver.read_head(&addr).await.unwrap().unwrap(),
                (pinned, version)
            );
            let received = Session::view(&receiver, addr, &triple(), &key)
                .await
                .unwrap();
            assert_preserved(&expected, received.head(), "receiver reopen");
        }
    });
}
