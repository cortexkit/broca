use std::num::NonZeroU128;

use broca_records::floor::{
    read_floor, FEATURE_FLOOR_FILENAME, REPLACED_HISTORY_FEATURE, RESTORE_SENDS_FEATURE,
};
use broca_session_store::backend::SessionBackend;
use broca_session_store::codec::{hex, Id128};

use super::super::{cut_at, STOP};
use super::*;
use crate::state_root_lock::acquire;
use crate::store_replacement::evidence::{digest_tree, load_send_checkpoint, Evidence, TreeKind};

pub(super) async fn set_history(
    chat: &Chat,
    class: &Path,
    keys: &DeploymentKey,
    history_identity: Option<Id128>,
    history_version: u64,
) {
    let backend = LocalBackend::new(class);
    let (bytes, version) = backend.read_stored_head(&chat.addr).unwrap().unwrap();
    let (mut head, key) = head::open(&bytes, keys).unwrap();
    head.history_identity = history_identity;
    head.history_version = history_version;
    if history_identity.is_some()
        && !head
            .features
            .iter()
            .any(|name| name == REPLACED_HISTORY_FEATURE)
    {
        head.features.push(REPLACED_HISTORY_FEATURE.into());
        head.features.sort_unstable();
    }
    backend
        .write_head(
            &chat.addr,
            &head::seal(&head, &key),
            Some(version),
            version + 1,
        )
        .await
        .unwrap();
}

fn exchange(rig: &Rig) -> NonZeroU128 {
    let lock = acquire(&rig.state).unwrap();
    load_send_checkpoint(&lock).unwrap().unwrap().exchange_id()
}

#[tokio::test]
async fn place_renews_a_history_after_backup_repair() {
    use crate::store_replacement::candidate::prepare_place_exchange;
    use broca_module::store_open::replacement::Outcome;
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let rig = Rig::new(false);
        let key = deployment(cipher);
        let chat = Chat::create(&rig.entry(), "repaired", &key, &delivered("first")).await;
        let change = {
            let mut writer = Session::load(
                LocalBackend::new(rig.entry()),
                chat.addr.clone(),
                chat.triple(),
                &key,
            )
            .await
            .unwrap();
            let change = writer.seal(None, AT).await.unwrap().change;
            writer.append(&delivered("second"), true).await.unwrap();
            writer.close().await.unwrap();
            change
        };
        fs::remove_file(
            rig.entry()
                .join("objects")
                .join(&chat.addr.0)
                .join(hex(&change.0))
                .join("l"),
        )
        .unwrap();
        rig.seal();
        rig.place().await.unwrap();
        let lock = acquire(&rig.state).unwrap();
        let evidence = Evidence::new(&lock, rig.run).unwrap();
        let journal = evidence.read_journal().unwrap().unwrap();
        let preparation = prepare_place_exchange(
            &lock,
            &evidence,
            &journal,
            NonZeroU128::MIN,
            AT,
            |_| async {
                Ok(PreparationKeys {
                    deployment: Arc::new(deployment(cipher)),
                    status: KeyStatus::Settled,
                    absent: Default::default(),
                })
            },
            |_| Ok(()),
        )
        .await
        .unwrap();
        let candidate = preparation.candidate();
        let Outcome::Repaired(report) = candidate.prepared().chats[&chat.addr].outcome else {
            panic!("the missing segment must cause repair");
        };
        let new_head = chat.head(candidate.path(), &key);
        assert!(new_head.history_identity.is_some());
        assert_eq!(new_head.history_version, report.after.history_version + 1);
    }
}

#[tokio::test]
async fn place_renews_backup_histories_but_preserves_the_local_history() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let rig = Rig::new(true);
        let key = deployment(cipher);
        let local = Chat::create(&rig.live(), "local", &key, &[]).await;
        let local_before = snapshot(&rig.live());
        let quiet = Chat::create(&rig.entry(), "quiet", &key, &[]).await;
        let old = Chat::create(&rig.entry(), "previously-restored", &key, &[]).await;
        let old_identity = Id128([42; 16]);
        set_history(&old, &rig.entry(), &key, Some(old_identity), 83).await;
        let before = [quiet.head(&rig.entry(), &key), old.head(&rig.entry(), &key)];
        rig.seal();
        rig.place().await.unwrap();
        let keys = || {
            Ok(PreparationKeys {
                deployment: Arc::new(deployment(cipher)),
                status: KeyStatus::Settled,
                absent: Default::default(),
            })
        };
        rig.start(&Attempt {
            keys: Some(&keys),
            ..Attempt::default()
        })
        .await
        .unwrap();
        let placed = snapshot(&rig.live());
        for (path, bytes) in local_before {
            assert_eq!(placed.get(&path), Some(&bytes), "local file {path}");
        }
        assert!(local.head(&rig.live(), &key).history_identity.is_none());
        for (chat, previous) in [&quiet, &old].into_iter().zip(before) {
            let installed = chat.head(&rig.live(), &key);
            assert!(installed
                .features
                .iter()
                .any(|name| name == REPLACED_HISTORY_FEATURE));
            assert_ne!(
                installed.served_incarnation(),
                previous.served_incarnation()
            );
            assert_eq!(installed.incarnation, previous.incarnation);
            assert_eq!(installed.history_version, previous.history_version + 1);
        }
        assert_ne!(
            quiet.head(&rig.live(), &key).history_identity,
            old.head(&rig.live(), &key).history_identity
        );
    }
}

#[tokio::test]
async fn place_cuts_before_intent_retry_without_mutating_sources_and_install_the_bound_heads() {
    use crate::store_replacement::evidence::JournalPhase;
    for step in [
        "place exchange ID drawn",
        "settle installed history",
        "before place floors",
        "place floors raised",
    ] {
        let rig = Rig::new(false);
        let key = deployment(Cipher::None);
        let chat = Chat::create(&rig.entry(), "backup", &key, &[]).await;
        rig.seal();
        let backup = snapshot(&rig.backup);
        rig.place().await.unwrap();
        {
            let _cut = cut_at(step);
            assert_eq!(rig.start(&Attempt::default()).await, Err(STOP), "{step}");
        }
        assert!(matches!(rig.journal().phase, JournalPhase::Placed));
        assert_eq!(snapshot(&rig.backup), backup);
        assert!(!rig.live().exists());
        let floor = read_floor(&rig.state.join(FEATURE_FLOOR_FILENAME)).unwrap();
        assert_eq!(
            floor.contains(RESTORE_SENDS_FEATURE),
            step == "place floors raised"
        );
        {
            let _cut = cut_at("intent journal synced");
            assert_eq!(rig.start(&Attempt::default()).await, Err(STOP));
        }
        let JournalPhase::Exchanging(intent) = rig.journal().phase else {
            panic!("the exchange intent must be committed")
        };
        let staged = chat.head(&rig.private().join(&intent.candidate), &key);
        assert!(staged.history_identity.is_some());
        rig.start(&Attempt::default()).await.unwrap();
        assert_eq!(exchange(&rig), intent.send_checkpoint.exchange());
        assert_eq!(chat.head(&rig.live(), &key), staged);
        let installed = digest_tree(&rig.live(), TreeKind::Class, |_| Ok(())).unwrap();
        assert_eq!(installed.sha256, intent.candidate_digest);
    }
}
