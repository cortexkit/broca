use broca_module::history::{self, HistoryError};
use broca_module::serve::{ServeHandler, SubscribeFrom};
use broca_module::store_open::{StoreRuntime, StoreSlot};
use broca_module::{DefaultOpener, Delivery, LineageRegistry};
use broca_protocol::BindIdentity;
use broca_records::floor::{
    read_floor, FEATURE_FLOOR_FILENAME, REPLACED_HISTORY_FEATURE, RESTORE_SENDS_FEATURE,
};
use broca_records::session_storage::StorageClass;
use broca_session_store::codec::{put_one, Id128, Message as _};
use broca_session_store::record::EntryFacts;
use broca_wire::CursorWire;
use std::time::Duration;
use tokio::sync::mpsc;

use super::super::super::history::set_history;
use super::*;

#[tokio::test]
async fn placing_the_same_backup_again_after_undo_assigns_a_different_history() {
    for cipher in CIPHERS {
        let first = Rig::new(false);
        let key = deployment(cipher);
        let chat = Chat::create(&first.entry(), "backup", &key, &[]).await;
        first.seal();
        first.place().await.unwrap();
        let first_start = Attempt {
            keys: Some(&|| Ok(keys(&key))),
            ..Attempt::default()
        };
        first.start(&first_start).await.unwrap();
        let first_identity = chat.head(&first.live(), &key).history_identity.unwrap();
        assert_eq!(repeat(&first).await, Ok(UndoOutcome::Staged));
        let undo_start = Attempt {
            keys: Some(&|| Ok(keys(&key))),
            ..Attempt::default()
        };
        first.start_return(&undo_start, AT + 1).await.unwrap();
        assert!(!first.live().exists());

        let mut second = Rig::new(false);
        second.run = "repeat-backup";
        second.state.clone_from(&first.state);
        fs::remove_dir(second.entry()).unwrap();
        crate::store_replacement::tree::copy_tree(
            &first.entry(),
            &second.entry(),
            TreeKind::Entry,
            |_| Ok(()),
        )
        .unwrap();
        second.seal();
        second.place().await.unwrap();
        let second_start = Attempt {
            keys: Some(&|| Ok(keys(&key))),
            ..Attempt::default()
        };
        second.start(&second_start).await.unwrap();
        assert_ne!(
            chat.head(&second.live(), &key).history_identity.unwrap(),
            first_identity
        );
    }
}

#[tokio::test]
async fn undo_renews_a_fenced_original_without_releasing_its_move() {
    use broca_session_store::session::moves::freeze;
    for cipher in CIPHERS {
        let rig = Rig::new(true);
        let key = deployment(cipher);
        let local = Chat::create(&rig.live(), "fenced-local", &key, &[]).await;
        let backend = LocalBackend::new(rig.live());
        let (_, version) = backend.read_stored_head(&local.addr).unwrap().unwrap();
        freeze(&backend, &local.addr, version, "same-move", &key)
            .await
            .unwrap();
        drop(backend);
        let before = local.head(&rig.live(), &key);
        Chat::create(&rig.entry(), "backup", &key, &[]).await;
        rig.seal();
        rig.place().await.unwrap();
        let place = Attempt {
            keys: Some(&|| Ok(keys(&key))),
            ..Attempt::default()
        };
        rig.start(&place).await.unwrap();
        assert_eq!(repeat(&rig).await, Ok(UndoOutcome::Staged));
        let undo = Attempt {
            keys: Some(&|| Ok(keys(&key))),
            ..Attempt::default()
        };
        rig.start_return(&undo, AT + 1).await.unwrap();
        let after = local.head(&rig.live(), &key);
        assert_eq!(after.residence, before.residence);
        assert_eq!(after.incarnation, before.incarnation);
        assert!(after.history_identity.is_some());
        assert_eq!(after.history_version, before.history_version + 1);
    }
}

struct NoModel;
#[async_trait::async_trait]
impl broca_module::executor::RunExecutor for NoModel {}

pub(super) async fn reader(root: &Path, key: &DeploymentKey) -> LineageRegistry {
    let executor = Arc::new(NoModel);
    let runtime = StoreRuntime::open(
        root,
        key.duplicate_for_worker(),
        executor.clone(),
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    LineageRegistry::new(Arc::new(DefaultOpener::new(
        Arc::new(broca_core::FileLeaseStore::new(root.join("leases"))),
        executor,
        Arc::new(StoreSlot::loaded(Arc::new(runtime))),
    )))
}

pub(super) fn bind(chat: &Chat) -> BindIdentity {
    let chat = chat.triple();
    BindIdentity::new(&chat.project_root, &chat.harness, &chat.session)
}

async fn next_control(receiver: &mut mpsc::Receiver<Delivery>) -> Delivery {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        loop {
            match receiver
                .recv()
                .await
                .expect("subscription must report its outcome")
            {
                result @ (Delivery::Control(_) | Delivery::CursorExpired) => return result,
                Delivery::Display(_) | Delivery::AdmissionChanged => (),
                other => panic!("subscription did not replay: {other:?}"),
            }
        }
    })
    .await
    .expect("subscription did not report its outcome")
}

struct ReadProof {
    cursor: CursorWire,
    page: Value,
}

pub(super) fn readable_turn(id: &str, ordinal: u64) -> [Record; 4] {
    let [start, input, end] = delivered(id);
    // History pages use saved display facts rather than reconstructing them from old runs.
    let mut facts = Vec::new();
    put_one(&mut facts, 1, false, &ordinal);
    put_one(&mut facts, 2, false, &(AT + ordinal));
    put_one(&mut facts, 10, false, &id.to_owned());
    [
        start,
        input,
        end,
        Record::EntryFacts(EntryFacts::decode(&facts).unwrap().into()),
    ]
}

async fn before_exchange(root: &Path, chat: &Chat, key: &DeploymentKey) -> ReadProof {
    let registry = reader(root, key).await;
    let bind = bind(chat);
    let (send, mut receive) = mpsc::channel(16);
    registry
        .subscribe(&bind, SubscribeFrom::Start, send)
        .await
        .unwrap();
    let Delivery::Control(event) = next_control(&mut receive).await else {
        panic!("fresh stream refused")
    };
    drop(receive);
    let request =
        serde_json::from_value(json!({"form":"raw", "from_ordinal":1, "limit":1})).unwrap();
    let first = history::read(&registry, &bind, &request).await.unwrap();
    let page =
        json!({"form":"raw", "cursor":first["newer"].as_str().expect("there is a second message")});
    assert!(registry.stop_and_seal().await);
    ReadProof {
        cursor: event.0.into(),
        page,
    }
}

async fn check_read_proof(
    root: &Path,
    chat: &Chat,
    key: &DeploymentKey,
    proof: &ReadProof,
    expired: bool,
) {
    let registry = reader(root, key).await;
    let bind = bind(chat);
    let (send, mut receive) = mpsc::channel(16);
    registry
        .subscribe(
            &bind,
            SubscribeFrom::Resume {
                cursor: proof.cursor.clone(),
            },
            send,
        )
        .await
        .unwrap();
    let control = next_control(&mut receive).await;
    drop(receive);
    let page = history::read(
        &registry,
        &bind,
        &serde_json::from_value(proof.page.clone()).unwrap(),
    )
    .await;
    if expired {
        assert!(matches!(control, Delivery::CursorExpired), "{control:?}");
        assert!(
            matches!(
                page,
                Err(HistoryError::Refused {
                    code: "cursor_expired",
                    ..
                })
            ),
            "{page:?}"
        );
    } else {
        assert!(matches!(control, Delivery::Control(_)), "{control:?}");
        assert_eq!(page.unwrap()["messages"][0]["ordinal"], 2);
    }
    assert!(registry.stop_and_seal().await);
}

#[tokio::test]
async fn place_expires_the_backup_proofs_and_only_undo_expires_the_local_proofs() {
    for cipher in CIPHERS {
        let rig = Rig::new(true);
        let key = deployment(cipher);
        let old_computer = rig.base.join("old-computer");
        let old_class = StorageClass::Durable.store_root(&old_computer);
        let records = [readable_turn("first", 1), readable_turn("second", 2)].concat();
        let local = Chat::create(&rig.live(), "local", &key, &records).await;
        let backup = Chat::create(&old_class, "backup", &key, &records).await;
        let local_proof = before_exchange(&rig.state, &local, &key).await;
        let backup_proof = before_exchange(&old_computer, &backup, &key).await;
        check_read_proof(&old_computer, &backup, &key, &backup_proof, false).await;
        fs::remove_dir(rig.entry()).unwrap();
        fs::rename(old_class, rig.entry()).unwrap();
        rig.seal();
        rig.place().await.unwrap();
        let run = Attempt {
            keys: Some(&|| Ok(keys(&key))),
            ..Attempt::default()
        };
        rig.start(&run).await.unwrap();
        check_read_proof(&rig.state, &backup, &key, &backup_proof, true).await;
        check_read_proof(&rig.state, &local, &key, &local_proof, false).await;
        assert_eq!(repeat(&rig).await, Ok(UndoOutcome::Staged));
        let run = Attempt {
            keys: Some(&|| Ok(keys(&key))),
            ..Attempt::default()
        };
        rig.start_return(&run, AT + 1).await.unwrap();
        check_read_proof(&rig.state, &local, &key, &local_proof, true).await;
    }
}

#[tokio::test]
async fn undo_renews_a_local_history_above_the_higher_leaving_version() {
    for cipher in CIPHERS {
        let store = EditedStore::new(cipher, true).await;
        let rig = &store.rig;
        let before = store.local.head(&rig.previous(), &store.key);
        let placed = store.local.head(&rig.live(), &store.key);
        assert_eq!(placed.served_incarnation(), before.served_incarnation());
        assert_eq!(placed.history_version, before.history_version);

        let stale_identity = Id128([42; 16]);
        set_history(
            &store.local,
            &rig.live(),
            &store.key,
            Some(stale_identity),
            83,
        )
        .await;
        assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
        let attempt = Attempt {
            keys: Some(&|| Ok(keys(&store.key))),
            ..Attempt::default()
        };
        rig.start_return(&attempt, AT + 1).await.unwrap();
        let restored = store.local.head(&rig.live(), &store.key);
        assert_eq!(restored.incarnation, before.incarnation);
        assert_ne!(restored.served_incarnation(), before.served_incarnation());
        assert_ne!(restored.served_incarnation(), stale_identity);
        assert_eq!(restored.history_version, 84);
        assert!(restored
            .features
            .iter()
            .any(|name| name == REPLACED_HISTORY_FEATURE));
        assert!(!rig
            .live()
            .join("heads")
            .join(&store.incoming.addr.0)
            .exists());
    }
}

#[tokio::test]
async fn undo_refuses_when_the_leaving_history_version_cannot_be_advanced() {
    for cipher in CIPHERS {
        let store = EditedStore::new(cipher, true).await;
        let rig = &store.rig;
        set_history(&store.local, &rig.live(), &store.key, None, u64::MAX).await;
        assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
        let staged = snapshot(&rig.live());
        let attempt = Attempt {
            keys: Some(&|| Ok(keys(&store.key))),
            ..Attempt::default()
        };
        assert_eq!(rig.start_return(&attempt, AT + 1).await, Err(DAMAGED));
        assert!(matches!(record(rig).unwrap().phase, ReturnPhase::Staged));
        assert_eq!(snapshot(&rig.live()), staged);
        assert_eq!(attempt.callbacks.get(), 0);
    }
}

#[tokio::test]
async fn undo_cuts_before_the_exchange_record_then_installs_the_bound_heads() {
    for step in [
        "return exchange ID drawn",
        "settle installed history",
        "before return floors",
        "return floors raised",
    ] {
        let store = EditedStore::new(Cipher::None, true).await;
        let rig = &store.rig;
        let forward = pointer(rig);
        assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
        let before = snapshot(&rig.live());
        {
            let _cut = cut_at(step);
            assert_eq!(
                rig.start_return(&Attempt::default(), AT + 1).await,
                Err(STOP),
                "{step}"
            );
        }
        assert_eq!(pointer(rig), forward);
        assert!(matches!(record(rig).unwrap().phase, ReturnPhase::Staged));
        assert_eq!(snapshot(&rig.live()), before);
        let floor = read_floor(&rig.state.join(FEATURE_FLOOR_FILENAME)).unwrap();
        assert!(floor.contains(RESTORE_SENDS_FEATURE));
        rig.start_return(&Attempt::default(), AT + 2).await.unwrap();
        let after = store.local.head(&rig.live(), &store.key);
        assert!(after.history_identity.is_some());
        assert_ne!(pointer(rig), forward);
    }
}
