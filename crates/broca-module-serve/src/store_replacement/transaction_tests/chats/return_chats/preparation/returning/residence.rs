use broca_module::store_open::replacement::Outcome;
use broca_records::floor::{FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME};
use broca_session_store::head::Residence;
use broca_session_store::keys;
use broca_session_store::record::{PartKind, PartRef};
use broca_session_store::session::moves::{freeze, release, release_to_archive};
use broca_session_store::setup::SetupStore;

use super::super::{
    assert_refused, prepare_return, read_staged_return, KeyRequirements, LocalBackend, AT, DAMAGED,
    KEY_NEEDED, STOPPED,
};
use super::*;

#[tokio::test]
async fn prepare_return_blank_and_only_moving_copies_need_no_floor() {
    for (moving, cipher) in [
        (false, Cipher::None),
        (true, Cipher::None),
        (true, Cipher::XChaCha20Poly1305),
    ] {
        let rig = Rig::new(true);
        fs::remove_file(rig.live().join("local")).unwrap();
        let key = deployment(cipher);
        let chat = if moving {
            let chat = Chat::create(&rig.live(), "moving", &key, &[]).await;
            freeze_chat(&rig, &chat, &key).await;
            Some(chat)
        } else {
            None
        };
        restore(&rig, &key).await;
        stage_rig(&rig).await;
        let lock = acquire(&rig.state).unwrap();
        let staged = read_staged_return(&lock).unwrap().unwrap();
        let (source, original_digest) = staged.original().unwrap();
        let before = snapshot(&rig.state);
        let prepared = prepare_return(
            &lock,
            AT,
            |required| {
                if cipher == Cipher::None {
                    assert!(required.is_empty());
                } else {
                    let expected: KeyRequirements = [vec![9]].into();
                    assert_eq!(required, expected);
                }
                ready(Ok(settled(&key)))
            },
            |_| Ok(()),
        )
        .await
        .unwrap()
        .unwrap();
        let facts = prepared.prepared().unwrap();
        assert_eq!(facts.chats.len(), usize::from(moving));
        let path = prepared.working_path().unwrap();
        if let Some(chat) = chat {
            assert_eq!(facts.chats[&chat.addr].outcome, Outcome::Fenced);
            assert_eq!(
                facts.chats[&chat.addr].residence,
                Residence::Moving(CUT.to_owned())
            );
            assert!(prepared.outgoing_batches().contains_key(&chat.addr));
        }
        assert_eq!(snapshot(path), snapshot(source));
        assert_eq!(prepared.final_digest(), Some(original_digest));
        let work = path.parent().unwrap();
        prepared.recheck().unwrap();
        for name in [FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME] {
            let floor = work.join(name);
            assert!(!floor.exists());
            fs::write(&floor, b"floor added after preparation").unwrap();
            assert_eq!(prepared.recheck(), Err(STOPPED));
            fs::remove_file(floor).unwrap();
            prepared.recheck().unwrap();
        }
        drop(prepared);
        assert!(attempts(&rig).is_empty());
        assert_eq!(snapshot(&rig.state), before);
    }
}

#[tokio::test]
async fn prepare_return_keeps_damaged_moved_and_archived_setup_fenced() {
    for archived in [false, true] {
        let rig = Rig::new(true);
        let key = deployment(Cipher::None);
        let (part, setup) = setup_part(&rig, &key, Cipher::None).await;
        let chat = Chat::create(&rig.live(), "fenced", &key, &turn(vec![part])).await;
        freeze_chat(&rig, &chat, &key).await;
        let backend = LocalBackend::new(rig.live());
        if archived {
            release_to_archive(
                &backend,
                &chat.addr,
                CUT,
                "00112233445566778899aabbccddeeff",
                &key,
            )
            .await
            .unwrap();
            fs::remove_file(&setup).unwrap();
        } else {
            release(&backend, &chat.addr, CUT, "receiver", None, &key)
                .await
                .unwrap();
            fs::write(&setup, b"damaged fenced setup").unwrap();
        }
        drop(backend);
        let residence = chat.head(&rig.live(), &key).residence;
        let original = snapshot(&rig.live());
        stage_return_with_original_refused_by_checked_place(&rig, &key, &chat, "fenced").await;
        let lock = acquire(&rig.state).unwrap();
        let before = snapshot(&rig.state);
        let prepared = prepare_return(&lock, AT, |_| ready(Ok(settled(&key))), |_| Ok(()))
            .await
            .unwrap()
            .unwrap();
        let facts = &prepared.prepared().unwrap().chats[&chat.addr];
        assert_eq!(facts.outcome, Outcome::Fenced);
        assert_eq!(facts.residence, residence);
        assert_eq!(snapshot(prepared.working_path().unwrap()), original);
        prepared.recheck().unwrap();
        drop(prepared);
        assert_eq!(snapshot(&rig.state), before);
    }
}

#[tokio::test]
async fn prepare_return_checks_other_setup_grants_after_opening_the_head() {
    for fenced in [false, true] {
        let rig = Rig::new(true);
        let key = deployment(Cipher::XChaCha20Poly1305);
        let alternate = || DeploymentKey::new(27, &[23; 32]);
        let (part, _) = setup_part(&rig, &alternate(), Cipher::XChaCha20Poly1305).await;
        let chat = Chat::create(&rig.live(), "needs-setup", &key, &turn(vec![part])).await;
        freeze_chat(&rig, &chat, &key).await;
        if fenced {
            assert!(key.install(alternate()));
            release(
                &LocalBackend::new(rig.live()),
                &chat.addr,
                CUT,
                "receiver",
                None,
                &key,
            )
            .await
            .unwrap();
        }
        add_alternative(&rig, &chat, &key, &alternate());
        // A chat still moving can have a complete send ledger. A moved chat can
        // no longer prove its sends here; only the staged-Undo fixture uses it.
        if fenced {
            stage_return_with_original_refused_by_checked_place(&rig, &key, &chat, "needs-setup")
                .await;
        } else {
            restore(&rig, &key).await;
            stage_rig(&rig).await;
        }
        let lock = acquire(&rig.state).unwrap();
        let before = snapshot(&rig.state);
        let exact: KeyRequirements = [vec![9], vec![9, 27]].into();
        for (status, grants, expected) in [
            (KeyStatus::Settled, vec![9, 27], Some(KEY_NEEDED)),
            (KeyStatus::NotSettled, vec![9, 27], Some(STOPPED)),
            (KeyStatus::Settled, vec![9], (!fenced).then_some(DAMAGED)),
        ] {
            let reply = deployment(Cipher::XChaCha20Poly1305);
            reply.set_granted(grants.into_iter().collect());
            let result = prepare_return(
                &lock,
                AT,
                |required| {
                    assert_eq!(required, exact);
                    ready(Ok(PreparationKeys {
                        deployment: Arc::new(reply),
                        status,
                    }))
                },
                |_| Ok(()),
            )
            .await;
            if let Some(expected) = expected {
                assert_refused(result, expected);
            } else {
                result.unwrap().unwrap().recheck().unwrap();
            }
            assert!(attempts(&rig).is_empty());
            assert_eq!(snapshot(&rig.state), before);
        }
    }
}

#[tokio::test]
async fn prepare_return_does_not_ignore_io_errors_in_fenced_setup() {
    let rig = Rig::new(true);
    let key = deployment(Cipher::None);
    let (part, setup) = setup_part(&rig, &key, Cipher::None).await;
    let chat = Chat::create(&rig.live(), "fenced", &key, &turn(vec![part])).await;
    freeze_chat(&rig, &chat, &key).await;
    release(
        &LocalBackend::new(rig.live()),
        &chat.addr,
        CUT,
        "receiver",
        None,
        &key,
    )
    .await
    .unwrap();
    fs::remove_file(&setup).unwrap();
    fs::create_dir(&setup).unwrap();
    stage_return_with_original_refused_by_checked_place(&rig, &key, &chat, "fenced").await;
    let lock = acquire(&rig.state).unwrap();
    let before = snapshot(&rig.state);
    let result = prepare_return(&lock, AT, |_| ready(Ok(settled(&key))), |_| Ok(())).await;
    assert_refused(result, STOPPED);
    assert!(attempts(&rig).is_empty());
    assert_eq!(snapshot(&rig.state), before);
}

const CUT: &str = "fixture-cut";

async fn freeze_chat(rig: &Rig, chat: &Chat, key: &DeploymentKey) {
    let backend = LocalBackend::new(rig.live());
    let (_, version) = backend.read_stored_head(&chat.addr).unwrap().unwrap();
    freeze(&backend, &chat.addr, version, CUT, key)
        .await
        .unwrap();
}

async fn setup_part(
    rig: &Rig,
    key: &DeploymentKey,
    cipher: Cipher,
) -> (PartRef, std::path::PathBuf) {
    let setup = key.setup_key_for(cipher).unwrap();
    let backend = LocalBackend::new(rig.live());
    let (part, _) = SetupStore::new(&backend, &setup)
        .put(PartKind::Plan, b"setup needed by the original only")
        .await
        .unwrap();
    let name = setup.name(&part.digest);
    let path = if let Some(name) = name.strip_prefix("plain/") {
        rig.live().join("setup-plain").join(name)
    } else {
        rig.live().join("setup").join(name)
    };
    (part, path)
}

fn add_alternative(rig: &Rig, chat: &Chat, key: &DeploymentKey, alternate: &DeploymentKey) {
    let (stored, version) = LocalBackend::new(rig.live())
        .read_stored_head(&chat.addr)
        .unwrap()
        .unwrap();
    let (mut head, data) = broca_session_store::head::open(&stored, key).unwrap();
    let mut wrapped = head.keys[0].clone();
    wrapped.deployment = 27;
    wrapped.wrapped.0 = keys::wrap(alternate, &head.session_id, &data).unwrap();
    head.keys.push(wrapped);
    let mut published = version.to_le_bytes().to_vec();
    published.extend(broca_session_store::head::seal(&head, &data));
    fs::write(
        rig.live().join("heads").join(&chat.addr.0).join("head"),
        published,
    )
    .unwrap();
}

pub(super) async fn replace_outgoing(rig: &Rig, chat: &Chat, name: &str, key: &DeploymentKey) {
    for folder in ["heads", "logs", "objects"] {
        let dir = rig.live().join(folder).join(&chat.addr.0);
        if dir.is_dir() {
            fs::remove_dir_all(dir).unwrap();
        }
    }
    let outgoing = Chat::create(&rig.live(), name, key, &[]).await;
    assert_eq!(outgoing.addr, chat.addr);
}
