use broca_module::session_cmd::SendKey;
use broca_module::store_status::outgoing::{SenderList, Snapshot};
use broca_protocol::content::{ContentBlock, MediaKind, MediaRef, Message, Role};
use broca_protocol::{BindIdentity, BindPrincipal};
use broca_session_store::codec::hex;
use broca_session_store::head::SessionTriple;
use broca_session_store::session::NewInputMedia;
use broca_session_store::OpeningAgentId;
use sha2::{Digest, Sha256};

use super::{
    acquire, checkpoint_files, delivered, deployment, fixture_sender, fs, prepare_return, ready,
    settled, snapshot, stage_for_return, Attempt, Chat, Cipher, DeploymentKey, Evidence,
    LocalBackend, NonZeroU128, Record, Rig, SendCheckpointPredecessor, Session, SessionAddr,
    SqliteStore, AT, INDEX, RETURN_PREVIOUS, RUN,
};

const CHAT: &str = "retained-chat";
const DROPPED: &str = "accepted-before-place";
const NEW: &str = "accepted-after-place";
const FRESH: &str = "never-accepted";
const TEXT: &str = "private fixture message for checkpoint proof";
const MEDIA: &[u8] = b"private fixture image bytes for checkpoint proof";

async fn write_history(
    rig: &Rig,
    key: &DeploymentKey,
    worker: &OpeningAgentId,
    send_id: &str,
) -> Chat {
    let bind = BindIdentity::new("/fixture/old-project", "broca", CHAT);
    let addr = SessionAddr(broca_core::session_addr(&bind));
    let triple = broca_module::store_open::triple(&bind);
    let mut writer = Session::create_with_opening_agent_id(
        LocalBackend::for_state_root(rig.live(), &rig.state),
        addr.clone(),
        triple.clone(),
        key,
        false,
        Some(worker.clone()),
    )
    .await
    .unwrap();
    let [start, Record::Input(mut input), end] = delivered(send_id) else {
        unreachable!()
    };
    input.message = Message::new(
        Role::User,
        vec![
            ContentBlock::Text { text: TEXT.into() },
            ContentBlock::Media(MediaRef {
                kind: MediaKind::Image,
                mime: "image/png".into(),
                byte_size: MEDIA.len() as u64,
                sha256: hex(&Sha256::digest(MEDIA)),
                width: Some(1),
                height: Some(1),
            }),
        ],
    )
    .into();
    writer
        .append_input_media(
            &[start, Record::Input(input), end],
            vec![NewInputMedia {
                record: 1,
                message: 0,
                block: 1,
                part: None,
                bytes: MEDIA.to_vec(),
            }],
            true,
        )
        .await
        .unwrap();
    writer.close().await.unwrap();
    Chat { addr, triple }
}

fn assert_membership(
    proof: &Snapshot,
    retained: &Chat,
    other_chat: &Chat,
    worker: &OpeningAgentId,
    expected: &[&str],
) {
    let sender = fixture_sender();
    let other_sender = BindPrincipal::Reserved {
        module_id: "other-sender".into(),
    };
    let other_worker = OpeningAgentId::new("other-worker").unwrap();
    let hit = |chat: &SessionTriple, worker, sender: &BindPrincipal, id: &str| {
        proof
            .select_names(chat, None, worker)
            .matches_send(
                &SendKey::SendId(id.into()),
                Some(sender),
                SenderList::Accepted(&[]),
            )
            .unwrap()
    };

    for id in [DROPPED, NEW, FRESH] {
        let accepted = expected.contains(&id);
        assert_eq!(hit(&retained.triple, None, &sender, id), accepted, "{id}");
        // Use another triple so the retained chat's reference cannot mask a worker mismatch.
        assert_eq!(
            hit(&other_chat.triple, Some(worker), &sender, id),
            accepted,
            "{id} under the opening worker"
        );
        assert!(!hit(&other_chat.triple, Some(worker), &other_sender, id));
        assert!(!hit(&other_chat.triple, Some(&other_worker), &sender, id));
        assert!(!hit(&other_chat.triple, None, &sender, id));
    }

    // The payload is a 32-byte header and two groups (chat and worker), each with a
    // 40-byte group header and exactly one 32-byte fingerprint per expected ID.
    assert_eq!(
        proof.checkpoint_len().unwrap(),
        32 + 2 * (40 + 32 * expected.len() as u64)
    );
}

#[tokio::test]
async fn undo_checkpoint_keeps_sends_only_seen_before_place() {
    let rig = Rig::new(true);
    let live = rig.live();
    fs::remove_file(live.join("local")).unwrap();
    let key = deployment(Cipher::None);
    let worker = OpeningAgentId::new("fixture-worker").unwrap();
    let retained = write_history(&rig, &key, &worker, DROPPED).await;
    let incoming = Chat::create(&rig.entry(), "incoming-only", &key, &[]).await;
    let original_before = snapshot(&live);
    rig.seal();
    let backup_before = snapshot(&rig.backup);
    drop(SqliteStore::open(rig.state.join(INDEX)).unwrap());
    rig.place().await.unwrap();

    rig.start(&Attempt {
        keys: Some(&|| Ok(settled(key.duplicate_for_worker()))),
        ..Attempt::default()
    })
    .await
    .unwrap();
    rig.acknowledged();
    assert_eq!(snapshot(&rig.previous()), original_before);
    let place_seal = {
        let lock = acquire(&rig.state).unwrap();
        Evidence::new(&lock, RUN)
            .unwrap()
            .read_send_pointer()
            .unwrap()
            .unwrap()
            .seal()
            .unwrap()
            .clone()
    };
    let place_id = place_seal.exchange();

    // Place kept the original chat. The synthetic history below, not Place, removes
    // the earlier send from the live class that Undo reads.
    for folder in ["heads", "logs", "objects"] {
        let path = live.join(folder).join(&retained.addr.0);
        if path.is_dir() {
            fs::remove_dir_all(path).unwrap();
        }
    }
    let replacement = write_history(&rig, &key, &worker, NEW).await;
    assert_eq!(replacement.addr, retained.addr);
    assert_eq!(replacement.triple, retained.triple);
    let live_before_undo = snapshot(&live);

    stage_for_return(&rig).await;
    let staged_original = rig.private().join(RETURN_PREVIOUS);
    assert_eq!(snapshot(&staged_original), original_before);
    fs::remove_dir_all(&rig.undo).unwrap();
    assert!(!rig.undo.exists());

    let mut ids = (1..=3)
        .filter_map(NonZeroU128::new)
        .filter(|id| *id != place_id);
    let undo_id = ids.next().unwrap();
    let control_id = ids.next().unwrap();
    let mut undo_seals = Vec::new();
    {
        let lock = acquire(&rig.state).unwrap();
        let evidence = Evidence::new(&lock, RUN).unwrap();
        let previous = evidence.reopen_send_checkpoint(&place_seal).unwrap();
        for (id, predecessor) in [
            (undo_id, SendCheckpointPredecessor::Previous(&previous)),
            (control_id, SendCheckpointPredecessor::FirstExchange),
        ] {
            let prepared = prepare_return(
                &lock,
                AT,
                |_| ready(Ok(settled(key.duplicate_for_worker()))),
                |_| Ok(()),
            )
            .await
            .unwrap()
            .unwrap();
            let batches = prepared.outgoing_batches();
            assert_eq!(batches.len(), 2);
            assert!(batches[&incoming.addr].entries().is_empty());
            let batch = &batches[&retained.addr];
            assert_eq!(batch.entries().len(), 2);
            assert!(!batch.contains(&fixture_sender(), DROPPED).unwrap());
            assert!(batch.contains(&fixture_sender(), NEW).unwrap());
            let staged = prepared.stage_checkpoint(id, predecessor).unwrap();
            undo_seals.push(staged.seal().clone());
        }
    }

    let lock = acquire(&rig.state).unwrap();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    assert_eq!(
        evidence.read_send_pointer().unwrap().unwrap().seal(),
        Some(&place_seal)
    );
    for (id, seal, expected) in [
        (place_id, &place_seal, &[DROPPED][..]),
        (undo_id, &undo_seals[0], &[DROPPED, NEW][..]),
        (control_id, &undo_seals[1], &[NEW][..]),
    ] {
        let checkpoint = evidence.reopen_send_checkpoint(seal).unwrap();
        assert_eq!(checkpoint.snapshot().exchange_id(), id);
        assert_membership(
            checkpoint.snapshot(),
            &retained,
            &incoming,
            &worker,
            expected,
        );
    }
    let proofs = checkpoint_files(&rig);
    assert_eq!(proofs.len(), 3);
    for path in proofs {
        let bytes = fs::read(&path).unwrap();
        for private in [TEXT.as_bytes(), MEDIA] {
            assert!(
                !bytes.windows(private.len()).any(|window| window == private),
                "{path:?}"
            );
        }
    }

    assert_eq!(snapshot(&rig.backup), backup_before);
    assert_eq!(snapshot(&staged_original), original_before);
    assert_eq!(snapshot(&live), live_before_undo);
    drop(lock);

    let attempt = Attempt {
        keys: Some(&|| Ok(settled(key.duplicate_for_worker()))),
        ..Attempt::default()
    };
    rig.start_return(&attempt, AT + 1).await.unwrap();
    assert_eq!(attempt.counts(), (0, 1, 1));
    let lock = acquire(&rig.state).unwrap();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let pointer = evidence.read_send_pointer().unwrap().unwrap();
    let published = pointer.seal().unwrap();
    assert_eq!(published.previous_id(), Some(place_id));
    assert_ne!(published.exchange(), undo_id);
    assert_ne!(published.exchange(), control_id);
    let checkpoint = evidence.reopen_send_checkpoint(published).unwrap();
    assert_membership(
        checkpoint.snapshot(),
        &retained,
        &incoming,
        &worker,
        &[DROPPED, NEW],
    );
    assert_eq!(checkpoint_files(&rig).len(), 2);
    rig.acknowledged();
}
