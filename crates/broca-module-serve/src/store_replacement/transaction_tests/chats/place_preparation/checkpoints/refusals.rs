use std::collections::BTreeMap;

use broca_module::store_status::StatusError;
use broca_protocol::BindIdentity;

use super::super::super::outgoing_fixture::{
    assert_published_sends, edit_head, sealed_part, tear_last_send, UNSUPPORTED_RESIDENCES,
};
use super::{
    acquire, assert_batches, checkpoint_files, delivered, fs, head, incoming_key, observe,
    outgoing_key, placed_with_distinct_keys, prepare_checked_place, ready, settled, snapshot,
    sole_chat, Boundary, Chat, CheckError, Evidence, Fingerprints, KeyRequirements, KeyStatus,
    LocalBackend, PreparationKeys, Rig, SendCheckpointPredecessor, SessionAddr, AT, DAMAGED,
    EXCHANGE, INCOMING_KEY, OUTGOING_KEY, READ_OUTGOING_LEDGER, RUN, STAGE_DIR,
};

fn requirements() -> KeyRequirements {
    [vec![INCOMING_KEY], vec![OUTGOING_KEY]].into()
}

fn both_keys() -> PreparationKeys {
    let key = incoming_key();
    assert!(key.install(outgoing_key()));
    settled(key)
}

fn outgoing_chat(rig: &Rig) -> Chat {
    let backend = LocalBackend::new(rig.live());
    let addr = sole_chat(&rig.live());
    let (bytes, _) = backend.read_stored_head(&addr).unwrap().unwrap();
    let triple = head::open(&bytes, &outgoing_key()).unwrap().0.triple;
    Chat { addr, triple }
}

fn sources(rig: &Rig) -> [BTreeMap<String, Vec<u8>>; 3] {
    [
        snapshot(&rig.live()),
        snapshot(&rig.private().join(STAGE_DIR)),
        snapshot(&rig.backup),
    ]
}

async fn assert_preparation_refusal(
    rig: &Rig,
    key_reply: Option<PreparationKeys>,
    expected: CheckError,
) {
    let lock = acquire(&rig.state).unwrap();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let journal = evidence.read_journal().unwrap().unwrap();
    let before = sources(rig);
    assert!(checkpoint_files(rig).is_empty());
    let _observer = observe(|point, _| {
        assert_ne!(point, Boundary::Step(READ_OUTGOING_LEDGER));
        Ok(())
    });
    let mut requests = 0;
    let expected_requests = usize::from(key_reply.is_some());
    let result = prepare_checked_place(
        &lock,
        &evidence,
        &journal,
        AT,
        |required| {
            requests += 1;
            assert_eq!(required, requirements());
            ready(Ok(key_reply.expect("refusal must precede the key request")))
        },
        |_| Ok(()),
    )
    .await;
    assert_eq!(result.err(), Some(expected));
    assert_eq!(requests, expected_requests);
    assert!(checkpoint_files(rig).is_empty());
    assert_eq!(sources(rig), before);
}

#[tokio::test]
async fn checked_place_classifies_a_missing_outgoing_key_by_vault_status() {
    let rig = placed_with_distinct_keys().await;
    for (status, error) in [
        (
            KeyStatus::Settled,
            CheckError::Refused("needs_recovery_key"),
        ),
        (KeyStatus::NotSettled, CheckError::NotFinished),
    ] {
        let mut keys = settled(incoming_key());
        keys.status = status;
        keys.deployment
            .set_granted([INCOMING_KEY, OUTGOING_KEY].into());
        assert!(keys.deployment.has_key(INCOMING_KEY));
        assert!(!keys.deployment.has_key(OUTGOING_KEY));
        assert_preparation_refusal(&rig, Some(keys), error).await;
    }
}

#[tokio::test]
async fn checked_place_refuses_unaccounted_outgoing_logs_before_requesting_keys() {
    for keep_head_dir in [false, true] {
        let rig = placed_with_distinct_keys().await;
        let live = rig.live();
        let orphan = Chat::create(&live, "orphan", &outgoing_key(), &delivered("lost")).await;
        let head_dir = live.join("heads").join(&orphan.addr.0);
        if keep_head_dir {
            fs::remove_file(head_dir.join("head")).unwrap();
        } else {
            fs::remove_dir_all(&head_dir).unwrap();
        }
        assert!(!snapshot(&live.join("logs").join(&orphan.addr.0)).is_empty());
        assert_preparation_refusal(&rig, None, DAMAGED).await;
        assert_eq!(head_dir.is_dir(), keep_head_dir);
    }
}

#[tokio::test]
async fn checked_place_reads_closed_outgoing_ledgers_but_refuses_unfinished_or_damaged_ones() {
    for (index, residence) in UNSUPPORTED_RESIDENCES.into_iter().enumerate() {
        let rig = placed_with_distinct_keys().await;
        let chat = outgoing_chat(&rig);
        edit_head(&rig.live(), &chat.addr, &outgoing_key(), |head, _| {
            head.residence = residence(head);
        });
        if index >= 2 {
            assert_preparation_refusal(&rig, Some(both_keys()), DAMAGED).await;
            continue;
        }
        // A terminal head is not readable by a client, but copying this unrelated chat
        // through a restore still requires reading its outgoing send evidence.
        let before = snapshot(&rig.live());
        {
            let lock = acquire(&rig.state).unwrap();
            let evidence = Evidence::new(&lock, RUN).unwrap();
            let journal = evidence.read_journal().unwrap().unwrap();
            let prepared = prepare_checked_place(
                &lock,
                &evidence,
                &journal,
                AT,
                |_| ready(Ok(both_keys())),
                |_| Ok(()),
            )
            .await
            .unwrap();
            assert!(prepared.outgoing_batches().contains_key(&chat.addr));
            let candidate = snapshot(prepared.candidate().path());
            for (path, bytes) in &before {
                assert_eq!(&candidate[path], bytes);
            }
        }
        let open = chat.head(&rig.live(), &outgoing_key()).open_log.unwrap();
        let path = rig
            .live()
            .join("logs")
            .join(&chat.addr.0)
            .join(broca_session_store::codec::hex(&open.change.0));
        fs::write(path, b"damaged terminal ledger").unwrap();
        assert_preparation_refusal(&rig, Some(both_keys()), DAMAGED).await;
    }
}

#[tokio::test]
async fn checked_place_requires_an_update_for_an_unknown_outgoing_head_feature() {
    let rig = placed_with_distinct_keys().await;
    let chat = outgoing_chat(&rig);
    edit_head(&rig.live(), &chat.addr, &outgoing_key(), |head, _| {
        head.features.push("future-feature".into());
    });
    assert_preparation_refusal(&rig, None, CheckError::Refused("update_required")).await;
}

async fn assert_unreadable_ledger(rig: &Rig, chat: &Chat) {
    let view = chat.view(&rig.live(), &outgoing_key()).await;
    assert!(matches!(
        Fingerprints::collect(&view).await,
        Err(StatusError::Session(_))
    ));
    drop(view);
    assert_preparation_refusal(rig, Some(both_keys()), DAMAGED).await;
}

#[tokio::test]
async fn checked_place_finishes_with_only_complete_sends_before_a_torn_tail() {
    use super::{Cipher, CoverageFixture, Original};

    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let fixture = CoverageFixture::placed(cipher, Original::Chats).await;
        let (chat, _) = fixture.local.as_ref().unwrap();
        tear_last_send(&fixture.rig, chat, &fixture.key).await;
        fixture.install().await;
        assert_published_sends(&fixture.rig, chat, &["sealed", "queued"]);
    }
}

#[tokio::test]
async fn checked_place_refuses_a_missing_sealed_outgoing_ledger_segment() {
    let rig = placed_with_distinct_keys().await;
    let chat = outgoing_chat(&rig);
    fs::remove_file(sealed_part(&rig, &chat, &outgoing_key(), "l").await).unwrap();
    assert_unreadable_ledger(&rig, &chat).await;
}

#[tokio::test]
async fn checked_place_lists_a_headless_outgoing_chat_but_cannot_stage_it() {
    let rig = placed_with_distinct_keys().await;
    let chat = outgoing_chat(&rig);
    let bind = BindIdentity::new("/fixture/old-project", "broca", "unpublished");
    let unpublished = SessionAddr(broca_core::session_addr(&bind));
    let head_dir = rig.live().join("heads").join(&unpublished.0);
    fs::create_dir(&head_dir).unwrap();
    let lock = acquire(&rig.state).unwrap();
    let evidence = Evidence::new(&lock, RUN).unwrap();
    let journal = evidence.read_journal().unwrap().unwrap();
    let before = sources(&rig);
    let mut requests = Vec::new();
    let prepared = prepare_checked_place(
        &lock,
        &evidence,
        &journal,
        AT,
        |required| {
            requests.push(required);
            ready(Ok(both_keys()))
        },
        |_| Ok(()),
    )
    .await
    .unwrap();
    assert_eq!(requests, [requirements()]);
    assert_eq!(prepared.headless_outgoing(), [unpublished]);
    assert_batches(&[(&chat, &["before-place"])], prepared.outgoing_batches());
    prepared.recheck().unwrap();
    assert!(checkpoint_files(&rig).is_empty());
    assert_eq!(
        prepared
            .stage_checkpoint(EXCHANGE, SendCheckpointPredecessor::FirstExchange)
            .err(),
        Some(DAMAGED)
    );
    assert!(checkpoint_files(&rig).is_empty());
    assert_eq!(sources(&rig), before);
    assert!(fs::read_dir(head_dir).unwrap().next().is_none());
}
