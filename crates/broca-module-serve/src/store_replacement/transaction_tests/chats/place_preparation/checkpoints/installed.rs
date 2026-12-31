use std::cell::Cell;
use std::rc::Rc;

use broca_module::session_cmd::SendKey;
use broca_module::store_status::outgoing::{SenderList, Snapshot};

use super::{
    acquire, checkpoint_files, delivered, deployment, fixture_sender, fs, incoming_key, observe,
    placed_with_distinct_keys, required_for, settled, snapshot, Attempt, Boundary, Chat,
    CheckError, Cipher, CoverageFixture, Evidence, KeyRequirements, KeyStatus, Original,
    PreparationKeys, Rig, SendCheckpointDirection, SendCheckpointExchange,
    SendCheckpointPredecessor, SendCheckpointSeal, INCOMING_KEY, OUTGOING_KEY,
    READ_OUTGOING_LEDGER,
};
use crate::store_replacement::evidence::send_pointer::NAME as POINTER;
use crate::store_replacement::evidence::{ExchangeState, JournalPhase};

fn accepted(proof: &Snapshot, chat: &Chat, id: &str) -> bool {
    proof
        .select_names(&chat.triple, None, None)
        .matches_send(
            &SendKey::SendId(id.into()),
            Some(&fixture_sender()),
            SenderList::Accepted(&[]),
        )
        .unwrap()
}

fn pointer(rig: &Rig) -> SendCheckpointSeal {
    let lock = acquire(&rig.state).unwrap();
    Evidence::new(&lock, rig.run)
        .unwrap()
        .read_send_pointer()
        .unwrap()
        .unwrap()
        .seal()
        .unwrap()
        .clone()
}

#[tokio::test]
async fn start_commits_one_seal_in_all_records_with_sealed_and_queued_sends_or_empty_inventory() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for original in [Original::Chats, Original::Absent] {
            let fixture = CoverageFixture::placed(cipher, original).await;
            let rig = &fixture.rig;
            let stopped = Rc::new(Cell::new(false));
            let hit = stopped.clone();
            let observer = observe(move |at, _| {
                if at == Boundary::Step("after complete journal") {
                    hit.set(true);
                    return Err(CheckError::NotFinished);
                }
                Ok(())
            });
            let keys = || Ok(settled(fixture.key.duplicate_for_worker()));
            let attempt = Attempt {
                keys: Some(&keys),
                ..Attempt::default()
            };
            assert_eq!(rig.start(&attempt).await, Err(CheckError::NotFinished));
            drop(observer);
            assert!(stopped.get());
            assert_eq!(attempt.counts(), (2, 1, 1));
            assert_eq!(attempt.required.get().unwrap(), &required_for(cipher));
            let JournalPhase::Complete(intent) = rig.journal().phase else {
                panic!("expected a complete journal");
            };
            assert!(
                matches!(rig.receipt().exchange, ExchangeState::Complete(saved) if saved == intent)
            );
            assert_eq!(pointer(rig), intent.send_checkpoint);
            assert_eq!(checkpoint_files(rig).len(), 1);
            {
                let lock = acquire(&rig.state).unwrap();
                let evidence = Evidence::new(&lock, rig.run).unwrap();
                let proof = evidence
                    .reopen_send_checkpoint(&intent.send_checkpoint)
                    .unwrap();
                assert_eq!(
                    proof.snapshot().exchange_id(),
                    intent.send_checkpoint.exchange()
                );
                if let Some((chat, empty)) = &fixture.local {
                    assert!(accepted(proof.snapshot(), chat, "sealed"));
                    assert!(accepted(proof.snapshot(), chat, "queued"));
                    assert!(!accepted(proof.snapshot(), empty, "queued"));
                    assert!(!accepted(proof.snapshot(), &fixture.incoming, "queued"));
                } else {
                    assert_eq!(proof.snapshot().checkpoint_len().unwrap(), 32);
                    assert!(!rig.previous().exists());
                }
            }
            let retry = Attempt::default();
            rig.start(&retry).await.unwrap();
            assert_eq!(retry.counts(), (1, 0, 0));
            rig.acknowledged();
        }
    }
}

#[tokio::test]
async fn start_requests_the_combined_keys_and_leaves_no_intent_if_the_outgoing_key_is_missing() {
    for (status, error) in [
        (
            KeyStatus::Settled,
            CheckError::Refused("needs_recovery_key"),
        ),
        (KeyStatus::NotSettled, CheckError::NotFinished),
    ] {
        let rig = placed_with_distinct_keys().await;
        let before = snapshot(&rig.live());
        let reads = Rc::new(Cell::new(0));
        let seen = reads.clone();
        let _observer = observe(move |point, _| {
            if point == Boundary::Step(READ_OUTGOING_LEDGER) {
                seen.set(seen.get() + 1);
            }
            Ok(())
        });
        let keys = || {
            Ok(PreparationKeys {
                status,
                ..settled(incoming_key())
            })
        };
        let attempt = Attempt {
            keys: Some(&keys),
            ..Attempt::default()
        };
        assert_eq!(rig.start(&attempt).await, Err(error));
        assert_eq!(attempt.counts(), (1, 1, 0));
        assert_eq!(
            attempt.required.get().unwrap(),
            &KeyRequirements::from([vec![INCOMING_KEY], vec![OUTGOING_KEY]])
        );
        assert_eq!(reads.get(), 0);
        assert!(matches!(rig.journal().phase, JournalPhase::Placed));
        assert!(matches!(
            rig.receipt().exchange,
            ExchangeState::NotStarted { .. }
        ));
        assert!(!rig.state.join(POINTER).exists());
        assert!(checkpoint_files(&rig).is_empty());
        assert_eq!(snapshot(&rig.live()), before);
        assert!(!rig.previous().exists());
    }
}

#[tokio::test]
async fn later_places_use_the_pointer_predecessor_and_retain_only_one_generation_of_files() {
    let first = CoverageFixture::placed(Cipher::None, Original::Chats).await;
    first.install().await;
    let (first_chat, _) = first.local.as_ref().unwrap();
    let first_seal = pointer(&first.rig);
    let file = |seal: &SendCheckpointSeal| {
        first
            .rig
            .state
            .join(format!("restore-sends/{:032x}.bin", seal.exchange().get()))
    };
    let mut previous = first_seal.clone();
    let key = deployment(Cipher::None);
    for (run, id) in [
        ("transaction-second", "second-only"),
        ("transaction-third", "third-only"),
    ] {
        let mut rig = Rig::new(false);
        rig.run = run;
        rig.state.clone_from(&first.rig.state);
        // Model the old chats being removed between restores. A fresh scan of the live
        // class cannot account for either send from the first checkpoint.
        broca_test_support::remove_rig_dir(rig.live());
        fs::create_dir(rig.live()).unwrap();
        let outgoing = Chat::create(&rig.live(), id, &key, &delivered(id)).await;
        Chat::create(&rig.entry(), run, &key, &[]).await;
        rig.seal();
        rig.place().await.unwrap();
        rig.start(&Attempt::default()).await.unwrap();
        rig.acknowledged();

        let receipt = rig.receipt();
        let ExchangeState::Complete(intent) = &receipt.exchange else {
            panic!("expected a complete receipt for {run}");
        };
        let seal = pointer(&rig);
        assert_eq!(seal, intent.send_checkpoint);
        assert_ne!(seal.exchange(), previous.exchange());
        assert!(file(&previous).is_file());
        assert_eq!(file(&first_seal).is_file(), run == "transaction-second");
        assert_eq!(checkpoint_files(&rig).len(), 2);
        {
            let lock = acquire(&rig.state).unwrap();
            let evidence = Evidence::new(&lock, run).unwrap();
            let prior = evidence.reopen_send_checkpoint(&previous).unwrap();
            evidence
                .recheck_send_checkpoint_binding(
                    &seal,
                    &SendCheckpointExchange {
                        binding: &receipt.binding,
                        direction: SendCheckpointDirection::Place,
                        outgoing_digest: intent.old_digest.as_deref(),
                        candidate_digest: Some(&intent.candidate_digest),
                        exchange: seal.exchange(),
                        predecessor: SendCheckpointPredecessor::Previous(&prior),
                    },
                    std::slice::from_ref(&outgoing.addr),
                )
                .unwrap();
            let proof = evidence.reopen_send_checkpoint(&seal).unwrap();
            assert!(accepted(proof.snapshot(), first_chat, "sealed"));
            assert!(accepted(proof.snapshot(), first_chat, "queued"));
            assert!(accepted(proof.snapshot(), &outgoing, id));
        }
        previous = seal;
    }
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn place_after_send_checkpoint_expiry_carries_only_the_short_predecessor() {
    use crate::store_replacement::keeping::KEEP_MS;
    use crate::store_replacement::sweep_exchanges;
    use crate::store_replacement::transaction_tests::{rig::AT, test_time};
    use serde_json::json;
    use sha2::{Digest, Sha256};
    use tokio_util::sync::CancellationToken;

    let first = CoverageFixture::placed(Cipher::None, Original::Chats).await;
    first.install().await;
    let (first_chat, _) = first.local.as_ref().unwrap();
    let first_seal = pointer(&first.rig);
    let state = &first.rig.state;
    let path = state.join(POINTER);
    {
        let lock = acquire(state).unwrap();
        let time = test_time(state, AT + KEEP_MS + 1);
        sweep_exchanges(
            &lock,
            &deployment(Cipher::None),
            time,
            &CancellationToken::new(),
        );
    }
    assert!(checkpoint_files(&first.rig).is_empty());
    let short = fs::read(&path).unwrap();

    let mut next = Rig::new(false);
    next.run = "transaction-after-expiry";
    next.state.clone_from(state);
    broca_test_support::remove_rig_dir(next.live());
    let key = deployment(Cipher::None);
    let current = Chat::create(&next.live(), "current", &key, &delivered("recent-id")).await;
    Chat::create(&next.entry(), "next-backup", &key, &[]).await;
    next.seal();
    next.place().await.unwrap();
    next.start(&Attempt::default()).await.unwrap();
    next.acknowledged();
    let seal = pointer(&next);
    assert_ne!(seal.exchange(), first_seal.exchange());
    assert_eq!(
        serde_json::to_value(&seal).unwrap()["previous"],
        json!({
            "exchange": format!("{:032x}", first_seal.exchange()),
            "commitment": format!("{:x}", Sha256::digest(&short)),
            "expired": true,
        })
    );
    let lock = acquire(&next.state).unwrap();
    let evidence = Evidence::new(&lock, next.run).unwrap();
    let proof = evidence.reopen_send_checkpoint(&seal).unwrap();
    assert!(!accepted(proof.snapshot(), first_chat, "sealed"));
    assert!(!accepted(proof.snapshot(), first_chat, "queued"));
    assert!(accepted(proof.snapshot(), &current, "recent-id"));
    assert_eq!(checkpoint_files(&next).len(), 1);
}
