//! Approvals doesn't know a card any more: its database was put back from a copy made before the
//! card, or the answer lay unread for longer than it is kept.

use super::*;

fn not_started(reason: &str) -> String {
    broca_module_serve::llm_tools::held::not_started(reason)
}

async fn held_on_card_1(io: &Arc<FakeIo>, key: &str) -> (Arc<GrantsStore>, Arc<Consent>) {
    let store = Arc::new(GrantsStore::open_in_memory().unwrap());
    let consent = coordinator(store.clone(), io.clone(), Arc::new(AtomicI64::new(1000)));
    let request = hold("first", key, "Jev", 1000);
    consent.file(request, body(key, "Jev"), 1000).await.unwrap();
    (store, consent)
}

/// Nobody can answer the card, so its call hears that it wasn't started, and the next call asks the
/// person with a new card.
#[tokio::test]
async fn a_card_that_approvals_doesnt_know_ends_and_the_next_call_files_another() {
    for code in ["elicitation_not_owner", "elicitation_not_found"] {
        let key = "a".repeat(64);
        let io = Arc::new(FakeIo::default());
        let (store, consent) = held_on_card_1(&io, &key).await;
        *io.unreadable.lock().unwrap() = Some(("card-1", code));
        assert!(!consent.wait_once(&key, 1000).await.unwrap(), "{code}");
        let first = store.lookup("first", 1000).unwrap().unwrap();
        let ending = first.final_result.expect("the call that waited has ended");
        assert_eq!(ending.body, not_started("consent_unavailable"));
        assert_eq!(store.card(&key).unwrap(), None, "{code}");

        let request = hold("second", &key, "Jev", 1000);
        let second = consent.file(request, body(&key, "Jev"), 1000).await;
        assert_eq!(second.unwrap().card_id.as_deref(), Some("card-2"));
        assert_eq!(io.requests.lock().unwrap().len(), 2);
        io.answers
            .lock()
            .unwrap()
            .push_back(record("card-2", &key, "allow_24h"));
        assert!(!consent.wait_once(&key, 1000).await.unwrap());
        assert_eq!(store.grants().unwrap().len(), 1);
    }
}

/// A refusal that passes, or one about the scope of the program that asked, says nothing about the
/// card: it stays, and an answer that comes later counts.
#[tokio::test]
async fn a_card_that_cant_be_read_for_now_stays() {
    for code in ["elicitation_store_error", "scope_unverifiable"] {
        let key = "b".repeat(64);
        let io = Arc::new(FakeIo::default());
        *io.lost_checks.lock().unwrap() = vec![0];
        let (store, consent) = held_on_card_1(&io, &key).await;
        *io.unreadable.lock().unwrap() = Some(("card-1", code));
        // A card whose scope is refused is asked for once more without a scope. Here that is
        // refused too, which ends the look at the card but not the card.
        io.unscoped_refused.store(true, Ordering::SeqCst);
        consent.wait_once(&key, 1000).await.unwrap();
        let card = store.card(&key).unwrap().unwrap();
        assert_eq!(card.state, CardState::Pending, "{code}");
        *io.unreadable.lock().unwrap() = None;
        io.answers
            .lock()
            .unwrap()
            .push_back(record("card-1", &key, "allow_24h"));
        assert!(!consent.wait_once(&key, 1000).await.unwrap());
        assert_eq!(store.grants().unwrap().len(), 1, "{code}");
    }
}

/// The whole way: the watcher of the card finds it gone, and the same agent's next call isn't told
/// to wait for a card that is on no screen.
#[tokio::test]
async fn an_agent_is_asked_about_again_after_approvals_lost_its_card() {
    let rig = ProjectRig::new();
    let held = rig.call("run", None, "one").await;
    assert_eq!(held["held"]["reason"], "consent");
    *rig.io.unreadable.lock().unwrap() = Some(("card-1", "elicitation_not_owner"));
    rig.io.answered.notify_one();
    broca_test_support::wait_until("the lost card ends", || async {
        rig.store
            .pending_cards()
            .unwrap()
            .is_empty()
            .then_some(())
            .ok_or_else(|| "it still waits".to_owned())
    })
    .await;
    let held = rig.call("run", None, "two").await;
    assert_eq!(held["held"]["reason"], "consent");
    assert_eq!(rig.io.requests.lock().unwrap().len(), 2);
    let card = rig.store.pending_cards().unwrap().pop().unwrap();
    assert_eq!(card.card_id.as_deref(), Some("card-2"));
    rig.stop.cancel();
}
