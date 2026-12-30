//! The person answers a card after the program that asked has ended, as on the next morning. Its
//! scope opens no route any more, so the card is read without one.

use super::*;

/// A consent coordinator whose program has ended, after its call `call` was held on `card-1`.
async fn ended_program(io: &Arc<FakeIo>, key: &str) -> (Arc<GrantsStore>, Arc<Consent>) {
    let store = Arc::new(GrantsStore::open_in_memory().unwrap());
    let consent = coordinator(store.clone(), io.clone(), Arc::new(AtomicI64::new(1000)));
    let mut request = hold("call", key, "Jev", 1000);
    request.project_id = Some("project-a".into());
    consent.file(request, body(key, "Jev"), 1000).await.unwrap();
    io.scope_over.store(true, Ordering::SeqCst);
    (store, consent)
}

fn ending(store: &GrantsStore) -> Option<String> {
    let call = store.lookup("call", 1000).unwrap().unwrap();
    call.final_result.map(|result| result.body)
}

#[tokio::test]
async fn an_answer_after_the_program_ended_counts_unless_it_was_for_the_run() {
    let key = "a".repeat(64);
    for (choice, state, granted) in [
        ("allow_24h", CardState::Allowed, Some(GrantKind::Hours24)),
        ("allow_always", CardState::Allowed, Some(GrantKind::Always)),
        ("allow_run", CardState::Allowed, None),
        ("deny", CardState::Denied, None),
    ] {
        let io = Arc::new(FakeIo::default());
        let (store, consent) = ended_program(&io, &key).await;
        io.answers
            .lock()
            .unwrap()
            .push_back(record("card-1", &key, choice));
        assert!(!consent.wait_once(&key, 1000).await.unwrap(), "{choice}");
        assert_eq!(store.card(&key).unwrap().unwrap().state, state, "{choice}");
        let kind = store.grants().unwrap().pop().map(|grant| grant.kind);
        assert_eq!(kind, granted, "{choice}");
        assert_eq!(
            ending(&store).as_deref(),
            Some(broca_module_serve::llm_tools::held::not_started("scope_ended").as_str()),
            "{choice}: nobody would take the answer of the ended program's call"
        );
    }
}

/// The whole way: the ended program's call is never sent, and the next program isn't asked again.
#[tokio::test]
async fn the_next_program_runs_on_an_answer_given_after_the_first_one_ended() {
    let rig = ProjectRig::new();
    rig.io.scope_over.store(true, Ordering::SeqCst);
    let held = rig.call("run", None, "evening").await;
    assert_eq!(held["held"]["reason"], "consent");
    let card = rig.store.pending_cards().unwrap().pop().unwrap();
    rig.io
        .answers
        .lock()
        .unwrap()
        .push_back(record("card-1", &card.dedup_key, "allow_24h"));
    rig.io.answered.notify_one();
    broca_test_support::wait_until("the answer is taken", || async {
        (!rig.store.grants().unwrap().is_empty())
            .then_some(())
            .ok_or_else(|| "there is no grant".to_owned())
    })
    .await;
    let next = rig.call("next-run", None, "morning").await;
    assert!(next.get("held").is_none(), "{next}");
    assert_eq!(
        rig.provider.0.load(Ordering::SeqCst),
        1,
        "only the next program's call is sent"
    );
    assert_eq!(rig.io.requests.lock().unwrap().len(), 1);
}

/// Approvals takes no route without a scope: the card isn't looked at any longer. The call goes on
/// waiting here, since nobody could say whether its run has ended.
#[tokio::test]
async fn a_refused_route_without_a_scope_ends_the_watch() {
    let key = "b".repeat(64);
    let io = Arc::new(FakeIo::default());
    *io.lost_checks.lock().unwrap() = vec![0];
    let (store, consent) = ended_program(&io, &key).await;
    io.unscoped_refused.store(true, Ordering::SeqCst);
    assert!(!consent.wait_once(&key, 1000).await.unwrap());
    assert_eq!(store.card(&key).unwrap().unwrap().state, CardState::Pending);
    assert_eq!(ending(&store), None);
    assert!(store.grants().unwrap().is_empty());
}

/// The reply to the filing got lost and the program ended. The card can't be filed again, but the
/// first one may be open, so its answer is still taken from the feed.
#[tokio::test]
async fn a_card_whose_filing_reply_was_lost_is_answered_after_the_program_ended() {
    let key = "c".repeat(64);
    let io = Arc::new(FakeIo::default());
    let lost = Err(ConsentError::Transport("accepted but reply lost".into()));
    let ended = Err(ConsentError::Refused {
        code: "scope_not_live".into(),
        message: "no route".into(),
        detail: None,
    });
    io.replies.lock().unwrap().extend([lost, ended]);
    let (store, consent) = ended_program(&io, &key).await;
    consent.recover(&key, 1000).await.unwrap();
    assert_eq!(store.card(&key).unwrap().unwrap().state, CardState::Filing);

    io.pages.lock().unwrap().push_back(AnswersPage {
        records: vec![serde_json::to_value(record("card-1", &key, "allow_24h")).unwrap()],
        cursor: 2,
        continuation: None,
    });
    consent.recover(&key, 1000).await.unwrap();
    assert_eq!(store.card(&key).unwrap().unwrap().state, CardState::Allowed);
    assert_eq!(store.grants().unwrap().len(), 1);
}
