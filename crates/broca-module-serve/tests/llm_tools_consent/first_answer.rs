//! The first answer a person gives to a card decides, also while it can't be taken yet because
//! nobody can say whether its run still goes on. Several cards can ask the same question: the reply
//! to a filing can get lost, and a call that asks for another model replaces the card.

use super::*;

fn page(records: &[ConsentRecord], cursor: u64, more: bool) -> AnswersPage {
    AnswersPage {
        records: records
            .iter()
            .map(|record| serde_json::to_value(record).unwrap())
            .collect(),
        cursor,
        continuation: more.then_some(cursor),
    }
}

fn state(store: &GrantsStore, call: &str) -> HeldState {
    store.lookup(call, 1000).unwrap().unwrap().state
}

fn denied(store: &GrantsStore) -> bool {
    store
        .denied(&scope().agent_id.unwrap(), &identity(), "typesafe")
        .unwrap()
}

/// File a call whose filing reply gets lost, so that recovery reads the feed and files it again.
async fn file_with_lost_reply(consent: &Consent, io: &FakeIo, call: &str, key: &str) {
    let lost = Err(ConsentError::Transport("accepted but reply lost".into()));
    io.replies.lock().unwrap().push_back(lost);
    consent
        .file(hold(call, key, "Jev", 1000), body(key, "Jev"), 1000)
        .await
        .unwrap();
}

/// The person allows the older card for its run while the run's state is unknown. The feed then
/// brings a denial of a duplicate, or the end of the card filed last, on the same page or on the
/// next. Neither counts, and another key's answer behind them is taken at once.
#[tokio::test]
async fn a_later_answer_or_end_waits_with_the_first_answer() {
    for (two_pages, ended) in [(false, false), (true, false), (false, true), (true, true)] {
        let case = format!("two pages: {two_pages}, ended: {ended}");
        let store = Arc::new(GrantsStore::open_in_memory().unwrap());
        let io = Arc::new(FakeIo::default());
        io.live.store(true, Ordering::SeqCst);
        *io.lost_checks.lock().unwrap() = vec![0];
        let consent = coordinator(store.clone(), io.clone(), Arc::new(AtomicI64::new(1000)));
        let key = "a".repeat(64);
        let other = "b".repeat(64);
        file_with_lost_reply(&consent, &io, "call", &key).await;
        let mut request = hold("other", &other, "Clef", 1000);
        request.provider = "cloudflare-workers-ai".into();
        consent
            .file(request, body(&other, "Clef"), 1000)
            .await
            .unwrap();

        let first = record("older", &key, "allow_run");
        // Recovery files the lost card again as `card-3`.
        let later = if ended {
            let mut end = record("card-3", &key, "deny");
            end.state = ConsentState::Expired;
            end.fields.remove("answered_choice_id");
            end
        } else {
            record("duplicate", &key, "deny")
        };
        let others = record("card-2", &other, "allow_24h");
        let feed = if two_pages {
            vec![page(&[first], 2, true), page(&[later, others], 3, false)]
        } else {
            vec![page(&[first, later, others], 3, false)]
        };
        io.pages.lock().unwrap().push_back(page(&[], 1, false));
        io.pages.lock().unwrap().extend(feed.clone());
        consent.recover(&key, 1000).await.unwrap();
        assert_eq!(io.requests.lock().unwrap().len(), 3, "{case}");
        assert_eq!(state(&store, "call"), HeldState::Held, "{case}");
        let card = store.card(&key).unwrap().expect("the card stays");
        assert_eq!(card.state, CardState::Filing, "{case}");
        assert!(!denied(&store), "{case}");
        assert_eq!(state(&store, "other"), HeldState::Authorized, "{case}");
        let cursor = store.answer_cursor(&identity()).unwrap();
        assert_eq!(cursor.as_deref(), Some("1"), "{case}");

        io.pages.lock().unwrap().extend(feed);
        consent.recover(&key, 1000).await.unwrap();
        assert_eq!(state(&store, "call"), HeldState::Authorized, "{case}");
        assert!(!denied(&store), "{case}");
        let grant = store.grant_from_card("older").unwrap().unwrap();
        assert_eq!(grant.kind, GrantKind::Run, "{case}");
        let cursor = store.answer_cursor(&identity()).unwrap();
        assert_eq!(cursor.as_deref(), Some("3"), "{case}");
    }
}

/// The recovery of another card reads that the person allowed an older card of this key, and can't
/// take the answer yet. A denial of the card filed last, which this key's watcher waits on, doesn't
/// come before it: the watcher reads the feed again until the first answer can be taken.
#[tokio::test]
async fn a_waited_answer_does_not_pass_an_earlier_one_in_the_feed() {
    let store = Arc::new(GrantsStore::open_in_memory().unwrap());
    let io = Arc::new(FakeIo::default());
    io.live.store(true, Ordering::SeqCst);
    *io.lost_checks.lock().unwrap() = vec![0, 1, 2];
    let consent = coordinator(store.clone(), io.clone(), Arc::new(AtomicI64::new(1000)));
    let key = "a".repeat(64);
    let other = "b".repeat(64);
    consent
        .file(hold("call", &key, "Jev", 1000), body(&key, "Jev"), 1000)
        .await
        .unwrap();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *io.wait_gate.lock().unwrap() = Some(gate.clone());
    let denial = record("card-1", &key, "deny");
    io.answers.lock().unwrap().push_back(denial);
    let waiting = tokio::spawn({
        let (consent, key) = (consent.clone(), key.clone());
        async move { consent.wait_once(&key, 1000).await.unwrap() }
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), io.waiting.notified())
        .await
        .unwrap();

    // Each recovery reads the feed twice, before and after it files its own card again.
    file_with_lost_reply(&consent, &io, "other", &other).await;
    let feed = || page(&[record("older", &key, "allow_run")], 2, false);
    io.pages.lock().unwrap().extend([feed(), feed()]);
    consent.recover(&other, 1000).await.unwrap();

    io.pages.lock().unwrap().push_back(feed());
    gate.add_permits(1);
    assert!(waiting.await.unwrap(), "the card still waits");
    assert_eq!(state(&store, "call"), HeldState::Held);
    assert!(!denied(&store));

    io.pages.lock().unwrap().push_back(feed());
    assert!(!consent.wait_once(&key, 1000).await.unwrap());
    assert_eq!(state(&store, "call"), HeldState::Authorized);
    assert!(!denied(&store));
    assert_eq!(
        io.awaits.load(Ordering::SeqCst),
        1,
        "while the first answer waits, nobody waits on the card filed last"
    );
}

/// The person allows a card for its run while the run's state is unknown, and another call replaces
/// the card before the answer can be taken. The answer to the replaced card still decides.
#[tokio::test]
async fn an_answer_that_waits_survives_the_replacement_of_its_card() {
    let store = Arc::new(GrantsStore::open_in_memory().unwrap());
    let io = Arc::new(FakeIo::default());
    io.live.store(true, Ordering::SeqCst);
    *io.lost_checks.lock().unwrap() = vec![0];
    let consent = coordinator(store.clone(), io.clone(), Arc::new(AtomicI64::new(1000)));
    let key = "a".repeat(64);
    consent
        .file(hold("first", &key, "Jev", 1000), body(&key, "Jev"), 1000)
        .await
        .unwrap();
    let allowed = record("card-1", &key, "allow_run");
    io.answers.lock().unwrap().push_back(allowed.clone());
    assert!(consent.wait_once(&key, 1000).await.unwrap());

    consent
        .file(hold("second", &key, "Clef", 1000), body(&key, "Clef"), 1000)
        .await
        .unwrap();
    let denial = record("card-2", &key, "deny");
    io.answers.lock().unwrap().push_back(denial.clone());
    let feed = page(&[allowed, denial], 2, false);
    io.pages.lock().unwrap().push_back(feed);
    assert!(!consent.wait_once(&key, 1000).await.unwrap());
    for call in ["first", "second"] {
        assert_eq!(state(&store, call), HeldState::Authorized, "{call}");
    }
    assert!(!denied(&store));
}
