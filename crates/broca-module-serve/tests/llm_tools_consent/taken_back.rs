//! A program stops waiting for the person and takes its model calls back.

use super::*;

/// Ask to take the call `key` back, on a route whose scope is at `epoch`.
async fn take_back(rig: &ProjectRig, key: &str, epoch: u64) -> Value {
    let mut stamp = run_stamp();
    let SendScope::Stamped(bind) = &mut stamp else {
        unreachable!()
    };
    bind.scope.scope_ref = "run".into();
    bind.scope.run_id = Some("run".into());
    bind.scope.scope_epoch = epoch;
    let request = json!({"name":"tool.withdraw", "arguments":{"call_key":key}}).to_string();
    let caller = BindPrincipal::Reserved {
        module_id: "caller".into(),
    };
    let answer = rig
        .tools
        .answer(request.as_bytes(), Some(&caller), &stamp)
        .await
        .unwrap_or_else(|body| panic!("{}", String::from_utf8_lossy(&body)));
    serde_json::from_str(answer.get()).unwrap()
}

/// Two calls wait on one card. The program takes both back, one of them after its scope's epoch
/// rose: neither runs, and the card is taken back with the second. The program's next call gets a
/// card of its own, and the person's answer to that one counts, although the first card's watcher
/// was still waiting when it was filed.
#[tokio::test]
async fn calls_taken_back_never_run_and_the_last_one_takes_its_card_along() {
    let rig = ProjectRig::new();
    for key in ["first", "second"] {
        assert_eq!(
            rig.call("run", None, key).await["held"]["detail"]["ask_id"],
            "card-1"
        );
    }
    assert_eq!(
        take_back(&rig, "first", 1).await,
        json!({"answer":"withdrawn"})
    );
    assert_eq!(
        rig.store.pending_cards().unwrap().len(),
        1,
        "the second call still waits on the card"
    );
    let withdrawn = take_back(&rig, "second", 2).await;
    assert_eq!(withdrawn, json!({"answer":"withdrawn"}));
    assert_eq!(take_back(&rig, "second", 2).await, withdrawn);
    broca_test_support::wait_until("the card is taken back", || async {
        rig.store
            .pending_cards()
            .unwrap()
            .is_empty()
            .then_some(())
            .ok_or_else(|| "the card is still open".to_owned())
    })
    .await;
    assert_eq!(*rig.io.withdrawn.lock().unwrap(), ["card-1"]);
    let ended = rig
        .store
        .late_results("reserved:caller", 0, 10, 1000)
        .unwrap();
    assert_eq!(ended.len(), 2);
    for entry in ended {
        assert_eq!(
            entry.call.final_result.unwrap().body,
            broca_module_serve::llm_tools::held::not_started("withdrawn")
        );
    }

    let third = rig.call("run", None, "third").await;
    assert_eq!(third["held"]["detail"]["ask_id"], "card-2", "{third}");
    let card = rig.store.pending_cards().unwrap().pop().unwrap();
    let mut gone = record("card-1", &card.dedup_key, "deny");
    gone.state = ConsentState::Withdrawn;
    gone.fields.remove("answered_choice_id");
    rig.io
        .answers
        .lock()
        .unwrap()
        .extend([gone, record("card-2", &card.dedup_key, "allow_24h")]);
    rig.io.answered.notify_one();
    broca_test_support::wait_until("the third call has run", || async {
        (rig.provider.0.load(Ordering::SeqCst) == 1)
            .then_some(())
            .ok_or_else(|| "nothing was sent to the provider".to_owned())
    })
    .await;
}

/// The card can't be taken back while Approvals doesn't answer. After a restart the same card is
/// still open and still unwanted, and it is taken back then.
#[tokio::test]
async fn an_unwanted_card_is_taken_back_after_a_restart() {
    let store = Arc::new(GrantsStore::open_in_memory().unwrap());
    let key = "a".repeat(64);
    let mut card = Card {
        project_id: None,
        dedup_key: key.clone(),
        scope: identity(),
        agent_id: scope().agent_id.unwrap(),
        provider: "typesafe".into(),
        content: body(&key, "Jev").to_string(),
        card_id: Some("card-1".into()),
        state: CardState::Pending,
    };
    for call in ["taken-back", "out-of-time"] {
        store
            .hold(hold(call, &card.dedup_key, "Jev", 1000))
            .unwrap();
        store.put_card(&card).unwrap();
        let reason = if call == "taken-back" {
            "withdrawn"
        } else {
            "pending"
        };
        let ended = broca_module_serve::llm_tools::held::not_started(reason);
        assert!(store.finish_unstarted(call, &ended, 1500).unwrap());
        // The next round's call waits on a card of its own.
        card.dedup_key = "b".repeat(64);
        card.card_id = Some("card-2".into());
    }
    let io = Arc::new(FakeIo::default());
    let system = SystemOne::new(
        Arc::new(broca_store::SystemOneStore::open_in_memory().unwrap()),
        "after-restart",
        Arc::new(Catalog {
            provider_name: Some("TypeSafe".into()),
        }),
        vec![ModelPin::jev(Arc::new(Provider::default()))],
        Config::default(),
        Arc::default(),
    )
    .with_store_role(LLM_CLASSIFY_STORE_ROLE)
    .with_clock(Arc::new(|| 2000));
    let stop = tokio_util::sync::CancellationToken::new();
    let consent = coordinator(store.clone(), io.clone(), Arc::new(AtomicI64::new(2000)));
    let tools = Arc::new(
        LlmTools::new(Arc::new(system), Default::default(), Arc::new(Marked))
            .with_held(Arc::new(HeldCalls::new(store.clone(), "restart".into())))
            .with_consent(consent, stop.clone()),
    );
    tools.recover_consent().unwrap();
    broca_test_support::wait_until("both cards were looked at", || async {
        let taken = io.withdrawn.lock().unwrap().len();
        let waits = io.awaits.load(Ordering::SeqCst);
        (taken == 1 && waits == 1)
            .then_some(())
            .ok_or_else(|| format!("{taken} taken back, {waits} waits"))
    })
    .await;
    assert_eq!(*io.withdrawn.lock().unwrap(), ["card-1"]);
    let open = store.pending_cards().unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(
        open[0].card_id.as_deref(),
        Some("card-2"),
        "a call that only ran out of time leaves its card open for a late answer"
    );
    stop.cancel();
}
