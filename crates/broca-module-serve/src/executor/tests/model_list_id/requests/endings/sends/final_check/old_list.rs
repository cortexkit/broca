//! What a send is spared when the list it was decided under goes out of use: requests that would
//! be made in vain.

use super::*;

/// Another list is installed after the send was decided and before its run first looks at the
/// list. The run is refused there: neither routing nor the vault is asked for anything until the
/// send has been decided again, under the new list.
#[tokio::test]
async fn a_list_replaced_before_the_runs_first_look_asks_nobody_in_vain() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::final_check::old_list::a_list_replaced_before_the_runs_first_look_asks_nobody_in_vain",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("old-list-first-look").await;
    let mut model = Model::start().await;
    let router = Arc::<Router>::default();
    let (broca, lists) = start(&computer, &model.url, verified(A), &router).await;
    assert!(is_active(&ask(&broca, "r0", "hello", QUEUE).await, "r0"));
    runs_to_its_end(&broca, &mut model, "r0").await;
    router.assert_none_live().await;
    let (logged, read) = (router.log().len(), computer.vault.scoped_reads().len());

    // With a check in force, a send is decided in two looks at the list: whether it may be used,
    // and which one it is.
    turn(&broca.trust, Some(verified(A)));
    check_now(&broca).await;
    *lists.replaced_after.lock().unwrap() = Some((2, list(Some(B), 2222)));
    lists.serve(Served::Held);
    let send = asking(&broca, "later", QUEUE);
    // The new list may not be used before the trust record names it, so the send waits.
    waits::reads(&lists, 1).await;
    assert!(router.log()[logged..].is_empty(), "{:?}", router.log());
    assert_eq!(computer.vault.scoped_reads().len(), read);

    turn(&broca.trust, Some(verified(B)));
    lists.serve(Served::List(list(Some(B), 2222)));
    let send = send.await.unwrap();
    assert!(is_active(&send, "later"), "{send:?}");
    assert_eq!(router.log()[logged..], ["asked later"]);
    assert_eq!(computer.vault.scoped_reads().len(), read + 1);
    assert_eq!(runs_to_its_end(&broca, &mut model, "later").await, 2222);
    let run = journal(&broca.records().await, "later");
    assert_eq!(run.trust_id.as_deref(), Some(B));
    stop(broca).await;
}

/// A persistent run reads the models of its ChatGPT sign-in before it starts. A send whose list
/// was withdrawn by then doesn't ask for them.
#[tokio::test]
async fn a_persistent_send_does_not_ask_for_the_sign_ins_models_under_a_withdrawn_list() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::final_check::old_list::a_persistent_send_does_not_ask_for_the_sign_ins_models_under_a_withdrawn_list",
    ) {
        return;
    }
    let _list = install_catalog(sites::persistent_list());
    let computer = chatgpt_computer("old-list-persistent").await;
    let mut model = Model::start().await;
    let router = Arc::<Router>::default();
    let overrides = chatgpt_at(&model.url);
    // Every request to a provider is checked once more by the client that sends it, which would
    // hold this read back too. Without that check, only the send's own is left to do so.
    let unchecked_requests = |mut executor: LiveLoopExecutor| {
        executor.catalog_trust = None;
        executor.with_provider_overrides(overrides)
    };
    let started = start_with(
        &computer,
        &model.url,
        verified(A),
        &router,
        unchecked_requests,
    );
    let (broca, _lists) = started.await;

    let (at_the_vault, release) = computer.vault.hold_next_scoped_read();
    let mut send = ask_persistent(&broca, "withdrawn", QUEUE);
    at_the_vault.await.unwrap();
    turn(&broca.trust, Some(withdrawn()));
    release.send(()).unwrap();
    let answer = tokio::select! {
        answer = &mut send => answer.unwrap(),
        request = model.next() => panic!("the send asked for {}", request.path),
    };
    let withdrawn = json!({"code": "catalog_withdrawn", "detail": {}});
    assert_eq!(refused(answer), withdrawn);
    model.assert_no_request();

    // Under a list that may be used, the same send does ask.
    turn(&broca.trust, Some(verified(A)));
    let send = ask_persistent(&broca, "allowed", QUEUE);
    let read = model.next().await;
    assert!(read.path.contains("/models?"), "{}", read.path);
    read.answer_json(500, json!({})).await;
    let error = send.await.unwrap().unwrap_err();
    assert!(
        matches!(error, ServeError::ReasoningModeRefused(_)),
        "{error:?}"
    );
    router.assert_none_live().await;
    stop(broca).await;
}
