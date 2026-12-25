//! Queued sends whose run is asked for again, because its first ask went unused.

use super::*;

/// What the vault lists from now on: the same key, in a listing that is told apart from any
/// earlier one by `view`. Routing's request names the view, so it isn't the same request again.
pub(super) fn list_again(computer: &Computer, view: &str) {
    let key = json!({"id": "apikey:deepseek", "type": "apikey", "categories": ["llm"],
        "serves": [], "state": "active", "record_version": 1, "operations": ["read"],
        "auth_method": "apikey", "provider_ids": ["deepseek"]});
    computer.sign_ins.store(broca_subc::vault::ScopedList {
        credentials: vec![serde_json::from_value(key).unwrap()],
        grants: 1,
        grant_tuples: vec![],
        view: view.into(),
    });
}

/// From now on the vault fails to read the key, as when it has a temporary problem, or can read it
/// again.
pub(super) fn vault_stumbles(computer: &Computer, stumbles: bool) {
    let failure = json!({"result": {"error": {"class": "transient", "code": "refresh_failed"}}});
    let mut vault = computer.vault.record.lock().unwrap();
    vault.credential_replies.clear();
    if stumbles {
        let replies = [failure].into();
        vault
            .credential_replies
            .insert("apikey:deepseek".into(), replies);
    }
}

/// Runs r0 and queues `waits` behind it.
async fn queued_behind_a_run(broca: &Broca, model: &mut Model) -> OpenResponse {
    assert!(is_active(&ask(broca, "r0", "hello", QUEUE).await, "r0"));
    let open = model.next().await.answering().await;
    assert!(is_pending(&ask(broca, "waits", "next", QUEUE).await));
    open
}

/// Each time a queued send is asked for, routing grants it an account, and the vault fails for a
/// moment. The send asks again after a wait, and what it asks with has changed since. It starts
/// its one run in the end, under the admission granted last. Each admission is given back once: the
/// unused ones when the send asks anew, and the run's own at its end.
#[tokio::test]
async fn a_queued_send_outlasts_a_vault_that_stumbles_twice() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::final_check::queued::a_queued_send_outlasts_a_vault_that_stumbles_twice",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("queued-stumbles").await;
    let mut model = Model::start().await;
    let router = Arc::<Router>::default();
    let (broca, _lists) = start(&computer, &model.url, verified(A), &router).await;
    let open = queued_behind_a_run(&broca, &mut model).await;
    let read = computer.vault.scoped_reads().len();
    vault_stumbles(&computer, true);
    open.finish().await;
    for (stumble, view) in [(1, "second"), (2, "third")] {
        broca_test_support::wait_until("the vault fails", || async {
            let reads = computer.vault.scoped_reads().len() - read;
            (reads == stumble)
                .then_some(())
                .ok_or(format!("{reads} reads"))
        })
        .await;
        list_again(&computer, view);
    }
    vault_stumbles(&computer, false);
    assert_eq!(runs_to_its_end(&broca, &mut model, "waits").await, 1111);
    assert_eq!(
        journal(&broca.records().await, "waits").attempts,
        [Some(200)]
    );
    model.assert_no_request();

    let log = router.log();
    let asked: Vec<_> = log
        .iter()
        .filter_map(|line| line.strip_prefix("asked waits"))
        .collect();
    // Each ask after the first is refused under the id before it, then granted under a new one.
    let ["", "", second, known, third] = asked[..] else {
        panic!("{log:?}");
    };
    assert_eq!(known, second);
    assert!(!second.is_empty() && !third.is_empty() && second != third);
    router.assert_none_live().await;
    let log = router.log();
    let finished: Vec<_> = log
        .iter()
        .filter_map(|line| line.strip_prefix("finished waits"))
        .collect();
    assert_eq!(finished, ["", second, third]);
    stop(broca).await;
}

/// Routing refuses the new id as known, too. The queued send isn't asked for a third time: it ends
/// with that refusal. Routing never answers the report that gives the first admission back, and
/// nothing waits for that.
#[tokio::test]
async fn a_second_conflict_in_one_ask_ends_the_queued_send() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::final_check::queued::a_second_conflict_in_one_ask_ends_the_queued_send",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("queued-conflicts").await;
    let mut model = Model::start().await;
    let router = Arc::<Router>::default();
    let (broca, _lists) = start(&computer, &model.url, verified(A), &router).await;
    let open = queued_behind_a_run(&broca, &mut model).await;
    let conflict = json!({"code": "admission_conflict", "detail": {}});
    {
        let mut accounts = router.0.lock().unwrap();
        accounts.refusals = vec![conflict; 9].into();
        accounts.answers_no_finish = true;
    }
    let logged = router.log().len();
    open.finish().await;
    let status = broca.ended("waits").await;
    assert_eq!(status["state"], "error", "{status}");
    let error = &status["error"];
    assert_eq!(
        error["provider_code"], "account_selection_final",
        "{status}"
    );
    assert_eq!(error["class"], "permanent", "{status}");
    assert_eq!(router.0.lock().unwrap().refusals.len(), 7);
    let given_back = "finished waits".to_owned();
    broca_test_support::wait_until("the first admission is given back", || async {
        let log = router.log();
        log.contains(&given_back)
            .then_some(())
            .ok_or(format!("{log:?}"))
    })
    .await;
    let of_the_send: Vec<_> = router.log()[logged..]
        .iter()
        .filter(|line| line.contains("waits") && **line != given_back)
        .cloned()
        .collect();
    let [first, second] = &of_the_send[..] else {
        panic!("two asks, and only the first given back: {of_the_send:?}");
    };
    assert_eq!(first, "asked waits");
    assert!(second.starts_with("asked waits:"), "{second}");
    model.assert_no_request();
    stop(broca).await;
}

/// Routing refuses the new id at a spending limit. A paused run could only wait with a request
/// made under the run id, so the queued send doesn't wait for an approval: it ends with routing's
/// refusal, and no run starts.
#[tokio::test]
async fn a_spending_limit_under_a_new_id_ends_the_queued_send() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::final_check::queued::a_spending_limit_under_a_new_id_ends_the_queued_send",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("queued-spending").await;
    let mut model = Model::start().await;
    let router = Arc::<Router>::default();
    let metered = |executor: LiveLoopExecutor| executor.with_spend_budget(Arc::new(NoVerdicts));
    let started = start_with(&computer, &model.url, verified(A), &router, metered);
    let (broca, _lists) = started.await;
    let open = queued_behind_a_run(&broca, &mut model).await;
    let limit = json!({"scope": "overall", "period": "day", "limit_nanos": 20,
        "spent_nanos": 20, "resets_at_ms": 4_102_444_800_000_u64});
    router.0.lock().unwrap().refusals = [
        json!({"code": "admission_conflict", "detail": {}}),
        json!({"code": "spend_limit_reached", "message": "limit reached",
            "detail": {"limit": limit, "card_id": "card"}}),
    ]
    .into();
    open.finish().await;
    let status = broca.status_in("waits", &["error", "paused"]).await;
    assert_eq!(status["state"], "error", "{status}");
    assert!(
        status["error"].to_string().contains("spend_limit_reached"),
        "{status}"
    );
    let started = broca
        .records()
        .await
        .into_iter()
        .any(|record| matches!(record, Record::RunStart(start) if start.run_id == "waits"));
    assert!(!started);
    model.assert_no_request();
    stop(broca).await;
}
