//! Routing refuses because its own model list is withdrawn, while the trust record on this computer
//! still names the list in use. The refusal counts like a withdrawal that this runner finds itself,
//! but nothing about it is remembered, since the runner's own record says nothing of the kind.

use super::due_turns::{behind_a_run, end_r1, undelivered};
use super::final_check::{asking, assert_written, runs_to_its_end, start, stop, Router};
use super::*;

/// Routing's refusal while its model list is withdrawn.
fn list_withdrawn() -> Value {
    json!({"code": "catalog_withdrawn", "message": "the model list is not trusted now",
        "detail": {"state": "withdrawn"}})
}

/// The runner restarts, and an older Model Catalog answers, which has no trust record. Only a
/// remembered withdrawal would refuse this send.
async fn assert_nothing_remembered(computer: &Computer, model: &mut Model, router: &Arc<Router>) {
    let _older = install_catalog(list(None, 1111));
    let (broca, _lists) = start(computer, &model.url, verified(A), router).await;
    broca.trust.answer_legacy();
    let sent = ask(&broca, "older", "again", QUEUE).await;
    assert!(is_active(&sent, "older"), "{sent:?}");
    runs_to_its_end(&broca, model, "older").await;
    stop(broca).await;
}

/// A new send of every kind is refused as withdrawn, without a cause. It leaves no record, takes no
/// account, also not the one of the session's last run, and asks routing once. The same send gets
/// in as soon as routing chooses again.
#[tokio::test]
async fn a_send_that_routing_refuses_for_its_list_leaves_nothing_and_may_be_sent_again() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::routing::a_send_that_routing_refuses_for_its_list_leaves_nothing_and_may_be_sent_again",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("routing-send").await;
    let mut model = Model::start().await;
    let router = Arc::<Router>::default();
    let (broca, lists) = start(&computer, &model.url, verified(A), &router).await;
    for (id, ways) in [
        ("first", &[QUEUE][..]),
        ("later", &[QUEUE, INTERRUPT, STEER]),
    ] {
        let exists = id == "later";
        for how in ways {
            let before = match exists {
                true => log(&broca).await,
                false => String::new(),
            };
            let (asked, reads) = (router.log().len(), broca.trust.reads());
            router.refuse_next(list_withdrawn());
            let refusal = refused(ask(&broca, id, "again", *how).await);
            // The last answer about the trust record may be less than a second old, but it isn't
            // used again.
            assert!(broca.trust.reads() > reads, "{how:?}");
            assert_eq!(refusal, json!({"code": "catalog_withdrawn", "detail": {}}));
            assert_eq!(router.log()[asked..], [format!("asked {id}")], "{how:?}");
            router.assert_none_live().await;
            model.assert_no_request();
            assert_written(&broca, exists).await;
            if exists {
                assert_eq!(log(&broca).await, before, "{how:?}");
            }
        }
        let again = ask(&broca, id, "again", QUEUE).await;
        assert!(is_active(&again, id), "{again:?}");
        router.assert_only_live(&broca, id, "apikey:deepseek").await;
        assert_eq!(runs_to_its_end(&broca, &mut model, id).await, 1111);
        router.assert_none_live().await;
    }
    assert_eq!(lists.reads(), 0);
    stop(broca).await;
    assert_nothing_remembered(&computer, &mut model, &router).await;
}

/// A queued send whose turn has come ends undelivered in one record. Every answer says so, live, to
/// a subscriber that comes back, and after a restart. Routing isn't asked about it again.
#[tokio::test]
async fn a_queued_send_that_routing_refuses_for_its_list_ends_undelivered() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::routing::a_queued_send_that_routing_refuses_for_its_list_ends_undelivered",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("routing-due").await;
    let mut model = Model::start().await;
    let router = Arc::<Router>::default();
    let (broca, _lists) = start(&computer, &model.url, verified(A), &router).await;
    let answer = behind_a_run(&broca, &mut model).await;
    router.refuse_next(list_withdrawn());
    end_r1(&broca, answer).await;
    let live = undelivered(&broca, &mut model, None).await;
    let units = broca.units(SubscribeFrom::Start, "due").await;
    let (wal_seq, sub_index) = units[0].0;
    let from = SubscribeFrom::After { wal_seq, sub_index };
    assert_eq!(broca.units(from, "due").await, units[1..]);
    router.assert_none_live().await;
    stop(broca).await;

    let (broca, _lists) = start(&computer, &model.url, verified(A), &router).await;
    assert_eq!(undelivered(&broca, &mut model, None).await, live);
    let log = router.log();
    let asks = log.iter().filter(|line| line.starts_with("asked"));
    assert_eq!(asks.collect::<Vec<_>>(), ["asked r1", "asked due"]);
    stop(broca).await;
    assert_nothing_remembered(&computer, &mut model, &router).await;
}

/// This runner sees the withdrawal itself, so routing isn't asked.
#[tokio::test]
async fn routing_is_not_asked_once_the_runner_knows_of_the_withdrawal() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::routing::routing_is_not_asked_once_the_runner_knows_of_the_withdrawal",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("routing-unasked").await;
    let mut model = Model::start().await;
    let router = Arc::<Router>::default();
    let (broca, _lists) = start(&computer, &model.url, verified(A), &router).await;
    let answer = behind_a_run(&broca, &mut model).await;
    turn(&broca.trust, Some(withdrawn()));
    let refusal = refused(ask(&broca, "new", "stop", INTERRUPT).await);
    assert_eq!(refusal["code"], "catalog_withdrawn");
    end_r1(&broca, answer).await;
    undelivered(&broca, &mut model, None).await;
    router.assert_none_live().await;
    assert_eq!(router.log(), ["asked r1", "finished r1"]);
    stop(broca).await;
}

/// Model Catalog refuses its list as withdrawn while routing's answer is on its way. Routing's
/// refusal doesn't end what the runner learned itself: that is still remembered after a restart.
#[tokio::test]
async fn a_withdrawal_seen_while_routing_answers_is_still_remembered() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::routing::a_withdrawal_seen_while_routing_answers_is_still_remembered",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("routing-seen").await;
    let mut model = Model::start().await;
    let router = Arc::<Router>::default();
    let (broca, _lists) = start(&computer, &model.url, verified(A), &router).await;
    let (asked, answer) = router.hold_next_ask();
    router.refuse_next(list_withdrawn());
    let send = asking(&broca, "first", QUEUE);
    asked.await.unwrap();
    turn(&broca.trust, Some(withdrawn()));
    broca.trust.refuse_as_withdrawn();
    answer.send(()).unwrap();
    let withdrawn_refusal = json!({"code": "catalog_withdrawn", "detail": {}});
    assert_eq!(refused(send.await.unwrap()), withdrawn_refusal);
    stop(broca).await;

    let _older = install_catalog(list(None, 1111));
    let (broca, _lists) = start(&computer, &model.url, verified(A), &router).await;
    broca.trust.answer_legacy();
    let refusal = refused(ask(&broca, "first", "again", QUEUE).await);
    assert_eq!(refusal, withdrawn_refusal);
    assert_eq!(router.log(), ["asked first"]);
    model.assert_no_request();
    stop(broca).await;
}

/// What the vault answers for the key: the key with the account it belongs to, or that it needs a
/// new sign-in.
fn vault_has(computer: &Computer, usable: bool) {
    let reply = match usable {
        true => json!({"result": {
            "payload": stand_in_token(1).into_bytes(), "record_version": 1,
            "credential_id": "apikey:anthropic", "account_id": "apikey:anthropic",
            "hosts": ["127.0.0.1"],
        }}),
        false => json!({"result": {"error": {"class": "permanent", "code": "needs_reauth"}}}),
    };
    let mut vault = computer.vault.record.lock().unwrap();
    let replies = [reply].into();
    let sign_in = "apikey:anthropic".to_owned();
    vault.credential_replies.insert(sign_in, replies);
}

/// A computer whose vault has a key for the model of [`ask_claude`].
async fn claude_computer(label: &str) -> Computer {
    let mut computer = Computer::new(label).await;
    computer.sign_ins = listed_credentials([("apikey:anthropic", "apikey:anthropic")]);
    vault_has(&computer, true);
    computer
}

async fn ask_claude(broca: &Broca, id: &str) {
    let model = ("anthropic", Some("apikey"));
    let sent = ask_model(broca, None, id, "hello", QUEUE, model).await;
    assert!(is_active(&sent, id), "{sent:?}");
}

/// Answers with a call of a tool that the run doesn't have, so its next step is due at once.
pub(super) async fn calls_a_tool(request: Request) {
    let event = |event: Value| {
        format!(
            "event: {}\ndata: {event}\n\n",
            event["type"].as_str().unwrap()
        )
    };
    let answer = [
        json!({"type": "message_start", "message": {"id": "m", "type": "message",
            "role": "assistant", "model": "listed", "content": [],
            "usage": {"input_tokens": 1, "output_tokens": 0}}}),
        json!({"type": "content_block_start", "index": 0, "content_block":
            {"type": "tool_use", "id": "call", "name": "not_offered", "input": {}}}),
        json!({"type": "content_block_delta", "index": 0,
            "delta": {"type": "input_json_delta", "partial_json": "{}"}}),
        json!({"type": "content_block_stop", "index": 0}),
        json!({"type": "message_delta", "delta": {"stop_reason": "tool_use"},
            "usage": {"output_tokens": 1}}),
        json!({"type": "message_stop"}),
    ];
    let answer: String = answer.map(event).concat();
    request.open(answer).await.finish().await;
}

/// Refuses the request because the account has used up its week.
async fn hits_the_weekly_limit(mut request: Request) {
    let body = json!({"type": "error", "error": {"type": "rate_limit_error",
        "message": "This request would exceed your account's rate limit. Please try again later."}});
    let body = body.to_string();
    let answer = format!(
        "HTTP/1.1 429 Stand-in\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
         anthropic-ratelimit-unified-status: rejected\r\n\
         anthropic-ratelimit-unified-representative-claim: seven_day\r\n\
         anthropic-ratelimit-unified-reset: 4102444800\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    request.stream.write_all(answer.as_bytes()).await.unwrap();
    request.stream.shutdown().await.unwrap();
}

/// What the spending index holds about each request of `run`.
async fn spending(computer: &Computer, broca: &Broca, run: &str) -> Vec<Value> {
    use broca_core::system_one_fact::UsageExportSegment;
    let owed = || async {
        let view = broca.runtime.current_view(&session()).await.unwrap();
        let owed = view.unwrap().operations.billing_owed.len();
        (owed == 0).then_some(()).ok_or(format!("{owed} runs"))
    };
    broca_test_support::wait_until("the run's spending is written", owed).await;
    let page = computer
        .spending
        .as_ref()
        .unwrap()
        .read_export_page(None, 100)
        .unwrap();
    let facts = page
        .facts
        .into_iter()
        .filter_map(|fact| match fact.segment {
            UsageExportSegment::Attempt(fact) if fact.run_id.0 == run => {
                Some(serde_json::to_value(&fact).unwrap())
            }
            _ => None,
        });
    facts.collect()
}

/// The account of a run that has answered one step reaches its weekly limit, or its sign-in is
/// lost. The run would go on with another account, or wait for this one. It ends as withdrawn
/// instead, when routing says so and when the runner sees it itself, which then doesn't ask. The
/// answer it has is kept and paid for, and every surface gives the same reason, also after a
/// restart.
#[tokio::test]
async fn a_run_that_needs_another_account_ends_for_the_withdrawn_list() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::routing::a_run_that_needs_another_account_ends_for_the_withdrawn_list",
    ) {
        return;
    }
    for (signed_out, own) in [(false, false), (false, true), (true, false), (true, true)] {
        let case = format!("signed out: {signed_out}, own: {own}");
        let _list = install_catalog(list_of(Some(A), "anthropic", "@ai-sdk/anthropic", 1111));
        let mut computer = claude_computer(&format!("routing-move-{signed_out}-{own}")).await;
        let index = broca_store::SqliteStore::open(computer.root.join("run-index.db"));
        computer.spending = Some(Arc::new(index.unwrap()));
        let mut model = Model::start().await;
        let router = Arc::<Router>::default();
        let (broca, _lists) = start(&computer, &model.url, verified(A), &router).await;
        router.refuse_next_move((!own).then(list_withdrawn));
        ask_claude(&broca, "r1").await;
        calls_a_tool(model.next().await).await;
        let second = model.next().await;
        if own {
            turn(&broca.trust, Some(withdrawn()));
        }
        if signed_out {
            vault_has(&computer, false);
            second.refuse_the_sign_in().await;
        } else {
            hits_the_weekly_limit(second).await;
        }

        let live = broca.answers("r1").await;
        assert_eq!(
            live["status"]["error"],
            sampled(None),
            "{case}: {:?}",
            router.log()
        );
        model.assert_no_request();
        assert_one_answers_usage(&live["status"]);
        let records = broca.records().await;
        assert!(
            !records
                .iter()
                .any(|record| matches!(record, Record::Pause(_))),
            "{case}: {records:?}"
        );
        let seen = journal(&records, "r1");
        assert_ended_with(&live, &sampled(None), seen.ended_at_ms.unwrap());
        let refused = if signed_out { 401 } else { 429 };
        assert_eq!(seen.attempts, [Some(200), Some(refused)], "{case}");
        let spent = spending(&computer, &broca, "r1").await;
        assert_eq!(spent.len(), 2, "{case}: {spent:?}");
        let answered = &spent[0]["usage_by_model"][0]["usage"];
        assert_eq!(answered, &json!({"input_tokens": 1, "output_tokens": 1}));
        assert_eq!(spent[1]["http_status"], refused, "{case}: {spent:?}");

        // The run's end frees its account, which isn't held back for the list.
        router.assert_none_live().await;
        let mut told = vec!["asked r1", "moving r1", "finished r1"];
        told.retain(|line| !(own && line.starts_with("moving")));
        assert_eq!(router.log(), told, "{case}");

        let units = broca.units(SubscribeFrom::Start, "r1").await;
        let (wal_seq, sub_index) = units[0].0;
        let from = SubscribeFrom::After { wal_seq, sub_index };
        assert_eq!(broca.units(from, "r1").await, units[1..], "{case}");
        stop(broca).await;
        let (broca, _lists) = start(&computer, &model.url, verified(A), &router).await;
        assert_eq!(broca.answers("r1").await, live, "{case}");
        assert_eq!(router.log(), told, "{case}");
        model.assert_no_request();
        stop(broca).await;
        if !own {
            assert_nothing_remembered(&computer, &mut model, &router).await;
        }
    }
}

/// A new run finds that its account needs a new sign-in, and asks for another account before its
/// first request. It ends as withdrawn and doesn't wait for the sign-in.
#[tokio::test]
async fn a_run_that_starts_without_its_sign_in_ends_for_the_withdrawn_list() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::routing::a_run_that_starts_without_its_sign_in_ends_for_the_withdrawn_list",
    ) {
        return;
    }
    let _list = install_catalog(list_of(Some(A), "anthropic", "@ai-sdk/anthropic", 1111));
    let computer = claude_computer("routing-start").await;
    let mut model = Model::start().await;
    let router = Arc::<Router>::default();
    let (broca, _lists) = start(&computer, &model.url, verified(A), &router).await;
    router.refuse_next_move([list_withdrawn()]);
    vault_has(&computer, false);
    ask_claude(&broca, "r1").await;
    let answers = broca.answers("r1").await;
    let seen = journal(&broca.records().await, "r1");
    assert_ended_without_request(&answers, &sampled(None), seen.ended_at_ms.unwrap());
    assert!(seen.attempts.is_empty(), "{seen:?}");
    model.assert_no_request();
    router.assert_none_live().await;
    stop(broca).await;
}

/// A run waits for routing to have room for it, on its account's limit. When the time has come its
/// sign-in is lost, so it asks for another account. It ends as withdrawn: whoever asks no longer
/// hears of an account limit, and the run isn't taken up again.
#[tokio::test]
async fn a_run_that_waited_for_an_account_ends_for_the_withdrawn_list() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::routing::a_run_that_waited_for_an_account_ends_for_the_withdrawn_list",
    ) {
        return;
    }
    let _list = install_catalog(list_of(Some(A), "anthropic", "@ai-sdk/anthropic", 1111));
    let computer = claude_computer("routing-waited").await;
    let mut model = Model::start().await;
    let router = Arc::<Router>::default();
    let (broca, _lists) = start(&computer, &model.url, verified(A), &router).await;
    let room_at_ms = epoch_millis() as u64 + 3_000;
    router.refuse_next_move([
        json!({"code": "no_route", "message": "every account is busy",
            "detail": {"reason": "concurrency_full", "reset_at_ms": room_at_ms}}),
        list_withdrawn(),
    ]);
    ask_claude(&broca, "r1").await;
    calls_a_tool(model.next().await).await;
    hits_the_weekly_limit(model.next().await).await;
    let waiting = broca.status_in("r1", &["paused"]).await;
    assert!(waiting.to_string().contains("account_limit"), "{waiting}");
    vault_has(&computer, false);

    let live = broca.answers("r1").await;
    assert_one_answers_usage(&live["status"]);
    let records = broca.records().await;
    let seen = journal(&records, "r1");
    assert_ended_with(&live, &sampled(None), seen.ended_at_ms.unwrap());
    let told = ["asked r1", "moving r1", "moving r1", "finished r1"];
    router.assert_none_live().await;
    assert_eq!(router.log(), told);
    vault_has(&computer, true);
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(broca.records().await.len(), records.len());
    stop(broca).await;

    let (broca, _lists) = start(&computer, &model.url, verified(A), &router).await;
    assert_eq!(broca.answers("r1").await, live);
    assert_eq!(router.log(), told);
    model.assert_no_request();
    stop(broca).await;
}
