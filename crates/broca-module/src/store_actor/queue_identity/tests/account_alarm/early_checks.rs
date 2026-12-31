use broca_core::RunError;
use broca_protocol::request::{AuthRequest, InheritedParam};
use broca_records::record::PlanManifest;

use super::super::account_start::registry;
use super::*;
use crate::actor::{SendKey, SessionRefreshOutcome};

fn capacity(next: Option<u64>) -> Option<RunError> {
    Some(super::super::super::super::saved_reset_wait_tests::refused(
        "no_route",
        json!({"reason": "concurrency_full", "reset_at_ms": next}),
    ))
}

fn send(commands: &Commands, id: &str, ordered: bool) -> oneshot::Receiver<SendOutcome> {
    let key = SendKey::SendId(format!("key-{id}"));
    let request = commands.caller().shape(id, &key, untooled(id));
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::Send {
            send: crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId(id.into())),
                request: Box::new(request),
                kind: crate::executor::RunKind::FreshOrResume,
                key,
                skip_materialization: false,
                delivery: Delivery::Queue,
                plan: None,
                order: ordered.then(|| {
                    Box::new(serde_json::from_value(json!({"modes":["idle_start"]})).unwrap())
                }),
            },
            reply,
        })
        .unwrap();
    answer
}

fn refresh(
    commands: &Commands,
    generation: u64,
    manifest: PlanManifest,
) -> oneshot::Receiver<SessionRefreshOutcome> {
    let (reply, answer) = oneshot::channel();
    commands
        .send(LineageCmd::SessionRefresh {
            generation,
            policy: "immediately".into(),
            manifest: Box::new(manifest),
            refetch: Vec::new(),
            system_note: None,
            model_change: Default::default(),
            reply,
        })
        .unwrap();
    answer
}

fn accepted(answer: SessionRefreshOutcome) {
    assert!(
        matches!(answer, SessionRefreshOutcome::Accepted { .. }),
        "{answer:?}"
    );
}

#[tokio::test]
async fn account_early_check_new_plain_or_ordered_message_keeps_queue_order_and_step() {
    for ordered in [false, true] {
        let fixture = Fixture::new("account-early-message");
        let (inner, mut actor) = fixture
            .actor(
                vec![capacity(None), capacity(None)],
                &["first", "next", "last"],
                None,
                false,
            )
            .await;
        enable_replay(&mut actor, inner.clone());
        waiting(&mut actor, Some(FAR)).await;
        let serving = serve(&fixture, inner, actor);
        serving.stays_asked(0).await;

        fixture.time(START + 500);
        is_pending(
            &send(&serving.commands, "next", ordered).await.unwrap(),
            "next",
        );
        serving.until_asked(1).await;
        fixture.time(START + 1_000);
        is_pending(
            &send(&serving.commands, "last", !ordered).await.unwrap(),
            "last",
        );
        serving.until_asked(2).await;
        assert_eq!(
            serving.asked(),
            [
                ("first".into(), START + 500),
                ("first".into(), START + 1_000)
            ]
        );
        fixture.time(START + 4_999);
        serving.stays_asked(2).await;
        fixture.time(START + 5_000);
        serving.until_asked(5).await;
        assert_eq!(
            serving.asked_runs(),
            ["first", "first", "first", "next", "last"]
        );
        assert_eq!(
            started_and_ended(&serving.close().await).await.0,
            ["first", "next", "last"]
        );
    }
}

#[tokio::test]
async fn account_early_check_gives_waiting_commands_priority_over_the_due_alarm() {
    let fixture = Fixture::new("account-early-mailbox");
    let (inner, mut actor) = fixture.actor(vec![], &["next"], None, false).await;
    enable_replay(&mut actor, inner.clone());
    waiting(&mut actor, Some(FAR)).await;
    let serving = serve(&fixture, inner, actor);
    serving.stays_asked(0).await;

    let next = send(&serving.commands, "next", true);
    let (reply, retracted) = oneshot::channel();
    serving
        .commands
        .send(LineageCmd::Retract {
            submission_id: SubmissionId(FIRST.into()),
            reply,
        })
        .unwrap();
    is_pending(&next.await.unwrap(), "next");
    assert!(matches!(
        retracted.await.unwrap(),
        RetractOutcome::Retracted
    ));
    serving.until_asked(1).await;
    assert_eq!(serving.asked_runs(), ["next"]);
}

#[tokio::test]
async fn account_early_check_sign_in_change_includes_a_saved_auth_wait() {
    for next_ms in [Some(FAR), None] {
        let fixture = Fixture::new("account-early-sign-in");
        let (inner, mut actor) = fixture
            .actor(
                vec![Some(RunError::CredentialsUnavailable)],
                &[],
                None,
                false,
            )
            .await;
        enable_replay(&mut actor, inner.clone());
        waiting(&mut actor, next_ms).await;
        let registry = registry(&fixture, inner.clone());
        let handle = registry.handle();
        actor.registry = Some(handle.clone());
        handle.sign_in_waits().tell();
        let serving = serve(&fixture, inner, actor);
        serving.stays_asked(0).await;

        fixture.time(START + 500);
        handle.sign_in_waits().tell();
        serving.until_asked(1).await;
        serving.stays_asked(1).await;
        assert_eq!(serving.asked(), [("first".into(), START + 500)]);
        assert!(handle.sign_in_waits().waiting().is_empty());
        let session = serving.close().await;
        assert_eq!(
            session.operations().queue[0]
                .account_wait
                .as_ref()
                .unwrap()
                .next_ms,
            next_ms
        );
    }
}

#[tokio::test]
async fn account_early_check_sign_in_changes_during_an_attempt_coalesce() {
    for saved in [false, true] {
        let fixture = Fixture::new("account-early-sign-in-during");
        let (inner, mut actor) = fixture
            .actor(
                vec![capacity(Some(FAR)), capacity(Some(FAR))],
                &[],
                None,
                false,
            )
            .await;
        let replay = enable_replay(&mut actor, inner.clone());
        if saved {
            waiting(&mut actor, Some(START + 1_000)).await;
        } else {
            enqueue(&mut actor, FIRST, true, None, false).await;
        }
        let registry = registry(&fixture, inner.clone());
        let handle = registry.handle();
        actor.registry = Some(handle.clone());
        let hold = Arc::new(Notify::new());
        *inner.hold.lock().unwrap() = Some(hold.clone());
        let serving = serve(&fixture, inner.clone(), actor);
        if saved {
            serving.stays_asked(0).await;
            fixture.time(START + 1_000);
        }
        dispatches(&replay, &[FIRST]).await;
        handle.sign_in_waits().tell();
        handle.sign_in_waits().tell();
        *inner.hold.lock().unwrap() = None;
        hold.notify_one();
        serving.until_asked(2).await;
        serving.stays_asked(2).await;
        let at = if saved { START + 1_000 } else { START };
        assert_eq!(
            serving.asked(),
            [("first".into(), at), ("first".into(), at)]
        );
        assert!(started_and_ended(&serving.close().await).await.0.is_empty());
    }
}

#[tokio::test]
async fn account_early_check_does_not_transfer_an_inflight_sign_in_change_to_the_next_send() {
    let fixture = Fixture::new("account-early-sign-in-next");
    let (inner, mut actor) = fixture
        .actor(vec![], &["first", "second"], None, false)
        .await;
    let replay = enable_replay(&mut actor, inner.clone());
    waiting(&mut actor, Some(START)).await;
    enqueue(&mut actor, "sub-second", true, None, false).await;
    let Record::AccountWait(mut wait) = account_wait("sub-second") else {
        unreachable!()
    };
    wait.next_ms = Some(FAR);
    actor.append_own(Record::AccountWait(wait)).await.unwrap();
    let registry = registry(&fixture, inner.clone());
    let handle = registry.handle();
    actor.registry = Some(handle.clone());
    let hold = Arc::new(Notify::new());
    *inner.hold.lock().unwrap() = Some(hold.clone());
    let serving = serve(&fixture, inner.clone(), actor);
    dispatches(&replay, &[FIRST]).await;
    handle.sign_in_waits().tell();
    *inner.hold.lock().unwrap() = None;
    hold.notify_one();
    serving.until_asked(1).await;
    fixture.time(START + FIVE_MIN - 1);
    serving.stays_asked(1).await;
    fixture.time(START + FIVE_MIN);
    serving.until_asked(2).await;
    assert_eq!(
        serving.asked(),
        [("first".into(), START), ("second".into(), START + FIVE_MIN)]
    );
}

#[tokio::test]
async fn account_early_check_ignores_a_sign_in_published_before_the_first_attempt() {
    let fixture = Fixture::new("account-early-sign-in-before-first");
    let (inner, mut actor) = fixture
        .actor(vec![None, capacity(Some(FAR))], &["older"], None, false)
        .await;
    let replay = enable_replay(&mut actor, inner.clone());
    enqueue(&mut actor, "sub-older", false, None, false).await;
    enqueue(&mut actor, FIRST, true, None, false).await;
    let registry = registry(&fixture, inner.clone());
    let handle = registry.handle();
    actor.registry = Some(handle.clone());
    let hold = Arc::new(Notify::new());
    *inner.hold.lock().unwrap() = Some(hold.clone());
    let serving = serve(&fixture, inner.clone(), actor);
    dispatches(&replay, &["sub-older"]).await;
    handle.sign_in_waits().tell();
    *inner.hold.lock().unwrap() = None;
    hold.notify_one();
    serving.until_asked(2).await;
    serving.stays_asked(2).await;
    assert_eq!(serving.asked_runs(), ["older", "first"]);
}

fn plan(id: &str, model: &str, variant: Option<&str>) -> PlanManifest {
    let mut manifest = super::super::super::super::queued_unreadable_tests::plan(id, "fixture");
    let mut plan: Value = serde_json::from_str(manifest.plan.as_json_text()).unwrap();
    plan["model"] = json!({"provider": "stub", "model": model});
    if let Some(variant) = variant {
        plan["model"]["variant"] = json!(variant);
    }
    manifest.plan = broca_records::record::OpaqueJson::from_json_text(plan.to_string()).unwrap();
    assert_eq!(
        broca_core::head::manifest_selection(&manifest)
            .unwrap()
            .model,
        model
    );
    manifest
}

async fn run_on_initial_plan(fixture: &Fixture) {
    let seed = fixture.serve(vec![], &["seed"], None, false).await;
    let answer = actor_tests::send_planned(
        &seed.commands,
        "seed",
        untooled("seed"),
        "initial",
        Some(plan("initial", "m", None)),
    )
    .await;
    assert!(matches!(answer, SendOutcome::Active { .. }), "{answer:?}");
    actor_tests::idle(&seed.commands).await;
    seed.close().await.close().await.unwrap();
}

async fn save_inheriting_send(actor: &mut Actor, inherit: bool, names_account: bool, next_ms: u64) {
    let mut request = untooled(FIRST);
    if inherit {
        request.inherit_frozen.insert(InheritedParam::Model);
    }
    if names_account {
        request.auth = Some(AuthRequest {
            method: "api_key".into(),
            account: Some("fixture-account".into()),
            pool: None,
            credential_id: None,
        });
    }
    let mut send = queue::queued_send(
        FIRST,
        Some("key-first"),
        &request,
        &Default::default(),
        Default::default(),
        None,
        &mut actor.parts,
    )
    .unwrap();
    send.wait_for_account = Some(true);
    let Record::AccountWait(mut wait) = account_wait(FIRST) else {
        unreachable!()
    };
    wait.next_ms = Some(next_ms);
    actor
        .session
        .append(&[Record::QueuedSend(send), Record::AccountWait(wait)], true)
        .await
        .unwrap();
}

#[tokio::test]
async fn account_early_check_refresh_uses_the_effective_model_and_effort_only() {
    for (inherit, names_account, model, effort) in [
        (true, false, "m2", None),
        (true, true, "m2", None),
        (true, false, "m", Some("high")),
        (false, false, "m2", None),
    ] {
        let fixture = Fixture::new("account-early-refresh");
        run_on_initial_plan(&fixture).await;
        let (inner, mut actor) = fixture.actor(vec![], &["answer"], None, true).await;
        enable_replay(&mut actor, inner.clone());
        save_inheriting_send(&mut actor, inherit, names_account, FAR).await;
        let (keys, loaded) = tokio::sync::watch::channel(());
        actor.keys_loaded = Some(loaded);
        let serving = serve(&fixture, inner, actor);
        serving.stays_asked(0).await;
        fixture.time(START + 1_000);

        let reused = actor_tests::send_as(
            &serving.commands,
            "first",
            untooled("different input"),
            SendKey::SendId("key-first".into()),
            Delivery::Queue,
        )
        .await;
        assert!(
            matches!(reused, SendOutcome::SendIdReuse { .. }),
            "{reused:?}"
        );

        let metadata = plan("metadata-only", "m", None);
        accepted(
            refresh(&serving.commands, 1, metadata.clone())
                .await
                .unwrap(),
        );
        accepted(refresh(&serving.commands, 1, metadata).await.unwrap());
        let (reply, markers) = oneshot::channel();
        serving
            .commands
            .send(LineageCmd::StoreRead {
                request: Box::new(crate::store_reads::StoreReadRequest::PlanIdentities),
                reply,
            })
            .unwrap();
        assert!(matches!(
            markers.await.unwrap(),
            crate::store_reads::StoreReadOutcome::Served(_)
        ));
        keys.send_replace(());
        serving.stays_asked(0).await;

        accepted(
            refresh(&serving.commands, 2, plan("changed", model, effort))
                .await
                .unwrap(),
        );
        let at = if inherit {
            START + 1_000
        } else {
            fixture.time(START + FIVE_MIN - 1);
            serving.stays_asked(0).await;
            fixture.time(START + FIVE_MIN);
            START + FIVE_MIN
        };
        broca_test_support::wait_until("the refreshed send is asked for", || async {
            if !serving.asked().is_empty() {
                return Ok(());
            }
            let receipt = serving.send_status("first").await;
            assert_eq!(receipt["state"], "pending", "{receipt:?}");
            Err(receipt.to_string())
        })
        .await;
        serving.until_asked(1).await;
        assert_eq!(serving.asked(), [("first".into(), at)]);
        let session = serving.close().await;
        let start = session
            .operations()
            .run
            .as_ref()
            .unwrap()
            .start
            .as_ref()
            .unwrap();
        let admitted = admission_checked(start, &fixture.parts).unwrap();
        assert_eq!(admitted.model.model_id, if inherit { model } else { "m" });
        assert_eq!(admitted.variant.as_deref(), effort);
    }
}

#[tokio::test]
async fn account_early_check_commands_wait_for_settlement_and_coalesce_after_refusal() {
    for still_waits in [false, true] {
        let fixture = Fixture::new("account-early-deferred");
        run_on_initial_plan(&fixture).await;
        let refusals = if still_waits {
            vec![capacity(Some(FAR)), capacity(Some(FAR))]
        } else {
            vec![]
        };
        let (inner, mut actor) = fixture
            .actor(refusals, &["first", "second", "third"], None, true)
            .await;
        let replay = enable_replay(&mut actor, inner.clone());
        save_inheriting_send(&mut actor, true, false, START).await;
        let hold = Arc::new(Notify::new());
        *inner.hold.lock().unwrap() = Some(hold.clone());
        let serving = serve(&fixture, inner.clone(), actor);
        dispatches(&replay, &[FIRST]).await;
        let second = send(&serving.commands, "second", true);
        let third = send(&serving.commands, "third", true);
        let refreshed = refresh(&serving.commands, 1, plan("new-model", "m2", None));
        *inner.hold.lock().unwrap() = None;
        hold.notify_one();
        for answer in [second, third] {
            let answer = answer.await.unwrap();
            assert!(
                matches!(
                    answer,
                    SendOutcome::Pending { .. } | SendOutcome::Active { .. }
                ),
                "{answer:?}"
            );
        }
        accepted(refreshed.await.unwrap());
        let expected = if still_waits {
            vec!["first", "first"]
        } else {
            vec!["first", "second", "third"]
        };
        serving.until_asked(expected.len()).await;
        serving.stays_asked(expected.len()).await;
        assert_eq!(serving.asked_runs(), expected);
    }
}

#[tokio::test]
async fn account_early_check_list_attempt_remembers_a_burst_but_not_a_repeat_or_a_spent_hint() {
    for (burst, still_waits) in [(true, true), (false, true), (true, false)] {
        let fixture = Fixture::new("account-early-held-list");
        run_on_initial_plan(&fixture).await;
        let refusals = if still_waits {
            vec![capacity(Some(FAR)), capacity(Some(FAR))]
        } else {
            vec![]
        };
        let (inner, mut actor) = fixture
            .actor(refusals, &["first", "second", "third"], None, true)
            .await;
        let replay = enable_replay(&mut actor, inner.clone());
        save_inheriting_send(&mut actor, burst, false, START).await;
        let list = Arc::new(HeldList::default());
        *inner.list.lock().unwrap() = Some(list.clone());
        let serving = serve(&fixture, inner, actor);
        broca_test_support::wait_until("the selected send is checking its model list", || async {
            (list.checks.load(Ordering::SeqCst) == 1)
                .then_some(())
                .ok_or_else(|| "the list check has not started".into())
        })
        .await;
        if burst {
            // These orders can join a run but can't start one, so acceptance doesn't need a
            // separate model-list answer while the first send is checking its list.
            for id in ["second", "third"] {
                is_pending(&serving.order(id, id, json!({"modes":["steer"]})).await, id);
            }
            let refreshed = refresh(&serving.commands, 1, plan("changed", "m2", None));
            accepted(refreshed.await.unwrap());
        } else {
            let repeated = actor_tests::send_as(
                &serving.commands,
                "first",
                untooled(FIRST),
                SendKey::SendId("key-first".into()),
                Delivery::Queue,
            )
            .await;
            is_pending(&repeated, "first");
        }
        serving.stays_asked(0).await;
        assert_eq!(list.checks.load(Ordering::SeqCst), 1);
        assert!(replay.submissions.lock().unwrap().is_empty());
        list.grant.notify_one();
        let expected = match (burst, still_waits) {
            (true, true) => vec!["first", "first"],
            _ => vec!["first"],
        };
        serving.until_asked(expected.len()).await;
        serving.stays_asked(expected.len()).await;
        assert_eq!(serving.asked_runs(), expected);
        assert_eq!(list.checks.load(Ordering::SeqCst), 1);
    }
}
