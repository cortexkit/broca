//! A new daemon forgets the old scope's payer, but Model Runner must not.

use super::{
    json, require_subc, sibling_bin, stored_log, BrocaRoute, BrocaSubject, Harness, Live,
    LlmRunnerSubject, Map, Path, Record, Reply, RunnerRoute, Script, ScriptedPart,
    ScriptedToolCall, ScriptedTurn, ScriptedUsage, Value, OWNER_MODULE, SCRIPTED_TOOL,
};
use cortexkit_role_llm_runner::{errors::BILLING_OWNER_CHANGED, BillingOwner};
use cortexkit_role_llm_runner_conformance::{BillingOwnerActivity, BillingScope};

fn scope(epoch: u64, payer: &str, linked: bool) -> BillingScope {
    BillingScope::Live {
        epoch,
        owner: BillingOwner::from_stamp(Some(payer), None, Some("payer-project"), linked),
    }
}

async fn ok(route: &BrocaRoute, method: &str, params: Value) -> Value {
    match route.request(method, params).await.unwrap() {
        Reply::Response(body) => body,
        Reply::Error(error) => panic!("{method}: {} {:?}", error.code, error.detail),
    }
}

async fn refused(route: &BrocaRoute, method: &str, params: Value) {
    match route.request(method, params).await.unwrap() {
        Reply::Error(error) => assert_eq!(error.code, BILLING_OWNER_CHANGED, "{method}: {error:?}"),
        Reply::Response(body) => panic!("locked chat accepted {method}: {body}"),
    }
}

async fn arrange(subject: &BrocaSubject, session: &str, scope: BillingScope) {
    assert!(
        subject.arrange_billing_scope(session, scope).await.unwrap(),
        "cannot arrange {session}"
    );
}

async fn open(subject: &BrocaSubject, live: &Live, session: &str) -> BrocaRoute {
    subject
        .session_route(live, session, &subject.owner_stamp())
        .await
        .unwrap()
}

async fn observe_recovery(subject: &BrocaSubject, rig: &Live, session: &str) -> BrocaRoute {
    // A recovering actor can be busy checking its payer. Poll through the owner's read route
    // without requiring a second owner-bind observation to finish on that same actor.
    let live = super::routed_accounts::session_live(subject, rig, session)
        .await
        .unwrap()
        .unwrap();
    let connection = subject
        .connection(&live, &subject.owner_stamp())
        .await
        .unwrap();
    let identity = subject.raw_bind_identity(session);
    let route = subject.open(&connection, &identity).await.unwrap();
    BrocaRoute {
        subject: subject.clone(),
        connection,
        route,
        session: identity,
        describe_calls: Default::default(),
        logs_dir: live.logs_dir.clone(),
        _private_live: Some(live),
        #[cfg(all(debug_assertions, feature = "test-hooks"))]
        folder_route: None,
    }
}

async fn activity(subject: &BrocaSubject, session: &str) -> BillingOwnerActivity {
    subject
        .billing_owner_activity(session)
        .await
        .unwrap()
        .unwrap()
}

async fn run_state(route: &BrocaRoute, run: &str, wanted: &str) -> Value {
    broca_test_support::wait_until("run reaches the expected restart state", || async {
        let body = ok(route, "run.status", json!({"run_id": run})).await;
        if body["state"] == wanted {
            Ok(body)
        } else {
            Err(format!("expected {wanted}: {body}"))
        }
    })
    .await
}

fn http_turn(part: ScriptedPart) -> ScriptedTurn {
    ScriptedTurn::new(vec![part]).with_usage(ScriptedUsage::new(17, 3, 0, 11))
}

async fn stable_transcript(route: &BrocaRoute, before: &Value) {
    let after = ok(route, "session.read", json!({"from_ordinal": 0})).await;
    assert_eq!(
        after["messages"], before["messages"],
        "restart changed the completed transcript"
    );
}

async fn assert_locked(route: &BrocaRoute, fork: &Value, id: &str, before: &Value) {
    refused(
        route,
        "session.send",
        json!({"prompt":"must not spend", "send_id":id}),
    )
    .await;
    refused(
        route,
        "session.fork_ask",
        json!({"fork_id":fork,"ask_id":id,"question":"must not spend"}),
    )
    .await;
    stable_transcript(route, before).await;
}

async fn settled(subject: &BrocaSubject, root: &Path, session: &str, linked: bool) {
    arrange(subject, session, scope(1, "payer-agent", linked)).await;
    let answer = http_turn(ScriptedPart::Text("original paid answer".into()));
    subject
        .install_script(
            session,
            Script {
                turns: vec![answer.clone(), answer],
            },
        )
        .await
        .unwrap();
    let live = subject.spawn(root).await.unwrap();
    let route = open(subject, &live, session).await;
    let members = Map::from_iter([("fork_callers".into(), json!([OWNER_MODULE]))]);
    let mut fields = subject
        .send_fields_with_plan(session, true, &members)
        .unwrap();
    fields.extend(Map::from_iter([
        ("prompt".into(), json!("start")),
        ("send_id".into(), json!("start")),
    ]));
    let start = ok(&route, "session.send", Value::Object(fields)).await;
    let run = start["run_id"].as_str().expect("send starts its run");
    run_state(&route, run, "completed").await;
    let fork = ok(&route, "session.fork_prepare", json!({})).await["fork_id"].clone();
    assert!(fork.as_str().is_some_and(|id| !id.is_empty()));
    let transcript = ok(&route, "session.read", json!({"from_ordinal":0})).await;
    assert!(transcript.to_string().contains("original paid answer"));
    let before = activity(subject, session).await;
    assert_eq!(before.provider_requests.len(), 1);
    if linked {
        assert!(
            !subject
                .arrange_billing_scope(session, scope(2, "other-agent", true))
                .await
                .unwrap(),
            "a running service must refuse to replace remembered billing identity"
        );
    }
    drop(route);
    drop(live);

    let next = if linked { "other-agent" } else { "payer-agent" };
    arrange(subject, session, scope(2, next, true)).await;
    let live = subject.restart(root).await.unwrap();
    let route = open(subject, &live, session).await;
    assert_locked(&route, &fork, "after-change", &transcript).await;
    drop(route);
    drop(live);

    if linked {
        arrange(subject, session, scope(3, "payer-agent", true)).await;
        let live = subject.restart(root).await.unwrap();
        let route = open(subject, &live, session).await;
        assert_locked(&route, &fork, "after-return", &transcript).await;
    }
    let after = activity(subject, session).await;
    assert_eq!(after.provider_requests, before.provider_requests);
    assert_eq!(after.questions, before.questions);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn changed_payer_prevents_next_paid_step_after_held_tool_recovery() {
    let Some((scratch, subject)) = setup("held-recovery").await else {
        return;
    };
    let session = super::billing_held_tool::NATIVE_SESSION;
    arrange(&subject, session, scope(1, "payer-agent", true)).await;
    let args = json!({"marker":session});
    let call = ScriptedToolCall {
        tool_call_id: "revived-tool".into(),
        tool: SCRIPTED_TOOL.into(),
        arguments: args.clone(),
        result: json!("the provider kept this call"),
        hold: true,
    };
    subject
        .install_script(
            session,
            Script {
                turns: vec![
                    http_turn(ScriptedPart::ToolCall(call)),
                    http_turn(ScriptedPart::Text("must not run".into())),
                ],
            },
        )
        .await
        .unwrap();
    let live = subject.spawn(&scratch).await.unwrap();
    let route = open(&subject, &live, session).await;
    let mut fields = subject.send_fields(session, true);
    fields.extend(Map::from_iter([
        ("prompt".into(), json!("start")),
        ("send_id".into(), json!("start")),
    ]));
    let start = ok(&route, "session.send", Value::Object(fields)).await;
    let run = start["run_id"].as_str().unwrap();
    subject.await_tool_call(&args).await.unwrap();
    let before = activity(&subject, session).await;
    assert_eq!(before.provider_requests.len(), 1);
    drop(route);
    assert!(subject.kill_runner(&live).await.unwrap());
    drop(live);
    arrange(&subject, session, scope(2, "other-agent", true)).await;
    subject.release_tool_call(&args).await.unwrap();
    let live = subject.restart(&scratch).await.unwrap();
    let route = observe_recovery(&subject, &live, session).await;
    let finished = run_state(&route, run, "error").await;
    assert_eq!(finished["error"]["class"], "permanent");
    assert_eq!(finished["error"]["provider_code"], BILLING_OWNER_CHANGED);
    let after = activity(&subject, session).await;
    assert_eq!(after.provider_requests, before.provider_requests);
    assert_eq!(after.questions, before.questions);
    drop(route);
    drop(live);
    drop(subject);
    broca_test_support::remove_rig_dir(&scratch);
}

async fn paused(subject: &BrocaSubject, root: &Path, session: &str, payer_changed: bool) {
    arrange(subject, session, scope(1, "payer-agent", true)).await;
    let fixture = subject.shared.billing.get(session).unwrap();
    fixture.budget.pause_after_first_attempt(true);
    let tool = ScriptedToolCall {
        tool_call_id: "carry-on".into(),
        tool: SCRIPTED_TOOL.into(),
        arguments: json!({"marker":session}),
        result: json!({"done":true}),
        hold: false,
    };
    subject
        .install_script(
            session,
            Script {
                turns: vec![
                    http_turn(ScriptedPart::ToolCall(tool)),
                    http_turn(ScriptedPart::Text("resumed paid answer".into())),
                ],
            },
        )
        .await
        .unwrap();
    let live = subject.spawn(root).await.unwrap();
    let route = open(subject, &live, session).await;
    let members = Map::from_iter([("fork_callers".into(), json!([OWNER_MODULE]))]);
    let mut fields = subject
        .send_fields_with_plan(session, true, &members)
        .unwrap();
    fields.extend(Map::from_iter([
        ("prompt".into(), json!("start")),
        ("send_id".into(), json!("start")),
        ("on_restart".into(), json!("resume")),
    ]));
    let start = ok(&route, "session.send", Value::Object(fields)).await;
    let run = start["run_id"].as_str().expect("send starts its run");
    run_state(&route, run, "paused").await;
    let state_root = &route._private_live.as_ref().unwrap().state_root;
    let identity = subject.bind_identity(session);
    let records = stored_log::stored_records(state_root, &identity).await;
    assert!(
        matches!(records.last(), Some(Record::Pause(pause))
        if pause.run_id == run && pause.reason == broca_protocol::PauseReason::SpendLimit),
        "pause must be durable before restarting: {records:?}"
    );
    let before = activity(subject, session).await;
    assert_eq!(before.provider_requests.len(), 1);
    let hold = before
        .questions
        .iter()
        .rev()
        .find_map(|question| question.granted_hold_id.as_deref())
        .expect("Tracker granted a hold before pausing");
    assert!(before.releases.is_empty(), "the paused run kept its hold");
    let before_wire = fixture.budget.verdict_wire();
    assert_eq!(before_wire.len(), 2, "placement and refused extension");
    let request = |bytes: &[u8]| serde_json::from_slice::<Value>(bytes).unwrap()["params"].clone();
    assert_eq!(request(&before_wire[0])["run_id"], run);
    let extension = request(&before_wire[1]);
    assert_eq!(extension["run_id"], run);
    assert_eq!(extension["hold_id"], hold);
    drop(route);
    drop(live);

    fixture.budget.pause_after_first_attempt(false);
    let payer = if payer_changed {
        "other-agent"
    } else {
        "payer-agent"
    };
    arrange(subject, session, scope(2, payer, true)).await;
    let live = subject.restart(root).await.unwrap();
    let route = observe_recovery(subject, &live, session).await;
    subject.advance_fork_time(session, 90_000).await.unwrap();
    if payer_changed {
        run_state(&route, run, "error").await;
        let result = ok(&route, "run.result", json!({"run_id":run})).await;
        assert_eq!(result["error"]["class"], "permanent", "{result}");
        assert_eq!(
            result["error"]["provider_code"], BILLING_OWNER_CHANGED,
            "{result}"
        );
        let scoped = open(subject, &live, session).await;
        let fork = ok(&scoped, "session.fork_prepare", json!({})).await["fork_id"].clone();
        assert!(fork.as_str().is_some_and(|id| !id.is_empty()));
        let before = ok(&route, "session.read", json!({"from_ordinal":0})).await;
        assert_locked(&scoped, &fork, "after-paused-recovery", &before).await;
    } else {
        run_state(&route, run, "completed").await;
    }
    let after = broca_test_support::wait_until(
        "Tracker receives the release of the original hold",
        || async {
            let now = activity(subject, session).await;
            if now.releases.iter().any(|release| {
                release.hold_id == hold && release.ended_run_id.as_deref() == Some(run)
            }) {
                Ok(now)
            } else {
                Err(format!(
                    "hold {hold} was not released for run {run}: {:?}",
                    now.releases
                ))
            }
        },
    )
    .await;
    if payer_changed {
        assert_eq!(after.provider_requests, before.provider_requests);
        assert_eq!(after.questions, before.questions);
    } else {
        let after_wire = fixture.budget.verdict_wire();
        assert_eq!(after_wire.len(), 4, "recovery lookup and one exact repeat");
        let lookup = request(&after_wire[2]);
        assert_eq!(lookup["request_id"], request(&before_wire[0])["request_id"]);
        assert_eq!(lookup["run_id"], run);
        assert_eq!(lookup["credential_id"], extension["credential_id"]);
        assert_eq!(lookup["est_cost_nanos"], 0);
        assert_eq!(
            after_wire[3], before_wire[1],
            "stored extension changed wire bytes on replay"
        );
        assert_eq!(after.provider_requests.len(), 2);
        let continued = &after.provider_requests[1];
        assert_eq!(continued.run_id, run);
        assert!(
            after
                .questions
                .iter()
                .skip(before.questions.len())
                .any(|question| {
                    question.request_id == continued.budget_request_id
                        && question.hold_id.as_deref() == Some(hold)
                }),
            "the resumed run used another hold: {:?}",
            after.questions
        );
    }
    assert_eq!(after.releases.len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pending_parent_recovers_at_same_and_later_epoch() {
    let Some((scratch, subject)) = setup("parent-recovery").await else {
        return;
    };
    for next_epoch in [1, 2] {
        let session = format!("cf-billing_owner_parent_fixture-{next_epoch}");
        parent_recovery(&subject, &scratch.join(&session), &session, next_epoch).await;
    }
    drop(subject);
    broca_test_support::remove_rig_dir(&scratch);
}

async fn parent_recovery(subject: &BrocaSubject, root: &Path, session: &str, next_epoch: u64) {
    arrange(subject, session, scope(1, "payer-agent", true)).await;
    let answer = http_turn(ScriptedPart::Text("paid answer".into()));
    subject
        .install_script(
            session,
            Script {
                turns: vec![answer.clone(), answer],
            },
        )
        .await
        .unwrap();
    let live = subject.spawn(root).await.unwrap();
    let route = open(subject, &live, session).await;
    let fields = |initial, prompt| {
        let mut fields = subject.send_fields(session, initial);
        fields.extend(Map::from_iter([
            ("prompt".into(), json!(prompt)),
            ("send_id".into(), json!(prompt)),
        ]));
        Value::Object(fields)
    };
    let start = ok(&route, "session.send", fields(true, "opening")).await;
    run_state(&route, start["run_id"].as_str().unwrap(), "completed").await;
    let before = activity(subject, session).await;
    arrange(subject, session, BillingScope::ParentPending).await;
    let reply = ok(&route, "session.send", fields(false, "waiting")).await;
    assert_eq!(reply["state"], "pending");
    let wait = |checks| {
        let before = &before;
        async move {
            broca_test_support::wait_until(
                "runner receives another pending parent answer",
                || async {
                    let current = activity(subject, session).await;
                    assert_eq!(current.provider_requests, before.provider_requests);
                    assert_eq!(current.questions, before.questions);
                    (current.parent_wait_checks > checks)
                        .then_some(current.parent_wait_checks)
                        .ok_or_else(|| {
                            format!("still at {} parent answers", current.parent_wait_checks)
                        })
                },
            )
            .await
        }
    };
    let first_checks = wait(before.parent_wait_checks).await;
    subject.advance_fork_time(session, 1_000).await.unwrap();
    wait(first_checks).await;
    arrange(subject, session, scope(next_epoch, "payer-agent", true)).await;
    let route = open(subject, &live, session).await;
    subject.advance_fork_time(session, 1).await.unwrap();
    let result = broca_test_support::wait_until(
        "authenticated relink wakes the queued payer wait before the armed retry",
        || async {
            let head = ok(&route, "session.head", json!({})).await;
            if head["last_run_state"]["run_id"] != start["run_id"]
                && head["last_run_state"]["state"] == "completed"
            {
                Ok(head)
            } else {
                Err(head.to_string())
            }
        },
    )
    .await;
    let after = activity(subject, session).await;
    assert_eq!(after.provider_requests.len(), 2);
    assert_eq!(
        result["last_run_state"]["run_id"],
        after.provider_requests[1].run_id
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_service_restart_rechecks_the_frozen_payer() {
    let Some((scratch, subject)) = setup("restart").await else {
        return;
    };
    settled(
        &subject,
        &scratch.join("changed"),
        "billing-restart-changed",
        true,
    )
    .await;
    paused(
        &subject,
        &scratch.join("paused-change"),
        "billing-restart-paused-change",
        true,
    )
    .await;
    settled(
        &subject,
        &scratch.join("new-link"),
        "billing-restart-new-link",
        false,
    )
    .await;
    paused(
        &subject,
        &scratch.join("paused-same"),
        "billing-restart-paused-same",
        false,
    )
    .await;
    subject
        .shared
        .billing
        .check_http(&subject.shared.session_roots.lock().unwrap())
        .unwrap();
    drop(subject);
    broca_test_support::remove_rig_dir(&scratch);
}

async fn setup(name: &str) -> Option<(super::PathBuf, BrocaSubject)> {
    if std::env::var("BROCA_TEST_HOOKS_BILLING_OWNER_V1").as_deref() != Ok("1")
        || std::env::var("BROCA_TEST_HOOKS_SPEND_WAIT_V1").as_deref() != Ok("1")
    {
        eprintln!("SKIP: the runner's billing owner and spend wait hooks are not enabled");
        return None;
    }
    for (name, env) in [
        ("ck-subc", "SUBC_CORE_BIN"),
        ("fake-aft-stub", "FAKE_AFT_STUB_BIN"),
    ] {
        if !sibling_bin(name, env).exists() {
            assert!(!require_subc(), "{name} is required");
            eprintln!("SKIP: {name} is missing");
            return None;
        }
    }
    let scratch =
        broca_test_support::scratch_root().join(format!("billing-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&scratch).unwrap();
    let subject = BrocaSubject::new(&scratch).await;
    subject.read_switched_capabilities(&scratch).await;
    assert_eq!(
        subject.shared.billing_owner.get(),
        Some(&true),
        "the runner did not declare billing_owner"
    );
    if subject.shared.service_billing_scope.get() != Some(&true) {
        eprintln!("SKIP: the service does not declare scope-billed-to-parent/v1");
        return None;
    }
    Some((scratch, subject))
}
