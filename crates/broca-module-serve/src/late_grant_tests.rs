use super::*;
use broca_protocol::spend_budget::{Kind, BUDGET_UNPRICED_CAPABILITY};
use broca_session_loop::spend_limit::{
    BudgetOwner, BudgetReply, RecheckGuard, RecheckRequest, SpendCheckReply,
};
use broca_test_support::EVENT_HANG_GUARD;
use tokio::time::{timeout, Instant};
use tokio_util::sync::CancellationToken;

async fn delayed_grant(step: BudgetSocketStep, unpriced: bool, known: bool, stop: bool) {
    let root = fresh_vault_root("late-grant");
    let (arrived, wait) = oneshot::channel();
    let (conn, seen, service) = budget_socket_with_replies(
        &root,
        1,
        &[BUDGET_UNPRICED_CAPABILITY],
        Arc::default(),
        Arc::default(),
        BudgetSocketReplies {
            gate: Some(BudgetSocketGate {
                step,
                skip: 0,
                arrived,
            }),
            ..Default::default()
        },
    )
    .await;
    let bind = BindIdentity::new(&root, "broca", "test");
    let client = Client::new(
        conn,
        bind.clone(),
        Arc::new(DaemonScopes(vec![])),
        Arc::default(),
    );
    let cancel = CancellationToken::new();
    let observed = cancel.clone();
    let request = if unpriced {
        RecheckRequest::Unpriced(UnpricedVerdictRequest::new(RUN, Kind::Model))
    } else {
        RecheckRequest::Priced(VerdictRequest::new(RUN, Kind::Model, 0))
    };
    // Longer than the client's own 300 ms, in which a busy computer may not even reach `step`,
    // and shorter than the 10 seconds a late grant is waited for.
    let deadline = Instant::now() + Duration::from_secs(3);
    let waiting = tokio::spawn(async move {
        let guard = RecheckGuard {
            confirm_removal: false,
            dispatch: broca_session_loop::spend_limit::ModelDispatch::Unknown,
            cancel: &observed,
            known_hold: known.then_some(HOLD),
        };
        client
            .recheck_verdict(&bind, None, request, guard, deadline)
            .await
    });
    let answer = timeout(EVENT_HANG_GUARD, wait).await.unwrap().unwrap();
    if stop {
        cancel.cancel();
    }
    let reply = timeout(EVENT_HANG_GUARD, waiting).await.unwrap().unwrap();
    assert!(matches!(reply, Some(BudgetReply::Unavailable)));
    // Let the original dispatch deadline pass. Only cleanup may consume the reply now.
    tokio::time::sleep_until(deadline + Duration::from_millis(125)).await;
    answer.send(()).unwrap();
    let sent = step == BudgetSocketStep::Verdict;
    let expect_release = stop && sent && !known;
    if expect_release {
        timeout(EVENT_HANG_GUARD, service)
            .await
            .expect("late grant was not returned")
            .unwrap();
    } else {
        // The socket closes once the outstanding reply and the client have been dropped.
        timeout(EVENT_HANG_GUARD, service)
            .await
            .expect("owner connection remained open")
            .unwrap();
    }
    let frames = seen
        .lock()
        .unwrap()
        .iter()
        .map(|x| serde_json::from_slice::<Value>(&x.request).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        frames.len(),
        usize::from(sent) + usize::from(expect_release),
        "{frames:?}"
    );
    if sent {
        assert_eq!(frames[0]["method"], "budget.verdict");
    }
    if expect_release {
        assert_eq!(frames[1]["method"], "budget.release");
        assert_eq!(frames[1]["params"]["hold_id"], HOLD);
    }
    broca_test_support::remove_rig_dir(&root);
}

#[tokio::test]
async fn stopped_recheck_returns_a_late_hold_only_once() {
    for unpriced in [false, true] {
        delayed_grant(BudgetSocketStep::Verdict, unpriced, false, true).await;
    }
}

#[tokio::test]
async fn stopped_recheck_does_not_send_after_discovery_or_open() {
    for step in [BudgetSocketStep::Discover, BudgetSocketStep::Open] {
        delayed_grant(step, false, false, true).await;
    }
}

#[tokio::test]
async fn stopped_recheck_leaves_the_known_hold_to_the_actor() {
    delayed_grant(BudgetSocketStep::Verdict, false, true, true).await;
}

#[tokio::test]
async fn a_timeout_without_stop_does_not_release_a_live_runs_hold() {
    delayed_grant(BudgetSocketStep::Verdict, false, false, false).await;
}

#[tokio::test]
async fn exact_spend_late_extension_keeps_only_the_hold_the_run_already_knows() {
    for (returned_hold, expected_releases) in [(HOLD, 0), ("unexpected-hold", 1)] {
        let root = fresh_vault_root("late-exact-extension");
        let (arrived, gate) = oneshot::channel();
        let (client, seen, service) = call_owner(
            &root,
            1,
            BudgetSocketReplies {
                gate: Some(BudgetSocketGate {
                    step: BudgetSocketStep::Verdict,
                    skip: 0,
                    arrived,
                }),
                verdicts: [Verdict::allow_with_hold(returned_hold, 60_000)].into(),
                release_hold: returned_hold,
                ..Default::default()
            },
        )
        .await;
        let owner = client.spend_check_owner().await.unwrap();
        let drain = CancellationToken::new();
        let observed = drain.clone();
        let extension = json!({
            "request_id": format!("{RUN}:step-2"), "kind": "model", "est_cost_nanos": 42,
            "hold_id": HOLD,
        });
        let request = extension.clone();
        let checking = tokio::spawn(async move {
            client
                .exact_step_verdict(
                    &owner,
                    request,
                    RecheckGuard {
                        cancel: &observed,
                        known_hold: Some(HOLD),
                        confirm_removal: true,
                        dispatch: broca_session_loop::spend_limit::ModelDispatch::Unknown,
                    },
                    Instant::now() + EVENT_HANG_GUARD,
                    None,
                )
                .await
        });
        let reply = timeout(EVENT_HANG_GUARD, gate).await.unwrap().unwrap();
        drain.cancel();
        assert!(matches!(
            timeout(EVENT_HANG_GUARD, checking).await.unwrap().unwrap(),
            SpendCheckReply::Unanswered
        ));
        reply.send(()).unwrap();
        // The socket closes after late-reply handling drops its connection, or after a release.
        timeout(EVENT_HANG_GUARD, service).await.unwrap().unwrap();
        {
            let frames: Vec<Value> = seen
                .lock()
                .unwrap()
                .iter()
                .map(|exchange| serde_json::from_slice(&exchange.request).unwrap())
                .collect();
            let mut expected = vec![json!({"method": "budget.verdict", "params": extension})];
            if expected_releases == 1 {
                expected.push(json!({
                    "method": "budget.release", "params": {"hold_id": returned_hold},
                }));
            }
            assert_eq!(frames, expected, "extension answered with {returned_hold}");
        }
        broca_test_support::remove_rig_dir(&root);
    }
}

use broca_session_loop::spend_limit::{check_call, CallQuestion, CallSpendContext, Reservation};

async fn call_owner(
    root: &Path,
    releases: usize,
    mut replies: BudgetSocketReplies,
) -> (Arc<Client>, Exchanges, tokio::task::JoinHandle<()>) {
    replies.expects_limits_consumer = true;
    let (conn, seen, service) = budget_socket_with_replies(
        root,
        releases,
        &[broca_protocol::spend_budget::LIMITS_KNOWN_CAPABILITY],
        Arc::default(),
        Arc::default(),
        replies,
    )
    .await;
    let client = Client::new(
        conn,
        BindIdentity::new(root, "broca", "test"),
        Arc::new(DaemonScopes(vec![])),
        Arc::default(),
    )
    .observe_limits(root);
    (Arc::new(client), seen, service)
}

fn call_question() -> CallQuestion {
    CallQuestion::Priced(
        VerdictRequest::new("side-question", Kind::Model, 420)
            .with_card(broca_protocol::spend_budget::CardPolicy::Never),
    )
}

#[tokio::test]
async fn extra_spending_late_grant_is_returned_after_cancel_or_caller_deadline() {
    for cancelled in [false, true] {
        let root = fresh_vault_root("late-extra-call");
        let (arrived, gate) = oneshot::channel();
        let (client, seen, service) = call_owner(
            &root,
            1,
            BudgetSocketReplies {
                gate: Some(BudgetSocketGate {
                    step: BudgetSocketStep::Verdict,
                    skip: 0,
                    arrived,
                }),
                ..Default::default()
            },
        )
        .await;
        let cancel = CancellationToken::new();
        let context = CallSpendContext {
            deadline: (!cancelled).then(|| Instant::now() + Duration::from_millis(750)),
            cancel: cancel.clone(),
        };
        let waiting = tokio::spawn(async move {
            check_call(client.as_ref(), None, call_question(), &context, false).await
        });
        let reply = timeout(Duration::from_secs(5), gate)
            .await
            .unwrap()
            .unwrap();
        if cancelled {
            cancel.cancel();
        }
        assert!(timeout(Duration::from_secs(5), waiting)
            .await
            .unwrap()
            .unwrap()
            .is_err());
        reply.send(()).unwrap();
        timeout(Duration::from_secs(5), service)
            .await
            .expect("late hold was not returned")
            .unwrap();
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 2);
        assert_eq!(
            serde_json::from_slice::<Value>(&seen[1].request).unwrap(),
            json!({
                "method": "budget.release", "params": {"hold_id": HOLD},
            })
        );
        broca_test_support::remove_rig_dir(&root);
    }
}

#[tokio::test]
async fn extra_spending_lost_reply_is_repeated_byte_for_byte_before_one_release() {
    let root = fresh_vault_root("lost-extra-call");
    let (client, seen, service) = call_owner(
        &root,
        1,
        BudgetSocketReplies {
            lose_first_verdict: true,
            ..Default::default()
        },
    )
    .await;
    let (verdict, issuer) = timeout(
        Duration::from_secs(5),
        check_call(
            client.as_ref(),
            None,
            call_question(),
            &CallSpendContext::default(),
            false,
        ),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    let Verdict::Allow { hold_id, .. } = *verdict else {
        panic!("the repeat did not get the original hold")
    };
    assert_eq!(hold_id.as_deref(), Some(HOLD));
    Reservation::at(
        client.clone(),
        BindIdentity::new(&root, "broca", "test"),
        "side-question".into(),
        hold_id,
        Some(&issuer),
    )
    .release()
    .await;
    timeout(Duration::from_secs(5), service)
        .await
        .unwrap()
        .unwrap();
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 3);
    assert_eq!(seen[0].request, seen[1].request);
    assert_eq!(seen[0].reply, seen[1].reply);
    assert_eq!(
        serde_json::from_slice::<Value>(&seen[2].request).unwrap()["method"],
        "budget.release"
    );
    drop(client);
    broca_test_support::remove_rig_dir(&root);
}

#[tokio::test]
async fn extra_spending_damaged_bind_or_request_ends_without_waiting_for_the_same_start() {
    for bind in [false, true] {
        let root = fresh_vault_root("damaged-extra-call");
        let (client, seen, service) = call_owner(
            &root,
            0,
            BudgetSocketReplies {
                instances: ["damaged", "damaged", "repaired"].into(),
                damaged_bind: bind,
                damaged_verdict: !bind,
                ..Default::default()
            },
        )
        .await;
        let saved = recorded_tracker_damage();
        for _ in 0..2 {
            let error = timeout(
                Duration::from_secs(2),
                check_call(
                    client.as_ref(),
                    None,
                    call_question(),
                    &CallSpendContext::default(),
                    false,
                ),
            )
            .await
            .expect("ledger damage must not wait")
            .unwrap_err();
            assert_eq!(error.message, saved["message"]);
            assert_eq!(error.causes.as_ref(), saved["detail"].get("causes"));
            assert_eq!(seen.lock().unwrap().len(), usize::from(!bind));
        }
        assert!(check_call(
            client.as_ref(),
            None,
            call_question(),
            &CallSpendContext::default(),
            false
        )
        .await
        .unwrap()
        .is_some());
        assert_eq!(seen.lock().unwrap().len(), 1 + usize::from(!bind));
        drop(client);
        timeout(Duration::from_secs(5), service)
            .await
            .unwrap()
            .unwrap();
        broca_test_support::remove_rig_dir(&root);
    }
}
