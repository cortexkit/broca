use super::*;
use broca_protocol::spend_budget::{Kind, BUDGET_UNPRICED_CAPABILITY};
use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, RecheckGuard, RecheckRequest};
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
