//! A run that waits for a spending limit asks about it again only once the session isn't being
//! stopped any more.

use super::*;
use crate::stop_all::Ended;
use crate::store_actor::stop_all_tests::{ask, release_recheck};

#[tokio::test]
async fn a_spending_limit_is_asked_about_after_the_stop() {
    let allowed = || BudgetReply::answer(Verdict::allow_with_hold("example-hold", RESET + 600_000));
    let refused = BudgetReply::answer(Verdict::Refuse { limit: limit(20) });
    let mut fixture = Fixture::new("stopped", Lane::Api, vec![allowed(), refused, allowed()]).await;
    fixture.start().await;
    let asked = |fixture: &Fixture| fixture.executor.budget.requests.lock().unwrap().len();
    assert_eq!((asked(&fixture), fixture.count_sends()), (2, 0));
    let due = fixture.actor.spend_deadline().unwrap();
    let held = fixture.actor.stop_alls.hold_for_test();
    fixture.tick(due).await;
    assert_eq!((asked(&fixture), fixture.count_sends()), (2, 0));
    assert_eq!(fixture.actor.spend_deadline(), None, "nothing to wake for");
    fixture.actor.release_for_test(held).await;
    assert_eq!(fixture.actor.spend_deadline(), Some(due));
    fixture.wake().await;
    assert_eq!((asked(&fixture), fixture.count_sends()), (3, 1));
}

#[tokio::test]
async fn an_in_flight_spending_recheck_leaves_its_writer_request_queued_during_a_stop() {
    let allowed = || BudgetReply::answer(Verdict::allow_with_hold("example-hold", RESET + 600_000));
    let refused = BudgetReply::answer(Verdict::Refuse { limit: limit(20) });
    let mut fixture = Fixture::new(
        "in-flight-stop",
        Lane::Api,
        vec![allowed(), refused, allowed()],
    )
    .await;
    let budget = fixture.executor.budget.clone();
    budget.plan_covered.store(true, Ordering::SeqCst);
    let older = fixture
        .begin("older", broca_protocol::Delivery::Queue)
        .await;
    fixture.actor.run_current_to_end().await;
    assert!(matches!(older.await.unwrap(), SendOutcome::Active { .. }));
    budget.plan_covered.store(false, Ordering::SeqCst);
    fixture.start().await;
    assert_eq!(
        fixture.count_sends(),
        1,
        "only the older run called the provider"
    );

    let due = fixture.actor.spend_deadline().unwrap();
    fixture.set_time(due);
    let verdict = Arc::new(tokio::sync::Notify::new());
    *budget.verdict_gate.lock().unwrap() = Some(verdict.clone());
    fixture.actor.wake_spend_limit().await;
    let reached_verdict = broca_test_support::wait_until(
        "the spending recheck is waiting on its verdict",
        || async {
            if budget.verdict_gate.lock().unwrap().is_none() {
                Ok(())
            } else {
                Err("the recheck hasn't taken its verdict gate".into())
            }
        },
    );
    fixture
        .actor
        .while_serving_run(reached_verdict, None, &mut Default::default())
        .await;
    assert_eq!(budget.requests.lock().unwrap().len(), 3);

    let (ask, held, answer) = ask("stop", "older");
    fixture.actor.stop_all(ask).await;
    assert!(matches!(answer.await.unwrap(), Ended::Stopped(_)));
    release_recheck(&mut fixture.actor.run.as_mut().unwrap().link, &verdict).await;

    let (commands, rx) = mpsc::unbounded_channel();
    let task = tokio::spawn(fixture.actor.serve(rx));
    let resumed = |records: &[(u64, Record)]| {
        records
            .iter()
            .filter(|(_, record)| {
                matches!(record,
        Record::Resumed(resumed) if resumed.run_id == RUN)
            })
            .count()
    };
    broca_test_support::wait_for(
        "the actor serves a read during the stop",
        tests::status(&commands),
        || "the spending recheck blocked the actor".into(),
    )
    .await;
    let backend = fixture.backend.snapshot();
    let saved = Session::load(&backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    assert_eq!(
        resumed(&saved.open_log_records().await.unwrap()),
        0,
        "the paused run must not write Resumed during the stop"
    );
    assert_eq!(
        fixture.executor.requests.lock().unwrap().len(),
        1,
        "no provider call during the stop"
    );

    drop(held);
    broca_test_support::wait_for(
        "the spending run finishes after the hold",
        tests::idle(&commands),
        || "the queued writer request did not go on".into(),
    )
    .await;
    drop(commands);
    let session = task.await.unwrap();
    assert_eq!(resumed(&session.open_log_records().await.unwrap()), 1);
    assert_eq!(fixture.executor.requests.lock().unwrap().len(), 2);
    assert_eq!(
        budget.requests.lock().unwrap().len(),
        3,
        "the verdict wasn't asked for again"
    );
}
