//! A run that routing admitted under a second id: its spending hold is placed under that id, so
//! that is what the run asks the spending service for it by, in any process.

use super::*;

const SECOND: &str = "example-run:0123456789abcdef";

fn held() -> BudgetReply {
    BudgetReply::answer(Verdict::allow_with_hold("example-hold", RESET + 600_000))
}

fn asked(fixture: &Fixture) -> Vec<String> {
    let requests = fixture.executor.budget.requests.lock().unwrap();
    requests.iter().map(|ask| ask.request_id.clone()).collect()
}

fn assert_released(fixture: &Fixture) {
    assert_eq!(
        *fixture.executor.budget.released.lock().unwrap(),
        [(RUN.into(), "example-hold".into())]
    );
}

/// The run pauses at its first step with its hold open, and its process ends. The next one finds
/// the hold again to go on with the run, but does not ask about it if the spending pause ends.
#[tokio::test]
async fn a_restarted_process_finds_the_hold_by_the_second_admission() {
    let refused = || BudgetReply::answer(Verdict::Refuse { limit: limit(20) });
    let paused = |name| async move {
        let replies = vec![held(), refused()];
        let mut fixture = Fixture::admitted_under(SECOND, name, Lane::Api, replies).await;
        fixture.start().await;
        assert_eq!(
            asked(&fixture),
            [SECOND.to_owned(), format!("{RUN}:step-1")]
        );
        fixture.executor.budget.requests.lock().unwrap().clear();
        fixture.reopen().await
    };

    let mut goes_on = paused("second-admission-wakes").await;
    let replies = [held(), held()];
    *goes_on.executor.budget.replies.lock().unwrap() = replies.into();
    goes_on.tick(START).await;
    assert_eq!(goes_on.count_sends(), 1);
    assert_eq!(
        asked(&goes_on),
        [SECOND.to_owned(), format!("{RUN}:step-1")]
    );
    assert_released(&goes_on);

    let mut stopped = paused("second-admission-stopped").await;
    let lookups = &stopped.executor.budget.release_lookups;
    lookups.lock().unwrap().push_back(held());
    stopped.actor.end_paused().await;
    stopped.actor.run_current_to_end().await;
    assert_eq!(stopped.count_sends(), 0);
    assert!(asked(&stopped).is_empty());
    assert_eq!(lookups.lock().unwrap().len(), 1);
    assert!(stopped.executor.budget.released.lock().unwrap().is_empty());
}

/// The actor ends a run whose restart came too late by itself, without the run loop.
#[tokio::test]
async fn a_run_ended_without_the_loop_gives_its_hold_back_by_the_second_admission() {
    let replies = vec![held(), held()];
    let mut fixture =
        Fixture::admitted_under(SECOND, "second-admission-lapsed", Lane::Api, replies).await;
    fixture.start().await;
    let budget = fixture.executor.budget.clone();
    budget.requests.lock().unwrap().clear();
    budget.released.lock().unwrap().clear();
    budget.release_lookups.lock().unwrap().push_back(held());
    let lapsed = Record::Pause(Pause {
        run_id: RUN.into(),
        reason: broca_protocol::PauseReason::Restart,
        ts_ms: Some(START - 15 * 24 * 60 * 60 * 1000),
        error: None,
        account_limit: None,
        spend_limit: None,
        unsettled: None,
        routing_admission: None,
    });
    let started = |record: &Record| matches!(record, Record::StepStart(_));
    audit::cut_at(&mut fixture, started, vec![lapsed]).await;
    let fixture = fixture.reopen().await;
    assert!(fixture.actor.run.is_none());
    assert_eq!(asked(&fixture), [SECOND]);
    assert_released(&fixture);
}

/// A move between two paid keys, where the first key's spending service places no hold because no
/// limit applies on it, and routing places the hold at the move under the id the run started with.
/// Broca asks nothing more for the moved step, and gives that one hold back by the second admission
/// id, whether it looks the hold up in this process or after a restart.
#[tokio::test]
async fn a_move_between_paid_keys_keeps_the_hold_lookup_under_the_second_admission() {
    for restarted in [false, true] {
        let name = format!("second-admission-moves-{restarted}");
        let unlimited = || BudgetReply::answer(Verdict::allow());
        let mut fixture =
            Fixture::admitted_under(SECOND, &name, Lane::Continuation, vec![unlimited()]).await;
        let budget = fixture.executor.budget.clone();
        fixture.start().await;
        assert_eq!(fixture.count_sends(), 1);
        assert_eq!(asked(&fixture), [SECOND.to_owned()]);
        {
            let requests = budget.requests.lock().unwrap();
            assert_eq!(
                requests[0].credential_id.as_deref(),
                Some("credential-first-sign-in")
            );
            assert_eq!(requests[0].est_cost_nanos, 0);
            assert_eq!(requests[0].hold_id, None);
        }
        budget.release_lookups.lock().unwrap().push_back(held());
        if restarted {
            fixture = fixture.reopen().await;
            fixture.tick(START).await;
        } else {
            fixture.tick(START + 60_000).await;
        }
        assert_eq!(fixture.count_sends(), 2);
        assert_eq!(asked(&fixture), [SECOND.to_owned(), SECOND.to_owned()]);
        assert_released(&fixture);
    }
}
