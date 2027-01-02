//! What a recorded stop does to a run's end: whether it came before the last answer
//! ([`stop_preceded_last_answer`]), and that it wins over an end that a person's no would give.

use super::*;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::CancelRequest;
use broca_session_store::session::Session;
use broca_session_store::synthetic::{Runs, Shape};

const RUN: &str = "stopped-run";

/// The records of [`RUN`] with its one answer, and `stop` written just before or just after the
/// answer's end, as when the process died before it wrote how the run ended.
async fn answered_with(stop: CancelRequest, before_answer: bool) -> bool {
    let backend = MemoryBackend::default();
    let mut session = Session::create(
        &backend,
        SessionAddr("5e55105e55105e55".into()),
        SessionTriple {
            project_root: "/synthetic".into(),
            harness: "stop-order".into(),
            session: "trial".into(),
        },
        &DeploymentKey::new(1, &[7; 32]),
        false,
    )
    .await
    .unwrap();
    let mut runs = Runs::new(&Shape::production(4), 0);
    let mut batches = runs.start(RUN);
    batches.extend(runs.finish(RUN, 1));
    let mut stop = Some(Record::CancelRequest(stop));
    for mut batch in batches {
        batch.retain(|record| !matches!(record, Record::RunEnd(_)));
        if let Some(ended) = batch
            .iter()
            .position(|record| matches!(record, Record::StepEnd(_)))
        {
            let at = if before_answer { ended } else { ended + 1 };
            batch.insert(at, stop.take().expect("one answer"));
        }
        if !batch.is_empty() {
            session.append(&batch, true).await.unwrap();
        }
    }
    assert!(stop.is_none(), "the run was answered");
    stop_preceded_last_answer(&session, RUN).await
}

fn stop(run_id: &str, at: CancelPoint) -> CancelRequest {
    CancelRequest {
        run_id: run_id.into(),
        at,
        reason: None,
    }
}

/// Only an immediate stop of this very run that came before the answer's end takes the answer's
/// natural end away. A stop that asked for the next step boundary lets the answer finish, and a
/// stop of another run says nothing about this one.
#[tokio::test]
async fn only_an_earlier_immediate_stop_of_the_run_counts() {
    assert!(answered_with(stop(RUN, CancelPoint::Now), true).await);
    assert!(!answered_with(stop(RUN, CancelPoint::Now), false).await);
    assert!(!answered_with(stop(RUN, CancelPoint::StepBoundary), true).await);
    assert!(!answered_with(stop("another-run", CancelPoint::Now), true).await);
}

/// How the run ends when its end for a declined cost is written after `stored`.
async fn declined_after(stored: Option<CancelRequest>) -> (RunFinishReason, bool) {
    use broca_protocol::spend_budget::{
        Period, RefuseReason, Scope, SpendLimit, SpendLimitReached,
    };

    let backend = MemoryBackend::default();
    let mut session = Session::create(
        &backend,
        SessionAddr("5e55105e55105e55".into()),
        SessionTriple {
            project_root: "/synthetic".into(),
            harness: "stop-order".into(),
            session: "trial".into(),
        },
        &DeploymentKey::new(1, &[7; 32]),
        false,
    )
    .await
    .unwrap();
    let mut runs = Runs::new(&Shape::production(4), 0);
    for batch in runs.start(RUN) {
        session.append(&batch, true).await.unwrap();
    }
    if let Some(stop) = stored {
        let stop = Record::CancelRequest(stop);
        session.append(&[stop], true).await.unwrap();
    }
    let mut limit = SpendLimit::new(Scope::Overall, Period::Day, 20, 20, 60_000);
    limit.reason = Some(RefuseReason::Declined);
    let declined = broca_protocol::SpendDeclined::from_answer(&SpendLimitReached::new(limit))
        .expect("a declined cost ends the run");
    let mut end = run_end(&session, RUN, RunFinishReason::Error, 9);
    if let Record::RunEnd(end) = &mut end {
        end.error = Some(declined.error().into());
    }
    append_end(&mut session, RUN, vec![end]).await.unwrap();
    let ended = session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .find_map(|(_, record)| match record {
            Record::RunEnd(end) => Some(end),
            _ => None,
        })
        .expect("the run ended");
    (ended.reason, ended.error.is_some())
}

/// The stop can be stored before the run hears of it. The person then stopped the turn, and it
/// doesn't end as one that a declined cost ended.
#[tokio::test]
async fn a_stored_stop_wins_over_the_end_for_a_declined_cost() {
    use RunFinishReason::{Cancelled, Error};
    assert_eq!(declined_after(None).await, (Error, true));
    for at in [CancelPoint::Now, CancelPoint::StepBoundary] {
        assert_eq!(
            declined_after(Some(stop(RUN, at))).await,
            (Cancelled, false)
        );
    }
}
