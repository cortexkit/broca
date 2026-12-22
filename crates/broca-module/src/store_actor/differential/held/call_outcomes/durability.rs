//! A call's end is told and served only once it is stored for good, and an end whose write
//! failed never happened.

use super::one_barrier::{step_count, Direct};
use super::*;
use crate::store_reads::StoreReadOutcome;
use broca_session_store::session::SessionError;

/// A run whose fast call answered 20 ms past `T` while its slow call runs on, with its
/// subscriber, who was told that one end.
async fn one_call_answered() -> (Direct, Live, Shown) {
    let mut run = Direct::run(
        Script::new(
            &[
                ("slow", Answer::Text("done slowly")),
                ("fast", Answer::Text("quick")),
            ],
            &["slow", "fast"],
        ),
        &[("slow", "read"), ("fast", "read")],
        step_count(9),
        None,
    )
    .await;
    let mut live = run.live();
    run.script().all_sent(&["slow", "fast"]).await;
    run.script().at(20);
    run.script().let_answer("fast");
    live.ends(1).await;
    let shown = run.shown().await;
    assert_eq!(
        shown.calls,
        [running("slow"), ended("fast", 20, "ok", 5, None)],
        "a read made once the end was told has it"
    );
    live.told(&shown.calls[1..], &shown);
    (run, live, shown)
}

/// Before anyone is told of an end, its answer and its end have both reached storage, in one
/// write, so a power cut at that moment loses neither.
#[tokio::test]
async fn an_end_is_stored_before_it_is_told() {
    let (run, mut live, shown) = one_call_answered().await;
    let landed = std::mem::take(&mut *run.landed.lock().unwrap());
    let [(ended_calls, left)] = landed.as_slice() else {
        panic!("one write ended one call, not {}", landed.len());
    };
    assert_eq!(ended_calls, &["fast"]);
    assert_eq!(run.stored_in(left).await, (shown, 21));
    let write = run.writes.lock().unwrap().last().cloned().unwrap();
    assert!(write.durable);
    assert!(write.records.contains(&"ToolReply"), "{write:?}");
    assert!(write.records.contains(&"ToolOutcome"), "{write:?}");

    run.script().at(40);
    run.script().let_answer("slow");
    live.run_end().await;
    let landed = std::mem::take(&mut *run.landed.lock().unwrap());
    let [(ended_calls, left)] = landed.as_slice() else {
        panic!("one write ended the other call, not {}", landed.len());
    };
    assert_eq!(ended_calls, &["slow"]);
    let (left, updated) = run.stored_in(left).await;
    assert_eq!(
        left.calls,
        [
            ended("slow", 40, "ok", 11, None),
            ended("fast", 20, "ok", 5, None)
        ]
    );
    assert_eq!(updated, 41);
    live.told(&[left.calls[1].clone(), left.calls[0].clone()], &left);
}

/// The write of a call's answer fails once. Nobody hears of the end, the session's memory, which
/// already had it, serves nobody and takes no more writes, and storage still shows the call
/// running beside its answered sibling. The session is opened again; that closes the call as
/// interrupted, which is an end of its own, told once.
#[tokio::test]
async fn an_end_whose_write_failed_is_never_told_or_served() {
    let (mut run, mut live, before) = one_call_answered().await;
    assert_eq!(run.stored_in(run.backend).await, (before.clone(), 21));
    let resume_from = live.last();
    let writes = run.writes.lock().unwrap().len();

    run.backend.fail_once(0);
    run.script().at(40);
    run.script().let_answer("slow");
    super::super::super::super::tests::idle(&run.commands).await;
    assert!(
        matches!(
            run.page().await,
            StoreReadOutcome::Refused(crate::serve::ServeError::Open(message, _))
                if message.starts_with("session_needs_recovery:")
        ),
        "the open session's memory has an end its storage doesn't"
    );
    assert_eq!(
        run.writes.lock().unwrap().len(),
        writes,
        "storage works again, and still nothing was written after the failure"
    );
    assert_eq!(run.stored_in(run.backend).await, (before.clone(), 21));
    live.settled().await;
    live.told(&before.calls[1..], &before);

    // The actor stops, and hands back the session it held.
    run.commands = Direct::nobody(run.backend);
    let mut session = (&mut run.served).await.unwrap();
    assert!(session.poisoned());
    assert!(matches!(
        session
            .append(
                &[Record::CancelRequest(
                    broca_session_store::record::CancelRequest {
                        run_id: "r1".into(),
                        at: broca_session_store::record::CancelPoint::Now,
                    }
                )],
                true,
            )
            .await,
        Err(SessionError::Poisoned)
    ));
    drop(session);
    assert_eq!(run.stored_in(run.backend).await, (before.clone(), 21));

    run.script().at(90);
    run.open_again(resume_from).await;
    let mut live = run.live();
    live.ends(1).await;
    super::super::super::super::tests::idle(&run.commands).await;
    live.settled().await;
    let after = run.shown().await;
    let slow = ended("slow", 90, "interrupted", 150, Some("interrupted"));
    assert_eq!(after.calls, [slow.clone(), before.calls[1].clone()]);
    assert_eq!(after.keys, before.keys);
    live.told(&[slow], &after);
}
