use super::*;
use crate::actor::LineageCmd;
use crate::harness_move::{AbortRequest, MoveAnswer, MoveCaller, MoveRequest};
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::record::{HarnessFrozen, HarnessThawed, Record};
use cortexkit_role_llm_runner::sealed::{FreezeAnswer, FreezeRequest};

mod live;
mod parked;
mod saved;

pub(super) fn freeze() -> Record {
    Record::HarnessFrozen(HarnessFrozen {
        move_id: "move-one".into(),
        request_key: "freeze-one".into(),
    })
}

pub(super) fn thaw() -> Record {
    Record::HarnessThawed(HarnessThawed {
        move_id: "move-one".into(),
        request_key: "abort-one".into(),
    })
}

/// Freezes the chat as its coordinator does, with the names [`freeze`] uses.
pub(super) async fn freeze_live(actor: &crate::registry::ActorHandle) -> FreezeAnswer {
    freeze_for(actor, "one").await
}

/// Freezes the chat for the move `name`.
async fn freeze_for(actor: &crate::registry::ActorHandle, name: &str) -> FreezeAnswer {
    let request = FreezeRequest::new(format!("move-{name}"), format!("freeze-{name}"));
    match move_request(actor, owner(), MoveRequest::Freeze(request)).await {
        MoveAnswer::Freeze(answer) => answer,
        _ => panic!("a freeze is answered as one"),
    }
}

/// Lifts the freeze of [`freeze_live`] as the coordinator does.
pub(in crate::store_actor::differential::held) async fn thaw_parked(
    side: &Side,
    actor: &crate::registry::ActorHandle,
) {
    abort(side, actor, "one").await;
}

/// Lifts the freeze of the move `name`.
async fn abort(side: &Side, actor: &crate::registry::ActorHandle, name: &str) {
    let request = AbortRequest {
        move_id: format!("move-{name}"),
        request_key: format!("abort-{name}"),
    };
    // Some of the comparisons' chats were started by another module than the usual one.
    let runtime = side.registry.store_runtime().unwrap();
    let view = runtime.current_view(&side.key).await.unwrap().unwrap();
    let owner = view.operations.owner.first_principal.clone().unwrap();
    let owner: broca_protocol::BindPrincipal = serde_json::from_value(owner).unwrap();
    let abort = MoveRequest::Abort(request);
    // A slow test may have let the idle chat close since it took `actor`. Open it again then, as
    // serving the request does.
    let answer = match try_move_request(actor, owner.clone(), abort.clone()).await {
        Some(answer) => answer,
        None => {
            let reopened = side.registry.actor_for(&side.key).await.unwrap();
            move_request(&reopened, owner, abort).await
        }
    };
    assert_eq!(answer, MoveAnswer::Aborted);
    assert_eq!(side.registry.slot_state(&side.key), Some("open"));
}

async fn move_request(
    actor: &crate::registry::ActorHandle,
    principal: broca_protocol::BindPrincipal,
    request: MoveRequest,
) -> MoveAnswer {
    try_move_request(actor, principal, request)
        .await
        .expect("the actor is open")
}

/// The answer to `request`, or `None` when the actor has closed.
async fn try_move_request(
    actor: &crate::registry::ActorHandle,
    principal: broca_protocol::BindPrincipal,
    request: MoveRequest,
) -> Option<MoveAnswer> {
    let (reply, result) = tokio::sync::oneshot::channel();
    let caller = MoveCaller {
        principal: Some(principal),
        scope: broca_protocol::SendScope::Unstamped,
    };
    let command = LineageCmd::HarnessMove {
        caller,
        request: Box::new(request),
        reply,
    };
    actor.send(command).await.ok()?;
    result.await.ok()?.map(Result::unwrap)
}

/// Append at the crash boundary, before the replacement actor takes the writer lease.
pub(super) async fn seed(side: &Side, records: &[Record]) {
    let mut session = load_at_crash(side).await;
    Writer::append(&mut session, records, true).await.unwrap();
    session.close().await.unwrap();
}

pub(super) async fn load_at_crash(side: &Side) -> Session<LocalBackend> {
    assert!(side.registry.slot_state(&side.key).is_none());
    let runtime = side.registry.store_runtime().unwrap();
    let class = runtime.class_of(&side.key).unwrap().unwrap();
    Session::load(
        runtime.backend(class),
        SessionAddr(broca_core::session_addr(&side.key)),
        &crate::store_open::triple(&side.key),
        runtime.deployment(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn harness_freeze_held_batch_without_a_pause_record_parks_twice() {
    let source = Side::new(
        true,
        Cipher::None,
        vec![crate::store_actor::tests::read_step("m1")],
    )
    .await;
    source.send().await;
    source.idle().await;
    assert!(source.registry.stop_and_seal().await);
    let runtime = source.registry.store_runtime().unwrap();
    let class = runtime.class_of(&source.key).unwrap().unwrap();
    let view = runtime.current_view(&source.key).await.unwrap().unwrap();
    let records = view.records_from(0).await.unwrap();
    let mut prefix = Vec::new();
    for (_, record) in records {
        if matches!(record, Record::WriterOpened(_)) {
            continue;
        }
        let held = matches!(record, Record::ToolHeld(_));
        prefix.push(record);
        if held {
            break;
        }
    }
    assert!(matches!(prefix.last(), Some(Record::ToolHeld(_))));
    assert!(!prefix
        .iter()
        .any(|record| matches!(record, Record::Pause(_))));
    let mut side = source.restarted().await;
    side.key.session = "cut-before-pause".into();
    let runtime = side.registry.store_runtime().unwrap();
    let mut session = Session::create(
        LocalBackend::for_state_root(class.store_root(&side.dir), &side.dir),
        SessionAddr(broca_core::session_addr(&side.key)),
        crate::store_open::triple(&side.key),
        runtime.deployment(),
        false,
    )
    .await
    .unwrap();
    prefix.push(freeze());
    session.append(&prefix, true).await.unwrap();
    assert!(session.operations.run.as_ref().unwrap().paused.is_none());
    session.close().await.unwrap();
    for pass in 0..2 {
        side.registry.enable_restart_resumes();
        let sweep = side.registry.recover_store_crash_orphans().await.unwrap();
        assert!(sweep.failed.is_empty(), "{sweep:?}");
        side.idle().await;
        let status = side.status().await;
        assert_eq!(
            status["held_calls"].as_array().unwrap().len(),
            1,
            "reopen {pass}: {status}"
        );
        let runtime = side.registry.store_runtime().unwrap();
        let view = runtime.current_view(&side.key).await.unwrap().unwrap();
        let run = view.operations.run.as_ref().unwrap();
        assert!(run.finished.is_none());
        assert_eq!(run.paused, Some(broca_protocol::PauseReason::ToolHeld));
        let ledger = view.records_from(0).await.unwrap();
        assert_eq!(
            ledger
                .iter()
                .filter(|(_, record)| matches!(record,
                    Record::Pause(pause) if pause.reason == broca_protocol::PauseReason::ToolHeld
                ))
                .count(),
            1,
            "boot repairs the missing held pause once"
        );
        assert!(!ledger
            .iter()
            .any(|(_, record)| matches!(record, Record::Resumed(_) | Record::RunEnd(_))));
        assert!(side.executor.provider.inner.calls().is_empty());
        assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 1);
        assert!(side.registry.stop_and_seal().await);
        if pass == 0 {
            side = side.restarted().await;
        }
    }
}

#[tokio::test]
async fn harness_freeze_held_interrupt_needs_a_recorded_cancel_to_end_the_pause() {
    use broca_session_store::record::{CancelPoint, CancelRequest};
    let source = Side::new(
        true,
        Cipher::None,
        vec![crate::store_actor::tests::read_step("m1")],
    )
    .await;
    source.send().await;
    source.idle().await;
    let frozen = source.restarted().await;
    frozen.seed_queued_interrupt().await;
    seed(&frozen, &[freeze()]).await;
    frozen.idle().await;
    assert_eq!(
        frozen.status().await["held_calls"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(frozen.pending().await, ["sub-i1"]);
    assert_eq!(frozen.status().await["state"], "active");
    assert!(frozen.executor.provider.inner.calls().is_empty());
    assert!(frozen.registry.stop_and_seal().await);

    // At a held handoff, the interrupt can have written its cancel with the queued send.
    let cancelled = frozen.restarted().await;
    seed(
        &cancelled,
        &[Record::CancelRequest(CancelRequest {
            run_id: "r1".into(),
            at: CancelPoint::Now,
            reason: None,
        })],
    )
    .await;
    cancelled.idle().await;
    assert_eq!(cancelled.status().await["state"], "cancelled");
    assert!(cancelled.pending().await.is_empty());
    let runtime = cancelled.registry.store_runtime().unwrap();
    let view = runtime.current_view(&cancelled.key).await.unwrap().unwrap();
    let records = view.records_from(0).await.unwrap();
    let ends = records.iter().filter(|(_, record)| matches!(record,
        Record::RunEnd(end) if end.run_id == "r1" && end.reason == broca_protocol::RunFinishReason::Cancelled
    )).count();
    assert_eq!(ends, 1, "the interrupted run ended durably");
    let drained: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::RunStart(start) if start.submission_id.as_deref() == Some("sub-i1") => {
                Some(&start.run_id)
            }
            _ => None,
        })
        .collect();
    let [replacement] = drained.as_slice() else {
        panic!("the queued interrupt must start once: {drained:?}");
    };
    assert!(records.iter().any(|(_, record)| matches!(record,
        Record::RunEnd(end) if &end.run_id == *replacement && end.reason == broca_protocol::RunFinishReason::Completed
    )));
    assert_eq!(
        cancelled.executor.provider.inner.calls().len(),
        1,
        "only the interrupt's new run"
    );
    assert_eq!(
        cancelled.executor.tools.0.load(Ordering::SeqCst),
        1,
        "the held call was never dispatched again"
    );
    assert!(cancelled.registry.stop_and_seal().await);
    assert!(source.registry.stop_and_seal().await);
}

/// A late result in a call's slot wakes the run parked on that call. When a person had to approve
/// the call, a freeze refuses the wake, so the provider keeps the result until it can be saved, and
/// nothing is written.
#[tokio::test]
async fn harness_freeze_refuses_a_wake_for_a_call_held_for_a_person() {
    let source = Side::for_person(vec![crate::store_actor::tests::read_step("m1")]).await;
    source.send().await;
    source.idle().await;
    let call_key = source.status().await["held_calls"][0]["call_key"]
        .as_str()
        .unwrap()
        .to_owned();
    for frozen in [false, true] {
        let side = source.restarted().await;
        if frozen {
            seed(&side, &[freeze()]).await;
        }
        side.registry.actor_for(&side.key).await.unwrap();
        side.idle().await;
        let story = || async {
            let runtime = side.registry.store_runtime().unwrap();
            let view = runtime.current_view(&side.key).await.unwrap().unwrap();
            let records = view.records_from(0).await.unwrap();
            // An idle chat closes after a moment, and the next question opens it again. That
            // leaves a record of its own, which says nothing about the wake.
            let written = records
                .iter()
                .filter(|(_, record)| !matches!(record, Record::WriterOpened(_)));
            written.map(|(_, record)| record.kind()).collect::<Vec<_>>()
        };
        let before = story().await;
        let call = ToolCallId("c1".into());
        let _delivered = side.executor.slots.deposit(
            &side.key,
            &call,
            &call_key,
            ToolResult {
                tool_call_id: call.clone(),
                output: ToolOutput::Text {
                    text: "the late answer".into(),
                },
                cut: None,
                provider_error_code: None,
                refused: false,
                is_error: false,
            },
        );
        let woken = side.registry.resume_held_run(&side.key).await;
        if frozen {
            let refused = woken.unwrap_err();
            assert!(refused.starts_with("session_moving: "), "{refused}");
            side.idle().await;
            assert_eq!(story().await, before);
            assert!(side.executor.provider.inner.calls().is_empty());
        } else {
            woken.unwrap();
            broca_test_support::wait_until("the woken run ends", || async {
                let status = side.status().await;
                match status["state"].as_str() {
                    Some("completed") => Ok(()),
                    _ => Err(status.to_string()),
                }
            })
            .await;
            assert_eq!(side.executor.provider.inner.calls().len(), 1);
        }
        assert!(side.registry.stop_and_seal().await);
    }
    assert!(source.registry.stop_and_seal().await);
}
