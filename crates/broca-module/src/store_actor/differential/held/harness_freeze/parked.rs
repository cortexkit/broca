//! Crash cuts of a run with a held call. A frozen chat takes each run whose call was answered to its
//! end, as it would without the freeze, and is idle then. A run whose call waits for a person stays.

use super::super::release;
use super::*;
use broca_protocol::RunFinishReason;

async fn ledger(side: &Side) -> Vec<Record> {
    let runtime = side.registry.store_runtime().unwrap();
    let view = runtime.current_view(&side.key).await.unwrap().unwrap();
    let records = view.records_from(0).await.unwrap();
    records
        .into_iter()
        .map(|(_, record)| record)
        .filter(|record| !matches!(record, Record::WriterOpened(_)))
        .collect()
}

/// Waits for the run's one end and says why it ended.
async fn finished(side: &Side) -> RunFinishReason {
    let ends = || async {
        ledger(side)
            .await
            .iter()
            .filter_map(|record| match record {
                Record::RunEnd(end) => Some(end.reason),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    broca_test_support::wait_until("the run ends", || async {
        match ends().await.is_empty() {
            true => Err("no end yet".to_owned()),
            false => Ok(()),
        }
    })
    .await;
    side.idle().await;
    let ends = ends().await;
    assert_eq!(ends.len(), 1, "{ends:?}");
    ends[0]
}

/// A chat whose held call was answered and whose run then finished, and its ledger.
async fn answered() -> (Side, Vec<Record>) {
    let source = Side::new(
        true,
        Cipher::None,
        vec![crate::store_actor::tests::read_step("m1")],
    )
    .await;
    source.send().await;
    source.idle().await;
    let side = source.restarted().await;
    let call = ToolCallId("c1".into());
    let _delivered = side.executor.slots.deposit(
        &side.key,
        &call,
        &release::held_key(&source, "c1"),
        ToolResult {
            tool_call_id: call.clone(),
            output: ToolOutput::Text {
                text: "the answer".into(),
            },
            cut: None,
            provider_error_code: None,
            refused: false,
            is_error: false,
        },
    );
    side.registry.resume_held_run(&side.key).await.unwrap();
    assert_eq!(finished(&side).await, RunFinishReason::Completed);
    assert!(source.registry.stop_and_seal().await);
    let records = ledger(&side).await;
    (side, records)
}

/// A chat of its own that holds `records`, as a crash after the last of them left it.
async fn cut(from: &Side, name: &str, records: &[Record]) -> Side {
    let runtime = from.registry.store_runtime().unwrap();
    let class = runtime.class_of(&from.key).unwrap().unwrap();
    let mut side = from.restarted().await;
    side.key.session = name.into();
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
    session.append(records, true).await.unwrap();
    session.close().await.unwrap();
    side
}

async fn open(side: &Side) {
    side.registry.enable_restart_resumes();
    side.registry.actor_for(&side.key).await.unwrap();
    side.idle().await;
}

/// Asks for the freeze's answer again, as the coordinator does, until the chat is idle.
async fn until_idle(side: &Side) {
    broca_test_support::wait_until("the frozen chat is idle", || async {
        let actor = side.registry.actor_for(&side.key).await.unwrap();
        let answer = freeze_live(&actor).await;
        assert_eq!(answer.paused, None);
        match answer.idle {
            true => Ok(()),
            false => Err(format!("{answer:?}")),
        }
    })
    .await;
}

/// The last held call was answered while its run still waited for it, and the process ended before
/// the batch did, so no pause was written. The next open of the frozen chat finishes the run.
#[tokio::test]
async fn harness_freeze_finishes_a_batch_whose_calls_all_ended() {
    let (source, whole) = answered().await;
    let held = whole
        .iter()
        .position(|record| matches!(record, Record::ToolHeld(_)))
        .unwrap();
    let mut records = whole[..=held].to_vec();
    records.extend(
        whole[held..]
            .iter()
            .filter(|record| matches!(record, Record::ToolReply(_) | Record::ToolOutcome(_)))
            .cloned(),
    );
    records.push(freeze());
    let mut side = cut(&source, "all-ended", &records).await;
    open(&side).await;
    assert_eq!(finished(&side).await, RunFinishReason::Completed);
    assert_eq!(side.executor.provider.inner.calls().len(), 1);
    until_idle(&side).await;
    let ended = ledger(&side).await;
    assert!(side.registry.stop_and_seal().await);

    side = side.restarted().await;
    open(&side).await;
    until_idle(&side).await;
    assert_eq!(ledger(&side).await, ended);
    assert!(side.executor.provider.inner.calls().is_empty());
    assert!(side.registry.stop_and_seal().await);
    assert!(source.registry.stop_and_seal().await);
}

/// The answered batch ended, and the process stopped before the next step. The run's held pause
/// still stands then, because only a step clears it. An open closes such a run as cut off, with or
/// without a freeze.
#[tokio::test]
async fn harness_freeze_ends_a_resumed_run_cut_before_its_next_step_as_without_it() {
    let (source, whole) = answered().await;
    let end = whole
        .iter()
        .position(|record| matches!(record, Record::BatchEnd(_)))
        .unwrap();
    let mut ends = Vec::new();
    for frozen in [false, true] {
        let side = cut(&source, "before-the-step", &whole[..=end]).await;
        if frozen {
            seed(&side, &[freeze()]).await;
        }
        open(&side).await;
        let reason = finished(&side).await;
        ends.push((reason, side.executor.provider.inner.calls().len()));
        if frozen {
            until_idle(&side).await;
        }
        assert!(side.registry.stop_and_seal().await);
    }
    assert_eq!(ends[0], ends[1]);
    assert!(source.registry.stop_and_seal().await);
}

/// A run stopped by a restart was taken up again and sent the two calls of its answer. One waits for
/// a person's approval, and the process ended before the other one answered. The restart's pause
/// still stands then, because only a step clears it. Neither the next open nor the command that
/// takes up runs stopped by a restart moves the run while the chat is frozen, and every read says
/// that it is paused. After the abort it ends as it does without a freeze, and no call is sent again.
#[tokio::test]
async fn harness_freeze_keeps_a_run_cut_by_a_restart_while_a_call_waits_for_a_person() {
    use broca_session_store::record::{Pause, Resumed};
    let source = Side::new(true, Cipher::None, vec![release::two_reads("m1")]).await;
    *source.executor.tools.6.lock().unwrap() = vec!["c1"];
    source.send().await;
    source.idle().await;
    let mut records = ledger(&source).await;
    let sent = source.executor.tools.0.load(Ordering::SeqCst);
    assert_eq!(sent, 2);
    records.retain(|record| match record {
        Record::ToolHeld(held) => held.tool_call_id.0 == "c1",
        Record::Pause(_) => false,
        _ => true,
    });
    let batch = records
        .iter()
        .position(|record| matches!(record, Record::BatchStart(_)))
        .unwrap();
    // The new chat's log starts with a record of its own, so `records[0]` gets sequence 2.
    let pause_seq = batch as u64 + 2;
    records.splice(
        batch..batch,
        [
            Record::Pause(Pause {
                run_id: "r1".into(),
                reason: broca_protocol::PauseReason::Restart,
                ts_ms: broca_core::clock::epoch_millis(),
                error: None,
                account_limit: None,
                spend_limit: None,
                unsettled: None,
                routing_admission: None,
            }),
            Record::Resumed(Resumed {
                run_id: "r1".into(),
                resumed_from_seq: pause_seq,
                messages: 0,
                model_steps: 0,
                tool_results: 0,
                redone: vec![],
                indeterminate: vec![],
                terminal_batch: None,
            }),
        ],
    );

    let control = cut(&source, "cut-unfrozen", &records).await;
    open(&control).await;
    let ended = finished(&control).await;
    assert!(control.registry.stop_and_seal().await);

    records.push(freeze());
    let side = cut(&source, "cut-frozen", &records).await;
    let assert_kept = || async {
        let status = side.status().await;
        assert_eq!(
            (&status["state"], &status["reason"]),
            (&json!("paused"), &json!("restart")),
            "{status}"
        );
        assert_eq!(ledger(&side).await.len(), records.len());
    };
    assert_kept().await;
    open(&side).await;
    assert_kept().await;
    super::super::resume_command(&side).await;
    side.idle().await;
    assert_kept().await;
    let actor = side.registry.actor_for(&side.key).await.unwrap();
    let answer = freeze_live(&actor).await;
    assert_eq!(
        (answer.idle, answer.paused.as_deref()),
        (false, Some("tool_held"))
    );

    thaw_parked(&side, &actor).await;
    assert_eq!(finished(&side).await, ended);
    assert!(side.executor.provider.inner.calls().is_empty());
    assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), sent);
    assert!(side.registry.stop_and_seal().await);
    assert!(source.registry.stop_and_seal().await);
}
