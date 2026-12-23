//! Crash cuts of a run whose held call was answered. A frozen chat parks each of them and goes on
//! only after the thaw.

use super::super::release;
use super::*;
use broca_protocol::{PauseReason, RunFinishReason};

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

/// The last held call was answered while its run still waited for it, and the process ended before
/// the batch did, so no pause was written. A frozen chat writes the held pause once. From then on
/// reads need no actor, and the thaw takes the batch to its end.
#[tokio::test]
async fn harness_freeze_parks_a_batch_whose_calls_all_ended() {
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
    let parked = ledger(&side).await;
    let written = &parked[records.len()..];
    assert!(
        matches!(written, [Record::Pause(pause)] if pause.reason == PauseReason::ToolHeld),
        "{written:?}"
    );
    assert!(side.registry.stop_and_seal().await);

    side = side.restarted().await;
    side.status().await;
    assert!(
        side.registry.slot_state(&side.key).is_none(),
        "a parked run is read without its actor"
    );
    open(&side).await;
    assert_eq!(ledger(&side).await, parked);
    assert!(side.executor.provider.inner.calls().is_empty());
    assert!(side.registry.stop_and_seal().await);

    side = side.restarted().await;
    seed(&side, &[thaw()]).await;
    open(&side).await;
    assert_eq!(finished(&side).await, RunFinishReason::Completed);
    assert_eq!(side.executor.provider.inner.calls().len(), 1);
    assert!(side.registry.stop_and_seal().await);
    assert!(source.registry.stop_and_seal().await);
}

/// The answered batch ended, and the process stopped before the next step. The run's held pause
/// still stands then, because only a step clears it. An open normally closes such a run as cut
/// off. Under a freeze it leaves the run as it is, and the thaw brings it to the same end.
#[tokio::test]
async fn harness_freeze_leaves_a_resumed_run_cut_before_its_next_step() {
    let (source, whole) = answered().await;
    let end = whole
        .iter()
        .position(|record| matches!(record, Record::BatchEnd(_)))
        .unwrap();
    let mut ends = Vec::new();
    for frozen in [false, true] {
        let mut side = cut(&source, "before-the-step", &whole[..=end]).await;
        if frozen {
            seed(&side, &[freeze()]).await;
            let before = ledger(&side).await;
            for _ in 0..2 {
                open(&side).await;
                assert_eq!(ledger(&side).await, before);
                assert!(side.executor.provider.inner.calls().is_empty());
                assert!(side.registry.stop_and_seal().await);
                side = side.restarted().await;
            }
            seed(&side, &[thaw()]).await;
        }
        open(&side).await;
        let reason = finished(&side).await;
        ends.push((reason, side.executor.provider.inner.calls().len()));
        assert!(side.registry.stop_and_seal().await);
    }
    assert_eq!(ends[0], ends[1]);
    assert!(source.registry.stop_and_seal().await);
}
