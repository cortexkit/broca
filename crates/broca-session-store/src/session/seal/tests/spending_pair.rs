use super::*;
use crate::record::{Pause, Resumed};

fn question() -> Record {
    Record::Pause(Pause {
        run_id: "a".into(),
        reason: broca_protocol::PauseReason::SpendLimit,
        ts_ms: Some(50),
        error: None,
        account_limit: None,
        unsettled: None,
        routing_admission: None,
        spend_limit: Some(
            serde_json::from_value(serde_json::json!({
                "detail": {
                    "limit": {"scope": "project", "id": "test-project", "period": "day",
                        "limit_nanos": 20, "spent_nanos": 19, "resets_at_ms": 80},
                    "card_id": "test-card"
                },
                "request_id": "test-continuation",
                "question": {"kind": "routing_continuation", "wall_attempt_seq": 12}
            }))
            .unwrap(),
        ),
    })
}

async fn observe(backend: MemoryBackend, cipher: Cipher, synthetic: bool) -> Vec<(u64, Record)> {
    let key = deployment(cipher);
    let mut session = Session::load(&backend, addr(), &triple(), &key)
        .await
        .unwrap();
    let pause = session.append(&[question()], true).await.unwrap();
    let resumed = Record::Resumed(Resumed {
        run_id: "a".into(),
        resumed_from_seq: pause,
        messages: 0,
        model_steps: 0,
        tool_results: 0,
        redone: Vec::new(),
        indeterminate: Vec::new(),
        terminal_batch: None,
    });
    let Record::RunEnd(mut terminal) = end("a") else {
        unreachable!()
    };
    terminal.reason = RunFinishReason::Interrupted;
    terminal.interrupt_reason = Some("runner_crash".into());
    let terminal = Record::RunEnd(terminal);
    if synthetic {
        session.append(&[resumed, terminal], true).await.unwrap();
    } else {
        session.append(&[resumed], true).await.unwrap();
        session.append(&[terminal], true).await.unwrap();
    }
    let last = pause + 2;
    let log = session.place().open_log().await.unwrap();
    let original = log
        .batches
        .iter()
        .find(|r| log.records[r.end - 1].0 == last)
        .unwrap();
    assert_eq!(original.len(), if synthetic { 2 } else { 1 });
    let expected = session.records_between(pause, last).await.unwrap();
    assert_eq!(expected.len(), 3);
    session.seal(None, 1_000).await.unwrap();
    let current = session.place().open_log().await.unwrap();
    assert!(current
        .records
        .iter()
        .all(|(seq, _)| *seq < pause || *seq > last));
    drop(session);
    let reopened = Session::view(backend.power_loss(), addr(), &triple(), &key)
        .await
        .unwrap();
    let sealed = reopened.records_between(pause, last).await.unwrap();
    assert_eq!(sealed, expected);
    sealed
}

#[test]
fn spending_pair_same_rows_different_batch_boundaries() {
    block_on(async {
        for cipher in Cipher::ALL {
            let backend = MemoryBackend::default();
            let mut session =
                Session::create(&backend, addr(), triple(), &deployment(cipher), false)
                    .await
                    .unwrap();
            session.append(&[start("a")], true).await.unwrap();
            drop(session);
            let closing = observe(backend.power_loss(), cipher, true).await;
            let live = observe(backend.power_loss(), cipher, false).await;
            assert_eq!(closing, live);
        }
    });
}
