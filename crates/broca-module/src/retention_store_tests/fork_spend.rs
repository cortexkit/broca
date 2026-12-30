//! A fork whose question's spend can never reach the usage export: its base no longer reads, so no
//! spend fact can be built.

use super::*;
use broca_session_store::record::{Fork, ForkEvent};

const RETAIN_MS: u64 = 3_600_000;
const WEEK_MS: u64 = 7 * 24 * 60 * 60 * 1000;

fn fact(event: ForkEvent, at_ms: u64) -> Fork {
    Fork {
        fork_id: "fork-0123456789abcdef0123456789abcdef".into(),
        event,
        at_ms,
        ask_id: (event != ForkEvent::Prepared).then(|| "one".into()),
        attempt: (event != ForkEvent::Prepared).then_some(1),
        question: None,
        answer: None,
        finish: None,
        usage: None,
        principal: None,
        base: None,
        admission_id: None,
        idle_ms: None,
        retain_ms: None,
        detail: None,
        effort: None,
        effort_applied: None,
    }
}

#[tokio::test]
async fn a_fork_whose_spend_can_never_be_written_goes_a_week_late() {
    let rig = Rig::new("fork-spend", Duration::from_secs(600)).await;
    let head = rig.key("head");
    let key = crate::fork_answer::fork_session(&head, "fork-0123456789abcdef0123456789abcdef");
    let now_ms = crate::actor::epoch_ms();
    let records = [
        Fork {
            principal: Some("asker".into()),
            base: Some(serde_json::json!({})),
            idle_ms: Some(0),
            retain_ms: Some(RETAIN_MS),
            ..fact(ForkEvent::Prepared, now_ms)
        },
        Fork {
            question: Some("what changed?".into()),
            ..fact(ForkEvent::AskStarted, now_ms)
        },
        Fork {
            usage: Some(serde_json::json!({"input_tokens": 9})),
            detail: Some(serde_json::json!({
                "spend": {"usage": {"input_tokens": 9}, "service_tier_used": null,
                    "finish_reason": null},
            })),
            ..fact(ForkEvent::AskUsage, now_ms)
        },
    ]
    .map(Record::Fork);
    rig.seed(&key, &records, false).await;

    // Closing the cut question, which the first pass does, is the fork's newest record. That pass
    // keeps the fork however late it runs, because nothing has tried to write its spend yet.
    let due_ms = crate::actor::epoch_ms() + RETAIN_MS + 600_000;
    let late_ms = due_ms + WEEK_MS;
    for (at_ms, deleted) in [(late_ms, 0), (due_ms, 0), (late_ms, 1)] {
        assert_eq!(rig.registry.sweep_once(at_ms).await.unwrap(), deleted);
        let view = rig.runtime.current_view(&key).await.unwrap();
        assert_eq!(view.is_some(), deleted == 0);
        if let Some(view) = view {
            let records = view.records_from(0).await.unwrap();
            let state =
                crate::fork_state::ForkState::fold(records.iter().map(|(_, record)| record))
                    .unwrap()
                    .unwrap();
            assert!(state.in_flight.is_none(), "the cut question was closed");
            assert!(state.spend_owed());
        }
    }
}
