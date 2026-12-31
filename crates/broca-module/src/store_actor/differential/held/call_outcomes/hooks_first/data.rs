//! The structured data that a tool sends beside its text: a hook that reads it is told of it on
//! every way an answer takes, and nothing of it is kept or shown, whatever the hook answers.

use super::*;

const SENT: &str = "program-only-as-sent";
const CHANGED: &str = "program-only-as-changed";

#[tokio::test]
async fn data_reaches_the_hook_on_every_path_and_the_chat_on_none() {
    let nothing = json!([]);
    let changed = json!([{"op": "replace_structured", "value": {"key": CHANGED}}]);
    let removed = json!([
        {"op": "append", "block": 0, "text": " checked"}, {"op": "replace_structured"}
    ]);
    // No result has a tenth text, so this answer counts as none and the result is withheld.
    let unusable = json!([{"op": "append", "block": 9, "text": "?"}]);
    for ops in [nothing, changed, removed, unusable] {
        let logs = broca_test_support::LogCapture::observe(|_| true);
        let masked = Masked::new(
            &[
                ("answered", Answer::Text("short")),
                ("refused", Answer::Refused("no")),
                ("yielded", Answer::Yielded("not yet")),
                ("held", Answer::Held),
            ],
            &["held"],
        )
        .await;
        let sent = json!({"key": SENT});
        *masked.hook().data.lock().unwrap() = Some(sent.clone());
        *masked.hook().ops.lock().unwrap() = Some(ops.clone());
        *masked.late.lock().unwrap() = ToolOutput::Text {
            text: "late".into(),
        };
        masked.send().await;
        masked.side.idle().await;
        let actor = masked.freeze().await;
        assert!(matches!(
            masked.answers_late("held").await,
            Ok(HeldDeliveryOutcome::Saved)
        ));
        holds_no_data(&masked, "the chat is frozen").await;
        masked.side.registry.enable_restart_resumes();
        thaw_parked(&masked.side, &actor).await;
        masked.completed().await;
        let registration = masked.registration("yielded");
        let call = YieldedCall {
            tool_call_id: ToolCallId("yielded".into()),
            tool_name: "read".into(),
        };
        let noticed = masked
            .delivery
            .notice(
                &registration,
                &call,
                crate::late_results_puller::LateAnswer::Matched(&late_entry(
                    &registration.call_key,
                )),
            )
            .await;
        assert!(matches!(noticed, Ok(NoticeOutcome::Delivered)));
        holds_no_data(&masked, "the run is over").await;

        // The answer, the interim content of the call that was handed back, the late result and
        // the handed-back call's final one. A refusal has no data.
        let told = masked.hook().told.lock().unwrap().clone();
        assert_eq!(told.len(), 5, "{ops}");
        let with_data = told.iter().flatten().collect::<Vec<_>>();
        assert_eq!(with_data, [&sent; 4], "{ops}");
        assert!(masked.side.registry.stop_and_seal().await);
        for event in logs.events() {
            assert!(!format!("{event:?}").contains("program-only"), "{event:?}");
        }
    }
}

async fn holds_no_data(masked: &Masked, when: &str) {
    let all = masked.everything().await;
    for piece in [SENT, CHANGED] {
        assert!(!all.contains(piece), "{when}: found {piece:?}");
    }
}
