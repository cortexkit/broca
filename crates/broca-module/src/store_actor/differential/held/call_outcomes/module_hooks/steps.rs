//! How a hook call names its step and its plan.

use super::*;

/// The hooks asked, each with the step and the plan its call names.
fn named(asked: Vec<Asked>) -> Vec<(&'static str, Option<String>, String)> {
    asked
        .into_iter()
        .map(|asked| {
            assert_eq!(asked.module, "notes");
            let plan = asked.call.plan_id.clone().expect("every call names a plan");
            (asked.hook(), asked.step().map(str::to_owned), plan)
        })
        .collect()
}

fn of(hook: &'static str, step: &str, plan: &str) -> (&'static str, Option<String>, String) {
    (hook, Some(step.into()), plan.into())
}

/// A provider that keeps something from a call's `pre_tool` for its `post_tool` finds it by the
/// step's name and the call's id. So the name is the same in every hook of the step, also after a
/// restart, for the late result of a held call, for the final result of a call that was handed back
/// and when the chat has another plan by then; and no other run has the same name.
#[tokio::test]
async fn every_hook_of_a_step_names_the_same_step_and_plan() {
    let first = hooked("first", &[reader("notes")], json!([]));
    let chat = Chat::new(
        &[
            ("answered", Answer::Text("one")),
            ("yielded", Answer::Yielded("working on it")),
            ("held", Answer::Held),
        ],
        &["held"],
        vec![calls_step(&[
            ("answered", "read"),
            ("yielded", "read"),
            ("held", "read"),
        ])],
        Modules::new(|_, _| None),
    )
    .await;
    chat.starts("r1", "hello", Some(&first)).await;
    chat.side().idle().await;
    let asked = named(chat.modules.take());
    assert_eq!(asked[0], ("pre_user", None, "first".to_owned()));
    let step: Vec<_> = asked[1..].iter().map(|(hook, _, _)| *hook).collect();
    assert_eq!(
        step,
        [
            "post_assistant",
            "pre_tool",
            "pre_tool",
            "pre_tool",
            "post_tool",
            "post_tool"
        ]
    );
    for (hook, step, plan) in &asked[1..] {
        assert_eq!(
            (*hook, step.clone(), plan.clone()),
            of(hook, "r1:step-1", "first")
        );
    }

    // The held call's late result, taken after a restart.
    let chat = chat
        .restarted(vec![text_step("m2", "done"), text_step("m3", "done")])
        .await;
    assert!(matches!(
        chat.inner.answers_late("held").await,
        Ok(HeldDeliveryOutcome::Delivered)
    ));
    chat.ended("r1").await;
    assert_eq!(
        named(chat.modules.take()),
        [
            of("post_tool", "r1:step-1", "first"),
            of("post_assistant", "r1:step-2", "first"),
        ]
    );

    // Another plan, and another run under it.
    let second = hooked("second", &[reader("notes")], json!([]));
    chat.refresh(1, "immediately", &second).await;
    chat.starts("r2", "again", None).await;
    chat.ended("r2").await;
    let asked = named(chat.modules.take());
    assert_eq!(
        asked.last(),
        Some(&of("post_assistant", "r2:step-1", "second"))
    );

    // The final result of the first run's call that was handed back.
    chat.notices_late("yielded").await;
    assert_eq!(
        named(chat.modules.take()),
        [of("post_tool", "r1:step-1", "first")]
    );
    assert!(chat.side().registry.stop_and_seal().await);
}

/// A late result that is saved while the chat is frozen for a move goes through its hooks before it
/// is written, and they are told of the step that made the call.
#[tokio::test]
async fn a_result_saved_in_a_frozen_chat_names_the_step_of_its_call() {
    let chat = Chat::new(
        &[("held", Answer::Held)],
        &["held"],
        vec![calls_step(&[("held", "read")])],
        Modules::new(|_, _| None),
    )
    .await;
    let plan = hooked("first", &[reader("notes")], json!([]));
    chat.starts("r1", "hello", Some(&plan)).await;
    chat.side().idle().await;
    chat.modules.take();
    chat.inner.freeze().await;
    assert!(matches!(
        chat.inner.answers_late("held").await,
        Ok(HeldDeliveryOutcome::Saved)
    ));
    assert_eq!(
        named(chat.modules.take()),
        [of("post_tool", "r1:step-1", "first")]
    );
    assert!(chat.side().registry.stop_and_seal().await);
}
