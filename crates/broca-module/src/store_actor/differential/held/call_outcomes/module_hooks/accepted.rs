//! Which plan's hooks count after a refresh: the newest accepted one says which modules a new
//! message and a new run have, and a run that is going on loses at once what that plan takes away.

use super::*;

fn who(expected: &[(&str, &'static str)]) -> Vec<(String, &'static str)> {
    let expected = expected.iter();
    expected
        .map(|(module, hook)| ((*module).to_owned(), *hook))
        .collect()
}

impl Chat {
    /// The identity of the plan in force, and whether another one waits.
    async fn plans(&self) -> (String, bool) {
        let stored = view(self.side()).await;
        let plan = stored.operations.plan.clone().unwrap();
        let current = plan.current.unwrap();
        (
            current.plan_identity().unwrap().to_owned(),
            plan.pending.is_some(),
        )
    }

    /// The plan that the run `run_id` names for its hooks, when they aren't its own plan's.
    async fn hooks_plan(&self, run_id: &str) -> Option<String> {
        let start = self
            .side()
            .records()
            .await
            .into_iter()
            .find_map(|record| match record {
                Record::RunStart(start) if start.run_id == run_id => Some(start),
                _ => None,
            })
            .expect("the run's start");
        let choices = start.run_choices.as_ref().unwrap();
        choices
            .get("hooks_manifest")
            .map(|kept| kept["rest"]["plan_identity"].as_str().unwrap().to_owned())
    }
}

async fn view(
    side: &Side,
) -> Arc<crate::store_read::StoredView<broca_session_store::backend::LocalBackend>> {
    let runtime = side.registry.store_runtime().unwrap();
    runtime.current_view(&side.key).await.unwrap().unwrap()
}

/// Under a policy that lets the rest of the plan wait, `notes` is gone and `counter` is there from
/// the next message on, and from the next run on. The tools, the text and the plan that the calls
/// name stay those of the plan in force.
#[tokio::test]
async fn a_waiting_plan_decides_the_hooks_of_the_next_message_and_run() {
    let chat = Chat::new(
        &[],
        &[],
        vec![text_step("m1", "one"), text_step("m2", "two")],
        Modules::new(|_, _| None),
    )
    .await;
    let first = hooked("first", &[reader("key-guard"), reader("notes")], json!([]));
    chat.starts("r1", "hello", Some(&first)).await;
    chat.ended("r1").await;
    assert_eq!(
        chat.modules.who(),
        who(&[
            ("key-guard", "pre_user"),
            ("notes", "pre_user"),
            ("key-guard", "post_assistant"),
            ("notes", "post_assistant"),
        ])
    );
    assert_eq!(chat.hooks_plan("r1").await, None);

    let mut second = hooked(
        "second",
        &[reader("key-guard"), reader("word-counter")],
        json!([]),
    );
    second.system_text = "work differently".into();
    chat.refresh(1, "on_prefix_rebuild", &second).await;
    chat.starts("r2", "again", None).await;
    chat.ended("r2").await;
    let asked = chat.modules.take();
    for asked in &asked {
        assert_eq!(asked.call.plan_id.as_deref(), Some("first"), "{asked:?}");
    }
    let asked: Vec<_> = asked
        .iter()
        .map(|asked| (asked.module.as_str(), asked.hook()))
        .collect();
    assert_eq!(
        asked,
        [
            ("key-guard", "pre_user"),
            ("word-counter", "pre_user"),
            ("key-guard", "post_assistant"),
            ("word-counter", "post_assistant"),
        ]
    );
    assert_eq!(chat.plans().await, ("first".to_owned(), true));
    assert_eq!(chat.hooks_plan("r2").await.as_deref(), Some("second"));
    let told = &chat.side().executor.provider.inner.calls()[1];
    let told = serde_json::to_string(&told.prompt).unwrap();
    assert!(!told.contains("work differently"), "{told}");
    assert!(chat.side().registry.stop_and_seal().await);
}

/// While a tool runs, the person takes `notes` away and then allows it again together with a new
/// module. The result isn't given to `notes` after the first change, and its hooks are asked again
/// after the second. The new module sees the messages sent from then on, and nothing else of the
/// run.
#[tokio::test]
async fn a_running_run_loses_a_module_at_once_and_gets_none() {
    let chat = Chat::gated(
        &[("one", Answer::Text("1")), ("two", Answer::Text("2"))],
        &["one", "two"],
        &[],
        vec![
            calls_step(&[("one", "read")]),
            calls_step(&[("two", "read")]),
            text_step("last", "done"),
        ],
        Modules::new(|_, _| None),
    )
    .await;
    let both = [reader("key-guard"), reader("notes")];
    chat.starts("r1", "hello", Some(&hooked("first", &both, json!([]))))
        .await;
    chat.side().script().all_sent(&["one"]).await;
    chat.modules.take();

    let without = hooked("second", &[reader("key-guard")], json!([]));
    chat.refresh(1, "on_prefix_rebuild", &without).await;
    chat.side().script().let_answer("one");
    chat.side().script().all_sent(&["two"]).await;
    assert_eq!(
        chat.modules.who(),
        who(&[
            ("key-guard", "post_tool"),
            ("key-guard", "post_assistant"),
            ("key-guard", "pre_tool"),
        ])
    );

    let more = hooked(
        "third",
        &[reader("key-guard"), reader("notes"), reader("word-counter")],
        json!([]),
    );
    chat.refresh(2, "on_prefix_rebuild", &more).await;
    let steered = chat
        .send(
            "steer",
            "one more thing",
            None,
            SendDelivery::Steer,
            SendKey::Minted,
        )
        .await;
    assert!(matches!(steered, SendOutcome::Active { .. }), "{steered:?}");
    chat.side().script().let_answer("two");
    chat.ended("r1").await;
    assert_eq!(
        chat.modules.who(),
        who(&[
            ("key-guard", "pre_user"),
            ("notes", "pre_user"),
            ("word-counter", "pre_user"),
            ("key-guard", "post_tool"),
            ("notes", "post_tool"),
            ("key-guard", "post_assistant"),
            ("notes", "post_assistant"),
        ])
    );
    assert!(chat.side().registry.stop_and_seal().await);
}

/// The person takes back only that `key-guard` may change results. It's still asked, and its change
/// is an answer it may not give, so the result is withheld, as the module requires.
#[tokio::test]
async fn a_running_run_loses_what_a_module_may_do_at_once() {
    let hides = |ops: Value| {
        module(
            "key-guard",
            vec![json!({"hook": "post_tool", "tools": ["read"], "ops": ops})],
        )
    };
    let granted = json!([{"module": "key-guard", "hook": "post_tool", "tools": ["read"]}]);
    let replaces = |_: &str, call: &HookCall| {
        matches!(call.subject, Subject::PostTool { .. }).then(|| HookAnswer::Ops {
            ops: serde_json::from_value(json!([{"op": "replace", "block": 0, "value": "hidden"}]))
                .unwrap(),
        })
    };
    let chat = Chat::gated(
        &[("one", Answer::Text("1")), ("two", Answer::Text("2"))],
        &["one", "two"],
        &[],
        vec![
            calls_step(&[("one", "read")]),
            calls_step(&[("two", "read")]),
            text_step("last", "done"),
        ],
        Modules::new(replaces),
    )
    .await;
    let first = hooked("first", &[hides(json!(["append", "replace"]))], granted);
    chat.starts("r1", "hello", Some(&first)).await;
    chat.side().script().all_sent(&["one"]).await;
    chat.side().script().let_answer("one");
    chat.side().script().all_sent(&["two"]).await;
    let second = hooked("second", &[hides(json!(["append"]))], json!([]));
    chat.refresh(1, "on_prefix_rebuild", &second).await;
    chat.side().script().let_answer("two");
    chat.ended("r1").await;
    let outcomes = chat.side().outcomes().await;
    let reasons: Vec<_> = outcomes
        .iter()
        .map(|outcome| outcome.reason.as_deref())
        .collect();
    assert_eq!(reasons, [None, Some("post_tool_unavailable")]);
    assert_eq!(chat.modules.who().len(), 2);
    assert!(chat.side().registry.stop_and_seal().await);
}

/// A run that started while a changed plan waited has that plan's hooks, also after a restart and
/// after yet another refresh, which can only take away from them.
#[tokio::test]
async fn a_run_keeps_the_hooks_it_started_with_across_a_restart() {
    let chat = Chat::new(
        &[("held", Answer::Held)],
        &["held"],
        vec![text_step("m1", "one"), calls_step(&[("held", "read")])],
        Modules::new(|_, _| None),
    )
    .await;
    let first = hooked("first", &[reader("key-guard"), reader("notes")], json!([]));
    chat.starts("r1", "hello", Some(&first)).await;
    chat.ended("r1").await;
    let second = hooked(
        "second",
        &[reader("key-guard"), reader("word-counter")],
        json!([]),
    );
    chat.refresh(1, "on_prefix_rebuild", &second).await;
    chat.starts("r2", "again", None).await;
    chat.side().idle().await;
    chat.modules.take();

    let chat = chat.restarted(vec![text_step("m2", "done")]).await;
    // `notes` comes back and `key-guard` goes: the run has neither.
    let third = hooked(
        "third",
        &[reader("notes"), reader("word-counter")],
        json!([]),
    );
    chat.refresh(2, "on_prefix_rebuild", &third).await;
    assert!(matches!(
        chat.inner.answers_late("held").await,
        Ok(HeldDeliveryOutcome::Delivered)
    ));
    chat.ended("r2").await;
    let asked = chat.modules.take();
    for asked in &asked {
        assert_eq!(asked.call.plan_id.as_deref(), Some("first"), "{asked:?}");
    }
    let asked: Vec<_> = asked
        .iter()
        .map(|asked| (asked.module.as_str(), asked.hook()))
        .collect();
    assert_eq!(
        asked,
        [
            ("word-counter", "post_tool"),
            ("word-counter", "post_assistant")
        ]
    );
    assert!(chat.side().registry.stop_and_seal().await);
}
