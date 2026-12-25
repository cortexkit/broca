//! What becomes of the structured data that a tool sends beside its text.

use super::*;

/// A subscription with `ops`, which reads the data when `reads` is set.
fn hook(reads: bool, ops: Value) -> Value {
    let mut hook = json!({"hook": "post_tool", "tools": ["read"], "ops": ops,
        "on_unavailable": "pass", "budget_ms": 5000});
    if reads {
        hook["reads_structured"] = true.into();
    }
    hook
}

fn reader() -> Value {
    hook(
        true,
        json!(["prepend", "append", "replace", "replace_structured"]),
    )
}

fn other() -> Value {
    hook(false, json!(["prepend", "append", "replace"]))
}

/// The answer `whole` with `data` beside it, through one hook for each of `hooks`. Returns the
/// result and what each hook was told of the data: `structured` and `structured_omitted`.
async fn told(
    whole: &str,
    data: Value,
    hooks: &[(Value, Script)],
) -> (SettledResult, Vec<(Option<Value>, bool)>) {
    let (subscriptions, scripts): (Vec<_>, Vec<_>) = hooks.iter().cloned().unzip();
    let plan = plan_of(&subscriptions, &vec![true; hooks.len()]);
    let answer = UncutResult::from(text(whole)).with_data(Some(data));
    let (settled, providers) = settle_with(answer, &plan, &scripts, None).await;
    let requests = providers.requests.lock().unwrap();
    let told = requests
        .iter()
        .map(|request| {
            let omitted = request.get("structured_omitted").cloned();
            assert!(omitted.is_none() || omitted == Some(true.into()));
            (request.get("structured").cloned(), omitted.is_some())
        })
        .collect();
    (settled, told)
}

fn data() -> Value {
    json!({"key": KEY})
}

const HIDE_DATA: Script =
    |_| Ok(json!([{"op": "replace_structured", "value": {"key": MASK}, "note": "a key"}]));
const REPLACE_TEXT: Script = |_| Ok(json!([{"op": "replace", "block": 0, "value": "other"}]));

#[tokio::test]
async fn only_a_hook_that_reads_the_data_gets_it_as_earlier_hooks_left_it() {
    let hooks = [
        (other(), change_nothing as Script),
        (reader(), HIDE_DATA),
        (reader(), change_nothing),
    ];
    let (settled, told) = told("short", data(), &hooks).await;
    let hidden = json!({"key": MASK});
    assert_eq!(
        told,
        [(None, false), (Some(data()), false), (Some(hidden), false)]
    );

    // The text stays the tool's, and the record says what was done without the data itself.
    assert_eq!(settled.result, text("short"));
    assert!(!settled.taken_out);
    let ops = settled.hooks.unwrap().ops;
    assert_eq!(ops.len(), 1);
    assert_eq!((ops[0].module.as_str(), ops[0].block), ("p1", None));
    assert_eq!(ops[0].op, "replace_structured");
    assert_eq!(ops[0].note.as_deref(), Some("a key"));
}

#[tokio::test]
async fn data_that_a_hook_takes_away_is_gone_for_the_next() {
    let take: Script = |_| Ok(json!([{"op": "replace_structured"}]));
    let hooks = [(reader(), take), (reader(), change_nothing as Script)];
    let (_, told) = told("short", data(), &hooks).await;
    assert_eq!(told[1], (None, false));
}

#[tokio::test]
async fn data_goes_with_a_text_that_a_hook_replaced_without_reading_it() {
    let hooks = [
        (other(), REPLACE_TEXT),
        (reader(), change_nothing as Script),
    ];
    let (_, unread) = told("short", data(), &hooks).await;
    assert_eq!(unread[1], (None, false));

    // One that read both and changed the text alone has judged the data as well.
    let hooks = [
        (reader(), REPLACE_TEXT),
        (reader(), change_nothing as Script),
    ];
    let (_, read) = told("short", data(), &hooks).await;
    assert_eq!(read[1], (Some(data()), false));

    // Without a change to the text, or without an answer, the data stays.
    for script in [add_line as Script, unavailable, hide_key] {
        let hooks = [(other(), script), (reader(), change_nothing)];
        let (_, kept) = told("short", data(), &hooks).await;
        assert_eq!(kept[1], (Some(data()), false));
    }
}

/// Text and data share the bound of a hook call. The text goes first, and data that doesn't fit
/// beside it is left out whole, also for the hooks after this one.
#[tokio::test]
async fn data_that_does_not_fit_beside_the_text_is_left_out_and_said_to_be() {
    let whole = "x".repeat(1_000_000);
    let room = HOOK_BLOCKS_MAX_BYTES - json_len(&whole) - json!({"d": ""}).to_string().len();
    let fits = json!({"d": "y".repeat(room)});
    let over = json!({"d": "y".repeat(room + 1)});
    let hooks = [
        (reader(), change_nothing as Script),
        (reader(), change_nothing),
    ];

    let (_, both) = told(&whole, fits.clone(), &hooks).await;
    assert!(both == [(Some(fits.clone()), false), (Some(fits), false)]);
    let (settled, neither) = told(&whole, over, &hooks).await;
    assert!(neither == [(None, true), (None, false)]);
    assert_eq!(settled.result, without_hooks(text(whole)).await);
}

/// An answer that isn't allowed changes nothing at all, and its hook counts as unavailable.
#[tokio::test]
async fn an_answer_with_data_of_another_form_is_refused_whole() {
    const ARRAY: Script = |_| {
        Ok(json!([{"op": "append", "block": 0, "text": "!"},
            {"op": "replace_structured", "value": ["a"]}]))
    };
    const NULL: Script = |_| Ok(json!([{"op": "replace_structured", "value": null}]));
    const TWICE: Script =
        |_| Ok(json!([{"op": "replace_structured"}, {"op": "replace_structured"}]));
    for script in [ARRAY, NULL, TWICE] {
        let hooks = [(reader(), script), (reader(), change_nothing as Script)];
        let (settled, told) = told("short", data(), &hooks).await;
        assert_eq!(settled.result, text("short"));
        assert_eq!(settled.hooks.unwrap().unavailable.unwrap(), ["p0"]);
        assert_eq!(told[1], (Some(data()), false));
    }
    // There was nothing left to replace: the data went with a text that another hook replaced.
    let hooks = [(other(), REPLACE_TEXT), (reader(), HIDE_DATA)];
    let (settled, _) = told("short", data(), &hooks).await;
    assert_eq!(settled.hooks.unwrap().unavailable.unwrap(), ["p1"]);

    // The permission to replace a result covers its data, and without it neither may change.
    let plan = plan_of(&[reader()], &[false]);
    let answer = UncutResult::from(text("short")).with_data(Some(data()));
    let (settled, _) = settle_with(answer, &plan, &[HIDE_DATA], None).await;
    assert_eq!(settled.hooks.unwrap().unavailable.unwrap(), ["p0"]);
}

/// Whatever a hook answers, and without one, nothing of the data is in what the chat keeps.
#[tokio::test]
async fn no_result_of_the_chat_holds_the_data() {
    const COPY: &str = "private data";
    let mut required = reader();
    required["on_unavailable"] = "refuse".into();
    let data = json!({"key": COPY});
    let same: Script = |_| Ok(json!([{"op": "replace_structured", "value": {"key": COPY}}]));
    let long = "line\n".repeat(3_000);
    for whole in ["short", &long] {
        for hooks in [
            vec![],
            vec![(reader(), change_nothing as Script)],
            vec![(reader(), same)],
            vec![(reader(), add_line)],
            vec![(reader(), REPLACE_TEXT)],
            vec![(reader(), unavailable)],
            vec![(other(), change_nothing)],
            vec![(required.clone(), unavailable)],
        ] {
            let (settled, _) = told(whole, data.clone(), &hooks).await;
            assert!(!format!("{settled:?}").contains(COPY), "{hooks:?}");
        }
    }
    let answer = UncutResult::from(text("short")).with_data(Some(data));
    assert!(!format!("{answer:?}").contains(COPY));
}

#[tokio::test]
async fn a_hook_is_told_what_is_missing_of_a_text_over_the_bound() {
    let plan = plan_of(&[other(), other()], &[true, true]);
    let scripts: [Script; 2] = [change_nothing, change_nothing];
    let whole = "z".repeat(1_500_000);
    let (_, providers) = settle_with(text(whole), &plan, &scripts, None).await;
    let missing = 1_500_000 - (HOOK_BLOCKS_MAX_BYTES - 4);
    assert_eq!(providers.requests.lock().unwrap().len(), 2);
    for request in providers.requests.lock().unwrap().iter() {
        assert_eq!(
            request["cut"],
            json!({"lines_omitted": 0, "bytes_omitted": missing})
        );
    }
    let (_, providers) = settle_with(text("short"), &plan, &scripts, None).await;
    for request in providers.requests.lock().unwrap().iter() {
        assert!(request.get("cut").is_none(), "{request}");
    }

    // What an older version cut before it saved the answer is missing as well.
    let saved = without_hooks(text("line\n".repeat(2_500))).await;
    let (_, providers) = settle_with(saved.clone(), &plan, &scripts, None).await;
    let requests = providers.requests.lock().unwrap();
    assert_eq!(requests[0]["cut"], json!(saved.cut.unwrap()));
}

/// The chain tells the shared crate about a hook that was asked and didn't answer. By that a caller
/// who hands the data to a program knows that a hook hasn't looked at it.
#[tokio::test]
async fn data_that_an_absent_hook_did_not_judge_counts_as_unchecked() {
    for (script, checked) in [(change_nothing as Script, true), (unavailable, false)] {
        let plan = plan_of(&[reader()], &[true]);
        let plane: Arc<dyn HookPlane> = Arc::new(Providers {
            scripts: vec![script],
            seen: Mutex::default(),
            requests: Mutex::default(),
        });
        let bind = BindIdentity::new("/project", "broca", "session");
        let runtime = HookRuntime {
            plan: &plan,
            plane: &plane,
            bind: &bind,
            scope: None,
            cancel: None,
            stop: None,
        };
        let answer = UncutResult::from(text("short")).with_data(Some(data()));
        let subject = Subject::post_tool("run:step-1", "read", "call", Vec::new(), false);
        let output = runtime
            .post_tool_chain(subject, answer.0.for_hooks(), None)
            .await;
        let finished = output.tool_result.unwrap().finish();
        assert_eq!(finished.data_checked, checked);
    }
}

/// A hook that only reads has no operations in the plan. It is asked like any other, and what it
/// answers with beyond that isn't applied.
#[tokio::test]
async fn a_hook_without_operations_is_asked_and_changes_nothing() {
    let reads_only = hook(true, json!([]));
    let hooks = [
        (reads_only.clone(), change_nothing as Script),
        (reads_only, add_line),
    ];
    let (settled, told) = told("short", data(), &hooks).await;
    assert_eq!(told, [(Some(data()), false), (Some(data()), false)]);
    assert_eq!(settled.result, text("short"));
    assert_eq!(settled.hooks.unwrap().unavailable.unwrap(), ["p1"]);
}
