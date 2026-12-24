//! Which model wrote each reply of a chat that moved here and changed its model twice, and the
//! samples of it that readers check themselves against.
//!
//! With `BROCA_REPLY_MODEL_SAMPLES=<folder>` in the environment, the test writes the samples.

use broca_protocol::request::ModelHandle;
use cortexkit_role_llm_runner::display::DisplayRow;
use cortexkit_role_llm_runner::harness_move::Entry;
use cortexkit_role_llm_runner::read::ReadMessage;
use sha2::{Digest as _, Sha256};

use super::super::model_fallback::{refused, session_falling_back};
use super::super::tag_read_tests::mover;
use super::moved_in::take;
use super::*;
use crate::store_actor::move_in_tests::Packed;

const README: &str = "\
# `reply_model`: which model wrote a reply

One synthetic chat, as Model Runner answers it. `read-request.json` holds the params of
`session.read`, `history-request.json` those of `session.history` in its display form. Each has two
answers, both the `result` alone, indented here:

| File | |
| --- | --- |
| `read-with-reply-model.json` | the page once Model Runner serves `reply_model` |
| `read-without-reply-model.json` | the same page as it is today |
| `history-with-reply-model.json` | the display rows then |
| `history-without-reply-model.json` | the display rows today, which are the same bytes |

| Message | Reply | `reply_model` | the row's `model` |
| --- | --- | --- | --- |
| 2 | came with a move from another harness | `anthropic`, `claude-sonnet-5` | `anthropic/claude-sonnet-5` |
| 4 | came with the same move, and nobody recorded its model | absent | absent |
| 6 | Claude's | `anthropic`, `claude-opus-5` | `anthropic/claude-opus-5` |
| 8 | after a change of the model | `openai`, `gpt-5.6` | `openai/gpt-5.6` |
| 10 | of the fallback, after the provider refused with a content filter | `anthropic`, `claude-opus-4-8` | `anthropic/claude-opus-4-8` |

Message 10 also has `model_fallback`, whose `requested` is the model that refused. `reply_model`
names the one that answered.

The replies come from a scripted provider without a clock, so their times are 1.

`SHA256SUMS` covers every other file. The test `each_reply_names_the_model_that_wrote_it` in
`broca-module` writes them all.
";

fn package() -> Vec<Entry> {
    let entry = |ordinal: u64, role: &str, words: &str, model: Option<Value>| {
        let mut facts = json!({"written_at": 1_700_000_000_000 + ordinal});
        if let Some(model) = model {
            facts["reply_model"] = model;
        }
        let entry = json!({
            "source_entry": ordinal, "source_mid": format!("source-{ordinal}"), "role": role,
            "at_ms": 1_700_000_000_000 + ordinal, "facts": facts,
            "parts": [{"kind": "text", "id": "0", "text": words}],
        });
        serde_json::from_value(entry).unwrap()
    };
    let sonnet = json!({"provider": "anthropic", "model": "claude-sonnet-5"});
    vec![
        entry(1, "user", "A made-up question.", None),
        entry(2, "assistant", "A made-up answer.", Some(sonnet)),
        entry(3, "user", "Another one.", None),
        entry(4, "assistant", "An answer from long ago.", None),
    ]
}

/// Runs a question as `run` on `model`. The first one of a session brings its plan.
async fn asks(side: &Side, run: &str, model: ModelHandle, first: bool) {
    let (owner, scope) = mover();
    let mut request = untooled(&format!("Question {run}."));
    request.model = model;
    request.principal = Some(owner);
    request.scope = broca_protocol::SendScope::Stamped(broca_protocol::BindScope {
        scope,
        owner_authorized: true,
        kind: broca_protocol::ScopeKind::Head,
        parent: None,
        parent_state: None,
    });
    let plan = first.then(|| {
        let mut plan = compacting_manifest(false);
        // The side has no compaction provider.
        plan.plan = broca_records::record::OpaqueJson::from_json_text("{}").unwrap();
        plan
    });
    let plan = planned("plan-1", plan);
    let sent = side.send_request(run, request, Some(plan)).await;
    let taken = matches!(
        sent,
        SendOutcome::Active { .. } | SendOutcome::Pending { .. }
    );
    assert!(taken, "{sent:?}");
    side.settled(run).await;
    side.assert_completed(run).await;
}

fn write(folder: &std::path::Path, files: &[(&str, String)]) {
    std::fs::create_dir_all(folder).unwrap();
    let mut sums = String::new();
    for (name, text) in files {
        std::fs::write(folder.join(name), text).unwrap();
        sums += &format!("{:x}  {name}\n", Sha256::digest(text));
    }
    std::fs::write(folder.join("SHA256SUMS"), sums).unwrap();
}

#[test]
fn each_reply_names_the_model_that_wrote_it() {
    on_a_large_stack("each_reply_names_the_model_that_wrote_it", || async {
        let steps = vec![
            text_step("a1", "Claude's answer."),
            text_step("a2", "An answer after the change."),
            refused(),
            text_step("a3", "The fallback's answer."),
        ];
        let model = |provider: &str, model: &str| ModelHandle::new(provider, model);
        let mut side = session_falling_back(steps, model("anthropic", "claude-opus-4-8")).await;
        // The side reads only its own module's packages.
        let header = json!({
            "tag_floor": 0,
            "source": {"runner_module": "broca", "harness": "pi", "session_ref": "sample-chat",
                "model": {"provider": "anthropic", "model": "claude-sonnet-5"}},
        });
        take(
            &mut side,
            Packed::of(&package(), &Default::default(), header),
        )
        .await;
        asks(&side, "one", model("anthropic", "claude-opus-5"), true).await;
        asks(&side, "two", model("openai", "gpt-5.6"), false).await;
        asks(
            &side,
            "three",
            model("anthropic", "claude-fable-5-1"),
            false,
        )
        .await;

        let asked_read = json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true});
        let asked_history = json!({"form": "display", "from_ordinal": 1, "limit": 100});
        let read = async |facts: bool| {
            let mut request = SessionReadRequest::new(side.key.clone(), Some(1), Some(100));
            request.include_display_facts = facts;
            side.registry.read(request).await.unwrap()
        };
        let shown = async |form: &str| {
            let request = json!({"form": form, "from_ordinal": 1, "limit": 100});
            history(&side, &side.key, request).await
        };
        let named = |page: &Value| -> Vec<Option<String>> {
            let rows = page["messages"].as_array().unwrap().iter();
            let rows = rows.map(|row| serde_json::from_value::<ReadMessage>(row.clone()).unwrap());
            rows.map(|row| {
                row.check_reply_model(row.role.as_deref().unwrap()).unwrap();
                row.reply_model.map(|model| model.display())
            })
            .collect()
        };
        let mut wrote = vec![None; 10];
        for (ordinal, model) in [
            (2, "anthropic/claude-sonnet-5"),
            (6, "anthropic/claude-opus-5"),
            (8, "openai/gpt-5.6"),
            (10, "anthropic/claude-opus-4-8"),
        ] {
            wrote[ordinal - 1] = Some(model.to_owned());
        }

        let mut files = vec![
            ("README.md", README.to_owned()),
            ("read-request.json", format!("{asked_read:#}\n")),
            ("history-request.json", format!("{asked_history:#}\n")),
        ];
        let mut pages = Vec::new();
        for served in [false, true] {
            let _served = Served::set(served);
            let response = read(true).await;
            let page = json!(response);
            let expected = match served {
                true => wrote.clone(),
                false => vec![None; 10],
            };
            assert_eq!(named(&page), expected);
            let default = json!(read(false).await).to_string();
            let raw = shown("raw").await.to_string();
            assert!(!default.contains("reply_model") && !raw.contains("reply_model"));
            let rows = shown("display").await;
            let models: Vec<_> = rows["messages"]
                .as_array()
                .unwrap()
                .iter()
                .map(|entry| serde_json::from_value::<DisplayRow>(entry["row"].clone()).unwrap())
                .map(|row| row.model)
                .collect();
            assert_eq!(models, wrote);
            let names = match served {
                true => [
                    "read-with-reply-model.json",
                    "history-with-reply-model.json",
                ],
                false => [
                    "read-without-reply-model.json",
                    "history-without-reply-model.json",
                ],
            };
            let text = serde_json::to_string_pretty(&response).unwrap();
            files.push((names[0], text + "\n"));
            files.push((names[1], format!("{rows:#}\n")));
            pages.push((page, rows));
        }
        let fallback = &pages[1].0["messages"][9];
        let requested = &fallback["model_fallback"]["requested"];
        assert_eq!(requested, "anthropic/claude-fable-5-1");
        // The member is all that differs.
        for row in pages[1].0["messages"].as_array_mut().unwrap() {
            row.as_object_mut().unwrap().remove("reply_model");
        }
        assert_eq!(pages[0], pages[1]);
        if let Some(folder) = std::env::var_os("BROCA_REPLY_MODEL_SAMPLES") {
            write(std::path::Path::new(&folder), &files);
        }
    });
}
