//! The plan's word that only ends a turn (llm-runner `turn_end_word`) is display data. It never
//! reaches the model, and a refresh that changes nothing but the word applies at the next run
//! start without rewriting the request, so the session keeps its prompt cache.

use super::sender_templates::{accept_templates, signed_read, start, NextRoute, NEW_DESCRIPTION};
use super::*;
use broca_wire::plan_view::PlanViewResponse;
use serde_json::{json, Value};

/// The plan's guidance never names this word, so any copy of it in a request came from the plan
/// member.
const WORD: &str = "fixture-end-word-72c1";

#[derive(Clone, Copy, PartialEq)]
enum Word {
    Absent,
    Admitted,
    Refreshed,
}

fn plain() -> Value {
    plan("Use the read tool when needed.", &["read"], None, None)
}

fn worded() -> Value {
    let mut plan = plain();
    plan["turn_end_word"] = json!(WORD);
    plan
}

async fn view(module: &Module) -> PlanViewResponse {
    let runtime = module.registry.store_runtime().unwrap();
    crate::store_plan_view::serve(&module.registry, &runtime, &module.key)
        .await
        .unwrap()
}

/// A session that reads a file in its first run and answers once more in a second, with the word
/// absent, in the plan its first send admitted, or added by an `immediately` refresh between the
/// runs. Before the second run the tool provider offers a newer same-major definition of the
/// tool, which a run takes only where it rewrites the request anyway. Returns every request the
/// model was sent, rendered for the Claude route (the exact bytes, which are UTF-8 JSON), and the
/// plan views read after the first run, after the refresh and after the second run.
async fn session(word: Word) -> (Vec<String>, Vec<PlanViewResponse>) {
    let first = if word == Word::Admitted {
        worded()
    } else {
        plain()
    };
    let first = manifest(&first, &broca_fetch_plan::plan_identity(&first).unwrap());
    let script = vec![
        signed_read(),
        confirmed(text_step("a2", "Read done.")),
        confirmed(text_step("a4", "Done.")),
    ];
    let (module, executor) = module_with_executor(on_route(script, &config()), true, true).await;
    module.registry.set_plan_admitter(Arc::new(Admitter));
    start(&module, "history", NextRoute::Anthropic, Some(&first)).await;
    module.closed().await;
    let mut views = vec![view(&module).await];
    let mut tool = first.tools[0].clone();
    tool.description = NEW_DESCRIPTION.into();
    executor
        .compatible_tools
        .lock()
        .unwrap()
        .push(broca_core::tool_plane::CompatibleTool {
            provider: "fixture".into(),
            tool,
            pin: broca_records::record::DispatchSchemaPin {
                schema_digest: "a".repeat(64),
                semantics: 1,
                major: Some(1),
            },
        });
    if word == Word::Refreshed {
        accept_templates(&module, "immediately", &worded(), true, false).await;
        views.push(view(&module).await);
    }
    start(&module, "next", NextRoute::Anthropic, None).await;
    module.closed().await;
    views.push(view(&module).await);

    let applied = records(&module)
        .await
        .into_iter()
        .find_map(|record| match record {
            Record::RefreshApplied(applied) if applied.generation == 1 => Some(applied.applied_by),
            _ => None,
        });
    assert_eq!(
        applied.as_deref(),
        (word == Word::Refreshed).then_some("append"),
        "the word's change applies at the next run start, with the prefix intact"
    );
    let bodies = executor
        .provider
        .inner
        .calls()
        .iter()
        .map(|call| String::from_utf8(NextRoute::Anthropic.render(call)).unwrap())
        .collect();
    (bodies, views)
}

/// Each view's applied generation, the word it serves, and its pending generation.
fn served(views: &[PlanViewResponse]) -> Vec<(u64, Option<&str>, Option<u64>)> {
    views
        .iter()
        .map(|view| {
            (
                view.generation,
                view.turn_end_word.as_deref(),
                view.pending.as_ref().map(|pending| pending.generation),
            )
        })
        .collect()
}

#[tokio::test]
async fn the_turn_end_word_never_reaches_the_model_and_changing_it_rewrites_no_request() {
    let (control, plain_views) = session(Word::Absent).await;
    assert_eq!(control.len(), 3);
    let last = &control[2];
    assert!(
        last.contains(SIG) && !last.contains(NEW_DESCRIPTION),
        "without a rewrite the cached prefix and its signed reasoning stay: {last}"
    );

    let (admitted, admitted_views) = session(Word::Admitted).await;
    assert_eq!(admitted, control, "the word in the admitted plan");
    let (refreshed, refreshed_views) = session(Word::Refreshed).await;
    assert_eq!(
        refreshed, control,
        "a change of only the word, applied at the next run"
    );
    for body in admitted.iter().chain(&refreshed) {
        assert!(!body.contains(WORD));
    }

    assert_eq!(served(&plain_views), [(0, None, None), (0, None, None)]);
    assert_eq!(
        served(&admitted_views),
        [(0, Some(WORD), None), (0, Some(WORD), None)]
    );
    assert_eq!(
        served(&refreshed_views),
        [(0, None, None), (0, None, Some(1)), (1, Some(WORD), None)],
        "a pending word is served only once its plan applies"
    );
}
