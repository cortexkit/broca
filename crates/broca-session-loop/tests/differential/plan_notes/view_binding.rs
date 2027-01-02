//! A compacted session whose compaction provider handed over a view before the run's second
//! step: a view cutting through the run's input changes the history before the reasoning the
//! first step answered with. Whether that reasoning is bound to the history before it decides
//! whether the view applies, and that depends on the plan version the run recorded. Before plan
//! version 5 an encrypted reasoning item (OpenAI Responses, ChatGPT) is never bound; from 5 on it
//! is under `bound` rules, as signed thinking is.

use super::preserved_reasoning::{encrypted, render, responses_routes};
use super::revision14::{route, signed};
use super::*;
use broca_core::compaction_v2::received::ReceivedView;
use broca_protocol::content::EncryptedReasoningFormat;
use broca_provider::families::{
    gemini_frozen_config, openai_chat_frozen_config, AnthropicMessages, Gemini, OpenAiChat,
};
use broca_provider::wire::WireFamily;
use cortexkit_role_compaction::view::{Edit, EditOp, View};

/// The run's second step: a text answer with its recorded attempt, so the request it sent can be
/// rebuilt.
fn done() -> Vec<NormalizedEvent> {
    attempted(text_step("a2", "done"), vec![attempt(1, 200, "complete")])
}

/// The session cut just before its run's second step, with the provider's view accepted.
struct Paused {
    scenario: Scenario,
    start: Start,
}

/// Runs a compacted session's first step, answered with reasoning (encrypted in `format`, or
/// signed thinking when `None`) and a call, and stops it before its second step with a view that
/// cuts through the run's input. `recorded` rewrites the plan version the run's start recorded;
/// `None` keeps the one broca recorded.
async fn paused(format: Option<EncryptedReasoningFormat>, recorded: Option<u32>) -> Paused {
    let first = match format {
        Some(format) => encrypted("one", format, true),
        None => signed("one", true),
    };
    let scenario = compacted_scenario(vec![first, done()]);
    let base = new_source(&scenario, None, scenario.steps.clone()).await;
    let input = base
        .records
        .iter()
        .find_map(|record| match record {
            Record::EntryFacts(entry) if entry.ordinal == 1 => Some(entry.mid.clone()),
            _ => None,
        })
        .unwrap();
    let boundary = base
        .records
        .iter()
        .position(|record| matches!(record, Record::StepStart(start) if start.step_id == 2))
        .unwrap();
    let mut records = base.records[..boundary].to_vec();
    if let Some(version) = recorded {
        for record in &mut records {
            if let Record::RunStart(start) = record {
                start.compaction_plan_version = Some(version);
            }
        }
    }
    records.push(Record::Pause(broca_session_store::record::Pause {
        run_id: "r1".into(),
        reason: broca_protocol::caller::PauseReason::Restart,
        ts_ms: None,
        error: None,
        account_limit: None,
        spend_limit: None,
        unsettled: None,
        routing_admission: None,
    }));
    let view = ReceivedView::from(View::seal(
        1,
        vec![Edit::new(1, EditOp::Cut { through: input })],
    ));
    records.push(broca_session_loop::compaction::view_record(None, &view, None).unwrap());
    Paused {
        scenario,
        start: Start {
            records,
            parts: base.parts.clone(),
            converted: false,
            snapshot: None,
        },
    }
}

/// The run resumed from `paused`, answering its second step.
async fn resume(paused: Paused) -> Source {
    new_source(&paused.scenario, Some(paused.start), vec![done()]).await
}

fn applied(source: &Source) -> bool {
    source
        .records
        .iter()
        .any(|record| matches!(record, Record::ViewApplied(_)))
}

/// The request step 2 of run `r1` sent, rebuilt from `source`'s stored records as broca replays a
/// recorded request, rendered by `family`.
async fn replayed(source: &Source, family: &dyn WireFamily, config: &FrozenRenderConfig) -> String {
    let stored = super::historical::session_at(&source.records).await;
    let records = stored.open_log_records().await.unwrap();
    let parts = MemoryParts {
        parts: source.parts.clone(),
    };
    let rebuilt = broca_session_loop::recorded_request::rebuild(
        &stored,
        &records,
        &parts,
        &bind(),
        "r1",
        Some(2),
        broca_session_loop::recorded_request::Through::Request,
    )
    .await
    .unwrap();
    render(family, config, &rebuilt.opts)
}

/// `body` under the compacted scope every test here runs in, on `route`.
pub(super) async fn compacted<T>(
    route: (ModelHandle, FrozenRenderConfig),
    body: impl std::future::Future<Output = T>,
) -> T {
    ROUTE
        .scope(
            route,
            LAYOUT.scope(
                Some(broca_core::compaction_v2::conditions::RECORDED_PLAN_VERSION),
                COMPACTION.scope(
                    Some(Arc::new(CompactionScript {
                        context_limit: 100_000,
                        rides: vec![],
                    })),
                    Box::pin(body),
                ),
            ),
        )
        .await
}

/// A route's name, its model and frozen config, the renderer that sends its requests, and the
/// encrypted reasoning format its answers carry (`None` for signed thinking).
type NamedRoute = (
    &'static str,
    ModelHandle,
    FrozenRenderConfig,
    &'static dyn WireFamily,
    Option<EncryptedReasoningFormat>,
);

/// Every family's route as a run that states no `preserved_reasoning` fact freezes it.
fn unknown_fact_routes() -> Vec<NamedRoute> {
    let (opus, anthropic) = route("claude-opus-5-5", 4);
    let [(openai, responses, responses_family, responses_format), (chatgpt, codex, codex_family, codex_format)] =
        responses_routes();
    vec![
        ("anthropic", opus, anthropic, &AnthropicMessages, None),
        (
            "responses",
            openai,
            responses,
            responses_family,
            Some(responses_format),
        ),
        ("chatgpt", chatgpt, codex, codex_family, Some(codex_format)),
        (
            "chat",
            ModelHandle::new("moonshot", "k3.1-pro"),
            openai_chat_frozen_config("k3.1-pro"),
            &OpenAiChat,
            None,
        ),
        (
            "gemini",
            ModelHandle::new("google", "gemini-3-pro"),
            gemini_frozen_config("gemini-3-pro"),
            &Gemini,
            None,
        ),
    ]
}

/// On every family, a run that states no `preserved_reasoning` fact applies or refuses the
/// provider's view and sends the request it did before broca took the view library that binds
/// encrypted reasoning: whether the view applied and the resumed request's bytes are pinned as
/// the build before that library sent them.
#[tokio::test]
async fn an_unknown_fact_sessions_views_keep_todays_bytes() {
    for (name, model, config, family, format) in unknown_fact_routes() {
        assert!(serde_json::to_value(&config)
            .unwrap()
            .get("preserved_reasoning")
            .is_none());
        let resumed = compacted((model, config.clone()), async {
            resume(paused(format, None).await).await
        })
        .await;
        broca_test_support::pin!(format!("{name} view applied"), applied(&resumed));
        let requests = &resumed.outcome.requests;
        broca_test_support::pin!(format!("{name} request count"), requests.len());
        for (index, request) in requests.iter().enumerate() {
            broca_test_support::pin!(
                format!("{name} request {index} body"),
                render(family, &config, request)
            );
        }
    }
}

/// A GPT-6.2 run that froze `true` and recorded a plan version before 5 applies a view that
/// changes the history before its encrypted reasoning, sends the bytes the build before the
/// binding library sent, and its recorded request replays to the same bytes: version 2, 3
/// and 4 all plan as that build did.
#[tokio::test]
async fn a_run_recorded_before_plan_version_5_replays_its_views_bytes() {
    for (model, mut config, family, format) in responses_routes() {
        config.preserved_reasoning = Some(true);
        let mut bodies = Vec::new();
        for recorded in [Some(2), Some(3), Some(4)] {
            let (sent, replay) = compacted((model.clone(), config.clone()), async {
                let resumed = resume(paused(Some(format), recorded).await).await;
                assert!(applied(&resumed), "{:?} {recorded:?}", config.family_id);
                assert_eq!(resumed.outcome.requests.len(), 1);
                let sent = render(family, &config, &resumed.outcome.requests[0]);
                (sent, replayed(&resumed, family, &config).await)
            })
            .await;
            assert_eq!(replay, sent, "{:?} {recorded:?}", config.family_id);
            bodies.push(sent);
        }
        assert!(
            bodies.iter().all(|sent| *sent == bodies[0]),
            "{:?}",
            config.family_id
        );
        broca_test_support::pin!(format!("{:?} request body", config.family_id), bodies[0]);
    }
}

/// A new GPT-6.2 run that froze `true` binds its encrypted reasoning: the view that changes
/// the history before it is refused, and the request keeps the run's input and the reasoning.
/// The run's recorded request replays to the same bytes. A new run records plan version 5,
/// so this is what every new GPT-6.2 session with the fact does.
#[tokio::test]
async fn a_bound_gpt_run_recorded_at_plan_version_5_binds_its_encrypted_reasoning() {
    for (model, mut config, family, format) in responses_routes() {
        config.preserved_reasoning = Some(true);
        compacted((model, config.clone()), async {
            let resumed = resume(paused(Some(format), None).await).await;
            assert!(!applied(&resumed), "{:?}", config.family_id);
            let requests = &resumed.outcome.requests;
            assert_eq!(requests.len(), 1);
            let sent = render(family, &config, &requests[0]);
            assert!(sent.contains("read a"), "{sent}");
            assert!(sent.contains("cipher:one"), "{sent}");
            assert_eq!(replayed(&resumed, family, &config).await, sent);
        })
        .await;
    }
}

/// A run that froze `false` binds nothing at any plan version: the same view applies on a
/// GPT-6.2 run recorded at plan version 5 as at 4.
#[tokio::test]
async fn a_false_fact_never_binds() {
    for (model, mut config, family, format) in responses_routes() {
        config.preserved_reasoning = Some(false);
        let mut bodies = Vec::new();
        for recorded in [None, Some(5)] {
            let resumed = compacted((model.clone(), config.clone()), async {
                resume(paused(Some(format), recorded).await).await
            })
            .await;
            assert!(applied(&resumed), "{:?} {recorded:?}", config.family_id);
            bodies.push(render(family, &config, &resumed.outcome.requests[0]));
        }
        assert_eq!(bodies[0], bodies[1], "{:?}", config.family_id);
        assert!(!bodies[0].contains("read a"), "{}", bodies[0]);
    }
}
