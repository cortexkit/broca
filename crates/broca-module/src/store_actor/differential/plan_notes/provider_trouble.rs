//! A plan is read again while its optional tool provider gives no answer.

use std::sync::atomic::{AtomicUsize, Ordering};

use broca_fetch_plan::{Admitted, FetchError, Fetcher, PlanAdmitter, Refusal};
use cortexkit_role_step_transform_provider::subscription::DeclareRequest;
use cortexkit_role_tool_provider::catalog::{
    composition_digest, schema_digest, system_text_digest, CatalogRequest,
};
use serde_json::{json, Value};

use super::*;

/// The one provider of the plan: it offers `read` and the plan's own text, or fails.
enum Provider {
    Answer(&'static str),
    Fail(FetchError),
    PendingThenFail(AtomicUsize),
}

#[async_trait::async_trait]
impl Fetcher for Provider {
    async fn catalog(&self, _: &str, request: &CatalogRequest) -> Result<Value, FetchError> {
        let revision = match self {
            Self::Answer(revision) => *revision,
            Self::Fail(error) => return Err(error.clone()),
            Self::PendingThenFail(fetches) => {
                if fetches.fetch_add(1, Ordering::Relaxed) != 0 {
                    return Err(broken());
                }
                "pending"
            }
        };
        let request = serde_json::to_value(request).unwrap();
        let composition = composition_digest(&request["composition"]).unwrap();
        let schema = json!({"type": "object"});
        let text = request["system_text"]["params"]["text"].as_str().unwrap();
        Ok(json!({
            "generation": "1", "catalog_digest": revision, "composition_digest": composition,
            "tools": [{"name": "read", "semantics": 1, "capabilities": [], "description": revision,
                "schema_digest": schema_digest(&schema).unwrap(), "input_schema": schema}],
            "system_text": {"text": text, "item_digest": system_text_digest(text),
                "preflight_digest": "preflight", "composition_digest": composition,
                "tool_names": ["read"]},
        }))
    }
    async fn declare(&self, _: &str, _: &DeclareRequest) -> Result<Value, FetchError> {
        unreachable!("the plan has no step transforms")
    }
    async fn describe_compaction(
        &self,
        _: &str,
    ) -> Result<broca_fetch_plan::DescribeAnswer, FetchError> {
        unreachable!("the plan has no compaction item")
    }
}

#[async_trait::async_trait]
impl PlanAdmitter for Provider {
    async fn admit(
        &self,
        plan: &broca_fetch_plan::Plan,
        session: &BindIdentity,
        scope: Option<&broca_protocol::SessionScope>,
    ) -> Result<Admitted, Refusal> {
        self.admit_over(plan, Default::default(), session, scope)
            .await
    }

    async fn admit_over(
        &self,
        plan: &broca_fetch_plan::Plan,
        earlier: broca_fetch_plan::Earlier<'_>,
        session: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
    ) -> Result<Admitted, Refusal> {
        let deadline = std::time::Duration::from_millis(200);
        broca_fetch_plan::admit_over(plan, earlier, self, session, deadline).await
    }
}

/// Starts a chat, reads its plan again while the provider fails with `error`, and lets the model
/// call the tool. Answers the refresh's refusal code, the texts the model was sent beside the
/// conversation, and whether the call reached the provider.
async fn a_call_after_a_refresh_during(
    error: FetchError,
    refetch: &[&str],
) -> (Result<(), String>, Vec<String>, bool) {
    let mut asked = plan("You are a worker.", &["read"], None, None);
    asked["tool_items"][0]["optional"] = json!(true);
    asked["system_text_items"][0]["optional"] = json!(true);
    asked["system_text_items"][0]["preset"] = json!("head");
    let steps = vec![
        text_step("first", "ok"),
        read_step("call"),
        text_step("done", "ok"),
    ];
    let (module, executor) = module(steps, true).await;
    let parsed =
        broca_fetch_plan::parse_plan(&asked, broca_fetch_plan::CompactionSupport::Unsupported);
    let mut first = Provider::Answer("fixture")
        .admit(&parsed.unwrap(), &module.key, None)
        .await
        .unwrap()
        .manifest;
    first.plan_identity = "plan-1".into();
    send(&module, "r1", Some(&first)).await;

    // The provider's text goes with it, and a changed text needs a note for the model.
    let note = matches!(error, FetchError::UnknownModule).then(|| "Nothing else changed.".into());

    module
        .registry
        .set_plan_admitter(Arc::new(Provider::Fail(error)));
    let refreshed = module
        .registry
        .session_refresh(
            &module.key,
            Some(&core()),
            &SendScope::default(),
            asked.as_object().unwrap().clone(),
            "notes_until_rebuild".into(),
            1,
            refetch.iter().map(|name| (*name).to_owned()).collect(),
            note,
            Default::default(),
        )
        .await
        .map(|_| ())
        .map_err(|error| match error {
            crate::serve::SessionChangeError::FetchRefused(refusal) => refusal.code().to_owned(),
            other => panic!("{other:?}"),
        });
    send(&module, "r2", None).await;

    let calls = executor.provider.inner.calls();
    let request = &calls[1];
    assert_eq!(request.tools[0].name, "read");
    let told = shown(request)
        .iter()
        .filter(|(_, turn_system, _)| *turn_system)
        .map(|(_, _, text)| text.clone())
        .collect();
    let reached = records(&module)
        .await
        .iter()
        .any(|record| matches!(record, Record::ToolIntent(intent) if intent.run_id == "r2"));
    (refreshed, told, reached)
}

fn broken() -> FetchError {
    FetchError::provider_refused("store_damaged".into(), None, "damaged", false)
}

/// A broken provider hasn't said that its tools are gone: the model hears nothing of them, and a
/// call gets the provider's own answer.
#[tokio::test]
async fn a_tool_stays_when_its_provider_is_broken_during_a_refresh() {
    let (refreshed, told, reached) = a_call_after_a_refresh_during(broken(), &[]).await;
    assert_eq!(refreshed, Ok(()));
    assert_eq!(told, Vec::<String>::new());
    assert!(reached, "the call goes to the provider");
}

/// The owner that asked for this provider's fresh answer hears that there is none. The chat goes on
/// with the plan it has.
#[tokio::test]
async fn a_refresh_that_names_the_broken_provider_is_refused_and_changes_nothing() {
    let (refreshed, told, reached) = a_call_after_a_refresh_during(broken(), &["fixture"]).await;
    assert_eq!(refreshed, Err("fetch_unavailable".into()));
    assert_eq!(told, Vec::<String>::new());
    assert!(reached, "the call goes to the provider");
}

#[tokio::test]
async fn a_tool_goes_when_its_provider_is_gone_during_a_refresh() {
    for refetch in [&[][..], &["fixture"]] {
        let gone = a_call_after_a_refresh_during(FetchError::UnknownModule, refetch).await;
        let (refreshed, told, reached) = gone;
        assert_eq!(refreshed, Ok(()), "{refetch:?}");
        let removal = broca_core::plan_notes::tool_removal("read");
        assert!(told.contains(&removal), "{told:?}");
        assert!(!reached, "the call is refused here");
    }
}

/// Leave a newer catalog pending, then refresh while its provider is silent. The later run
/// shows which answer the refresh kept, rather than which plan was in force at acceptance.
async fn refresh_between_answers(same_item: bool, expected: &'static str) {
    let mut first_plan = plan("You are a worker.", &["read"], None, None);
    first_plan["tool_items"][0]["optional"] = json!(true);
    first_plan["system_text_items"][0]["preset"] = json!("head");
    let parsed = broca_fetch_plan::parse_plan(
        &first_plan,
        broca_fetch_plan::CompactionSupport::Unsupported,
    )
    .unwrap();
    let (module, executor) = module(
        vec![text_step("first", "ok"), text_step("next", "ok")],
        true,
    )
    .await;
    let mut first = Provider::Answer("in force")
        .admit(&parsed, &module.key, None)
        .await
        .unwrap()
        .manifest;
    first.plan_identity = "plan-1".into();
    send(&module, "r1", Some(&first)).await;

    let mut pending = first_plan.clone();
    pending["fixture_refresh"] = json!(1);
    if !same_item {
        pending["tool_items"][0]["preset"] = json!("other");
    }
    let refresh = |plan: Value, policy: &'static str, generation| {
        let (registry, key) = (&module.registry, &module.key);
        async move {
            registry
                .session_refresh(
                    key,
                    Some(&core()),
                    &SendScope::default(),
                    plan.as_object().unwrap().clone(),
                    policy.into(),
                    generation,
                    Vec::new(),
                    None,
                    Default::default(),
                )
                .await
                .unwrap()
                .applies_from_next_run
        }
    };
    // The registry installs the admitter once; this provider changes its answer instead.
    let provider = Arc::new(Provider::PendingThenFail(AtomicUsize::new(0)));
    module.registry.set_plan_admitter(provider.clone());
    assert!(!refresh(pending, "on_prefix_rebuild", 1).await);

    first_plan["fixture_refresh"] = json!(2);
    assert!(refresh(first_plan, "immediately", 2).await);
    let Provider::PendingThenFail(fetches) = provider.as_ref() else {
        unreachable!()
    };
    assert_eq!(fetches.load(Ordering::Relaxed), 2);
    send(&module, "r2", None).await;
    assert!(records(&module).await.iter().any(|record| {
        matches!(record, Record::RefreshApplied(applied) if applied.generation == 2)
    }));
    let calls = executor.provider.inner.calls();
    assert_eq!(calls[0].tools[0].description, "in force");
    assert_eq!(
        calls[1].tools[0].description, expected,
        "the next run must use the admitted answer"
    );
}

#[tokio::test]
async fn a_silent_refresh_uses_the_matching_accepted_answer_before_the_effective_one() {
    refresh_between_answers(true, "pending").await;
}

#[tokio::test]
async fn a_silent_refresh_uses_the_effective_answer_when_the_pending_one_does_not_fit() {
    refresh_between_answers(false, "in force").await;
}
