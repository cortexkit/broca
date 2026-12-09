use super::*;
use broca_session_loop::Writer as _;

const TTL_MS: u64 = 300_000;
const SENT_AT: u64 = 1;

enum Lifetime {
    Reported,
    Unreported,
    Implicit,
}

#[tokio::test]
async fn a_reported_cache_lapse_reconciles_the_pending_plan() {
    cache_lapse(Lifetime::Reported, SENT_AT + TTL_MS + 1, None, true, true).await;
}

#[tokio::test]
async fn a_reported_lifetime_has_not_lapsed_at_its_boundary() {
    cache_lapse(Lifetime::Reported, SENT_AT + TTL_MS, None, false, false).await;
}

#[tokio::test]
async fn an_unreported_cache_lifetime_does_not_reconcile_a_pending_plan() {
    cache_lapse(
        Lifetime::Unreported,
        SENT_AT + TTL_MS + 1,
        None,
        false,
        false,
    )
    .await;
}

#[tokio::test]
async fn an_implicit_cache_lifetime_does_not_reconcile_a_pending_plan() {
    cache_lapse(Lifetime::Implicit, SENT_AT + TTL_MS + 1, None, false, false).await;
}

#[tokio::test]
async fn a_recent_warm_prevents_a_run_start_cache_lapse() {
    cache_lapse(
        Lifetime::Reported,
        SENT_AT + TTL_MS + 1,
        Some(1_000),
        false,
        false,
    )
    .await;
}

#[tokio::test]
async fn a_new_logical_model_reconciles_the_pending_plan() {
    let first = manifest(&plan("before", &["read"], None, None), "plan-1");
    let pending = manifest(&plan("after", &[], None, None), "plan-2");
    let (module, executor) = module_with_executor(
        claude(vec![
            confirmed(text_step("a1", "ready")),
            text_step("a2", "done"),
        ]),
        true,
        false,
    )
    .await;
    send_claude(&module, "r1", Some(&first)).await;
    refresh(&module, 1, pending, Some(NOTE)).await;
    let mut req = request("r2");
    req.model = ModelHandle::new("anthropic", "claude-opus-5-6");
    send_request(&module, "r2", None, &mut req).await;
    assert_applied_on_second_call(&module, &executor).await;
}

#[tokio::test]
async fn a_changed_wire_model_reconciles_even_without_a_note_form() {
    let first = manifest(&plan("before", &["read"], None, None), "plan-1");
    let pending = manifest(&plan("after", &[], None, None), "plan-2");
    let mut exec = executor(
        vec![confirmed(text_step("a1", "ready")), text_step("a2", "done")],
        None,
    );
    let initial = openai_chat_frozen_config("gpt-4o");
    exec.provider.render_config = Some(serde_json::to_value(initial).unwrap());
    let (module, executor) = module_with_executor(exec, false, false).await;
    send_on_same_model(&module, "r1", Some(&first)).await;
    refresh(&module, 1, pending, Some(NOTE)).await;
    let next = openai_chat_frozen_config("gpt-5");
    *executor.next_render_config.lock().unwrap() = Some(serde_json::to_value(next).unwrap());
    send_on_same_model(&module, "r2", None).await;
    assert_applied_on_second_call(&module, &executor).await;
}

async fn assert_applied_on_second_call(module: &Module, executor: &LoopExecutor) {
    let applied = records(module)
        .await
        .into_iter()
        .find_map(|record| match record {
            Record::RefreshApplied(applied) => {
                Some((applied.generation, applied.applied_by, applied.at_step))
            }
            _ => None,
        });
    assert_eq!(applied, Some((1, "fold".to_owned(), None)));
    let requests = executor.provider.inner.calls();
    assert!(requests[1].tools.is_empty());
    assert!(shown(&requests[1])
        .iter()
        .any(|(role, turn, text)| *role == Role::System && !turn && text == "after"));
}

async fn cache_lapse(
    lifetime: Lifetime,
    now: u64,
    warm_at: Option<u64>,
    apply: bool,
    capture: bool,
) {
    use broca_provider::wire::{CacheClass, CachePolicy, CacheTtl, MarkerSyntax};

    let first = manifest(&plan("before", &["read"], None, None), "plan-1");
    let pending = manifest(&plan("after", &["read"], None, None), "plan-2");
    let (model, mut frozen) = if matches!(lifetime, Lifetime::Implicit) {
        (
            ModelHandle::new("openai", "gpt-4o"),
            openai_chat_frozen_config("gpt-4o"),
        )
    } else {
        (
            ModelHandle::new("bedrock", "claude-opus-5-5"),
            broca_provider::families::bedrock_frozen_config("claude-opus-5-5"),
        )
    };
    frozen.cache = matches!(lifetime, Lifetime::Reported).then_some(CachePolicy {
        version: 1,
        class: CacheClass::Markers {
            syntax: MarkerSyntax::BedrockCachePoint,
            ttl: CacheTtl::FiveMinutes,
            max_breakpoints: 4,
            lookback_blocks: 20,
            tail: None,
            omit_ttl: false,
        },
    });
    let mut exec = executor(
        vec![confirmed(text_step("a1", "ready")), text_step("a3", "done")],
        None,
    );
    exec.provider.render_config = Some(serde_json::to_value(frozen).unwrap());
    let (mut module, executor) = module_with_executor(exec, false, false).await;
    let mut req = request("r1");
    req.model = model.clone();
    send_request(&module, "r1", Some(&first), &mut req).await;
    refresh(&module, 1, pending, Some(NOTE)).await;

    let mut session = module.load().await;
    let cache_send = session.operations().last_cache_send.as_ref().unwrap();
    assert_eq!(cache_send.sent_at_ms, SENT_AT);
    assert_eq!(
        cache_send.requested_ttl_ms, None,
        "the fixture does not carry a first-party cache-expired proof"
    );
    if let Some(sent_at_ms) = warm_at {
        use broca_session_store::{codec::Digest, record::Warmed};
        session
            .append(
                &[Record::Warmed(Warmed {
                    run_id: "r1".into(),
                    step_id: 1,
                    trigger: None,
                    request_body_sha256: Digest([0; 32]),
                    warm_body_sha256: Digest([2; 32]),
                    usage: Default::default(),
                    served_account_ref: None,
                    sent_at_ms,
                    ttl_ms: Some(TTL_MS),
                    expires_at_ms: Some(sent_at_ms + TTL_MS),
                    attempt_id: None,
                    billing: None,
                    ratelimit_headers: None,
                    reached_cache: Some(true),
                    requested_cache_ttl_ms: None,
                })],
                true,
            )
            .await
            .unwrap();
        assert_eq!(
            session
                .operations()
                .last_cache_send
                .as_ref()
                .unwrap()
                .sent_at_ms,
            sent_at_ms
        );
    }
    if capture {
        sample_reconcile(&module, "ttl-lapse", "before", "r1").await;
    }
    in_place::start_with_writer(&module, executor.clone(), session, model, Some(now)).await;
    if capture {
        if std::env::var_os("BROCA_RIDING_POINT_SAMPLES").is_some() {
            module.registry = open_registry(
                &module.dir,
                executor.clone(),
                Arc::new(Form(false, false.into())),
                "sample-leases",
            )
            .await;
        }
        sample_reconcile(&module, "ttl-lapse", "after", "r3").await;
    }
    let applied = records(&module)
        .await
        .into_iter()
        .find_map(|record| match record {
            Record::RefreshApplied(applied) => {
                Some((applied.generation, applied.applied_by, applied.at_step))
            }
            _ => None,
        });
    assert_eq!(applied, apply.then(|| (1, "fold".to_owned(), None)));
    let requests = executor.provider.inner.calls();
    let expected = if apply { "after" } else { "before" };
    assert!(shown(&requests[1])
        .iter()
        .any(|(role, turn, text)| *role == Role::System && !turn && text == expected));
}
