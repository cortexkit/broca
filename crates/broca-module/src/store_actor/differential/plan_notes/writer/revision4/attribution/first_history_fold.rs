use super::*;
use broca_core::{
    compaction_v2::protocol::view::{Edit, EditOp, View},
    refusal_fallback::RefusalFallbackMode,
};
use broca_provider::{
    cache_evidence::request_shape,
    families::{anthropic_frozen_config, AnthropicMessages, ANTHROPIC_RENDERER_VERSION},
    wire::{
        CacheClass, CachePolicy, CacheTtl, ClaudeCodePersona, MarkerSyntax, RefusalFallbackConfig,
        RefusalFallbackPlan, RefusalFallbackRoute, WireFamily,
    },
};
use broca_session_store::record::ViewApplied;

#[tokio::test]
async fn a_first_history_fold_with_refusal_fallback_applies_at_run_start() {
    first_history_fold(false, true).await;
    first_history_fold(false, false).await;
}

#[tokio::test]
async fn a_first_history_fold_with_refusal_fallback_applies_mid_run() {
    first_history_fold(true, true).await;
    first_history_fold(true, false).await;
}

async fn first_history_fold(mid_run: bool, primary_marker: bool) {
    let first = in_place::compacted("before", &["read"], "plan-1");
    let pending = in_place::compacted("after", &[], "plan-2");
    let mut frozen = anthropic_frozen_config("claude-opus-5-5");
    frozen.renderer_version = ANTHROPIC_RENDERER_VERSION;
    frozen.anthropic_turn_system = true;
    frozen.claude_code_persona = Some(ClaudeCodePersona {
        version: "2.1.302".into(),
        device_id: "0".repeat(64),
        account_uuid: None,
        session_id: "11111111-1111-4111-8111-111111111111".into(),
        prompt_id: Some("22222222-2222-4222-8222-222222222222".into()),
        cc_version_suffix: Some("e29".into()),
        prompt_ordinal: Some(1),
    });
    frozen.cache = Some(CachePolicy {
        version: 1,
        class: CacheClass::Markers {
            syntax: MarkerSyntax::AnthropicCacheControl,
            ttl: CacheTtl::OneHour,
            max_breakpoints: 4,
            lookback_blocks: 20,
            tail: None,
            omit_ttl: false,
        },
    });
    let mut fallback = frozen.clone();
    fallback.wire_model_id = "claude-opus-4-5".into();
    frozen.refusal_fallback_mode = Some(RefusalFallbackMode::Client);
    frozen.refusal_fallback_plan = Some(Box::new(RefusalFallbackPlan {
        routes: vec![RefusalFallbackRoute {
            category: "safety".into(),
            targets: vec!["claude-opus-4-5".into()],
        }],
        targets: vec![RefusalFallbackConfig {
            model: ModelHandle::new("anthropic", "claude-opus-4-5"),
            context_limit: None,
            frozen: fallback,
        }],
    }));
    let model = ModelHandle::new("anthropic", "claude-opus-5-5");
    let mut exec = executor(vec![confirmed(text_step("a1", "ready"))], None);
    exec.provider.render_config = Some(serde_json::to_value(&frozen).unwrap());
    exec.planes.compaction = Some(Arc::new(in_place::Compactor));
    let sent = frozen.clone();
    exec.provider.attempt_digest = Some(Arc::new(move |opts| {
        broca_core::render::request_digest_hex(
            &AnthropicMessages.render(&sent.for_step(opts), opts),
        )
    }));
    let (module, executor) = module_with_executor(exec, true, true).await;
    in_place::send_limited(&module, "r1", Some(&first)).await;
    refresh(&module, 1, pending, Some(NOTE)).await;

    let (mut session, parts, mut records) = snapshot(&module).await;
    if primary_marker {
        // The scripted provider does not implement client refusal routing. Record that its
        // one send used the primary renderer, as the live provider's run loop would do.
        let attempt = records
            .iter_mut()
            .find_map(|(_, record)| match record {
                Record::Attempt(attempt) if attempt.sent_at_ms.is_some() => Some(attempt),
                _ => None,
            })
            .unwrap();
        let mut telemetry = attempt
            .telemetry
            .as_ref()
            .map(|value| value.parse())
            .unwrap_or_default();
        telemetry["sent_on_primary"] = true.into();
        attempt.telemetry = Some(telemetry.into());
    }
    if mid_run {
        records.retain(|(_, record)| !matches!(record, Record::RunEnd(_) | Record::Billed(_)));
    }
    append(&mut session, &records).await;

    let entry = session
        .entries(1, 3)
        .await
        .unwrap()
        .into_iter()
        .find(|entry| entry.message.role == Role::User)
        .unwrap();
    let first_message = broca_session_loop::entries::project(&entry).unwrap();
    let part = &first_message.parts[0];
    let view = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Replace {
                mid: first_message.mid,
                part: part.id.clone(),
                field: "text".into(),
                value: serde_json::json!("Folded first message"),
                expect: part.digest.clone(),
            },
        )],
    );
    let mut view_records =
        vec![
            broca_session_loop::compaction::view_record(None, &view.clone().into(), None).unwrap(),
        ];
    if mid_run {
        view_records.push(Record::ViewApplied(ViewApplied {
            step_id: 2,
            version: view.version,
            checksum: view.checksum.to_string(),
            head_kept: Some(false),
        }));
    }
    session.append(&view_records, true).await.unwrap();

    let mut actor = crate::store_actor::StoreActor::new(
        module.key.clone(),
        session,
        executor.clone(),
        Box::new(parts),
    )
    .with_clock(Arc::new(|| 10));
    let calls = executor.provider.inner.calls();
    let old_body = AnthropicMessages.render(&frozen.for_step(&calls[0]), &calls[0]);
    let (candidate, _, _) = broca_session_loop::run::next_history_request(
        &actor.session,
        &actor.parts,
        &module.key,
        None,
        None,
    )
    .await
    .unwrap();
    let body = AnthropicMessages.render(&frozen.for_step(&candidate), &candidate);
    assert!(std::str::from_utf8(&body)
        .unwrap()
        .contains("Folded first message"));
    let previous = request_shape::from_body(frozen.family_id, &old_body).unwrap();
    let candidate = request_shape::from_body(frozen.family_id, &body).unwrap();
    assert!(
        !previous.markers.is_empty(),
        "the previous request cached history"
    );
    assert!(
        previous
            .difference(&candidate)
            .unwrap()
            .at_or_before_history
    );

    if mid_run {
        let apply = actor
            .riding_refresh(
                broca_session_loop::writer::RidingCandidate {
                    run_id: "r1".into(),
                    step: 2,
                    model,
                    view_version: 1,
                    shape: Some(Arc::new(candidate)),
                },
                None,
                &mut Default::default(),
            )
            .await
            .unwrap_or_else(|| {
                panic!("the view rewrote the cached history at step two (primary_marker={primary_marker})")
            });
        assert_eq!(
            (apply.applied.generation, apply.applied.at_step),
            (1, Some(2))
        );
    } else {
        let (_, apply, _, _, ride) = actor
            .run_plan(
                &model,
                None,
                false,
                &request("r2").input,
                None,
                &mut Default::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            ride,
            Some(1),
            "the first request loses its cached history (primary_marker={primary_marker})"
        );
        assert_eq!(apply.unwrap().generation, 1);
    }
}
