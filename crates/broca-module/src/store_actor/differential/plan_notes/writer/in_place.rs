use super::*;
use broca_provider::{families::AnthropicMessages, wire::WireFamily};
use broca_session_loop::Writer as _;

pub(in crate::store_actor::differential::plan_notes) fn compacted(
    text: &str,
    tools: &[&str],
    id: &str,
) -> broca_records::record::PlanManifest {
    let mut value = plan(text, tools, None, None);
    value["compaction_item"] =
        serde_json::json!({"provider":"z-compactor", "preset":"default", "params":{}});
    value["composition"]["compaction"] = serde_json::json!({"provider":"z-compactor"});
    value["composition"]["providers"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({"provider":"z-compactor", "tools":[]}));
    value["composition_digest"] =
        cortexkit_role_tool_provider::catalog::composition_digest(&value["composition"])
            .unwrap()
            .into();
    manifest(&value, id)
}

fn note(body: &serde_json::Value) -> (usize, Vec<u8>) {
    let (at, message) = body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .find(|(_, message)| {
            message["role"] == "system" && message["content"].to_string().contains("tool_addition")
        })
        .expect("a native declaration stays a separate conversation message");
    (at, serde_json::to_vec(message).unwrap())
}

#[tokio::test]
async fn a_first_history_edit_applies_the_pending_plan() {
    history_edit_at_run_start(Some("r1"), false).await;
}

#[tokio::test]
async fn a_first_history_edit_applies_the_pending_plan_after_restart() {
    history_edit_at_run_start(Some("r1"), true).await;
}

#[tokio::test]
async fn a_first_history_edit_does_not_apply_after_an_unreproducible_retry() {
    history_edit(Some("r1"), true, None, AttemptBody::EditedRetry, false).await;
}

#[tokio::test]
async fn a_later_history_edit_keeps_the_pending_plan_waiting() {
    history_edit_at_run_start(Some("r2"), false).await;
}

#[tokio::test]
async fn unchanged_history_keeps_the_pending_plan_waiting() {
    history_edit_at_run_start(None, false).await;
}

#[tokio::test]
async fn history_preview_serves_reads_but_keeps_later_mutations_behind_the_send() {
    let inline = send_with_pending_preview(false, false).await;
    let off_actor = send_with_pending_preview(true, false).await;
    assert_eq!(
        off_actor, inline,
        "the pinned reader preserves the provider body and apply decision"
    );
}

#[tokio::test]
async fn ordered_idle_start_preview_serves_reads_before_admission() {
    let inline = send_with_pending_preview(false, true).await;
    let off_actor = send_with_pending_preview(true, true).await;
    assert_eq!(
        off_actor, inline,
        "the pinned reader preserves the provider body and apply decision"
    );
}

async fn send_with_pending_preview(
    off_actor: bool,
    ordered_idle_start: bool,
) -> (Vec<u8>, Option<(u64, String)>) {
    use broca_records::session_storage::StorageClass;
    use tokio::sync::{mpsc, oneshot};

    use crate::actor::{LineageCmd, SendKey, SessionFlushPrefixOutcome};
    use crate::store_reads::{StoreReadOutcome, StoreReadReply, StoreReadRequest};

    let first = manifest(&plan("before", &["read"], None, None), "plan-1");
    let pending = manifest(&plan("after", &["read"], None, None), "plan-2");
    let mut exec = claude(vec![
        confirmed(text_step("a1", "ready")),
        confirmed(text_step("a2", "done")),
    ]);
    let frozen: broca_provider::wire::FrozenRenderConfig =
        serde_json::from_value(exec.provider.render_config.clone().unwrap()).unwrap();
    let recorded = frozen.clone();
    exec.provider.attempt_digest = Some(Arc::new(move |opts| {
        broca_core::render::request_digest_hex(
            &AnthropicMessages.render(&recorded.for_step(opts), opts),
        )
    }));
    let (module, executor) = module_with_executor(exec, true, false).await;
    send_claude(&module, "seed", Some(&first)).await;
    refresh(&module, 1, pending, Some(NOTE)).await;
    module.closed().await;
    let session = module.load().await;
    let cipher = session.head().cipher();
    let runtime = module.registry.store_runtime().unwrap();
    let class = StorageClass::Ordinary;
    let root = class.store_root(&module.dir);
    let mut actor = crate::store_actor::StoreActor::new(
        module.key.clone(),
        session,
        executor.clone(),
        Box::new(runtime.parts_for(class, cipher).clone()),
    )
    .with_deployment_storage(runtime.backend(class), runtime.deployment_shared(), cipher);
    actor.registry = Some(module.registry.handle());

    let gate = off_actor.then(|| {
        let (entered, waiting) = oneshot::channel();
        let (release, held) = std::sync::mpsc::channel::<()>();
        let gate = std::sync::Mutex::new(Some((entered, held)));
        actor.readers = Some(Arc::new(move || {
            let gate = gate.lock().unwrap().take();
            if let Some((entered, held)) = gate {
                let _ = entered.send(());
                // Dropping the release sender also frees the worker if a test assertion fails.
                let _ = held.recv();
            }
            broca_session_store::backend::LocalBackend::new(root.clone())
        }));
        (waiting, release)
    });

    let (commands, receiver) = mpsc::channel(1);
    let serving = tokio::spawn(actor.serve_with_idle(receiver, None));
    let mut next = request("next");
    next.model = ModelHandle::new("anthropic", "claude-opus-5-5");
    next.principal = Some(core());
    next.tools = None;
    next.policy_allowed = Default::default();
    let (reply, mut send) = oneshot::channel();
    assert!(commands
        .try_send(LineageCmd::Send {
            send: crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(broca_protocol::RunId("next".into())),
                request: Box::new(next),
                kind: crate::RunKind::FreshOrResume,
                key: SendKey::Minted,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: ordered_idle_start.then(|| {
                    Box::new(broca_protocol::DeliveryOrder {
                        modes: vec![broca_protocol::DeliveryMode::IdleStart],
                        dedupe_key: None,
                        expires_at_ms: None,
                        template: None,
                    })
                }),
            },
            reply,
        })
        .is_ok());
    if let Some((waiting, release)) = gate {
        tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, waiting)
            .await
            .expect("the preview reaches the pinned reader")
            .unwrap();
        let (reply, head) = oneshot::channel();
        assert!(commands
            .try_send(LineageCmd::StoreRead {
                request: Box::new(StoreReadRequest::Head),
                reply,
            })
            .is_ok());
        let head = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, head)
            .await
            .expect("the head read answers while the preview is still held")
            .unwrap();
        let StoreReadOutcome::Served(head) = head else {
            panic!("expected a head")
        };
        let StoreReadReply::Head(Ok(head)) = *head else {
            panic!("expected the durable head")
        };
        assert_eq!(head.reply.last_run_state.unwrap().run_id, "seed");
        assert!(matches!(
            send.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));

        let (reply, mut flush) = oneshot::channel();
        assert!(commands
            .try_send(LineageCmd::SessionFlushPrefix {
                send_id: "after-next".into(),
                reply
            })
            .is_ok());
        let (reply, mut after_flush) = oneshot::channel();
        // The channel has one slot: admitting this status proves the actor took the flush.
        tokio::time::timeout(
            broca_test_support::EVENT_HANG_GUARD,
            commands.send(LineageCmd::Status { reply }),
        )
        .await
        .expect("the actor takes the later mutation from its mailbox")
        .expect("the actor is still open");
        assert!(matches!(
            flush.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert!(matches!(
            after_flush.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        release.send(()).unwrap();
        let outcome = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, flush)
            .await
            .expect("the actor drains the deferred mutation")
            .unwrap();
        assert!(
            matches!(outcome, SessionFlushPrefixOutcome::Flushed { .. }),
            "{outcome:?}"
        );
        assert!(matches!(send.try_recv(), Ok(SendOutcome::Active { .. })));
    } else {
        let outcome = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, send)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    }
    broca_test_support::wait_until("the fresh run renders", || async {
        (executor.provider.inner.calls().len() == 2)
            .then_some(())
            .ok_or_else(|| "no fresh request".into())
    })
    .await;
    let calls = executor.provider.inner.calls();
    let bytes = AnthropicMessages.render(&frozen.for_step(&calls[1]), &calls[1]);

    drop(commands);
    let session = serving.await.unwrap();
    let records = session.open_log_records().await.unwrap();
    let start = records
        .iter()
        .find(|(_, record)| matches!(record, Record::RunStart(start) if start.run_id == "next"))
        .unwrap()
        .0;
    if off_actor {
        let flush = records.iter().find(|(_, record)| matches!(record, Record::PrefixFlush(flush) if flush.send_id == "after-next")).unwrap().0;
        assert!(
            start < flush,
            "RunStart must be durable before the later prefix flush"
        );
    }
    let applied = records.into_iter().find_map(|(_, record)| match record {
        Record::RefreshApplied(applied) => Some((applied.generation, applied.applied_by)),
        _ => None,
    });
    (bytes, applied)
}

#[tokio::test]
async fn run_start_rides_a_later_history_edit_on_its_first_marker() {
    history_edit_with_marker(Some("r2"), false, Some(2)).await;
}

#[tokio::test]
async fn run_start_keeps_the_plan_waiting_when_its_marker_precedes_the_edit() {
    let conservative = history_edit_with_marker(Some("r2"), false, None).await;
    let exact = history_edit_with_marker(Some("r2"), false, Some(0)).await;
    assert_eq!(
        exact, conservative,
        "a non-riding run sends unchanged bytes"
    );
}

#[tokio::test]
async fn six_hours_do_not_force_a_pending_plan_to_apply() {
    let first = manifest(&plan("before", &["read"], None, None), "plan-1");
    let pending = manifest(&plan("after", &["read"], None, None), "plan-2");
    let (mut module, executor) = module_with_executor(
        claude(vec![text_step("a1", "ready"), text_step("a3", "done")]),
        true,
        false,
    )
    .await;
    send_claude(&module, "r1", Some(&first)).await;
    refresh(&module, 1, pending, Some(NOTE)).await;
    let session = module.load().await;
    let ops = session.operations();
    assert!(
        ops.last_cache_send.is_none(),
        "this fixture has no cache clock"
    );
    let accepted = ops.plan.as_ref().unwrap().pending_since_ms.unwrap();
    sample_reconcile(&module, "six-hours", "before", "r1").await;
    start_with_writer(
        &module,
        executor.clone(),
        session,
        ModelHandle::new("anthropic", "claude-opus-5-5"),
        Some(accepted + 21_600_001),
    )
    .await;
    if std::env::var_os("BROCA_RIDING_POINT_SAMPLES").is_some() {
        module.registry = open_registry(
            &module.dir,
            executor.clone(),
            Arc::new(Form(true, false.into())),
            "sample-leases",
        )
        .await;
    }
    sample_reconcile(&module, "six-hours", "after", "r3").await;

    assert!(!records(&module)
        .await
        .iter()
        .any(|record| matches!(record, Record::RefreshApplied(_))));
    let calls = executor.provider.inner.calls();
    let visible = shown(&calls[1]);
    assert!(visible
        .iter()
        .any(|(role, turn, text)| *role == Role::System && !turn && text == "before"));
    assert!(visible
        .iter()
        .any(|(role, turn, text)| *role == Role::System && *turn && text == NOTE));
}

async fn history_edit_at_run_start(drop_turn: Option<&str>, restart: bool) {
    let first = drop_turn == Some("r1");
    let body = if first {
        AttemptBody::Canonical
    } else {
        AttemptBody::Placeholder
    };
    history_edit(drop_turn, restart, None, body, first).await;
}

async fn history_edit_with_marker(
    drop_turn: Option<&str>,
    restart: bool,
    marker: Option<usize>,
) -> Vec<u8> {
    history_edit(
        drop_turn,
        restart,
        marker,
        AttemptBody::Placeholder,
        marker == Some(2),
    )
    .await
}

#[derive(Clone, Copy)]
enum AttemptBody {
    Placeholder,
    Canonical,
    EditedRetry,
}

#[tokio::test]
async fn an_unsent_model_start_does_not_invalidate_the_last_sent_cache() {
    assert!(!plan_after_last_send(LastSend::UnsentOtherModel).await);
}

#[tokio::test]
async fn the_last_sent_fallback_route_counts_even_with_the_same_run_start_model() {
    assert!(plan_after_last_send(LastSend::Fallback).await);
}

#[tokio::test]
async fn an_unsent_scoped_start_does_not_replace_the_sent_surface() {
    assert!(!plan_after_last_send(LastSend::UnsentScoped).await);
}

#[tokio::test]
async fn cached_history_uses_the_render_refrozen_and_downgraded_at_send() {
    assert!(!plan_after_last_send(LastSend::RefrozenDowngrade).await);
}

#[tokio::test]
async fn late_wire_comparison_ignores_a_cancelled_unsent_route() {
    assert!(!plan_after_last_send(LastSend::LateWire).await);
}

#[derive(Clone, Copy)]
enum LastSend {
    UnsentOtherModel,
    Fallback,
    UnsentScoped,
    RefrozenDowngrade,
    LateWire,
}

async fn plan_after_last_send(case: LastSend) -> bool {
    use broca_provider::wire::{CacheClass, CachePolicy, CacheTtl, MarkerSyntax};
    use broca_session_loop::parts::Parts;
    use broca_session_store::{backend::MemoryBackend, head::SessionTriple};

    let first = manifest(&plan("before", &["read"], None, None), "plan-1");
    let pending = manifest(&plan("after", &["read"], None, None), "plan-2");
    let mut exec = claude(vec![confirmed(text_step("a1", "ready"))]);
    let mut frozen: broca_provider::wire::FrozenRenderConfig =
        serde_json::from_value(exec.provider.render_config.take().unwrap()).unwrap();
    frozen.cache = Some(CachePolicy {
        version: 1,
        class: CacheClass::Markers {
            syntax: MarkerSyntax::AnthropicCacheControl,
            ttl: CacheTtl::FiveMinutes,
            max_breakpoints: 4,
            lookback_blocks: 20,
            tail: None,
            omit_ttl: true,
        },
    });
    exec.provider.render_config = Some(serde_json::to_value(&frozen).unwrap());
    let recorded = frozen.clone();
    exec.provider.attempt_digest = Some(Arc::new(move |opts| {
        broca_core::render::request_digest_hex(
            &AnthropicMessages.render(&recorded.for_step(opts), opts),
        )
    }));
    let (module, executor) = module_with_executor(exec, true, false).await;
    send_claude(&module, "r1", Some(&first)).await;
    refresh(&module, 1, pending, Some(NOTE)).await;
    let calls = executor.provider.inner.calls();
    let refreeze = matches!(case, LastSend::RefrozenDowngrade).then(|| {
        let mut render = serde_json::to_value(&frozen).unwrap();
        render["wire_model_id"] = "refrozen-at-send".into();
        render["structured_output"] = serde_json::json!({
            "mode": "final_text", "name": "result", "schema_jcs": "{\"type\":\"string\"}",
            "enforcement": "enforced", "delivery": "strict",
        });
        render
    });
    let effective = refreeze.as_ref().map(|render| {
        let mut render = render.clone();
        broca_protocol::structured_output::FrozenStructuredOutput::downgrade_render_config(
            &mut render,
        );
        assert_eq!(render["structured_output"]["delivery"], "unconstrained");
        render
    });
    let sent = effective
        .as_ref()
        .map(|render| serde_json::from_value(render.clone()).unwrap());
    let sent = sent.as_ref().unwrap_or(&frozen);
    let body = AnthropicMessages.render(&sent.for_step(&calls[0]), &calls[0]);
    let shape =
        broca_provider::cache_evidence::request_shape::from_body(frozen.family_id, &body).unwrap();
    assert!(
        !shape.markers.is_empty(),
        "the previous request cached history"
    );

    let original = module.load().await;
    let runtime = module.registry.store_runtime().unwrap();
    let mut parts = runtime
        .parts_for(
            broca_records::session_storage::StorageClass::Ordinary,
            original.head().cipher(),
        )
        .clone();
    let mut records: Vec<_> = original
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .collect();
    let last = records
        .iter_mut()
        .find_map(|record| match record {
            Record::Attempt(attempt) if attempt.sent_at_ms.is_some() => Some(attempt),
            _ => None,
        })
        .unwrap();
    assert_eq!(last.run_id, "r1");
    let model = ModelHandle::new("anthropic", "claude-opus-5-5");
    let other = ModelHandle::new("anthropic", "claude-sonnet-4-6");
    if let Some(render_config) = refreeze {
        use broca_session_store::record::{ConfigRefrozen, StructuredDowngraded};
        use sha2::Digest as _;
        last.request_body_sha256 =
            broca_session_store::codec::Digest(sha2::Sha256::digest(&body).into());
        last.request_body_len = body.len() as u64;
        let at = records
            .iter()
            .position(|record| matches!(record, Record::Attempt(_)))
            .unwrap();
        records.splice(
            at..at,
            [
                Record::ConfigRefrozen(ConfigRefrozen {
                    run_id: "r1".into(),
                    ts_ms: None,
                    renderer_version: frozen.renderer_version,
                    render_config,
                    context_limit: None,
                }),
                Record::StructuredDowngraded(StructuredDowngraded {
                    run_id: "r1".into(),
                }),
            ],
        );
        let send = at + 2;
        records.insert(
            send + 1,
            Record::ConfigRefrozen(ConfigRefrozen {
                run_id: "r1".into(),
                ts_ms: None,
                renderer_version: frozen.renderer_version,
                render_config: serde_json::to_value(&frozen).unwrap(),
                context_limit: None,
            }),
        );
    }
    if matches!(case, LastSend::Fallback) {
        let Record::Attempt(attempt) = records
            .iter_mut()
            .find(|record| matches!(record, Record::Attempt(_)))
            .unwrap()
        else {
            unreachable!()
        };
        attempt.telemetry = Some(serde_json::json!({"routed_model":other}).into());
    } else {
        let Record::RunStart(mut start) = records
            .iter()
            .find(|r| matches!(r, Record::RunStart(_)))
            .unwrap()
            .clone()
        else {
            unreachable!()
        };
        start.run_id = "cancelled".into();
        start.send_id = None;
        start.submission_id = None;
        if matches!(case, LastSend::UnsentOtherModel | LastSend::LateWire) {
            start.model = other;
            let mut unsent = frozen.clone();
            unsent.wire_model_id = start.model.model_id.clone();
            let render = start
                .setup
                .iter_mut()
                .find(|part| part.kind == broca_session_store::record::PartKind::RenderConfig)
                .unwrap();
            *render = parts
                .put(
                    broca_session_store::record::PartKind::RenderConfig,
                    &serde_json::to_value(unsent).unwrap(),
                )
                .unwrap();
            start.render_identity = None;
        } else {
            let tools = start
                .setup
                .iter_mut()
                .find(|part| part.kind == broca_session_store::record::PartKind::Tools)
                .unwrap();
            let mut scoped_tool = calls[0].tools[0].clone();
            scoped_tool.name = "scoped_tool".into();
            *tools = parts
                .put(
                    broca_session_store::record::PartKind::Tools,
                    &serde_json::json!([scoped_tool]),
                )
                .unwrap();
            start.scope =
                Some(serde_json::json!({"owner":core(), "ref":"scoped-only", "scope_epoch":1}));
        }
        // The intermediate run was started and cancelled without a model attempt.
        let (mut input, mut facts) = records
            .windows(2)
            .find_map(|pair| match pair {
                [Record::Input(input), Record::EntryFacts(facts)]
                    if input.message.role == Role::User =>
                {
                    Some((input.clone(), facts.clone()))
                }
                _ => None,
            })
            .expect("the first run placed its input");
        input.run_id = "cancelled".into();
        input.submission_id = None;
        let placed_facts = Arc::make_mut(&mut facts);
        placed_facts.run_id = Some("cancelled".into());
        placed_facts.ordinal = original.conversation().placed + 1;
        placed_facts.mid = "cancelled-input".into();
        let before_refresh = records
            .iter()
            .position(|record| matches!(record, Record::SessionRefresh(_)))
            .unwrap();
        records.splice(
            before_refresh..before_refresh,
            [
                Record::RunStart(start),
                Record::Input(input),
                Record::EntryFacts(facts),
                Record::RunEnd(broca_session_store::record::RunEnd {
                    run_id: "cancelled".into(),
                    reason: broca_protocol::RunFinishReason::Cancelled,
                    usage: None,
                    ts_ms: None,
                    retries_used: 0,
                    interrupt_reason: None,
                    error: None,
                }),
            ],
        );
    }
    let mut copied = broca_session_store::session::Session::create(
        MemoryBackend::default(),
        original.address().clone(),
        SessionTriple {
            project_root: module.key.project_root.to_string_lossy().into_owned(),
            harness: module.key.harness.clone(),
            session: module.key.session.clone(),
        },
        &broca_session_store::keys::DeploymentKey::new(1, &[7; 32]),
        true,
    )
    .await
    .unwrap();
    copied.append(&records, true).await.unwrap();
    let mut actor =
        crate::store_actor::StoreActor::new(module.key.clone(), copied, executor, Box::new(parts))
            .with_clock(Arc::new(|| 10));
    if matches!(case, LastSend::LateWire) {
        assert_eq!(
            actor.late_note_apply().await.wire_model_id.as_deref(),
            Some(frozen.wire_model_id.as_str())
        );
    }
    if matches!(case, LastSend::UnsentScoped | LastSend::RefrozenDowngrade) {
        let last = actor.last_send().await.unwrap().unwrap();
        let digest = broca_core::render::request_digest_hex(&body);
        let replay = actor
            .replay_shape_request(&last.attempt, &digest)
            .await
            .unwrap();
        if let Some(expected) = &effective {
            assert_eq!(&replay.request.config.frozen_render_config, expected);
            assert_eq!(
                broca_provider::cache_evidence::request_shape::from_recorded(&replay.request)
                    .unwrap(),
                shape,
            );
        }
        let (candidate, _, _) = broca_session_loop::run::next_history_request(
            &actor.session,
            &actor.parts,
            &actor.key,
            None,
            Some((&replay.request).into()),
        )
        .await
        .unwrap();
        assert_eq!(candidate.tools, calls[0].tools);
        actor.request_shapes.remember(digest, Arc::new(shape));
        let input = &request("r3").input;
        let mut replayed = crate::store_actor::send_preview::SendPhases::default();
        let cold = actor
            .compare_send_history(&last, 1, input, None, &mut replayed)
            .await;
        assert_eq!(replayed.preview.history.request_replays, 1);
        let mut cached = crate::store_actor::send_preview::SendPhases::default();
        let warm = actor
            .compare_send_history(&last, 1, input, None, &mut cached)
            .await;
        assert_eq!(cold, warm);
        assert_eq!(cached.preview.history.request_replays, 0);
    }
    actor
        .run_plan(
            &model,
            None,
            false,
            &request("r3").input,
            None,
            &mut crate::store_actor::send_preview::SendPhases::default(),
        )
        .await
        .unwrap()
        .1
        .is_some()
}

async fn history_edit(
    drop_turn: Option<&str>,
    restart: bool,
    marker: Option<usize>,
    attempt_body: AttemptBody,
    should_apply: bool,
) -> Vec<u8> {
    use broca_core::compaction_v2::{
        protocol::view::{Edit, EditOp, View},
        received::ReceivedView,
    };
    use broca_session_store::record::ViewApplied;

    let first = compacted("before", &["read"], "plan-1");
    let pending = compacted("after", &["read"], "plan-2");
    let mut exec = claude(vec![
        confirmed(text_step("a1", "first reply")),
        confirmed(text_step("a2", "second reply")),
        confirmed(text_step("a3", "done")),
    ]);
    if !matches!(attempt_body, AttemptBody::Placeholder) {
        let frozen: broca_provider::wire::FrozenRenderConfig =
            serde_json::from_value(exec.provider.render_config.clone().unwrap()).unwrap();
        exec.provider.attempt_digest = Some(Arc::new(move |opts| {
            let mut body = AnthropicMessages.render(&frozen.for_step(opts), opts);
            if matches!(attempt_body, AttemptBody::EditedRetry)
                && opts
                    .step_context
                    .as_ref()
                    .is_some_and(|step| step.run_id == "r2")
            {
                // A credited retry can edit the refused request before it sends it. Replay
                // has the recorded digest, but not the edited body.
                let mut edited: serde_json::Value = serde_json::from_slice(&body).unwrap();
                edited["messages"]
                    .as_array_mut()
                    .unwrap()
                    .push(serde_json::json!({"role":"assistant", "content":"retry prefix"}));
                body = serde_json::to_vec(&edited).unwrap();
            }
            broca_core::render::request_digest_hex(&body)
        }));
    }
    exec.planes.compaction = Some(Arc::new(Compactor));
    let form = Arc::new(Form(true, false.into()));
    let (mut module, executor) = module_with_form(exec, form.clone()).await;
    send_limited(&module, "r1", Some(&first)).await;
    send_limited(&module, "r2", None).await;
    refresh(&module, 1, pending, Some(NOTE)).await;

    let mut session = module.load().await;
    let before = session.last_request_history().unwrap();
    if let Some(turn) = drop_turn {
        let entry = session
            .entries(1, 4)
            .await
            .unwrap()
            .into_iter()
            .find(|entry| {
                entry.message.role == Role::User
                    && entry.message.content.iter().any(|block| {
                        matches!(block, broca_protocol::ContentBlock::Text { text } if text.as_ref() == turn)
                    })
            })
            .expect("the edited turn is in the request history");
        let mid = entry.state.facts.unwrap().mid.clone();
        let edit = Edit::new(1, EditOp::Drop { mid, part: None });
        let view = ReceivedView::from(View::seal(1, vec![edit]));
        let applied = Record::ViewApplied(ViewApplied {
            step_id: 1,
            version: view.view().version,
            checksum: view.view().checksum.to_string(),
            head_kept: Some(turn != "r1"),
        });
        session
            .append(
                &[
                    broca_session_loop::compaction::view_record(None, &view, None).unwrap(),
                    applied,
                ],
                true,
            )
            .await
            .unwrap();
    }
    if restart {
        if matches!(attempt_body, AttemptBody::EditedRetry) {
            let parts = module
                .registry
                .store_runtime()
                .unwrap()
                .parts_for(
                    broca_records::session_storage::StorageClass::Ordinary,
                    session.head().cipher(),
                )
                .clone();
            let mut actor = crate::store_actor::StoreActor::new(
                module.key.clone(),
                session,
                executor.clone(),
                Box::new(parts),
            );
            let last = actor.last_send().await.unwrap().unwrap();
            assert_eq!(last.attempt.run_id, "r2");
            let digest = broca_session_store::codec::hex(&last.attempt.request_body_sha256.0);
            for _ in 0..2 {
                let mut phases = Default::default();
                assert!(
                    !actor
                        .compare_send_history(&last, 1, &request("r3").input, None, &mut phases)
                        .await
                );
                assert_eq!(phases.preview.history.request_replays, 1);
                assert!(actor.request_shapes.get(&digest).is_none());
            }
        } else {
            drop(session);
        }
        assert_eq!(module.load().await.last_request_history(), Some(before));
        module.registry =
            open_registry(&module.dir, executor.clone(), form, "restart-leases").await;
        send_limited(&module, "r3", None).await;
    } else {
        let capture = marker.map(|marker| {
            let frozen =
                serde_json::from_value(executor.provider.render_config.clone().unwrap()).unwrap();
            let calls = executor.provider.inner.calls();
            let mut body = AnthropicMessages.shape(&frozen, &calls[1]);
            let rows = body["messages"].as_array_mut().unwrap();
            for row in rows.iter_mut() {
                for part in row["content"].as_array_mut().unwrap() {
                    part.as_object_mut().unwrap().remove("cache_control");
                }
            }
            rows[marker]["content"][0]["cache_control"] = serde_json::json!({"type":"ephemeral"});
            let bytes = serde_json::to_vec(&body).unwrap();
            Arc::new(
                broca_provider::cache_evidence::request_shape::from_body(frozen.family_id, &bytes)
                    .unwrap(),
            )
        });
        start_with_writer_using_shape(
            &module,
            executor.clone(),
            session,
            ModelHandle::new("anthropic", "claude-opus-5-5"),
            None,
            capture,
        )
        .await;
    }

    let calls = executor.provider.inner.calls();
    assert_eq!(calls.len(), 3);
    let previous = shown(&calls[1]);
    let candidate = shown(&calls[2]);
    for turn in ["r1", "r2"] {
        assert!(
            previous.iter().any(|(_, _, text)| text.ends_with(turn)),
            "{previous:?}"
        );
        assert_eq!(
            candidate.iter().any(|(_, _, text)| text.ends_with(turn)),
            drop_turn != Some(turn),
            "the view's treatment of {turn}"
        );
    }
    let applied = records(&module)
        .await
        .into_iter()
        .find_map(|record| match record {
            Record::RefreshApplied(applied) => {
                Some((applied.generation, applied.applied_by, applied.reason))
            }
            _ => None,
        });
    assert_eq!(applied, should_apply.then(|| (1, "fold".into(), None)));
    assert!(candidate.iter().any(|(role, turn, text)| {
        *role == Role::System && !*turn && text == if should_apply { "after" } else { "before" }
    }));
    assert_eq!(
        candidate.iter().any(|(_, _, text)| text == NOTE),
        !should_apply
    );
    let frozen = serde_json::from_value(executor.provider.render_config.clone().unwrap()).unwrap();
    AnthropicMessages.render(&frozen, &calls[2])
}

pub(super) async fn start_with_writer(
    module: &Module,
    executor: Arc<LoopExecutor>,
    session: broca_session_store::session::Session<broca_session_store::backend::LocalBackend>,
    model: ModelHandle,
    now_ms: Option<u64>,
) {
    start_with_writer_using_shape(module, executor, session, model, now_ms, None).await;
}

async fn start_with_writer_using_shape(
    module: &Module,
    executor: Arc<LoopExecutor>,
    session: broca_session_store::session::Session<broca_session_store::backend::LocalBackend>,
    model: ModelHandle,
    now_ms: Option<u64>,
    shape: Option<Arc<broca_core::request_shape::RequestShape>>,
) {
    use crate::actor::{LineageCmd, SendKey};
    use broca_records::session_storage::StorageClass;

    let storage = StorageClass::Ordinary;
    let cipher = session.head().cipher();
    let runtime = module.registry.store_runtime().unwrap();
    let mut actor = crate::store_actor::StoreActor::new(
        module.key.clone(),
        session,
        executor,
        Box::new(runtime.parts_for(storage, cipher).clone()),
    )
    .with_deployment_storage(
        runtime.backend(storage),
        runtime.deployment_shared(),
        cipher,
    );
    if let Some(now_ms) = now_ms {
        actor = actor.with_clock(Arc::new(move || now_ms));
    }
    actor.registry = Some(module.registry.handle());
    if let Some(shape) = shape {
        // The stepped provider fixture records a placeholder digest, not a transport body.
        actor.request_shapes.remember("00".repeat(32), shape);
    }

    let mut req = request("r3");
    req.model = model;
    req.context_limit = Some(200_000);
    req.principal = Some(core());
    req.tools = None;
    req.policy_allowed = Default::default();
    let (reply, answer) = tokio::sync::oneshot::channel();
    let command = LineageCmd::Send {
        send: crate::session_cmd::ActorSend {
            opening_agent_id: None,
            list_wait: Default::default(),
            session_class: None,
            retention: None,
            stop_sequences_named: false,
            conversation_key: None,
            title: None,
            run_id: Some(broca_protocol::RunId("r3".into())),
            request: Box::new(req),
            kind: crate::RunKind::FreshOrResume,
            key: SendKey::Minted,
            skip_materialization: false,
            delivery: broca_protocol::Delivery::Queue,
            plan: Some(Box::new(SendPlan {
                identity: "plan-1".into(),
                manifest: None,
                model_check: None,
            })),
            order: None,
        },
        reply,
    };
    assert!(!actor.handle(command).await);
    let (outcome, _) = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        tokio::join!(answer, actor.run_to_end())
    })
    .await
    .expect("the actor answers the send");
    let outcome = outcome.unwrap();
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
}

#[tokio::test]
async fn a_sealed_anchor_redelivers_the_same_native_note_at_the_next_run_start() {
    use broca_core::compaction_v2::{
        protocol::view::{Edit, EditOp, View},
        received::ReceivedView,
    };
    let first = compacted("before", &["read"], "plan-1");
    let pending = compacted("after", &["read", "search"], "plan-2");
    let mut exec = claude(vec![
        confirmed(text_step("a1", "ready")),
        confirmed(text_step("a2", "noted")),
        text_step("a3", "done"),
    ]);
    exec.planes.compaction = Some(Arc::new(Compactor));
    let (module, executor) = module_with_executor(exec, true, true).await;
    send_limited(&module, "r1", Some(&first)).await;
    refresh(&module, 1, pending.clone(), Some(NOTE)).await;
    send_limited(&module, "r2", None).await;
    let mut session = module.load().await;
    let old = session.operations.plan.as_ref().unwrap().notes[0].clone();
    let entry = session.entries(old.anchor, 1).await.unwrap();
    let through = entry[0].state.facts.as_ref().unwrap().mid.clone();
    let view = ReceivedView::from(View::seal(1, vec![Edit::new(1, EditOp::Cut { through })]));
    session
        .append(
            &[broca_session_loop::compaction::view_record(None, &view, None).unwrap()],
            true,
        )
        .await
        .unwrap();
    drop(session);
    send_limited(&module, "r3", None).await;
    let calls = executor.provider.inner.calls();
    let frozen = serde_json::from_value(executor.provider.render_config.clone().unwrap()).unwrap();
    let (earlier, old_bytes) = note(&AnthropicMessages.shape(&frozen, &calls[1]));
    let sent = AnthropicMessages.shape(&frozen, &calls[2]);
    let (at, bytes) = note(&sent);
    assert!(earlier > 0);
    assert_eq!(at + 1, sent["messages"].as_array().unwrap().len());
    assert_eq!(bytes, old_bytes);
    assert_eq!(names(&calls[2]), ["read"]);
    let session = module.load().await;
    let state = session.operations.plan.as_ref().unwrap();
    assert!(state.pending.is_some());
    assert_eq!(state.notes.len(), 2);
    assert_ne!(state.notes[1].anchor, old.anchor);
    assert_eq!(state.notes[1].notes, old.notes);
}

#[tokio::test]
async fn plan_note_preview_reads_released_window_after_a_seal() {
    preview_after_seal(false).await;
}

#[tokio::test]
async fn plan_note_preview_warns_and_admits_when_storage_cannot_be_read() {
    preview_after_seal(true).await;
}

async fn preview_after_seal(read_fails: bool) {
    use broca_core::compaction_v2::{
        protocol::view::{Edit, EditOp, View},
        received::ReceivedView,
    };
    use broca_records::session_storage::StorageClass;
    use broca_session_loop::Writer;
    use broca_session_store::{
        codec::hex,
        record::{Marker, ViewApplied},
        session::Carry,
    };
    use broca_test_support::LogCapture;
    use tokio::sync::oneshot;

    use crate::actor::{LineageCmd, SendKey};

    let first = compacted("before", &["read"], "plan-1");
    let pending = compacted("after", &["read", "search"], "plan-2");
    let mut exec = claude(vec![
        confirmed(text_step("a1", "ready")),
        confirmed(text_step("a2", "noted")),
        confirmed(text_step("a3", "later reply")),
        text_step("a4", "done"),
    ]);
    exec.planes.compaction = Some(Arc::new(Compactor));
    let (module, executor) = module_with_executor(exec, true, true).await;
    send_limited(&module, "r1", Some(&first)).await;
    refresh(&module, 1, pending, Some(NOTE)).await;
    send_limited(&module, "r2", None).await;
    send_limited(&module, "r3", None).await;

    let mut session = module.load().await;
    let old = session.operations.plan.as_ref().unwrap().notes[0].clone();
    assert_eq!(old.blocks, Some(true));
    assert!(old.anchor > session.conversation.window_start());
    let through = session.entry_mid_at(old.anchor - 1).await.unwrap().unwrap();
    let first_kept_mid = session.entry_mid_at(old.anchor).await.unwrap().unwrap();
    let mid = session.entry_mid_at(old.anchor + 1).await.unwrap().unwrap();
    // The anchor is in the window, but its next visible message will no longer be an
    // assistant reply. Only the real preview can tell that the note needs redelivery.
    let view = ReceivedView::from(View::seal(
        1,
        vec![
            Edit::new(1, EditOp::Cut { through }),
            Edit::new(2, EditOp::Drop { mid, part: None }),
        ],
    ));
    let carried = [
        broca_session_loop::compaction::view_record(None, &view, None).unwrap(),
        Record::ViewApplied(ViewApplied {
            step_id: 1,
            version: view.view().version,
            checksum: view.view().checksum.to_string(),
            head_kept: Some(true),
        }),
    ];
    let marker = Record::Marker(Marker {
        view_version: view.view().version,
        first_kept_mid,
        first_kept_ordinal: old.anchor,
        checkpoint: 0,
        harness: Some(module.key.harness.clone()),
        session: Some(module.key.session.clone()),
    });
    session
        .append(&[carried[0].clone(), carried[1].clone(), marker], true)
        .await
        .unwrap();
    session
        .seal_at_entry(
            old.anchor,
            &Carry {
                records: &carried,
                window_repetition: None,
            },
            0,
        )
        .await
        .unwrap()
        .expect("earlier messages leave the window");
    assert_eq!(session.conversation.window_start(), old.anchor);
    // The last attempt is in sealed history now. A reopened writer cannot prove the previous
    // request's prefix, so the pending change still needs to decide whether to repeat its note.
    drop(session);
    let mut session = module.load().await;
    assert!(session.last_request_history().is_none());
    session.release(&[(old.anchor, vec![0])]);
    assert_eq!(session.conversation.released_ordinals(), [old.anchor]);

    let class = StorageClass::Ordinary;
    let position = session.position();
    let log = class
        .store_root(&module.dir)
        .join("logs")
        .join(broca_core::session_addr(&module.key))
        .join(hex(&position.log.0));
    let cipher = session.head().cipher();
    let runtime = module.registry.store_runtime().unwrap();
    let mut actor = crate::store_actor::StoreActor::new(
        module.key.clone(),
        session,
        executor.clone(),
        Box::new(runtime.parts_for(class, cipher).clone()),
    )
    .with_deployment_storage(runtime.backend(class), runtime.deployment_shared(), cipher);
    actor.registry = Some(module.registry.handle());

    let mut req = request("r4");
    req.model = ModelHandle::new("anthropic", "claude-opus-5-5");
    req.context_limit = Some(200_000);
    req.principal = Some(core());
    req.tools = None;
    req.policy_allowed = Default::default();
    let (reply, answer) = oneshot::channel();
    let command = LineageCmd::Send {
        send: crate::session_cmd::ActorSend {
            opening_agent_id: None,
            list_wait: Default::default(),
            session_class: None,
            retention: None,
            stop_sequences_named: false,
            conversation_key: None,
            title: None,
            run_id: Some(broca_protocol::RunId("r4".into())),
            request: Box::new(req),
            kind: crate::RunKind::FreshOrResume,
            key: SendKey::Minted,
            skip_materialization: false,
            delivery: broca_protocol::Delivery::Queue,
            plan: Some(Box::new(SendPlan {
                identity: "plan-1".into(),
                manifest: None,
                model_check: None,
            })),
            order: None,
        },
        reply,
    };
    // The command decides which note to send before it serves any writes from the run task.
    // Empty the fixture's log only during that decision: even reads on an open handle fail.
    let saved = read_fails.then(|| {
        let bytes = std::fs::read(&log).unwrap();
        std::fs::write(&log, []).unwrap();
        bytes
    });
    let capture = LogCapture::new();
    let stopped = capture.scope_future(actor.handle(command)).await;
    if let Some(bytes) = saved {
        std::fs::write(log, bytes).unwrap();
    }
    assert!(!stopped);
    let outcome = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let (outcome, _) = tokio::join!(answer, actor.run_to_end());
        outcome.unwrap()
    })
    .await
    .expect("the actor answers the send");
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    let warnings: Vec<_> = capture
        .events()
        .into_iter()
        .filter(|event| {
            event
                .message()
                .starts_with("plan-note preview could not read")
        })
        .collect();
    assert_eq!(warnings.len(), usize::from(read_fails), "{warnings:?}");
    if let Some(warning) = warnings.first() {
        assert_eq!(warning.level, tracing::Level::WARN);
        assert!(warning.fields["error"].contains("UnexpectedEof"));
    }

    let plan = actor.session.operations.plan.as_ref().unwrap();
    assert!(plan.pending.is_some());
    assert_eq!(plan.notes.len(), if read_fails { 1 } else { 2 });
    if !read_fails {
        assert!(plan.notes[1].anchor > old.anchor);
        assert_eq!(plan.notes[1].notes, old.notes);
    }
    let calls = executor.provider.inner.calls();
    assert_eq!(calls.len(), 4);
    let frozen = serde_json::from_value(executor.provider.render_config.clone().unwrap()).unwrap();
    let sent = AnthropicMessages.shape(&frozen, &calls[3]);
    assert_eq!(sent["messages"].to_string().contains(NOTE), !read_fails);
}

pub(in crate::store_actor::differential::plan_notes) struct Compactor;

#[async_trait::async_trait]
impl broca_core::CompactionPlane for Compactor {
    async fn setup(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        _: broca_core::compaction_provider::setup::SetupRequest,
    ) -> Result<
        broca_core::compaction_provider::setup::SetupAnswer,
        broca_core::CompactionUnavailable,
    > {
        panic!("the fixture uses the current compaction contract")
    }

    async fn call_v2(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        method: &str,
        _: serde_json::Value,
        _: u64,
    ) -> Result<Box<serde_json::value::RawValue>, broca_core::compaction_v2::runtime::CallError>
    {
        let answer = match method {
            "compaction.setup" => "ready",
            "compaction.notice" => "received",
            "compaction.ride" => "nothing",
            _ => panic!("unexpected method {method}"),
        };
        Ok(serde_json::value::to_raw_value(&serde_json::json!({"answer":answer})).unwrap())
    }
}

pub(in crate::store_actor::differential::plan_notes) async fn send_limited(
    module: &Module,
    run: &str,
    first: Option<&broca_records::record::PlanManifest>,
) {
    let mut req = request(run);
    req.model = ModelHandle::new("anthropic", "claude-opus-5-5");
    req.context_limit = Some(200_000);
    send_request(module, run, first, &mut req).await;
}
