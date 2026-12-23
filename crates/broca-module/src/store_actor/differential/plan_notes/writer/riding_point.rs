use super::*;
use broca_provider::{
    families::AnthropicMessages,
    wire::{CacheClass, CachePolicy, CacheTtl, FrozenRenderConfig, MarkerSyntax, WireFamily},
};
use broca_session_loop::{parts::Parts, Writer as _};
use broca_session_store::record::{PartKind, PartRef};
use std::sync::atomic::{AtomicBool, Ordering};

const TTL_MS: u64 = 300_000;
const SENT_AT: u64 = 1;

#[tokio::test]
async fn an_unmarked_anthropic_prefix_reconciles_at_the_next_run_start() {
    notes_after_anthropic_send(false).await;
}

#[tokio::test]
async fn implicit_anthropic_history_markers_keep_the_notes_pending() {
    notes_after_anthropic_send(true).await;
}

async fn notes_after_anthropic_send(markers: bool) {
    let (module, executor, frozen) = pending_anthropic_notes(markers, false, SENT_AT).await;
    in_place::start_with_writer(
        &module,
        executor.clone(),
        module.load().await,
        ModelHandle::new("anthropic", "claude-opus-5-5"),
        Some(SENT_AT),
    )
    .await;
    let requests = executor.provider.inner.calls();
    let rendered = AnthropicMessages.render(&frozen.for_step(&requests[0]), &requests[0]);
    let old = broca_provider::cache_evidence::request_shape::from_body(frozen.family_id, &rendered)
        .unwrap();
    assert_eq!(!old.markers.is_empty(), markers);
    let applied = records(&module).await.iter().any(|record| matches!(record, Record::RefreshApplied(apply) if apply.generation == 1 && apply.at_step.is_none()));
    assert_eq!(applied, !markers);
    assert_eq!(requests[1].tools.is_empty(), !markers);
    let next = AnthropicMessages.render(&frozen.for_step(&requests[1]), &requests[1]);
    assert_eq!(std::str::from_utf8(&next).unwrap().contains(NOTE), markers);
}

async fn pending_anthropic_notes(
    markers: bool,
    wrong_digest: bool,
    sent_at: u64,
) -> (Module, Arc<LoopExecutor>, FrozenRenderConfig) {
    let plan_for = |system, tools: &[&str], name| {
        let mut plan = plan(system, tools, None, None);
        if !markers {
            plan["cache"] = serde_json::json!({"ttl":"none"});
        }
        manifest(&plan, name)
    };
    let first = plan_for("before", &["read"], "plan-1");
    let next = plan_for("after", &[], "plan-2");
    let mut first_step = confirmed(text_step("a1", "first answer"));
    for event in &mut first_step {
        if let broca_protocol::NormalizedEvent::Control(
            broca_protocol::ProviderControl::AttemptFinished { attempt },
        ) = event
        {
            attempt.sent_at_ms = Some(sent_at);
        }
    }
    let mut exec = claude(vec![first_step, text_step("a2", "second answer")]);
    let mut frozen: FrozenRenderConfig =
        serde_json::from_value(exec.provider.render_config.take().unwrap()).unwrap();
    frozen.cache = markers.then_some(CachePolicy {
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
    let sent = frozen.clone();
    exec.provider.attempt_digest = (!wrong_digest).then(|| {
        Arc::new(move |opts: &broca_protocol::CallOptions| {
            broca_core::render::request_digest_hex(
                &AnthropicMessages.render(&sent.for_step(opts), opts),
            )
        }) as _
    });
    let (module, executor) = module_with_executor(exec, true, true).await;
    send_claude(&module, "r1", Some(&first)).await;
    refresh(&module, 1, next, Some(NOTE)).await;
    (module, executor, frozen)
}

#[tokio::test]
async fn ordered_idle_start_compares_once_and_records_the_same_ride_or_wait() {
    for markers in [false, true] {
        let reused = Box::pin(ordered_start(markers, DrainHistory::Reuse)).await;
        let compared_twice = Box::pin(ordered_start(markers, DrainHistory::CompareAgain)).await;
        assert_eq!(reused, compared_twice);
    }
}

#[tokio::test]
async fn ordered_idle_start_checks_for_new_cache_loss_before_reusing_a_verdict() {
    Box::pin(ordered_start(true, DrainHistory::Flush)).await;
}

#[tokio::test]
async fn ordered_idle_start_compares_a_deterministic_digest_mismatch_once() {
    Box::pin(ordered_start(false, DrainHistory::DigestMismatch)).await;
}

#[tokio::test]
async fn ordered_idle_start_retries_a_transient_history_read_at_drain() {
    Box::pin(ordered_start(false, DrainHistory::TransientRead)).await;
}

#[tokio::test]
async fn ordered_idle_start_after_startup_warming_skips_the_cold_baseline() {
    let warmed = Box::pin(ordered_start(false, DrainHistory::StartupWarm)).await;
    let cold = Box::pin(ordered_start(false, DrainHistory::Reuse)).await;
    assert_eq!(
        warmed, cold,
        "warming changes the riding verdict or request bytes"
    );
}

#[tokio::test]
async fn a_send_preview_joins_a_racing_startup_shape_build() {
    Box::pin(racing_shape_build()).await;
}

enum DrainHistory {
    Reuse,
    CompareAgain,
    Flush,
    DigestMismatch,
    TransientRead,
    StartupWarm,
}

struct FailAdmissionPreviewRead {
    inner: broca_session_loop::parts::SharedParts,
    actor_thread: std::thread::ThreadId,
    failing: Arc<AtomicBool>,
    failed: Arc<AtomicBool>,
}

impl Parts for FailAdmissionPreviewRead {
    fn put(&mut self, kind: PartKind, value: &serde_json::Value) -> Result<PartRef, String> {
        self.inner.put(kind, value)
    }

    fn get(&self, part: &PartRef) -> Result<serde_json::Value, String> {
        if part.kind == PartKind::RenderConfig
            && self.actor_thread != std::thread::current().id()
            && self.failing.load(Ordering::SeqCst)
        {
            self.failed.store(true, Ordering::SeqCst);
            return Err("test: recorded render configuration temporarily unreadable".into());
        }
        self.inner.get(part)
    }
}

async fn ordered_start(markers: bool, history: DrainHistory) -> (Vec<u8>, Vec<Vec<u8>>) {
    use crate::store_actor::{
        send_preview::{OrderedHistory, SendPhases},
        Start, StoreActor,
    };
    let storage = broca_records::session_storage::StorageClass::Ordinary;
    let warm = matches!(history, DrainHistory::StartupWarm);
    let sent_at = if warm {
        broca_core::clock::epoch_millis().unwrap()
    } else {
        SENT_AT
    };
    let (mut module, executor, frozen) = pending_anthropic_notes(
        markers,
        matches!(history, DrainHistory::DigestMismatch),
        sent_at,
    )
    .await;
    if warm {
        module.closed().await;
        crate::store_open::recovery::register_candidate(
            &storage.store_root(&module.dir),
            &broca_session_store::backend::SessionAddr(broca_core::session_addr(&module.key)),
        )
        .unwrap();
        let reboot = open_registry(
            &module.dir,
            executor.clone(),
            Arc::new(Form(true, true.into())),
            "after-restart",
        )
        .await;
        let mut sweep = reboot.recover_store_crash_orphans().await.unwrap();
        if let Some(task) = reboot.start_recovery_shape_warm(&mut sweep) {
            tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, task)
                .await
                .unwrap()
                .unwrap();
        }
        module.registry = reboot;
    }
    let session = module.load().await;
    let runtime = module.registry.store_runtime().unwrap();
    let cipher = session.head().cipher();
    let parts = runtime.parts_for(storage, cipher).clone();
    let failed = Arc::new(AtomicBool::new(false));
    let failing = Arc::new(AtomicBool::new(true));
    let parts: Box<dyn Parts> = if matches!(history, DrainHistory::TransientRead) {
        Box::new(FailAdmissionPreviewRead {
            inner: parts,
            actor_thread: std::thread::current().id(),
            failing: failing.clone(),
            failed: failed.clone(),
        })
    } else {
        Box::new(parts)
    };
    let mut actor = StoreActor::new(module.key.clone(), session, executor.clone(), parts)
        .with_restart_cache(runtime.state_root(), runtime.restart_shapes.clone())
        .with_deployment_storage(
            runtime.backend(storage),
            runtime.deployment_shared(),
            cipher,
        )
        .with_clock(Arc::new(move || sent_at));
    if matches!(history, DrainHistory::TransientRead) {
        actor = actor.with_readers(Arc::new(move || runtime.backend(storage)));
        actor.media_current_now().await;
    }
    actor.registry = Some(module.registry.handle());
    let mut request = request("r3");
    request.model = ModelHandle::new("anthropic", "claude-opus-5-5");
    request.principal = Some(core());
    request.tools = None;
    request.policy_allowed = Default::default();
    let start = Start {
        request,
        run_id: broca_protocol::RunId("r3".into()),
        conversation_key: None,
        one_shot: false,
        title: None,
        send_id: None,
        identity: None,
        sent_by: None,
        manifest: None,
        scope: None,
        session_class: None,
        prepared: Default::default(),
        message_marks: None,
    };
    let order = serde_json::from_value(serde_json::json!({"modes":["idle_start"]})).unwrap();
    let mut phases = SendPhases::default();
    let (mut reply, answer) = tokio::sync::oneshot::channel();
    if matches!(history, DrainHistory::Reuse | DrainHistory::StartupWarm) {
        actor
            .queue_ordered(start, order, Default::default(), reply, None, &mut phases)
            .await;
    } else {
        let submission = actor
            .admit_ordered(
                start,
                order,
                Default::default(),
                &mut reply,
                None,
                &mut phases,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(phases.preview.history.comparisons, 1);
        if matches!(history, DrainHistory::Flush) {
            assert!(matches!(phases.ordered_history, OrderedHistory::Drain(_)));
            assert!(matches!(
                actor
                    .session_flush_prefix("flush-between-admission-and-drain".into())
                    .await,
                crate::actor::SessionFlushPrefixOutcome::Flushed { .. }
            ));
        } else if matches!(history, DrainHistory::CompareAgain) {
            phases.ordered_history = OrderedHistory::Off;
        } else if matches!(history, DrainHistory::TransientRead) {
            failing.store(false, Ordering::SeqCst);
            assert!(
                failed.load(Ordering::SeqCst),
                "admission must encounter the read failure"
            );
            assert_eq!(
                phases.preview.history.candidate.bytes, 0,
                "admission rendered a candidate despite missing baseline evidence"
            );
            assert!(matches!(phases.ordered_history, OrderedHistory::Off));
        }
        actor
            .drain_for(Some((submission, reply)), None, &mut phases)
            .await;
    }
    assert_eq!(
        phases.preview.history.comparisons,
        if matches!(
            history,
            DrainHistory::CompareAgain | DrainHistory::TransientRead
        ) {
            2
        } else {
            1
        }
    );
    if warm {
        assert_eq!(
            phases.preview.history.previous_cold, 0,
            "boot should supply the shape before the send"
        );
        assert_eq!(phases.preview.history.request_replays, 0);
        assert_eq!(phases.preview.history.previous_warm, 1);
    }
    let (outcome, _) = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        tokio::join!(answer, actor.run_to_end())
    })
    .await
    .unwrap();
    assert!(matches!(outcome.unwrap(), SendOutcome::Active { .. }));
    let requests = executor.provider.inner.calls();
    let body = AnthropicMessages.render(&frozen.for_step(&requests[1]), &requests[1]);
    let records = records(&module).await;
    let applied = records.iter().any(|record| matches!(record, Record::RefreshApplied(apply) if apply.generation == 1 && apply.at_step.is_none()));
    assert_eq!(
        applied,
        (!markers && !matches!(history, DrainHistory::DigestMismatch))
            || matches!(history, DrainHistory::Flush)
    );
    let bytes = records
        .iter()
        .filter_map(|record| match record {
            Record::Input(input) if input.run_id != "r1" => {
                Some(serde_json::to_vec(&input.message).unwrap())
            }
            Record::RefreshApplied(apply) => Some(serde_json::to_vec(apply).unwrap()),
            Record::PlanNotes(note) => Some(serde_json::to_vec(note).unwrap()),
            Record::Attempt(attempt) if attempt.run_id != "r1" => {
                Some(attempt.request_body_sha256.0.to_vec())
            }
            _ => None,
        })
        .collect();
    (body, bytes)
}

async fn racing_shape_build() {
    use crate::store_actor::{
        plan_prefix::HistoryPreview, send_preview::HistoryPhases, StoreActor,
    };
    use broca_records::session_storage::StorageClass;
    use broca_session_store::{backend::LocalBackend, session::Session};

    let (module, executor, _) = pending_anthropic_notes(false, false, SENT_AT).await;
    let runtime = module.registry.store_runtime().unwrap();
    let session = module.load().await;
    let parts = runtime
        .parts_for(StorageClass::Ordinary, session.head().cipher())
        .clone();
    let view = Session::view_at(
        runtime.backend(StorageClass::Ordinary),
        session.address().clone(),
        &session.head().triple,
        runtime.deployment(),
        &session.position(),
    )
    .await
    .unwrap();
    let actor = StoreActor::new(
        module.key.clone(),
        session,
        executor,
        Box::new(parts.clone()),
    );
    let last = actor.last_send().await.unwrap().unwrap();
    let reached = Arc::new(tokio::sync::Notify::new());
    let (release, held) = std::sync::mpsc::channel();
    let held = std::sync::Mutex::new(Some(held));
    let readers: Arc<dyn Fn() -> LocalBackend + Send + Sync> = Arc::new({
        let reached = reached.clone();
        move || {
            if let Some(held) = held.lock().unwrap().take() {
                reached.notify_one();
                held.recv_timeout(broca_test_support::EVENT_HANG_GUARD)
                    .unwrap();
            }
            runtime.backend(StorageClass::Ordinary)
        }
    });
    let shapes = actor.request_shapes.clone();
    let key = module.key.clone();
    let warming = last.clone();
    let handle = tokio::runtime::Handle::current();
    let task = tokio::task::spawn_blocking(move || {
        handle.block_on(async move {
            let media =
                crate::store_media::SessionIndex::new::<_, LocalBackend>(&view, None).for_run();
            let reader = HistoryPreview {
                session: &view,
                key: &key,
                parts: &parts,
                readers: Some(&readers),
                media,
                media_snapshot: None,
                request_shapes: &shapes,
                restart_shapes: None,
            };
            let mut phases = HistoryPhases::default();
            Box::pin(reader.cold_previous(
                &warming.attempt,
                warming.replay_seq,
                &warming.digest(),
                &mut phases,
            ))
            .await
            .unwrap();
            phases
        })
    });
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, reached.notified())
        .await
        .unwrap();
    let mut phases = HistoryPhases::default();
    let reader = actor.history_preview();
    let mut compare =
        Box::pin(reader.exact_history_ride(&last.attempt, last.replay_seq, &[], &mut phases));
    let first = futures::poll!(&mut compare);
    release.send(()).unwrap();
    let built = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, task)
        .await
        .unwrap()
        .unwrap();
    assert!(
        first.is_pending(),
        "the send compared without waiting for the warm build"
    );
    assert!(compare.await.unwrap());
    assert_eq!(built.previous_cold, 1);
    assert_eq!(phases.previous_cold, 0);
    assert_eq!(phases.previous_warm, 1);
    assert_eq!(phases.request_replays, 0);
}

enum Lifetime {
    Reported,
    Unreported,
    Implicit,
    LegacyFallback(CacheTtl),
    ClientFallback(Option<CacheTtl>),
}

#[tokio::test]
async fn a_reported_cache_lapse_reconciles_the_pending_plan() {
    cache_lapse(Lifetime::Reported, SENT_AT + TTL_MS + 1, None, true, true).await;
}

#[tokio::test]
async fn on_next_view_applies_on_a_reported_cache_lapse_without_a_view() {
    cache_lapse_for_policy(
        Lifetime::Reported,
        SENT_AT + TTL_MS + 1,
        None,
        true,
        false,
        true,
    )
    .await;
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
async fn a_reported_lapse_including_the_legacy_fallback_reconciles_the_pending_plan() {
    cache_lapse(
        Lifetime::LegacyFallback(CacheTtl::OneHour),
        SENT_AT + 3_600_001,
        None,
        true,
        false,
    )
    .await;
}

#[tokio::test]
async fn a_reported_lapse_waits_for_the_longest_frozen_client_fallback_lifetime() {
    for (elapsed, apply) in [(3_600_000, false), (3_600_001, true)] {
        cache_lapse(
            Lifetime::ClientFallback(Some(CacheTtl::OneHour)),
            SENT_AT + elapsed,
            None,
            apply,
            false,
        )
        .await;
    }
}

#[tokio::test]
async fn a_client_fallback_without_a_reported_lifetime_cannot_prove_a_lapse() {
    cache_lapse(Lifetime::ClientFallback(None), u64::MAX, None, false, false).await;
}

#[tokio::test]
async fn a_refrozen_hour_cache_is_still_live_six_minutes_after_its_send() {
    use broca_provider::wire::{CacheClass, CachePolicy, CacheTtl, MarkerSyntax};
    use broca_session_store::{
        backend::MemoryBackend,
        codec::Digest,
        head::SessionTriple,
        record::{ConfigRefrozen, Warmed},
        session::Session,
    };

    let first = manifest(&plan("before", &["read"], None, None), "plan-1");
    let model = ModelHandle::new("bedrock", "claude-opus-5-5");
    let config = |ttl| {
        let mut frozen = broca_provider::families::bedrock_frozen_config("claude-opus-5-5");
        frozen.cache = Some(CachePolicy {
            version: 1,
            class: CacheClass::Markers {
                syntax: MarkerSyntax::BedrockCachePoint,
                ttl,
                max_breakpoints: 4,
                lookback_blocks: 20,
                tail: None,
                omit_ttl: false,
            },
        });
        frozen
    };
    let mut exec = executor(vec![confirmed(text_step("a1", "ready"))], None);
    exec.provider.render_config =
        Some(serde_json::to_value(config(CacheTtl::FiveMinutes)).unwrap());
    let (module, executor) = module_with_executor(exec, false, false).await;
    let mut req = request("r1");
    req.model = model.clone();
    send_request(&module, "r1", Some(&first), &mut req).await;
    let original = module.load().await;
    let parts = module
        .registry
        .store_runtime()
        .unwrap()
        .parts_for(
            broca_records::session_storage::StorageClass::Ordinary,
            original.head().cipher(),
        )
        .clone();
    let mut log = records(&module).await;
    let attempt_at = log.iter().position(|record| matches!(record, Record::Attempt(attempt) if attempt.sent_at_ms == Some(SENT_AT))).unwrap();
    let Record::Attempt(attempt) = &log[attempt_at] else {
        unreachable!()
    };
    let request_body_sha256 = attempt.request_body_sha256;
    let refreeze = |ttl| {
        let frozen = config(ttl);
        Record::ConfigRefrozen(ConfigRefrozen {
            run_id: "r1".into(),
            ts_ms: None,
            renderer_version: frozen.renderer_version,
            render_config: serde_json::to_value(frozen).unwrap(),
            context_limit: None,
        })
    };
    log.insert(attempt_at, refreeze(CacheTtl::OneHour));
    // A later config does not replace the config of the request that already touched the cache.
    log.insert(attempt_at + 2, refreeze(CacheTtl::FiveMinutes));
    let mut session = Session::create(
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
    session.append(&log, true).await.unwrap();
    let mut actor =
        crate::store_actor::StoreActor::new(module.key.clone(), session, executor, Box::new(parts));
    let send = actor.session.operations().last_cache_send.as_ref();
    assert_eq!(send.unwrap().sent_at_ms, SENT_AT);
    assert!(
        !actor
            .reported_cache_lapsed(send, &model, SENT_AT + 360_000)
            .await
    );
    assert!(
        actor
            .reported_cache_lapsed(send, &model, SENT_AT + 3_600_001)
            .await
    );
    let warm_at = SENT_AT + 1_000;
    actor
        .session
        .append(
            &[Record::Warmed(Warmed {
                run_id: "r1".into(),
                step_id: 1,
                trigger: None,
                request_body_sha256,
                warm_body_sha256: Digest([2; 32]),
                usage: Default::default(),
                served_account_ref: None,
                sent_at_ms: warm_at,
                ttl_ms: Some(3_600_000),
                expires_at_ms: Some(warm_at + 3_600_000),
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
    let warm = actor.session.operations().last_cache_send.as_ref();
    assert_eq!(warm.unwrap().sent_at_ms, warm_at);
    assert!(
        !actor
            .reported_cache_lapsed(warm, &model, warm_at + 3_600_000)
            .await
    );
    assert!(
        actor
            .reported_cache_lapsed(warm, &model, warm_at + 3_600_001)
            .await
    );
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
    wire_model_change_reconciles(false).await;
}

#[tokio::test]
async fn on_next_view_applies_on_late_wire_model_change() {
    wire_model_change_reconciles(true).await;
}

async fn wire_model_change_reconciles(next_view: bool) {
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
    let next = openai_chat_frozen_config("gpt-5");
    *executor.next_render_config.lock().unwrap() = Some(serde_json::to_value(next).unwrap());
    if next_view {
        let mut session = module.load().await;
        on_next_view::store_next_view(&module, &mut session, &pending).await;
        in_place::start_with_writer(
            &module,
            executor.clone(),
            session,
            ModelHandle::new("openai", "gpt-6-luna"),
            None,
        )
        .await;
        assert!(records(&module).await.iter().any(|record| matches!(record,
            Record::RefreshApplied(apply) if apply.reason.as_deref() == Some("next_view")
        )));
    } else {
        refresh(&module, 1, pending, Some(NOTE)).await;
        send_on_same_model(&module, "r2", None).await;
    }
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
    cache_lapse_for_policy(lifetime, now, warm_at, apply, capture, false).await;
}

async fn cache_lapse_for_policy(
    lifetime: Lifetime,
    now: u64,
    warm_at: Option<u64>,
    apply: bool,
    capture: bool,
    next_view: bool,
) {
    use broca_provider::{
        families::anthropic_frozen_config,
        wire::{RefusalFallbackConfig, RefusalFallbackPlan, RefusalFallbackRoute},
    };

    let first = manifest(&plan("before", &["read"], None, None), "plan-1");
    let pending = manifest(&plan("after", &["read"], None, None), "plan-2");
    let with_fallback = matches!(
        lifetime,
        Lifetime::LegacyFallback(_) | Lifetime::ClientFallback(_)
    );
    let (model, mut frozen) = if with_fallback {
        (
            ModelHandle::new("anthropic", "claude-opus-5-5"),
            anthropic_frozen_config("claude-opus-5-5"),
        )
    } else if matches!(lifetime, Lifetime::Implicit) {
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
    let cache = |syntax, ttl| CachePolicy {
        version: 1,
        class: CacheClass::Markers {
            syntax,
            ttl,
            max_breakpoints: 4,
            lookback_blocks: 20,
            tail: None,
            omit_ttl: false,
        },
    };
    frozen.cache = if with_fallback {
        let primary_ttl = match lifetime {
            Lifetime::LegacyFallback(ttl) => ttl,
            _ => CacheTtl::FiveMinutes,
        };
        let policy = |ttl| cache(MarkerSyntax::AnthropicCacheControl, ttl);
        let mut fallback = anthropic_frozen_config("claude-opus-4-5");
        fallback.cache = match lifetime {
            Lifetime::LegacyFallback(ttl) => Some(policy(ttl)),
            Lifetime::ClientFallback(ttl) => ttl.map(policy),
            _ => unreachable!(),
        };
        let target = RefusalFallbackConfig {
            model: ModelHandle::new("anthropic", "claude-opus-4-5"),
            context_limit: None,
            frozen: fallback,
        };
        if matches!(lifetime, Lifetime::LegacyFallback(_)) {
            frozen.refusal_fallback = Some(Box::new(target));
        } else {
            frozen.refusal_fallback_plan = Some(Box::new(RefusalFallbackPlan {
                routes: vec![RefusalFallbackRoute {
                    category: "safety".into(),
                    targets: vec![target.model.model_id.clone()],
                }],
                targets: vec![target],
            }));
        }
        Some(policy(primary_ttl))
    } else {
        matches!(lifetime, Lifetime::Reported)
            .then(|| cache(MarkerSyntax::BedrockCachePoint, CacheTtl::FiveMinutes))
    };
    let mut exec = executor(
        vec![confirmed(text_step("a1", "ready")), text_step("a3", "done")],
        None,
    );
    exec.provider.render_config = Some(serde_json::to_value(frozen).unwrap());
    let (mut module, executor) = module_with_executor(exec, false, false).await;
    let mut req = request("r1");
    req.model = model.clone();
    send_request(&module, "r1", Some(&first), &mut req).await;
    if !next_view {
        refresh(&module, 1, pending.clone(), Some(NOTE)).await;
    }

    let mut session = module.load().await;
    if next_view {
        on_next_view::store_next_view(&module, &mut session, &pending).await;
    }
    let cache_send = session.operations().last_cache_send.as_ref().unwrap();
    assert_eq!(cache_send.sent_at_ms, SENT_AT);
    if !with_fallback {
        assert_eq!(
            cache_send.requested_ttl_ms, None,
            "the fixture does not carry a first-party cache-expired proof"
        );
    }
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
            Record::RefreshApplied(applied) => Some((
                applied.generation,
                applied.applied_by,
                applied.at_step,
                applied.reason,
            )),
            _ => None,
        });
    assert_eq!(
        applied,
        apply.then(|| (
            1,
            "fold".to_owned(),
            None,
            next_view.then(|| "next_view".into())
        ))
    );
    let requests = executor.provider.inner.calls();
    let expected = if apply { "after" } else { "before" };
    assert!(shown(&requests[1])
        .iter()
        .any(|(role, turn, text)| *role == Role::System && !turn && text == expected));
}
