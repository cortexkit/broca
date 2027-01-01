//! Idle maintenance uses the recorded real request and durable warm spend across actor eviction.

use super::*;
use broca_session_loop::writer::Writer as _;
use std::sync::atomic::{AtomicU64, Ordering};

mod account_move;
mod billing_recovery;
mod credits;
mod harness_freeze;
mod held;
mod manual;
mod overtaken;
mod restore_boundary;
mod terminal_quarantine;

cipher_tests!(
    idle_head_uses_hour_lifetime_and_stops_at_durable_cap,
    idle_warm_rebuilds_after_restart_without_changing_prompt_state,
    idle_warm_failure_and_no_cache_read_stop,
    an_idle_warm_held_back_ends_warming_without_a_report,
    extra_spending_skipped_idle_warm_rearms_without_recording_a_refresh,
    idle_warm_follows_the_frozen_warming_not_the_class,
    idle_real_run_cancels_timer_and_end_rearms,
    tool_waits_stops_at_run_end,
    planless_run_inherits_recorded_tool_waits,
);

async fn head(
    side: &super::super::Side,
    cipher: Cipher,
    executor: Arc<Warming>,
    history: Converted,
    clock: Arc<AtomicU64>,
) -> StoreActor<LocalBackend> {
    reopened(side, history, cipher, executor)
        .await
        .with_clock(Arc::new(move || clock.load(Ordering::SeqCst)))
}

async fn warm(actor: &mut StoreActor<LocalBackend>) -> crate::actor::WarmOutcome {
    let (reply, result) = tokio::sync::oneshot::channel();
    actor.warm(None, reply, true).await;
    finish_media(actor).await;
    if let Some(pending) = actor.warm.as_mut() {
        let sent = (&mut pending.task).await;
        actor.finish_warm(sent).await;
    }
    result.await.unwrap()
}

fn finished_tool_waits() -> Converted {
    let mut history = converted("finished-head");
    for record in &mut history.records {
        if let Record::RunStart(start) = record {
            start.keep_warm = Some(json!("tool_waits"));
        }
    }
    history
}

async fn tool_waits_stops_at_run_end(cipher: Cipher) {
    let side = super::super::side(cipher).await;
    let executor = Arc::new(Warming::default());
    let mut actor = reopened(&side, finished_tool_waits(), cipher, executor.clone()).await;
    assert_eq!(actor.idle_warm_due().await.unwrap_err(), "run_ended");
    assert!(!crate::store_open::recovery::keeps_recovery_registration(
        actor.session.operations(),
        false,
        Some((actor.storage_class(), &actor.parts))
    ));
    actor.arm_idle_warm().await;
    assert!(!side.registry.handle().has_idle_warm(&bind()));
    assert!(matches!(
        warm(&mut actor).await,
        crate::actor::WarmOutcome::Error(reason) if reason == "run_ended"
    ));
    assert!(executor.sent.lock().unwrap().is_empty());
    side.registry.stop_and_seal().await;
}

async fn planless_run_inherits_recorded_tool_waits(cipher: Cipher) {
    let side = super::super::side(cipher).await;
    let mut history = finished_tool_waits();
    for record in &mut history.records {
        if let Record::RunStart(start) = record {
            start.setup.retain(|part| !part.kind.is_plan());
        }
    }
    let actor = reopened(&side, history, cipher, Arc::new(Warming::default())).await;
    let next = actor.run_cache(None, None).unwrap();
    assert!(next.inherit);
    assert_eq!(next.cache, None);
    assert_eq!(serde_json::to_value(next.keep_warm).unwrap(), "tool_waits");
    side.registry.stop_and_seal().await;
}

#[cfg(feature = "test-clock")]
const HOURS_WARM_DUE_MS: u64 = 1_893_488_399_000; // 2030-01-01 08:59:59 UTC

#[cfg(feature = "test-clock")]
async fn dispatch_hours_warm_at(now_ms: u64) -> (crate::actor::WarmOutcome, usize, bool) {
    let sent_at_ms = HOURS_WARM_DUE_MS - 3_570_000;
    let mut history = converted_at("finished-head", sent_at_ms - 1_000);
    for record in &mut history.records {
        if let Record::RunStart(start) = record {
            start.keep_warm = Some(json!({"hours": {"from": "08:00", "to": "09:00", "tz": "UTC"}}));
        }
    }
    let attempt = history
        .records
        .iter_mut()
        .rev()
        .find_map(|record| match record {
            Record::Attempt(attempt) if attempt.reached_cache == Some(true) => Some(attempt),
            _ => None,
        })
        .unwrap();
    attempt.sent_at_ms = Some(sent_at_ms);
    attempt.ts_ms = sent_at_ms;

    let cipher = Cipher::None;
    let side = super::super::side(cipher).await;
    let clock = Arc::new(AtomicU64::new(sent_at_ms));
    let executor = Arc::new(Warming {
        clock: Some(clock.clone()),
        ..Default::default()
    });
    let mut actor = head(&side, cipher, executor.clone(), history, clock.clone()).await;
    actor.arm_idle_warm().await;
    let registry = side.registry.handle();
    assert_eq!(registry.idle_warm_due_ms(&bind()), Some(HOURS_WARM_DUE_MS));

    // Deliver the timer's actor command at a controlled wall time, without waiting for a timer.
    clock.store(now_ms, Ordering::SeqCst);
    let outcome = warm(&mut actor).await;
    assert_eq!(executor.quota_configs.lock().unwrap().len(), 1);
    let sends = executor.sent.lock().unwrap().len();
    let armed = registry.has_idle_warm(&bind());
    side.registry.stop_and_seal().await;
    (outcome, sends, armed)
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn idle_hours_warm_dispatched_after_window_does_not_send() {
    let (outcome, sends, armed) = dispatch_hours_warm_at(HOURS_WARM_DUE_MS + 2_000).await;
    assert_eq!(sends, 0, "an idle warm must not send at 09:00:01 UTC");
    assert!(
        matches!(outcome, crate::actor::WarmOutcome::Error(reason) if reason == "outside_hours")
    );
    assert!(!armed, "the hours timer stopped");
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn idle_hours_warm_dispatched_on_time_sends() {
    let (outcome, sends, _) = dispatch_hours_warm_at(HOURS_WARM_DUE_MS).await;
    assert_eq!(sends, 1, "an idle warm still sends at 08:59:59 UTC");
    assert!(matches!(outcome, crate::actor::WarmOutcome::Warmed(_)));
}

async fn idle_head_uses_hour_lifetime_and_stops_at_durable_cap(cipher: Cipher) {
    let side = super::super::side(cipher).await;
    let history = converted("finished-head");
    let clock = Arc::new(AtomicU64::new(crate::actor::epoch_ms()));
    let executor = Arc::new(Warming {
        clock: Some(clock.clone()),
        ..Default::default()
    });
    let mut actor = head(&side, cipher, executor.clone(), history, clock.clone()).await;
    let sent = actor
        .session
        .operations()
        .last_cache_send
        .as_ref()
        .unwrap()
        .sent_at_ms;
    assert_eq!(actor.idle_warm_due().await.unwrap(), sent + 3_570_000);
    actor.arm_idle_warm().await;
    assert!(side.registry.handle().has_idle_warm(&bind()));
    for n in 1..=2 {
        clock.store(sent + n * 3_570_000, Ordering::SeqCst);
        assert!(matches!(
            warm(&mut actor).await,
            crate::actor::WarmOutcome::Warmed(_)
        ));
    }
    // Settling billing after the real attempt and its warms must not reset the cap.
    actor
        .session
        .append(
            &[Record::Billed(broca_session_store::record::Billed {
                run_id: "r1".into(),
            })],
            true,
        )
        .await
        .unwrap();
    assert_eq!(
        actor.idle_warm_due().await.unwrap_err(),
        broca_core::keep_warm::STOP_BUDGET
    );
    assert!(!side.registry.handle().has_idle_warm(&bind()));
    assert_eq!(executor.sent.lock().unwrap().len(), 2);
    // A skipped warm cannot date the cache: expiry still follows the last successful send.
    let last = actor.session.operations().last_cache_send.as_ref().unwrap();
    assert!(broca_core::compaction_v2::conditions::cache_proven_expired(
        last.requested_ttl_ms,
        Some(last.sent_at_ms),
        sent + 2 * 3_570_000 + 3_600_000
    ));
    side.registry.stop_and_seal().await;
}

async fn idle_warm_rebuilds_after_restart_without_changing_prompt_state(cipher: Cipher) {
    let side = super::super::side(cipher).await;
    let history = converted("finished-head");
    let clock = Arc::new(AtomicU64::new(crate::actor::epoch_ms()));
    let executor = Arc::new(Warming {
        clock: Some(clock.clone()),
        ..Default::default()
    });
    let mut actor = head(&side, cipher, executor.clone(), history, clock.clone()).await;
    let export = Arc::new(broca_store::SqliteStore::open_in_memory().unwrap());
    let billing = crate::store_billing::StoreBilling {
        index: export.clone(),
    };
    actor.billing = Some(billing.clone());
    actor.bill_owed().await;
    assert!(
        actor.session.operations().billing_owed.is_empty(),
        "the real run was already settled"
    );
    // Converted history already carries Billed; seed the export as the original process did.
    billing
        .insert(&actor.session, &bind(), &actor.parts, "r1")
        .await
        .unwrap();
    let real_facts = export.read_export_page(None, 1000).unwrap().facts;
    let original = actor.recorded_warm_request().await.unwrap();
    let before = actor.session.operations().clone();
    let conversation = format!("{:?}", actor.session.conversation());
    clock.store(clock.load(Ordering::SeqCst) + 3_570_000, Ordering::SeqCst);
    assert!(matches!(
        warm(&mut actor).await,
        crate::actor::WarmOutcome::Warmed(_)
    ));
    assert_eq!(
        broca_core::render::request_digest_hex(&executor.sent.lock().unwrap()[0]),
        original.request_body_sha256
    );
    assert_eq!(actor.session.operations().estimate, before.estimate);
    assert_eq!(actor.session.operations().view_applied, before.view_applied);
    assert_eq!(format!("{:?}", actor.session.conversation()), conversation);
    let last = actor.session.operations().last_cache_send.as_ref().unwrap();
    assert!(
        !broca_core::compaction_v2::conditions::cache_proven_expired(
            last.requested_ttl_ms,
            Some(last.sent_at_ms),
            clock.load(Ordering::SeqCst) + 30_001
        )
    );
    let warms: Vec<_> = actor
        .session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, r)| match r {
            Record::Warmed(w) => Some(w),
            _ => None,
        })
        .collect();
    let w = &warms[0];
    assert_eq!(w.trigger.as_deref(), Some("keep_warm"));
    assert_eq!(w.step_id, 2);
    assert_eq!(w.requested_cache_ttl_ms, Some(3_600_000));
    assert!(w.attempt_id.is_some());
    assert!(w.billing.as_ref().unwrap().parse()["finished_at_ms"].is_u64());
    let first_facts = export.read_export_page(None, 1000).unwrap().facts;
    assert_eq!(
        first_facts.len(),
        real_facts.len() + 1,
        "a late warm inserts its own spend fact"
    );
    let warm_fact = first_facts
        .iter()
        // A run's model attempts have their own facts beside its segments; the warm's is a segment.
        .find(|fact| {
            fact.segment.as_session().is_some_and(|segment| {
                serde_json::to_value(segment).unwrap()["usage"]["cached_input_tokens"] == 1000
            })
        })
        .expect("the warm's measured cache reads are billed");
    assert_eq!(
        serde_json::to_value(warm_fact.segment.as_session().unwrap()).unwrap()["run_id"],
        "r1"
    );
    let parts = actor.parts.clone();
    drop(actor);
    side.registry.handle().stop_idle_warm(&bind(), "shutdown");
    let root = side.dir.join("resumed-store");
    let session = Session::load(
        LocalBackend::for_state_root(&root, &side.dir),
        SessionAddr(broca_core::session_addr(&bind())),
        &SessionTriple {
            project_root: "/project".into(),
            harness: "store-actor".into(),
            session: "s1".into(),
        },
        &DeploymentKey::new(1, &[7; 32]).creating(cipher),
    )
    .await
    .unwrap();
    let mut restarted = StoreActor::new(bind(), session, executor, Box::new(parts))
        .with_readers(Arc::new(move || LocalBackend::new(&root)));
    let reboot = super::super::side(cipher).await;
    restarted.registry = Some(reboot.registry.handle());
    restarted = restarted.with_clock(Arc::new(move || clock.load(Ordering::SeqCst)));
    restarted.billing = Some(billing.clone());
    restarted.bill_recorded_idle_warms().await;
    assert_eq!(
        export.read_export_page(None, 1000).unwrap().facts.len(),
        first_facts.len(),
        "restart insertion is idempotent"
    );
    restarted.arm_idle_warm().await;
    assert!(reboot.registry.handle().has_idle_warm(&bind()));
    // Model a crash after the next warm's durable record but before its export insert.
    restarted.billing = None;
    assert!(matches!(
        warm(&mut restarted).await,
        crate::actor::WarmOutcome::Warmed(_)
    ));
    assert_eq!(
        export.read_export_page(None, 1000).unwrap().facts.len(),
        first_facts.len()
    );
    restarted.billing = Some(billing);
    restarted.bill_recorded_idle_warms().await;
    assert_eq!(
        export.read_export_page(None, 1000).unwrap().facts.len(),
        real_facts.len() + 2,
        "startup recovery inserts a missing late-warm fact without new billing debt"
    );
    assert_eq!(
        restarted.idle_warm_due().await.unwrap_err(),
        broca_core::keep_warm::STOP_BUDGET
    );
    reboot.registry.stop_and_seal().await;
    side.registry.stop_and_seal().await;
}

async fn idle_real_run_cancels_timer_and_end_rearms(cipher: Cipher) {
    let side = super::super::side(cipher).await;
    let history = converted("finished-head");
    let clock = Arc::new(AtomicU64::new(crate::actor::epoch_ms()));
    let mut store = super::super::super::executor(
        vec![crate::store_actor::tests::text_step("next", "done")],
        None,
    );
    store.provider.render_config = Some(serde_json::to_value(warmable()).unwrap());
    store.provider.notes_sends = true;
    let executor = Arc::new(Warming {
        store: Some(store),
        ..Default::default()
    });
    let mut actor = head(&side, cipher, executor, history, clock).await;
    actor.arm_idle_warm().await;
    assert!(side.registry.handle().has_idle_warm(&bind()));
    let mut start = actor
        .recovery_start(actor.session.operations().run.as_ref().unwrap())
        .unwrap();
    start.run_id = RunId("r2".into());
    start.request = super::super::super::request("again");
    start.request.model = broca_protocol::ModelHandle::new("anthropic", "claude-opus-4-8");
    start.session_class = Some("head".into());
    actor
        .start_run(start, None, None, StoreRunMode::Fresh)
        .await;
    assert!(!side.registry.handle().has_idle_warm(&bind()));
    actor.run_current_to_end().await;
    assert_eq!(
        actor.session.operations().run.as_ref().unwrap().run_id,
        "r2"
    );
    assert!(side.registry.handle().has_idle_warm(&bind()));
    side.registry.stop_and_seal().await;
}

#[tokio::test]
async fn idle_warm_step_event_describes_the_rebuilt_request() {
    use super::super::super::step_events::{sample, Capture};
    use crate::step_events::StepEvents;
    use broca_core::Provider as _;
    use cortexkit_role_llm_runner::step_events::decode_step_finished;

    let cipher = Cipher::None;
    let side = super::super::side(cipher).await;
    let now = crate::actor::epoch_ms();
    let clock = Arc::new(AtomicU64::new(now));
    let mut step = crate::store_actor::tests::text_step("next", "done");
    step.insert(0, super::super::successful_attempt(now));
    let mut store = super::super::super::executor(vec![step], None);
    store.provider.render_config = Some(serde_json::to_value(warmable()).unwrap());
    store.provider.attempt_digest = Some(Arc::new(|opts| {
        let provider = broca_provider::LiveProvider::new(
            broca_provider::families::AnthropicMessages,
            warmable(),
            broca_provider::wire::AuthHandle::None,
        );
        broca_core::render::request_digest_hex(&provider.render_request(opts))
    }));
    let executor = Arc::new(Warming {
        store: Some(store),
        clock: Some(clock.clone()),
        ..Default::default()
    });
    let (calls, mut inbox) = mpsc::unbounded_channel();
    let events = StepEvents::start_on_bus(Arc::new(Capture { calls, fail: false }));
    let mut actor = head(
        &side,
        cipher,
        executor,
        converted("finished-head"),
        clock.clone(),
    )
    .await
    .with_step_events(&events);
    let mut start = actor
        .recovery_start(actor.session.operations().run.as_ref().unwrap())
        .unwrap();
    start.run_id = RunId("r2".into());
    start.request = super::super::super::request("again");
    start.request.model = broca_protocol::ModelHandle::new("anthropic", "claude-opus-4-8");
    start.request.cache = Some(serde_json::from_value(json!({"keep_warm": "always"})).unwrap());
    actor
        .start_run(start, None, None, StoreRunMode::Fresh)
        .await;
    actor.run_current_to_end().await;
    let due = actor.idle_warm_due().await.unwrap();
    clock.store(due, Ordering::SeqCst);
    let outcome = warm(&mut actor).await;
    assert!(
        matches!(outcome, crate::actor::WarmOutcome::Warmed(_)),
        "{outcome:?}"
    );

    let (subject, real_body) =
        broca_test_support::wait_for("live real step event", inbox.recv(), || {
            "the run ended".into()
        })
        .await
        .unwrap();
    let real = decode_step_finished(&subject, &real_body).unwrap();
    let (subject, warm_body) =
        broca_test_support::wait_for("idle warm event", inbox.recv(), || {
            "the actor recorded the idle warm".into()
        })
        .await
        .unwrap();
    let warmed = decode_step_finished(&subject, &warm_body).unwrap();
    sample("idle-real-step.json", &real_body);
    sample("idle-warm.json", &warm_body);
    super::super::assert_same_warm_request(&real, &warmed);
}

async fn idle_warm_failure_and_no_cache_read_stop(cipher: Cipher) {
    for no_cache in [false, true] {
        let side = super::super::side(cipher).await;
        let history = converted("finished-head");
        let clock = Arc::new(AtomicU64::new(crate::actor::epoch_ms()));
        let executor = Arc::new(Warming {
            clock: Some(clock.clone()),
            no_cache,
            fail: !no_cache,
            ..Default::default()
        });
        let mut actor = head(&side, cipher, executor, history, clock.clone()).await;
        actor.arm_idle_warm().await;
        assert!(side.registry.handle().has_idle_warm(&bind()));
        let sent = actor
            .session
            .operations()
            .last_cache_send
            .as_ref()
            .unwrap()
            .sent_at_ms;
        clock.store(sent + 3_570_000, Ordering::SeqCst);
        let result = warm(&mut actor).await;
        if no_cache {
            assert!(matches!(result, crate::actor::WarmOutcome::Warmed(_)));
            assert_eq!(actor.idle_warm_due().await.unwrap_err(), "no_cache_read");
        } else {
            assert!(!matches!(result, crate::actor::WarmOutcome::Warmed(_)));
            let last = actor.session.operations().last_cache_send.as_ref().unwrap();
            assert!(broca_core::compaction_v2::conditions::cache_proven_expired(
                last.requested_ttl_ms,
                Some(last.sent_at_ms),
                sent + 3_600_000
            ));
        }
        assert!(!side.registry.handle().has_idle_warm(&bind()));
        side.registry.stop_and_seal().await;
    }
}

/// A held-back idle warm ends the chat's idle warming until its next run. The log says nothing at
/// its usual level, no record is written, and whoever asked for the warm hears why.
async fn an_idle_warm_held_back_ends_warming_without_a_report(cipher: Cipher) {
    let side = super::super::side(cipher).await;
    let clock = Arc::new(AtomicU64::new(crate::actor::epoch_ms()));
    let executor = Arc::new(Warming {
        withheld: true,
        ..Default::default()
    });
    let history = converted("finished-head");
    let mut actor = head(&side, cipher, executor.clone(), history, clock).await;
    actor.arm_idle_warm().await;
    let armed = || side.registry.handle().has_idle_warm(&bind());
    assert!(armed());
    let records = actor.session.open_log_records().await.unwrap().len();
    let logs = broca_test_support::LogCapture::new();
    let answer = logs.scope_future(warm(&mut actor)).await;
    assert_eq!(executor.warm_configs.lock().unwrap().len(), 1);
    let crate::actor::WarmOutcome::Transient(message) = answer else {
        panic!("a held-back warm was not sent: {answer:?}");
    };
    assert_eq!(message, "Held back.");
    assert!(!reported(&logs), "{:?}", logs.events());
    let kept = actor.session.open_log_records().await.unwrap().len();
    assert_eq!(kept, records);
    assert!(!armed());
    actor.arm_idle_warm().await;
    assert!(!armed(), "only another run starts it again");
    side.registry.stop_and_seal().await;
}

async fn extra_spending_skipped_idle_warm_rearms_without_recording_a_refresh(cipher: Cipher) {
    let side = super::super::side(cipher).await;
    let clock = Arc::new(AtomicU64::new(crate::actor::epoch_ms()));
    let executor = Arc::new(Warming {
        skip_spending_once: true.into(),
        clock: Some(clock.clone()),
        ..Default::default()
    });
    let history = converted("finished-head");
    let mut actor = head(&side, cipher, executor.clone(), history, clock.clone()).await;
    let registry = side.registry.handle();
    actor.arm_idle_warm().await;
    let due = registry.idle_warm_due_ms(&bind()).unwrap();
    clock.store(due, Ordering::SeqCst);
    let records = actor.session.open_log_records().await.unwrap().len();
    assert!(matches!(
        warm(&mut actor).await,
        crate::actor::WarmOutcome::Transient(_)
    ));
    assert_eq!(registry.idle_warm_due_ms(&bind()), Some(due + 5_000));
    assert_eq!(
        actor.session.open_log_records().await.unwrap().len(),
        records
    );
    assert!(executor.sent.lock().unwrap().is_empty());

    clock.store(due + 5_000, Ordering::SeqCst);
    assert!(matches!(
        warm(&mut actor).await,
        crate::actor::WarmOutcome::Warmed(_)
    ));
    assert_eq!(executor.warm_configs.lock().unwrap().len(), 2);
    assert_eq!(executor.sent.lock().unwrap().len(), 1);
    assert!(registry.has_idle_warm(&bind()));
    side.registry.stop_and_seal().await;
}

/// Idle warming follows the warming the last finished run froze, whatever the session's class:
/// an unclassed session warms like a head, while an off run and a one-shot run never arm.
async fn idle_warm_follows_the_frozen_warming_not_the_class(cipher: Cipher) {
    for case in ["off", "non_head", "one_shot"] {
        let side = super::super::side(cipher).await;
        let history = converted(match case {
            "off" => "finished-head-keep-warm-off",
            "non_head" => "finished-head-unclassed",
            _ => "finished-head",
        });
        let mut actor = head(
            &side,
            cipher,
            Arc::new(Warming::default()),
            history,
            Arc::new(AtomicU64::new(crate::actor::epoch_ms())),
        )
        .await;
        if case == "one_shot" {
            actor.one_shot_runs.insert(RunId("r1".into()));
        }
        actor.arm_idle_warm().await;
        assert_eq!(
            side.registry.handle().has_idle_warm(&bind()),
            case == "non_head",
            "{case}"
        );
        side.registry.stop_and_seal().await;
    }
}
