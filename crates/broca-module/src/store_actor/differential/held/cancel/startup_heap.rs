//! Offline fixture for measuring a restart with several large chats and comparing its decisions.

use super::*;
use crate::store_actor::differential::warm::{
    attempted_step, registry_at, registry_at_with, warmable,
};
use crate::store_actor::tests::Hold;
use crate::store_open::{recovery::register_candidate, recovery_index, triple};
use broca_provider::wire::FrozenRenderConfig;
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::synthetic::{write, Shape};
use broca_test_support::{alloc::Group, LogCapture};
use std::{path::Path, time::Duration};

const DURABLE: StorageClass = StorageClass::Durable;

// Set this only for the manual before/after measurement. The small fixture runs in the gate.
fn fixture_size() -> (usize, usize, usize) {
    if std::env::var_os("BROCA_MEASURE_RESTART_HEAP").is_some() {
        (400, 40_000, 18)
    } else {
        (12, 400, 3)
    }
}

fn fixture_key(name: impl AsRef<str>) -> BindIdentity {
    BindIdentity::new("/synthetic/restart", "restart-heap", name.as_ref())
}

#[test]
fn startup_heap_fixture_keeps_recovery_decisions() {
    let group = Group::new();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .on_thread_start(group.joiner())
        .build()
        .unwrap();
    rt.block_on(Box::pin(measure(group)));
}

async fn measure(group: &'static Group) {
    let (total, large, shape_heads) = fixture_size();
    let single = std::env::var_os("BROCA_MEASURE_RESTART_SINGLE").is_some();
    let held = Side::new(
        true,
        Cipher::None,
        vec![super::super::super::super::tests::read_step("m1")],
    )
    .await;
    held.send().await;
    held.idle().await;
    let held_key = held.status().await["held_calls"][0]["call_key"]
        .as_str()
        .unwrap()
        .to_owned();
    let db = Arc::new(LateResultsStore::open(&held.dir.join("withdrawal-test.db")).unwrap());
    db.register_calls(&[LateResultRegistration {
        lineage: held_key.rsplit_once(':').unwrap().0.to_owned(),
        call_key: held_key.clone(),
        module: "tools".into(),
        bind: held.key.clone(),
        scope: None,
        routed: false,
    }])
    .unwrap();
    assert_eq!(
        held.registry
            .route_cancel_at(&held.key, RunId("r1".into()), RunCancelAt::Now)
            .await
            .unwrap(),
        CancelOutcome::Ack
    );
    cancelled(&held).await;
    assert!(held.registry.stop_and_seal().await);

    let config = warmable();
    let restart_key = fixture_key("restart");
    seed_restart_pause(&held.dir, &restart_key, &config).await;

    let now = crate::actor::epoch_ms();
    let sent = Arc::default();
    let original = registry_at(
        &held.dir,
        false,
        Some(&config),
        (0..shape_heads)
            .map(|i| attempted_step("seed-answer", "done", now + i as u64))
            .collect(),
        &sent,
        Cipher::None,
    )
    .await;
    let mut warmed = Vec::new();
    for i in 0..shape_heads {
        let key = fixture_key(format!("shape-{i:02}"));
        let mut req = crate::store_actor::differential::request("hello");
        req.model = broca_protocol::ModelHandle::new("anthropic", "claude-opus-4-8");
        if i + 1 == shape_heads {
            // The input is placed in one admission batch; the much larger inventory sessions
            // below grew over many batches.
            req.input = (0..large.min(12_000))
                .map(|row| {
                    let role = if row % 2 == 0 {
                        broca_protocol::Role::User
                    } else {
                        broca_protocol::Role::Assistant
                    };
                    broca_protocol::Message::new(
                        role,
                        vec![broca_protocol::ContentBlock::Text {
                            text: format!("Synthetic history row {row}.").into(),
                        }],
                    )
                })
                .collect();
        }
        let result = original
            .route_submission(
                &key,
                crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: Some("head".into()),
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId("seed".into())),
                    request: Box::new(req),
                    kind: RunKind::FreshOrResume,
                    key: SendKey::Minted,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: None,
                    order: None,
                },
            )
            .await
            .unwrap();
        assert!(matches!(result, SendOutcome::Active { .. }), "{result:?}");
        broca_test_support::wait_until("shape seed ends", || async {
            match original.route_status(&key).await {
                Ok(LineageStatus::Idle) => Ok(()),
                other => Err(format!("{other:?}")),
            }
        })
        .await;
        warmed.push(broca_core::session_addr(&key));
    }
    assert!(original.stop_and_seal().await);
    warmed.reverse();

    let root = DURABLE.store_root(&held.dir);
    let backend = LocalBackend::for_state_root(&root, &held.dir);
    let deployment = DeploymentKey::new(1, &[7; 32]).creating(Cipher::None);
    let mut reopened = Vec::new();
    let mut inline = None;
    for i in 0..if single { 0 } else { total - shape_heads - 2 } {
        let key = fixture_key(format!("idle-{i:03}"));
        let addr = SessionAddr(broca_core::session_addr(&key));
        let mut session = Session::create(&backend, addr.clone(), triple(&key), &deployment, false)
            .await
            .unwrap();
        if i < 2 {
            write(&mut session, &Shape::production(large))
                .await
                .unwrap();
        }
        if i == 0 {
            let call_key = session
                .open_log_records()
                .await
                .unwrap()
                .into_iter()
                .find_map(|(_, record)| {
                    if let Record::ToolIntent(intent) = record {
                        intent.call_key
                    } else {
                        None
                    }
                })
                .unwrap();
            db.register_calls(&[LateResultRegistration {
                lineage: "synthetic".into(),
                call_key: call_key.clone(),
                module: "synthetic.tools".into(),
                bind: key.clone(),
                scope: None,
                routed: false,
            }])
            .unwrap();
            inline = Some(call_key);
        } else if (2..6).contains(&i) {
            // Exercise the same writer batch as the key loader, which reopens sessions whose
            // first open was refused while their deployment key was still loading.
            write(&mut session, &Shape::production(large / 10))
                .await
                .unwrap();
            reopened.push(key);
        }
        register_candidate(&root, &addr).unwrap();
    }
    recovery_index::complete(&root).unwrap();
    let reboot = registry_at(
        &held.dir,
        false,
        Some(&config),
        vec![crate::store_actor::tests::text_step("m2", "resumed")],
        &sent,
        Cipher::None,
    )
    .await;
    reboot.enable_restart_resumes();
    let runtime = reboot.store_runtime().unwrap();
    if single {
        use crate::store_actor::preview_warm::{prepare, rank, Candidate};
        let stopping = reboot.stopping_signal();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
        let key = fixture_key(format!("shape-{:02}", shape_heads - 1));
        let ranked = rank(
            runtime.clone(),
            Candidate {
                class: DURABLE,
                addr: SessionAddr(broca_core::session_addr(&key)),
                triple: triple(&key),
                key,
            },
            now,
            deadline,
            &stopping,
        )
        .await
        .unwrap();
        let counting = group.start();
        assert_eq!(
            prepare(runtime, ranked, deadline, &stopping).await,
            Some(true)
        );
        let result = counting.read();
        eprintln!(
            "single_prepare_peak={} single_prepare_held={}",
            result.peak, result.held
        );
        drop(counting);
        assert!(reboot.stop_and_seal().await);
        return;
    }
    let inline = inline.unwrap();
    let full_view_peak = if total < 400 {
        let key = fixture_key("idle-000");
        let counting = group.start();
        let view = Session::view(
            backend,
            SessionAddr(broca_core::session_addr(&key)),
            &triple(&key),
            &deployment,
        )
        .await
        .unwrap();
        let peak = counting.read().peak;
        drop(view);
        Some(peak)
    } else {
        None
    };
    let transport = Arc::new(Withdrawals::default());
    let withdrawals = HeldWithdrawals::new(db.clone(), transport.clone());
    withdrawals.bind_stopping_signal(reboot.stopping_signal());
    withdrawals.with_store_runtime(runtime.clone());

    let capture = LogCapture::new();
    capture
        .scope_future(Box::pin(async {
            let whole = group.start();
            let serial = std::env::var_os("BROCA_MEASURE_RESTART_OVERLAP").is_none();
            let held_task = if serial {
                let counting = group.start();
                withdrawals.recover().await.unwrap();
                eprintln!("withdrawal_peak={}", counting.read().peak);
                None
            } else {
                let withdrawals = withdrawals.clone();
                Some(tokio::spawn(tracing::Instrument::in_current_span(
                    async move { withdrawals.recover().await.unwrap() },
                )))
            };
            let (mut sweep, inventory_peak) = {
                let counting = serial.then(|| group.start());
                let sweep = reboot.recover_store_crash_orphans().await.unwrap();
                (sweep, counting.map(|counting| counting.read().peak))
            };
            eprintln!("inventory_peak={inventory_peak:?}");
            if let (Some(projected), Some(full)) = (inventory_peak, full_view_peak) {
                assert!(
                    projected < full,
                    "projected inventory peaked at {projected} bytes, a full view at {full}"
                );
            }
            assert!(sweep.failed.is_empty(), "{sweep:?}");
            assert_eq!(sweep.inspected, total);
            assert_eq!(sweep.recovered, 1, "{sweep:?}");
            assert_eq!(sweep.opened_for.get("run_paused_restart"), Some(&1));
            assert_eq!(sweep.retired, total - shape_heads - 2, "{sweep:?}");
            assert!(recovery_index::candidates(&root)
                .unwrap()
                .unwrap()
                .is_empty());
            assert!(reboot.slot_state(&held.key).is_none());
            let (opened, failed);
            if serial {
                let counting = group.start();
                reboot
                    .start_recovery_shape_warm(&mut sweep)
                    .unwrap()
                    .await
                    .unwrap();
                eprintln!("shape_peak={}", counting.read().peak);
                drop(counting);
                let counting = group.start();
                (opened, failed) = reboot.open_registered_sessions(reopened.clone(), 4).await;
                eprintln!("reopen_peak={}", counting.read().peak);
            } else {
                let shape = reboot.start_recovery_shape_warm(&mut sweep).unwrap();
                (opened, failed) = reboot.open_registered_sessions(reopened.clone(), 4).await;
                shape.await.unwrap();
            }
            if let Some(task) = held_task {
                task.await.unwrap();
            }
            eprintln!("whole_startup_peak={}", whole.read().peak);
            drop(whole);
            assert_eq!(opened, reopened.len());
            assert!(failed.is_empty(), "{failed:?}");
            assert_eq!(*transport.0.lock().unwrap(), [(held_key.clone(), false)]);
            assert_eq!(
                db.withdrawal_state("synthetic.tools", &inline).unwrap(),
                None
            );
            assert_eq!(
                db.withdrawal_state("tools", &held_key).unwrap(),
                Some(("done".into(), 1))
            );
            assert_restart_completed_after_close(&reboot, &restart_key).await;
            assert!(reboot.stop_and_seal().await);
        }))
        .await;
    let events = capture.events();
    let shape = events
        .iter()
        .find(|event| {
            event
                .fields
                .get("message")
                .is_some_and(|msg| msg == "startup request shape warm pass finished")
        })
        .unwrap();
    let chosen: Vec<String> = serde_json::from_str(&shape.fields["chosen"]).unwrap();
    assert_eq!(chosen, warmed);
    assert_eq!(shape.fields["ready"], shape_heads.to_string());
    let fallbacks = events
        .iter()
        .filter(|event| {
            event
                .fields
                .get("message")
                .is_some_and(|msg| msg.contains("projection fell back"))
        })
        .count();
    eprintln!("projection_fallbacks={fallbacks}");
    assert_eq!(fallbacks, 0, "clean fixture");
}

async fn seed_restart_pause(dir: &Path, key: &BindIdentity, config: &FrozenRenderConfig) {
    let hold = Arc::new(Hold::default());
    let seed = registry_at_with(
        dir,
        false,
        Some(config),
        Vec::new(),
        &Arc::default(),
        Cipher::None,
        |executor| {
            executor.provider.gate = Some(Arc::new(tokio::sync::Notify::new()));
            executor.provider.hold = Some(hold.clone());
        },
    )
    .await;
    let mut resume_on_restart = request("resume me");
    resume_on_restart.model = broca_protocol::ModelHandle::new("anthropic", &config.wire_model_id);
    resume_on_restart.on_restart = Some(broca_protocol::request::OnRestart::Resume);
    let run_id = RunId("r1".into());
    assert!(matches!(
        seed.route_submission(
            key,
            crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(run_id.clone()),
                request: Box::new(resume_on_restart),
                kind: RunKind::FreshOrResume,
                key: SendKey::Minted,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: None,
            },
        )
        .await
        .unwrap(),
        SendOutcome::Active { .. }
    ));
    // Keep the first model call in flight so shutdown writes a real restart pause.
    broca_test_support::wait_for("the seed model call", hold.reached.notified(), || {
        "the restart seed has not reached its provider".into()
    })
    .await;
    assert!(
        seed.stop_and_seal_with_budget(Duration::ZERO, Duration::from_secs(20))
            .await
    );
    let view = seed
        .store_runtime()
        .unwrap()
        .current_view(key)
        .await
        .unwrap()
        .unwrap();
    let run = view.operations.run.as_ref().unwrap();
    assert_eq!(run.run_id, run_id.0);
    assert_eq!(run.paused, Some(PauseReason::Restart));
    assert_eq!(run.finished, None);
}

async fn assert_restart_completed_after_close(reboot: &LineageRegistry, key: &BindIdentity) {
    // The scripted reply can finish during the sweep. Observe the run after idle eviction,
    // outside the heap measurements and before shutdown can close the actor itself.
    broca_test_support::wait_until("the recovered actor closes idle", || async {
        reboot
            .slot_state(key)
            .map_or(Ok(()), |state| Err(state.to_owned()))
    })
    .await;
    let view = reboot
        .store_runtime()
        .unwrap()
        .current_view(key)
        .await
        .unwrap()
        .unwrap();
    let records = view.records_from(0).await.unwrap();
    let mut records = records.iter().map(|(_, record)| record);
    assert!(
        records.any(|record| matches!(record, Record::Resumed(resume) if resume.run_id == "r1")),
        "startup durably resumed the restart-paused run"
    );
    let end = records
        .find_map(|record| match record {
            Record::RunEnd(end) if end.run_id == "r1" => Some(end),
            _ => None,
        })
        .expect("the resumed run durably ended");
    assert_eq!(end.reason, broca_protocol::RunFinishReason::Completed);
}
