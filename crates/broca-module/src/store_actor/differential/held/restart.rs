use super::*;

#[tokio::test]
async fn run_awaits_restart_pause_waits_on_the_runner() {
    for store in [true] {
        let side = paused(store).await;
        crate::store_actor::awaits_tests::prove(
            &side.registry,
            &side.key,
            "restart.after",
            store.then_some(("paused", "runner", Some("restart"))),
        )
        .await;
        assert!(side.registry.stop_and_seal().await);
    }
}

async fn submit(side: &Side, run: &str, text: &str) -> SendOutcome {
    let mut req = request(text);
    req.on_restart = Some(broca_protocol::request::OnRestart::Resume);
    if run != "r1" {
        req.tools = None;
    }
    side.registry
        .route_submission_with_order(
            &side.key,
            RunId(run.into()),
            req,
            RunKind::FreshOrResume,
            SendKey::Minted,
            false,
            broca_protocol::Delivery::Queue,
            None,
            None,
            None,
            None,
            None,
            false,
            None,
        )
        .await
        .unwrap()
}

async fn paused(store: bool) -> Side {
    paused_for(store, 0).await
}

/// A session whose run paused for a restart `age_ms` ago.
async fn paused_for(store: bool, age_ms: u64) -> Side {
    let dir = scratch_dir();
    let key = BindIdentity::new(dir.join("project"), "restart-comparison", "s1");
    let side = Side::at(
        dir,
        key,
        store,
        Cipher::None,
        vec![super::super::super::tests::auth_failure()],
        Arc::default(),
        None,
    )
    .await;
    // Reuse the recorded-pause fixture so the comparison isolates recovery, not shutdown.
    // Both loops durably record the same restart pause and frozen on_restart preference.
    *side.executor.pause_as.lock().unwrap() = Some(broca_protocol::PauseReason::Restart);
    side.executor.pause_age_ms.store(age_ms, Ordering::SeqCst);
    assert!(matches!(
        submit(&side, "r1", "first").await,
        SendOutcome::Active { .. }
    ));
    side.idle().await;
    side
}

async fn seed_queued_send(side: &Side) {
    seed_queued_delivery(side, None).await;
}

async fn seed_queued_delivery(side: &Side, delivery: Option<broca_protocol::Delivery>) {
    let mut req = request("queued");
    req.tools = None;
    req.on_restart = Some(broca_protocol::request::OnRestart::Resume);
    // The restart image is captured before a queued send's coordinator can drain it.
    assert!(side.registry.slot_state(&side.key).is_none());
    {
        let runtime = side.registry.store_runtime().unwrap();
        let class = runtime.class_of(&side.key).unwrap().unwrap();
        let mut session = Session::load(
            broca_session_store::backend::LocalBackend::new(class.store_root(&side.dir)),
            broca_session_store::backend::SessionAddr(broca_core::session_addr(&side.key)),
            &crate::store_open::triple(&side.key),
            runtime.deployment(),
        )
        .await
        .unwrap();
        let mut parts = runtime.parts_for(class, side.cipher).clone();
        let queued = broca_session_loop::queue::queued_send(
            "sub-r2",
            None,
            &req,
            &broca_session_loop::queue::Receipt::default(),
            broca_session_loop::queue::Queued {
                written_at_ms: Some(1),
                delivery,
                ..Default::default()
            },
            None,
            &mut parts,
        )
        .unwrap();
        Writer::append(
            &mut session,
            &[broca_session_store::record::Record::QueuedSend(queued)],
            true,
        )
        .await
        .unwrap();
        session.close().await.unwrap();
    }
}

async fn ended_without_reading(side: &Side, run: &str) {
    broca_test_support::wait_until("background restart continuation ends", || async {
        // The terminal can be durable just before the actor consumes the task's completion.
        // Observe its published busy gauge as well, without sending any session command.
        let idle = side
            .registry
            .open_handle(&side.key)
            .is_none_or(|handle| handle.run_in_flight.load(Ordering::Acquire) == 0);
        {
            let runtime = side.registry.store_runtime().unwrap();
            let view = runtime
                .current_view(&side.key)
                .await
                .map_err(|e| e.to_string())?
                .unwrap();
            if view
                .operations
                .run
                .as_ref()
                .is_some_and(|state| state.run_id == run && state.finished.is_some())
                && idle
            {
                Ok(())
            } else {
                Err(format!("{:?}", view.operations.run))
            }
        }
    })
    .await;
}

async fn story(side: &Side) -> Vec<String> {
    let mut result = Vec::new();
    {
        let view = side
            .registry
            .store_runtime()
            .unwrap()
            .current_view(&side.key)
            .await
            .unwrap()
            .unwrap();
        for (_, record) in view.records_from(0).await.unwrap() {
            match record {
                broca_session_store::record::Record::RunStart(start) => {
                    result.push(format!("start {}", start.run_id))
                }
                broca_session_store::record::Record::Pause(pause) => {
                    result.push(format!("pause {} {:?}", pause.run_id, pause.reason))
                }
                broca_session_store::record::Record::Resumed(resume) => result.push(format!(
                    "resume {} {} {} {}",
                    resume.run_id, resume.messages, resume.model_steps, resume.tool_results
                )),
                broca_session_store::record::Record::RunEnd(end) => result.push(format!(
                    "end {:?} {:?}",
                    end.reason,
                    end.error
                        .as_ref()
                        .map(|error| error.parse())
                        .and_then(|error| error
                            .get("provider_code")
                            .and_then(Value::as_str)
                            .map(str::to_owned))
                )),
                _ => {}
            }
        }
    }
    result
}

#[tokio::test]
async fn restart_pauses_resume_after_reopen_with_the_same_records_and_replies() {
    let mut originals = Vec::new();
    let mut resumed = Vec::new();
    for store in [true] {
        let original = paused(store).await;
        let side = original.restarted().await;
        side.registry.handle().enable_restart_resumes_for_test();
        resume_command(&side).await;
        ended_without_reading(&side, "r1").await;
        assert_eq!(side.status().await["state"], "completed");
        assert_eq!(side.executor.provider.inner.calls().len(), 1);
        originals.push(original);
        resumed.push(side);
    }
    broca_test_support::pin!("alike", story(&resumed[0]).await);
    broca_test_support::pin!("alike", resumed[0].status().await);
    let mut replies = [resumed[0].result().await];
    for reply in &mut replies {
        reply["final_message"]
            .as_object_mut()
            .unwrap()
            .remove("mid");
    }
    broca_test_support::pin!("alike", replies[0]);
    for side in originals.iter().chain(&resumed) {
        assert!(side.registry.stop_and_seal().await);
    }
}

#[tokio::test]
async fn refused_restart_resume_is_interrupted_and_drains_the_next_send() {
    let mut originals = Vec::new();
    let mut resumed = Vec::new();
    for store in [true] {
        let original = paused(store).await;
        let side = original.restarted().await;
        seed_queued_send(&side).await;
        side.executor.refuse_restart.store(true, Ordering::SeqCst);
        side.registry.handle().enable_restart_resumes_for_test();
        resume_command(&side).await;
        ended_without_reading(&side, "r2").await;
        let status = side.status().await;
        assert_eq!(status["state"], "interrupted");
        assert_eq!(status["error"]["provider_code"], "restart_resume_refused");
        originals.push(original);
        resumed.push(side);
    }
    broca_test_support::pin!("alike", story(&resumed[0]).await);
    broca_test_support::pin!("alike", resumed[0].status().await);
    broca_test_support::pin!("alike", resumed[0].result().await);
    for side in originals.iter().chain(&resumed) {
        assert!(side.registry.stop_and_seal().await);
    }
}

#[tokio::test]
async fn restart_command_waits_for_readiness_and_the_later_command_resumes() {
    for store in [true] {
        let original = paused(store).await;
        let side = original.restarted().await;
        resume_command(&side).await;
        assert_eq!(side.executor.provider.inner.calls().len(), 0);
        {
            let view = side
                .registry
                .store_runtime()
                .unwrap()
                .current_view(&side.key)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                view.operations.run.as_ref().unwrap().paused,
                Some(broca_protocol::PauseReason::Restart)
            );
        }
        side.registry.handle().enable_restart_resumes_for_test();
        resume_command(&side).await;
        ended_without_reading(&side, "r1").await;
        assert_eq!(side.status().await["state"], "completed");
        assert!(side.registry.stop_and_seal().await);
        assert!(original.registry.stop_and_seal().await);
    }
}

#[tokio::test]
async fn background_candidates_resume_an_untouched_restart_paused_store_session() {
    let original = paused(true).await;
    let side = original.restarted().await;
    assert!(side.registry.slot_state(&side.key).is_none());
    // Only the store's durable candidates can discover this continuation. The observer below
    // reads storage, never an actor route.
    side.registry.enable_restart_resumes();
    side.registry.recover_store_crash_orphans().await.unwrap();
    ended_without_reading(&side, "r1").await;
    assert_eq!(side.executor.provider.inner.calls().len(), 1);
    assert_eq!(side.status().await["state"], "completed");
    assert!(side.registry.stop_and_seal().await);
    assert!(original.registry.stop_and_seal().await);
}

/// Right after a start the vault can't always serve a sign-in: it is still locked, or it can't
/// renew an expired token before the network is up. The run waits for it and then continues, with
/// the send queued behind it, rather than ending because it was asked too early.
#[tokio::test]
async fn a_restart_resume_refused_for_the_moment_is_tried_again() {
    let original = paused(true).await;
    let text = super::super::super::tests::text_step;
    let side = original
        .restarted_with_steps(vec![text("m2", "continued"), text("m3", "queued")])
        .await;
    seed_queued_send(&side).await;
    side.executor.restart_unavailable.store(1, Ordering::SeqCst);
    side.registry.handle().enable_restart_resumes_for_test();
    resume_command(&side).await;
    ended_without_reading(&side, "r2").await;
    let story = story(&side).await;
    assert!(
        story.iter().any(|line| line.starts_with("resume r1")),
        "{story:?}"
    );
    assert!(
        !story.iter().any(|line| line.contains("Interrupted")),
        "{story:?}"
    );
    // The continued run's model call and the queued send's.
    assert_eq!(side.executor.provider.inner.calls().len(), 2);
    // The refusal was followed by one try. A retry time left set would come due again and again, and
    // would keep the session open for good.
    let holds = side.registry.idle_holds(&side.key);
    assert!(!holds.contains(&"restart_retry"), "{holds:?}");
    assert!(side.registry.stop_and_seal().await);
    assert!(original.registry.stop_and_seal().await);
}

const DAY_MS: u64 = 24 * 60 * 60 * 1000;

/// A computer switched off for thirteen days starts again: the run it stopped goes on, and the
/// send queued behind it follows.
#[tokio::test]
async fn a_run_paused_for_days_goes_on_after_the_restart() {
    let original = paused_for(true, 13 * DAY_MS).await;
    let text = super::super::super::tests::text_step;
    let side = original
        .restarted_with_steps(vec![text("m2", "continued"), text("m3", "queued")])
        .await;
    seed_queued_send(&side).await;
    side.registry.handle().enable_restart_resumes_for_test();
    resume_command(&side).await;
    ended_without_reading(&side, "r2").await;
    let story = story(&side).await;
    assert!(
        story.iter().any(|line| line.starts_with("resume r1")),
        "{story:?}"
    );
    assert!(
        !story.iter().any(|line| line.contains("Interrupted")),
        "{story:?}"
    );
    assert!(side.registry.stop_and_seal().await);
    assert!(original.registry.stop_and_seal().await);
}

/// A restart pause older than the continuation window is not continued in the session store:
/// the run ends Interrupted without a model call, and the send queued behind it starts.
#[tokio::test]
async fn an_old_restart_pause_ends_interrupted_and_the_next_send_starts() {
    let original = paused_for(true, 15 * DAY_MS).await;
    let side = original.restarted().await;
    seed_queued_send(&side).await;
    side.registry.handle().enable_restart_resumes_for_test();
    resume_command(&side).await;
    ended_without_reading(&side, "r2").await;
    let status = side.status().await;
    assert_eq!(status["state"], "interrupted", "{status}");
    assert_eq!(
        status["error"]["provider_code"], "restart_resume_expired",
        "{status}"
    );
    assert_eq!(
        status["error"]["message"],
        "the run paused for a restart 15 days ago; a pause is continued for 14 days",
        "{status}"
    );
    // The one model call is the queued send's: the old run sent nothing.
    assert_eq!(side.executor.provider.inner.calls().len(), 1);
    let story = story(&side).await;
    assert!(
        story.contains(&"end Interrupted Some(\"restart_resume_expired\")".to_owned()),
        "{story:?}"
    );
    assert!(side.registry.stop_and_seal().await);
    assert!(original.registry.stop_and_seal().await);
}

/// A restart pause that is too old to continue ends under a freeze as it does without one, and the
/// send accepted behind it runs.
#[tokio::test]
async fn harness_freeze_expires_an_old_restart_pause_and_runs_the_next_send() {
    use super::harness_freeze::{freeze, seed};

    let original = paused_for(true, 15 * DAY_MS).await;
    let frozen = original.restarted().await;
    seed_queued_send(&frozen).await;
    seed(&frozen, &[freeze()]).await;
    let before_steps = steer_accounting(&frozen).await.0;
    frozen.registry.enable_restart_resumes();
    let sweep = frozen.registry.recover_store_crash_orphans().await.unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    ended_without_reading(&frozen, "r2").await;
    assert_eq!(
        frozen.status().await["error"]["provider_code"],
        "restart_resume_expired"
    );
    assert_eq!(
        frozen.executor.provider.inner.calls().len(),
        1,
        "only the send behind it runs"
    );
    assert_eq!(
        steer_accounting(&frozen).await.0,
        before_steps,
        "expiry does not start a step for the paused run"
    );
    assert!(frozen.pending().await.is_empty());
    assert!(frozen.registry.stop_and_seal().await);
    assert!(original.registry.stop_and_seal().await);
}

/// Until the module's dependencies are back, a run stopped by a restart waits, frozen or not. A
/// cancel ends it at once, and the send accepted behind it runs.
#[tokio::test]
async fn harness_freeze_lets_a_cancel_end_a_restart_pause() {
    use super::harness_freeze::{freeze, seed, thaw};
    use broca_session_store::record::Record;

    let original = paused(true).await;
    let pending_steer = Record::Steer(
        broca_session_loop::queue::steer(
            request("accepted steer").input,
            Some(1),
            &Default::default(),
            None,
        )
        .unwrap(),
    );
    let mut finishes = Vec::new();
    for frozen in [true, false] {
        let side = original.restarted().await;
        let mut records = vec![pending_steer.clone()];
        seed_queued_send(&side).await;
        if frozen {
            records.push(freeze());
        }
        seed(&side, &records).await;
        side.idle().await;
        assert_eq!(side.status().await["state"], "paused");
        assert_eq!(side.pending().await, ["sub-r2"]);
        assert!(side.executor.provider.inner.calls().is_empty());
        let before = story(&side).await;
        let (steps, placements) = steer_accounting(&side).await;
        assert_eq!(
            placements, 0,
            "a paused run has no new boundary to place the steer"
        );
        let reply = side
            .registry
            .route_cancel(&side.key, RunId("r1".into()))
            .await
            .unwrap();
        assert_eq!(reply, crate::actor::CancelOutcome::Ack);
        super::cancel::cancelled(&side).await;
        ended_without_reading(&side, "r2").await;
        assert!(side.pending().await.is_empty());
        assert_eq!(side.executor.provider.inner.calls().len(), 1);
        let after = story(&side).await;
        finishes.push(after[before.len()].clone());
        let view = side
            .registry
            .store_runtime()
            .unwrap()
            .current_view(&side.key)
            .await
            .unwrap()
            .unwrap();
        assert!(view
            .operations
            .run
            .as_ref()
            .unwrap()
            .pending_steers
            .is_empty());
        assert_eq!(
            steer_accounting(&side).await,
            (steps, 1),
            "the end places the steer once, without starting a step"
        );
        assert!(side.registry.stop_and_seal().await);
        if frozen {
            let reopened = side.restarted().await;
            resume_command(&reopened).await;
            assert_eq!(steer_accounting(&reopened).await, (steps, 1));
            assert_eq!(story(&reopened).await, after);
            assert_eq!(reopened.status().await["state"], "cancelled");
            let runtime = reopened.registry.store_runtime().unwrap();
            let view = runtime.current_view(&reopened.key).await.unwrap().unwrap();
            let persisted = view.operations.harness_freeze.as_ref().unwrap();
            assert_eq!(persisted.move_id(), "move-one");
            assert_eq!(persisted.request_key(), "freeze-one");
            assert!(reopened.executor.provider.inner.calls().is_empty());
            assert!(reopened.registry.stop_and_seal().await);

            let thawed = reopened.restarted().await;
            seed(&thawed, &[thaw()]).await;
            resume_command(&thawed).await;
            assert_eq!(steer_accounting(&thawed).await, (steps, 1));
            assert_eq!(story(&thawed).await, after);
            let runtime = thawed.registry.store_runtime().unwrap();
            let view = runtime.current_view(&thawed.key).await.unwrap().unwrap();
            assert!(view.operations.harness_freeze.is_none());
            assert!(thawed.executor.provider.inner.calls().is_empty());
            assert!(thawed.registry.stop_and_seal().await);
        }
    }
    assert_eq!(finishes, ["end Cancelled None", "end Cancelled None"]);
    assert!(original.registry.stop_and_seal().await);
}

#[path = "restart/harness_freeze.rs"]
mod harness_freeze;

async fn steer_accounting(side: &Side) -> (usize, usize) {
    use broca_session_store::record::Record;
    let view = side
        .registry
        .store_runtime()
        .unwrap()
        .current_view(&side.key)
        .await
        .unwrap()
        .unwrap();
    let mut steps = 0;
    let mut placements = 0;
    for (_, record) in view.records_from(0).await.unwrap() {
        match record {
            Record::StepStart(step) if step.run_id == "r1" => steps += 1,
            Record::Input(input)
                if serde_json::to_string(&input.message)
                    .unwrap()
                    .contains("accepted steer") =>
            {
                assert_eq!(input.run_id, "r1", "the steer belongs to the cancelled run");
                placements += 1;
            }
            _ => {}
        }
    }
    (steps, placements)
}

cipher_tests!(a_damaged_short_lived_chat_is_repaired_and_its_paused_turn_goes_on);

/// A chat with a storage policy, whose log lost its first frame in a power cut while its run was
/// paused for the restart. The start's sweep repairs it and the run goes on, also when the first
/// retention pass met the chat before the sweep did.
async fn a_damaged_short_lived_chat_is_repaired_and_its_paused_turn_goes_on(cipher: Cipher) {
    use broca_records::session_storage::StorageClass;
    use broca_session_store::backend::{LocalBackend, SessionAddr};
    use cortexkit_role_llm_runner::session_retention::{Keep, RetentionPolicy};

    for pass_first in [false, true] {
        let dir = scratch_dir();
        let key = BindIdentity::new(dir.join("project"), "restart-comparison", "s1");
        let side = async |steps| {
            let (dir, key) = (dir.clone(), key.clone());
            let side = Side::at(dir, key, true, cipher, steps, Arc::default(), None).await;
            let leases = Arc::new(FileLeaseStore::new(side.dir.join("leases")));
            let service = crate::retention::RetentionService::new(&side.dir, leases).unwrap();
            side.registry.set_retention_service(Arc::new(service));
            side
        };
        let original = side(vec![super::super::super::tests::auth_failure()]).await;
        *original.executor.pause_as.lock().unwrap() = Some(broca_protocol::PauseReason::Restart);
        let mut first = request("first");
        first.on_restart = Some(broca_protocol::request::OnRestart::Resume);
        first.retention_policy = Some(RetentionPolicy::new(Keep::days(1), 0, false, false));
        let sent = original
            .registry
            .route_submission_with_order(
                &key,
                RunId("r1".into()),
                first,
                RunKind::FreshOrResume,
                SendKey::Minted,
                false,
                broca_protocol::Delivery::Queue,
                None,
                None,
                None,
                None,
                None,
                false,
                None,
            )
            .await
            .unwrap();
        assert!(matches!(sent, SendOutcome::Active { .. }));
        original.idle().await;
        assert!(original.registry.stop_and_seal().await);
        let before = story(&original).await;
        let last = before.last().unwrap();
        assert!(last.starts_with("pause r1 Restart"), "{before:?}");

        let restarted = side(vec![super::super::super::tests::text_step("m2", "done")]).await;
        let runtime = restarted.registry.store_runtime().unwrap();
        assert_eq!(
            runtime.class_of(&key).unwrap(),
            Some(StorageClass::Ephemeral)
        );
        let root = StorageClass::Ephemeral.store_root(&dir);
        let addr = SessionAddr(broca_core::session_addr(&key));
        let at = Session::stored_position(&LocalBackend::new(&root), &addr, runtime.deployment())
            .await
            .unwrap()
            .unwrap();
        let log = root
            .join("logs")
            .join(&addr.0)
            .join(broca_session_store::codec::hex(&at.log.0));
        let mut bytes = std::fs::read(&log).unwrap();
        bytes[60] ^= 0x40;
        std::fs::write(&log, bytes).unwrap();
        assert!(runtime.current_view(&key).await.is_err());

        if pass_first {
            let now_ms = crate::store_awaits::now_ms();
            assert_eq!(restarted.registry.sweep_once(now_ms).await.unwrap(), 0);
            assert_eq!(story(&restarted).await, before);
        }
        restarted.registry.enable_restart_resumes();
        let sweep = restarted.registry.recover_store_crash_orphans().await;
        let sweep = sweep.unwrap();
        assert!(sweep.failed.is_empty(), "{sweep:?}");
        ended_without_reading(&restarted, "r1").await;
        assert_eq!(restarted.status().await["state"], "completed");
        assert_eq!(restarted.executor.provider.inner.calls().len(), 1);
        let after = story(&restarted).await;
        assert_eq!(after[..before.len()], before, "{after:?}");
        assert!(restarted.registry.stop_and_seal().await);
    }
}
