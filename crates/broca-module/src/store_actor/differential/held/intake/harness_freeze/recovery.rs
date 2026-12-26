use super::*;
use crate::store_actor::differential::held::harness_freeze::thaw_parked;
use broca_session_store::record::CallOutcome;

async fn assert_completed_once(side: &Side, event_id: &str) {
    broca_test_support::wait_until("saved entry completes without feed delivery", || async {
        let result = side.result().await;
        if result["state"] == "completed" {
            Ok(())
        } else {
            Err(result["state"].to_string())
        }
    })
    .await;
    side.idle().await;
    let records = all_records(side).await;
    assert_eq!(
        records
            .iter()
            .filter(|(_, r)| matches!(r, Record::HarnessHeldResult(_)))
            .count(),
        1
    );
    assert_eq!(
        records
            .iter()
            .filter(|(_, r)| matches!(r, Record::RunEnd(_)))
            .count(),
        1
    );
    let outcomes: Vec<_> = records
        .iter()
        .filter_map(|(_, r)| match r {
            Record::ToolOutcome(outcome) => Some(outcome.outcome),
            _ => None,
        })
        .collect();
    assert_eq!(outcomes, [CallOutcome::Completed]);
    let replies: Vec<_> = records
        .iter()
        .filter_map(|(_, r)| match r {
            Record::ToolReply(reply) => Some(&reply.result.output),
            _ => None,
        })
        .collect();
    assert_eq!(
        replies,
        [&ToolOutput::Text {
            text: format!("late answer from {event_id}").into()
        }]
    );
    assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 1);
    assert_eq!(side.executor.provider.inner.calls().len(), 1);
    assert!(side.executor.slots.is_empty());
}

#[tokio::test]
async fn receipt_free_feed_after_thaw_bypasses_the_live_continuation_and_survives_its_crash() {
    let source = parked().await;
    let frozen = frozen_from(&source).await;
    let rig = Intake::new(&frozen).await;
    rig.tick().await;
    assert_eq!(rig.feed.acks.lock().unwrap().len(), 1);
    assert!(frozen.registry.stop_and_seal().await);

    let thawing = frozen.restarted().await;
    thawing.registry.enable_restart_resumes();
    let actor = thawing.registry.actor_for(&thawing.key).await.unwrap();
    assert_saved_winner(&thawing).await;
    let replay = Intake::for_key(&thawing, rig.key.clone()).await;
    assert_replay_receipts(&replay, &[None, None]);
    let cut = RunCut::default();
    *thawing.executor.before_resume.lock().unwrap() = Some(cut.clone());
    thaw_parked(&thawing, &actor).await;
    cut.wait("thaw handed the saved call to the run task before its terminal")
        .await;
    assert_eq!(
        thawing
            .executor
            .saved_resume_attempts
            .load(Ordering::SeqCst),
        1
    );
    let before = position(&thawing).await;
    replay.feed.refuse_ack.store(true, Ordering::SeqCst);
    assert!(replay.intake.tick_for_test("tools").await.is_err());
    assert_replay_receipts(
        &replay,
        &[Some(Disposition::Delivered), Some(Disposition::NoOp)],
    );
    replay.feed.refuse_ack.store(false, Ordering::SeqCst);
    replay.tick().await;
    assert_eq!(replay.feed.acks.lock().unwrap().len(), 1);
    assert_eq!(replay.delivery.calls.load(Ordering::SeqCst), 0);
    assert!(thawing.executor.slots.is_empty());
    assert_eq!(position(&thawing).await, before);
    assert!(ledger(&thawing)
        .await
        .iter()
        .all(|(_, r)| !matches!(r, Record::ToolOutcome(_))));

    let cold = thawing.restarted().await;
    let empty = Intake::for_key(&cold, rig.key.clone()).await;
    empty.feed.entries.lock().unwrap().clear();
    // Let the first actor continue only after the restart has copied the pre-terminal state.
    cut.proceed.notify_one();
    cold.registry.enable_restart_resumes();
    cold.registry.actor_for(&cold.key).await.unwrap();
    empty.tick().await;
    assert_completed_once(&cold, "event-1").await;
    assert_eq!(
        cold.executor.saved_resume_attempts.load(Ordering::SeqCst),
        1
    );
    assert_unacked(&empty);
    assert_eq!(empty.delivery.calls.load(Ordering::SeqCst), 0);
    assert_completed_once(&thawing, "event-1").await;
    assert_eq!(
        thawing
            .executor
            .saved_resume_attempts
            .load(Ordering::SeqCst),
        1
    );
    assert!(cold.registry.stop_and_seal().await);
    assert!(thawing.registry.stop_and_seal().await);
    assert!(source.registry.stop_and_seal().await);
}

#[tokio::test]
async fn acked_feed_save_is_found_by_startup_sweep_in_hot_and_sealed_chats() {
    for sealed in [false, true] {
        let source = parked().await;
        let frozen = frozen_from(&source).await;
        let rig = Intake::new(&frozen).await;
        rig.tick().await;
        assert_eq!(rig.feed.acks.lock().unwrap().len(), 1);
        let recovered = frozen.restarted().await;
        let mut session = load_at_crash(&recovered).await;
        assert!(session
            .head()
            .features
            .iter()
            .any(|name| name == HARNESS_FREEZE_FEATURE));
        if sealed {
            session.seal(None, 1_000).await.unwrap();
        }
        assert_eq!(
            session
                .open_log_records()
                .await
                .unwrap()
                .iter()
                .any(|(_, r)| matches!(r, Record::HarnessHeldResult(_))),
            !sealed
        );
        session.close().await.unwrap();
        assert!(recovered.registry.open_handle(&recovered.key).is_none());
        recovered.registry.enable_restart_resumes();
        let sweep = recovered
            .registry
            .recover_store_crash_orphans()
            .await
            .unwrap();
        assert!(sweep.failed.is_empty());
        assert_eq!(sweep.recovered, 1);
        let actor = recovered
            .registry
            .open_handle(&recovered.key)
            .expect("startup found the frozen chat");
        assert_saved_winner(&recovered).await;
        thaw_parked(&recovered, &actor).await;
        assert_completed_once(&recovered, "event-1").await;

        assert!(recovered.registry.stop_and_seal().await);
        let ended = recovered.restarted().await;
        assert_eq!(terminal(&ended).await.1.len(), 1);
        assert!(ended.executor.provider.inner.calls().is_empty());
        assert!(ended.registry.stop_and_seal().await);
        assert!(frozen.registry.stop_and_seal().await);
        assert!(source.registry.stop_and_seal().await);
    }
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_failed_frozen_save_pins_one_feed_but_not_its_later_chat() {
    let source = parked().await;
    let side = source
        .restarted_with_steps(vec![
            crate::store_actor::tests::read_step("m2"),
            crate::store_actor::tests::text_step("m3", "later chat done"),
        ])
        .await;
    seed(&side, &[freeze()]).await;
    side.registry.actor_for(&side.key).await.unwrap();
    side.idle().await;
    let live = keep_writer_open(&side).await;
    let rig = Intake::new(&side).await;
    let later = BindIdentity::new(&side.key.project_root, &side.key.harness, "later-chat");
    side.send_to(&later).await;
    broca_test_support::wait_until("later chat parks on its own hold", || async {
        match side.registry.route_status(&later).await {
            Ok(LineageStatus::Idle) => Ok(()),
            other => Err(format!("{other:?}")),
        }
    })
    .await;
    let later_status = serde_json::to_value(
        side.registry
            .run_status(&later, RunId("r1".into()))
            .await
            .unwrap(),
    )
    .unwrap();
    let later_key = later_status["held_calls"][0]["call_key"].as_str().unwrap();
    rig.store
        .register_group(&[LateResultRegistration {
            lineage: later_key.rsplit_once(':').unwrap().0.to_owned(),
            call_key: later_key.to_owned(),
            module: "tools".into(),
            bind: later.clone(),
            scope: None,
            routed: false,
        }])
        .await
        .unwrap();
    rig.feed.entries.lock().unwrap()[1].call_key = later_key.to_owned();
    rig.feed.cursor_seq.store(2, Ordering::SeqCst);
    let failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reached = failed.clone();
    broca_session_store::backend::before_next_log_sync_for_test(store_root(&side), move || {
        reached.store(true, Ordering::SeqCst);
        Err(std::io::Error::other("synthetic WAL sync failure"))
    });
    rig.tick().await;
    drop(live);
    assert!(failed.load(Ordering::SeqCst));
    assert_unacked(&rig);
    assert_replay_receipts(&rig, &[None, Some(Disposition::Delivered)]);
    broca_test_support::wait_until("later chat completes past the cursor pin", || async {
        let result = serde_json::to_value(
            side.registry
                .run_result(&later, RunId("r1".into()))
                .await
                .unwrap(),
        )
        .unwrap();
        if result["state"] == "completed" {
            Ok(())
        } else {
            Err(result["state"].to_string())
        }
    })
    .await;
    let later_terminal = async |reader: &Side| {
        let runtime = reader.registry.store_runtime().unwrap();
        runtime
            .current_view(&later)
            .await
            .unwrap()
            .unwrap()
            .ledger_tail_until(|r| matches!(r, Record::RunStart(_)))
            .await
            .unwrap()
            .into_iter()
            .filter_map(|(seq, record)| {
                matches!(record, Record::RunEnd(_) | Record::ToolOutcome(_)).then_some(seq)
            })
            .collect::<Vec<_>>()
    };
    let before = later_terminal(&side).await;
    assert_eq!(before.len(), 2);
    // The failed sync leaves the first writer poisoned. Reopen from disk with the same feed
    // and intake receipts, so the retry has to pass a new writer barrier.
    let reopened = side.restarted().await;
    let replay = Intake::with_feed(
        &reopened,
        rig.key.clone(),
        rig.store.clone(),
        rig.feed.clone(),
    );
    replay.tick().await;
    assert_eq!(
        rig.feed
            .acks
            .lock()
            .unwrap()
            .iter()
            .map(|cursor| cursor.seq)
            .collect::<Vec<_>>(),
        [2],
        "{:?}",
        replay.intake.stuck_deliveries()
    );
    assert_eq!(later_terminal(&reopened).await, before);
    assert_eq!(
        side.executor.provider.inner.calls().len(),
        2,
        "only the later chat ran"
    );
    assert!(reopened.executor.provider.inner.calls().is_empty());
    assert!(reopened.executor.slots.is_empty());
    let records = ledger(&reopened).await;
    assert_eq!(
        records
            .iter()
            .filter(|(_, r)| matches!(r, Record::HarnessHeldResult(_)))
            .count(),
        1
    );
    assert!(records
        .iter()
        .all(|(_, r)| !matches!(r, Record::ToolOutcome(_))));
    assert_eq!(
        reopened.status().await["held_calls"][0]["call_key"],
        rig.key
    );
    assert!(reopened.registry.stop_and_seal().await);
    let _ = side.registry.stop_and_seal().await;
    assert!(source.registry.stop_and_seal().await);
}
