use super::*;
use crate::store_actor::differential::held::harness_freeze::{freeze, load_at_crash, seed};
use crate::store_actor::differential::held::{intake::Intake, synthetic_session_hold};
use crate::store_actor::{held::saving::ParkedOffer, StoreActor};
use base64::{engine::general_purpose::STANDARD, Engine};
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::session::Session;

mod crash_wake;
mod puller;
mod settlement;

const OTHER_IMAGE: &[u8] = include_bytes!(
    "../../../../../../../broca-provider/examples/media-live/fixtures/tool-image.png"
);

fn picture(text: &str, bytes: &[u8]) -> Value {
    json!({"content": [{"text": text}, {"data": STANDARD.encode(bytes)}, {"text": "after"}]})
}

async fn empty_session(side: &Side) -> Session<LocalBackend> {
    let runtime = side.registry.store_runtime().unwrap();
    let root = StorageClass::Ordinary.store_root(&side.dir);
    Session::create(
        LocalBackend::for_state_root(root, &side.dir),
        SessionAddr(broca_core::session_addr(&side.key)),
        crate::store_open::triple(&side.key),
        runtime.deployment(),
        false,
    )
    .await
    .unwrap()
}

async fn seed_empty_sleeping_chat(side: &Side) {
    let mut session = empty_session(side).await;
    session
        .append(&[synthetic_session_hold(true)], true)
        .await
        .unwrap();
    session.close().await.unwrap();
}

#[tokio::test]
async fn sleeping_intake_saves_the_first_durable_answer_not_the_untaken_deposit() {
    use broca_core::tool_plane::ProviderHeldLifecycle;
    let masked = Masked::new(&[("held", Answer::Held)], &["held"]).await;
    let side = &masked.side;
    seed_empty_sleeping_chat(side).await;
    *masked.hook().ops.lock().unwrap() =
        Some(json!([{"op": "append", "block": 0, "text": " edited"}]));
    let cut = RunCut::default();
    *side.executor.after_held_pause.lock().unwrap() = Some(cut.clone());
    masked.send().await;
    cut.wait("the task already decided to park").await;

    let registration = masked.registration("held");
    let rig = Arc::new(Intake::for_key(side, registration.call_key.clone()).await);
    {
        let mut entries = rig.feed.entries.lock().unwrap();
        entries[0].result = Some(picture("first deposit", OTHER_IMAGE));
        entries[1].result = Some(picture("winning offer", IMAGE));
    }
    let tick = tokio::spawn({
        let rig = rig.clone();
        async move { rig.tick().await }
    });
    broca_test_support::wait_until("the feed deposited its first event", || async {
        side.executor
            .slots
            .result_waits(&side.key, &registration.call_key)
            .then_some(())
            .ok_or_else(|| "the slot has no deposit".into())
    })
    .await;
    assert!(!tick.is_finished());
    assert_eq!(masked.hook().count(), 0);
    assert_eq!(rig.acks(), 0);
    cut.proceed.notify_one();
    broca_test_support::wait_for("the untaken deposit releases the feed", tick, || {
        "the feed never reached the second offer".into()
    })
    .await
    .unwrap();
    assert_eq!(rig.acks(), 0, "the first event still pins the cursor");
    assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), 2);
    let saved = masked.saved().await;
    assert_eq!(saved.len(), 1);
    assert_eq!(saved[0].event_id, "event-2");
    assert_eq!(saved[0].media.len(), 1);
    assert_eq!(media_object_count(&side.dir), 1);
    assert!(saved[0].hooked.is_some());
    assert_eq!(
        *masked.hook().seen.lock().unwrap(),
        [["winning offer", "after"]]
    );
    let ToolOutput::Parts { parts } = &saved[0].result.output else {
        panic!("the edited answer must keep the picture and both texts");
    };
    assert_eq!(
        parts[0],
        ToolOutputPart::Text {
            text: "winning offer edited".into()
        }
    );
    assert!(matches!(&parts[1], ToolOutputPart::Media { media }
        if media == &broca_core::media_validation::validate_media(IMAGE, "image/png").unwrap()));

    rig.tick().await;
    assert_eq!(rig.acks(), 1);
    assert_eq!(
        rig.delivery.calls.load(Ordering::SeqCst),
        2,
        "the losing event is classified without delivery"
    );
    assert_eq!(masked.saved().await.len(), 1);
    assert_eq!(masked.hook().count(), 1);
    assert!(side.executor.slots.is_empty());
    assert_eq!(side.executor.provider.inner.calls().len(), 1);
    assert_eq!(side.script().dispatched.lock().unwrap().len(), 1);
    assert_eq!(
        side.executor.saved_resume_attempts.load(Ordering::SeqCst),
        0
    );
    assert!(side.records().await.iter().all(|record| !matches!(
        record,
        Record::ToolReply(_) | Record::ToolOutcome(_) | Record::Resumed(_)
    )));
    assert!(side.registry.stop_and_seal().await);
}

async fn loaded_actor(side: &Side) -> StoreActor<LocalBackend> {
    let session = load_at_crash(side).await;
    let runtime = side.registry.store_runtime().unwrap();
    let class = runtime.class_of(&side.key).unwrap().unwrap();
    let parts = runtime.parts_for(class, session.head().cipher()).clone();
    StoreActor::new(
        side.key.clone(),
        session,
        side.executor.clone(),
        Box::new(parts),
    )
}

fn offer(masked: &Masked, actor: &StoreActor<LocalBackend>) -> ParkedOffer {
    let run = actor.unfinished_run().unwrap();
    let held = run.open_batch.as_ref().unwrap().held_reply(0).unwrap();
    ParkedOffer {
        slots: masked.side.executor.slots.clone(),
        registration: masked.registration(&held.tool_call_id.0),
        tool_call_id: held.tool_call_id.clone(),
        event_id: "offer".into(),
        run_id: run.run_id.clone(),
        batch_id: held.batch_id.clone(),
        module: held.module.clone(),
    }
}

#[tokio::test]
async fn sleeping_intake_rechecks_off_after_settlement_and_keeps_freeze_file_deferral() {
    let source = Masked::new(&[("held", Answer::Held)], &["held"]).await;
    let broca_protocol::SendScope::Stamped(mut stamp) =
        crate::store_actor::differential::head_scope(owner())
    else {
        unreachable!("the rig's scope is stamped");
    };
    stamp.scope.scope_ref = "held-call-scope".into();
    let scope = stamp.scope.clone();
    source
        .send_with(|request| request.scope = broca_protocol::SendScope::Stamped(stamp))
        .await;
    source.side.idle().await;
    let start = source
        .side
        .records()
        .await
        .into_iter()
        .find_map(|record| match record {
            Record::RunStart(start) => Some(start),
            _ => None,
        })
        .unwrap();
    assert_eq!(start.scope, Some(serde_json::to_value(&scope).unwrap()));
    for (frozen, files, withheld) in [
        (false, true, false),
        (true, true, false),
        (true, true, true),
        (true, false, false),
    ] {
        let masked = source.restarted().await;
        let side = &masked.side;
        // An unusable hook replacement withholds the picture and leaves only the runner's error.
        let block = if withheld { 9 } else { 0 };
        *masked.hook().ops.lock().unwrap() =
            Some(json!([{"op": "replace", "block": block, "value": "edited"}]));
        seed(side, &[synthetic_session_hold(true)]).await;
        if frozen {
            seed(side, &[freeze()]).await;
        }
        let rig = Intake::for_key(side, masked.registration("held").call_key).await;
        let mut actor = loaded_actor(side).await;
        let offer = offer(&masked, &actor);
        let id = &offer.tool_call_id;
        let result = if files {
            super::super::super::intake::reply_with_pictures(id, &picture("before", IMAGE))
        } else {
            UncutResult::within_limits(ToolResult {
                tool_call_id: id.clone(),
                output: ToolOutput::Text {
                    text: "before".into(),
                },
                cut: None,
                provider_error_code: None,
                refused: false,
                is_error: false,
            })
        };
        let before = masked.hook().count();
        let settled = actor
            .settle_parked_offer(&offer, result, None)
            .await
            .unwrap();
        assert_eq!(masked.hook().count(), before + 1);
        assert_eq!(
            masked.hook().scopes.lock().unwrap()[before],
            Some(scope.clone())
        );
        actor
            .append_own(synthetic_session_hold(false))
            .await
            .unwrap();
        let position = actor.session.next_seq();
        let result = actor.save_parked_answer(offer, settled).await;
        match (frozen, files, result) {
            (false, true, Err(reason)) => {
                assert_eq!(
                    reason,
                    "the session hold was lifted before saving the held answer"
                );
                assert_eq!(actor.session.next_seq(), position);
            }
            (true, true, Err(reason)) => {
                assert_eq!(reason, crate::held_slots::HELD_UNTIL_THAW);
                assert_eq!(actor.session.next_seq(), position);
            }
            (true, false, Ok(HeldIntakeDecision::Saved)) => {
                assert_eq!(actor.session.next_seq(), position + 1);
            }
            _ => panic!("the final gates must govern the settled offer"),
        }
        actor.session.close().await.unwrap();
        assert_eq!(rig.acks(), 0);
        assert_eq!(media_object_count(&side.dir), 0);
        let saved = masked.saved().await;
        assert_eq!(saved.len(), usize::from(frozen && !files));
        if let [saved] = &saved[..] {
            assert_eq!(saved.result.output.model_text(), "edited");
            assert!(saved.hooked.is_some());
            assert!(saved.media.is_empty());
        }
        if !frozen {
            rig.feed.entries.lock().unwrap()[0].result = Some(picture("before", IMAGE));
            rig.tick().await;
            assert_eq!(rig.acks(), 1);
            masked.completed().await;
            assert_eq!(masked.hook().count(), before + 2);
            assert!(masked.saved().await.is_empty());
            assert_eq!(media_object_count(&side.dir), 1);
        }
        assert!(side.registry.stop_and_seal().await);
    }
    assert!(source.side.registry.stop_and_seal().await);
}

#[tokio::test]
async fn sleeping_intake_refusal_after_off_can_leave_only_the_edited_saved_output() {
    use broca_core::saved_output::OutputFolder;
    use cortexkit_role_llm_runner::saved_output::{file_name, folder};

    let source = Masked::new(&[("held", Answer::Held)], &["held"]).await;
    source.send().await;
    source.side.idle().await;
    let masked = source.restarted().await;
    let side = &masked.side;
    let data = side.dir.join("outputs");
    std::fs::create_dir(&data).unwrap();
    *masked.hook().outputs.lock().unwrap() = Some(OutputFolder::new(&data).unwrap());
    seed(side, &[synthetic_session_hold(true)]).await;
    let rig = Intake::for_key(side, masked.registration("held").call_key).await;
    let mut actor = loaded_actor(side).await;
    let offer = offer(&masked, &actor);
    let saved_output = folder(&data, "broca", "broca", &side.key.session)
        .unwrap()
        .join(file_name(&offer.registration.call_key));
    let answer = ToolResult {
        tool_call_id: offer.tool_call_id.clone(),
        output: ToolOutput::Text {
            text: long_text().into(),
        },
        cut: None,
        provider_error_code: None,
        refused: false,
        is_error: false,
    };
    let settled = actor
        .settle_parked_offer(&offer, answer.into(), None)
        .await
        .unwrap();
    actor
        .append_own(synthetic_session_hold(false))
        .await
        .unwrap();
    let position = actor.session.next_seq();
    assert!(matches!(actor.save_parked_answer(offer, settled).await,
        Err(reason) if reason == "the session hold was lifted before saving the held answer"));
    assert_eq!(actor.session.next_seq(), position);
    actor.session.close().await.unwrap();
    assert_eq!(rig.acks(), 0);
    assert_eq!(masked.hook().count(), 1);
    assert!(masked.saved().await.is_empty());
    assert_eq!(media_object_count(&side.dir), 0);
    assert_eq!(
        std::fs::read_to_string(saved_output).unwrap(),
        long_text().replace(KEY, MASK)
    );
    rig.feed.entries.lock().unwrap()[0].result = Some(json!({"content": [{"text": long_text()}]}));
    rig.tick().await;
    assert_eq!(rig.acks(), 1);
    masked.completed().await;
    assert_eq!(masked.hook().count(), 2);
    assert!(masked.saved().await.is_empty());
    assert!(side.registry.stop_and_seal().await);
    assert!(source.side.registry.stop_and_seal().await);
}

#[tokio::test]
async fn sleeping_intake_withheld_picture_has_no_object_and_remains_settled() {
    let source = Masked::new(&[("held", Answer::Held)], &["held"]).await;
    source.send().await;
    source.side.idle().await;
    let masked = source.restarted().await;
    seed(&masked.side, &[synthetic_session_hold(true)]).await;
    *masked.hook().ops.lock().unwrap() =
        Some(json!([{"op": "replace", "block": 9, "value": "unusable"}]));
    let registration = masked.registration("held");
    let rig = Intake::for_key(&masked.side, registration.call_key.clone()).await;
    rig.feed.entries.lock().unwrap()[0].result = Some(picture("before", IMAGE));
    rig.tick().await;
    assert_eq!(rig.acks(), 1);
    assert_eq!(masked.hook().count(), 1);
    let saved = masked.saved().await;
    assert_eq!(saved.len(), 1);
    assert!(saved[0].media.is_empty());
    assert_eq!(media_object_count(&masked.side.dir), 0);
    assert_eq!(
        saved[0].hooked.as_ref().unwrap().reason.as_deref(),
        Some("post_tool_unavailable")
    );
    assert!(masked.side.registry.stop_and_seal().await);
    assert!(source.side.registry.stop_and_seal().await);
}

#[tokio::test]
async fn sleeping_intake_tests_unknown_outcome_after_capture_before_hooks() {
    let source = Masked::new(&[("held", Answer::Held)], &["held"]).await;
    source.send().await;
    source.side.idle().await;
    let masked = source.restarted().await;
    seed(&masked.side, &[synthetic_session_hold(true)]).await;
    let id = ToolCallId("held".into());
    let unknown = broca_core::tool_results::live_outcome_unknown_result(&id, "the route closed");
    let mut before_capture = unknown.clone();
    before_capture.output = ToolOutput::Text {
        text: "uncaptured form".into(),
    };
    let answer = UncutResult::within_limits(before_capture).with_files(
        unknown.clone().into(),
        None,
        Default::default(),
    );
    let result = masked
        .side
        .registry
        .route_held_result(HeldIntake {
            slots: masked.side.executor.slots.clone(),
            registration: masked.registration("held"),
            event_id: "unknown".into(),
            tool_call_id: id,
            result: Some(answer),
        })
        .await
        .unwrap();
    assert!(matches!(result, HeldIntakeDecision::Saved));
    assert_eq!(masked.hook().count(), 0);
    let saved = masked.saved().await;
    assert_eq!(saved.len(), 1);
    assert_eq!(saved[0].result, unknown);
    assert!(saved[0].hooked.is_none());
    assert!(saved[0].media.is_empty());
    assert!(masked.side.registry.stop_and_seal().await);
    assert!(source.side.registry.stop_and_seal().await);
}

#[tokio::test]
async fn sleeping_intake_stop_during_hooks_does_not_save_or_ack_a_captured_picture() {
    stop_during_picture_hook(false).await;
}

#[tokio::test]
async fn sleeping_intake_stop_all_ends_the_turn_before_the_picture_hook_answers() {
    stop_during_picture_hook(true).await;
}

async fn stop_during_picture_hook(stop_all: bool) {
    let source = Masked::new(&[("held", Answer::Held)], &["held"]).await;
    source.send().await;
    source.side.idle().await;
    let masked = source.restarted().await;
    let side = &masked.side;
    seed(side, &[synthetic_session_hold(true)]).await;
    masked.hook().stuck.store(true, Ordering::SeqCst);
    let rig = Arc::new(Intake::for_key(side, masked.registration("held").call_key).await);
    {
        let mut entries = rig.feed.entries.lock().unwrap();
        entries.truncate(1);
        entries[0].result = Some(picture("before", IMAGE));
    }
    let tick = tokio::spawn({
        let rig = rig.clone();
        async move { rig.tick().await }
    });
    masked.asked().await;
    assert_eq!(rig.acks(), 0);
    let actor = side.registry.actor_for(&side.key).await.unwrap();
    let (reply, read) = tokio::sync::oneshot::channel();
    assert!(actor
        .send(crate::actor::LineageCmd::Status { reply })
        .await
        .is_ok());
    let status =
        broca_test_support::wait_for("the actor serves a read during the hook", read, String::new)
            .await
            .unwrap();
    assert!(matches!(status, LineageStatus::Idle));
    assert!(!tick.is_finished());
    if stop_all {
        let (ask, hold, answer) = crate::store_actor::stop_all_tests::ask("stop-picture", "r1");
        assert!(actor
            .send(crate::actor::LineageCmd::StopAll(Box::new(ask)))
            .await
            .is_ok());
        let ended = broca_test_support::wait_for("the turn ends during the hook", answer, || {
            "Stop everything is waiting for the picture hook".into()
        })
        .await
        .unwrap();
        assert!(matches!(ended, crate::stop_all::Ended::Stopped(_)));
        assert!(!tick.is_finished());
        assert_eq!(rig.acks(), 0);
        drop(hold);
    } else {
        assert!(matches!(
            side.registry
                .route_cancel(&side.key, RunId("r1".into()))
                .await
                .unwrap(),
            crate::actor::CancelOutcome::Ack
        ));
    }
    masked.hook().answer_now.notify_one();
    broca_test_support::wait_for("the hook returns after the stop", tick, String::new)
        .await
        .unwrap();
    assert_eq!(rig.acks(), 0);
    assert!(masked.saved().await.is_empty());
    assert_eq!(media_object_count(&side.dir), 0);
    assert_eq!(side.result().await["state"], "cancelled");
    assert!(side
        .records()
        .await
        .iter()
        .all(|record| !matches!(record, Record::ToolReply(reply) if !reply.media.is_empty())));
    assert!(side.registry.stop_and_seal().await);
    assert!(source.side.registry.stop_and_seal().await);
}

#[tokio::test]
async fn sleeping_intake_distinguishes_a_missing_sibling_outcome_from_a_recorded_unknown() {
    let source = Masked::over(
        Side::scripted(
            Cipher::None,
            Script::new(
                &[("held", Answer::Held), ("sibling", Answer::Lost)],
                &["sibling"],
            ),
            vec![calls_step(&[("held", "read"), ("sibling", "read")])],
        )
        .await,
    );
    *source.side.executor.tools.6.lock().unwrap() = vec!["held"];
    source.send().await;
    source.side.script().all_sent(&["held", "sibling"]).await;
    broca_test_support::wait_until("the hold syncs before the sibling answers", || async {
        let status = source.side.status().await;
        (status["held_calls"].as_array().map_or(0, Vec::len) == 1)
            .then_some(())
            .ok_or_else(|| status.to_string())
    })
    .await;
    let missing = source.restarted().await;
    let recorded = missing.restarted().await;
    source.side.script().let_answer("sibling");
    source.side.idle().await;
    let mut unknown: Vec<_> = source
        .side
        .records()
        .await
        .into_iter()
        .filter(|record| match record {
            Record::ToolReply(reply) => reply.result.tool_call_id.0 == "sibling",
            Record::ToolOutcome(outcome) => outcome.tool_call_id.0 == "sibling",
            _ => false,
        })
        .collect();
    assert_eq!(unknown.len(), 2);
    assert!(matches!(&unknown[1], Record::ToolOutcome(outcome)
        if outcome.outcome == broca_session_store::record::CallOutcome::Unknown));

    seed(&missing.side, &[synthetic_session_hold(true)]).await;
    let mut actor = loaded_actor(&missing.side).await;
    let run = actor.unfinished_run().unwrap();
    assert!(run.paused.is_none());
    assert!(!crate::store_actor::recovery_decision::waits_on_hold(
        run, false
    ));
    let registration = missing.registration("held");
    let id = ToolCallId("held".into());
    let result = super::super::super::intake::reply_with_pictures(&id, &picture("before", IMAGE));
    let first = actor
        .accept_held_result(
            HeldIntake {
                slots: missing.side.executor.slots.clone(),
                registration,
                event_id: "missing-sibling".into(),
                tool_call_id: id,
                result: Some(result),
            },
            None,
        )
        .await;
    assert!(first.is_err());
    assert_eq!(missing.hook().count(), 0);
    actor.session.close().await.unwrap();
    missing.side.registry.enable_restart_resumes();
    missing
        .side
        .registry
        .actor_for(&missing.side.key)
        .await
        .unwrap();
    missing.side.idle().await;
    assert!(missing.saved().await.is_empty());
    assert!(missing
        .side
        .records()
        .await
        .iter()
        .any(|record| matches!(record, Record::RunEnd(_))));
    assert!(missing.side.executor.provider.inner.calls().is_empty());
    assert!(missing.side.registry.stop_and_seal().await);

    unknown.push(synthetic_session_hold(true));
    seed(&recorded.side, &unknown).await;
    let rig = Intake::for_key(&recorded.side, recorded.registration("held").call_key).await;
    rig.feed.entries.lock().unwrap()[0].result = Some(picture("before", IMAGE));
    rig.tick().await;
    assert_eq!(rig.acks(), 1);
    assert_eq!(recorded.hook().count(), 1);
    assert_eq!(recorded.saved().await[0].media.len(), 1);
    assert!(recorded.side.executor.provider.inner.calls().is_empty());
    assert_eq!(recorded.side.script().dispatched.lock().unwrap().len(), 2);
    assert!(recorded.side.registry.stop_and_seal().await);
    assert!(source.side.registry.stop_and_seal().await);
}
