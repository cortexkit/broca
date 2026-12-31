use super::*;
use crate::store_actor::differential::held::synthetic_session_hold;
use base64::{engine::general_purpose::STANDARD, Engine};
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::session::Session;

const PNG: &[u8] =
    include_bytes!("../../../../../../../broca-provider/examples/media-live/fixtures/image.png");

fn picture(bytes: &[u8], padded: bool) -> Value {
    json!({"content": [{"text": "before"}, {"data": STANDARD.encode(bytes), "padded": padded}, {"text": "after"}]})
}

async fn cut_before_pause(source: &Side, class: StorageClass) -> (Side, String) {
    let mut prefix = Vec::new();
    for (_, record) in all_records(source).await {
        if matches!(record, Record::WriterOpened(_)) {
            continue;
        }
        prefix.push(record);
        if matches!(prefix.last(), Some(Record::ToolHeld(_))) {
            break;
        }
    }
    let Some(Record::ToolHeld(held)) = prefix.last() else {
        panic!("the prefix must end at the ToolHeld barrier");
    };
    let original_key = held.call_key.clone();
    assert!(!prefix
        .iter()
        .any(|record| matches!(record, Record::Pause(_))));
    let mut side = source.restarted().await;
    side.key.session = "cut-before-held-pause".into();
    let address = broca_core::session_addr(&side.key);
    let key = format!("{address}:{}", original_key.rsplit_once(':').unwrap().1);
    for record in &mut prefix {
        match record {
            Record::ToolIntent(intent) if intent.call_key.as_ref() == Some(&original_key) => {
                intent.call_key = Some(key.clone());
            }
            Record::ToolHeld(held) => held.call_key = key.clone(),
            _ => {}
        }
    }
    let runtime = side.registry.store_runtime().unwrap();
    let mut session = Session::create(
        LocalBackend::for_state_root(class.store_root(&side.dir), &side.dir),
        SessionAddr(address),
        crate::store_open::triple(&side.key),
        runtime.deployment(),
        false,
    )
    .await
    .unwrap();
    prefix.push(synthetic_session_hold(true));
    session.append(&prefix, true).await.unwrap();
    let run = session.operations.run.as_ref().unwrap();
    assert!(run.paused.is_none());
    assert!(crate::store_actor::recovery_decision::waits_on_hold(
        run, false
    ));
    session.close().await.unwrap();
    (side, key)
}

async fn saved_and_parked(side: &Side) -> Arc<HarnessHeldResult> {
    let records = all_records(side).await;
    assert_eq!(records.iter().filter(|(_, r)| matches!(r, Record::Pause(p) if p.reason == broca_protocol::PauseReason::ToolHeld)).count(), 1);
    assert!(records.iter().all(|(_, record)| !matches!(
        record,
        Record::ToolReply(_) | Record::ToolOutcome(_) | Record::Resumed(_) | Record::RunEnd(_)
    )));
    let answers: Vec<_> = records
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::HarnessHeldResult(saved) => Some(saved),
            _ => None,
        })
        .collect();
    let [saved] = &answers[..] else {
        panic!("expected one saved answer, found {}", answers.len());
    };
    assert_eq!(saved.event_id, "event-1");
    assert!(side.executor.provider.inner.calls().is_empty());
    assert_eq!(
        side.executor.saved_resume_attempts.load(Ordering::SeqCst),
        0
    );
    assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 1);
    saved.clone()
}

#[tokio::test]
async fn sleeping_intake_parks_after_the_tool_held_barrier_and_saves_the_picture() {
    let source = parked().await;
    let runtime = source.registry.store_runtime().unwrap();
    let class = runtime.class_of(&source.key).unwrap().unwrap();
    let (side, key) = cut_before_pause(&source, class).await;
    let rig = Intake::for_key(&side, key).await;
    rig.feed.entries.lock().unwrap()[0].result = Some(picture(PNG, false));
    rig.tick().await;
    assert_eq!(rig.acks(), 1);
    assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), 1);
    let saved = saved_and_parked(&side).await;
    assert!(saved.hooked.is_some());
    assert_eq!(saved.media.len(), 1);
    assert_eq!(saved.media[0].part, 1);
    let ToolOutput::Parts { parts } = &saved.result.output else {
        panic!("the picture must remain between the texts");
    };
    assert!(
        matches!(&parts[1], broca_protocol::ToolOutputPart::Media { media }
        if media == &broca_core::media_validation::validate_media(PNG, "image/png").unwrap())
    );
    let summary = crate::late_results_puller::without_output(saved);
    let Record::HarnessHeldResult(summary) = summary else {
        unreachable!()
    };
    assert!(summary.media.is_empty());
    assert_eq!(summary.result.output, ToolOutput::Text { text: "".into() });
    assert!(side.executor.slots.is_empty());
    assert!(side.registry.stop_and_seal().await);
    assert!(source.registry.stop_and_seal().await);
}

#[cfg(feature = "test-clock")]
#[tokio::test]
async fn sleeping_intake_does_not_save_or_ack_after_the_missing_pause_fails_to_sync() {
    let source = parked().await;
    let runtime = source.registry.store_runtime().unwrap();
    let class = runtime.class_of(&source.key).unwrap().unwrap();
    let (side, key) = cut_before_pause(&source, class).await;
    let rig = Intake::for_key(&side, key).await;
    {
        let mut entries = rig.feed.entries.lock().unwrap();
        entries.truncate(1);
        entries[0].result = Some(picture(PNG, false));
    }
    // Let WriterOpened sync at the open. The next sync belongs to recovery's missing pause.
    let root = store_root(&side);
    broca_session_store::backend::before_next_log_sync_for_test(root.clone(), move || {
        broca_session_store::backend::before_next_log_sync_for_test(root, || {
            Err(std::io::Error::other("synthetic held pause sync failure"))
        });
        Ok(())
    });
    rig.tick().await;
    assert_unacked(&rig);
    assert_replay_receipts(&rig, &[None]);
    let records = all_records(&side).await;
    let pause = records
        .iter()
        .find_map(|(seq, record)| {
            matches!(record, Record::Pause(pause)
        if pause.reason == broca_protocol::PauseReason::ToolHeld)
            .then_some(*seq)
        })
        .unwrap();
    assert!(closed_confirmed_through(&side).await < pause);
    assert!(records
        .iter()
        .all(|(_, record)| !matches!(record, Record::HarnessHeldResult(_))));
    assert_eq!(media_object_count(&side.dir), 0);

    let reopened = side.restarted().await;
    let rig = Intake::with_feed(
        &reopened,
        rig.key.clone(),
        rig.store.clone(),
        rig.feed.clone(),
    );
    rig.tick().await;
    assert_eq!(rig.acks(), 1);
    assert_eq!(saved_and_parked(&reopened).await.media.len(), 1);
    assert_eq!(media_object_count(&reopened.dir), 1);
    assert!(reopened.registry.stop_and_seal().await);
    let _ = side.registry.stop_and_seal().await;
    assert!(source.registry.stop_and_seal().await);
}

#[tokio::test]
async fn sleeping_intake_saves_markers_for_invalid_and_oversized_files_without_hooks() {
    use broca_protocol::content::media_not_shown_marker;
    use broca_protocol::{MediaMarkerReason, ToolOutputPart};
    let source = parked().await;
    for (bytes, padded, reason) in [
        (
            &b"\x89PNG\r\n\x1a\ntruncated"[..],
            false,
            MediaMarkerReason::Undecodable,
        ),
        (PNG, true, MediaMarkerReason::TooLarge),
    ] {
        let side = source.restarted().await;
        seed(&side, &[synthetic_session_hold(true)]).await;
        let rig = Intake::new(&side).await;
        rig.feed.entries.lock().unwrap()[0].result = Some(picture(bytes, padded));
        rig.tick().await;
        assert_eq!(rig.acks(), 1);
        let saved = saved_and_parked(&side).await;
        assert!(saved.hooked.is_some());
        assert!(saved.media.is_empty());
        assert_eq!(media_object_count(&side.dir), 0);
        let metadata = if padded {
            let mut padded = bytes.to_vec();
            padded.resize(LARGEST_PICTURE + 1, 0);
            claimed_picture(&padded)
        } else {
            claimed_picture(bytes)
        };
        let ToolOutput::Parts { parts } = &saved.result.output else {
            panic!("the marker must remain between the texts");
        };
        assert_eq!(
            parts[1],
            ToolOutputPart::Text {
                text: media_not_shown_marker(&metadata, reason).into()
            }
        );
        assert!(side.registry.stop_and_seal().await);
    }
    assert!(source.registry.stop_and_seal().await);
}

#[tokio::test]
async fn sleeping_intake_marks_provenance_replacement_but_not_identical_tool_text() {
    use broca_core::UncutResult;
    use broca_protocol::content::{media_not_shown_marker, ResultCut};
    use broca_protocol::{MediaMarkerReason, ToolOutputPart};
    let source = parked().await;
    let media = broca_core::media_validation::validate_media(PNG, "image/png").unwrap();
    let marker = ToolOutputPart::Text {
        text: media_not_shown_marker(&media, MediaMarkerReason::Provenance).into(),
    };
    let result = |output| ToolResult {
        tool_call_id: ToolCallId("c1".into()),
        output,
        cut: None,
        provider_error_code: None,
        refused: false,
        is_error: false,
    };
    for (part, cut, replaced) in [
        (
            ToolOutputPart::Media {
                media: media.clone(),
            },
            false,
            true,
        ),
        (ToolOutputPart::Media { media }, true, true),
        (marker.clone(), false, false),
    ] {
        let side = source.restarted().await;
        seed(&side, &[synthetic_session_hold(true)]).await;
        let rig = Intake::new(&side).await;
        let registration = rig.store.registrations().unwrap().pop().unwrap();
        let whole = result(ToolOutput::Parts { parts: vec![part] });
        let answer = if cut {
            // The whole answer contains the offending reference, but the already mapped cut does
            // not. Looking only at the saved text cannot tell that provenance replaced anything.
            let mut stored = result(ToolOutput::Text {
                text: "only the cut text".into(),
            });
            stored.cut = Some(ResultCut::new(1, 100));
            UncutResult::over_limits(whole, stored)
        } else {
            UncutResult::within_limits(whole)
        };
        let decision = side
            .registry
            .route_held_result(crate::held_slots::HeldIntake {
                slots: side.executor.slots.clone(),
                registration,
                event_id: "event-1".into(),
                tool_call_id: ToolCallId("c1".into()),
                result: Some(answer),
            })
            .await
            .unwrap();
        assert!(matches!(
            decision,
            crate::held_slots::HeldIntakeDecision::Saved
        ));
        let saved = saved_and_parked(&side).await;
        assert_eq!(saved.hooked.is_some(), replaced);
        assert!(saved.media.is_empty());
        assert_eq!(media_object_count(&side.dir), 0);
        let expected = if cut {
            ToolOutput::Text {
                text: "only the cut text".into(),
            }
        } else {
            ToolOutput::Parts {
                parts: vec![marker.clone()],
            }
        };
        assert_eq!(saved.result.output, expected);
        assert!(side.registry.stop_and_seal().await);
    }
    assert!(source.registry.stop_and_seal().await);
}

#[tokio::test]
async fn sleeping_intake_acknowledges_the_answer_and_a_later_chat_on_the_same_feed() {
    let source = parked().await;
    let side = source
        .restarted_with_steps(vec![
            crate::store_actor::tests::read_step("later-tool"),
            crate::store_actor::tests::text_step("later-done", "done"),
        ])
        .await;
    seed(&side, &[synthetic_session_hold(true)]).await;
    let rig = Intake::new(&side).await;
    let other = BindIdentity::new(&side.key.project_root, &side.key.harness, "later-chat");
    side.send_run_to(&other, "r1").await;
    let key = broca_test_support::wait_until("later chat parks on its call", || async {
        let status = serde_json::to_value(
            side.registry
                .run_status(&other, RunId("r1".into()))
                .await
                .unwrap(),
        )
        .unwrap();
        status["held_calls"][0]["call_key"]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| status.to_string())
    })
    .await;
    rig.store
        .register_group(&[LateResultRegistration {
            lineage: key.rsplit_once(':').unwrap().0.to_owned(),
            call_key: key.clone(),
            module: "tools".into(),
            bind: other.clone(),
            scope: None,
            routed: false,
        }])
        .await
        .unwrap();
    {
        let mut entries = rig.feed.entries.lock().unwrap();
        entries[0].result = Some(picture(PNG, false));
        entries[1].call_key = key;
    }
    rig.feed.cursor_seq.store(2, Ordering::SeqCst);
    assert!(side.registry.slot_state(&side.key).is_none());
    assert!(rig.intake.round_for_test("tools").await);
    assert_eq!(rig.acks(), 1);
    assert_eq!(rig.feed.acks.lock().unwrap()[0].seq, 2);
    assert_eq!(rig.delivery.calls.load(Ordering::SeqCst), 2);
    broca_test_support::wait_until(
        "the later chat completes after its terminal sync",
        || async {
            let status = serde_json::to_value(
                side.registry
                    .run_result(&other, RunId("r1".into()))
                    .await
                    .unwrap(),
            )
            .unwrap();
            (status["state"] == "completed")
                .then_some(())
                .ok_or_else(|| status.to_string())
        },
    )
    .await;
    let records = all_records(&side).await;
    assert!(records.iter().all(|(_, record)| !matches!(
        record,
        Record::ToolReply(_) | Record::RunEnd(_) | Record::ToolOutcome(_) | Record::Resumed(_)
    )));
    let answers: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::HarnessHeldResult(saved) => Some(saved),
            _ => None,
        })
        .collect();
    assert_eq!(answers.len(), 1);
    assert_eq!(answers[0].event_id, "event-1");
    assert_eq!(answers[0].media.len(), 1);
    assert_eq!(media_object_count(&side.dir), 1);
    broca_test_support::wait_until(
        "the sleeping chat releases its lease after the save",
        || async {
            match side.registry.slot_state(&side.key) {
                None => Ok(()),
                Some(state) => Err(state.to_owned()),
            }
        },
    )
    .await;
    assert_eq!(
        side.executor.provider.inner.calls().len(),
        2,
        "only the later chat asked the model"
    );
    assert_eq!(side.executor.tools.0.load(Ordering::SeqCst), 2);
    assert!(side.registry.stop_and_seal().await);
    assert!(source.registry.stop_and_seal().await);
}
