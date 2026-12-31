use super::super::super::{harness_freeze, intake::Intake};
use super::*;
use crate::store_import::{RecordExportCommand, StoreCommand, StoreOutcome};
use base64::{engine::general_purpose::STANDARD, Engine};
use broca_session_store::record::HarnessPackage;

#[tokio::test]
async fn ending_a_frozen_scope_with_a_saved_picture_bypasses_session_hold() {
    let source = Side::scripted(
        Cipher::None,
        Script::new(
            &[
                ("picture", Answer::Held),
                ("held", Answer::Held),
                ("unsent", Answer::ScopeGone),
            ],
            &["unsent"],
        ),
        vec![calls_step(&[
            ("picture", "read"),
            ("held", "read"),
            ("unsent", "read"),
        ])],
    )
    .await;
    *source.executor.tools.6.lock().unwrap() = vec!["picture"];
    let mut request = planned_request(json!([{"type": "step_count", "n": 9}]));
    request.principal = Some(owner());
    request.scope = crate::store_actor::differential::head_scope(owner());
    source.send_with_plan(request, false).await;
    source
        .script()
        .all_sent(&["picture", "held", "unsent"])
        .await;
    broca_test_support::wait_until("both holds are durable before the scope ends", || async {
        let status = source.status().await;
        match status["held_calls"].as_array().map_or(0, Vec::len) {
            2 => Ok(()),
            _ => Err(status.to_string()),
        }
    })
    .await;
    let side = source.restarted().await;
    let without_freeze = side.restarted().await;
    let without_sleep = side.restarted().await;
    source.script().let_answer("unsent");
    source.idle().await;
    let mut cut: Vec<_> = source
        .records()
        .await
        .into_iter()
        .filter(|record| match record {
            Record::ToolReply(reply) => reply.result.tool_call_id.0 == "unsent",
            Record::ToolOutcome(outcome) => outcome.tool_call_id.0 == "unsent",
            _ => false,
        })
        .collect();
    assert_eq!(cut.len(), 2);
    let mut scope_end = cut.clone();
    scope_end.push(synthetic_session_hold(true));
    harness_freeze::seed(&without_freeze, &scope_end).await;
    let mut frozen_end = cut.clone();
    frozen_end.push(harness_freeze::freeze());
    harness_freeze::seed(&without_sleep, &frozen_end).await;
    cut.extend([harness_freeze::freeze(), synthetic_session_hold(true)]);
    let mut session = harness_freeze::load_at_crash(&side).await;
    Writer::append(&mut session, &cut, true).await.unwrap();
    let run = session.operations.run.as_ref().unwrap();
    assert_eq!(run.paused, None);
    assert!(broca_session_loop::run::only_ends(run));
    assert!(broca_session_loop::freeze::keeps_run(&session.operations));
    let held = run.open_batch.as_ref().unwrap().held_reply(0).unwrap();
    assert_eq!(held.tool_call_id.0, "picture");
    let key = held.call_key.clone();
    session.close().await.unwrap();

    let picture_body = json!({"content": [{"data": STANDARD.encode(IMAGE)}]});
    let intake = Intake::for_key(&without_freeze, key.clone()).await;
    intake.feed.entries.lock().unwrap()[0].result = Some(picture_body.clone());
    intake.tick().await;
    assert_eq!(
        without_freeze.status().await["error"]["provider_code"],
        "scope_ended"
    );
    assert!(without_freeze
        .records()
        .await
        .iter()
        .all(|record| !matches!(record, Record::HarnessHeldResult(_))));
    assert!(without_freeze.executor.provider.inner.calls().is_empty());
    assert!(without_freeze.registry.stop_and_seal().await);

    let intake = Intake::for_key(&without_sleep, key.clone()).await;
    intake.feed.entries.lock().unwrap()[0].result = Some(picture_body.clone());
    let (_, logs) = broca_test_support::capture_logs(intake.tick()).await;
    assert_eq!(
        intake.acks(),
        0,
        "the file offer pins the cursor even though the next text was saved"
    );
    assert!(logs.iter().any(|log| log
        .message()
        .starts_with("a late result with files stays with its provider")));
    assert!(
        without_sleep
            .records()
            .await
            .iter()
            .any(|record| matches!(record,
        Record::HarnessHeldResult(saved) if saved.event_id == "event-2" && saved.media.is_empty()))
    );
    assert!(without_sleep.executor.provider.inner.calls().is_empty());
    assert!(without_sleep.registry.stop_and_seal().await);

    let intake = Intake::for_key(&side, key).await;
    intake.feed.entries.lock().unwrap()[0].result = Some(picture_body);
    intake.tick().await;
    assert_eq!(intake.acks(), 1);
    let saved = side
        .records()
        .await
        .into_iter()
        .find_map(|record| match record {
            Record::HarnessHeldResult(saved) => Some(saved),
            _ => None,
        })
        .unwrap();
    assert_eq!(saved.media.len(), 1);
    assert_eq!(
        saved.result.output,
        ToolOutput::Parts {
            parts: vec![ToolOutputPart::Media {
                media: broca_core::media_validation::validate_media(IMAGE, "image/png").unwrap(),
            }],
        }
    );
    side.registry.enable_restart_resumes();
    let actor = side.registry.actor_for(&side.key).await.unwrap();
    side.idle().await;
    let export = side
        .registry
        .route_store_command(
            &side.key,
            StoreCommand::RecordExport(Box::new(RecordExportCommand {
                move_id: "move-one".into(),
                package_id: "0123456789abcdef.picture".into(),
                receipt: HarnessPackage {
                    request_key: "export-one".into(),
                    reader: "reader".into(),
                    through_mid: "calls".into(),
                    after: 0,
                    bytes: 1,
                    sha256: "0a".repeat(32),
                    entries: 1,
                    media: 0,
                    media_bytes: 0,
                    created_at_ms: 1,
                    sealed: None,
                },
            })),
        )
        .await
        .unwrap();
    assert!(matches!(export, StoreOutcome::NotFrozen));
    assert_eq!(
        side.status().await["held_calls"].as_array().unwrap().len(),
        2
    );
    let parked = side.records().await;
    assert!(parked.iter().any(|record| matches!(
        record, Record::Pause(pause) if pause.reason == broca_protocol::PauseReason::ToolHeld
    )));
    assert!(parked
        .iter()
        .all(|record| !matches!(record, Record::RunEnd(_) | Record::HarnessExported(_))));

    harness_freeze::thaw_parked(&side, &actor).await;
    broca_test_support::wait_until("thaw ends the run that lost its scope", || async {
        let status = side.status().await;
        if status["error"]["provider_code"] == "scope_ended" {
            Ok(())
        } else {
            Err(status.to_string())
        }
    })
    .await;
    let records = side.records().await;
    let replies: Vec<_> = records
        .iter()
        .filter_map(|record| match record {
            Record::ToolReply(reply) if reply.result.tool_call_id.0 == "picture" => Some(reply),
            _ => None,
        })
        .collect();
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0].result.output, saved.result.output);
    assert_eq!(replies[0].media, saved.media);
    assert_eq!(
        records
            .iter()
            .filter(|record| matches!(record, Record::SessionHold(_)))
            .count(),
        1
    );
    assert_eq!(side.script().dispatched.lock().unwrap().len(), 3);
    assert!(side.executor.provider.inner.calls().is_empty());
    assert!(side.registry.stop_and_seal().await);
    assert!(source.registry.stop_and_seal().await);
}
