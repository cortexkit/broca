use super::*;
use broca_records::record::{HookOp, Hooks, QueuedAdmissionFailure};
use broca_session_store::session::NewInputMedia;

fn with_receipt(mut action: Action, receipt: Value) -> Action {
    let Action::Ordered { records, .. } = &mut action else {
        panic!("expected a queued ordered send");
    };
    let Some(Record::QueuedSend(send)) = records.last_mut() else {
        panic!("expected a queued send record");
    };
    send.receipt = Some(receipt.into());
    action
}

fn saved_edit(input: &[Message]) -> Value {
    json!({"hooks": Hooks {
        original: None,
        final_value: Some(json!(input)),
        ops: vec![HookOp {
            module: "noter".into(),
            hook: "pre_user".into(),
            phase: None,
            op: "replace".into(),
            block: Some(0),
            note: None,
        }],
        unavailable: None,
        changed_by: Vec::new(),
    }})
}

#[tokio::test]
async fn ordered_hook_edits_reach_tool_results_and_turn_systems_even_after_reopen() {
    let scenario = calling("read", 0);
    let actions = vec![
        (
            1,
            with_receipt(
                ordered("ride", &["tool_result"], "original ride", None),
                saved_edit(&[user("edited ride")]),
            ),
        ),
        (
            1,
            with_receipt(
                system_note("system").1,
                saved_edit(&[user("edited system")]),
            ),
        ),
    ];
    TURN_SYSTEM
        .scope(Some(anthropic_route(true)), async {
            let live = Box::pin(new_with_actions(&scenario, actions, None, false))
                .await
                .source;
            let queued = live
                .records
                .iter()
                .rposition(|record| matches!(record, Record::QueuedSend(_)))
                .expect("the last send was queued")
                + 1;
            let cut = live.cut(queued);
            assert!(cut.snapshot.is_some(), "reopen the stored queue");
            let reopened = new_source(&scenario, Some(cut), scenario.steps.clone()).await;
            for (label, run) in [("live", live), ("reopened", reopened)] {
                let delivered: Vec<_> = run
                    .records
                    .iter()
                    .filter_map(|record| match record {
                        Record::Delivery(delivery) => {
                            Some((delivery.submission_id.as_str(), delivery.mode.as_str()))
                        }
                        _ => None,
                    })
                    .collect();
                assert!(delivered.contains(&("ride", "tool_result")), "{label}");
                assert!(delivered.contains(&("system", "turn_system")), "{label}");
                assert_eq!(delivered.len(), 2, "{label}");
                assert!(
                    run.records.iter().any(|record| matches!(record,
                        Record::ResultAppend(append) if append.text == "\n\nedited ride"
                    )),
                    "{label}"
                );
                let request = run.outcome.requests.last().expect("a model request");
                assert!(
                    request
                        .prompt
                        .iter()
                        .any(|message| message.turn_system && text_of(message) == "edited system"),
                    "{label}: {:?}",
                    request.prompt
                );
                let prompt = serde_json::to_string(&request.prompt).unwrap();
                assert!(prompt.contains("edited ride"), "{label}: {prompt}");
                assert!(!prompt.contains("original ride"), "{label}: {prompt}");
                assert!(!prompt.contains("nudge text"), "{label}: {prompt}");
            }
        })
        .await;
}

#[tokio::test]
async fn ordered_hook_refusal_only_ends_sends_with_unreadable_saved_edits() {
    let scenario = calling("read", 0);
    let bad_finals = [
        Value::Null,
        json!("private value"),
        json!([{"role":"private role"}]),
    ];
    let actions = bad_finals
        .into_iter()
        .enumerate()
        .map(|(index, final_value)| {
            (
                1,
                with_receipt(
                    ordered(
                        &format!("bad-{index}"),
                        &["steer", "idle_start"],
                        "private original",
                        None,
                    ),
                    json!({"hooks": {"ops": [], "final": final_value}}),
                ),
            )
        })
        .chain([
            (1, ordered("no-hook", &["steer"], "no hook input", None)),
            (
                1,
                with_receipt(
                    ordered("unchanged", &["steer"], "unchanged input", None),
                    json!({"hooks": {"ops": [], "unavailable": ["noter"]}}),
                ),
            ),
        ])
        .collect();
    let run = Box::pin(new_with_actions(&scenario, actions, None, false))
        .await
        .source;
    let refused: Vec<_> = run
        .records
        .iter()
        .filter_map(|record| match record {
            Record::Retraction(retraction) => {
                let failure: QueuedAdmissionFailure = serde_json::from_value(
                    retraction.failure.clone().expect("a refusal has a reason"),
                )
                .unwrap();
                assert_eq!(failure.run_id.0, "r1");
                assert_eq!(failure.error.class, broca_protocol::ErrorClass::Permanent);
                assert_eq!(
                    failure.error.message,
                    format!(
                        "queued send {} has invalid recorded input hooks",
                        retraction.submission_id
                    )
                );
                Some(retraction.submission_id.as_str())
            }
            _ => None,
        })
        .collect();
    assert_eq!(refused, ["bad-0", "bad-1", "bad-2"]);
    assert!(run.records.iter().any(|record| matches!(record,
        Record::RunEnd(end) if end.reason == RunFinishReason::Completed
    )));
    let request = &run.outcome.requests[1];
    let prompt = serde_json::to_string(&request.prompt).unwrap();
    assert!(prompt.contains("no hook input"), "{prompt}");
    assert!(prompt.contains("unchanged input"), "{prompt}");
    assert!(!prompt.contains("private"), "{prompt}");
}

#[tokio::test]
async fn ordered_hook_edit_keeps_queued_media_readable_after_reopen() {
    use broca_protocol::content::{MediaKind, MediaRef};
    use sha2::Digest as _;

    let scenario = calling("read", 0);
    let source = new_source(&scenario, None, scenario.steps.clone()).await;
    let step_start = source
        .records
        .iter()
        .position(|record| matches!(record, Record::StepStart(_)))
        .expect("the first step started");
    let mut cut = source.cut(step_start + 1);
    let backend = cut.snapshot.as_ref().expect("the step start was durable");
    let address = SessionAddr("0123456789abcdef".into());
    let triple = SessionTriple {
        project_root: "/project".into(),
        harness: "differential".into(),
        session: "s1".into(),
    };
    let key = DeploymentKey::new(1, &[7; 32]);
    let mut session = Session::load(backend, address.clone(), &triple, &key)
        .await
        .unwrap();
    let bytes = b"%PDF-1.0\n% attached document\n%%EOF";
    let media = ContentBlock::Media(MediaRef {
        kind: MediaKind::Document,
        mime: "application/pdf".into(),
        byte_size: bytes.len() as u64,
        sha256: format!("{:x}", sha2::Sha256::digest(bytes)),
        width: None,
        height: None,
    });
    let mut edited = user("edited caption");
    edited.content.push(media.clone());
    let Action::Ordered { mut records, .. } = with_receipt(
        ordered("media", &["steer", "idle_start"], "original caption", None),
        saved_edit(&[edited]),
    ) else {
        unreachable!();
    };
    let Record::QueuedSend(send) = &mut records[1] else {
        unreachable!();
    };
    send.input[0].content.push(media);
    let (_, queued) = session
        .append_input_media(
            &records,
            vec![NewInputMedia {
                record: 1,
                message: 0,
                block: 1,
                part: None,
                bytes: bytes.to_vec(),
            }],
            true,
        )
        .await
        .unwrap();
    cut.records.extend(queued);
    drop(session);

    let reopened = new_source(&scenario, Some(cut), scenario.steps.clone()).await;
    let delivered = reopened
        .records
        .iter()
        .find_map(|record| match record {
            Record::Input(input) if input.submission_id.as_deref() == Some("media") => Some(input),
            _ => None,
        })
        .expect("the queued input was delivered");
    assert_eq!(text_of(&delivered.message), "edited caption");
    let stored = Session::load(reopened.snapshots.last().unwrap(), address, &triple, &key)
        .await
        .unwrap();
    assert_eq!(stored.input_media(delivered, 1, None).await.unwrap(), bytes);
}
