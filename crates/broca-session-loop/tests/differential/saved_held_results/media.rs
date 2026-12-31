use super::*;
use broca_core::media_validation::validate_media;
use broca_core::tool_media::{ArrivedFile, ArrivedFiles, MediaCapture};
use broca_core::{PostToolCall, UncutResult};
use broca_protocol::content::media_not_shown_marker;
use broca_protocol::{BatchId, MediaMarkerReason, MediaRef};
use broca_session_store::record::{SessionHold, ToolReply};
use cortexkit_role_llm_runner::tool_routes::ToolRoutes;

// A synthetic 1×1 blue PNG, distinct from the ordinary `photo` tool's fixtures.
const BLUE: &[u8] = &[
    0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
    0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x02, 0x00, 0x00, 0x00, 0x90, 0x77, 0x53,
    0xde, 0x00, 0x00, 0x00, 0x0c, 0x49, 0x44, 0x41, 0x54, 0x78, 0x9c, 0x63, 0x60, 0x60, 0xf8, 0x0f,
    0x00, 0x01, 0x03, 0x01, 0x00, 0x08, 0x89, 0xc2, 0xec, 0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4e,
    0x44, 0xae, 0x42, 0x60, 0x82,
];

fn hold(on: bool, rev: u64) -> Record {
    Record::SessionHold(SessionHold {
        on,
        rev,
        reason: None,
        at_ms: 20 + rev,
    })
}

/// Capture the arrived file the same way a late result does, then save an error with the
/// surviving parts. The other captured file is absent from the settled answer.
async fn save_picture(
    start: &mut Start,
    position: usize,
    bytes: &[u8],
) -> (Arc<HarnessHeldResult>, MediaRef) {
    let mut session = reopen(start).await;
    let run = session.operations.run.as_ref().unwrap();
    let batch = run.open_batch.as_ref().unwrap();
    let held = batch.held_reply(position).unwrap();
    let capture = Arc::new(PendingMedia::default());
    let ctx = BatchCtx {
        batch_id: BatchId(held.batch_id.clone()),
        run_id: RunId(run.run_id.clone()),
        bind: bind(),
        scope: None,
        media_capture: Some(capture.clone()),
    };
    let reference = validate_media(BLUE, "image/png").unwrap();
    let mut result = ToolResult {
        tool_call_id: held.tool_call_id.clone(),
        output: ToolOutput::Parts {
            parts: vec![
                ToolOutputPart::Text { text: SAVED.into() },
                ToolOutputPart::Media {
                    media: reference.clone(),
                },
            ],
        },
        is_error: true,
        cut: None,
        provider_error_code: Some("photo_error".into()),
        refused: false,
    };
    capture
        .capture(
            &ctx.batch_id,
            &held.tool_call_id,
            PIXEL.to_vec(),
            "image/png".into(),
        )
        .await
        .unwrap();
    let files = ArrivedFiles::of_versions(vec![vec![ArrivedFile {
        index: 1,
        bytes: bytes.to_vec(),
        metadata: reference.clone(),
    }]]);
    result = UncutResult::within_limits(result.clone())
        .with_files(result.into(), None, files)
        .capture_files(&ctx)
        .await
        .settle(
            None,
            None,
            PostToolCall {
                run_id: &run.run_id,
                step_id: 1,
                tool: "hold",
                call_key: &held.call_key,
            },
        )
        .await
        .result;
    let record = saved_record(
        &session,
        position,
        result,
        Some(HookedHeldResult::default()),
    );
    session.append(&[hold(true, 1)], true).await.unwrap();
    let (_, records) = capture
        .append_records(&mut session, &[record], true)
        .await
        .unwrap();
    let [Record::HarnessHeldResult(saved)] = records.as_slice() else {
        panic!("expected one saved answer");
    };
    assert!(capture
        .captured_for(&ctx.batch_id, &saved.tool_call_id)
        .is_empty());
    let saved = saved.clone();
    start.records.push(hold(true, 1));
    start.records.extend(records);
    (saved, reference)
}

async fn append_to(start: &mut Start, record: Record) {
    let mut session = reopen(start).await;
    session
        .append(std::slice::from_ref(&record), true)
        .await
        .unwrap();
    drop(session);
    start.records.push(record);
}

fn replies(records: &[(u64, Record)]) -> Vec<(u64, &ToolReply)> {
    records
        .iter()
        .filter_map(|(seq, record)| match record {
            Record::ToolReply(reply) => Some((*seq, reply)),
            _ => None,
        })
        .collect()
}

fn routed_picture_after_hold() -> Scenario {
    use broca_records::record::{FetchOutcome, FrozenProviderDeclarations, OpaqueJson};

    let mut tools: Vec<_> = ["hold", "read", "photo"]
        .into_iter()
        .map(|name| tool(name, ExecutionMode::Sequential))
        .collect();
    for tool in &mut tools {
        tool.module = Some("owner".into());
    }
    let mut manifest = planned_manifest(&tools);
    let frozen = Arc::make_mut(&mut manifest);
    frozen.route_providers.push("owner".into());
    frozen.plan = OpaqueJson::from_json_text(
        json!({"tool_items":[{
            "provider":"owner","routes":{"argument":"machine","description":"Paired computer",
            "values":[{"value":"laptop","provider":"provider"},
                      {"value":"desktop","provider":"other-provider"}]}
        }]})
        .to_string(),
    )
    .unwrap();
    frozen.fetches[0].provider = "owner".into();
    let FetchOutcome::Answered {
        declarations_frozen,
        ..
    } = &mut frozen.fetches[0].outcome
    else {
        panic!("expected the tool catalog");
    };
    *declarations_frozen = Some(Box::new(FrozenProviderDeclarations {
        routed_tools: Some(["hold".into(), "photo".into()].into()),
        ..Default::default()
    }));
    Scenario {
        input: vec![user("hold, then take a photo")],
        tools,
        manifest: Some(manifest),
        stop_when: Vec::new(),
        steps: vec![
            answer(
                "a1",
                vec![
                    call("h", "hold", json!({"job": 1, "machine": "laptop"})),
                    call("h", "hold", json!({"job": 2})),
                    call("s", "read", json!({"path": "a"})),
                ],
                FinishReason::ToolCalls,
            ),
            answer(
                "a2",
                vec![call("h", "photo", json!({"machine": "desktop"}))],
                FinishReason::ToolCalls,
            ),
            text_step("a3", "done"),
        ],
    }
}

#[tokio::test]
async fn replayed_held_picture_belongs_only_to_its_occurrence() {
    let scenario = routed_picture_after_hold();
    let parked = new_source(&scenario, None, scenario.steps[..1].to_vec()).await;
    assert_eq!(
        resolution_of(&parked.records),
        Resolution::ProviderHeld(vec![ToolCallId("h".into())])
    );
    let mut start = parked.cut(parked.records.len());
    let (saved, reference) = save_picture(&mut start, 0, BLUE).await;
    let [object] = saved.media.as_slice() else {
        panic!("expected the surviving picture to be stored");
    };
    assert_eq!(object.part, 1);
    let sleeping = reopen(&start).await;
    assert!(replies(&sleeping.open_log_records().await.unwrap()).is_empty());
    assert!(sleeping.window_media(&reference).await.is_err());
    drop(sleeping);
    append_to(&mut start, hold(false, 2)).await;

    let plane = scenario.plane();
    let resumed = Box::pin(new_source_with_plane(
        &scenario,
        Some(start),
        scenario.steps[1..].to_vec(),
        &plane,
    ))
    .await;
    assert_eq!(run_end_of(&resumed).reason, RunFinishReason::Completed);
    let log = plane.log();
    let synced = log
        .iter()
        .position(|entry| entry == "terminal_synced h")
        .unwrap();
    let successor = log
        .iter()
        .position(|entry| entry.starts_with("dispatch_guarded s "))
        .unwrap();
    assert!(synced < successor, "{log:?}");
    assert!(!log.iter().any(|entry| entry == "held_wait h"), "{log:?}");
    assert_eq!(
        log.iter()
            .filter(|entry| entry.starts_with("dispatch_guarded h "))
            .count(),
        1
    );

    let cut = resumed.cut(resumed.records.len());
    let session = reopen(&cut).await;
    let records = session.open_log_records().await.unwrap();
    let replies = replies(&records);
    let [(_, placed), (_, second), (_, third), (later_seq, later)] = replies.as_slice() else {
        panic!("expected a held answer, its duplicate, its successor and a later answer");
    };
    let (duplicate, sibling) = if second.result.tool_call_id == saved.tool_call_id {
        (second, third)
    } else {
        (third, second)
    };
    let laptop = ToolRoutes::ran_on_text("laptop");
    let desktop = ToolRoutes::ran_on_text("desktop");
    assert!(placed.result.is_error);
    assert_eq!(
        placed.result.provider_error_code,
        saved.result.provider_error_code
    );
    assert_eq!(placed.media, saved.media);
    assert_eq!(
        placed.result.output.model_text().matches(&laptop).count(),
        1
    );
    assert_eq!(session.window_media(&reference).await.unwrap(), BLUE);

    for reply in [duplicate, sibling] {
        assert!(reply.media.is_empty());
        assert!(!reply.result.output.model_text().contains(&laptop));
    }
    assert!(duplicate
        .result
        .output
        .model_text()
        .contains("duplicate tool_call_id"));
    assert_eq!(duplicate.result.tool_call_id, saved.tool_call_id);
    assert_eq!(sibling.result.tool_call_id.0, "s");

    assert_eq!(later.result.tool_call_id, saved.tool_call_id);
    assert_ne!(later.batch_id, placed.batch_id);
    let text = later.result.output.model_text();
    assert_eq!(text.matches(&desktop).count(), 1);
    assert!(!text.contains(&laptop));
    assert_eq!(
        later
            .media
            .iter()
            .map(|object| object.part)
            .collect::<Vec<_>>(),
        [1, 2]
    );
    assert!(later.media.iter().all(|object| object.seq == *later_seq));
    assert_eq!(
        session
            .window_media(&validate_media(PIXEL, "image/png").unwrap())
            .await
            .unwrap(),
        PIXEL
    );
    let [next, last] = resumed.outcome.requests.as_slice() else {
        panic!("expected two requests after Wake");
    };
    assert!(serde_json::to_string(&next.prompt)
        .unwrap()
        .contains(&laptop));
    assert!(serde_json::to_string(&last.prompt)
        .unwrap()
        .contains(&desktop));
}

#[tokio::test]
async fn stopping_a_held_picture_closes_without_publishing_it() {
    let (scenario, source) = parked_batch().await;
    let mut start = source.cut(source.records.len());
    let (saved, reference) = save_picture(&mut start, 1, BLUE).await;
    assert_eq!(saved.media.len(), 1);
    let cancel = CancellationToken::new();
    cancel.cancel();
    let plane = scenario.plane();
    let closed = TEST_CANCEL
        .scope(
            cancel,
            Box::pin(new_source_with_plane(
                &scenario,
                Some(start),
                vec![],
                &plane,
            )),
        )
        .await;
    assert_eq!(run_end_of(&closed).reason, RunFinishReason::Cancelled);
    assert!(closed.outcome.requests.is_empty());
    let log = plane.log();
    assert_no_dispatch(&log);
    let withdrawn: Vec<_> = log
        .iter()
        .filter_map(|entry| entry.strip_prefix("withdraw ")?.split_whitespace().next())
        .collect();
    assert_eq!(withdrawn, ["c1"]);
    let cut = closed.cut(closed.records.len());
    let session = reopen(&cut).await;
    let records = session.open_log_records().await.unwrap();
    let replies = replies(&records);
    assert_eq!(replies.len(), 2);
    for (_, reply) in replies {
        assert!(reply.media.is_empty());
        assert!(!reply.result.output.model_text().contains(SAVED));
    }
    assert!(session.window_media(&reference).await.is_err());
}

#[tokio::test]
async fn replay_keeps_a_settled_invalid_picture_marker() {
    let (scenario, source) = parked_batch().await;
    let mut start = source.cut(source.records.len());
    let (saved, reference) = save_picture(&mut start, 1, b"not an image").await;
    assert!(saved.hooked.is_some());
    assert!(saved.media.is_empty());
    assert_eq!(
        saved.result.output,
        ToolOutput::Parts {
            parts: vec![
                ToolOutputPart::Text { text: SAVED.into() },
                ToolOutputPart::Text {
                    text: media_not_shown_marker(&reference, MediaMarkerReason::Mime).into(),
                },
            ],
        }
    );
    append_to(&mut start, hold(false, 2)).await;
    let resumed = new_source(&scenario, Some(start), vec![]).await;
    assert_eq!(
        outcome_of(&resumed.records, "c2"),
        Some(CallOutcome::Completed)
    );
    // The scenario subscribes a hook that would alter the text of an uncut answer.
    assert_eq!(result_of(&resumed.records, "c2"), &saved.result);
}

#[tokio::test]
async fn replay_keeps_an_unhooked_unknown_held_outcome_unknown() {
    let (scenario, source) = parked_batch().await;
    let mut start = source.cut(source.records.len());
    let unknown = broca_core::tool_results::live_outcome_unknown_result(
        &ToolCallId("c2".into()),
        "the provider lost the answer",
    );
    let session = reopen(&start).await;
    let record = saved_record(&session, 1, unknown.clone(), None);
    drop(session);
    append_to(&mut start, hold(true, 1)).await;
    append_to(&mut start, record).await;
    append_to(&mut start, hold(false, 2)).await;
    let resumed = new_source(&scenario, Some(start), vec![]).await;
    assert_eq!(
        outcome_of(&resumed.records, "c2"),
        Some(CallOutcome::Unknown)
    );
    assert_eq!(result_of(&resumed.records, "c2"), &unknown);
    let reply = resumed
        .records
        .iter()
        .find_map(|record| match record {
            Record::ToolReply(reply) if reply.result.tool_call_id.0 == "c2" => Some(reply),
            _ => None,
        })
        .unwrap();
    assert!(reply.media.is_empty());
}
