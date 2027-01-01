use super::*;
use broca_protocol::content::ResultCut;
use broca_session_store::fold::operations::Resolution;
use broca_session_store::record::{
    CallOutcome, CancelPoint, CancelRequest, HarnessFrozen, HarnessHeldResult, HarnessThawed,
    HookedHeldResult,
};

#[path = "saved_held_results/media.rs"]
mod media;

const SAVED: &str = "saved result for c2";

tokio::task_local! {
    /// Records the session's actor appends just before the resumed run's first own batch.
    static MEANWHILE: Vec<Record>;
}

pub(super) fn meanwhile() -> Arc<Mutex<Vec<Record>>> {
    Arc::new(Mutex::new(
        MEANWHILE.try_with(Clone::clone).unwrap_or_default(),
    ))
}

pub(super) fn froze_meanwhile() -> bool {
    MEANWHILE.try_with(|_| ()).is_ok()
}

fn freeze_record() -> Record {
    Record::HarnessFrozen(HarnessFrozen {
        move_id: "move".into(),
        request_key: "freeze".into(),
    })
}

/// A batch of two held calls. The second one, whose result the tests save, waits for a person.
async fn parked_batch() -> (Scenario, Source) {
    parked_on(json!({"job": 2, "approve": true})).await
}

async fn parked_on(second: serde_json::Value) -> (Scenario, Source) {
    let tools = vec![tool("hold", ExecutionMode::Parallel)];
    let scenario = Scenario {
        input: vec![user("hold both")],
        manifest: Some(hooked_manifest_with(&tools, &["hold"])),
        tools,
        stop_when: Vec::new(),
        steps: vec![
            answer(
                "a1",
                vec![
                    call("c1", "hold", json!({"job": 1})),
                    call("c2", "hold", second),
                ],
                FinishReason::ToolCalls,
            ),
            text_step("a2", "done"),
        ],
    };
    let source = new_source(&scenario, None, scenario.steps[..1].to_vec()).await;
    assert_eq!(
        resolution_of(&source.records),
        Resolution::ProviderHeld(vec![ToolCallId("c1".into()), ToolCallId("c2".into())]),
    );
    (scenario, source)
}

fn uncaptured_media() -> broca_protocol::MediaRef {
    broca_protocol::MediaRef {
        kind: broca_protocol::MediaKind::Image,
        mime: "image/png".into(),
        byte_size: 10,
        sha256: "ab".repeat(32),
        width: Some(1),
        height: Some(1),
    }
}

fn saved_payload() -> ToolResult {
    ToolResult {
        tool_call_id: ToolCallId("c2".into()),
        output: ToolOutput::Parts {
            parts: vec![
                ToolOutputPart::Text { text: SAVED.into() },
                // A reference alone is not evidence this call produced the bytes.
                ToolOutputPart::Media {
                    media: uncaptured_media(),
                },
            ],
        },
        is_error: false,
        cut: Some(ResultCut::new(1, 4)),
        provider_error_code: None,
        refused: false,
    }
}

async fn reopen(start: &Start) -> Session<&MemoryBackend> {
    Session::load(
        start.snapshot.as_ref().expect("a durable cut"),
        SessionAddr("0123456789abcdef".into()),
        &SessionTriple {
            project_root: "/project".into(),
            harness: "differential".into(),
            session: "s1".into(),
        },
        &DeploymentKey::new(1, &[7; 32]),
    )
    .await
    .expect("the committed log reopens")
}

fn thaw_record() -> Record {
    Record::HarnessThawed(HarnessThawed {
        move_id: "move".into(),
        request_key: "thaw".into(),
    })
}

async fn seed(source: &Source, thawed: bool) -> Start {
    seed_with(source, thawed, 1, saved_payload(), None).await
}

/// The chat after `result` was saved for its held call at `position` while it was frozen.
async fn seed_with(
    source: &Source,
    thawed: bool,
    position: usize,
    result: ToolResult,
    hooked: Option<HookedHeldResult>,
) -> Start {
    let mut start = source.cut(source.records.len());
    let mut session = reopen(&start).await;
    let mut records = vec![
        freeze_record(),
        saved_record(&session, position, result, hooked),
    ];
    if thawed {
        records.push(thaw_record());
    }
    session.append(&records, true).await.unwrap();
    drop(session);
    start.records.extend(records);
    start
}

fn saved_record(
    session: &Session<&MemoryBackend>,
    position: usize,
    result: ToolResult,
    hooked: Option<HookedHeldResult>,
) -> Record {
    let run = session.operations.run.as_ref().unwrap();
    let held = run
        .open_batch
        .as_ref()
        .unwrap()
        .held_reply(position)
        .unwrap();
    Record::HarnessHeldResult(Arc::new(HarnessHeldResult {
        run_id: run.run_id.clone(),
        batch_id: held.batch_id.clone(),
        tool_call_id: held.tool_call_id.clone(),
        module: held.module.clone(),
        call_key: held.call_key.clone(),
        event_id: "late-event".into(),
        result,
        hooked,
        media: Vec::new(),
    }))
}

fn result_of<'a>(records: &'a [Record], id: &str) -> &'a ToolResult {
    let mut replies = records.iter().filter_map(|record| match record {
        Record::ToolReply(reply) if reply.result.tool_call_id.0 == id => Some(&reply.result),
        _ => None,
    });
    let result = replies.next().expect("one ordinary reply");
    assert!(replies.next().is_none());
    assert_eq!(
        records
            .iter()
            .filter(|record| matches!(record, Record::ToolOutcome(outcome) if outcome.tool_call_id.0 == id))
            .count(),
        1,
        "one ordinary outcome for {id}",
    );
    result
}

fn assert_no_dispatch(log: &[String]) {
    assert!(
        !log.iter().any(|entry| entry.starts_with("dispatch")),
        "a held call was sent again: {log:?}"
    );
}

#[tokio::test]
async fn thawed_saved_held_result_settles_without_waiting_and_reopens_once() {
    let (scenario, source) = parked_batch().await;
    let plane = scenario.plane();
    let start = seed(&source, true).await;
    let partial = Box::pin(new_source_with_plane(
        &scenario,
        Some(start),
        vec![],
        &plane,
    ))
    .await;
    assert_eq!(
        resolution_of(&partial.records),
        Resolution::ProviderHeld(vec![ToolCallId("c1".into())]),
    );
    let log = plane.log();
    assert_no_dispatch(&log);
    assert!(log.iter().any(|entry| entry == "held_wait c1"), "{log:?}");
    assert!(!log.iter().any(|entry| entry == "held_wait c2"), "{log:?}");
    assert_eq!(
        log.iter()
            .filter(|entry| *entry == "terminal_synced c2")
            .count(),
        1
    );
    assert_eq!(
        outcome_of(&partial.records, "c2"),
        Some(CallOutcome::Completed)
    );
    let saved = result_of(&partial.records, "c2");
    assert_eq!(saved.cut, saved_payload().cut);
    let rendered = saved.output.model_text();
    assert_eq!(rendered.matches(SAVED).count(), 1);
    assert_eq!(rendered.matches("[checked by the harness hook]").count(), 1);
    let provenance = broca_protocol::content::media_not_shown_marker(
        &uncaptured_media(),
        broca_protocol::MediaMarkerReason::Provenance,
    );
    assert!(rendered.contains(&provenance), "{rendered}");

    // Crash just after the ordinary outcome, before the next pause record.
    let barrier = partial
        .batch_ends
        .iter()
        .copied()
        .find(|&end| outcome_of(&partial.records[..end], "c2").is_some())
        .expect("the saved call settled in its own append");
    let cut = partial.cut(barrier);
    let reopened = reopen(&cut).await;
    let batch = reopened
        .operations
        .run
        .as_ref()
        .unwrap()
        .open_batch
        .as_ref()
        .unwrap();
    assert!(batch.saved_held_result(1).is_none());
    drop(reopened);

    let plane = scenario.plane();
    plane.held.deposit(&ToolCallId("c1".into()));
    let resumed = Box::pin(new_source_with_plane(
        &scenario,
        Some(cut),
        scenario.steps[1..].to_vec(),
        &plane,
    ))
    .await;
    assert_eq!(run_end_of(&resumed).reason, RunFinishReason::Completed);
    assert_eq!(result_of(&resumed.records, "c2"), saved);
    let log = plane.log();
    assert_no_dispatch(&log);
    assert!(!log
        .iter()
        .any(|entry| matches!(entry.as_str(), "held_wait c2" | "terminal_synced c2")));
    let [request] = resumed.outcome.requests.as_slice() else {
        panic!("expected one request after the batch closed");
    };
    let prompt = serde_json::to_string(&request.prompt).unwrap();
    assert!(prompt.find("late result for c1").unwrap() < prompt.find(SAVED).unwrap());

    // Ordinary held waits still take their own provider deposits and produce the same results.
    let control = scenario.plane();
    control.held.deposit(&ToolCallId("c1".into()));
    control.held.deposits.lock().unwrap().push(saved_payload());
    let ordinary = Box::pin(new_source_with_plane(
        &scenario,
        Some(source.cut(source.records.len())),
        scenario.steps[1..].to_vec(),
        &control,
    ))
    .await;
    assert_eq!(run_end_of(&ordinary).reason, RunFinishReason::Completed);
    let log = control.log();
    for id in ["c1", "c2"] {
        assert!(log
            .iter()
            .any(|entry| entry.strip_prefix("held_wait ") == Some(id)));
        assert_eq!(
            result_of(&ordinary.records, id),
            result_of(&resumed.records, id)
        );
    }
    assert_no_dispatch(&log);
}

#[tokio::test]
async fn cancellation_closes_a_saved_held_result_without_delivering_it() {
    let (scenario, source) = parked_batch().await;
    let start = seed(&source, true).await;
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
    assert!(
        !log.iter().any(|entry| entry.starts_with("held_wait")),
        "{log:?}"
    );
    assert_eq!(
        log.iter()
            .filter(|entry| *entry == "terminal_synced c2")
            .count(),
        1
    );

    let cut = closed.cut(closed.records.len());
    let reopened = new_source(&scenario, Some(cut), vec![]).await;
    assert_eq!(run_end_of(&reopened).reason, RunFinishReason::Cancelled);
    assert!(reopened.outcome.requests.is_empty());
    assert!(reopened.outcome.calls.is_empty());
    assert_eq!(
        outcome_of(&reopened.records, "c2"),
        Some(CallOutcome::Interrupted)
    );
    let result = result_of(&reopened.records, "c2");
    assert!(result.is_error);
    assert!(!result.output.model_text().contains(SAVED));
}

#[tokio::test]
async fn frozen_saved_held_result_cancels_and_cannot_revive_after_thaw() {
    let (scenario, source) = parked_batch().await;
    for recorded in [
        None,
        Some(CancelPoint::Now),
        Some(CancelPoint::StepBoundary),
    ] {
        let mut start = seed(&source, false).await;
        let cancel = CancellationToken::new();
        if let Some(at) = recorded {
            // Reopen with a fresh token: the cancel is known only from the committed log.
            let mut session = reopen(&start).await;
            let run = session.operations.run.as_ref().unwrap();
            let request = Record::CancelRequest(CancelRequest {
                run_id: run.run_id.clone(),
                at,
                reason: None,
            });
            session
                .append(std::slice::from_ref(&request), true)
                .await
                .unwrap();
            drop(session);
            start.records.push(request);
        } else {
            cancel.cancel();
        }
        let before = start.records.len();
        let plane = scenario.plane();
        // Frozen close-out must not take a provider slot's answer either.
        plane.held.deposit(&ToolCallId("c2".into()));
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
        assert!(!closed.records[before..]
            .iter()
            .any(|record| matches!(record, Record::Resumed(_) | Record::StepStart(_))));
        let log = plane.log();
        assert!(
            log.iter().all(
                |entry| entry.starts_with("terminal_synced ") || entry.starts_with("withdraw ")
            ),
            "{recorded:?}: {log:?}"
        );
        assert_eq!(
            log.iter()
                .filter(|entry| *entry == "terminal_synced c2")
                .count(),
            1
        );

        let mut cut = closed.cut(closed.records.len());
        let mut session = reopen(&cut).await;
        assert!(session.operations.harness_freeze.is_some());
        assert!(session
            .operations
            .run
            .as_ref()
            .unwrap()
            .open_batch
            .is_none());
        let thaw = thaw_record();
        session
            .append(std::slice::from_ref(&thaw), true)
            .await
            .unwrap();
        drop(session);
        cut.records.push(thaw);
        let end = cut.records.len();
        let reopened = new_source(&scenario, Some(cut), vec![]).await;
        assert_eq!(
            reopened.records.len(),
            end,
            "thaw revived the cancelled run"
        );
        assert_eq!(run_end_of(&reopened).reason, RunFinishReason::Cancelled);
        assert!(reopened.outcome.requests.is_empty());
        assert!(reopened.outcome.calls.is_empty());
        for id in ["c1", "c2"] {
            assert_eq!(
                outcome_of(&reopened.records, id),
                Some(CallOutcome::Interrupted)
            );
            let result = result_of(&reopened.records, id);
            assert!(result.is_error);
            assert!(!result.output.model_text().contains(SAVED));
            assert!(!result.output.model_text().contains("late result for"));
        }
    }
}

#[tokio::test]
async fn frozen_saved_held_result_refuses_resume_before_touching_the_batch() {
    let (scenario, source) = parked_batch().await;
    let start = seed(&source, false).await;
    let plane = scenario.plane();
    EXPECT_UNSUPPORTED
        .scope(
            true,
            Box::pin(new_source_with_plane(
                &scenario,
                Some(start),
                vec![],
                &plane,
            )),
        )
        .await;
    assert!(
        plane.log().is_empty(),
        "the frozen run touched its tools: {:?}",
        plane.log()
    );
}

/// A second freeze can arrive when a thawed run has just begun to resume. A session's owner lets
/// such a run finish (`Writer::started_unfrozen`). A run whose writer has no owner to say so stops
/// before it takes the saved answer, which stays saved and is taken once after the next thaw.
#[tokio::test]
async fn a_freeze_during_the_resume_leaves_the_saved_answer_for_the_next_thaw() {
    let (scenario, source) = parked_batch().await;
    let start = seed(&source, true).await;
    let mut held = start.records.clone();
    let plane = scenario.plane();
    let stopped = MEANWHILE
        .scope(
            vec![freeze_record()],
            EXPECT_UNSUPPORTED.scope(
                true,
                Box::pin(new_source_with_plane(
                    &scenario,
                    Some(start),
                    vec![],
                    &plane,
                )),
            ),
        )
        .await;
    let written = &stopped.records;
    assert!(
        written
            .iter()
            .any(|record| matches!(record, Record::HarnessFrozen(_))),
        "{written:?}"
    );
    assert!(
        written.iter().all(|record| !matches!(
            record,
            Record::ToolReply(_) | Record::ToolOutcome(_) | Record::StepStart(_)
        )),
        "{written:?}"
    );
    let log = plane.log();
    assert_no_dispatch(&log);
    assert!(
        !log.iter().any(|entry| entry.starts_with("held_wait")),
        "{log:?}"
    );

    held.extend(stopped.records);
    held.push(thaw_record());
    let cut = Start {
        records: held,
        parts: stopped.parts,
        converted: false,
        snapshot: stopped.snapshots.last().map(MemoryBackend::snapshot),
    };
    let mut session = reopen(&cut).await;
    let run = session.operations.run.as_ref().unwrap();
    let batch = run.open_batch.as_ref().unwrap();
    assert!(batch.saved_held_result(1).is_some());
    session.append(&[thaw_record()], true).await.unwrap();
    drop(session);
    let plane = scenario.plane();
    let settled = Box::pin(new_source_with_plane(&scenario, Some(cut), vec![], &plane)).await;
    assert_no_dispatch(&plane.log());
    assert_eq!(
        outcome_of(&settled.records, "c2"),
        Some(CallOutcome::Completed)
    );
    result_of(&settled.records, "c2");
}

/// A saved result can outlast the call that kept its run: a person's call of the same batch has its
/// outcome by then. A freeze doesn't keep the run any more, so it takes the saved result.
#[tokio::test]
async fn a_frozen_run_that_needs_no_person_takes_its_saved_result() {
    let (scenario, source) = parked_on(json!({"job": 2})).await;
    let start = seed(&source, false).await;
    let plane = scenario.plane();
    let settled = Box::pin(new_source_with_plane(
        &scenario,
        Some(start),
        vec![],
        &plane,
    ))
    .await;
    assert_eq!(
        resolution_of(&settled.records),
        Resolution::ProviderHeld(vec![ToolCallId("c1".into())]),
    );
    assert_no_dispatch(&plane.log());
    assert_eq!(
        outcome_of(&settled.records, "c2"),
        Some(CallOutcome::Completed)
    );
}

/// A result taken before the run pauses for a sign-in is checked like one taken while the run waits
/// for it: words stand for a picture that this call never captured.
#[tokio::test]
async fn a_result_taken_at_a_sign_in_pause_names_no_uncaptured_picture() {
    let (scenario, source) = parked_batch().await;
    let plane = scenario.plane();
    plane.held.deposits.lock().unwrap().push(saved_payload());
    let start = source.cut(source.records.len());
    let paused = SIGNED_OUT_ON_RESUME
        .scope(
            (),
            Box::pin(new_source_with_plane(
                &scenario,
                Some(start),
                vec![],
                &plane,
            )),
        )
        .await;
    assert!(matches!(
        paused.records.last(),
        Some(Record::Pause(pause)) if pause.reason == PauseReason::AuthRequired
    ));
    let ToolOutput::Parts { parts } = &result_of(&paused.records, "c2").output else {
        panic!("the result keeps its parts");
    };
    let words = broca_protocol::content::media_not_shown_marker(
        &uncaptured_media(),
        broca_protocol::MediaMarkerReason::Provenance,
    );
    assert!(parts.contains(&ToolOutputPart::Text { text: words.into() }));
    assert!(!parts
        .iter()
        .any(|part| matches!(part, ToolOutputPart::Media { .. })));
}

/// A run waits for a sign-in while a provider still holds its calls. It is cancelled once another
/// account is signed in, and its model list is gone by then. It ends as a cancelled run with held
/// calls does: an answer that a provider already gave is kept, the other call is closed and
/// withdrawn, and nobody asks about the list.
#[tokio::test]
async fn a_cancel_at_a_sign_in_pause_closes_the_held_calls_whatever_became_of_the_list() {
    let (scenario, source) = parked_batch().await;
    let start = source.cut(source.records.len());
    let paused = SIGNED_OUT_ON_RESUME
        .scope((), Box::pin(new_source(&scenario, Some(start), vec![])))
        .await;
    assert!(matches!(
        paused.records.last(),
        Some(Record::Pause(pause)) if pause.reason == PauseReason::AuthRequired
    ));

    // The session's actor records the cancel before it resumes the run to end it.
    let mut start = paused.cut(paused.records.len());
    let mut session = reopen(&start).await;
    let request = Record::CancelRequest(CancelRequest {
        run_id: session.operations.run.as_ref().unwrap().run_id.clone(),
        at: CancelPoint::Now,
        reason: None,
    });
    session
        .append(std::slice::from_ref(&request), true)
        .await
        .unwrap();
    assert_eq!(
        session.operations.run.as_ref().unwrap().resolution(),
        Resolution::Paused(PauseReason::AuthRequired)
    );
    drop(session);
    start.records.push(request);
    let before = start.records.len();
    let cancel = CancellationToken::new();
    cancel.cancel();
    let plane = scenario.plane();
    plane.held.deposits.lock().unwrap().push(saved_payload());
    let signed_in = AccountScript {
        selection: routed("another"),
        wait: Default::default(),
        wait_for_reset: false,
    };
    let resumed = new_source_with_plane(&scenario, Some(start), vec![], &plane);
    let resumed = READY.scope(Some(ReadyScript::ListGone), Box::pin(resumed));
    let resumed = ACCOUNT.scope(Some(signed_in), resumed);
    let closed = TEST_CANCEL.scope(cancel, resumed).await;

    let end = run_end_of(&closed);
    assert_eq!(end.reason, RunFinishReason::Cancelled);
    assert!(end.error.is_none(), "{end:?}");
    // It ends where it stands: it takes no account and goes on with nothing.
    assert!(!closed.records[before..]
        .iter()
        .any(|record| matches!(record, Record::AuthRefrozen(_) | Record::Resumed(_))));
    assert_eq!(
        outcome_of(&closed.records, "c1"),
        Some(CallOutcome::Interrupted)
    );
    assert_eq!(
        outcome_of(&closed.records, "c2"),
        Some(CallOutcome::Completed)
    );
    assert!(closed.outcome.requests.is_empty());
    let log = plane.log();
    assert_no_dispatch(&log);
    assert!(
        log.iter().any(|entry| entry.starts_with("withdraw ")),
        "{log:?}"
    );
}

/// A saved result says where its call ran only when the call's provider wrote it. One that the
/// runner wrote, for a call that never ran, says so in its record.
#[tokio::test]
async fn a_saved_result_of_the_runner_does_not_say_where_the_call_ran() {
    let mut scenario = tool_routes_holds::routed_hold_and_duplicate("hold");
    let step = vec![call("h", "hold", json!({"job": 1, "machine": "laptop"}))];
    scenario.steps[0] = answer("a1", step, FinishReason::ToolCalls);
    let source = new_source(&scenario, None, scenario.steps[..1].to_vec()).await;
    let ran_on = cortexkit_role_llm_runner::tool_routes::ToolRoutes::ran_on_text("laptop");
    for (unanswered, says_where) in [(Some(true), false), (None, true)] {
        let saved = ToolResult {
            tool_call_id: ToolCallId("h".into()),
            output: ToolOutput::error("The tool never ran."),
            is_error: true,
            cut: None,
            provider_error_code: None,
            refused: unanswered.is_some(),
        };
        let hooked = HookedHeldResult {
            unanswered,
            ..Default::default()
        };
        let start = seed_with(&source, true, 0, saved, Some(hooked)).await;
        let resumed = new_source(&scenario, Some(start), scenario.steps[1..].to_vec()).await;
        assert_eq!(run_end_of(&resumed).reason, RunFinishReason::Completed);
        let told = result_of(&resumed.records, "h").output.model_text();
        assert!(told.contains("The tool never ran."), "{told}");
        assert_eq!(told.contains(&ran_on), says_where, "{told}");
    }
}
