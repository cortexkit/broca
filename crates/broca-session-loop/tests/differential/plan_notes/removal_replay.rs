use super::*;
use broca_protocol::session_change::ToolRemoval;
use broca_session_store::record::{CallOutcome, RefreshApplied};

#[path = "program_removal_cross_release.rs"]
mod cross_release;

pub(super) const READ_MOVED: &str = "Tool \"read\" is now available only inside code programs. \
                         Call it as tools.read from codemode, not directly.";
const READER_MOVED: &str = "Tool \"reader\" is now available only inside code programs. \
                           Call it as tools.reader from codemode, not directly.";
pub(super) const READ_PLAIN: &str = "Tool \"read\" is no longer available. Do not call it.";
const GREP_PLAIN: &str = "Tool \"grep\" is no longer available. Do not call it.";

fn note(kind: PlanNoteKind, text: &str) -> PlanNote {
    PlanNote {
        kind,
        text: text.into(),
        form: "turn_system".into(),
        tool: None,
        tool_dispatch: None,
    }
}

fn pending(generation: u64, refused: &[&str], moved: &[&str], notes: Vec<PlanNote>) -> Record {
    Record::PlanNotes(PlanNotes {
        generation,
        anchor: 1,
        notes,
        refused_tools: refused.iter().map(|name| (*name).into()).collect(),
        moved_tools: moved.iter().map(|name| (*name).into()).collect(),
        model_key: "p:m".into(),
        blocks: None,
    })
}

async fn append_recorded(cut: &mut Start, records: Vec<Record>) {
    let mut session = Session::load(
        cut.snapshot.as_ref().expect("the cut has a log"),
        SessionAddr("0123456789abcdef".into()),
        &SessionTriple {
            project_root: "/project".into(),
            harness: "differential".into(),
            session: "s1".into(),
        },
        &DeploymentKey::new(1, &[7; 32]),
    )
    .await
    .unwrap();
    session.append(&records, true).await.unwrap();
    cut.records.extend(records);
}

fn before_first_request(source: &Source, id: &str) -> Start {
    let at = source
        .records
        .iter()
        .position(|record| matches!(record, Record::StepStart(step) if step.run_id == id));
    source.cut(at.expect("the seeded run starts a step"))
}

fn scenario(names: &[&str]) -> Scenario {
    let mut scenario = reader_scenario(vec![text_step("seed", "ready")]);
    scenario.tools = names
        .iter()
        .map(|name| tool(name, ExecutionMode::Sequential))
        .collect();
    scenario.manifest = Some(planned_manifest(&scenario.tools));
    scenario
}

fn batch(names: &[&str]) -> Vec<Vec<NormalizedEvent>> {
    vec![
        answer(
            "calls",
            names
                .iter()
                .map(|name| call(name, name, json!({})))
                .collect(),
            FinishReason::ToolCalls,
        ),
        text_step("done", "done"),
    ]
}

pub(super) fn assert_removal(source: &Source, id: &str, expected: &str) {
    assert!(source.records.iter().any(|record| matches!(record,
        Record::ToolReply(reply) if reply.result.tool_call_id.0 == id && reply.result.is_error
            && matches!(&reply.result.output, ToolOutput::Error { message, .. } if message == expected)
    )), "{id} did not receive {expected:?}; replies: {:?}", source.records.iter().filter(|record| matches!(record, Record::ToolReply(_))).collect::<Vec<_>>());
    assert!(
        source.records.iter().any(|record| matches!(record,
            Record::ToolOutcome(outcome) if outcome.tool_call_id.0 == id && outcome.reason.is_none()
                && outcome.outcome == CallOutcome::Completed && outcome.is_error
        )),
        "{id} must use the synthetic result branch without a reason code"
    );
}

pub(super) fn assert_direct_calls(source: &Source, plane: &Spy, ids: &[&str]) {
    let log = plane.log();
    let dispatched: Vec<_> = log
        .iter()
        .filter_map(|entry| {
            let (action, rest) = entry.split_once(' ')?;
            matches!(action, "dispatch" | "dispatch_keyed" | "dispatch_guarded")
                .then(|| rest.split_whitespace().next().unwrap())
        })
        .collect();
    assert_eq!(dispatched, ids, "{log:?}");
    for id in ids {
        assert!(source.records.iter().any(|record| matches!(record,
            Record::ToolReply(reply) if reply.result.tool_call_id.0 == *id && !reply.result.is_error
        )), "the control call {id} must succeed");
    }
}

#[tokio::test]
async fn pending_recorded_refusals_override_only_the_named_tool_after_restart() {
    for rendered in [false, true] {
        let scenario = scenario(&["read", "reader", "find"]);
        let seed = new_source(&scenario, None, scenario.steps.clone()).await;
        let mut cut = before_first_request(&seed, "r1");
        let changed = rendered.then(|| note(PlanNoteKind::ToolRemoval, READ_PLAIN));
        append_recorded(
            &mut cut,
            vec![
                pending(
                    1,
                    &["read", "reader"],
                    &["read", "reader"],
                    vec![note(PlanNoteKind::ToolRemoval, READ_MOVED)],
                ),
                pending(2, &["read"], &[], changed.into_iter().collect()),
                pending(3, &[], &[], vec![note(PlanNoteKind::System, READER_MOVED)]),
            ],
        )
        .await;
        let plane = Spy::new(StubToolPlane::new().with_canned_text("find", "found"));
        let resumed = Box::pin(new_source_with_plane(
            &scenario,
            Some(cut),
            batch(&["read", "reader", "find"]),
            &plane,
        ))
        .await;
        assert_removal(&resumed, "read", READ_PLAIN);
        assert_removal(&resumed, "reader", READER_MOVED);
        assert_direct_calls(&resumed, &plane, &["find"]);
        let prompt = &resumed.outcome.requests[0].prompt;
        assert!(prompt.iter().any(|message| text_of(message) == READ_MOVED));
        assert_eq!(
            prompt.iter().any(|message| text_of(message) == READ_PLAIN),
            rendered
        );
    }
}

#[tokio::test]
async fn run_start_replays_recorded_full_apply_on_first_request_and_resets_on_next_run() {
    let before = scenario(&["read", "reader", "grep"]);
    let first = new_source(&before, None, before.steps.clone()).await;
    let mut pending_start = conservative::refresh(first, 1);
    pending_start
        .records
        .push(pending(1, &["read", "reader"], &["read", "reader"], vec![]));

    let after = scenario(&["reader", "codemode"]);
    let seeded = FRESH_RUN
        .scope(
            "applied",
            Box::pin(new_source(&after, Some(pending_start), after.steps.clone())),
        )
        .await;
    let mut cut = before_first_request(&seeded, "applied");
    append_recorded(
        &mut cut,
        vec![Record::RefreshApplied(RefreshApplied {
            generation: 1,
            applied_by: "fold".into(),
            manifest_digest: "applied".into(),
            composition_digest: None,
            absent_items: vec![],
            reason: None,
            at_step: None,
            removals: vec![
                ToolRemoval {
                    name: "read".into(),
                    provider: Some("provider".into()),
                    preset: None,
                    moved: true,
                },
                ToolRemoval {
                    name: "grep".into(),
                    provider: None,
                    preset: None,
                    moved: false,
                },
            ],
        })],
    )
    .await;
    let plane = Spy::new(StubToolPlane::new().with_canned_text("reader", "read"));
    let applied = Box::pin(new_source_with_plane(
        &after,
        Some(cut),
        batch(&["read", "grep", "reader", "unknown"]),
        &plane,
    ))
    .await;
    assert_removal(&applied, "read", READ_MOVED);
    assert_removal(&applied, "grep", GREP_PLAIN);
    assert_direct_calls(&applied, &plane, &["reader"]);
    assert_unknown(&applied, "unknown");

    let plane = after.plane();
    let next = FRESH_RUN
        .scope(
            "next",
            Box::pin(new_source_with_plane(
                &after,
                Some(applied.cut(applied.records.len())),
                batch(&["read"]),
                &plane,
            )),
        )
        .await;
    assert_unknown(&next, "read");
    assert_direct_calls(&next, &plane, &[]);
}

fn assert_unknown(source: &Source, id: &str) {
    let expected = format!("tool '{id}' is not in this run's capability manifest");
    assert!(source.records.iter().any(|record| matches!(record,
        Record::ToolReply(reply) if reply.result.tool_call_id.0 == id && reply.result.is_error
            && matches!(&reply.result.output, ToolOutput::Error { message, .. } if message == &expected)
    )), "{id} must use unknown-name validation");
}
