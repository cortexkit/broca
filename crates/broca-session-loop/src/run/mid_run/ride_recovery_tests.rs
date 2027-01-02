use super::*;
use broca_session_store::record::{Attempt, RefreshApplied, Resumed, StepStart, ViewApplied};

fn applied_view(version: u64) -> Record {
    Record::ViewApplied(ViewApplied {
        step_id: 2,
        version,
        checksum: version.to_string(),
        head_kept: None,
    })
}

fn applied_refresh() -> Record {
    Record::RefreshApplied(RefreshApplied {
        generation: 1,
        applied_by: "fold".into(),
        manifest_digest: "next".into(),
        composition_digest: None,
        absent_items: Vec::new(),
        reason: None,
        at_step: Some(2),
        removals: Vec::new(),
    })
}

fn model_change(phase: broca_session_store::record::ModelChangePhase) -> Record {
    Record::ModelChange(Box::new(broca_session_store::record::ModelChange {
        run_id: "run".into(),
        generation: 1,
        phase,
        step_id: 2,
        attempt: 0,
        at_ms: 4,
        question: None,
        settings: None,
        causes: Vec::new(),
    }))
}

#[test]
fn mid_run_model_done_does_not_repeat_the_ride_after_a_crash_without_a_view() {
    use broca_session_store::record::ModelChangePhase::{Done, Sending};
    let records = [
        (1, model_change(Sending)),
        (2, applied_refresh()),
        (3, model_change(Done)),
        (4, restart_pause("run", 9)),
    ];
    assert!(staged_model::ride_already_taken(&records, "run", 2));
    assert_eq!(recovery_ride_in(&records, "run", 2), AfterApply::None);
}

#[test]
fn mid_run_model_recovery_done_preserves_the_ride_until_a_view_proves_it_happened() {
    use broca_session_store::record::ModelChangePhase::{Done, Sending};
    let sending = (1, model_change(Sending));
    let pause = (3, restart_pause("run", 9));
    let done = (4, model_change(Done));
    assert!(!staged_model::ride_already_taken(
        &[sending.clone(), pause.clone(), done.clone()],
        "run",
        2
    ));
    assert!(staged_model::ride_already_taken(
        &[sending, (2, applied_view(2)), pause, done],
        "run",
        2
    ));
}

fn attempt(sent_at_ms: Option<u64>) -> Record {
    use broca_session_store::codec::Digest;
    Record::Attempt(Box::new(Attempt {
        run_id: "run".into(),
        step_id: 2,
        attempt: 0,
        attempt_id: None,
        outcome: "complete".into(),
        http_status: None,
        request_body_len: 0,
        request_body_sha256: Digest([0; 32]),
        response_body_len: 0,
        response_body_sha256: Digest([0; 32]),
        ts_ms: 10,
        sent_at_ms,
        first_content_at_ms: None,
        last_content_at_ms: None,
        transport: None,
        served_account_ref: None,
        billing: None,
        telemetry: None,
        reached_cache: None,
        requested_cache_ttl_ms: None,
        tools_digest: None,
        system_digest: None,
        signed_floor: None,
        removed_reasoning: Vec::new(),
        stopped_usage: None,
        estimated: Vec::new(),
        stopped_after_start: None,
        prepaid_refusal: None,
    }))
}

#[test]
fn the_cut_after_a_surface_view_may_ride_over_limit_without_repeating_surface_change() {
    let records = [
        (1, applied_view(1)),
        (2, applied_refresh()),
        (3, applied_view(2)),
    ];
    assert_eq!(recovery_ride_in(&records, "run", 2), AfterApply::OverLimit);
}

#[test]
fn the_cut_after_an_over_limit_view_may_ask_once_more_until_a_request_is_sent() {
    // One view came from SurfaceChange and another from OverLimit. The ledger doesn't record
    // either cause; on recovery the final view can still be given one over-limit opportunity.
    let mut records = vec![
        (1, applied_view(1)),
        (2, applied_refresh()),
        (3, applied_view(2)),
        (4, applied_view(3)),
    ];
    records.push((5, attempt(None)));
    assert_eq!(recovery_ride_in(&records, "run", 2), AfterApply::OverLimit);
    records.push((6, attempt(Some(10))));
    assert_eq!(recovery_ride_in(&records, "run", 2), AfterApply::None);
}

fn step_start(step_id: u64) -> Record {
    Record::StepStart(StepStart {
        answer_check: None,
        run_id: "run".into(),
        step_id,
        mid: None,
        started_at_ms: None,
        account_ref: None,
        steers: Vec::new(),
    })
}

fn resumed() -> Record {
    Record::Resumed(Resumed {
        run_id: "run".into(),
        resumed_from_seq: 1,
        messages: 1,
        model_steps: 1,
        tool_results: 0,
        redone: Vec::new(),
        indeterminate: Vec::new(),
        terminal_batch: None,
    })
}

/// A step asks again for what a new step asks for only when the log shows, for every restart that
/// cut it, that it had sent nothing.
#[test]
fn only_a_step_whose_every_cut_came_before_a_request_is_unsent() {
    let pause = || restart_pause("run", 1);
    // Each case ends with the start the resumed run has just written.
    for (cut, unsent) in [
        (vec![step_start(2), pause(), resumed()], true),
        (
            vec![step_start(2), pause(), resumed(), step_start(2), pause()],
            true,
        ),
        // The pause came between two steps, or this is the step's only start.
        (vec![step_start(1), pause(), resumed()], false),
        (Vec::new(), false),
        // An attempt was recorded, however it went.
        (vec![step_start(2), attempt(Some(10)), pause()], false),
        (vec![step_start(2), attempt(None), pause()], false),
        // A crash, or a stop that didn't learn what became of the request.
        (vec![step_start(2), resumed(), pause(), resumed()], false),
        (vec![step_start(2), resumed()], false),
        // One restart cut a request, another one came before the next.
        (
            vec![
                step_start(2),
                resumed(),
                pause(),
                resumed(),
                step_start(2),
                pause(),
            ],
            false,
        ),
    ] {
        let mut records = cut.clone();
        records.push(step_start(2));
        let records: Vec<(u64, Record)> = (1..).zip(records).collect();
        assert_eq!(
            restarts_cut_it_unsent(&records, "run", 2),
            unsent,
            "{cut:?}"
        );
    }
}
