use super::*;
use broca_session_store::record::{Attempt, RefreshApplied, ViewApplied};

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
