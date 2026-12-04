use super::*;

fn source() -> ModelHandle {
    ModelHandle::new("anthropic", "claude-opus-5-5")
}

fn target() -> ModelHandle {
    ModelHandle::new("anthropic", "claude-opus-4-8")
}

fn remaining(schedule: &RefusalFallbackSchedule) -> u32 {
    match schedule.phase {
        RefusalFallbackPhase::Fallback { remaining } => remaining,
        RefusalFallbackPhase::Probe { .. } => 0,
    }
}

/// Runs a round to its end on the target, as committed round steps do.
fn use_up(mut schedule: RefusalFallbackSchedule, at: u64) -> RefusalFallbackSchedule {
    while round_running(Some(&schedule)) {
        schedule = on_round_step(&schedule, &target(), Some(at), Some(3_600_000));
    }
    schedule
}

/// A served retry is the round's first response, so a first round has nine more; rounds that
/// keep being refused before ten clean responses run 10, 20, then 40 at most.
#[test]
fn a_served_retry_counts_as_the_rounds_first_response_and_rounds_double_to_forty() {
    let first = on_retry_served(None, &source(), &target(), "cyber", Some(1), Some(300_000));
    assert_eq!(remaining(&first), 9);
    assert_eq!(first.category.as_deref(), Some("cyber"));
    assert_eq!(first.fallback, target());
    assert_eq!(
        (first.idle_ttl_ms, first.idle_since_ms),
        (Some(300_000), Some(1))
    );
    let ended = use_up(first, 2);
    assert_eq!(ended.phase, RefusalFallbackPhase::Probe { clean: 0 });
    assert_eq!((ended.idle_ttl_ms, ended.idle_since_ms), (None, None));
    let second = on_retry_served(Some(&ended), &source(), &target(), "cyber", Some(3), None);
    assert_eq!(remaining(&second), 19);
    assert_eq!(second.idle_ttl_ms, Some(DEFAULT_IDLE_TTL_MS));
    let third = on_retry_served(
        Some(&use_up(second, 4)),
        &source(),
        &target(),
        "bio",
        Some(5),
        None,
    );
    assert_eq!(remaining(&third), 39);
    let fourth = on_retry_served(
        Some(&use_up(third, 6)),
        &source(),
        &target(),
        "bio",
        Some(7),
        None,
    );
    assert_eq!(remaining(&fourth), 39, "never past 40");
}

/// A deferred round has its full length left, because its first response is still to come,
/// and its clock starts at the refusal.
#[test]
fn a_deferred_round_keeps_its_full_length_and_starts_its_clock_at_the_refusal() {
    let deferred =
        on_deferred_refusal(None, &source(), &target(), "bio", Some(10), Some(3_600_000));
    assert_eq!(remaining(&deferred), 10);
    assert!(deferred.deferred);
    assert_eq!(deferred.idle_since_ms, Some(10));
    let served = on_round_step(&deferred, &target(), Some(20), Some(3_600_000));
    assert_eq!(remaining(&served), 9);
    assert!(!served.deferred);
    assert_eq!(served.idle_since_ms, Some(20));
}

/// A round idle past the lifetime its last step asked for ends, and the end counts as a used-up
/// round: the next refusal before ten clean responses doubles.
#[test]
fn an_idle_round_ends_and_the_next_round_doubles() {
    let round = on_retry_served(
        None,
        &source(),
        &target(),
        "cyber",
        Some(1_000),
        Some(300_000),
    );
    assert!(!idle_expired(&round, Some(1_000 + 300_000)));
    assert!(idle_expired(&round, Some(1_000 + 300_001)));
    assert!(!idle_expired(&round, None), "no clock reading, no idle end");
    let ended = end_round(&round, Some(400_000));
    assert!(!round_running(Some(&ended)));
    let next = on_retry_served(
        Some(&ended),
        &source(),
        &target(),
        "cyber",
        Some(500_000),
        None,
    );
    assert_eq!(remaining(&next), 19);
}

/// Ten clean responses on the requested model reset the next round to ten; a refusal that
/// starts no round restarts that count.
#[test]
fn ten_clean_responses_reset_the_next_round_and_a_standing_refusal_restarts_the_count() {
    let mut probe = use_up(
        on_retry_served(None, &source(), &target(), "cyber", Some(1), None),
        2,
    );
    for _ in 0..9 {
        probe = on_step_committed(
            Some(&probe),
            CommittedStep {
                route: StepRoute::Source,
                refused: false,
                served_by_server_side_fallback: false,
            },
            Some(3),
        )
        .unwrap();
    }
    let restarted = on_standing_refusal(Some(&probe), Some(4)).unwrap();
    assert_eq!(restarted.phase, RefusalFallbackPhase::Probe { clean: 0 });
    assert_eq!(on_standing_refusal(None, Some(4)), None);
    let tenth = on_step_committed(
        Some(&probe),
        CommittedStep {
            route: StepRoute::Source,
            refused: false,
            served_by_server_side_fallback: false,
        },
        Some(5),
    )
    .unwrap();
    let next = on_retry_served(Some(&tenth), &source(), &target(), "cyber", Some(6), None);
    assert_eq!(remaining(&next), 9);
}
