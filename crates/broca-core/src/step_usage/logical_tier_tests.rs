use super::*;
use broca_protocol::{usage::RunUsage, StepId};
use broca_records::record::AttemptServiceTiers;

fn start(applied: &str) -> (RunUsageSteps, RunUsage) {
    let mut steps = RunUsageSteps::default();
    let mut usage = RunUsage::default();
    steps.run_started(
        &mut usage,
        &serde_json::json!({"family_id":"gemini", "service_tier_applied": applied}),
    );
    (steps, usage)
}

fn attempt(
    steps: &mut RunUsageSteps,
    usage: &mut RunUsage,
    step_id: StepId,
    applied: &str,
    reported: Option<&str>,
    fallback: bool,
    reply: bool,
) {
    steps.attempt(step_id, Some(1), Some(2), Some(3), Some("legacy-control"));
    steps.logical_attempt(
        usage,
        AttemptServiceTierEvidence {
            tiers: AttemptServiceTiers {
                requested: None,
                applied: Some(applied.into()),
                served: reported.map(str::to_owned),
            },
            raw_reported: reported.map(str::to_owned),
            speed: None,
        },
        fallback,
        reply,
    );
}

fn end(steps: &mut RunUsageSteps, usage: &mut RunUsage, id: u64, fallback: bool) {
    steps.step_ended(
        usage,
        Some(StepServed {
            step_id: StepId(id),
            service_tier_used: Some("not-attempt-evidence"),
            speed_used: Some("not-attempt-speed"),
            refusal_fallback: fallback,
        }),
        None,
    );
}

#[test]
fn logical_served_consensus_stays_conflicted_after_replaying_the_attempts() {
    let history = [Some("priority"), Some("priority"), None, Some("standard")];
    let replay = || {
        let (mut steps, mut usage) = start("priority");
        assert_eq!(usage.service_tier_applied, None, "no attempt has been sent");
        for (index, reported) in history.into_iter().enumerate() {
            let id = (index as u64) + 1;
            steps.boundary();
            attempt(
                &mut steps,
                &mut usage,
                StepId(id),
                "priority",
                reported,
                false,
                true,
            );
            end(&mut steps, &mut usage, id, false);
            assert_eq!(
                usage.service_tier_served.as_deref(),
                if index < 3 { Some("priority") } else { None }
            );
        }
        (steps, usage)
    };
    // Reopen by restoring the same durable attempt and step sequence, not by seeding a new
    // accumulator from the public usage reply (which cannot distinguish no report from conflict).
    let (_, before_restart) = replay();
    assert_eq!(before_restart.service_tier_served, None);
    let (mut reopened, mut usage) = replay();
    reopened.boundary();
    attempt(
        &mut reopened,
        &mut usage,
        StepId(5),
        "priority",
        Some("priority"),
        false,
        true,
    );
    end(&mut reopened, &mut usage, 5, false);
    assert_eq!(usage.service_tier_served, None);
    assert_eq!(usage.service_tier_applied.as_deref(), Some("priority"));
}

#[test]
fn logical_step_uses_only_the_attempt_that_supplied_its_response() {
    let (mut steps, mut usage) = start("future-applied");
    attempt(
        &mut steps,
        &mut usage,
        StepId(1),
        "future-applied",
        Some("failed-report"),
        false,
        false,
    );
    attempt(
        &mut steps,
        &mut usage,
        StepId(1),
        "future-applied",
        None,
        false,
        true,
    );
    end(&mut steps, &mut usage, 1, false);
    assert_eq!(usage.service_tier_served, None);
    assert_eq!(
        usage.service_tier_applied.as_deref(),
        Some("future-applied")
    );

    steps.boundary();
    attempt(
        &mut steps,
        &mut usage,
        StepId(2),
        "future-applied",
        Some("primary-report"),
        false,
        true,
    );
    attempt(
        &mut steps,
        &mut usage,
        StepId(2),
        "future-applied",
        Some("Future_Fallback"),
        true,
        true,
    );
    end(&mut steps, &mut usage, 2, true);
    assert_eq!(
        usage.service_tier_served.as_deref(),
        Some("Future_Fallback")
    );
}
