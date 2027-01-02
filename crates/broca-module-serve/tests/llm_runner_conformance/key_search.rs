use super::{Capability, CaseOutcome};
use cortexkit_role_llm_runner_conformance::CASES;

#[cfg(all(debug_assertions, feature = "test-hooks"))]
#[path = "key_search/live.rs"]
mod live;
#[cfg(all(debug_assertions, feature = "test-hooks"))]
pub(super) use live::{
    credentials, cuts_after_start, is_fixture, reply, trace, Fixture, START_CUT,
};

pub(super) const NATIVE_CASES: usize = 11;

/// A runner started without the key-search hook does not declare the tested capability.
pub(super) fn native_pins() -> impl Iterator<Item = (&'static str, CaseOutcome)> {
    CASES
        .iter()
        .filter(|case| case.requires.contains(&Capability::OtherKeyAtLimit))
        .map(|case| {
            let missing = case
                .requires
                .iter()
                // The ordinary runner declares spend refusal, but not key search.
                .filter(|&&capability| capability != Capability::OnSpendLimit)
                .map(|capability| capability.name())
                .collect::<Vec<_>>();
            (
                case.name,
                CaseOutcome::Inapplicable {
                    reason: format!("missing groups: {}", missing.join(", ")),
                },
            )
        })
}

#[test]
fn key_search_native_pins_do_not_claim_the_opted_in_group_ran() {
    let pins = native_pins().collect::<Vec<_>>();
    assert_eq!(pins.len(), NATIVE_CASES);
    assert!(pins.contains(&(
        "spending_key_unanswered",
        CaseOutcome::Inapplicable {
            reason: "missing groups: other_key_at_limit".to_owned(),
        }
    )));
    assert!(pins.contains(&(
        "spending_key_refuse",
        CaseOutcome::Inapplicable {
            reason: "missing groups: other_key_at_limit".to_owned(),
        }
    )));
    // The enabled version of the same kit case includes an Unsettled probe, which requires
    // Spending Tracker's separate spending-unsettled/v1 consumer capability.
}
