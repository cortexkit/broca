//! Pin all payer cases, preserving named upstream and service gaps as non-passes.

use super::{BrocaSubject, Capability, CaseOutcome, LlmRunnerSubject};
use cortexkit_role_llm_runner_conformance::{CaseReport, SuiteReport, CASES};
use std::collections::BTreeSet;

const EXPECTED: &[&str] = &[
    "billing_owner_same",
    "billing_owner_agent",
    "billing_owner_project",
    "billing_owner_new_link",
    "billing_owner_returned",
    "billing_owner_changed_while_down",
    "billing_owner_queued",
    "billing_owner_in_flight",
    "billing_owner_parent_pending",
    "billing_owner_parent_describe",
    "billing_owner_parent_timeout",
    "billing_owner_parent_ended",
    "billing_owner_unscoped_after_parent_ended",
    "billing_owner_non_owner",
    "billing_owner_unlinked",
];

pub(super) const UPGRADE_ENV: &str = "BROCA_UPGRADE_SUBC_CORE_BIN";
const UPGRADE_REASON: &str = "the public service asks a person before an upgrade in place";
const UPGRADE_CASES: &[&str] = &[
    "billing_owner_agent",
    "billing_owner_project",
    "billing_owner_new_link",
    "billing_owner_returned",
    "billing_owner_queued",
    "billing_owner_in_flight",
];
const PHYSICAL_EVIDENCE_CASES: &[&str] = &[
    "billing_owner_same",
    "billing_owner_parent_pending",
    "billing_owner_parent_describe",
    "billing_owner_parent_timeout",
    "billing_owner_parent_ended",
    "billing_owner_unscoped_after_parent_ended",
    "billing_owner_non_owner",
];
const HAS_PHYSICAL_EVIDENCE: bool = cfg!(all(debug_assertions, feature = "test-hooks"));
const PHYSICAL_EVIDENCE_REASON: &str = "physical billing evidence requires the test-hooks feature";
const UNARRANGEABLE: &str =
    "adapter cannot arrange the billing scope or observe the spending peers";
const NO_SPEND_PAUSE: &str =
    "adapter cannot arrange the billing scope, observe the spending peers, or install the spending card peer";
const CHANGED_WHILE_DOWN: &str = "billing_owner_changed_while_down";
const CARD_FAILURE: &str = "paused run did not carry the pending card and its limit";

fn is_session_for(session: &str, cases: &[&str]) -> bool {
    cases.iter().any(|name| {
        session.strip_prefix("cf-").is_some_and(|session| {
            session
                .strip_prefix(*name)
                .is_some_and(|tail| tail.starts_with('-'))
        })
    })
}

pub(super) fn needs_upgrade(session: &str) -> bool {
    is_session_for(session, UPGRADE_CASES)
}

pub(super) fn lacks_physical_evidence(session: &str) -> bool {
    !HAS_PHYSICAL_EVIDENCE && is_session_for(session, PHYSICAL_EVIDENCE_CASES)
}

pub(super) fn upgrade_configured() -> bool {
    cfg!(unix) && std::env::var_os(UPGRADE_ENV).is_some()
}

pub(super) fn published_card_failure(case: &CaseReport) -> bool {
    case.case == CHANGED_WHILE_DOWN
        && matches!(&case.outcome, CaseOutcome::Failed { reason } if reason == CARD_FAILURE)
}

fn gaps(cases: &[CaseReport], accepts: impl Fn(&str, &CaseOutcome) -> bool) -> Vec<&'static str> {
    EXPECTED
        .iter()
        .copied()
        .filter(|name| {
            let mut rows = cases.iter().filter(|row| row.case == *name);
            !rows.next().is_some_and(|row| accepts(name, &row.outcome)) || rows.next().is_some()
        })
        .collect()
}

fn unavailable_reason(case: &str) -> &str {
    if matches!(
        case,
        "billing_owner_agent"
            | "billing_owner_project"
            | "billing_owner_new_link"
            | "billing_owner_returned"
            | CHANGED_WHILE_DOWN
    ) {
        NO_SPEND_PAUSE
    } else {
        UNARRANGEABLE
    }
}

fn supported_service_outcome(
    case: &str,
    outcome: &CaseOutcome,
    upgrade: bool,
    has_physical_evidence: bool,
) -> bool {
    if !has_physical_evidence && PHYSICAL_EVIDENCE_CASES.contains(&case) {
        // The kit reports missing fixture evidence as inapplicable. Require its exact reason;
        // the adapter records the missing build feature separately below.
        matches!(outcome, CaseOutcome::Inapplicable { reason } if reason == UNARRANGEABLE)
    } else if !upgrade && UPGRADE_CASES.contains(&case) {
        matches!(outcome, CaseOutcome::Inapplicable { reason } if reason == unavailable_reason(case))
    } else if case == CHANGED_WHILE_DOWN {
        // The published kit demands a card even though a linked run must ask with card: never.
        matches!(outcome, CaseOutcome::Failed { reason } if reason == CARD_FAILURE)
    } else {
        *outcome == CaseOutcome::Passed
    }
}

pub(super) fn check(subject: &BrocaSubject, report: &SuiteReport) {
    let advertised = *subject
        .shared
        .billing_owner
        .get()
        .expect("the served billing capability was read");
    assert_eq!(
        advertised,
        subject.capabilities().contains(&Capability::BillingOwner)
    );
    if advertised {
        let service_support = *subject
            .shared
            .service_billing_scope
            .get()
            .expect("the service scope capability was read");
        if !service_support {
            for name in EXPECTED {
                println!("{name}: not applicable on a service without scope-billed-to-parent/v1");
            }
            let unexpected = gaps(
                &report.cases,
                |case, outcome| matches!(outcome, CaseOutcome::Inapplicable { reason } if reason == unavailable_reason(case)),
            );
            assert!(unexpected.is_empty(), "unexpected billing outcomes on a service without scope-billed-to-parent/v1: {unexpected:?}");
            return;
        }
        let upgrade = upgrade_configured();
        if !upgrade {
            for name in UPGRADE_CASES {
                println!("{name}: not applicable: {UPGRADE_REASON}");
            }
        }
        if !HAS_PHYSICAL_EVIDENCE {
            for name in PHYSICAL_EVIDENCE_CASES {
                println!("SKIP {name}: {PHYSICAL_EVIDENCE_REASON}");
            }
        }
        let unchecked = gaps(&report.cases, |case, outcome| {
            supported_service_outcome(case, outcome, upgrade, HAS_PHYSICAL_EVIDENCE)
        });
        assert!(
            unchecked.is_empty(),
            "unexpected billing case outcomes: {unchecked:?}"
        );
        // A build without the observer cannot reconcile HTTP requests against claims. The
        // card and unlinked cases still have to produce their exact verdicts above.
        if HAS_PHYSICAL_EVIDENCE {
            subject
                .shared
                .billing
                .check_http(&subject.shared.session_roots.lock().unwrap())
                .expect("each physical billing claim reached the model fixture");
        }
    } else {
        for name in EXPECTED {
            let mut rows = report.cases.iter().filter(|row| row.case == *name);
            let row = rows
                .next()
                .unwrap_or_else(|| panic!("missing billing case {name}"));
            assert!(rows.next().is_none(), "repeated billing case {name}");
            assert!(
                matches!(&row.outcome, CaseOutcome::Inapplicable { reason } if reason == "missing groups: billing_owner"),
                "{name} ran without a declared billing owner: {:?}",
                row.outcome
            );
        }
    }
}

#[test]
fn billing_report_requires_each_declared_payer_case_once() {
    let mut cases: Vec<_> = CASES
        .iter()
        .filter(|case| case.requires.contains(&Capability::BillingOwner))
        .map(|case| CaseReport {
            case: case.name,
            requires: case.requires.to_vec(),
            outcome: if UPGRADE_CASES.contains(&case.name) {
                CaseOutcome::Inapplicable {
                    reason: unavailable_reason(case.name).into(),
                }
            } else if case.name == CHANGED_WHILE_DOWN {
                CaseOutcome::Failed {
                    reason: CARD_FAILURE.into(),
                }
            } else {
                CaseOutcome::Passed
            },
        })
        .collect();
    assert_eq!(cases.len(), 15);
    let gaps = |cases: &[CaseReport]| {
        gaps(cases, |case, outcome| {
            supported_service_outcome(case, outcome, false, true)
        })
    };
    assert_eq!(
        cases.iter().map(|c| c.case).collect::<BTreeSet<_>>(),
        EXPECTED.iter().copied().collect()
    );
    assert!(gaps(&cases).is_empty());
    for i in 0..cases.len() {
        let name = cases[i].case;
        let expected = cases[i].outcome.clone();
        cases[i].outcome = CaseOutcome::Skipped {
            missing: vec![Capability::BillingOwner],
        };
        assert_eq!(gaps(&cases), [name]);
        cases[i].outcome = CaseOutcome::PassedWithInapplicableRule {
            reason: "not run".into(),
        };
        assert_eq!(gaps(&cases), [name]);
        let mut removed = cases.remove(i);
        assert_eq!(gaps(&cases), [name]);
        removed.outcome = expected;
        cases.insert(i, removed);
        cases.push(CaseReport {
            case: name,
            requires: cases[i].requires.clone(),
            outcome: CaseOutcome::Passed,
        });
        assert_eq!(gaps(&cases), [name]);
        cases.pop();
    }
    assert!(gaps(&cases).is_empty());
}

#[test]
fn ordinary_billing_pins_only_the_cases_that_need_physical_evidence() {
    let skipped = CaseOutcome::Inapplicable {
        reason: UNARRANGEABLE.into(),
    };
    let other_skip = CaseOutcome::Inapplicable {
        reason: "adapter cannot install the spending peer".into(),
    };
    for name in PHYSICAL_EVIDENCE_CASES {
        assert!(EXPECTED.contains(name));
        assert!(supported_service_outcome(name, &skipped, false, false));
        assert!(!supported_service_outcome(name, &skipped, false, true));
        assert!(!supported_service_outcome(name, &other_skip, false, false));
        assert!(!supported_service_outcome(
            name,
            &CaseOutcome::Passed,
            false,
            false
        ));
    }
    for name in [CHANGED_WHILE_DOWN, "billing_owner_unlinked"] {
        assert!(!supported_service_outcome(name, &skipped, false, false));
    }
    assert!(supported_service_outcome(
        "billing_owner_unlinked",
        &CaseOutcome::Passed,
        false,
        false
    ));
}
