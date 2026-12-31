//! A successful suite can omit an optional group. When the runner offers payer checks,
//! require a passing result for each case, including the ones that restart the runner.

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

fn gaps(cases: &[CaseReport]) -> Vec<&'static str> {
    EXPECTED
        .iter()
        .copied()
        .filter(|name| {
            let mut rows = cases.iter().filter(|row| row.case == *name);
            !matches!(
                rows.next().map(|row| &row.outcome),
                Some(CaseOutcome::Passed)
            ) || rows.next().is_some()
        })
        .collect()
}

pub(super) fn check(subject: &BrocaSubject, report: &SuiteReport) {
    let advertised = broca_wire::broca_role_describe_with_writers("test", true, true, true)
        .capabilities
        .iter()
        .any(|group| group == cortexkit_role_llm_runner::capabilities::BILLING_OWNER);
    assert_eq!(
        advertised,
        subject.capabilities().contains(&Capability::BillingOwner)
    );
    if advertised {
        let unchecked = gaps(&report.cases);
        assert!(
            unchecked.is_empty(),
            "unchecked billing cases: {unchecked:?}"
        );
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
            outcome: CaseOutcome::Passed,
        })
        .collect();
    assert_eq!(cases.len(), 15);
    assert_eq!(
        cases.iter().map(|c| c.case).collect::<BTreeSet<_>>(),
        EXPECTED.iter().copied().collect()
    );
    assert!(gaps(&cases).is_empty());
    for i in 0..cases.len() {
        let name = cases[i].case;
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
        removed.outcome = CaseOutcome::Passed;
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
