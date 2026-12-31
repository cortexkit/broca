use super::{Capability, CaseOutcome};

/// The adapter can't make routing refuse a send that is already accepted, so the kit can't show
/// natively that a photo of an undelivered message outlives the unused ones. broca-module's
/// `upload_acceptance_outlives_queued_admission_refusal` shows it in process.
const NOT_ARRANGED: (&str, &str) = (
    "attachments_retains_undelivered_upload",
    "adapter cannot drive a proven routing_refused send failure",
);

fn accounted_for(name: &str, outcome: Option<&CaseOutcome>) -> bool {
    match outcome {
        Some(CaseOutcome::Passed) => name != NOT_ARRANGED.0,
        Some(CaseOutcome::Inapplicable { reason }) => (name, reason.as_str()) == NOT_ARRANGED,
        _ => false,
    }
}

/// The attachment cases that neither passed nor are the one that this adapter can't arrange. That
/// one counts as a gap once it passes, so that its exception goes with the missing fixture.
pub(super) fn attachment_contract_gaps(
    report: &cortexkit_role_llm_runner_conformance::SuiteReport,
) -> Vec<&'static str> {
    let specs = cortexkit_role_llm_runner_conformance::CASES
        .iter()
        .filter(|spec| spec.name.starts_with("attachments_") || spec.name == "media_only_send")
        .collect::<Vec<_>>();
    assert!(
        !specs.is_empty(),
        "the shared suite must contain attachment cases"
    );
    specs
        .into_iter()
        .filter(|spec| !accounted_for(spec.name, report.outcome(spec.name)))
        .map(|spec| spec.name)
        .collect()
}

#[test]
fn attachment_report_guard_rejects_missing_or_skipped_cases() {
    use cortexkit_role_llm_runner_conformance::{CaseReport, SuiteReport, SuiteVerdict, CASES};
    let accepted = |name: &str| {
        if name == NOT_ARRANGED.0 {
            CaseOutcome::Inapplicable {
                reason: NOT_ARRANGED.1.into(),
            }
        } else {
            CaseOutcome::Passed
        }
    };
    let mut report = SuiteReport {
        cases: CASES
            .iter()
            .filter(|spec| spec.name.starts_with("attachments_") || spec.name == "media_only_send")
            .map(|spec| CaseReport {
                case: spec.name,
                requires: spec.requires.to_vec(),
                outcome: accepted(spec.name),
            })
            .collect(),
        kills: vec![],
        verdict: SuiteVerdict::Passed,
    };
    assert!(attachment_contract_gaps(&report).is_empty());
    for index in 0..report.cases.len() {
        let name = report.cases[index].case;
        report.cases[index].outcome = CaseOutcome::Skipped {
            missing: vec![Capability::Attachments],
        };
        assert_eq!(attachment_contract_gaps(&report), vec![name]);
        report.cases[index].outcome = CaseOutcome::Inapplicable {
            reason: "another reason".into(),
        };
        assert_eq!(attachment_contract_gaps(&report), vec![name]);
        report.cases[index].outcome = accepted(name);
    }
    let missing = report.cases.pop().unwrap();
    assert_eq!(attachment_contract_gaps(&report), vec![missing.case]);
    report.cases.push(missing);
    let name = report.cases[0].case;
    report.cases[0].outcome = CaseOutcome::PassedWithInapplicableRule {
        reason: "not checked".into(),
    };
    assert_eq!(attachment_contract_gaps(&report), vec![name]);
}
