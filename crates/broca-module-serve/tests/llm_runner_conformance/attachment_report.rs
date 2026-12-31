use super::{Capability, CaseOutcome};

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
        .filter(|spec| !matches!(report.outcome(spec.name), Some(CaseOutcome::Passed)))
        .map(|spec| spec.name)
        .collect()
}

#[test]
fn attachment_report_guard_rejects_missing_or_skipped_cases() {
    use cortexkit_role_llm_runner_conformance::{CaseReport, SuiteReport, SuiteVerdict, CASES};
    let mut report = SuiteReport {
        cases: CASES
            .iter()
            .filter(|spec| spec.name.starts_with("attachments_") || spec.name == "media_only_send")
            .map(|spec| CaseReport {
                case: spec.name,
                requires: spec.requires.to_vec(),
                outcome: CaseOutcome::Passed,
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
        report.cases[index].outcome = CaseOutcome::Passed;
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
