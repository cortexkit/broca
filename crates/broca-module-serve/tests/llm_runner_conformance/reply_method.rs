use super::*;

/// A head of the cases about how a reply is given, or about the word stored with it. Both change
/// the plan of the first send, so it has to carry one.
pub(super) fn session(session: &str) -> bool {
    session.starts_with("cf-reply-method-") || session.starts_with("cf-turn-end-stamp-")
}

pub(super) fn check_cases(
    cases: &[cortexkit_role_llm_runner_conformance::CaseReport],
) -> Result<(), String> {
    let declared = broca_protocol::REPLY_METHOD_SERVED;
    for (name, needs_group) in [
        ("reply_method_undeclared_refused", false),
        ("reply_method_read_undeclared_refused", false),
        ("reply_method_invalid_refused", true),
        ("reply_method_display_stamp", true),
        ("reply_method_run_started", true),
        ("reply_method_plan_view", true),
        ("reply_method_read_opt_in", true),
        ("reply_method_unstamped", true),
        ("reply_method_mid_run_apply", true),
    ] {
        let case = cases
            .iter()
            .find(|case| case.case == name)
            .ok_or_else(|| format!("missing {name}"))?;
        let expected = if declared == needs_group {
            matches!(case.outcome, CaseOutcome::Passed)
                || (name == "reply_method_mid_run_apply"
                    && matches!(&case.outcome, CaseOutcome::Inapplicable { reason }
                        if reason == "no mid-run apply at the held-tool boundary; the adapter did not establish a riding point"))
        } else {
            matches!(&case.outcome, CaseOutcome::Inapplicable { reason } if reason == if declared {
                "runner declares reply_method"
            } else {
                "runner does not declare reply_method"
            })
        };
        if !expected {
            return Err(format!("{name}: {:?}", case.outcome));
        }
    }
    Ok(())
}
