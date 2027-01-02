use super::*;
use crate::paid_extras::{self, CreditRequest};
use broca_records::record::AuthSelection;

pub(in crate::run) fn covered(budget: &RunBudget, selection: &AuthSelection) -> bool {
    paid_extras::enabled() && !budget.needs_check(selection)
}

/// A first debit after covered steps can place the hold directly. Recover it first if a prior
/// spending question or routing grant could have opened it, or if the run start is missing.
pub(in crate::run) async fn prior_credit_hold(
    writer: &impl Writer,
    run_id: &str,
) -> Result<bool, LoopError> {
    Ok(may_hold(run_id, &writer.open_run_tail(run_id, 0).await?))
}

fn may_hold(run_id: &str, records: &[(u64, Record)]) -> bool {
    let mut found_start = false;
    for (_, record) in records {
        let auth = match record {
            Record::RunStart(start) if start.run_id == run_id => {
                found_start = true;
                start.auth_selection.as_ref()
            }
            Record::AuthRefrozen(auth) if auth.run_id == run_id => Some(&auth.auth_selection),
            Record::StepSpendQuestion(question) if question.run_id() == run_id => return true,
            _ => None,
        };
        if auth.is_some_and(|auth| {
            auth.get("auth_method").and_then(Value::as_str) == Some("apikey")
                || crate::spend_limit::FirstStepGrant::from_selection(auth).is_some()
        }) {
            return true;
        }
    }
    !found_start
}

/// A covered step asks nothing, so no answer names the hold that the run placed before it was
/// cut or paused. Its saved question does, and the run gives that hold back at its end.
pub(super) fn recover_saved_hold(writer: &impl Writer, budget: &RunBudget) {
    if budget.exact_hold().is_some() {
        return;
    }
    if let Some(question) = run_state(writer).step_spend_question().filter(|question| {
        question.phase() == broca_session_store::record::StepSpendPhase::Extension
    }) {
        budget.recover_spend_check(question);
    }
}

pub(super) async fn wake_covered<W: Writer, P: Provider, T>(
    writer: &W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
) -> Result<Option<Wake<P>>, LoopError> {
    if !paid_extras::enabled() || seams.pause_for_auth_at_start.is_some() {
        return Ok(None);
    }
    let budget = seams
        .account_continue
        .and_then(|accounts| accounts.spend_budget());
    let (Some(budget), Some(selection)) = (budget, run_selection(seams, admission)) else {
        return Ok(None);
    };
    if !covered(budget, selection) {
        return Ok(None);
    }
    let Some((_, pause)) = writer.newest_pause(&admission.run_id).await? else {
        return Ok(None);
    };
    // A covered choice no longer needs a direct step verdict. It cannot waive an outstanding
    // routing admission or continuation, which also decides whether the sign-in may be used.
    let direct = match pause.spend_limit.as_deref() {
        Some(limit) => limit.question == SpendLimitQuestion::BudgetOwner,
        None => {
            pause.reason == PauseReason::SpendCheck
                && pause.routing_admission.is_none()
                && pause.account_limit.is_none()
                && pause.error.is_none()
        }
    };
    if !direct {
        return Ok(None);
    }
    recover_saved_hold(writer, budget);
    Ok(Some(Wake::Ready(None)))
}

impl Priced<'_> {
    pub(super) fn quote_for(
        &self,
        budget: &RunBudget,
        selection: &AuthSelection,
        at_ms: u64,
        usage: Usage,
        unseen: bool,
        last: Option<Usage>,
    ) -> Option<StepEstimate> {
        if !paid_extras::marked(selection) {
            return self.quote(budget, usage, unseen);
        }
        let cost = self.credit_price(
            budget,
            selection,
            at_ms,
            usage,
            unseen || last.is_none(),
            last,
        );
        Some(StepEstimate {
            nanos: cost.unwrap_or(0),
            complete: cost.is_some(),
        })
    }

    pub(in crate::run) fn fallback_credit_price(
        &self,
        budget: &RunBudget,
        selection: &AuthSelection,
        at_ms: u64,
        usage: Usage,
        credited: bool,
        last: Option<Usage>,
    ) -> Option<u64> {
        self.credit_price(budget, selection, at_ms, usage, !credited, last)
    }

    fn credit_price(
        &self,
        budget: &RunBudget,
        selection: &AuthSelection,
        at_ms: u64,
        usage: Usage,
        unseen: bool,
        last: Option<Usage>,
    ) -> Option<u64> {
        let request = CreditRequest::new(
            self.provider,
            self.model,
            selection.auth_method.as_deref(),
            self.render,
            at_ms,
            usage,
        );
        budget.credit_price(if unseen {
            request.unseen(self.render, last)
        } else {
            request
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::run::spend_limit::ApprovalTestRig;
    use broca_session_store::record::{
        AuthRefrozen, RunStart, StepSpendPhase, StepSpendQuestion, StepSpendQuestionInput,
    };
    use serde_json::json;

    /// Before the first debit after covered steps, the run looks for a hold that may already be
    /// open: one missed here would be reserved a second time.
    #[tokio::test]
    async fn paid_extras_look_for_every_hold_that_the_run_may_have_opened() {
        let rig = ApprovalTestRig::without_replies().await;
        let start = rig
            .writer
            .operations
            .run
            .as_ref()
            .unwrap()
            .start
            .clone()
            .unwrap();
        let run = start.run_id.clone();
        let started = |run_id: &str, method: &str| {
            Record::RunStart(Box::new(RunStart {
                run_id: run_id.into(),
                auth_selection: Some(json!({"credential_id": "one", "auth_method": method})),
                ..start.clone()
            }))
        };
        let moved = |run_id: &str, method: &str| {
            Record::AuthRefrozen(AuthRefrozen {
                run_id: run_id.into(),
                ts_ms: None,
                auth_selection: json!({"credential_id": "two", "auth_method": method}),
                replaces: None,
            })
        };
        let asked = |run_id: &str| {
            Record::StepSpendQuestion(Box::new(
                StepSpendQuestion::new(
                    StepSpendQuestionInput {
                        run_id: run_id.into(),
                        step_id: 1,
                        placement_id: run_id.into(),
                        issuer: "tracker".into(),
                        started_at_ms: 1,
                        credential_id: "one".into(),
                        phase: StepSpendPhase::Placement,
                    },
                    r#"{"est_cost_nanos":42,"kind":"model"}"#,
                )
                .unwrap(),
            ))
        };
        for (name, records, expected) in [
            ("only covered", vec![started(&run, "oauth")], false),
            (
                "the start is no longer kept",
                vec![moved(&run, "oauth")],
                true,
            ),
            ("nothing is kept", vec![], true),
            (
                "a paid key at the start",
                vec![started(&run, "apikey")],
                true,
            ),
            (
                "a paid key later",
                vec![started(&run, "oauth"), moved(&run, "apikey")],
                true,
            ),
            (
                "a question",
                vec![started(&run, "oauth"), asked(&run)],
                true,
            ),
            (
                "another run's",
                vec![
                    started("another", "apikey"),
                    asked("another"),
                    started(&run, "oauth"),
                ],
                false,
            ),
        ] {
            let records: Vec<_> = (0..).zip(records).collect();
            assert_eq!(may_hold(&run, &records), expected, "{name}");
        }
    }
}
