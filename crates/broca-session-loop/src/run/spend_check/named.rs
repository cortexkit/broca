use broca_session_store::record::{Record, StepSpendQuestionInput};

use super::{run_state, RunBudget, Writer};
use crate::spend_limit::FirstStepGrant;

#[cfg(test)]
mod tests;

pub(super) enum Target {
    Live,
    Recovered(Option<FirstStepGrant>),
}

impl Target {
    pub(super) async fn for_step(
        writer: &impl Writer,
        budget: &RunBudget,
        run_id: &str,
        step: u64,
    ) -> Self {
        if !budget.recovering_named_step(step) {
            return Self::Live;
        }
        let run = run_state(writer);
        let selection = run
            .refrozen_auth
            .as_ref()
            .or_else(|| run.start.as_ref()?.auth_selection.as_ref());
        let grant = selection.and_then(FirstStepGrant::from_selection);
        if let Some(grant) = grant.as_ref() {
            // Until the placement lookup returns, a recovered hold is only a target for
            // its original issuer. It does not pay for this step.
            budget.unverified_first_step_hold(&grant.hold_id, &grant.issuer);
        }
        if grant.is_none() || run.refrozen_auth.is_none() {
            return Self::Recovered(grant);
        }
        let Ok(records) = writer.open_run_tail(run_id, 0).await else {
            return Self::Recovered(None);
        };
        let mut refrozen = false;
        for (_, record) in records.iter().rev() {
            match record {
                Record::AuthRefrozen(auth) if auth.run_id == run_id => refrozen = true,
                Record::StepStart(start)
                    if start.run_id == run_id && start.step_id == step && refrozen =>
                {
                    return Self::Recovered(None)
                }
                Record::StepEnd(end) if end.run_id == run_id && end.step_id < step => break,
                _ => {}
            }
        }
        Self::Recovered(grant)
    }

    pub(super) fn plain(
        &self,
        budget: &RunBudget,
        input: &StepSpendQuestionInput,
        hold: &str,
    ) -> bool {
        budget.plain_step_target(
            input.step_id,
            &input.credential_id,
            &input.issuer,
            hold,
            self.original_target(&input.issuer, hold),
        )
    }

    fn original_target(&self, issuer: &str, hold: &str) -> bool {
        match self {
            Self::Live => true,
            Self::Recovered(grant) => grant
                .as_ref()
                .is_some_and(|grant| grant.hold_id == hold && grant.issuer == issuer),
        }
    }
}

#[test]
fn first_step_grant_recovers_an_original_named_step_id_or_a_stable_successor() {
    use super::{encode, Phase, RunMember, SpendCheckStamp};
    let restored = || {
        Target::Recovered(Some(FirstStepGrant {
            hold_id: "old".into(),
            issuer: "tracker".into(),
            first_step_nanos: 100,
            request_input_tokens: 80,
            service_tier: "standard".into(),
            cache_credential: None,
        }))
    };
    let id = |target: Target, issuer: &str, hold: &str, key: &str| {
        let input = StepSpendQuestionInput {
            run_id: "run".into(),
            step_id: 2,
            placement_id: "placement".into(),
            issuer: issuer.into(),
            started_at_ms: 100,
            credential_id: key.into(),
            phase: Phase::Extension,
        };
        let question = encode(
            input,
            SpendCheckStamp::default(),
            Some(50),
            Some(hold),
            RunMember::Ordinary("run"),
            target.original_target(issuer, hold),
        )
        .unwrap();
        question.wire_request_id().to_owned()
    };
    assert_eq!(id(restored(), "tracker", "old", "key"), "run:step-2");
    let successor = id(restored(), "tracker", "new", "key");
    assert!(successor.starts_with("model-step-"));
    assert_eq!(successor, id(restored(), "tracker", "new", "key"));
    assert_ne!(successor, id(restored(), "tracker", "new", "another-key"));
    assert_ne!(successor, id(restored(), "another-tracker", "new", "key"));
    assert_ne!(
        id(Target::Recovered(None), "tracker", "old", "key"),
        "run:step-2"
    );
}
