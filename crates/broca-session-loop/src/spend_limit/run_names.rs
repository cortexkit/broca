use super::{BudgetOwner, RunBudget};

#[cfg(test)]
mod tests;

pub(super) async fn release_hold(
    owner: &dyn BudgetOwner,
    run_id: &str,
    hold: String,
    issuer: Option<&str>,
    ended: bool,
) -> bool {
    if ended {
        owner.release_ended_run(run_id, hold, issuer).await
    } else if let Some(issuer) = issuer {
        owner.release_at(run_id, hold, issuer).await
    } else {
        owner.release(run_id, hold).await
    }
}

type Target = (String, String, String);

#[derive(Default)]
pub(super) struct Targets {
    first: Option<(u64, Target, bool)>,
    checked: Option<(u64, String, Option<String>)>,
    /// This process took the run over, so only its records say what was asked before.
    recovered: bool,
    recovered_step: Option<u64>,
}

impl RunBudget {
    pub fn from_recovery(self, recovered: bool) -> Self {
        self.state.lock().unwrap().named_target.recovered = recovered;
        self
    }

    pub fn mark_run_ended(&self) {
        self.state.lock().unwrap().ended = true;
    }

    pub(crate) fn recovering_named_step(&self, step: u64) -> bool {
        let mut state = self.state.lock().unwrap();
        let target = &mut state.named_target;
        target.recovered && *target.recovered_step.get_or_insert(step) == step
    }

    pub(crate) fn plain_step_target(
        &self,
        step: u64,
        credential: &str,
        issuer: &str,
        hold: &str,
        known_first: bool,
    ) -> bool {
        let target = (credential.to_owned(), issuer.to_owned(), hold.to_owned());
        let mut state = self.state.lock().unwrap();
        let first = &mut state.named_target.first;
        if first
            .as_ref()
            .is_none_or(|(old_step, _, _)| *old_step != step)
        {
            *first = Some((step, target.clone(), known_first));
        }
        first
            .as_ref()
            .is_some_and(|(_, original, plain)| *plain && *original == target)
    }

    pub(crate) fn named_step_allowed(&self, step: u64, credential: &str) {
        {
            let mut state = self.state.lock().unwrap();
            state.named_target.checked = Some((step, credential.to_owned(), state.hold_id.clone()));
        }
        self.checked(step);
    }

    pub(crate) fn forget_check_on_changed_target(&self, step: u64, credential: &str) {
        let mut state = self.state.lock().unwrap();
        if state
            .named_target
            .checked
            .as_ref()
            .is_some_and(|(checked, key, hold)| {
                *checked == step && (key != credential || *hold != state.hold_id)
            })
        {
            state.checked_step = None;
        }
    }
}
