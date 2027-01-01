use super::RunBudget;

impl RunBudget {
    pub(crate) fn on_paid_move(&self, step: u64) {
        let mut state = self.state.lock().unwrap();
        if state.checked_step == Some(step) {
            state.checked_step = None;
        }
        state.held_request = None;
        state.latest = None;
        state.exact_limit_question = None;
    }
}
