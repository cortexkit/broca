use super::{HoldRelease, ModelDispatch, ReleaseMode, RunBudget};
use broca_protocol::json::Json;
use broca_session_store::record::StepSpendQuestion;

impl RunBudget {
    pub(crate) fn defer_key_search(&self, question: Box<StepSpendQuestion>, refusal: Json) {
        self.state.lock().unwrap().key_search_refusal = Some((question, refusal));
    }

    pub(crate) fn take_key_search_refusal(
        &self,
        run_id: &str,
        step: u64,
    ) -> Option<(Box<StepSpendQuestion>, Json)> {
        self.state
            .lock()
            .unwrap()
            .key_search_refusal
            .take()
            .filter(|(question, _)| question.run_id() == run_id && question.step_id() == step)
    }

    pub(crate) fn use_key_search_placement(&self, id: &str, step: Option<u64>) -> bool {
        let mut state = self.state.lock().unwrap();
        if state.replacement_placement.as_deref() == Some(id) {
            return false;
        }
        state.replacement_placement = Some(id.to_owned());
        state.hold_id = None;
        state.hold_issuer = None;
        state.hold_expires_at_ms = None;
        state.latest = None;
        state.exact_limit_question = None;
        state.last_checked = None;
        state.named_target = Default::default();
        state.exact_step = true;
        state.checked_step = step;
        state.dispatch = ModelDispatch::NothingSent;
        true
    }

    pub(crate) fn recovered_key_search_step(&self, step: u64) -> bool {
        let state = self.state.lock().unwrap();
        state.replacement_placement.is_some() && state.checked_step == Some(step)
    }

    pub(crate) fn key_search_replacement_settled(&self, id: &str) -> bool {
        self.state
            .lock()
            .unwrap()
            .settled_key_replacements
            .contains(id)
    }

    pub(crate) fn settle_key_search_replacement(&self, id: &str) {
        self.state
            .lock()
            .unwrap()
            .settled_key_replacements
            .insert(id.to_owned());
    }

    pub(crate) async fn return_key_search_hold(
        &self,
        run_id: &str,
        hold_id: Option<&str>,
        issuer: Option<&str>,
        used: bool,
    ) -> bool {
        let Some(hold_id) = hold_id else {
            return true;
        };
        tokio::time::timeout_at(
            self.exact_deadline(),
            self.owner.release(HoldRelease {
                run_id,
                hold_id,
                issuer,
                mode: ReleaseMode::Ordinary,
                dispatch: if used {
                    ModelDispatch::Sent
                } else {
                    ModelDispatch::NothingSent
                },
            }),
        )
        .await
        .unwrap_or(false)
    }
}
