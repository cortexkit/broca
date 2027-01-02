use super::*;
use crate::spend_limit::RunBudget;
use broca_records::record::AuthSelection;

impl FallbackSend<'_> {
    pub(super) fn estimate(
        &self,
        admission: &Admission,
        render: &serde_json::Value,
        budget: &RunBudget,
        selection: &AuthSelection,
        at_ms: u64,
        (output, last): (u64, Option<broca_protocol::Usage>),
    ) -> Option<u64> {
        let priced = spend_limit::Priced::fallback(admission, self.model, render);
        if !crate::paid_extras::marked(selection) {
            return priced.first_send(budget, self.prompt_tokens, output, self.credited, last);
        }
        let usage = broca_protocol::Usage {
            input_tokens: Some(if self.credited { 0 } else { self.prompt_tokens }),
            cached_input_tokens: self.credited.then_some(self.prompt_tokens),
            output_tokens: Some(output),
            ..Default::default()
        };
        priced.fallback_credit_price(budget, selection, at_ms, usage, self.credited, last)
    }
}
