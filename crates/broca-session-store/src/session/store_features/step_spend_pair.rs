use crate::record::{KeySearchStage, Record};

pub(super) fn allowed(records: &[Record]) -> bool {
    match records {
        [Record::StepSpendQuestion(question), Record::KeySearch(search)] => {
            // Write the answered first question and the search consuming it together, then sync once.
            matches!(search.stage, KeySearchStage::Asking | KeySearchStage::Over)
                && question.precheck_for(search)
                && question.terms() == &search.terms
        }
        [Record::AuthRefrozen(refrozen), Record::StepSpendQuestion(question)] => {
            refrozen.replaces.is_some()
                && question.run_id() == refrozen.run_id
                && refrozen.auth_selection["account_decision"]["admission_id"]
                    == question.placement_id()
        }
        _ => false,
    }
}
