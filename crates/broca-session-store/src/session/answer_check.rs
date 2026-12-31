use broca_records::floor::ANSWER_CHECK_FEATURE;

use super::Session;
use crate::backend::SessionBackend;
use crate::placement::validate_answer_check_input;
use crate::record::answer_check::{validate_facts, validate_plain_notice, validate_replacement};
use crate::record::{EntryFacts, Placement, Record};

impl<B: SessionBackend> Session<B> {
    /// Validates a fresh append against the pre-batch folds. Returns true only for a new check,
    /// which needs its format named before the batch can be written. Seal and revert copy
    /// transcript and ledger records separately, so only append checks the mixed batch shape.
    pub(super) fn preflight_answer_check(&self, records: &[Record]) -> Result<bool, &'static str> {
        let mut new_check = false;
        for record in records {
            match record {
                Record::Input(input) => {
                    validate_plain_notice(input.notice.as_ref())?;
                    new_check |= input.placement == Placement::AnswerCheck;
                }
                Record::ResultAppend(append) => validate_plain_notice(append.notice.as_ref())?,
                Record::StepStart(start) => new_check |= start.answer_check.is_some(),
                Record::EntryFacts(facts) => new_check |= self.check_answer_check_facts(facts)?,
                _ => {}
            }
        }
        if !new_check {
            return Ok(false);
        }

        let [Record::Input(input), Record::StepStart(start), Record::EntryFacts(facts)] = records
        else {
            return Err(
                "a new answer check needs exactly an input, step start and entry facts in order",
            );
        };
        if input.placement != Placement::AnswerCheck
            || start.answer_check.is_none()
            || !facts.has_answer_check_notice()
        {
            return Err("the answer-check batch needs the answer-check placement and both marks");
        }
        validate_answer_check_input(input)?;
        validate_facts(facts)?;
        if facts.imported_display.is_some() {
            return Err("answer-check entry facts cannot carry imported display facts");
        }
        if start.run_id != input.run_id || facts.run_id.as_deref() != Some(input.run_id.as_str()) {
            return Err("the answer-check input, step and entry facts must name the same run");
        }
        if self.conversation.placed.checked_add(1) != Some(facts.ordinal) {
            return Err("the answer-check entry facts must name the input's ordinal");
        }
        if facts.mid != self.message_id(2) {
            return Err("the answer-check reminder id must be minted from its entry facts");
        }
        if start.mid.as_deref() == Some(facts.mid.as_str()) {
            return Err("the answer-check reminder id collides with the step's announced id");
        }
        self.operations.check_answer_check_start(start)?;
        if self.conversation.open_tool_turn().is_some() {
            return Err("the answer-check input cannot split an unfinished tool turn");
        }
        Ok(true)
    }

    /// Returns true for marked facts that would need a new input and step, not for a restatement
    /// of the facts already stored for the ordinal.
    fn check_answer_check_facts(&self, facts: &EntryFacts) -> Result<bool, &'static str> {
        let ordinal = facts.ordinal;
        let marked = facts.has_answer_check_notice();
        if ordinal < self.conversation.window_start() {
            // The fold discards facts below the window. Once the head names this format, a late
            // write there could replace a reminder whose facts readers will find in the archive.
            if self.head.names(ANSWER_CHECK_FEATURE) {
                return Err("cannot replace entry facts below the window after an answer check");
            }
            return Ok(marked);
        }
        let entry = self
            .conversation
            .window_entry(ordinal)
            .map(|(_, entry)| entry)
            .or_else(|| {
                self.conversation
                    .open_entry()
                    .filter(|(held, ..)| *held == ordinal)
                    .map(|(_, _, entry)| entry)
            });
        if let Some(entry) = entry {
            if marked && entry.facts.is_none() {
                return Err("cannot add an answer-check mark to an existing entry");
            }
            validate_replacement(entry.facts.as_deref(), facts)?;
            return Ok(false);
        }
        Ok(marked)
    }
}
