//! Validation for the answer-check notice on entry facts and the separate step start mark.

use super::{EnrolledEntry, EntryFacts, Input, Notice, ResultAppend, StepStart};
use crate::codec::{DecodeError, DecodeErrorKind};

impl EntryFacts {
    pub(crate) fn has_answer_check_notice(&self) -> bool {
        self.notice
            .as_ref()
            .is_some_and(|notice| notice.answer_check.is_some())
    }
}

pub(super) fn decode_notice(notice: &Notice) -> Result<(), DecodeError> {
    if notice.answer_check == Some(false) {
        return Err(bad_value("Notice.answer_check", "must be true or absent"));
    }
    Ok(())
}

pub(super) fn decode_step_start(start: &StepStart) -> Result<(), DecodeError> {
    if start.answer_check == Some(false) {
        return Err(bad_value(
            "StepStart.answer_check",
            "must be true or absent",
        ));
    }
    Ok(())
}

pub(crate) fn validate_plain_notice(notice: Option<&Notice>) -> Result<(), &'static str> {
    if notice.is_some_and(|notice| notice.answer_check.is_some()) {
        return Err("the answer-check mark belongs only on entry facts");
    }
    Ok(())
}

pub(super) fn decode_input(input: &Input) -> Result<(), DecodeError> {
    validate_plain_notice(input.notice.as_ref()).map_err(|why| bad_value("Input.notice", why))
}

pub(super) fn decode_result_append(append: &ResultAppend) -> Result<(), DecodeError> {
    validate_plain_notice(append.notice.as_ref())
        .map_err(|why| bad_value("ResultAppend.notice", why))
}

pub(super) fn decode_enrolled_entry(entry: &EnrolledEntry) -> Result<(), DecodeError> {
    validate_plain_notice(entry.notice.as_ref())
        .map_err(|why| bad_value("EnrolledEntry.notice", why))
}

pub(crate) fn validate_facts(facts: &EntryFacts) -> Result<(), &'static str> {
    let Some(notice) = facts
        .notice
        .as_ref()
        .filter(|notice| notice.answer_check.is_some())
    else {
        return Ok(());
    };
    if notice.answer_check != Some(true) || notice.sender != "broca" || notice.template.is_some() {
        return Err("an answer-check notice must be from broca, with a true mark and no template");
    }
    if !facts.native || facts.run_id.as_deref().is_none_or(str::is_empty) {
        return Err("answer-check entry facts must be native and name a run");
    }
    if facts.sender.is_some()
        || facts.marks.is_some()
        || facts.named_speaker.is_some()
        || facts.kept_notice.is_some()
        || facts.client_message_id.is_some()
        || facts.send_id.is_some()
        || facts.delivery_mode.is_some()
        || facts.delivery_tool_call_id.is_some()
        || !facts.notices.is_empty()
    {
        return Err("answer-check entry facts cannot carry sender, marks, client id, send id or delivery fields");
    }
    Ok(())
}

pub(super) fn decode_facts(facts: &EntryFacts) -> Result<(), DecodeError> {
    validate_facts(facts).map_err(|why| bad_value("EntryFacts.notice", why))
}

/// Once an entry has facts, an answer-check notice cannot be added, removed or restated
/// with different facts. A transcript copy can still attach the original facts to its row.
pub(crate) fn validate_replacement(
    old: Option<&EntryFacts>,
    new: &EntryFacts,
) -> Result<(), &'static str> {
    if let Some(old) = old {
        if (old.has_answer_check_notice() || new.has_answer_check_notice()) && old != new {
            return Err("a replacement cannot add, drop or change answer-check entry facts");
        }
    }
    Ok(())
}

fn bad_value(field: &'static str, why: &'static str) -> DecodeError {
    DecodeError::new(field, DecodeErrorKind::BadValue(why))
}
