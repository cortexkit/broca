use broca_protocol::{ContentBlock, Message, Role};
use broca_session_store::placement::runner_notice;
use broca_session_store::record::{EntryFacts, Notice, Placement};
use cortexkit_role_compaction::read::{Entry, HostPart};

pub const ANSWER_CHECK_HOST_CODE: &str = "answer_check";

pub fn is_answer_check(notice: &Notice) -> bool {
    notice.answer_check == Some(true)
}

/// Gives only the matching stored reminder's prompt copy turn-scoped system authority.
pub(crate) fn project_answer_check(message: &mut Message, row: u64, facts: Option<&EntryFacts>) {
    let Some(position) = row.checked_sub(1) else {
        return;
    };
    if message.ordinal == Some(position)
        && facts.is_some_and(|facts| {
            facts.ordinal == row && facts.notice.as_deref().is_some_and(is_answer_check)
        })
        && message.role == Role::User
        && matches!(message.content.as_slice(), [ContentBlock::Text { .. }])
    {
        message.role = Role::System;
        message.turn_system = true;
    }
}

/// A reminder is not the session's original system text, even when it heads the window.
pub(crate) fn durable_system(first: Option<&Message>, facts: Option<&EntryFacts>) -> Vec<Message> {
    first
        .filter(|message| {
            !facts.is_some_and(|facts| {
                facts.notice.as_deref().is_some_and(is_answer_check)
                    && facts
                        .ordinal
                        .checked_sub(1)
                        .is_some_and(|at| message.ordinal == Some(at))
            })
        })
        .cloned()
        .into_iter()
        .collect()
}

pub(super) fn runner_notice_for(placement: Placement) -> Notice {
    let mut notice = runner_notice();
    notice.answer_check = (placement == Placement::AnswerCheck).then_some(true);
    notice
}

pub(super) fn mark_compaction_part(entry: &mut Entry) {
    // The store accepts exactly one text block for a reminder. Compaction identifies it
    // by its position in that message, without a message prefix.
    entry.host_parts = vec![HostPart::new("0").with_host_code(ANSWER_CHECK_HOST_CODE)];
}

#[cfg(test)]
mod tests {
    use broca_protocol::content::{ContentBlock, Message, Role};
    use broca_session_store::fold::{conversation::Conversation, operations::Operations};
    use broca_session_store::record::{Input, Record, StepStart, Stream};
    use broca_session_store::synthetic::{Runs, Shape};

    use super::*;
    use crate::entries::{with_facts, OpenCalls, Placing, Tags};

    #[test]
    fn answer_check_does_not_take_a_positional_announcement_or_use_budget_placement() {
        let run_id = "run";
        let mut runs = Runs::new(&Shape::production(0), 0);
        let mut start = runs.start(run_id);
        let mut finish = runs.finish(run_id, 1);
        finish.pop().unwrap();
        start.extend(finish);
        let mut conversation = Conversation::new(false);
        let mut operations = Operations::default();
        for (i, mut record) in start.into_iter().flatten().enumerate() {
            if let Record::StepStart(start) = &mut record {
                // The old step start names the transcript position the next input will take.
                start.mid = Some("m2".into());
            }
            match record.stream() {
                Stream::Transcript => conversation.apply(&record).unwrap(),
                Stream::Ledger => operations.apply_at(Some(i as u64 + 1), &record).unwrap(),
            }
        }

        for entries in [false, true] {
            let at = Placing {
                conversation: &conversation,
                first_seq: 10,
                prefix: "gtest",
                session: "session",
                tags: Tags {
                    entries,
                    ..Default::default()
                },
                view: None,
                operations: &operations,
                calls: &OpenCalls::default(),
                rich_ui: None,
                reply: &Default::default(),
                runner: None,
            };
            for placement in [Placement::AnswerCheck, Placement::BudgetNudge] {
                let check = placement == Placement::AnswerCheck;
                let input = Record::Input(Input {
                    run_id: run_id.into(),
                    placement,
                    message: Message::new(
                        Role::User,
                        vec![ContentBlock::Text {
                            text: "continue".into(),
                        }],
                    )
                    .into(),
                    written_at_ms: Some(11),
                    submission_id: None,
                    notice: None,
                    tags_v1: None,
                    receipt_seq: None,
                    pruned: Vec::new(),
                    media: Vec::new(),
                });
                let step = Record::StepStart(StepStart {
                    run_id: run_id.into(),
                    step_id: 2,
                    mid: None,
                    started_at_ms: None,
                    account_ref: None,
                    steers: Vec::new(),
                    answer_check: check.then_some(true),
                });
                let batch = with_facts(vec![input, step], &at).unwrap();
                let facts = if check {
                    let [Record::Input(_), Record::StepStart(start), Record::EntryFacts(facts)] =
                        &batch[..]
                    else {
                        panic!("the answer check places its facts after the step start")
                    };
                    assert_eq!(start.mid.as_deref(), Some("gtest.11"));
                    assert_eq!(facts.mid, "gtest.12");
                    facts
                } else {
                    let [Record::Input(_), Record::EntryFacts(facts), Record::StepStart(_)] =
                        &batch[..]
                    else {
                        panic!("the budget nudge places its facts before the step start")
                    };
                    assert_eq!(facts.mid, "m2");
                    facts
                };
                assert_eq!(facts.ordinal, 3);
                assert_eq!(facts.notice.is_some(), entries || check);
                assert_eq!(facts.notice.as_deref().is_some_and(is_answer_check), check);
                assert!(facts.sender.is_none() && facts.delivery_mode.is_none());
            }
        }
    }
}
