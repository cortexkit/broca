use broca_protocol::RunFinishReason;
use broca_session_store::fold::operations::{Operations, Pending};
use broca_session_store::record::{Placement, Record};

/// A pending opted-in send with a saved question, identified by the fresh start's own IDs.
pub(crate) fn pending_account_send<'a>(
    operations: &'a Operations,
    run_id: &str,
    submission_id: Option<&str>,
    send_id: Option<&str>,
) -> Option<&'a Pending> {
    let submission_id = submission_id?;
    if submission_id.strip_prefix("sub-") != Some(run_id) {
        return None;
    }
    let mut same_submission = operations
        .queue
        .iter()
        .filter(|pending| pending.submission_id == submission_id);
    let pending = same_submission.next()?;
    (same_submission.next().is_none()
        && pending.wait_for_account == Some(true)
        && pending.send_id.as_deref() == send_id
        && pending.account_question.is_some())
    .then_some(pending)
}

/// This end closes a blocked start, not a turn that could have made calls. Leave any interrupted
/// earlier turn alone. Check the batch before looking at the queue so normal ends never scan it.
pub(super) fn cancelled_before_work(batch: &[Record], operations: &Operations) -> bool {
    let Some((Record::RunEnd(end), before_end)) = batch.split_last() else {
        return false;
    };
    if end.reason != RunFinishReason::Cancelled {
        return false;
    }
    let (start, between) = match before_end {
        [Record::RunStart(start), between @ ..]
        | [Record::SetupStub(_), Record::RunStart(start), between @ ..] => (start, between),
        _ => return false,
    };
    end.run_id == start.run_id
        && start.seeded.is_none()
        && start.auth_selection.is_none()
        && start
            .origin
            .as_ref()
            .and_then(|origin| origin["kind"].as_str())
            == Some("fresh")
        && between.iter().all(|record| match record {
            Record::Input(input) => {
                input.placement == Placement::RunInput && input.run_id == start.run_id
            }
            Record::RefreshApplied(_)
            | Record::PlanNotes(_)
            | Record::CompactionEnrolled(_)
            | Record::Retention(_) => true,
            _ => false,
        })
        && pending_account_send(
            operations,
            &start.run_id,
            start.submission_id.as_deref(),
            start.send_id.as_deref(),
        )
        .is_some()
}
