//! Read the local inventory, preview the handoff, stage the chats or undo a
//! restore. Receiving a folder is not permission to install or replace a chat.

use std::io;
use std::path::Path;
use std::time::Duration;

use broca_records::session_storage::StorageClass;
use cortexkit_causes::{Cause, Causes, StaticCauseDefinition};
use cortexkit_restore::answer::{codes, Answer, AnswerResult, CountRow, ProgressStatus};
use cortexkit_restore::call::{Call, CallKind};
use cortexkit_restore::folder::DOCUMENT_NAME;
use cortexkit_restore::run::{Phase, RestoreRunReply};
use subc_client_rs::SubcConsumer;

use super::evidence::WorkProgress;
use super::handoff::{
    call_run, check_plan, destination, preflight_typed, request_place_answer, MODULE,
};
use super::{
    checks, exchange, place, undo, CheckError, CheckResult, CHAT_DELETION_UNFINISHED,
    CHAT_MOVED_SINCE, NEWER_RESTORE,
};

const UNKNOWN: CheckError = CheckError::Refused(codes::RUN_UNKNOWN);

pub const UNDO_MOVED: StaticCauseDefinition = StaticCauseDefinition::new(
    CHAT_MOVED_SINCE,
    "input",
    "A chat was moved to another computer or archived after the restore. Undo stopped to keep both copies.",
);
pub const UNDO_DELETION: StaticCauseDefinition = StaticCauseDefinition::new(
    CHAT_DELETION_UNFINISHED,
    "input",
    "A chat is still being deleted. Start Model Runner to finish deleting it, then try Undo again.",
);
pub const UNDO_NEWER_RESTORE: StaticCauseDefinition = StaticCauseDefinition::new(
    NEWER_RESTORE,
    "input",
    "A newer chat restore has already changed the chats on this computer. This restore can no longer be undone.",
);

fn staged_refusal(code: &'static str) -> Answer {
    let own = [UNDO_MOVED, UNDO_DELETION, UNDO_NEWER_RESTORE];
    if let Some(definition) = own.iter().find(|row| row.code == code) {
        let causes = Causes::new(vec![Cause::new(code, definition.group)]).expect("one cause");
        return Answer::refused(code, definition.about).with_causes(&causes);
    }
    let sentence = match code {
        codes::NO_DESTINATION => "The folder for the chats is not available.",
        codes::UPDATE_REQUIRED => "Update Model Runner before undoing the chat restore.",
        codes::IN_USE => "The chats are still open on this computer.",
        codes::PLAN_CHANGED => "The restore plan or its files have changed.",
        codes::RUN_UNKNOWN => "The service did not confirm this restore step.",
        codes::HERE_UNREADABLE => "The chat files on this computer could not be verified.",
        codes::NO_ROOM => "There is not enough space to undo the chat restore.",
        _ => "The chat restore could not be undone.",
    };
    Answer::refused(code, sentence)
}

pub(super) fn check_room(
    bytes: u64,
    available: u64,
    sentence: &'static str,
    shortage: &mut Option<Answer>,
) -> CheckResult<()> {
    if available < bytes {
        *shortage = Some(Answer::no_room(sentence, Some(bytes), Some(available)));
        return Err(CheckError::Refused(codes::NO_ROOM));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UndoOutcome {
    Completed,
    Staged,
}

impl UndoOutcome {
    pub fn into_answer(self) -> Answer {
        let message = match self {
            Self::Completed => "The chat restore was undone.",
            Self::Staged => "Model Runner will finish undoing the chat restore when it starts.",
        };
        let mut answer = Answer::new(AnswerResult::Undone, message);
        if self == Self::Staged {
            answer.extra.insert("pending_start".into(), true.into());
        }
        answer
    }
}

/// This inventory is not a reservation. The stopped operation must check
/// the actual names again under the writer lock.
fn here(state: &Path) -> CheckResult<Answer> {
    checks::check_here(state)?;
    Ok(Answer::new(
        AnswerResult::Nothing,
        "No chats will be deleted.",
    ))
}

pub async fn receive(
    call: &Call,
    timeout: Duration,
    at_ms: u64,
    progress: &mut (dyn FnMut(&ProgressStatus) -> io::Result<()> + Send),
) -> CheckResult<Answer> {
    if matches!(call.kind, CallKind::Here) && call.run.is_none() {
        let state = crate::state_root::resolve_state_root()
            .map_err(|_| CheckError::Refused(codes::NO_DESTINATION))?;
        return here(&state);
    }
    let run = call_run(call)?;
    let service = SubcConsumer::connect_default_local(Default::default())
        .await
        .map_err(|_| CheckError::NotFinished)?;
    from_service(call, at_ms, progress, || {
        request_place_answer(&service, run, timeout)
    })
    .await
}

/// Confirm the current Undo step. If Undo would move the active chat store,
/// save the decision for the next registered start instead of moving it now.
pub async fn stage_undo(
    call: &Call,
    timeout: Duration,
    progress: &mut (dyn FnMut(&ProgressStatus) -> io::Result<()> + Send),
) -> CheckResult<Answer> {
    let run = match call_run(call) {
        Ok(run) => run,
        Err(CheckError::Refused(code)) => return Ok(staged_refusal(code)),
        Err(error) => return Err(error),
    };
    if !call.is_undo() {
        return Ok(staged_refusal(codes::RUN_UNKNOWN));
    }
    let service = SubcConsumer::connect_default_local(Default::default())
        .await
        .map_err(|_| CheckError::NotFinished)?;
    staged_answer(
        call,
        progress,
        async || request_place_answer(&service, run, timeout).await,
        |root| fs2::available_space(root),
    )
    .await
}

pub(super) async fn staged_answer(
    call: &Call,
    progress: &mut (dyn FnMut(&ProgressStatus) -> io::Result<()> + Send),
    request: impl AsyncFnOnce() -> CheckResult<RestoreRunReply>,
    free: impl FnOnce(&Path) -> io::Result<u64>,
) -> CheckResult<Answer> {
    let mut shortage = None;
    let result = undo::with_room_check(
        undo::Mode::Stage,
        call,
        exchange::project_chats,
        progress,
        request,
        |root, bytes| {
            check_room(
                bytes,
                free(root)?,
                "There is not enough space to undo the chat restore.",
                &mut shortage,
            )
        },
    )
    .await;
    match result {
        Ok(outcome) => Ok(outcome.into_answer()),
        Err(CheckError::Refused(code)) => Ok(shortage.unwrap_or_else(|| staged_refusal(code))),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
pub(crate) async fn stage_undo_from_service(
    call: &Call,
    progress: &mut (dyn FnMut(&ProgressStatus) -> io::Result<()> + Send),
    request: impl AsyncFnOnce() -> CheckResult<RestoreRunReply>,
) -> CheckResult<UndoOutcome> {
    undo::with_answer(
        undo::Mode::Stage,
        call,
        exchange::project_chats,
        progress,
        request,
    )
    .await
}

pub(super) async fn from_service<F: std::future::Future<Output = CheckResult<RestoreRunReply>>>(
    call: &Call,
    at_ms: u64,
    progress: &mut (dyn FnMut(&ProgressStatus) -> io::Result<()> + Send),
    request: impl Fn() -> F,
) -> CheckResult<Answer> {
    // Undo must also work when the backup is gone or the installed chats can
    // no longer be read. Its evidence is the current step and the saved receipt.
    if call.is_undo() {
        let outcome = undo::with_answer(
            undo::Mode::Immediate,
            call,
            exchange::project_chats,
            progress,
            async || request().await,
        )
        .await?;
        return Ok(outcome.into_answer());
    }
    let reply = request().await?;
    confirmed(call, &reply, at_ms, progress, request, |root| {
        fs2::available_space(root)
    })
    .await
}

pub(super) async fn confirmed<F: std::future::Future<Output = CheckResult<RestoreRunReply>>>(
    call: &Call,
    reply: &RestoreRunReply,
    at_ms: u64,
    progress: &mut (dyn FnMut(&ProgressStatus) -> io::Result<()> + Send),
    confirm: impl FnOnce() -> F,
    free: impl FnOnce(&Path) -> io::Result<u64>,
) -> CheckResult<Answer> {
    let (plan, step) = reply
        .verify_step_for(call_run(call)?, MODULE)
        .map_err(|_| UNKNOWN)?;
    check_plan(plan)?;
    let state = destination(step).map_err(CheckError::Refused)?;
    let mut counter = WorkProgress::new("placing the restore", progress);
    let mut worked = |n| counter.advance(n);
    let checked = match (&call.kind, step.phase) {
        (CallKind::Here, Phase::Here) => return here(&state),
        (CallKind::Check { .. }, Phase::Check) => preflight_typed(call, reply)?,
        (CallKind::TakeOver { replace: false, .. }, Phase::Place) => {
            place::preflight(call, reply, &mut worked)?
        }
        _ => return Err(UNKNOWN),
    };
    let count = checked.checked.addresses.len() as u64;
    let mut answer = if step.phase == Phase::Check {
        let folder = step.folder.as_ref().ok_or(UNKNOWN)?;
        let size = std::fs::symlink_metadata(folder.join(DOCUMENT_NAME))?.len();
        let local = StorageClass::Durable.store_root(&state);
        let bytes = place::space_needed(&checked.source, size, &local)?;
        let mut answer = Answer::new(
            AnswerResult::WouldPlace,
            "The chat files passed the checks for this computer.",
        );
        answer.needs_bytes = Some(bytes);
        answer
    } else {
        let mut shortage = None;
        let space = |bytes| {
            check_room(
                bytes,
                free(&state)?,
                "There is not enough space to restore the chats.",
                &mut shortage,
            )
        };
        let result = place::commit_place(checked, at_ms, space, &mut worked, confirm).await;
        if let Some(shortage) = shortage {
            return Ok(shortage);
        }
        result?;
        let mut answer = Answer::new(
            AnswerResult::Placed,
            "The chat files are ready to be checked at startup.",
        );
        answer.undo = step.undo.clone();
        answer
    };
    answer.comes_back.push(CountRow::new("chats", count));
    Ok(answer)
}
