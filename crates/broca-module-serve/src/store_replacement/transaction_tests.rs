use std::cell::RefCell;
use std::io;
use std::path::Path;

use cortexkit_restore::answer::{codes, Answer, AnswerResult, ProgressStatus};
use cortexkit_restore::call::Call;
use cortexkit_restore::run::RestoreRunReply;

use super::command::{self, UndoOutcome};
use super::{CheckError, CheckResult};

mod chats;
mod cuts;
mod floors;
mod progress;
mod refusals;
#[cfg(all(feature = "test-clock", target_os = "linux"))]
#[path = "../restore_outcome_tests.rs"]
mod restore_outcome_tests;
mod rig;
mod send_exchange;
mod start_checks;
mod startup_receipts;

const STOP: CheckError = CheckError::NotFinished;

pub(super) async fn receive_reply(
    call: &Call,
    at_ms: u64,
    progress: &mut (dyn FnMut(&ProgressStatus) -> io::Result<()> + Send),
    mut request: impl AsyncFnMut() -> CheckResult<RestoreRunReply>,
) -> CheckResult<Answer> {
    command::receive_with(
        call,
        None,
        at_ms,
        progress,
        async { Ok(()) },
        async |_, _| request().await,
        |root| fs2::available_space(root),
    )
    .await
}

pub(super) async fn receive_undo(
    call: &Call,
    progress: &mut (dyn FnMut(&ProgressStatus) -> io::Result<()> + Send),
    request: impl AsyncFnOnce() -> CheckResult<RestoreRunReply>,
) -> CheckResult<UndoOutcome> {
    let mut request = Some(request);
    let answer = receive_reply(call, 0, progress, async || {
        (request.take().expect("Undo must confirm exactly once"))().await
    })
    .await?;
    if answer.result == AnswerResult::Refused {
        let code = [
            codes::HERE_UNREADABLE,
            codes::IN_USE,
            codes::NO_DESTINATION,
            codes::NO_ROOM,
            codes::PLAN_CHANGED,
            codes::RUN_UNKNOWN,
            codes::UPDATE_REQUIRED,
            super::CHAT_DELETION_UNFINISHED,
            super::CHAT_MOVED_SINCE,
            super::NEWER_RESTORE,
        ]
        .into_iter()
        .find(|code| *code == answer.code)
        .unwrap_or_else(|| panic!("unexpected Undo refusal: {answer:?}"));
        return Err(CheckError::Refused(code));
    }
    assert_eq!(answer.result, AnswerResult::Undone);
    match answer.extra.get("pending_start") {
        None => Ok(UndoOutcome::Completed),
        Some(serde_json::Value::Bool(true)) => Ok(UndoOutcome::Staged),
        other => panic!("unexpected pending_start: {other:?}"),
    }
}

pub(super) const RESOLVE_SERVICE_FOLDER: &str = "resolve service folder";
pub(super) const CONFIRM_RESTORE_STEP: &str = "confirm restore step";
pub(super) const REQUEST_PREPARATION_KEYS: &str = "request restore preparation keys";
pub(super) const READ_OUTGOING_LEDGER: &str = "read outgoing chat ledger";
pub(super) const AFTER_SEND_CHECKPOINT_PUBLICATION: &str = "after send checkpoint publication";
pub(super) const PROBE_RETURN_NAME: &str = "probe return name";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Boundary {
    Step(&'static str),
    Record(&'static str, &'static str),
}

type Observer = Box<dyn FnMut(Boundary, Option<&Path>) -> CheckResult<()>>;
thread_local! {
    static OBSERVER: RefCell<Option<Observer>> = const { RefCell::new(None) };
}

pub(super) struct ScopedObserver;

impl Drop for ScopedObserver {
    fn drop(&mut self) {
        OBSERVER.take();
    }
}

pub(super) fn observe(
    observer: impl FnMut(Boundary, Option<&Path>) -> CheckResult<()> + 'static,
) -> ScopedObserver {
    assert!(OBSERVER.replace(Some(Box::new(observer))).is_none());
    ScopedObserver
}

fn emit(event: Boundary, path: Option<&Path>) -> CheckResult<()> {
    OBSERVER.with_borrow_mut(|observer| observer.as_mut().map_or(Ok(()), |call| call(event, path)))
}

pub(super) fn at(step: &'static str) -> CheckResult<()> {
    emit(Boundary::Step(step), None)
}

#[cfg(feature = "test-clock")]
fn test_time(root: &Path, now_ms: u64) -> u64 {
    std::fs::write(
        root.join("test-clock"),
        serde_json::json!({"now_ms": now_ms}).to_string(),
    )
    .unwrap();
    let time = broca_core::Clock::for_state_root(root).unwrap().now_ms();
    assert_eq!(time, now_ms);
    time
}

pub(super) fn return_sync(step: &'static str, path: &Path) -> CheckResult<()> {
    emit(Boundary::Step(step), Some(path))
}

pub(super) fn probe_return_name(path: &Path) -> CheckResult<()> {
    emit(Boundary::Step(PROBE_RETURN_NAME), Some(path))
}

pub(super) fn record(stage: &'static str, name: &str, path: &Path) -> CheckResult<()> {
    use super::evidence::kept_return::NAME as KEPT_RECORD;
    use super::evidence::return_record::RETURN_NAME;
    use super::evidence::send_pointer::NAME as SEND_POINTER;
    use super::evidence::{JOURNAL_NAME, RECEIPT_NAME};
    let name = match name {
        JOURNAL_NAME => JOURNAL_NAME,
        RECEIPT_NAME => RECEIPT_NAME,
        RETURN_NAME => RETURN_NAME,
        SEND_POINTER => SEND_POINTER,
        KEPT_RECORD => KEPT_RECORD,
        _ => return Ok(()),
    };
    emit(Boundary::Record(stage, name), Some(path))
}

pub(super) fn temporary(stage: &'static str, path: &Path) -> CheckResult<()> {
    use super::evidence::kept_return::{NAME as KEPT_RECORD, TEMP as KEPT_TEMP};
    use super::evidence::return_record::{RETURN_NAME, RETURN_TEMP};
    use super::evidence::send_pointer::{NAME as SEND_POINTER, TEMP as SEND_POINTER_TEMP};
    use super::evidence::{RECEIPT_NAME, RECEIPT_TEMP, SENTINEL_NAME, SENTINEL_TEMP};
    let name = match path.file_name().and_then(|name| name.to_str()) {
        Some(RETURN_TEMP) => RETURN_NAME,
        Some(RECEIPT_TEMP) => RECEIPT_NAME,
        Some(SENTINEL_TEMP) => SENTINEL_NAME,
        Some(SEND_POINTER_TEMP) => SEND_POINTER,
        Some(KEPT_TEMP) => KEPT_RECORD,
        _ => return Ok(()),
    };
    emit(Boundary::Record(stage, name), Some(path))
}

fn cut_at(step: &'static str) -> ScopedObserver {
    observe(move |at, _| {
        if at == Boundary::Step(step) {
            Err(STOP)
        } else {
            Ok(())
        }
    })
}
