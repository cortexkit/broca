//! Spending-question evidence and the writer's terminal attempt state.

use super::delivery::{Controller, PrepareError, Prepared};
use crate::late_results_store::spending::{End, SessionIdentity, Target, Withdrawal};
use broca_protocol::{json::Json, PauseReason, RunFinishReason, RunId};
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{BackendError, SessionBackend};
use broca_session_store::codec::Id128;
use broca_session_store::directory::DirectoryError;
use broca_session_store::idindex::IndexError;
use broca_session_store::record::{Pause, Record, RunEnd, SpendLimitPause, SpendLimitQuestion};
use broca_session_store::session::{Session, SessionError};
use std::sync::Arc;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Class {
    Transient,
    Permanent,
}

impl Class {
    pub(crate) fn for_error(error: &SessionError) -> Self {
        match error {
            SessionError::Backend(BackendError::Io(_))
            | SessionError::Directory(DirectoryError::Backend(BackendError::Io(_)))
            | SessionError::Index(IndexError::Backend(BackendError::Io(_))) => Self::Transient,
            _ => Self::Permanent,
        }
    }
}

#[derive(Clone)]
pub(crate) enum Question {
    /// Routing already asked, but the turn ended in the batch that started it.
    /// There is no pause to publish or to reconstruct on a retry.
    Opening(String),
    Known {
        evidence: Arc<SpendLimitPause>,
        /// Only a pause supplied by an unpublished batch is retained for another append.
        retained: Option<Arc<Pause>>,
    },
    Unread,
    Invalid,
}

impl Question {
    pub(crate) fn retained_pause(&self) -> Option<&Pause> {
        match self {
            Self::Known { retained, .. } => retained.as_deref(),
            Self::Opening(_) | Self::Unread | Self::Invalid => None,
        }
    }

    fn from_pause(pause: &Pause, in_batch: bool) -> Self {
        match pause.spend_limit.as_deref() {
            Some(evidence)
                if pause.reason == PauseReason::SpendLimit && !evidence.request_id.is_empty() =>
            {
                Self::Known {
                    evidence: Arc::new(evidence.clone()),
                    retained: in_batch.then(|| Arc::new(pause.clone())),
                }
            }
            _ => Self::Invalid,
        }
    }
}

pub(super) fn pause_card(evidence: &SpendLimitPause) -> (Target, &str) {
    let target = match evidence.question {
        SpendLimitQuestion::BudgetOwner => Target::BudgetOwner {
            module: "astrocyte".into(),
        },
        SpendLimitQuestion::RoutingAdmission | SpendLimitQuestion::RoutingContinuation { .. } => {
            Target::Routing
        }
    };
    (target, &evidence.request_id)
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Origin {
    Loop,
    FailedRun,
    Restart { recorded_resume: bool },
    AccountLimit,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct EndInputs<E = Json> {
    pub(crate) run: RunId,
    pub(crate) reason: RunFinishReason,
    pub(crate) interrupt_reason: Option<String>,
    pub(crate) error: Option<E>,
}

impl EndInputs {
    fn planned(run: RunId, end: &RunEnd) -> Self {
        Self {
            run,
            reason: end.reason,
            interrupt_reason: end.interrupt_reason.clone(),
            error: end.error.clone(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct Attempt {
    pub(crate) origin: Origin,
    pub(crate) end: EndInputs,
    pub(crate) question: Question,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Outcome {
    Refused(Class),
    NotWritten(Class),
    Uncertain,
}

pub(crate) struct Disposition {
    pub(crate) attempt: Attempt,
    pub(crate) outcome: Outcome,
}

#[derive(Default)]
pub(crate) struct State {
    pub(crate) disposition: Option<Disposition>,
    inherited: Option<Attempt>,
    blocked_this_dispatch: bool,
    // The driver owns withdrawal. The actor needs only the run ID to settle
    // a known reservation without asking again about the abandoned question.
    verified_end: Option<RunId>,
    #[cfg(test)]
    pub(crate) after_append_fault: Option<AfterAppendFault>,
}

impl State {
    pub(crate) fn begin_dispatch(&mut self) {
        self.verified_end = None;
        if self.disposition.as_ref().is_some_and(|disposition| {
            matches!(
                disposition.outcome,
                Outcome::Refused(Class::Transient) | Outcome::NotWritten(Class::Transient)
            )
        }) {
            self.inherited = self
                .disposition
                .take()
                .map(|disposition| disposition.attempt);
        }
        self.blocked_this_dispatch = false;
    }

    pub(crate) fn record(&mut self, attempt: Attempt, outcome: Outcome) {
        self.inherited = None;
        self.disposition = Some(Disposition { attempt, outcome });
        self.blocked_this_dispatch = true;
    }

    pub(crate) fn outcome(&self, run: &str) -> Option<Outcome> {
        self.disposition
            .as_ref()
            .filter(|d| d.attempt.end.run.0 == run)
            .map(|d| d.outcome)
    }

    /// No earlier run exists to close when the opening batch never committed.
    /// The caller still needs its admission reply. An uncertain append, however,
    /// must stay quarantined until the store has been reopened.
    pub(crate) fn unstarted(&mut self, run: &RunId) -> Option<Outcome> {
        let d = self.disposition.as_ref()?;
        if d.attempt.end.run != *run || !matches!(d.attempt.question, Question::Opening(_)) {
            return None;
        }
        let outcome = d.outcome;
        if outcome != Outcome::Uncertain {
            self.disposition = None;
            self.blocked_this_dispatch = false;
        }
        Some(outcome)
    }

    pub(crate) fn blocked(&self, run: &str) -> bool {
        self.outcome(run)
            .is_some_and(|outcome| self.blocked_this_dispatch || outcome == Outcome::Uncertain)
    }

    /// Proof for the actor that this dispatch synced the exact terminal it prepared.
    pub(crate) fn verified_end(&self, run: &RunId) -> bool {
        self.verified_end.as_ref() == Some(run)
    }

    pub(crate) async fn capture(
        &self,
        session: &Session<impl SessionBackend>,
        run: &RunId,
    ) -> Option<(Question, Option<Class>)> {
        let carried = self
            .disposition
            .as_ref()
            .map(|d| &d.attempt)
            .or(self.inherited.as_ref())
            .filter(|attempt| &attempt.end.run == run)
            .map(|attempt| &attempt.question);
        stored_question(session, &run.0, carried).await
    }

    pub(crate) fn applied(&mut self, records: &[Record]) {
        if self
            .disposition
            .as_ref()
            .is_some_and(|d| d.outcome == Outcome::Uncertain)
        {
            return;
        }
        let Some(attempt) = self
            .disposition
            .as_ref()
            .map(|d| &d.attempt)
            .or(self.inherited.as_ref())
        else {
            return;
        };
        let run = &attempt.end.run.0;
        let ended = records
            .iter()
            .any(|r| matches!(r, Record::RunEnd(end) if &end.run_id == run));
        let advanced = records.iter().any(|record| match record {
            Record::StepStart(start) => &start.run_id == run,
            Record::RunStart(start) => &start.run_id == run,
            Record::Resumed(resumed) => &resumed.run_id == run && !ended,
            _ => false,
        });
        if ended || advanced {
            self.disposition = None;
            self.inherited = None;
            self.blocked_this_dispatch = false;
        }
    }
}

/// A direct close-out captures its question before invoking the helper that builds its batch.
#[derive(Clone)]
pub(crate) struct Context {
    pub(crate) run: RunId,
    pub(crate) origin: Origin,
    pub(crate) question: Question,
}

pub(crate) struct Writer<'a> {
    pub(crate) controller: Arc<Controller>,
    pub(crate) storage_class: StorageClass,
    pub(crate) state: &'a mut State,
    pub(crate) carried: Option<Context>,
}

pub(crate) const REFUSAL: &str = "the spending question prevented the terminal write";

pub(crate) fn refusal() -> SessionError {
    SessionError::Backend(BackendError::Corrupt(REFUSAL))
}

pub(crate) struct Plan {
    attempt: Attempt,
    identity: Withdrawal,
    index: u64,
    expected: u64,
}

pub(crate) struct Pending {
    plan: Plan,
    token: Prepared,
    before: LogPosition,
}

#[derive(PartialEq, Eq)]
struct LogPosition {
    next: u64,
    open: (Id128, u64),
}

impl LogPosition {
    fn of(session: &Session<impl SessionBackend>) -> Self {
        Self {
            next: session.next_seq(),
            open: session.open_log(),
        }
    }

    fn proof(&self, after: &Self, poisoned: bool, class: Class) -> Option<LogNotWritten> {
        if poisoned || self != after {
            None
        } else {
            Some(LogNotWritten(class))
        }
    }
}

// This proves only that no record was published, not that no medium or head change was staged.
struct LogNotWritten(Class);

impl LogNotWritten {
    fn before_append(error: &SessionError) -> Self {
        Self(Class::for_error(error))
    }
}

fn end_position(next: u64, index: usize) -> Option<(u64, u64)> {
    let index = u64::try_from(index).ok()?;
    Some((index, next.checked_add(index)?))
}

impl Writer<'_> {
    pub(crate) async fn decide(
        &mut self,
        session: &Session<impl SessionBackend>,
        records: &[Record],
        synced: bool,
    ) -> Result<Option<Plan>, SessionError> {
        let ends = records
            .iter()
            .filter(|record| matches!(record, Record::RunEnd(_)))
            .count();
        for (index, record) in records.iter().enumerate() {
            let Record::RunEnd(end) = record else {
                continue;
            };
            let run = self
                .carried
                .as_ref()
                .map_or_else(|| RunId(end.run_id.clone()), |c| c.run.clone());
            let old = self
                .state
                .disposition
                .as_ref()
                .filter(|d| d.attempt.end.run == run);
            if self.state.blocked(&run.0) {
                return Err(refusal());
            }
            if end.error.as_ref().is_some_and(|error| {
                let error = error.parse();
                broca_protocol::SpendDeclined::detail_from_error(&error).is_some()
                    || (error["provider_code"] == broca_wire::ACCOUNT_SELECTION_FINAL
                        && error["cause"] == broca_protocol::error::SPENDING_PLACEMENT_CHANGED)
            }) {
                // A decline answers the card. A changed spending placement cannot identify
                // the owner of the previous question.
                continue;
            }
            let previous = old.map(|d| &d.attempt).or(self
                .state
                .inherited
                .as_ref()
                .filter(|a| a.end.run == run));
            let origin = self
                .carried
                .as_ref()
                .map(|c| c.origin)
                .or_else(|| previous.map(|a| a.origin))
                .unwrap_or(Origin::Loop);
            let carried = self
                .carried
                .as_ref()
                .map(|c| &c.question)
                .or_else(|| previous.map(|a| &a.question));
            let mismatched_run = self.carried.as_ref().is_some_and(|c| c.run.0 != end.run_id);
            let (question, class) = if mismatched_run {
                (
                    carried
                        .cloned()
                        .expect("a mismatched context carries a question"),
                    Some(Class::Permanent),
                )
            } else {
                let Some(decision) =
                    effective_question(session, records, index, end, carried).await
                else {
                    continue;
                };
                decision
            };
            let attempt = Attempt {
                origin,
                end: EndInputs::planned(run, end),
                question,
            };
            let Some((index, expected)) = end_position(session.next_seq(), index) else {
                return Err(self.refuse(attempt, Class::Permanent));
            };
            if !synced || ends != 1 {
                return Err(self.refuse(attempt, Class::Permanent));
            }
            if let Some(class) = class {
                return Err(self.refuse(attempt, class));
            }
            let (target, request_id) = match &attempt.question {
                Question::Opening(id) => (Target::Routing, id.clone()),
                Question::Known { evidence, .. } => {
                    let (target, request_id) = pause_card(evidence);
                    (target, request_id.to_owned())
                }
                Question::Unread | Question::Invalid => {
                    return Err(self.refuse(attempt, Class::Permanent));
                }
            };
            let head = session.head();
            let Ok(identity) = Withdrawal::new(
                SessionIdentity {
                    storage_class: self.storage_class,
                    address: session.address().clone(),
                    session_id: head.session_id,
                    incarnation: head.incarnation,
                },
                attempt.end.run.clone(),
                End::Run {
                    terminal_sequence: expected,
                },
                target,
                request_id,
            ) else {
                return Err(self.refuse(attempt, Class::Permanent));
            };
            return Ok(Some(Plan {
                attempt,
                identity,
                index,
                expected,
            }));
        }
        Ok(None)
    }

    fn refuse(&mut self, attempt: Attempt, class: Class) -> SessionError {
        self.state.record(attempt, Outcome::Refused(class));
        refusal()
    }

    pub(crate) fn failed_before_append(&mut self, plan: Option<Plan>, error: &SessionError) {
        if let Some(plan) = plan {
            let LogNotWritten(class) = LogNotWritten::before_append(error);
            self.state.record(plan.attempt, Outcome::NotWritten(class));
        }
    }

    pub(crate) async fn prepare(
        &mut self,
        session: &Session<impl SessionBackend>,
        plan: Plan,
    ) -> Result<Pending, SessionError> {
        match self.controller.prepare(plan.identity.clone()).await {
            Ok(token) => {
                // The trial's cut leaves a prepared row whose end was never written.
                #[cfg(all(debug_assertions, feature = "test-clock"))]
                if super::cut_here("prepare") {
                    std::future::pending::<()>().await;
                }
                Ok(Pending {
                    plan,
                    token,
                    before: LogPosition::of(session),
                })
            }
            Err(error) => {
                let class = match error {
                    PrepareError::Unavailable => Class::Transient,
                    PrepareError::InvalidRow => Class::Permanent,
                };
                Err(self.refuse(plan.attempt, class))
            }
        }
    }

    pub(crate) fn after_append(
        &mut self,
        session: &Session<impl SessionBackend>,
        records: &[Record],
        result: &Result<(u64, Vec<Record>), SessionError>,
        pending: Option<Pending>,
    ) {
        let Some(Pending {
            plan,
            token,
            before,
        }) = pending
        else {
            if result.is_ok() {
                self.state.applied(records);
            }
            return;
        };
        let observed = Observed::new(session, &plan, result);
        #[cfg(test)]
        let observed = if let Some(fault) = self.state.after_append_fault.take() {
            observed.make_uncertain(fault, &before, &plan)
        } else {
            observed
        };
        match observed.outcome(&plan, &before) {
            Some(outcome) => self.state.record(plan.attempt, outcome),
            None => {
                // The trial's cut leaves a synced end whose confirmation is lost.
                #[cfg(all(debug_assertions, feature = "test-clock"))]
                let lost = super::cut_here("confirm");
                #[cfg(not(all(debug_assertions, feature = "test-clock")))]
                let lost = false;
                if !lost {
                    token.confirm();
                }
                self.state.applied(records);
                self.state.verified_end = Some(plan.attempt.end.run);
            }
        }
        // Dropping `token` without confirming leaves the row for recovery.
    }
}

async fn effective_question(
    session: &Session<impl SessionBackend>,
    records: &[Record],
    index: usize,
    end: &RunEnd,
    carried: Option<&Question>,
) -> Option<(Question, Option<Class>)> {
    if let Some(Question::Invalid) = carried {
        return Some((Question::Invalid, Some(Class::Permanent)));
    }
    let prefix = &records[..index];
    // The opening decision is valid only for the fresh run that ends here. An
    // earlier start in the log, including a reused run ID, is not that proof.
    if let Some(id) = prefix.iter().find_map(|r| match r {
        Record::RunStart(start) if start.run_id == end.run_id => {
            start.abandoned_routing_admission()
        }
        _ => None,
    }) {
        // A cancelled start places the input at the end, so the input's facts
        // can follow RunEnd. The withdrawal still names RunEnd's own sequence.
        let valid = carried.is_none()
            && records[index + 1..].iter().all(|record| {
                matches!(record, Record::EntryFacts(facts) if facts.run_id.as_deref() == Some(end.run_id.as_str()))
            })
            && matches!(
                end.reason,
                RunFinishReason::Cancelled | RunFinishReason::Error
            )
            && prefix
                .iter()
                .filter(|r| matches!(r, Record::RunStart(_)))
                .count()
                == 1
            && !prefix.iter().any(|r| {
                matches!(
                    r,
                    Record::StepStart(_) | Record::Pause(_) | Record::Resumed(_)
                )
            });
        return Some((
            Question::Opening(id.to_owned()),
            (!valid).then_some(Class::Permanent),
        ));
    }
    let in_current_run = session
        .operations
        .run
        .as_ref()
        .is_some_and(|run| run.run_id == end.run_id && run.finished.is_none());
    let starts_here = prefix.iter().rev().find_map(|r| match r {
        Record::RunStart(start) => Some(start.run_id == end.run_id),
        _ => None,
    });
    if !starts_here.unwrap_or(in_current_run) && carried.is_none() {
        return None;
    }
    let (latest, reset) = prefix
        .iter()
        .rev()
        .find_map(|r| match r {
            Record::Pause(pause) if pause.run_id == end.run_id => Some((Some(pause), false)),
            Record::StepStart(_) | Record::RunStart(_) => Some((None, true)),
            // Resumed in a terminal batch records the close-out, not a live resume.
            _ => None,
        })
        .unwrap_or_default();
    if let Some(
        question @ Question::Known {
            retained: Some(retained),
            ..
        },
    ) = carried
    {
        let exact = latest == Some(retained.as_ref())
            && records
                .iter()
                .filter(|r| matches!(r, Record::Pause(pause) if pause == retained.as_ref()))
                .count()
                == 1;
        return Some((question.clone(), (!exact).then_some(Class::Permanent)));
    }
    if let Some(pause) = latest {
        return (pause.reason == PauseReason::SpendLimit)
            .then(|| (Question::from_pause(pause, true), None));
    }
    if reset {
        return None;
    }
    stored_question(session, &end.run_id, carried).await
}

async fn stored_question(
    session: &Session<impl SessionBackend>,
    run_id: &str,
    carried: Option<&Question>,
) -> Option<(Question, Option<Class>)> {
    if let Some(question @ (Question::Known { .. } | Question::Invalid)) = carried {
        return Some((
            question.clone(),
            matches!(question, Question::Invalid).then_some(Class::Permanent),
        ));
    }
    let still_paused =
        super::paused_run(&session.operations).is_some_and(|run| run.run_id == run_id);
    if !still_paused && carried.is_none() {
        return None;
    }
    Some(match session.newest_pause(run_id).await {
        Ok(Some((_, pause))) => {
            let question = Question::from_pause(&pause, false);
            let invalid = matches!(question, Question::Invalid);
            (question, invalid.then_some(Class::Permanent))
        }
        Ok(None) => (Question::Invalid, Some(Class::Permanent)),
        Err(error) => (Question::Unread, Some(Class::for_error(&error))),
    })
}

enum Observed {
    Error {
        after: LogPosition,
        poisoned: bool,
        class: Class,
    },
    Ok {
        first: u64,
        unsynced: bool,
        kept: Option<String>,
    },
}

impl Observed {
    fn new(
        session: &Session<impl SessionBackend>,
        plan: &Plan,
        result: &Result<(u64, Vec<Record>), SessionError>,
    ) -> Self {
        match result {
            Err(error) => Self::Error {
                after: LogPosition::of(session),
                poisoned: session.poisoned(),
                class: Class::for_error(error),
            },
            Ok((first, _)) => Self::Ok {
                first: *first,
                unsynced: session.unsynced(),
                kept: session.kept_from(plan.expected).and_then(|records| {
                    records.into_iter().find_map(|(seq, record)| match record {
                        Record::RunEnd(end) if seq == plan.expected => Some(end.run_id),
                        _ => None,
                    })
                }),
            },
        }
    }

    fn outcome(self, plan: &Plan, before: &LogPosition) -> Option<Outcome> {
        match self {
            Self::Ok {
                first,
                unsynced: false,
                kept: Some(kept),
            } if first.checked_add(plan.index) == Some(plan.expected)
                && kept == plan.attempt.end.run.0 =>
            {
                None
            }
            Self::Error {
                after,
                poisoned,
                class,
            } => Some(match before.proof(&after, poisoned, class) {
                Some(LogNotWritten(class)) => Outcome::NotWritten(class),
                None => Outcome::Uncertain,
            }),
            _ => Some(Outcome::Uncertain),
        }
    }
}

#[cfg(test)]
#[derive(Clone, Copy)]
pub(crate) enum AfterAppendFault {
    ChangedNextOnError,
    ChangedLogOnError,
    Unsynced,
    Misplaced,
    Missing,
    OtherRun,
}

#[cfg(test)]
impl Observed {
    fn make_uncertain(
        mut self,
        fault: AfterAppendFault,
        before: &LogPosition,
        plan: &Plan,
    ) -> Self {
        match (&mut self, fault) {
            (Self::Error { after, .. }, AfterAppendFault::ChangedNextOnError) => {
                after.next = before.next.wrapping_add(1);
            }
            (Self::Error { after, .. }, AfterAppendFault::ChangedLogOnError) => {
                after.open.1 = before.open.1.wrapping_add(1);
            }
            (Self::Ok { unsynced, .. }, AfterAppendFault::Unsynced) => *unsynced = true,
            (Self::Ok { first, .. }, AfterAppendFault::Misplaced) => {
                *first = (plan.expected - plan.index).wrapping_add(1);
            }
            (Self::Ok { kept, .. }, AfterAppendFault::Missing) => *kept = None,
            (Self::Ok { kept, .. }, AfterAppendFault::OtherRun) => {
                *kept = Some(format!("{}!", plan.attempt.end.run.0));
            }
            _ => panic!("the fault did not match the real append result"),
        }
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spending_terminal_position_cannot_wrap() {
        assert_eq!(end_position(u64::MAX - 2, 2), Some((2, u64::MAX)));
        assert_eq!(end_position(u64::MAX - 2, 3), None);
    }

    #[test]
    fn spending_terminal_classifies_typed_io_not_error_text() {
        let io = || BackendError::Io(std::io::Error::other("corrupt"));
        for error in [
            SessionError::Backend(io()),
            SessionError::Directory(DirectoryError::Backend(io())),
            SessionError::Index(IndexError::Backend(io())),
        ] {
            assert_eq!(Class::for_error(&error), Class::Transient);
        }
        for error in [
            SessionError::Backend(BackendError::Corrupt("I/O error")),
            SessionError::Directory(DirectoryError::Corrupt("I/O error".into())),
            SessionError::NotInMemory,
        ] {
            assert_eq!(Class::for_error(&error), Class::Permanent);
        }
    }
}
