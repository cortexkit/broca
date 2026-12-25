//! Asking the daemon what state a run's scope is in, and how long to wait for a better answer.
//!
//! Two answers can still change, and each has its own wait:
//! - the scope's owner hasn't synced since the daemon started. The wait is [`SCOPE_SYNC_HOLD`],
//!   and past it the answer is "can't tell";
//! - the scope has ended. Its owner may bring it back at a later epoch, seconds or minutes
//!   after a move of the session was called off or the daemon was updated. A run waits
//!   [`SCOPE_END_WAIT`] for that before it ends (llm-runner §9, `scope_end_wait`).

use super::*;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Weak;

/// How long the daemon must have said that a run's scope is gone, without another answer in
/// between, before the run may end for it.
pub const SCOPE_END_WAIT: Duration = Duration::from_secs(60);

/// Which answers of the daemon a reading waits out.
#[derive(Clone, Copy)]
pub(super) enum ScopeWait<'a> {
    /// None: one question, one answer.
    No,
    /// An owner that hasn't synced, inside [`SCOPE_SYNC_HOLD`]. An ended scope is reported at
    /// once: for work that isn't a run's, which can simply be asked for again.
    Unsynced,
    /// That, and an ended scope for [`SCOPE_END_WAIT`]. `guard` is the waiting run's: a drain
    /// of broca ends this wait too, though it never cuts a route open or a send short.
    UntilGone { guard: &'a ToolOpenGuard },
}

/// One question about a scope.
pub(super) struct ScopeQuestion<'a> {
    pub(super) scope: &'a SessionScope,
    /// Ends the reading at once: the session's close, linked with the run's cancel and stop
    /// when the reading is for a call not yet sent.
    pub(super) cancel: &'a CancellationToken,
    /// The caller's own end, when it has one; no wait outlasts it.
    pub(super) until: Option<Instant>,
    pub(super) wait: ScopeWait<'a>,
    /// The stamp of a route the run used before. A later epoch that names another agent
    /// isn't this run's scope come back, so it counts as an ended scope.
    pub(super) held: Option<&'a ScopeStamp>,
}

/// What the daemon says about a run's scope now.
pub(super) enum ScopeNow {
    /// Read against the epoch the scope was frozen at.
    Read(ScopeReading),
    /// Live at a later epoch that the run may follow ([`followable_later_epoch`]), under this
    /// stamp.
    Later(Box<ScopeStamp>),
    /// The wait was ended from outside before the answer could settle it.
    Stopped,
}

type Answer = Result<DescribedScope, String>;

/// The readings of one scope that are going on now. They share every answer, so that calls that
/// wait on one scope wait one minute together and ask the daemon one question at a time.
#[derive(Default)]
struct SharedAnswers {
    /// How many questions were asked so far, the one in flight included.
    asked: AtomicU64,
    /// Held while a question is in flight.
    last: tokio::sync::Mutex<LastAnswer>,
}

#[derive(Default)]
struct LastAnswer {
    answer: Option<Told>,
    /// Since when every answer has said that the scope is gone.
    gone_since: Option<Instant>,
}

/// What the daemon said, and when.
#[derive(Clone)]
struct Told {
    /// The question's number.
    number: u64,
    at: Instant,
    answer: Answer,
}

/// The scopes being read now. An entry lives as long as one of its readings does, so a later
/// run, or the same run after a restart, starts its wait afresh.
#[derive(Default)]
pub(super) struct ScopeReads(Mutex<Vec<(SessionScope, Weak<SharedAnswers>)>>);

impl ScopeReads {
    fn of(&self, scope: &SessionScope) -> Arc<SharedAnswers> {
        let mut reads = self.0.lock().unwrap();
        reads.retain(|(_, answers)| answers.strong_count() > 0);
        if let Some(answers) = reads
            .iter()
            .find(|(read, _)| read == scope)
            .and_then(|(_, answers)| answers.upgrade())
        {
            return answers;
        }
        let answers = Arc::new(SharedAnswers::default());
        reads.push((scope.clone(), Arc::downgrade(&answers)));
        answers
    }
}

impl SharedAnswers {
    /// The last answer, when another reading got one that is `fresh` enough for this one, else
    /// the answer to a question of its own. `gone` says whether an answer counts as "the scope is
    /// gone"; with that comes since when all of them did.
    async fn get(
        &self,
        fresh: impl Fn(&Told) -> bool,
        gone: impl Fn(&Answer) -> bool,
        ask: impl std::future::Future<Output = Answer>,
    ) -> (Told, Option<Instant>) {
        let mut last = self.last.lock().await;
        if let Some(told) = last.answer.as_ref().filter(|told| fresh(told)) {
            return (told.clone(), last.gone_since);
        }
        let number = self.asked.fetch_add(1, Ordering::SeqCst) + 1;
        let answer = ask.await;
        let at = Instant::now();
        last.gone_since = gone(&answer).then(|| last.gone_since.unwrap_or(at));
        let told = Told { number, at, answer };
        last.answer = Some(told.clone());
        (told, last.gone_since)
    }
}

/// Whether the wait for an ended scope counts `answer`'s time. Until an owner has synced after a
/// restart of the daemon, "ended" says only what the daemon remembers from before. An owner
/// that isn't configured will never sync.
fn time_counts(answer: &DescribedScope) -> bool {
    answer.owner_synced || !answer.owner_configured
}

impl SubcToolPlane {
    /// Ask the daemon, over broca's module connection, what state a scope is in now, and wait out
    /// the answers that `question.wait` names, with backoff.
    ///
    /// - An owner that hasn't synced is asked about again for [`SCOPE_SYNC_HOLD`]; past that,
    ///   the answer is "can't tell".
    /// - A scope that is gone is asked about again until the daemon has said so for
    ///   [`SCOPE_END_WAIT`]. Any answer that doesn't say so starts that time anew, and never
    ///   ends the wait by itself: while it can't be told, [`SCOPE_SYNC_HOLD`] bounds it, counted
    ///   from the first such answer. So a run is told that its scope is gone only once the daemon
    ///   has said it for the whole time.
    pub(super) async fn read_scope(&self, question: ScopeQuestion<'_>) -> ScopeNow {
        let ScopeQuestion {
            scope,
            cancel,
            until,
            wait,
            held,
        } = question;
        let cant_tell = |why: String| ScopeNow::Read(ScopeReading::Unverifiable(why));
        let Some(describer) = self.describer.lock().unwrap().clone() else {
            return cant_tell(
                "broca has no module connection to ask the daemon about the scope".into(),
            );
        };
        let owner = match owner_principal(scope) {
            Ok(owner) => owner,
            Err(detail) => return cant_tell(detail),
        };
        let later = |answer: &DescribedScope| {
            followable_later_epoch(scope, &owner, answer)
                .filter(|live| held.is_none_or(|held| same_agent(held, live)))
        };
        let gone = |answer: &Answer| {
            answer.as_ref().is_ok_and(|answer| {
                time_counts(answer)
                    && later(answer).is_none()
                    && matches!(
                        read_describe(scope.scope_epoch, answer),
                        ScopeReading::Gone { .. }
                    )
            })
        };
        let answers = self.scope_reads.of(scope);
        // The first answer must be to a question asked after this reading began: an earlier one may
        // tell of an older state. Later, readings that wait side by side share one question for
        // each pause.
        let asked_before = answers.asked.load(Ordering::SeqCst);
        let mut newer_than = None;
        let mut cant_tell_since = Some(Instant::now());
        let mut waits_for_gone = None;
        let mut attempt = 0u32;
        loop {
            // The drain ends only the wait for an ended scope, so it counts from the first
            // answer that says so.
            let stopped = async {
                tokio::select! {
                    _ = cancel.cancelled() => {}
                    _ = drained(waits_for_gone) => {}
                }
            };
            let fresh = |told: &Told| match newer_than {
                None => told.number > asked_before,
                Some(newer_than) => told.at >= newer_than,
            };
            let asking = answers.get(
                fresh,
                gone,
                describe_either_owner(&*describer, &owner, &scope.scope_ref),
            );
            let (told, gone_since) = tokio::select! {
                biased;
                _ = stopped => return ScopeNow::Stopped,
                told = asking => told,
            };
            let reading = match &told.answer {
                Ok(described) => match later(described) {
                    Some(live) => return ScopeNow::Later(Box::new(live)),
                    None => read_describe(scope.scope_epoch, described),
                },
                Err(error) => ScopeReading::Unverifiable(format!("scope.describe failed: {error}")),
            };
            let now = Instant::now();
            // What is left of the wait for an ended scope; `None` while the answer can't tell.
            let left = match (&reading, wait) {
                (ScopeReading::Live(_), _) => return ScopeNow::Read(reading),
                (ScopeReading::Gone { reason, .. }, ScopeWait::UntilGone { guard }) => {
                    if waits_for_gone.is_none() {
                        waits_for_gone = Some(guard);
                        tracing::info!(target: "broca.tool_routes", reason,
                            held_epoch = scope.scope_epoch,
                            "a run waits for its ended scope to come back at a later epoch");
                    }
                    match gone_since {
                        // Only an answer from after the whole time ends the wait.
                        Some(since) if told.at >= since + self.scope_end_wait => {
                            return ScopeNow::Read(reading)
                        }
                        Some(since) => {
                            cant_tell_since = None;
                            Some((since + self.scope_end_wait).saturating_duration_since(now))
                        }
                        None => None,
                    }
                }
                (ScopeReading::Gone { .. }, _) => return ScopeNow::Read(reading),
                (ScopeReading::Unverifiable(_), _) if waits_for_gone.is_none() => {
                    return ScopeNow::Read(reading)
                }
                (ScopeReading::Unverifiable(_) | ScopeReading::NotSynced, _) => None,
            };
            let left = match left {
                Some(left) => left,
                None => {
                    let since = *cant_tell_since.get_or_insert(now);
                    let left = (since + self.scope_sync_hold).saturating_duration_since(now);
                    if left.is_zero() || matches!(wait, ScopeWait::No) {
                        return cant_tell(match reading {
                            ScopeReading::Unverifiable(why) => why,
                            _ => "the scope's owner has not synced since the daemon started".into(),
                        });
                    }
                    left
                }
            };
            let left = match until {
                Some(until) => left.min(until.saturating_duration_since(now)),
                None => left,
            };
            if until.is_some_and(|until| until <= now) {
                return cant_tell(
                    "the caller's deadline passed while the scope was waited for".into(),
                );
            }
            attempt += 1;
            let pause = ROUTE_OPEN_RETRY_INTERVAL
                .saturating_mul(1 << attempt.min(5))
                .min(SCOPE_SYNC_HOLD_MAX_INTERVAL)
                .min(left);
            tokio::select! {
                _ = cancel.cancelled() => return ScopeNow::Stopped,
                _ = drained(waits_for_gone) => return ScopeNow::Stopped,
                _ = sleep(pause) => {}
            }
            newer_than = Some(Instant::now() - pause / 2);
        }
    }
}

/// The drain of the run that waits for its ended scope; never, while none does.
async fn drained(waiting: Option<&ToolOpenGuard>) {
    match waiting.and_then(ToolOpenGuard::drain_token) {
        Some(drain) => drain.cancelled().await,
        None => std::future::pending().await,
    }
}
