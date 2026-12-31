//! A cancellation seal is the durable withdrawal intent. A call closed because its run's scope
//! ended has none: its outbox row says that the withdrawal is owed, before the provider is asked.
//!
//! The SQLite outbox retains a call's registration even after intake pruning, and bounds retries: a
//! withdrawal whose provider keeps failing it is tried at most `MAX_ATTEMPTS` times while the
//! process runs, and once more, with the same budget, at each start. An attempt that never reached
//! the provider, because it is restarting or its route is gone, uses up none of them: the
//! withdrawal goes on for as long as the release of a held call does, ten minutes.
//! A provider answering `withdraw_pending` has accepted the withdrawal but can't yet confirm the
//! call stopped, so that withdrawal stays owed and is asked again, with no attempt limit, until the
//! provider answers it.
//!
//! A call that was closed because its run's scope ended can hardly be withdrawn right then: the
//! daemon opens no route under a scope that has ended. Its withdrawal stays owed when it is refused
//! for that, and is asked again when the chat next runs, which its owner can only do with the scope
//! live again, and at each start, until seven days after the scope's end.
//!
//! Each `drive` sends one attempt and returns; a retry waits in a task of its own, so neither a
//! run's end nor a recovery sweep waits out a retry delay.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use broca_core::tool_plane::{LateResultRegistration, ProviderHeldReply};
use cortexkit_role_tool_provider::withdraw::WithdrawVerdict;
use serde_json::{json, Value};

use crate::{
    held_slots::{release, HeldWithdrawal},
    late_results_store::LateResultsStore,
};

const MAX_ATTEMPTS: u32 = 3;
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(25);
/// How long a withdrawal waits for the ended scope of its call to be live again. The rebuild of a
/// lost database looks for owed withdrawals as far back.
const SCOPE_WAIT: Duration = crate::late_results_puller::REBUILD_WINDOW;
const RECOVERY_SESSIONS_PER_BATCH: usize = 4;
const RECOVERY_BATCH_INTERVAL: Duration = Duration::from_secs(3);
/// How often a sweep waiting for the deployment key checks whether it has loaded.
const KEY_WAIT_INTERVAL: Duration = Duration::from_millis(250);

/// What one attempt to withdraw a call came to: the verdict by the tool-provider caller policy, with
/// the raw answer, which is retained for unclassified replies and diagnostics rather than guessed
/// into a successful result. `Err` is the refusal of an attempt that never reached the provider and
/// may be made again.
pub type Withdrawal = Result<(WithdrawVerdict, Value), Value>;

#[async_trait]
pub trait WithdrawTransport: Send + Sync {
    async fn withdraw(&self, call: &LateResultRegistration, session_identity: bool) -> Withdrawal;

    async fn withdraw_with_reason(
        &self,
        call: &LateResultRegistration,
        session_identity: bool,
        _reason: Option<&str>,
    ) -> Withdrawal {
        self.withdraw(call, session_identity).await
    }
}

/// The attempts in a row that never reached the provider.
#[derive(Clone, Copy)]
struct Undelivered {
    since: tokio::time::Instant,
    attempts: u32,
}

/// The wait after the `attempt`th failed one: a second, doubling to a minute.
fn backoff_ms(attempt: u32) -> u64 {
    1_000 << attempt.saturating_sub(1).min(6)
}

pub struct HeldWithdrawals {
    /// This service, for the tasks that send a later retry.
    this: std::sync::Weak<HeldWithdrawals>,
    store: Arc<LateResultsStore>,
    transport: Arc<dyn WithdrawTransport>,
    /// The withdrawals being sent. A deletion that finds one here leaves it the identity it read
    /// before the session went.
    active: Mutex<HashMap<(String, String), Option<store::Identity>>>,
    /// Withdrawals waiting out a retry delay in their own task, which holds their identity.
    waiting: Mutex<HashSet<(String, String)>>,
    /// Withdrawals refused because the scope of their call has ended, which wait for their chat to
    /// run again, with how they name the session. The next start reads them from the outbox.
    scope_ended: Mutex<HashMap<(String, String), (LateResultRegistration, store::Identity)>>,
    health: Mutex<Value>,
    stopping: std::sync::OnceLock<tokio_util::sync::CancellationToken>,
    sweep: Mutex<SweepProgress>,
    store_runtime: std::sync::OnceLock<std::sync::Weak<crate::store_open::StoreRuntime>>,
    cancellation_memo: store::CancellationMemo,
    /// Where a sweep waits between its two reads of a session, for tests that land a write there.
    #[cfg(test)]
    between_reads: Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
    /// Held calls of sessions deleted in this process, by canonical module and call key. A
    /// deleted session's watch row can be gone, so the row alone can't refuse their release.
    deleted: Mutex<HashSet<(String, String)>>,
}

/// What one recovery sweep did, for its closing log line, and the last failure it met.
#[derive(Default)]
struct SweepTally {
    sessions_read: usize,
    rows_settled: usize,
    withdrawals_sent: u32,
    failure: Option<String>,
}

#[derive(Default)]
struct SweepProgress {
    running: bool,
    rows_remaining: usize,
}

impl HeldWithdrawals {
    pub fn new(store: Arc<LateResultsStore>, transport: Arc<dyn WithdrawTransport>) -> Arc<Self> {
        Arc::new_cyclic(|this| Self {
            this: this.clone(),
            store,
            transport,
            active: Mutex::default(),
            waiting: Mutex::default(),
            scope_ended: Mutex::default(),
            health: Mutex::new(json!({"failed": 0, "pending": 0, "scope_gone": 0})),
            stopping: std::sync::OnceLock::new(),
            sweep: Mutex::default(),
            store_runtime: std::sync::OnceLock::new(),
            cancellation_memo: store::CancellationMemo::default(),
            #[cfg(test)]
            between_reads: Mutex::default(),
            deleted: Mutex::default(),
        })
    }

    fn note_deleted(&self, module: &str, call_key: &str) {
        self.deleted.lock().expect("deleted held calls").insert((
            broca_protocol::canonical_module(module).to_owned(),
            call_key.to_owned(),
        ));
    }

    /// Makes each later sweep stop between its two reads of a session: it notifies the first
    /// returned `Notify` there, and goes on once the second is notified.
    #[cfg(test)]
    pub(crate) fn pause_sweep_between_reads(
        &self,
    ) -> (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>) {
        let pause = (Arc::default(), Arc::default());
        *self.between_reads.lock().expect("sweep pause") = Some(pause.clone());
        pause
    }

    #[cfg(test)]
    async fn between_reads(&self) {
        let pause = self.between_reads.lock().expect("sweep pause").clone();
        if let Some((reached, resume)) = pause {
            reached.notify_one();
            resume.notified().await;
        }
    }

    /// Read cancellation evidence from the session's own storage before withdrawing its call.
    pub fn with_store_runtime(&self, runtime: Arc<crate::store_open::StoreRuntime>) {
        let _ = self.store_runtime.set(Arc::downgrade(&runtime));
    }

    pub fn health(&self) -> Value {
        let mut health = self.health.lock().expect("withdrawal health").clone();
        let sweep = self.sweep.lock().expect("withdrawal sweep");
        health["sweep_running"] = json!(sweep.running);
        health["rows_remaining"] = json!(sweep.rows_remaining);
        health
    }

    pub fn bind_stopping_signal(&self, stopping: tokio_util::sync::CancellationToken) {
        let _ = self.stopping.set(stopping);
    }

    fn refresh_health(&self) {
        let details = |scope_gone, count| {
            if count == 0 {
                return Vec::new();
            }
            self.store
                .withdrawal_details(scope_gone)
                .unwrap_or_else(|error| vec![json!({"code": error})])
                .into_iter()
                .map(|body| json!({"code": body.get("code"), "answer": body.get("answer"), "reason": body.get("reason")}))
                .collect::<Vec<_>>()
        };
        let health = match self.store.withdrawal_counts() {
            Ok((watching, pending, failed, scope_gone)) => json!({
                "failed": failed, "pending": pending, "watching": watching,
                "failure_details": details(false, failed),
                "scope_gone": scope_gone,
                "scope_gone_details": details(true, scope_gone),
            }),
            Err(error) => json!({"error": error}),
        };
        *self.health.lock().expect("withdrawal health") = health;
    }

    /// Reconcile the seal-to-send crash gap, without opening a run or re-dispatching a call.
    pub async fn recover(&self) -> Result<(), String> {
        // The runtime's existing registration/feed snapshot discovers history first. A
        // never-held root must not open an extra SQLite read transaction for the outbox.
        if !self.store.has_held_history() {
            return Ok(());
        }
        let stopping = self
            .stopping
            .get()
            .ok_or("held withdrawal stop signal is not installed")?;
        if stopping.is_cancelled() {
            return Ok(());
        }
        {
            let mut sweep = self.sweep.lock().expect("withdrawal sweep");
            if sweep.running {
                return Ok(());
            }
            sweep.running = true;
        }
        let _sweep = SweepGuard(&self.sweep);
        let _memory = crate::startup_memory::Pass::HeldWithdrawalRecovery.start();
        let mut sessions: HashMap<_, Vec<_>> = HashMap::new();
        // A failed withdrawal is asked again once per start, with a fresh retry budget: what made
        // the provider refuse may be gone since (it restarted, was fixed, or its task ended), and
        // until it answers the row keeps the module's health degraded with nothing to clear it.
        // A withdrawal settled without a usable scope stays settled: one that a person's stop owed,
        // or one whose scope hasn't come back in `SCOPE_WAIT`. A provider's
        // withdraw_not_permitted refusal is also left out: the caller policy makes it final.
        for (call, state, attempts) in self.store.withdrawal_rows()? {
            if !matches!(state.as_str(), "scope_gone" | "not_permitted") {
                sessions
                    .entry(call.bind.clone())
                    .or_default()
                    .push((call, state, attempts));
            }
        }
        let mut sessions: Vec<_> = sessions.into_iter().collect();
        sessions.sort_by(|(a, _), (b, _)| a.session.cmp(&b.session));
        self.sweep.lock().expect("withdrawal sweep").rows_remaining =
            sessions.iter().map(|(_, rows)| rows.len()).sum();
        let started = std::time::Instant::now();
        let mut tally = SweepTally::default();
        // An encrypted session can't be read until the deployment key loads, which a start often
        // reaches the sweep before: such a session waits for the key rather than failing.
        let mut waiting = Vec::new();
        for (index, (bind, rows)) in sessions.into_iter().enumerate() {
            if stopping.is_cancelled() {
                break;
            }
            if index > 0 && index % RECOVERY_SESSIONS_PER_BATCH == 0 {
                tokio::select! {
                    biased;
                    _ = stopping.cancelled() => break,
                    _ = tokio::time::sleep(RECOVERY_BATCH_INTERVAL) => {}
                }
            }
            let runtime = self.store_runtime.get().and_then(std::sync::Weak::upgrade);
            // A head that can't be checked is left to the read below, which reports it.
            let wait = runtime.as_ref().is_some_and(|runtime| {
                runtime.holds(&bind).unwrap_or(false)
                    && !runtime.readable_now(&bind).unwrap_or(true)
            });
            if wait {
                waiting.push((bind, rows));
                continue;
            }
            self.sweep_session(runtime, bind, rows, &mut tally).await;
        }
        let runtime = self.store_runtime.get().and_then(std::sync::Weak::upgrade);
        if let (false, Some(runtime)) = (waiting.is_empty(), runtime) {
            while !runtime.key_loaded() && !stopping.is_cancelled() {
                tokio::select! {
                    biased;
                    _ = stopping.cancelled() => {}
                    _ = tokio::time::sleep(KEY_WAIT_INTERVAL) => {}
                }
            }
            for (bind, rows) in waiting {
                if stopping.is_cancelled() {
                    break;
                }
                self.sweep_session(Some(runtime.clone()), bind, rows, &mut tally)
                    .await;
            }
        }
        let SweepTally {
            sessions_read,
            rows_settled,
            withdrawals_sent,
            failure,
        } = tally;
        self.refresh_health();
        tracing::info!(target: "late_results", sessions_read, rows_settled, withdrawals_sent,
            elapsed_ms = started.elapsed().as_millis() as u64, "provider-held withdrawal recovery sweep finished");
        if let Some(error) = failure {
            self.health.lock().expect("withdrawal health")["error"] = json!(error);
            return Err(error);
        }
        Ok(())
    }

    /// Withdraws the owed calls of one session and retires the watches it no longer needs,
    /// adding what it did to `tally`. While no store is installed, the rows stay for a later
    /// sweep. A session no root keeps any more was deleted, and its rows are settled (see
    /// [`Self::settle_deleted`]).
    async fn sweep_session(
        &self,
        runtime: Option<Arc<crate::store_open::StoreRuntime>>,
        bind: broca_protocol::BindIdentity,
        rows: Vec<(LateResultRegistration, String, u32)>,
        tally: &mut SweepTally,
    ) {
        let address = broca_core::session_addr(&bind);
        let memory = crate::startup_memory::Pass::HeldWithdrawalRecovery.session(&address);
        let held = match runtime.as_ref().map(|runtime| runtime.holds(&bind)) {
            Some(Ok(held)) => Some(held),
            Some(Err(error)) => {
                tally.failure = Some(error.to_string());
                None
            }
            None => None,
        };
        if held == Some(false) {
            self.settle_deleted(&bind, &rows, tally);
        } else if let (Some(true), Some(runtime)) = (held, runtime) {
            tally.sessions_read += 1;
            let keys: Vec<String> = rows
                .iter()
                .map(|(call, _, _)| call.call_key.clone())
                .collect();
            // Every registered call gets a watch, and a call answered without a hold, or whose
            // run ended, never needs one; retiring those keeps the outbox from growing with every
            // call. Which watches are settled is read before whether each call was cancelled, so
            // the second read sees at least what the first saw. A run's end is its last record,
            // written with or after its held calls' terminals, so a call the first read finds
            // settled by its run's end is read with its final cancellation below. Read the other
            // way round, a cancel sealed between the two reads looked not cancelled and then
            // settled, and its watch was retired with no withdrawal ever sent.
            let settled = crate::late_results_puller::settled_watches(&runtime, &bind, &keys).await;
            #[cfg(test)]
            self.between_reads().await;
            // Whether each call was cancelled while held, from one read of the session's ledger
            // back to the oldest of their intents, rather than one read per call.
            let calls: Vec<_> = rows.iter().map(|(call, _, _)| call.clone()).collect();
            let identities = async {
                let owed = self.store.owed_after_scope_end(&calls)?;
                store::cancellation_identities(&self.cancellation_memo, &runtime, &calls, &owed)
                    .await
            };
            let mut identities = match identities.await {
                Ok(identities) => Some(identities),
                Err(error) => {
                    tally.failure = Some(error);
                    None
                }
            };
            // The calls that owe no withdrawal by this read. A call that owes one keeps its watch,
            // whatever the drive below managed: a drive already under way for it elsewhere records
            // its attempt on that watch. So does a call whose cancellation or plan can't be read
            // now: the watch is all that makes a later sweep ask again.
            let not_owed: HashSet<String> = identities
                .iter()
                .flatten()
                .filter(|(_, identity)| matches!(identity, Ok(None)))
                .map(|(key, _)| key.clone())
                .collect();
            for (call, state, attempts) in &rows {
                let attempts = if state == "failed" {
                    None
                } else {
                    Some(*attempts)
                };
                let known = identities
                    .as_mut()
                    .and_then(|identities| identities.remove(&call.call_key));
                match self.drive_with(call.clone(), attempts, known, None).await {
                    Ok(sent) => tally.withdrawals_sent += sent,
                    // Named, so a failure the sweep reports can be traced to its session.
                    Err(error) => {
                        tally.failure = Some(format!(
                            "{} (session {}, call {} of {})",
                            error, address, call.call_key, call.module
                        ));
                    }
                }
            }
            // A watch a withdrawal above already attempted stays. A call answered inline gives up
            // its registration too; a held one keeps it for intake, since its provider may still
            // send the result.
            if let Some(settled) = settled {
                let module = |key: &str| {
                    rows.iter()
                        .find(|(call, _, _)| call.call_key == key)
                        .map(|(call, _, _)| (call.module.clone(), key.to_owned()))
                };
                let (inline, held): (Vec<_>, Vec<_>) = settled
                    .into_iter()
                    .filter(|watch| watch.never_owed || not_owed.contains(&watch.call_key))
                    .partition(|watch| watch.inline);
                let inline: Vec<_> = inline.iter().filter_map(|w| module(&w.call_key)).collect();
                let held: Vec<_> = held.iter().filter_map(|w| module(&w.call_key)).collect();
                match self
                    .store
                    .remove_spent_calls(&inline)
                    .and_then(|inline| Ok(inline + self.store.retire_watches(&held)?))
                {
                    Ok(removed) => {
                        tally.rows_settled += removed;
                        self.cancellation_memo.forget_calls(
                            &bind,
                            inline.iter().chain(&held).map(|(_, key)| key.as_str()),
                        );
                    }
                    Err(error) => tally.failure = Some(error),
                }
            }
        } else {
            // No store is installed yet, or the session's root couldn't be read: its
            // cancellations can't be read, so the rows stay for a later sweep.
            tally.failure = Some(format!(
                "held withdrawals wait: no session store holds {}",
                address
            ));
        }
        self.sweep.lock().expect("withdrawal sweep").rows_remaining -= rows.len();
        drop(memory);
        tokio::task::yield_now().await;
    }

    /// Settles the `rows` of the session `bind`, which no root keeps any more: retention or an
    /// operator deleted it. Its calls can't take a result, and none can be withdrawn, since a
    /// withdrawal names the call's identity as the session's ledger recorded it. So the calls'
    /// registrations and unattempted watches go, and a withdrawal already attempted is recorded
    /// as failed with its scope ended, which health reports apart from failures that need
    /// attention. That includes a withdrawal the provider refused before the deletion: with the
    /// session gone no later start can ask it again, so left as it was it would keep health
    /// degraded for good. Before this, such rows stayed for a later sweep that could never read
    /// them, and every sweep reported the session as a failure.
    fn settle_deleted(
        &self,
        bind: &broca_protocol::BindIdentity,
        rows: &[(LateResultRegistration, String, u32)],
        tally: &mut SweepTally,
    ) {
        self.cancellation_memo
            .forget_calls(bind, rows.iter().map(|(call, _, _)| call.call_key.as_str()));
        for (call, _, _) in rows {
            self.note_deleted(&call.module, &call.call_key);
            self.scope_ended
                .lock()
                .expect("withdrawals without a scope")
                .remove(&(call.module.clone(), call.call_key.clone()));
        }
        let calls: Vec<_> = rows
            .iter()
            .map(|(call, _, _)| (call.module.clone(), call.call_key.clone()))
            .collect();
        let mut settled = match self.store.remove_spent_calls(&calls) {
            Ok(removed) => removed,
            Err(error) => {
                tally.failure = Some(error);
                return;
            }
        };
        let gone = json!({"code": "scope_ended", "message": "the call's session was deleted"});
        for (call, state, attempts) in rows {
            if state == "scope_gone" {
                continue;
            }
            // A row the removal above kept had a withdrawal attempted, or owed one since its run's
            // scope ended.
            match self.store.withdrawal_state(&call.module, &call.call_key) {
                Ok(Some(_)) => match self
                    .store
                    .record_withdrawal(call, "failed", *attempts, &gone)
                {
                    Ok(()) => settled += 1,
                    Err(error) => tally.failure = Some(error),
                },
                Ok(None) => {}
                Err(error) => tally.failure = Some(error),
            }
        }
        // Settling a deleted session's held calls is routine: retention deletes sessions every
        // day. A row that failed to settle becomes the sweep's failure, which health reports.
        tracing::info!(target: "late_results", session = %broca_core::session_addr(bind),
            calls = rows.len(), settled, "provider-held calls of a deleted session settled");
        tally.rows_settled += settled;
        self.refresh_health();
    }

    /// Send one attempt to withdraw `call`, counting on from `attempts` sent before, and return
    /// how many were sent. A retryable answer schedules the next attempt. `None` asks a failed
    /// withdrawal again with a fresh budget; otherwise a failed or done withdrawal is left as it
    /// is.
    async fn drive(
        &self,
        call: LateResultRegistration,
        attempts: Option<u32>,
    ) -> Result<u32, String> {
        self.drive_with(call, attempts, None, None).await
    }

    /// [`Self::drive`], with the call's cancellation identity already read when `known` holds it,
    /// and with the attempts just before this one that never reached the provider.
    async fn drive_with(
        &self,
        call: LateResultRegistration,
        attempts: Option<u32>,
        known: Option<Result<Option<store::Identity>, String>>,
        undelivered: Option<Undelivered>,
    ) -> Result<u32, String> {
        self.drive_telling(call, attempts, known, undelivered, None)
            .await
    }

    /// [`Self::drive_with`], telling `person_stopped` before the provider is asked that a person
    /// stopped the call.
    async fn drive_telling(
        &self,
        call: LateResultRegistration,
        attempts: Option<u32>,
        known: Option<Result<Option<store::Identity>, String>>,
        undelivered: Option<Undelivered>,
        person_stopped: Option<tokio::sync::oneshot::Sender<()>>,
    ) -> Result<u32, String> {
        let stopping = self
            .stopping
            .get()
            .ok_or("held withdrawal stop signal is not installed")?;
        if stopping.is_cancelled() {
            return Ok(0);
        }
        // A given answer that sends nothing settles here, before the call is claimed. A sweep
        // may have read the call before its cancel was sealed; holding the claim on that answer
        // would turn away the seal's own withdrawal, which finds the call claimed and leaves it.
        match &known {
            Some(Ok(None)) => return Ok(0),
            Some(Err(error)) => return Err(error.clone()),
            Some(Ok(Some(_))) | None => {}
        }
        let key = (call.module.clone(), call.call_key.clone());
        if self
            .waiting
            .lock()
            .expect("withdrawal waiting")
            .contains(&key)
        {
            return Ok(0);
        }
        {
            let mut active = self.active.lock().expect("withdrawal active");
            if let Some(identity) = active.get_mut(&key) {
                if let Some(Ok(Some(given))) = known {
                    *identity = Some(given);
                }
                return Ok(0);
            }
            active.insert(key.clone(), None);
        }
        self.scope_ended
            .lock()
            .expect("withdrawals without a scope")
            .remove(&key);
        let claim = Active {
            set: &self.active,
            key,
        };
        let Some((state, durable_attempts)) =
            self.store.withdrawal_state(&call.module, &call.call_key)?
        else {
            self.cancellation_memo.forget(&call);
            return Ok(0);
        };
        let retry_failed = attempts.is_none() && state == "failed";
        if state == "done" || (state == "failed" && !retry_failed) {
            self.cancellation_memo.forget(&call);
            return Ok(0);
        }
        let attempts = match attempts {
            Some(attempts) => attempts.max(durable_attempts),
            None if retry_failed => 0,
            None => durable_attempts,
        };
        // Live callers arrive only after sync. Recovery reads the same sealed log: an open
        // hold, a shutdown pause, or an interrupted restart is never a withdrawal intent.
        let identity = match known {
            Some(identity) => identity?,
            None => {
                let read = self.cancellation_identity(&call).await;
                // The session may have been deleted while it was read.
                match claim.given() {
                    Some(given) => Some(given),
                    None => read?,
                }
            }
        };
        let Some(identity) = identity else {
            return Ok(0);
        };
        if identity.reason.as_deref()
            == Some(cortexkit_role_llm_runner::run::cancel_reason::PERSON_STOPPED)
        {
            if let Some(tell) = person_stopped {
                let _ = tell.send(());
            }
        }
        if stopping.is_cancelled() {
            return Ok(0);
        }
        let attempts = attempts + 1;
        self.store
            .record_withdrawal(&call, "pending", attempts, &json!({"attempt": attempts}))?;
        self.refresh_health();
        // tool-provider 0.13.2 CONTRACT.md §5: stored answers are byte-identical for every
        // repeat. A crash after send but before recording its reply is safe.
        let reply = tokio::select! {
            biased;
            _ = stopping.cancelled() => return Ok(0),
            reply = tokio::time::timeout(ATTEMPT_TIMEOUT, self.transport.withdraw_with_reason(&call, identity.session_identity, identity.reason.as_deref())) => reply,
        };
        let (verdict, raw) = match reply {
            Ok(Ok(answered)) => answered,
            Ok(Err(refusal)) => {
                let attempts = attempts - 1;
                let now = tokio::time::Instant::now();
                let mut undelivered = undelivered.unwrap_or(Undelivered {
                    since: now,
                    attempts: 0,
                });
                undelivered.attempts += 1;
                let left = (undelivered.since + release::RETRY_BUDGET).duration_since(now);
                let state = if left.is_zero() { "failed" } else { "pending" };
                self.store
                    .record_withdrawal(&call, state, attempts, &refusal)?;
                self.refresh_health();
                if left.is_zero() {
                    self.cancellation_memo.forget(&call);
                } else {
                    let delay = Duration::from_millis(backoff_ms(undelivered.attempts))
                        .min(release::RETRY_CAP)
                        .min(left);
                    self.retry_later(
                        call,
                        attempts,
                        identity,
                        Some(undelivered),
                        delay,
                        stopping.clone(),
                    );
                }
                return Ok(0);
            }
            Err(_) => {
                let raw = json!({"code": "module_timeout", "message": "tool.withdraw timed out"});
                (
                    WithdrawVerdict::Retry(
                        serde_json::from_value(raw.clone()).expect("route error decodes"),
                    ),
                    raw,
                )
            }
        };
        let retry = match &verdict {
            // The provider still owes this withdrawal an answer (tool-provider 0.15.12 §5), so
            // it is asked again however many times it took.
            WithdrawVerdict::Retry(error)
                if error.code == cortexkit_role_tool_provider::errors::WITHDRAW_PENDING =>
            {
                Some(error)
            }
            WithdrawVerdict::Retry(error) if attempts < MAX_ATTEMPTS => Some(error),
            _ => None,
        };
        if let Some(error) = retry {
            self.store
                .record_withdrawal(&call, "pending", attempts, &raw)?;
            self.refresh_health();
            // The provider's delay hint, or a doubling backoff, within the contract's 1 to 60
            // second bounds.
            let delay = Duration::from_millis(
                cortexkit_role_tool_provider::errors::withdraw_retry_delay_ms(
                    error,
                    backoff_ms(attempts),
                ),
            );
            self.retry_later(call, attempts, identity, None, delay, stopping.clone());
            return Ok(1);
        }
        if self.scope_may_return(&call, &verdict)? {
            // Nothing was withdrawn and no attempt is used up: the next one starts afresh.
            self.store.record_withdrawal(&call, "pending", 0, &raw)?;
            self.cancellation_memo.forget(&call);
            let key = (call.module.clone(), call.call_key.clone());
            self.scope_ended
                .lock()
                .expect("withdrawals without a scope")
                .insert(key, (call, identity));
            self.refresh_health();
            return Ok(1);
        }
        let failed = matches!(verdict, WithdrawVerdict::Retry(_))
            || (identity.reason.as_deref()
                != Some(cortexkit_role_llm_runner::run::cancel_reason::PERSON_STOPPED)
                && (matches!(
                    verdict,
                    WithdrawVerdict::Terminal(_) | WithdrawVerdict::Unclassified(_)
                ) || raw.get("answer").and_then(Value::as_str) == Some("refused")));
        let state = if failed { "failed" } else { "done" };
        self.store.record_withdrawal(&call, state, attempts, &raw)?;
        self.cancellation_memo.forget(&call);
        self.refresh_health();
        Ok(1)
    }

    /// Whether `verdict` refuses `call` only because its scope isn't live, and the withdrawal is
    /// owed since that scope's end and no longer than [`SCOPE_WAIT`].
    fn scope_may_return(
        &self,
        call: &LateResultRegistration,
        verdict: &WithdrawVerdict,
    ) -> Result<bool, String> {
        let WithdrawVerdict::Terminal(refusal) = verdict else {
            return Ok(false);
        };
        if !matches!(refusal.code.as_str(), "scope_ended" | "scope_not_live") {
            return Ok(false);
        }
        let since = self.store.owed_since_scope_end(call)?;
        let now = crate::actor::epoch_ms();
        Ok(since
            .is_some_and(|since| u128::from(now.saturating_sub(since)) < SCOPE_WAIT.as_millis()))
    }

    /// Asks `call` again after `delay`, counting on from `attempts`, unless the module stops
    /// first. The call stays claimed while it waits, so nothing else sends it meanwhile. It asks
    /// with the identity of the attempt before, which is never read again: the session may be
    /// deleted by then.
    fn retry_later(
        &self,
        call: LateResultRegistration,
        attempts: u32,
        identity: store::Identity,
        undelivered: Option<Undelivered>,
        delay: Duration,
        stopping: tokio_util::sync::CancellationToken,
    ) {
        let Some(this) = self.this.upgrade() else {
            return;
        };
        let key = (call.module.clone(), call.call_key.clone());
        this.waiting
            .lock()
            .expect("withdrawal waiting")
            .insert(key.clone());
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = stopping.cancelled() => {}
                _ = tokio::time::sleep(delay) => {}
            }
            this.waiting
                .lock()
                .expect("withdrawal waiting")
                .remove(&key);
            if !stopping.is_cancelled() {
                let known = Some(Ok(Some(identity)));
                let asked = this.drive_with(call, Some(attempts), known, undelivered);
                if let Err(error) = asked.await {
                    this.health.lock().expect("withdrawal health")["error"] = json!(error);
                }
            } else {
                this.cancellation_memo.forget(&call);
            }
        });
    }

    /// Whether a withdrawal is being sent or waits to be asked again.
    #[cfg(test)]
    pub(crate) fn busy(&self) -> bool {
        !self.active.lock().expect("withdrawal active").is_empty()
            || !self.waiting.lock().expect("withdrawal waiting").is_empty()
    }

    /// Whether `call` was cancelled while held, or closed by the end of its run's scope, and if so
    /// whether its withdrawal names the session's identity. `None` when it wasn't, or the store
    /// doesn't hold it.
    async fn cancellation_identity(
        &self,
        call: &LateResultRegistration,
    ) -> Result<Option<store::Identity>, String> {
        let Some(runtime) = self.store_runtime.get().and_then(std::sync::Weak::upgrade) else {
            return Ok(None);
        };
        if !runtime
            .holds(&call.bind)
            .map_err(|error| error.to_string())?
        {
            self.cancellation_memo.forget(call);
            return Ok(None);
        }
        let owed = self
            .store
            .owed_after_scope_end(std::slice::from_ref(call))?;
        store::cancellation_identity(&self.cancellation_memo, &runtime, call, &owed).await
    }
}

mod store;

struct SweepGuard<'a>(&'a Mutex<SweepProgress>);

impl Drop for SweepGuard<'_> {
    fn drop(&mut self) {
        self.0.lock().expect("withdrawal sweep").running = false;
    }
}

impl HeldWithdrawals {
    /// One live attempt to withdraw `call`. A failure goes into the health as well.
    async fn withdraw_once(
        &self,
        call: LateResultRegistration,
        person_stopped: Option<tokio::sync::oneshot::Sender<()>>,
    ) -> Result<(), String> {
        let sent = self
            .drive_telling(call, Some(0), None, None, person_stopped)
            .await;
        if let Err(error) = &sent {
            self.health.lock().expect("withdrawal health")["error"] = json!(error);
        }
        sent.map(|_| ())
    }
}

struct Active<'a> {
    set: &'a Mutex<HashMap<(String, String), Option<store::Identity>>>,
    key: (String, String),
}

impl Active<'_> {
    /// The identity a deletion left for this attempt meanwhile.
    fn given(&self) -> Option<store::Identity> {
        let active = self.set.lock().expect("withdrawal active");
        active.get(&self.key).cloned().flatten()
    }
}

impl Drop for Active<'_> {
    fn drop(&mut self) {
        self.set
            .lock()
            .expect("withdrawal active")
            .remove(&self.key);
    }
}

#[async_trait]
impl crate::retention::WithdrawBeforeDelete for HeldWithdrawals {
    /// Sends one withdrawal for each of `calls` at once, each bounded by the attempt timeout,
    /// with the identity read from the session's plan before it is deleted. A call already
    /// withdrawn, or never registered here, is skipped. One the provider asks to ask again is
    /// retried later with that same identity, since the session can't be read any more. So is one
    /// that is being sent, or waits to be asked again, when the deletion comes.
    async fn withdraw_before_delete(&self, calls: Vec<crate::retention::HeldAtDeletion>) {
        for held in &calls {
            self.note_deleted(&held.module, &held.call_key);
        }
        let attempts = calls.into_iter().map(|held| async move {
            let call = match self.store.withdrawal_call(&held.module, &held.call_key) {
                Ok(Some(call)) => call,
                Ok(None) => return,
                Err(error) => {
                    self.health.lock().expect("withdrawal health")["error"] = json!(error);
                    return;
                }
            };
            let known = Some(Ok(Some(held.session_identity.into())));
            if let Err(error) = self.drive_with(call, None, known, None).await {
                self.health.lock().expect("withdrawal health")["error"] = json!(error);
            }
        });
        futures::future::join_all(attempts).await;
    }
}

#[async_trait]
impl HeldWithdrawal for HeldWithdrawals {
    fn release_allowed(&self, module: &str, call_key: &str) -> bool {
        let key = (
            broca_protocol::canonical_module(module).to_owned(),
            call_key.to_owned(),
        );
        !self
            .deleted
            .lock()
            .expect("deleted held calls")
            .contains(&key)
            && self
                .store
                .withdrawal_owns(module, call_key)
                .is_ok_and(|owns| !owns)
    }

    async fn withdraw(&self, reply: &ProviderHeldReply) -> Result<(), String> {
        let Some(call) = self.store.withdrawal_call(&reply.module, &reply.call_key)? else {
            return Ok(());
        };
        let Some(this) = self.this.upgrade() else {
            return self.withdraw_once(call, None).await;
        };
        // The answer to a person's Stop doesn't wait for the provider. The attempt itself reads
        // from the chat who stopped the call, because a deletion of the chat meanwhile can only
        // leave its identity to an attempt that is under way.
        let (tell, person_stopped) = tokio::sync::oneshot::channel();
        let attempt = tokio::spawn(async move { this.withdraw_once(call, Some(tell)).await });
        tokio::select! {
            biased;
            Ok(()) = person_stopped => Ok(()),
            result = attempt => result.unwrap_or_else(|error| Err(error.to_string())),
        }
    }

    async fn live_withdrawal_finished(&self, module: &str, call_key: &str, answer: Option<Value>) {
        let result = async {
            let Some(call) = self.store.withdrawal_call(module, call_key)? else {
                return Ok::<(), String>(());
            };
            if let Some(answer) = answer {
                self.store.record_withdrawal(&call, "done", 1, &answer)?;
                self.cancellation_memo.forget(&call);
                self.refresh_health();
            } else {
                self.drive(call, Some(0)).await?;
            }
            Ok(())
        }
        .await;
        if let Err(error) = result {
            self.health.lock().expect("withdrawal health")["error"] = json!(error);
        }
    }

    fn run_starts(&self, bind: &broca_protocol::BindIdentity) {
        let owed: Vec<_> = {
            let ended = self
                .scope_ended
                .lock()
                .expect("withdrawals without a scope");
            let of_chat = ended.values().filter(|(call, _)| call.bind == *bind);
            of_chat.cloned().collect()
        };
        for (call, identity) in owed {
            let Some(this) = self.this.upgrade() else {
                return;
            };
            tokio::spawn(async move {
                let known = Some(Ok(Some(identity)));
                if let Err(error) = this.drive_with(call, Some(0), known, None).await {
                    this.health.lock().expect("withdrawal health")["error"] = json!(error);
                }
            });
        }
    }

    async fn withdraw_after_scope_end(&self, reply: &ProviderHeldReply) -> Result<(), String> {
        let owed = self
            .store
            .owe_withdrawal_after_scope_end(&reply.module, &reply.call_key);
        if let Err(error) = owed.await {
            self.health.lock().expect("withdrawal health")["error"] = json!(error);
            return Err(error);
        }
        if let Some(this) = self.this.upgrade() {
            let reply = reply.clone();
            // `withdraw` puts its failure into the health itself.
            tokio::spawn(async move { this.withdraw(&reply).await });
        }
        Ok(())
    }
}

#[cfg(test)]
mod release_tests {
    use super::*;
    use crate::retention::{HeldAtDeletion, WithdrawBeforeDelete};

    struct NoWithdrawal;

    #[async_trait]
    impl WithdrawTransport for NoWithdrawal {
        async fn withdraw(&self, _: &LateResultRegistration, _: bool) -> Withdrawal {
            panic!("an unregistered call has no withdrawal to send")
        }
    }

    /// A deleted session's call may have no watch row left to refuse its release, so the
    /// deletion itself must.
    #[tokio::test]
    async fn a_deleted_sessions_held_call_is_never_released() {
        let root = broca_test_support::scratch_root().join("held-release-after-delete");
        broca_owner_only::create_dir_all(&root).unwrap();
        let store = Arc::new(LateResultsStore::open(&root.join("late-results.db")).unwrap());
        let withdrawals = HeldWithdrawals::new(store, Arc::new(NoWithdrawal));
        // A fresh store, as after its database was lost, has no withdrawal table yet.
        assert!(withdrawals.release_allowed("tools", "lineage:1"));
        withdrawals
            .withdraw_before_delete(vec![HeldAtDeletion {
                module: "tools".into(),
                call_key: "lineage:1".into(),
                session_identity: false,
            }])
            .await;
        assert!(!withdrawals.release_allowed("tools", "lineage:1"));
        assert!(withdrawals.release_allowed("tools", "lineage:2"));
    }
}
