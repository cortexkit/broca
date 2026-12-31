//! Where a provider-held call waits for its late result, and how a pulled result reaches it.
//!
//! A held call's tool already ran (or is running inside its provider). Its answer arrives later
//! as a `late_results` entry, and that entry IS the call's result: broca never sends the call to
//! the provider again. The session's batch owns the call's terminal, including recovery when
//! continuation admission is refused:
//!
//! 1. The puller maps the entry and sends it with its identity to the session actor.
//! 2. The actor can save it durably without waking a frozen batch, or deposit it here for an
//!    unfrozen batch. A live batch takes the deposit where it waits, also while other calls of
//!    its step still run; a parked batch resumes into its original wait.
//! 3. The batch writes the result as the call's `ToolResult`, at the position a synchronous
//!    reply would have taken, and syncs it. Only then is the deposit answered as delivered, so
//!    only then may the provider's entry be acknowledged.
//!    If continuation is refused, the idle actor records the deposited answer and seals the
//!    batch instead; model admission is not a prerequisite for retaining the provider's result.
//!
//! A result's pictures and other files wait here with it, decoded. The batch that takes the result
//! hands them to its chat, which stores them before the record that names them. The slot keeps its
//! own copy until then, because a batch that stops before that write takes nothing with it.
//!
//! A deposit nobody takes in time is answered as not delivered and stays in place. The entry
//! is not acknowledged, so the next pull hands it over again, and a later resume still finds
//! this deposit.
//!
//! The run can end between the intake's read of the session and the deposit, or before its batch
//! takes the deposit. The call then has its terminal, written with the run's end, and no batch
//! will look in the slot again. The session's actor says so (`settle_ended_calls`), which
//! empties the slot and lets the delivery go on to the feed's next entry.
//!
//! A paused run can fail to go on, for example because its chat's plan can't be read. The actor then
//! lets go of whoever waits on a deposit (`results_not_taken`): one chat must not hold up the
//! results of every other chat from that provider.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use broca_core::tool_plane::{
    BatchCtx, DispatchResult, HeldRelease, LateResultRegistration, ProviderHeldLifecycle,
    ProviderHeldReply,
};
use broca_core::UncutResult;
use broca_protocol::{BindIdentity, ToolCall, ToolCallId, ToolResult};
use cortexkit_role_tool_provider::late_results::LateEntry;
use tokio::sync::{oneshot, Notify};

use crate::late_results_puller::{
    HeldDelivery, HeldDeliveryOutcome, LateAnswer, NoticeOutcome, YieldedCall,
};

pub(crate) mod release;
pub use release::{HeldReleaseTransport, HeldReleases};

/// One held call's waiting slot.
#[derive(Default)]
struct Slot {
    /// The key the held record names. A deposit answers only the call that carried this key.
    call_key: Option<String>,
    /// Only retries of this entry can attach to its terminal barrier.
    intake: Option<SlotIntake>,
    /// The late result, once deposited. Kept until the batch has synced it, so a batch that
    /// paused before taking it finds it again when it resumes.
    result: Option<UncutResult>,
    taken: bool,
    /// Wakes a waiting batch when a result is deposited.
    arrived: Arc<Notify>,
    /// Answered once the call's terminal is durable: the one the batch wrote from this result, or
    /// the one the call already had.
    delivered: Vec<oneshot::Sender<()>>,
}

struct SlotIntake {
    event_id: String,
    run_id: String,
    batch_id: String,
}

/// Every held call's waiting slot in this process, keyed by session and call.
///
/// Within a session only one batch is open at a time, and a batch refuses a repeated
/// `tool_call_id`, so the pair names one held call.
#[derive(Default)]
pub struct HeldSlots {
    slots: Mutex<HashMap<(BindIdentity, ToolCallId), Slot>>,
    /// Told the provider module each time a batch starts waiting on a held call, or syncs a
    /// call that module handed back, so that module's puller runs while the call waits or its
    /// own terminal is owed.
    on_hold: std::sync::OnceLock<OnHold>,
    withdrawals: std::sync::OnceLock<Arc<dyn HeldWithdrawal>>,
    releases: std::sync::OnceLock<Arc<HeldReleases>>,
}

#[async_trait]
pub trait HeldWithdrawal: Send + Sync {
    /// Withdraws a held call that a cancel closed, once the run's records show it.
    async fn withdraw(&self, call: &ProviderHeldReply) -> Result<(), String>;

    async fn live_withdrawal_finished(
        &self,
        _module: &str,
        _call_key: &str,
        _answer: Option<serde_json::Value>,
    ) {
    }

    /// Withdraws a held call that was closed because its run's scope ended. Returns once the
    /// withdrawal is kept as owed; the provider is asked meanwhile.
    async fn withdraw_after_scope_end(&self, call: &ProviderHeldReply) -> Result<(), String>;

    /// A run of the chat `bind` starts, so its scope is live: asks again, without waiting for the
    /// answers, for the withdrawals that were refused because the chat's scope had ended.
    fn run_starts(&self, _bind: &BindIdentity) {}

    fn release_allowed(&self, _module: &str, _call_key: &str) -> bool {
        true
    }
}

type OnHold = Box<dyn Fn(&str) + Send + Sync>;

impl HeldSlots {
    pub fn with_releases(&self, releases: Arc<HeldReleases>) {
        let _ = self.releases.set(releases);
    }

    pub fn with_withdrawals(&self, withdrawals: Arc<dyn HeldWithdrawal>) {
        let _ = self.withdrawals.set(withdrawals);
    }
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Install what to do when a batch starts waiting on a call held by a module, or syncs a
    /// call the module handed back: start that module's puller. Installed once; a later call is
    /// ignored.
    pub fn on_hold(&self, hook: impl Fn(&str) + Send + Sync + 'static) {
        let _ = self.on_hold.set(Box::new(hook));
    }

    /// Hand `result` to the held call `tool_call_id` of `session`, which carried `call_key`.
    /// The receiver resolves once the run's batch has synced it as the call's terminal.
    pub fn deposit(
        &self,
        session: &BindIdentity,
        tool_call_id: &ToolCallId,
        call_key: &str,
        result: impl Into<UncutResult>,
    ) -> oneshot::Receiver<()> {
        let (tx, rx) = oneshot::channel();
        let mut slots = self.slots.lock().expect("held slots");
        let slot = slots
            .entry((session.clone(), tool_call_id.clone()))
            .or_default();
        slot.call_key = Some(call_key.to_owned());
        slot.result = Some(result.into());
        slot.intake = None;
        slot.taken = false;
        self.notify_deposit(session, call_key, slot, tx);
        rx
    }

    pub(crate) fn deposit_entry(
        &self,
        registration: &LateResultRegistration,
        tool_call_id: &ToolCallId,
        (run_id, batch_id): (&str, &str),
        event_id: String,
        result: UncutResult,
    ) -> Result<oneshot::Receiver<()>, String> {
        let mut slots = self.slots.lock().expect("held slots");
        let slot = slots
            .entry((registration.bind.clone(), tool_call_id.clone()))
            .or_default();
        if slot
            .call_key
            .as_ref()
            .is_some_and(|old| old != &registration.call_key)
        {
            // The actor verified a new live call. Keep its waiter's Notify, but do not attach
            // an earlier call's waiters to the new terminal when the model reused the ID.
            slot.delivered.clear();
            slot.result = None;
            slot.taken = false;
        }
        if slot.result.is_some() {
            if !slot
                .intake
                .as_ref()
                .is_some_and(|intake| intake.event_id == event_id)
            {
                return Err("a different late result is still awaiting a durable decision".into());
            }
        } else {
            slot.call_key = Some(registration.call_key.clone());
            slot.intake = Some(SlotIntake {
                event_id,
                run_id: run_id.to_owned(),
                batch_id: batch_id.to_owned(),
            });
            slot.result = Some(result);
        }
        let (tx, rx) = oneshot::channel();
        self.notify_deposit(&registration.bind, &registration.call_key, slot, tx);
        Ok(rx)
    }

    fn notify_deposit(
        &self,
        session: &BindIdentity,
        call_key: &str,
        slot: &mut Slot,
        tx: oneshot::Sender<()>,
    ) {
        // A redelivery whose earlier waiter gave up left that waiter's sender behind; nobody
        // can hear it any more, and a result redelivered on every pull would otherwise add one
        // per pull for as long as the run can't take it.
        slot.delivered.retain(|waiter| !waiter.is_closed());
        slot.delivered.push(tx);
        if let Some(releases) = self.releases.get() {
            releases.settle(|call| call.call.bind == *session && call.call.call_key == call_key);
        }
        slot.arrived.notify_waiters();
    }

    pub(crate) fn discard_deposit(&self, registration: &LateResultRegistration, id: &ToolCallId) {
        let slot_key = (registration.bind.clone(), id.clone());
        let mut slots = self.slots.lock().expect("held slots");
        // A live deposit that never got a terminal must not follow the parked batch through
        // thaw, nor may its waiter acknowledge a different event's saved result.
        if slots
            .get(&slot_key)
            .is_some_and(|slot| slot.call_key.as_deref() == Some(&registration.call_key))
        {
            slots.remove(&slot_key);
        }
    }

    /// How many slots this process holds, for tests that check nothing is left behind.
    pub fn len(&self) -> usize {
        self.slots.lock().expect("held slots").len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Close every release for the rest of this process, which is shutting down.
    pub fn stop_releases(&self) {
        if let Some(releases) = self.releases.get() {
            releases.stop();
        }
    }

    /// Close the release of the held call `call_key` at `module`.
    pub fn close_call_release(&self, module: &str, call_key: &str) {
        if let Some(releases) = self.releases.get() {
            releases.settle(|release| {
                release.call.call_key == call_key
                    && broca_protocol::same_module(&release.call.module, module)
            });
        }
    }

    /// The deposited result for this call, if it answers the key the held record names.
    fn take_ready(&self, key: &(BindIdentity, ToolCallId), call_key: &str) -> Option<UncutResult> {
        let mut slots = self.slots.lock().expect("held slots");
        let slot = slots.get_mut(key)?;
        if slot.call_key.as_deref() != Some(call_key) {
            return None;
        }
        let result = slot.result.clone()?;
        slot.taken = true;
        Some(result)
    }

    fn arrived(&self, key: &(BindIdentity, ToolCallId)) -> Arc<Notify> {
        let mut slots = self.slots.lock().expect("held slots");
        Arc::clone(&slots.entry(key.clone()).or_default().arrived)
    }

    /// Forget a slot that has neither a deposit nor anyone waiting on one: the batch stopped
    /// waiting (it paused, or the run ended) before anything arrived.
    fn release_if_idle(&self, key: &(BindIdentity, ToolCallId)) {
        let mut slots = self.slots.lock().expect("held slots");
        if slots
            .get(key)
            .is_some_and(|slot| slot.result.is_none() && slot.delivered.is_empty())
        {
            slots.remove(key);
        }
    }
}

/// Removes an empty slot when a batch stops waiting on it.
struct WaitGuard<'a> {
    slots: &'a HeldSlots,
    key: (BindIdentity, ToolCallId),
}

impl Drop for WaitGuard<'_> {
    fn drop(&mut self) {
        self.slots.release_if_idle(&self.key);
    }
}

#[async_trait]
impl ProviderHeldLifecycle for HeldSlots {
    fn release_held(&self, release: HeldRelease) {
        if let Some(releases) = self.releases.get() {
            let slot_key = (release.call.bind.clone(), release.tool_call_id.clone());
            let slots = self.slots.lock().expect("held slots");
            if !slots.get(&slot_key).is_some_and(|slot| {
                slot.call_key.as_deref() == Some(&release.call.call_key) && slot.result.is_some()
            }) {
                releases.request(release, self.withdrawals.get().cloned());
            } else {
                release.log_skipped("held_result_already_deposited");
            }
        } else {
            release.log_skipped("held_release_transport_unavailable");
        }
    }

    fn run_starts(&self, bind: &BindIdentity) {
        if let Some(withdrawals) = self.withdrawals.get() {
            withdrawals.run_starts(bind);
        }
    }

    fn close_held_releases(&self, bind: &BindIdentity, run_id: &str) {
        if let Some(releases) = self.releases.get() {
            releases.settle(|call| call.call.bind == *bind && call.run_id.0 == run_id);
        }
    }

    fn close_call_release(&self, module: &str, call_key: &str) {
        HeldSlots::close_call_release(self, module, call_key);
    }

    fn close_session_releases(&self, bind: &BindIdentity) {
        if let Some(releases) = self.releases.get() {
            releases.settle(|call| call.call.bind == *bind);
        }
    }

    fn deposited_result(&self, ctx: &BatchCtx, reply: &ProviderHeldReply) -> Option<UncutResult> {
        self.take_ready(
            &(ctx.bind.clone(), reply.tool_call_id.clone()),
            &reply.call_key,
        )
    }

    fn result_waits(&self, bind: &BindIdentity, call_key: &str) -> bool {
        let slots = self.slots.lock().expect("held slots");
        slots.iter().any(|((session, _), slot)| {
            session == bind && slot.result.is_some() && slot.call_key.as_deref() == Some(call_key)
        })
    }

    async fn withdraw_held(&self, call: &ProviderHeldReply) -> Result<(), String> {
        if let Some(releases) = self.releases.get() {
            releases.settle(|release| {
                release.call.call_key == call.call_key
                    && broca_protocol::same_module(&release.call.module, &call.module)
            });
        }
        match self.withdrawals.get() {
            Some(withdrawals) => withdrawals.withdraw(call).await,
            None => Err("provider-held withdrawal transport is not installed".into()),
        }
    }

    async fn live_withdrawal_finished(
        &self,
        module: &str,
        call_key: &str,
        answer: Option<serde_json::Value>,
    ) {
        if let Some(withdrawals) = self.withdrawals.get() {
            withdrawals
                .live_withdrawal_finished(module, call_key, answer)
                .await;
        }
    }

    async fn withdraw_after_scope_end(&self, call: &ProviderHeldReply) -> Result<(), String> {
        self.close_call_release(&call.module, &call.call_key);
        match self.withdrawals.get() {
            Some(withdrawals) => withdrawals.withdraw_after_scope_end(call).await,
            None => Err("provider-held withdrawal transport is not installed".into()),
        }
    }

    async fn wait(
        &self,
        ctx: &BatchCtx,
        call: &ToolCall,
        reply: &ProviderHeldReply,
    ) -> DispatchResult {
        if let Some(hook) = self.on_hold.get() {
            hook(&reply.module);
        }
        let key = (ctx.bind.clone(), call.tool_call_id.clone());
        let _guard = WaitGuard {
            slots: self,
            key: key.clone(),
        };
        loop {
            let arrived = self.arrived(&key);
            let notified = arrived.notified();
            tokio::pin!(notified);
            // Register for the wake-up before looking, so a deposit between the look and the
            // wait is not missed.
            notified.as_mut().enable();
            if let Some(result) = self.take_ready(&key, &reply.call_key) {
                return DispatchResult::Completed(result.capture_files(ctx).await);
            }
            notified.await;
        }
    }

    async fn yielded_synced(&self, _ctx: &BatchCtx, carrier: &str) {
        if let Some(hook) = self.on_hold.get() {
            hook(carrier);
        }
    }

    async fn terminal_synced(&self, ctx: &BatchCtx, tool_call_id: &ToolCallId) {
        if let Some(releases) = self.releases.get() {
            releases.settle(|call| {
                call.call.bind == ctx.bind
                    && call.run_id == ctx.run_id
                    && call.tool_call_id == *tool_call_id
            });
        }
        let key = (ctx.bind.clone(), tool_call_id.clone());
        let mut slots = self.slots.lock().expect("held slots");
        if slots
            .get(&key)
            .and_then(|slot| slot.intake.as_ref())
            .is_some_and(|intake| {
                intake.run_id != ctx.run_id.0 || intake.batch_id != ctx.batch_id.0
            })
        {
            return;
        }
        if let Some(slot) = slots
            .remove(&key)
            .filter(|slot| slot.intake.is_none() || slot.taken)
        {
            for delivered in slot.delivered {
                let _ = delivered.send(());
            }
        }
    }

    fn settle_ended_calls(&self, bind: &BindIdentity, waiting: &[&str]) {
        self.slots
            .lock()
            .expect("held slots")
            .retain(|(session, _), slot| {
                let key = slot.call_key.as_deref();
                let ended = session == bind
                    && slot.result.is_some()
                    && !key.is_some_and(|key| waiting.contains(&key));
                if !ended {
                    return true;
                }
                tracing::info!(
                    target: "late_results",
                    session_address = broca_core::session_addr(bind),
                    call_key = key,
                    "late result dropped from its slot: its call already has a terminal"
                );
                slot.result = None;
                slot.call_key = None;
                for delivered in slot.delivered.drain(..) {
                    let _ = delivered.send(());
                }
                // Two runs can ask for calls under one `tool_call_id`, and so share a slot. A
                // batch waiting in it now is woken through it, so the slot stays until that
                // batch leaves.
                Arc::strong_count(&slot.arrived) > 1
            });
    }

    fn results_not_taken(&self, bind: &BindIdentity) {
        let mut slots = self.slots.lock().expect("held slots");
        for ((session, _), slot) in slots.iter_mut() {
            if session == bind && slot.result.is_some() {
                slot.delivered.clear();
            }
        }
    }
}

/// Maps a late entry to the result it settles its held call with; `None` for an entry that is
/// not a settlement. Supplied by the daemon, which reads result bodies with the tool plane's
/// own `content/v1` mapper.
pub type EntryMapper = dyn Fn(&ToolCallId, &LateEntry) -> Option<UncutResult> + Send + Sync;

/// Asks a session to let its run take a deposited result: resume it if it is paused on a held
/// call, and do nothing if a run is live (its batch is waiting in the slot already).
#[async_trait]
pub trait HeldRunResumer: Send + Sync {
    async fn resume_for_late_result(&self, session: &BindIdentity) -> Result<(), String>;

    #[doc(hidden)]
    async fn accept_late_result(&self, _entry: HeldIntake) -> Result<HeldIntakeDecision, String> {
        Err("this resumer does not accept held results".into())
    }

    /// The final result of the handed-back call `call_key`, as `session` may show it: through the
    /// post-tool hooks subscribed for its tool, then cut to the model's limits. An error is worth
    /// another try at a later pull.
    async fn settle_late_result(
        &self,
        _session: &BindIdentity,
        _call_key: &str,
        _result: UncutResult,
    ) -> Result<LateSettlement, String> {
        Err("this resumer asks no hooks about a late result".into())
    }

    /// Send `notice` to `session` as a notice from the call's provider (llm-runner
    /// `call_yield`): it rides the next tool result while a call is open, else it arrives as a
    /// steer marked `notice`.
    async fn deliver_late_notice(
        &self,
        _session: &BindIdentity,
        _notice: LateNotice,
    ) -> Result<NoticeOutcome, String> {
        Err("this resumer delivers no notices".into())
    }
}

/// What became of a handed-back call's final result before its notice is built.
pub enum LateSettlement {
    Settled(ToolResult),
    /// The session is gone for good, so no notice can reach it.
    Refused(String),
}

/// Internal handoff from the daemon's feed to the owning session actor.
#[doc(hidden)]
pub struct HeldIntake {
    pub(crate) slots: Arc<HeldSlots>,
    pub(crate) registration: LateResultRegistration,
    pub(crate) tool_call_id: ToolCallId,
    pub(crate) event_id: String,
    pub(crate) result: Option<UncutResult>,
}

/// Why a late result isn't taken by a program that is about to restart: its run is paused
/// already, so the next program takes the entry. This is no failure.
pub(crate) const HELD_UNTIL_RESTART: &str = "the held call waits for the restart";

/// Why a late result with files isn't taken while a freeze keeps its run: what is saved for the thaw
/// has no place for them, so the result stays with its provider until the freeze is lifted. This is
/// no failure.
pub(crate) const HELD_UNTIL_THAW: &str = "a result with files waits for the thaw";

#[doc(hidden)]
pub enum HeldIntakeDecision {
    Saved,
    NoOp(&'static str),
    WaitForTerminal {
        synced: oneshot::Receiver<()>,
        cancel: Option<tokio_util::sync::CancellationToken>,
    },
}

impl HeldIntakeDecision {
    pub(crate) fn saved_event(saved: &str, incoming: &str) -> Self {
        if saved == incoming {
            Self::Saved
        } else {
            Self::NoOp("another_event_was_saved")
        }
    }
}

/// A handed-back call's terminal, as the notice its session receives.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LateNotice {
    /// The call's provider, the notice's sender.
    pub carrier: String,
    pub call_key: String,
    /// What the model reads: which call it is, and its final result.
    pub text: String,
}

/// The words a handed-back call's final result reaches the model in. The model already took
/// the call's interim result, so the notice names the call it belongs to: by the id the model
/// called it under, and by `call_key`, the key its provider knows it by.
pub fn notice_text(
    call: &YieldedCall,
    call_key: &str,
    result: &broca_protocol::ToolResult,
) -> String {
    let tool = if call.tool_name.is_empty() {
        "tool".to_owned()
    } else {
        format!("`{}`", call.tool_name)
    };
    if matches!(&result.output, broca_protocol::ToolOutput::Error { code: Some(code), .. }
        if code == cortexkit_role_llm_runner::errors::tool_result_reasons::OUTCOME_UNKNOWN)
    {
        return format!(
            "The outcome of the {tool} call {} (key {call_key}) you got an interim result for is unknown.\n\n{}",
            call.tool_call_id.0, result.output.model_text()
        );
    }
    let ended = if result.is_error {
        "failed"
    } else {
        "finished"
    };
    format!(
        "The {tool} call {} (key {call_key}) you got an interim result for has now {ended}. \
         Its final result:\n\n{}",
        call.tool_call_id.0,
        result.output.model_text()
    )
}

#[async_trait]
impl HeldRunResumer for crate::registry::LineageRegistry {
    async fn resume_for_late_result(&self, session: &BindIdentity) -> Result<(), String> {
        self.resume_held_run(session).await
    }

    async fn accept_late_result(&self, entry: HeldIntake) -> Result<HeldIntakeDecision, String> {
        self.route_held_result(entry).await
    }

    async fn settle_late_result(
        &self,
        session: &BindIdentity,
        call_key: &str,
        result: UncutResult,
    ) -> Result<LateSettlement, String> {
        crate::registry::LineageRegistry::settle_late_result(self, session, call_key, result).await
    }
}

/// Feed handoff: the actor saves a frozen result or lets its batch take it and sync a terminal.
pub struct SlotDelivery {
    slots: Arc<HeldSlots>,
    resumer: Arc<dyn HeldRunResumer>,
    mapper: Arc<EntryMapper>,
    timeout: Duration,
}

impl SlotDelivery {
    /// How long a delivery waits for the batch's sync before it is retried on a later pull.
    pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);

    pub fn new(
        slots: Arc<HeldSlots>,
        resumer: Arc<dyn HeldRunResumer>,
        mapper: Arc<EntryMapper>,
    ) -> Self {
        Self {
            slots,
            resumer,
            mapper,
            timeout: Self::DEFAULT_TIMEOUT,
        }
    }

    fn result(&self, id: &ToolCallId, answer: LateAnswer<'_>) -> Option<UncutResult> {
        match answer {
            LateAnswer::Matched(entry) => (self.mapper)(id, entry),
            LateAnswer::ScopeMismatch { .. } => Some(UncutResult::by_runner(
                broca_core::tool_results::live_outcome_unknown_result(
                    id,
                    "the late reply did not match this chat",
                ),
            )),
        }
    }
}

#[async_trait]
impl HeldDelivery for SlotDelivery {
    async fn deliver_outcome(
        &self,
        registration: &LateResultRegistration,
        tool_call_id: &ToolCallId,
        answer: LateAnswer<'_>,
    ) -> Result<HeldDeliveryOutcome, String> {
        let result = self
            .result(tool_call_id, answer)
            .map(|result| match answer {
                LateAnswer::Matched(entry) if registration.routed => {
                    annotate_routed_late_result(entry.kind(), result)
                }
                _ => result,
            });
        let (synced, cancel) = match self
            .resumer
            .accept_late_result(HeldIntake {
                slots: self.slots.clone(),
                registration: registration.clone(),
                tool_call_id: tool_call_id.clone(),
                event_id: answer.event_id().to_owned(),
                result,
            })
            .await?
        {
            HeldIntakeDecision::Saved => return Ok(HeldDeliveryOutcome::Saved),
            HeldIntakeDecision::NoOp(reason) => return Ok(HeldDeliveryOutcome::NoOp(reason)),
            HeldIntakeDecision::WaitForTerminal { synced, cancel } => (synced, cancel),
        };
        match tokio::time::timeout(self.timeout, synced).await {
            // A cancellation can sync a terminal without using an answer the waiter already
            // took. Reclassify from the ledger rather than assigning the event to that terminal.
            Ok(Ok(())) if cancel.is_some_and(|cancel| cancel.is_cancelled()) => {
                Err("the run was cancelled while the held result waited for its terminal".into())
            }
            Ok(Ok(())) => Ok(HeldDeliveryOutcome::Delivered),
            Ok(Err(_)) => Err("the held call's slot closed before its terminal was synced".into()),
            Err(_) => Err("the run did not sync the held call's terminal in time".into()),
        }
    }

    async fn notice(
        &self,
        registration: &LateResultRegistration,
        call: &YieldedCall,
        answer: LateAnswer<'_>,
    ) -> Result<NoticeOutcome, String> {
        let Some(result) = self.result(&call.tool_call_id, answer) else {
            return Err("the late entry does not settle a call".into());
        };
        let result = match self
            .resumer
            .settle_late_result(&registration.bind, &registration.call_key, result)
            .await?
        {
            LateSettlement::Settled(result) => result,
            LateSettlement::Refused(reason) => return Ok(NoticeOutcome::Refused(reason)),
        };
        let notice = LateNotice {
            carrier: registration.module.clone(),
            call_key: registration.call_key.clone(),
            text: notice_text(call, &registration.call_key, &result),
        };
        self.resumer
            .deliver_late_notice(&registration.bind, notice)
            .await
    }
}

fn annotate_routed_late_result(
    kind: cortexkit_role_tool_provider::late_results::EntryKind,
    result: UncutResult,
) -> UncutResult {
    use cortexkit_role_tool_provider::late_results::EntryKind;
    // The provider accepted the hold, but the tool never ran. Keep that distinction
    // for routed result decoration without changing earlier route-free results.
    if kind == EntryKind::NotStarted {
        result.with_error_code("not_started")
    } else {
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_protocol::{BatchId, RunId, ToolOutput};

    #[test]
    fn tool_routes_late_not_started_is_typed_without_overwriting_target_answers() {
        use cortexkit_role_tool_provider::late_results::EntryKind;
        let result = ToolResult {
            tool_call_id: ToolCallId("call".into()),
            output: ToolOutput::error("The tool never ran."),
            cut: None,
            provider_error_code: None,
            refused: false,
            is_error: true,
        };

        let not_started = settled(annotate_routed_late_result(
            EntryKind::NotStarted,
            result.clone().into(),
        ));
        assert!(
            matches!(not_started.output, ToolOutput::Error { code: Some(code), message, .. } if code == "not_started" && message == "The tool never ran.")
        );
        let answered = annotate_routed_late_result(EntryKind::Result, result.clone().into());
        assert_eq!(settled(answered), result);
    }

    /// What a call without a hook gets of `result`.
    fn settled(result: UncutResult) -> ToolResult {
        let call = broca_core::PostToolCall {
            run_id: "run",
            step_id: 1,
            tool: "ask",
            call_key: "lin:4",
        };
        futures::executor::block_on(result.settle(None, None, call)).result
    }

    fn ctx() -> BatchCtx {
        BatchCtx {
            batch_id: BatchId("r-b1".into()),
            bind: BindIdentity::new("/p", "h", "s"),
            run_id: RunId("r".into()),
            scope: None,
            media_capture: None,
        }
    }

    fn call() -> ToolCall {
        ToolCall {
            tool_call_id: ToolCallId("tc_1".into()),
            tool_name: "ask".into(),
            input: serde_json::json!({}).into(),
            thought_signature: None,
            provider_state: None,
        }
    }

    fn reply(call_key: &str) -> ProviderHeldReply {
        ProviderHeldReply {
            tool_call_id: ToolCallId("tc_1".into()),
            call_key: call_key.into(),
            module: "core".into(),
            reason: "parent_answer".into(),
            detail_digest: None,
        }
    }

    fn answer(text: &str) -> ToolResult {
        ToolResult {
            tool_call_id: ToolCallId("tc_1".into()),
            output: ToolOutput::Text { text: text.into() },
            cut: None,
            provider_error_code: None,
            refused: false,
            is_error: false,
        }
    }

    /// A deposit made while the batch waits wakes it with exactly that result, and the deposit
    /// counts as delivered only once the batch reports the terminal synced.
    #[tokio::test]
    async fn a_waiting_batch_takes_the_deposit_and_delivery_waits_for_its_sync() {
        let slots = HeldSlots::new();
        let waiting = {
            let slots = Arc::clone(&slots);
            tokio::spawn(async move { slots.wait(&ctx(), &call(), &reply("lin:4")).await })
        };
        tokio::task::yield_now().await;
        let mut delivered =
            slots.deposit(&ctx().bind, &call().tool_call_id, "lin:4", answer("late"));
        let DispatchResult::Completed(result) = waiting.await.unwrap() else {
            panic!("the deposit settles the call")
        };
        assert_eq!(settled(result), answer("late"));
        assert!(
            delivered.try_recv().is_err(),
            "a deposit is not delivered before the batch syncs its terminal"
        );
        slots.terminal_synced(&ctx(), &call().tool_call_id).await;
        delivered.await.expect("delivered once synced");
        assert!(slots.is_empty());
    }

    /// A batch that paused before taking the deposit finds it when the run resumes, and a slot
    /// whose waiter left with nothing deposited is not kept.
    #[tokio::test]
    async fn a_deposit_outlives_a_paused_batch_and_an_empty_slot_does_not() {
        let slots = HeldSlots::new();
        let paused = tokio::time::timeout(
            Duration::from_millis(20),
            slots.wait(&ctx(), &call(), &reply("lin:4")),
        )
        .await;
        assert!(
            paused.is_err(),
            "nothing deposited, so the batch keeps waiting"
        );
        assert!(slots.is_empty(), "an abandoned empty slot is released");

        let _delivered = slots.deposit(&ctx().bind, &call().tool_call_id, "lin:4", answer("late"));
        let DispatchResult::Completed(result) = slots.wait(&ctx(), &call(), &reply("lin:4")).await
        else {
            panic!("the resumed batch finds the deposit")
        };
        assert_eq!(settled(result), answer("late"));
    }

    /// Redelivering a result whose earlier delivery gave up keeps only the waiters still
    /// listening, however often the result is redelivered before a run takes it.
    #[tokio::test]
    async fn redeliveries_keep_only_the_waiters_still_listening() {
        let slots = HeldSlots::new();
        for _ in 0..5 {
            let gave_up = slots.deposit(&ctx().bind, &call().tool_call_id, "lin:4", answer("late"));
            drop(gave_up);
        }
        let mut listening =
            slots.deposit(&ctx().bind, &call().tool_call_id, "lin:4", answer("late"));
        let waiters: usize = slots
            .slots
            .lock()
            .unwrap()
            .values()
            .map(|slot| slot.delivered.len())
            .sum();
        assert_eq!(waiters, 1, "only the delivery still waiting is kept");
        slots.terminal_synced(&ctx(), &call().tool_call_id).await;
        assert_eq!(listening.try_recv(), Ok(()));
    }

    /// A deposit made under another key never answers this held call.
    #[tokio::test]
    async fn a_deposit_for_another_key_is_not_taken() {
        let slots = HeldSlots::new();
        let _delivered = slots.deposit(&ctx().bind, &call().tool_call_id, "lin:9", answer("other"));
        let waited = tokio::time::timeout(
            Duration::from_millis(20),
            slots.wait(&ctx(), &call(), &reply("lin:4")),
        )
        .await;
        assert!(waited.is_err());
    }

    #[tokio::test]
    async fn a_live_slot_retries_only_the_same_entry_and_remembers_its_first_payload() {
        let slots = HeldSlots::new();
        let ctx = ctx();
        let call = call();
        let registration = LateResultRegistration {
            lineage: "lin".into(),
            call_key: "lin:4".into(),
            module: "core".into(),
            bind: ctx.bind.clone(),
            scope: None,
            routed: false,
        };
        let deposit = |event: &str, text: &str| {
            slots.deposit_entry(
                &registration,
                &call.tool_call_id,
                (&ctx.run_id.0, &ctx.batch_id.0),
                event.into(),
                answer(text).into(),
            )
        };
        let mut first = deposit("first", "winning payload").unwrap();
        assert!(deposit("distinct", "different payload").is_err());
        let mut retry = deposit("first", "changed mapping").unwrap();
        let taken = broca_test_support::wait_for(
            "held waiter to take the first deposit",
            slots.wait(&ctx, &call, &reply("lin:4")),
            || "waiting for the original payload".into(),
        )
        .await;
        let DispatchResult::Completed(result) = taken else {
            panic!("a deposit must complete the waiting call");
        };
        assert_eq!(settled(result), answer("winning payload"));
        assert_eq!(first.try_recv(), Err(oneshot::error::TryRecvError::Empty));
        assert_eq!(retry.try_recv(), Err(oneshot::error::TryRecvError::Empty));
        slots.terminal_synced(&ctx, &call.tool_call_id).await;
        assert_eq!(first.try_recv(), Ok(()));
        assert_eq!(retry.try_recv(), Ok(()));
    }
}
