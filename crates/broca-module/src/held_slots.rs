//! Where a provider-held call waits for its late result, and how a pulled result reaches it.
//!
//! A held call's tool already ran (or is running inside its provider). Its answer arrives later
//! as a `late_results` entry, and that entry IS the call's result: broca never sends the call to
//! the provider again. The session's batch owns the call's terminal, including recovery when
//! continuation admission is refused:
//!
//! 1. The puller maps the entry to the call's tool result and deposits it here, under the
//!    session and the call it answers.
//! 2. It asks the session's actor to let the run take it. A run that is still live finds the
//!    deposit in its waiting slot; a paused run is resumed into its original batch, whose held
//!    call waits here again and finds the deposit at once.
//! 3. The batch writes the result as the call's `ToolResult`, at the position a synchronous
//!    reply would have taken, and syncs it. Only then is the deposit answered as delivered, so
//!    only then may the provider's entry be acknowledged.
//!    If continuation is refused, the idle actor records the deposited answer and seals the
//!    batch instead; model admission is not a prerequisite for retaining the provider's result.
//!
//! A deposit nobody takes in time is answered as not delivered and stays in place. The entry
//! is not acknowledged, so the next pull hands it over again, and a later resume still finds
//! this deposit.
//!
//! The run can end between the intake's read of the session and the deposit, or before its batch
//! takes the deposit. The call then has its terminal, written with the run's end, and no batch
//! will look in the slot again. The session's actor says so (`settle_ended_calls`), which
//! empties the slot and lets the delivery go on to the feed's next entry.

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
use broca_protocol::{BindIdentity, ToolCall, ToolCallId, ToolResult};
use cortexkit_role_tool_provider::late_results::LateEntry;
use tokio::sync::{oneshot, Notify};

use crate::late_results_puller::{HeldDelivery, NoticeOutcome, YieldedCall};

mod release;
pub use release::{HeldReleaseTransport, HeldReleases};

/// One held call's waiting slot.
#[derive(Default)]
struct Slot {
    /// The key the held record names. A deposit answers only the call that carried this key.
    call_key: Option<String>,
    /// The late result, once deposited. Kept until the batch has synced it, so a batch that
    /// paused before taking it finds it again when it resumes.
    result: Option<ToolResult>,
    /// Wakes a waiting batch when a result is deposited.
    arrived: Arc<Notify>,
    /// Answered once the call's terminal is durable: the one the batch wrote from this result, or
    /// the one the call already had.
    delivered: Vec<oneshot::Sender<()>>,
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
    async fn withdraw(&self, call: &ProviderHeldReply) -> Result<(), String>;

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
        result: ToolResult,
    ) -> oneshot::Receiver<()> {
        let (tx, rx) = oneshot::channel();
        let mut slots = self.slots.lock().expect("held slots");
        let slot = slots
            .entry((session.clone(), tool_call_id.clone()))
            .or_default();
        slot.call_key = Some(call_key.to_owned());
        slot.result = Some(result);
        // A redelivery whose earlier waiter gave up left that waiter's sender behind; nobody
        // can hear it any more, and a result redelivered on every pull would otherwise add one
        // per pull for as long as the run can't take it.
        slot.delivered.retain(|waiter| !waiter.is_closed());
        slot.delivered.push(tx);
        if let Some(releases) = self.releases.get() {
            releases.settle(|call| call.call.bind == *session && call.call.call_key == call_key);
        }
        slot.arrived.notify_waiters();
        rx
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

    /// Close the release of the held call `call_key` at `module`, whose session is being
    /// deleted.
    pub fn close_call_release(&self, module: &str, call_key: &str) {
        if let Some(releases) = self.releases.get() {
            releases.settle(|release| {
                release.call.call_key == call_key
                    && broca_protocol::same_module(&release.call.module, module)
            });
        }
    }

    /// The deposited result for this call, if it answers the key the held record names.
    fn take_ready(&self, key: &(BindIdentity, ToolCallId), call_key: &str) -> Option<ToolResult> {
        let slots = self.slots.lock().expect("held slots");
        let slot = slots.get(key)?;
        if slot.call_key.as_deref() != Some(call_key) {
            return None;
        }
        slot.result.clone()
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

    fn close_held_releases(&self, bind: &BindIdentity, run_id: &str) {
        if let Some(releases) = self.releases.get() {
            releases.settle(|call| call.call.bind == *bind && call.run_id.0 == run_id);
        }
    }

    fn close_session_releases(&self, bind: &BindIdentity) {
        if let Some(releases) = self.releases.get() {
            releases.settle(|call| call.call.bind == *bind);
        }
    }

    fn deposited_result(&self, ctx: &BatchCtx, reply: &ProviderHeldReply) -> Option<ToolResult> {
        self.take_ready(
            &(ctx.bind.clone(), reply.tool_call_id.clone()),
            &reply.call_key,
        )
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
                return DispatchResult::Completed(result);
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
        let slot = self
            .slots
            .lock()
            .expect("held slots")
            .remove(&(ctx.bind.clone(), tool_call_id.clone()));
        if let Some(slot) = slot {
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
}

/// Maps a late entry to the result it settles its held call with; `None` for an entry that is
/// not a settlement. Supplied by the daemon, which reads result bodies with the tool plane's
/// own `content/v1` mapper.
pub type EntryMapper = dyn Fn(&ToolCallId, &LateEntry) -> Option<ToolResult> + Send + Sync;

/// Asks a session to let its run take a deposited result: resume it if it is paused on a held
/// call, and do nothing if a run is live (its batch is waiting in the slot already).
#[async_trait]
pub trait HeldRunResumer: Send + Sync {
    async fn resume_for_late_result(&self, session: &BindIdentity) -> Result<(), String>;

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
    let ended = if result.is_error {
        "failed"
    } else {
        "finished"
    };
    format!(
        "The {tool} call {} (key {call_key}) you got an interim result for has now {ended}. \
         Its final result:\n\n{}",
        call.tool_call_id.0,
        broca_core::tool_results::post_tool_text(result)
    )
}

#[async_trait]
impl HeldRunResumer for crate::registry::LineageRegistry {
    async fn resume_for_late_result(&self, session: &BindIdentity) -> Result<(), String> {
        self.resume_held_run(session).await
    }
}

/// The daemon's delivery: deposit the mapped result, have the session's actor let the run take
/// it, and answer only once the run's batch has synced the terminal.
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
}

#[async_trait]
impl HeldDelivery for SlotDelivery {
    async fn deliver(
        &self,
        registration: &LateResultRegistration,
        tool_call_id: &ToolCallId,
        entry: &LateEntry,
    ) -> Result<(), String> {
        // A feed retries delivery when the actor hasn't synced the result yet. Keep the
        // first intake's bytes even if settings have changed since that delivery attempt.
        let slot_key = (registration.bind.clone(), tool_call_id.clone());
        let result = if let Some(result) = self.slots.take_ready(&slot_key, &registration.call_key)
        {
            result
        } else {
            let Some(mut result) = (self.mapper)(tool_call_id, entry) else {
                return Err(format!("a {} entry settles no call", entry.kind));
            };
            if registration.routed {
                annotate_routed_late_result(entry.kind(), &mut result);
            }
            result
        };
        let delivered = self.slots.deposit(
            &registration.bind,
            tool_call_id,
            &registration.call_key,
            result,
        );
        self.resumer
            .resume_for_late_result(&registration.bind)
            .await?;
        match tokio::time::timeout(self.timeout, delivered).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(_)) => Err("the held call's slot closed before its terminal was synced".into()),
            Err(_) => Err("the run did not sync the held call's terminal in time".into()),
        }
    }

    async fn notice(
        &self,
        registration: &LateResultRegistration,
        call: &YieldedCall,
        entry: &LateEntry,
    ) -> Result<NoticeOutcome, String> {
        let Some(result) = (self.mapper)(&call.tool_call_id, entry) else {
            return Err(format!("a {} entry settles no call", entry.kind));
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
    result: &mut ToolResult,
) {
    use cortexkit_role_tool_provider::late_results::EntryKind;
    // The provider accepted the hold, but the tool never ran. Keep that distinction
    // for routed result decoration without changing earlier route-free results.
    if let (EntryKind::NotStarted, broca_protocol::ToolOutput::Error { code, .. }) =
        (kind, &mut result.output)
    {
        *code = Some("not_started".into());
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
            is_error: true,
        };
        let mut not_started = result.clone();
        annotate_routed_late_result(EntryKind::NotStarted, &mut not_started);
        assert!(
            matches!(not_started.output, ToolOutput::Error { code: Some(code), message, .. } if code == "not_started" && message == "The tool never ran.")
        );
        let mut answered = result.clone();
        annotate_routed_late_result(EntryKind::Result, &mut answered);
        assert_eq!(answered, result);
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
        assert_eq!(result, answer("late"));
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
        assert_eq!(result, answer("late"));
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
}
