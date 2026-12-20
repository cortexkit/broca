//! Provider-held continuations rejoin their original batch; they never dispatch it again.

use super::*;
use broca_session_store::fold::operations::{Resolution, Run};

pub(super) fn has_saved_held_result(run: &Run) -> bool {
    run.open_batch.as_ref().is_some_and(|batch| {
        (0..batch.calls.len()).any(|position| batch.saved_held_result(position).is_some())
    })
}

pub(super) struct SavedHeldWake {
    readiness: Option<tokio::sync::watch::Receiver<u64>>,
    attempted: u64,
}

impl SavedHeldWake {
    pub(super) fn new(registry: Option<&crate::registry::RegistryHandle>) -> Self {
        Self {
            readiness: registry.map(crate::registry::RegistryHandle::restart_resume_changes),
            attempted: 0,
        }
    }

    /// Read the durable freeze state on each turn. The turn after a thaw can take the saved
    /// answer without an external wake. An admission refusal spends only this readiness signal.
    pub(super) async fn resume_if_ready<B: SessionBackend + Send + Sync + 'static>(
        &mut self,
        actor: &mut StoreActor<B>,
    ) {
        if actor.harness_frozen() {
            self.attempted = 0;
        } else if actor.saved_held_ready() {
            let generation = self
                .readiness
                .as_mut()
                .map_or(1, |changes| *changes.borrow_and_update());
            if self.attempted != generation {
                self.attempted = generation;
                actor.resume_saved_held().await;
            }
        }
    }

    pub(super) async fn readiness_changed(&mut self) {
        if let Some(changes) = &mut self.readiness {
            let _ = changes.changed().await;
        } else {
            std::future::pending().await
        }
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Make the held pause durable before serving commands or attempting saved-result admission.
    pub(super) async fn park_held(&mut self) -> bool {
        let frozen = self.harness_frozen();
        let Some(run) = self.session.operations().run.as_ref() else {
            return false;
        };
        if !matches!(run.resolution(), Resolution::ProviderHeld(waiting) if frozen || !waiting.is_empty())
        {
            return false;
        }
        if run.paused != Some(broca_protocol::PauseReason::ToolHeld) {
            let record = Record::Pause(broca_session_store::record::Pause {
                run_id: run.run_id.clone(),
                reason: broca_protocol::PauseReason::ToolHeld,
                ts_ms: broca_core::clock::epoch_millis(),
                error: None,
                account_limit: None,
                spend_limit: None,
                routing_admission: None,
            });
            if let Err(error) = self.append_own(record).await {
                tracing::error!(target: "broca.store_actor", %error, "could not park a provider-held run on recovery");
                return true;
            }
        }
        self.rearm_held_release().await;
        true
    }

    /// A saved result is its own wake once thawed. Neither a feed deposit nor a pending hold on
    /// a sibling should decide whether we try this continuation.
    pub(super) fn saved_held_ready(&self) -> bool {
        self.run.is_none()
            && !self.harness_frozen()
            && !self.session.poisoned()
            && self.unfinished_run().is_some_and(|run| {
                run.cancel.is_none()
                    && has_saved_held_result(run)
                    && matches!(run.resolution(), Resolution::ProviderHeld(_))
            })
            && !self.restart_stopping()
            && !self.is_accepting_drain()
    }

    async fn resume_saved_held(&mut self) {
        if !self.waiting_on_hold() {
            self.park_held().await;
            if self.session.poisoned() {
                return;
            }
        }
        if let Err(error) = self.resume_held().await {
            tracing::warn!(target: "broca.store_actor", %error, "could not resume a saved held result");
        }
    }

    pub(super) async fn resume_held(&mut self) -> Result<(), String> {
        if self.harness_frozen() && (self.run.is_none() || self.paused().is_some()) {
            // The held batch cannot sync the deposit until thaw. Leave the provider's entry
            // unacknowledged, without delaying other deliveries for this provider's feed.
            return Err("session_moving: the held run is frozen".into());
        }
        if self.is_accepting_drain() && self.run.is_none() {
            return Ok(());
        }
        if self.run.is_some() {
            // The live batch usually takes the deposited result directly. If it has already
            // decided to park, its terminal handler owes the continuation instead.
            self.held_resume_owed = true;
            return Ok(());
        }
        // A module shutting down doesn't take up a held run: it stays parked for the next
        // process, which a resume under the stop would only find already stopping.
        if self.restart_stopping() {
            return Err("session actor is closing".into());
        }
        let Some(run) = self.session.operations().run.as_ref().filter(|run| {
            run.finished.is_none() && matches!(run.resolution(), Resolution::ProviderHeld(_))
        }) else {
            return Ok(());
        };
        let start = self.recovery_start(run)?;
        self.start_run(start, None, None, StoreRunMode::Resume)
            .await;
        Ok(())
    }
}
