//! The stored part of a queued send's wait for a credential vault that is just restarting: how
//! long it lasts, what its sender is told, how it ends, and that no run starts after it.
//!
//! [`queued_send_wait`](super::queued_send_wait) decides when the send's run is asked for again.
//! The five minutes count from the first refusal, which is stored before anybody hears of the
//! wait, so neither a restart nor another wait in between gives the send more. While the vault is
//! what the send waits for, their end is a promise to the sender, who may send the words again
//! after it: the send ends then, also while another send's run is going or its own is still being
//! asked for, and a run allowed too late is refused at its first write.

use super::*;
use broca_core::saved_reset_wait::LATEST_MS;
use broca_protocol::vault_wait::{vault_wait_recorded, vault_wait_said};
use broca_records::record::SendEndReason;
use broca_session_store::fold::operations::{Operations, Pending};
use broca_session_store::record::{SendWaitReason, SendWaiting};
use cortexkit_role_llm_runner::awaits::RunAwaits;
use cortexkit_role_llm_runner::send::CREDENTIAL_VAULT_WAIT_MS;

/// The daemon's code for the one refusal that proves a request never reached the vault
/// (`broca_core::RunError::VaultReloadRefused`). Nothing else begins this wait.
const CAUSE: &str = "module_reloading";

fn deadline_of(first_refused_ms: u64) -> u64 {
    first_refused_ms.saturating_add(CREDENTIAL_VAULT_WAIT_MS)
}

/// What the sender of the queued send `submission_id` is told that it waits for: the credential
/// vault while it does, else `restart`, the restart of broca that was under way when the send was
/// queued, as its own record names it. That restart is over once the vault was asked for the send.
pub(crate) fn send_awaits(
    operations: &Operations,
    submission_id: &str,
    restart: Option<RunAwaits>,
) -> Option<RunAwaits> {
    let mut queue = operations.queue.iter();
    let pending = queue.find(|pending| pending.submission_id == submission_id);
    match pending.filter(|pending| vault_wait_said() && pending.first_refused_ms.is_some()) {
        Some(asked) => asked
            .vault_wait()
            .map(RunAwaits::credential_vault_unavailable),
        None => restart,
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    fn pending(&self, submission: &broca_protocol::SubmissionId) -> Option<&Pending> {
        let mut queue = self.session.operations().queue.iter();
        queue.find(|pending| pending.submission_id == submission.0)
    }

    /// `outcome` with what its queued send waits for now ([`send_awaits`]).
    pub(super) fn naming_vault_wait(&self, mut outcome: SendOutcome) -> SendOutcome {
        if let SendOutcome::Pending {
            submission_id,
            send_awaits: said,
        } = &mut outcome
        {
            let restart = said.take().map(|wait| *wait);
            *said = send_awaits(self.session.operations(), &submission_id.0, restart).map(Box::new);
        }
        outcome
    }

    /// The latest time at which a run of the queued send may start: the end of its wait, while it
    /// waits for the vault.
    pub(super) fn vault_start_limit(
        &self,
        submission: &broca_protocol::SubmissionId,
    ) -> Option<u64> {
        self.pending(submission)?.vault_wait().map(deadline_of)
    }

    /// The end of the wait that a refusal by the restarting vault at `now` leaves the send with,
    /// stored before it counts. `None` in a build that doesn't store the wait.
    pub(super) async fn record_vault_wait(
        &mut self,
        submission: &broca_protocol::SubmissionId,
        now: u64,
    ) -> Result<Option<u64>, String> {
        let first = self
            .pending(submission)
            .and_then(|pending| pending.first_refused_ms);
        // A wait that a newer build began is kept as it began, also with the switch off.
        if first.is_none() && !vault_wait_recorded() {
            return Ok(None);
        }
        let first_refused_ms = first.unwrap_or(now);
        if self.vault_start_limit(submission).is_none() {
            self.write_vault_wait(submission, first_refused_ms, true, now)
                .await?;
        }
        Ok(Some(deadline_of(first_refused_ms)))
    }

    /// Something else refused the send's run and it waits for that now, so the end of its wait for
    /// the vault no longer ends it.
    pub(super) async fn leave_vault_wait(
        &mut self,
        submission: &broca_protocol::SubmissionId,
        now: u64,
    ) -> Result<(), String> {
        match self.pending(submission).and_then(Pending::vault_wait) {
            Some(first) => self.write_vault_wait(submission, first, false, now).await,
            None => Ok(()),
        }
    }

    async fn write_vault_wait(
        &mut self,
        submission: &broca_protocol::SubmissionId,
        first_refused_ms: u64,
        waiting: bool,
        at_ms: u64,
    ) -> Result<(), String> {
        let record = SendWaiting {
            submission_id: submission.0.clone(),
            reason: SendWaitReason::CredentialVaultUnavailable,
            first_refused_ms,
            waiting,
            at_ms,
        };
        let written = self.append_own(Record::SendWaiting(record)).await;
        if let Err(error) = &written {
            tracing::error!(
                target: "broca.store_actor",
                session = %self.key.session,
                submission_id = %submission.0,
                %error,
                waiting,
                "a queued send's wait for the credential vault could not be stored",
            );
        }
        written
    }

    /// Whether the five minutes of a send are over and end it: while it waits for the vault, or
    /// once the vault refuses it again.
    pub(super) fn vault_wait_is_over(
        &self,
        submission: &broca_protocol::SubmissionId,
        refused_again: bool,
        now: u64,
    ) -> bool {
        self.pending(submission).is_some_and(|pending| {
            (refused_again || pending.vault_wait().is_some())
                && pending
                    .first_refused_ms
                    .is_some_and(|first| deadline_of(first) <= now)
        })
    }

    /// When the next queued send's wait for the vault ends. Only an end the sender was told of has
    /// a time of its own; any other comes when the queue drains next.
    pub(super) fn vault_wait_deadline(&self) -> Option<u64> {
        let operations = self.session.operations();
        // A session whose chat went on in another one says so for what still waits in it.
        if self.stopping || operations.released_at_ms.is_some() || !vault_wait_said() {
            return None;
        }
        let queue = operations.queue.iter();
        queue
            .filter_map(Pending::vault_wait)
            .min()
            .map(|first| deadline_of(first).max(self.vault_ends_not_before))
    }

    /// A queued send's time ran out. It ends whatever else the session does, and what comes after
    /// it starts if the session is idle.
    pub(super) async fn vault_deadline_passed(&mut self) {
        // One whose own expiry came first ends as expired.
        let ended = match self.expire_ordered().await {
            Ok(()) => self.end_vault_waits().await,
            expired => expired,
        };
        if let Err(error) = ended {
            // Put off, so that the time already past doesn't wake the actor at once again.
            self.vault_ends_not_before = (self.now_ms)().saturating_add(LATEST_MS);
            tracing::error!(
                target: "broca.store_actor",
                session = %self.key.session,
                %error,
                "a queued send that waited too long for the credential vault could not be ended",
            );
            return;
        }
        self.drain().await;
    }

    /// Ends every queued send whose wait for the vault is over.
    pub(super) async fn end_vault_waits(&mut self) -> Result<(), String> {
        let now = (self.now_ms)();
        let over: Vec<_> = self
            .session
            .operations()
            .queue
            .iter()
            .map(|pending| broca_protocol::SubmissionId(pending.submission_id.clone()))
            .filter(|submission| self.vault_wait_is_over(submission, false, now))
            .collect();
        for submission in over {
            self.end_vault_wait(&submission).await?;
        }
        Ok(())
    }

    /// Ends the send undelivered because the vault didn't come back in time. The reason and its
    /// run's error are one record, so a restart finds both or neither.
    pub(super) async fn end_vault_wait(
        &mut self,
        submission: &broca_protocol::SubmissionId,
    ) -> Result<(), String> {
        self.log_vault_wait_over(submission);
        let run_id = crate::actor::run_id_of_queued(submission);
        if !vault_wait_said() {
            let refusal = broca_core::RunError::VaultReloadRefused(
                "the credential vault did not come back within five minutes".into(),
            );
            return self.end_refused_drain(submission, &run_id, refusal).await;
        }
        let error = crate::serve::admission_refusal::vault_unavailable_error(CAUSE);
        self.end_unstarted(
            submission,
            &run_id,
            error,
            None,
            Some(&SendEndReason::CredentialVaultUnavailable),
        )
        .await
    }

    /// Settles the queued send `submission`, whose run was refused with `error` before its start:
    /// it goes on waiting, or it ends. `start_by` is the latest start its run was allowed.
    pub(super) async fn settle_refused_send(
        &mut self,
        submission: &broca_protocol::SubmissionId,
        run_id: &RunId,
        error: broca_core::RunError,
        start_by: Option<u64>,
    ) -> Result<(), String> {
        if start_by.is_some() && self.pending(submission).is_none() {
            // Its time ran out while its run was still being asked for, and it has ended.
            return Ok(());
        }
        let refused_again = matches!(error, broca_core::RunError::VaultReloadRefused(_));
        if self.vault_wait_is_over(submission, refused_again, (self.now_ms)()) {
            return self.end_vault_wait(submission).await;
        }
        if self.keeps_refused_send(submission, &error).await {
            return Ok(());
        }
        self.end_refused_drain(submission, run_id, error).await
    }
}
