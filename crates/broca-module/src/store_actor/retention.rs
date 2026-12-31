//! A retained send's retention. Whether a session is retained is fixed by its first send; a later
//! send may keep its retention or shorten it, never lengthen it.
//!
//! A send's storage policy (llm-runner `session_retention`) is admitted here too: the session's
//! first send carrying one freezes it, and a released session takes no send.

use std::collections::HashSet;

use super::{queue_identity::opted_in, *};
use crate::retention::policy::{self, Effective, Refusal};
use crate::store_open::left::starts_a_run;
use broca_records::session_storage::StorageClass;
use broca_session_store::record::{Retention, RetentionEvent};
use cortexkit_role_llm_runner::session_retention::{Keep, ReleaseExpect, RunActiveState};

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// The retention a send's run starts with: the one it asks for, once checked against the
    /// session's current one, else the current one. The current one is the shortest any of the
    /// session's run starts or sends set, queued sends included (`expiry::Timer::seconds`), so a
    /// send queued behind one that shortened it can't undo that.
    pub(super) async fn send_retention(
        &mut self,
        requested: Option<u64>,
    ) -> Result<Option<u64>, SendOutcome> {
        let exists = self.session.operations().owner.first_start.is_some();
        let current = self
            .retention_timer
            .seconds(&self.session)
            .await
            .map_err(|error| {
                SendOutcome::Error(format!(
                    "the session's retention could not be read: {error:?}"
                ))
            })?;
        crate::retention::validate_retention(requested, current, exists)
            .map_err(SendOutcome::RetentionInvalid)?;
        Ok(requested.or(current))
    }

    /// The session's storage policy and who set it: its starter's frozen one, else the one broca
    /// assigns from the root it is stored in and its older retention.
    pub(super) fn storage_policy(&self) -> Result<Effective, String> {
        policy::of_session(self.session.operations(), self.storage_class())
    }

    /// The root this actor's session is stored in.
    pub(super) fn storage_class(&self) -> StorageClass {
        self.class_placement
            .as_ref()
            .map_or(StorageClass::Ordinary, |(class, _)| *class)
    }

    /// Admits a send against the session's retention: a released session takes no send, and a
    /// send's storage policy is checked against the one the session keeps. Returns the policy the
    /// send freezes, encoded for its `Retention` `Set` record: only a session's first send
    /// carrying one freezes it. A starter's frozen policy never changes: an equal one is accepted
    /// and freezes nothing, any other is a conflict. Only the session's owner (its first run's
    /// principal) can replace an assigned policy. The owner's first explicit choice freezes it,
    /// even if the values match the assigned policy, which otherwise remains replaceable. The
    /// choice cannot change whether the session is backed up; its storage root decides that.
    pub(super) fn admit_storage_policy(
        &self,
        request: &SubmissionRequest,
    ) -> Result<Option<serde_json::Value>, SendOutcome> {
        self.admit_policy(
            request.principal.as_ref(),
            request.retention_policy.as_ref(),
        )
    }

    pub(super) fn admit_policy(
        &self,
        principal: Option<&broca_protocol::BindPrincipal>,
        sent: Option<&cortexkit_role_llm_runner::session_retention::RetentionPolicy>,
    ) -> Result<Option<serde_json::Value>, SendOutcome> {
        let operations = self.session.operations();
        if let Some(released_at_ms) = operations.released_at_ms {
            let delete_after_ms =
                released_at_ms.max(self.session.open_log_activity_ms().unwrap_or(0));
            return Err(SendOutcome::RetentionRefused(Refusal::Released {
                delete_after_ms,
            }));
        }
        let Some(sent) = sent else {
            return Ok(None);
        };
        let encoded = || {
            self.mark_for_retention(sent.keep != Keep::Forever)
                .map_err(SendOutcome::Error)?;
            serde_json::to_value(sent).map_err(|e| SendOutcome::Error(e.to_string()))
        };
        if operations.owner.first_start.is_none() && operations.owner.opened_plan.is_none() {
            // The session may already sit in a root this send didn't choose: two sends creating
            // it at once each mark the root they want, and the open takes whichever mark is
            // there. Its backup is then fixed by where it was created, so a send freezing the
            // opposite choice is refused rather than frozen outside the root it asked for.
            let backed_up = self
                .class_placement
                .as_ref()
                .map(|(class, _)| *class == StorageClass::Durable);
            if backed_up.is_some_and(|backed_up| backed_up != sent.backup) {
                return Err(SendOutcome::RetentionRefused(Refusal::BackupFixed));
            }
            return encoded().map(Some);
        }
        let kept = self.storage_policy().map_err(SendOutcome::Error)?;
        let conflict = || {
            SendOutcome::RetentionRefused(Refusal::Conflict {
                frozen: kept.policy.clone(),
            })
        };
        if kept.source != cortexkit_role_llm_runner::session_retention::RetentionSource::runner() {
            return if kept.policy == *sent {
                Ok(None)
            } else {
                Err(conflict())
            };
        }
        let first: Option<broca_protocol::BindPrincipal> = operations
            .owner
            .first_principal
            .clone()
            .map(serde_json::from_value)
            .transpose()
            .map_err(|error| SendOutcome::Error(error.to_string()))?;
        match first {
            Some(first) if principal == Some(&first) => {}
            Some(first) => {
                return Err(SendOutcome::ScopeRefused(
                    broca_core::ScopeRefusal::OwnerMismatch(Box::new(
                        broca_core::OwnerMismatch::FirstPrincipal {
                            first,
                            presented_principal: principal.cloned(),
                        },
                    )),
                ));
            }
            // The first send recorded no principal, so the session has no owner to replace its
            // policy: it stays the one broca assigned.
            None => return Err(conflict()),
        }
        if sent.backup != kept.policy.backup {
            return Err(SendOutcome::RetentionRefused(Refusal::BackupFixed));
        }
        encoded().map(Some)
    }

    /// Whether the session is nobody's: no send started or opened it, and it holds nothing. An
    /// import that was refused leaves such a session. One that lost records to a repair isn't,
    /// because the start of its first run, which names its owner, may be among them.
    fn unstarted(&self) -> bool {
        let operations = self.session.operations();
        self.empty()
            && operations.owner.first_start.is_none()
            && !crate::store_authorization::may_have_lost_owner(operations)
    }

    /// Records `session.release` from `principal`, synced, and stops the session's idle cache
    /// warming. Only the principal that made the session's first send releases it, never a
    /// parent scope's owner, and anybody a session that nobody has started
    /// ([`Self::unstarted`]); a repeat records nothing again. A queued send that no run can deliver
    /// any more is retracted in the same write ([`Self::retract_undeliverable`]). The session is
    /// deleted once no run is active or paused and no queued send can start one: by this actor when
    /// its retention deadline, the release itself, comes ([`Self::release_reply`] answers then), and
    /// by retention's pass after a restart.
    pub(super) async fn release(
        &mut self,
        principal: Option<broca_protocol::BindPrincipal>,
        scope: &broca_protocol::SendScope,
        expect: Option<&ReleaseExpect>,
    ) -> Result<(), crate::actor::ReleaseOutcome> {
        use crate::actor::ReleaseOutcome;
        let operations = self.session.operations();
        let first: Option<broca_protocol::BindPrincipal> = operations
            .owner
            .first_principal
            .clone()
            .map(serde_json::from_value)
            .transpose()
            .map_err(|error| ReleaseOutcome::Error(error.to_string()))?;
        if principal != first && !self.unstarted() {
            return Err(match first {
                Some(first) => {
                    ReleaseOutcome::NotOwner(Box::new(broca_core::OwnerMismatch::FirstPrincipal {
                        first,
                        presented_principal: principal,
                    }))
                }
                // The first send recorded no principal, so only a caller presenting none matches.
                None => ReleaseOutcome::Unowned,
            });
        }
        if operations.released_at_ms.is_none() {
            if let Some(expect) = expect {
                // The actor holds the writer lease and processes the check and append as one
                // command. If the session was closed, opening the writer adds only internal
                // bookkeeping. Neither refusal marks the session or records a release.
                if *expect != crate::store_head::revision(&self.session) {
                    return Err(self
                        .release_revision_changed(principal.as_ref(), scope)
                        .await);
                }
                let unfinished = self.unfinished_run();
                let busy = if unfinished.is_some_and(|run| run.paused.is_some()) {
                    Some(RunActiveState::paused())
                } else if self.run.is_some() || unfinished.is_some() {
                    Some(RunActiveState::active())
                } else if !operations.queue.is_empty() {
                    // Every queued send counts here, also one that can only join a run and never
                    // starts its own. The head that the caller compared doesn't show it, and if the
                    // session were deleted now, its sender would never hear what became of it.
                    Some(RunActiveState::queued())
                } else {
                    None
                };
                if let Some(state) = busy {
                    return Err(ReleaseOutcome::RunActive(state));
                }
            }
            self.mark_for_retention(true)
                .map_err(ReleaseOutcome::Error)?;
            let released = Record::Retention(Retention {
                event: RetentionEvent::Released,
                at_ms: (self.now_ms)(),
                policy: None,
            });
            let mut records = vec![released];
            records.extend(self.undeliverable().await);
            self.append_own_batch_with_media(&records, &[])
                .await
                .map_err(|error| ReleaseOutcome::Error(format!("{error:?}")))?;
        }
        if let Some(registry) = &self.registry {
            registry.stop_idle_warm(&self.key, "released");
        }
        Ok(())
    }

    /// What to retract at or after release, once no run can deliver these sends. A released
    /// session cannot start a run for a send that opted into waiting for an account, or for any
    /// send that shares its ID. Ordinary sends accepted before release can still start. None in
    /// a session frozen for a move: its chat goes on in another session, and its sends are
    /// answered as moved.
    async fn undeliverable(&self) -> Vec<Record> {
        let operations = self.session.operations();
        if self.run.is_some()
            || operations.harness_freeze.is_some()
            || self.unfinished_run().is_some()
        {
            return Vec::new();
        }
        let mut protected = HashSet::new();
        if self.checks_queued_originals() {
            use super::selected_turn::PendingOriginal;
            for pending in &operations.queue {
                match self.pending_original(pending).await {
                    PendingOriginal::Held | PendingOriginal::Retry
                        if self.reads_selected_turns() =>
                    {
                        return Vec::new();
                    }
                    original if !original.allows_action() => {
                        protected.insert(pending.submission_id.as_str());
                    }
                    _ => {}
                }
            }
        }
        let ambiguous = self.ambiguous_queued_ids();
        if operations.queue.iter().any(|pending| {
            !opted_in(pending)
                && !ambiguous.contains(pending.submission_id.as_str())
                && starts_a_run(pending)
        }) {
            return Vec::new();
        }
        // A retraction removes all queue entries with that ID.
        let mut retracted = HashSet::new();
        operations
            .queue
            .iter()
            .filter(|pending| {
                !protected.contains(pending.submission_id.as_str())
                    && retracted.insert(pending.submission_id.as_str())
            })
            .map(|pending| {
                Record::Retraction(Retraction {
                    submission_id: pending.submission_id.clone(),
                    failure: None,
                    ended: None,
                })
            })
            .collect()
    }

    /// Retracts the queued sends that a released session can't deliver any more, once its last run
    /// has ended. When the write fails, the next open of this session retries the cleanup.
    pub(super) async fn retract_undeliverable(&mut self) {
        if self.session.operations().released_at_ms.is_none() {
            return;
        }
        let records = self.undeliverable().await;
        if records.is_empty() {
            return;
        }
        if let Err(error) = self.append_own_batch_with_media(&records, &[]).await {
            tracing::warn!(
                target: "retention",
                session = %broca_core::session_addr(&self.key),
                ?error,
                "the messages left in a released chat could not be taken back",
            );
        }
    }

    /// Builds the refusal's head from the state just compared, before another command can
    /// change it. Use the same projection as a head read, without its durability flush.
    async fn release_revision_changed(
        &mut self,
        principal: Option<&broca_protocol::BindPrincipal>,
        scope: &broca_protocol::SendScope,
    ) -> crate::actor::ReleaseOutcome {
        use crate::actor::ReleaseOutcome;
        use crate::store_reads::{StoreReadOutcome, StoreReadReply, StoreReadRequest};
        let StoreReadOutcome::Served(reply) =
            Box::pin(self.store_read_snapshot(&StoreReadRequest::Head)).await
        else {
            return ReleaseOutcome::Error("the session head could not be read".into());
        };
        let built = match *reply {
            StoreReadReply::Head(Ok(built)) => *built,
            StoreReadReply::Head(Err(error)) => return ReleaseOutcome::Error(error.to_string()),
            _ => return ReleaseOutcome::Error("the session head could not be read".into()),
        };
        let Some((registry, store)) = self
            .registry
            .as_ref()
            .and_then(|registry| registry.store_runtime().map(|store| (registry, store)))
        else {
            return ReleaseOutcome::Error("the session store is not available".into());
        };
        let head = registry
            .finish_head(&store, &self.key, built, principal, scope)
            .await;
        ReleaseOutcome::RevisionChanged(Box::new(head))
    }

    /// Answers a recorded release still waiting for its answer: `deleted` when this actor just
    /// deleted the session, else `pending`.
    pub(super) fn release_reply(&mut self, deleted: bool) {
        use cortexkit_role_llm_runner::session_retention::ReleaseState;
        if let Some(reply) = self.release_waiter.take() {
            let state = if deleted {
                ReleaseState::deleted()
            } else {
                ReleaseState::pending()
            };
            let _ = reply.send(crate::actor::ReleaseOutcome::Released(state));
        }
    }

    /// Marks the session for retention's passes (`retention::store::marks`) before a record that
    /// may give it a deadline (`due`), when it is kept outside the ephemeral root, which every
    /// pass reads whole. Synced first, so no session comes due unmarked.
    pub(super) fn mark_for_retention(&self, due: bool) -> Result<(), String> {
        let outside = self
            .class_placement
            .as_ref()
            .is_some_and(|(class, _)| *class != StorageClass::Ephemeral);
        let (true, true, Some(root)) = (due, outside, self.recovery_index.as_ref()) else {
            return Ok(());
        };
        crate::retention::store::marks::mark(
            root,
            &broca_session_store::backend::SessionAddr(broca_core::session_addr(&self.key)),
        )
        .map_err(|error| format!("the session couldn't be marked for retention: {error}"))
    }

    /// `record` and, when its send freezes a storage policy, the policy's `Retention` `Set`: one
    /// batch, so the send and its policy are durable together or not at all.
    pub(super) fn with_retention_set(
        &self,
        record: Record,
        policy: Option<serde_json::Value>,
    ) -> Vec<Record> {
        let mut batch = vec![record];
        batch.extend(self.retention_set(policy));
        batch
    }

    /// The `Retention` `Set` record of the storage policy a send freezes, if it freezes one.
    pub(super) fn retention_set(&self, policy: Option<serde_json::Value>) -> Option<Record> {
        policy.map(|policy| {
            Record::Retention(Retention {
                event: RetentionEvent::Set,
                at_ms: (self.now_ms)(),
                policy: Some(policy),
            })
        })
    }

    pub(super) fn retention_timestamp(&self) -> Option<u64> {
        self.session
            .operations()
            .owner
            .first_start
            .as_ref()?
            .retention_secs?;
        Some(
            self.retention_clock
                .as_ref()
                .map_or_else(crate::actor::epoch_ms, |clock| clock.now_ms()),
        )
    }
}
