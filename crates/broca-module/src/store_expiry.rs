//! Read-side expiry and counter floors for the session store's retained sessions.

use super::*;
use broca_session_store::expired::{self, Marker};
use broca_session_store::fold::operations::Operations;
use broca_session_store::head::Residence;
use broca_session_store::session::StoredLedger;
use std::io;

#[derive(Default)]
pub(crate) struct ExpiryRead {
    pub(crate) deadline: Option<u64>,
    pub(crate) view: Option<crate::store_read::StoredLocalView>,
    /// The exact position at which a retained deadline proved the session wasn't due.
    pub(crate) unexpired_position: Option<Position>,
    pub(crate) deletion_generation: u64,
    /// Whether the session's log must be repaired before anything can be decided from it. Whoever
    /// asked has it repaired and asks again. Still set after that, it says that the session
    /// can't be repaired, and the operation goes on to the refusal of its own read.
    pub(crate) needs_repair: bool,
    pub(crate) repaired: bool,
    pub(crate) raced: bool,
    pub(crate) inconclusive: bool,
    pub(crate) has_markers: Option<bool>,
    pub(crate) checked_absent: bool,
    pub(crate) probed_class: Option<Option<StorageClass>>,
    pub(crate) retention_deadline: DeadlineDecision,
    pub(crate) clock_believed: Option<bool>,
}

#[derive(Clone, Copy, Default)]
pub(crate) enum DeadlineDecision {
    #[default]
    Unknown,
    None,
    At(u64),
}

impl DeadlineDecision {
    fn time(self) -> Option<u64> {
        match self {
            Self::At(at) => Some(at),
            Self::Unknown | Self::None => None,
        }
    }
}

impl From<Option<u64>> for DeadlineDecision {
    fn from(at: Option<u64>) -> Self {
        at.map_or(Self::None, Self::At)
    }
}

pub(super) fn deletion_generation(markers: &[Marker]) -> u64 {
    newest_marker(markers).map_or(0, |marker| marker.seq)
}

impl StoreRuntime {
    /// Rechecks a failed read that may have used a head retention removed before the read could
    /// open its log or objects. A marker is written before the head is removed and can outlive
    /// the session it names, so also check that no root has a live head. An inconclusive check
    /// does not prove deletion.
    pub(crate) fn policy_deleted_without_head(&self, key: &BindIdentity) -> bool {
        self.after_proven_deletion(key, |markers| policy_deletion(markers).map(|_| ()))
            .is_some()
    }

    /// Once no root has a live head, a failed session read can use the newest marker to give the
    /// same refusal as a read that found the address empty in the first place.
    pub(crate) fn retention_refusal_without_head(&self, key: &BindIdentity) -> Option<OpenError> {
        self.after_proven_deletion(key, |markers| {
            let marker = newest_marker(markers)?;
            Some(if marker.policy_deleted == Some(true) {
                OpenError::UnknownSession
            } else {
                OpenError::Expired {
                    expired_at_ms: marker.expired_at_ms,
                }
            })
        })
    }

    /// A run can belong to an older incarnation at the address. Use the same run lookup as a
    /// normal expiry check rather than attributing the newest marker's deadline to that run.
    pub(crate) fn run_result_refusal_without_head(
        &self,
        key: &BindIdentity,
        run: &str,
    ) -> Option<crate::serve::ServeError> {
        use crate::serve::ServeError;
        self.after_proven_deletion(key, |markers| {
            let newest = newest_marker(markers)?;
            Some(if let Some(marker) = expired_run_marker(markers, run) {
                ServeError::Expired {
                    expired_at_ms: marker.expired_at_ms,
                }
            } else if newest.policy_deleted == Some(true) {
                ServeError::UnknownSession
            } else {
                ServeError::UnknownRun(run.to_owned())
            })
        })
    }

    fn after_proven_deletion<T>(
        &self,
        key: &BindIdentity,
        reply: impl FnOnce(&[Marker]) -> Option<T>,
    ) -> Option<T> {
        let reply = reply(&self.expiry_markers(key).ok()?)?;
        matches!(
            broca_records::session_storage::session_storage_class_by(
                &self.state_root,
                &broca_core::session_addr(key),
                head_present_after_delete,
            ),
            Ok(None)
        )
        .then_some(reply)
    }

    /// Gets the identity needed to lease a possibly deleted session at boot. The caller must
    /// recheck the deletion and the absence of heads under that lease before retiring a marker.
    pub(crate) fn policy_deleted_key_at(
        &self,
        addr: &SessionAddr,
    ) -> Result<Option<BindIdentity>, expired::Error> {
        let markers = expired::read_at_address(
            &StorageClass::Ephemeral.store_root(&self.state_root),
            addr,
            self.deployment(),
        )?;
        Ok(policy_deletion(&markers).and_then(|marker| {
            let key = BindIdentity::new(
                PathBuf::from(&marker.triple.project_root),
                &marker.triple.harness,
                &marker.triple.session,
            );
            (broca_core::session_addr(&key) == addr.0).then_some(key)
        }))
    }

    pub(crate) fn expiry_markers(&self, key: &BindIdentity) -> Result<Vec<Marker>, OpenError> {
        expired::read(
            &StorageClass::Ephemeral.store_root(&self.state_root),
            &SessionAddr(broca_core::session_addr(key)),
            &triple(key),
            self.deployment(),
        )
        .map_err(|error| match error {
            expired::Error::KeyUnavailable => super::stored_key_unavailable(),
            other => OpenError::Open(format!(
                "the session's expiry marker could not be read: {other:?}"
            )),
        })
    }

    pub(crate) fn forgotten_generation(&self) -> Result<Option<u64>, OpenError> {
        expired::forgotten(&StorageClass::Ephemeral.store_root(&self.state_root)).map_err(|error| {
            OpenError::Open(format!(
                "the session expiry counter could not be read: {error:?}"
            ))
        })
    }

    /// The deadline [`Self::expiry_with_view`] decides for a session no actor holds, read without
    /// any deadline retention already knows.
    #[cfg(test)]
    pub(crate) async fn expired_at(
        &self,
        key: &BindIdentity,
        run: Option<&str>,
        now_ms: u64,
    ) -> Result<Option<u64>, OpenError> {
        self.expiry_with_view(key, run, now_ms, false, None, None)
            .await
            .map(|(deadline, _)| deadline)
    }

    #[cfg(test)]
    pub(crate) async fn expiry_with_view(
        &self,
        key: &BindIdentity,
        run: Option<&str>,
        now_ms: u64,
        actor_open: bool,
        retention: Option<&crate::retention::RetentionService>,
        known_class: Option<Option<StorageClass>>,
    ) -> Result<(Option<u64>, Option<crate::store_read::StoredLocalView>), OpenError> {
        let read = self
            .expiry_with_position(key, run, now_ms, actor_open, retention, known_class)
            .await?;
        Ok((read.deadline, read.view))
    }

    /// The expiry decision and its loaded view, for the rest of a stored read to reuse: the same
    /// deadline as the sweeper, including the expired identity left after deletion.
    /// `actor_open` says the session's actor is open: its retention timer then decides the
    /// session's deadline and deletes the session when it comes (`store_actor::expiry`), so only
    /// the expiry markers of an earlier session at the address are read here. `retention` keeps
    /// the deadlines it already knows (see [`Self::deadline_of`]). `known_class` is the root the
    /// session is kept in when the caller already found it (`Some(None)`: no root holds it).
    pub(crate) async fn expiry_with_position(
        &self,
        key: &BindIdentity,
        run: Option<&str>,
        now_ms: u64,
        actor_open: bool,
        retention: Option<&crate::retention::RetentionService>,
        known_class: Option<Option<StorageClass>>,
    ) -> Result<ExpiryRead, OpenError> {
        let markers = self.expiry_markers(key)?;
        let mut current = ExpiryRead {
            deletion_generation: deletion_generation(&markers),
            has_markers: Some(!markers.is_empty()),
            retention_deadline: if retention.is_none() {
                DeadlineDecision::None
            } else {
                DeadlineDecision::Unknown
            },
            ..Default::default()
        };
        if now_ms == 0 && markers.is_empty() {
            return Ok(current);
        }
        // A session a storage policy or a release deleted is no longer there at all (llm-runner
        // `session_retention`): its runs aren't known, and with no session at the address since,
        // the session isn't either.
        if let Some(marker) = run.and_then(|run| expired_run_marker(&markers, run)) {
            return Ok(ExpiryRead {
                deadline: Some(marker.expired_at_ms),
                ..current
            });
        }
        // Only a session with a retention policy expires, and such a session is created in the
        // ephemeral root. One kept in any other root can't expire, and an open session's actor
        // decides its own expiry, so neither view is loaded: every operation runs this check,
        // and loading the whole view here cost each read, subscribe or send of a running
        // session a full read of its log, which its actor then answered anyway. A running
        // session's log moves on between two operations, so each load was a new one.
        if actor_open {
            return Ok(current);
        }
        let class = match known_class {
            Some(class) => class,
            None => self.class_of(key)?,
        };
        current.probed_class = Some(class);
        if class.is_some_and(|class| class != StorageClass::Ephemeral) {
            return Ok(current);
        }
        // A deadline known for the session's current head, or read from its ledger alone, decides
        // it without loading the session: every open of a closed session in the ephemeral root
        // (by now most of them) would otherwise read the whole session here and drop it, before
        // its actor read it again. A session that is due is loaded all the same: its refusal
        // reads the policy, and may read the runs.
        // Distinguish a missing position from a read that expiry skipped or couldn't complete.
        let mut probed_position = None;
        if let (Some(class), Some(retention)) = (class, retention) {
            let addr = SessionAddr(broca_core::session_addr(key));
            let position =
                Session::stored_position(&self.backend(class), &addr, self.deployment()).await;
            #[cfg(all(test, feature = "test-clock"))]
            if let Ok(at) = position {
                super::closed_position_test_hook::observed(at);
            }
            match position {
                Ok(Some(position)) => {
                    #[cfg(all(test, feature = "test-clock"))]
                    self.closed_payer_test
                        .probe(crate::store_open::closed_payer::Probe::ExpiryLogEnd);
                    probed_position = Some(Some(position));
                    let deadline =
                        Box::pin(self.deadline_at(key, class, position, retention)).await;
                    if let Some(deadline) = deadline.filter(|d| d.is_none_or(|d| d > now_ms)) {
                        return Ok(ExpiryRead {
                            unexpired_position: Some(position),
                            retention_deadline: deadline.into(),
                            ..current
                        });
                    }
                }
                Ok(None) => probed_position = Some(None),
                Err(SessionError::NeedsRecovery) => {}
                Err(_) => current.inconclusive = true,
            }
        }
        let view = match class {
            Some(class) => {
                #[cfg(all(test, feature = "test-clock"))]
                self.closed_payer_test
                    .probe(crate::store_open::closed_payer::Probe::ExpiryFallback);
                match self
                    .current_view_in_tracked(key, class, "expiry", &mut current.raced)
                    .await
                {
                    // The caller has the log repaired. A refusal here would come before that, on
                    // every try, so the session would never be repaired.
                    Err(SessionError::NeedsRecovery) => {
                        return Ok(ExpiryRead {
                            needs_repair: true,
                            ..current
                        });
                    }
                    loaded => loaded.map_err(|error| view_error(key, error))?,
                }
            }
            None => None,
        };
        current.raced |=
            probed_position.is_some_and(|at| view.as_ref().map(|view| view.position()) != at);
        let Some(view) = view else {
            // The copy of a session that moved away can be deleted here. Its name stays held, so
            // it is still refused as moved, never as gone.
            self.check_absent(key, false)?;
            // A session found in its root and gone by now may have been deleted since the markers
            // were read, which then named no deletion.
            let markers = match class {
                Some(_) => self.expiry_markers(key)?,
                None => markers,
            };
            let current = ExpiryRead {
                deletion_generation: deletion_generation(&markers),
                has_markers: Some(!markers.is_empty()),
                checked_absent: true,
                ..current
            };
            let newest = newest_marker(&markers);
            if newest.is_some_and(|marker| marker.policy_deleted == Some(true)) {
                return Err(OpenError::UnknownSession);
            }
            return Ok(ExpiryRead {
                deadline: run
                    .is_none()
                    .then(|| newest.map(|m| m.expired_at_ms))
                    .flatten(),
                ..current
            });
        };
        let decision = self.deadline_decision_of(key, &view, retention).await?;
        if retention.is_some() {
            current.retention_deadline = decision;
        }
        let Some(deadline) = decision.time().filter(|deadline| *deadline <= now_ms) else {
            return Ok(ExpiryRead {
                view: Some(view),
                ..current
            });
        };
        // Nor is one expired by a clock that can't be believed: it isn't deleted then, so nobody
        // may hear that it is gone. A released session is due by its owner's word.
        if view.operations.released_at_ms.is_none() {
            current.clock_believed = retention.map(|retention| retention.clock_believed(now_ms));
        }
        if current.clock_believed == Some(false) {
            return Ok(ExpiryRead {
                view: Some(view),
                ..current
            });
        }
        // A run this session never ran isn't expired with it. Only a session already due pays
        // for reading its records to tell.
        if let Some(run) = run {
            let records = view
                .records_from(0)
                .await
                .map_err(|error| view_error(key, error))?;
            if !records.iter().any(|(_, record)| {
                matches!(record, broca_session_store::record::Record::RunStart(start) if start.run_id == run)
            }) {
                return Ok(ExpiryRead { view: Some(view), ..current });
            }
        }
        Ok(ExpiryRead {
            deadline: Some(deadline),
            view: Some(view),
            ..current
        })
    }

    /// What an operation on a session whose deadline `expired_at_ms` has come is refused with,
    /// read as `view` when it still exists. One a storage policy or a release made due reads as
    /// it will once retention has deleted it, so a caller gets the same answer before and after
    /// the pass: not there at all (llm-runner `session_retention`; the expiry marker's
    /// `policy_deleted`). Any other is expired.
    pub(crate) fn expired_refusal(
        expired_at_ms: u64,
        view: Option<&crate::store_read::StoredView<LocalBackend>>,
    ) -> OpenError {
        if view.is_some_and(|view| {
            view.operations.retention_policy.is_some() || view.operations.released_at_ms.is_some()
        }) {
            return OpenError::UnknownSession;
        }
        OpenError::Expired { expired_at_ms }
    }

    /// The deadline the session `key`, kept in the root of `class`, has at `position`, without
    /// loading a view of it: the one `retention` already knows there, else the one its ledger
    /// gives, which is then kept there. `None` when only a view can tell: the ledger doesn't
    /// read back cleanly at `position`, the session is moving, its frozen policy no longer
    /// decodes, its newest message may be newer than everything in its ledger, or a repair of its
    /// log may have written that message.
    ///
    /// It doesn't look at whether the session was left, which gives it no deadline at any
    /// position: a caller that finds the deadline has come asks [`Self::deadline_of`], which does.
    pub(crate) async fn deadline_at(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        position: Position,
        retention: &crate::retention::RetentionService,
    ) -> Option<Option<u64>> {
        let addr = SessionAddr(broca_core::session_addr(key));
        if let Some(deadline) = retention.kept_deadline(&addr.0, &position) {
            return Some(deadline);
        }
        let _slot = closed_view_load::acquire(&addr.0, "expiry").await;
        #[cfg(all(test, feature = "test-clock"))]
        self.closed_payer_test
            .probe(crate::store_open::closed_payer::Probe::ExpirySlot);
        // Another check of the session may have read it while this one waited for the slot.
        if let Some(deadline) = retention.kept_deadline(&addr.0, &position) {
            return Some(deadline);
        }
        let deadline = self
            .deadline_from_ledger(key, class, &addr, position)
            .await?;
        retention.keep_deadline(&addr.0, position, deadline);
        Some(deadline)
    }

    async fn deadline_from_ledger(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        addr: &SessionAddr,
        position: Position,
    ) -> Option<Option<u64>> {
        use crate::retention::store::{
            deadline_record, harness_freeze_blocks_deletion, has_work, session_deadline_at,
        };
        let ledger = Box::pin(StoredLedger::project_at(
            self.backend(class),
            addr.clone(),
            &triple(key),
            self.deployment(),
            Some(position),
            deadline_record,
            &[],
        ))
        .await
        .ok()??;
        let ledger = ClosedProjection::new(ledger);
        if !matches!(ledger.head().residence, Residence::Local(())) {
            return None;
        }
        let operations = ledger.operations();
        if without_retention(operations) {
            return Some(None);
        }
        let timed = operations.retention_policy.is_some() || operations.released_at_ms.is_some();
        // Neither needs a record: a harness move holds the session, or it still has work to do.
        if harness_freeze_blocks_deletion(operations).is_some() || (timed && has_work(operations)) {
            return session_deadline_at(&[], operations, None).ok();
        }
        let whole = ledger.whole_ledger().await.ok()?;
        // Whether a repair's message counts depends on the time of the message before it, which
        // may be sealed.
        let repaired = whole.records.iter().any(|(_, record)| {
            matches!(record, broca_session_store::record::Record::RecoveryCut(cut) if cut.loss_aware)
        });
        if timed && repaired {
            return None;
        }
        // The older retention seconds are decided by the ledger's records alone.
        let activity = if timed {
            whole.newest_activity_ms?
        } else {
            None
        };
        session_deadline_at(&whole.records, operations, activity).ok()
    }

    /// The deadline of the session `key`, kept in the ephemeral root and read as `view`, by the
    /// rule retention's pass deletes it by (`retention::store::session_deadline`): a storage
    /// policy its starter froze, else its older retention seconds, ended sooner by a release. That
    /// rule gives a session frozen for a move to another harness no deadline.
    /// The session's records are read only when `retention` doesn't already know its deadline at
    /// the view's position; what they give is kept there, so each operation on a closed session
    /// doesn't read its whole history again.
    pub(crate) async fn deadline_of(
        &self,
        key: &BindIdentity,
        view: &crate::store_read::StoredView<LocalBackend>,
        retention: Option<&crate::retention::RetentionService>,
    ) -> Result<Option<u64>, OpenError> {
        self.deadline_decision_of(key, view, retention)
            .await
            .map(DeadlineDecision::time)
    }

    async fn deadline_decision_of(
        &self,
        key: &BindIdentity,
        view: &crate::store_read::StoredView<LocalBackend>,
        retention: Option<&crate::retention::RetentionService>,
    ) -> Result<DeadlineDecision, OpenError> {
        let operations = &view.operations;
        if self.keeps_off(&SessionAddr(broca_core::session_addr(key))) {
            return Ok(DeadlineDecision::Unknown);
        }
        if without_retention(operations) {
            return Ok(DeadlineDecision::None);
        }
        let addr = broca_core::session_addr(key);
        let position = view.position();
        if let Some(deadline) = retention.and_then(|known| known.kept_deadline(&addr, &position)) {
            return Ok(deadline.into());
        }
        let records = view
            .records_from(0)
            .await
            .map_err(|error| view_error(key, error))?;
        // A frozen policy that no longer decodes can't be decided, so it expires nothing, as the
        // pass deletes nothing it can't decide.
        let Ok(deadline) = crate::retention::store::session_deadline(&records, operations) else {
            return Ok(DeadlineDecision::Unknown);
        };
        if let Some(known) = retention {
            known.keep_deadline(&addr, position, deadline);
        }
        Ok(deadline.into())
    }
}

/// Whether the session's folded state alone says it has no deadline: its first run set no
/// retention seconds, and it has no storage policy and no release.
pub(crate) fn without_retention(operations: &Operations) -> bool {
    operations.retention_policy.is_none()
        && operations.released_at_ms.is_none()
        && operations
            .owner
            .first_start
            .as_ref()
            .is_some_and(|start| start.retention_secs.is_none())
}

fn expired_run_marker<'a>(markers: &'a [Marker], run: &str) -> Option<&'a Marker> {
    markers
        .iter()
        .filter(|marker| marker.policy_deleted != Some(true))
        .find(|marker| marker.runs.iter().any(|id| id == run))
}

fn newest_marker(markers: &[Marker]) -> Option<&Marker> {
    markers.iter().max_by_key(|marker| marker.seq)
}

fn policy_deletion(markers: &[Marker]) -> Option<&Marker> {
    newest_marker(markers).filter(|marker| marker.policy_deleted == Some(true))
}

fn head_present_after_delete(head: &Path) -> io::Result<bool> {
    let error = match super::head_present(head) {
        Ok(present) => return Ok(present),
        Err(error) => error,
    };
    // On Windows a lookup through a directory pending deletion can fail with access denied
    // rather than not found. Neither error proves deletion. Check the directory entries for
    // the head itself, or, if that directory can't be listed, for the directory's own name.
    let folder = head.parent().expect("head has an address directory");
    match directory_lists(folder, head) {
        Ok(present) => Ok(present),
        Err(_) => {
            let heads = folder.parent().expect("address directory has a parent");
            if matches!(directory_lists(heads, folder), Ok(false)) {
                Ok(false)
            } else {
                Err(error)
            }
        }
    }
}

fn directory_lists(folder: &Path, path: &Path) -> io::Result<bool> {
    let name = path.file_name().expect("head and address paths have names");
    for entry in std::fs::read_dir(folder)? {
        if entry?.file_name().eq_ignore_ascii_case(name) {
            return Ok(true);
        }
    }
    Ok(false)
}
