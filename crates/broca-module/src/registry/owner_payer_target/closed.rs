use broca_core::{AdoptionRefusal, SessionOwnershipV1};
use broca_protocol::{BindPrincipal, BindScope};
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::SessionAddr;
use broca_session_store::codec::Id128;
use broca_session_store::record::BillingBinding;
use broca_session_store::session::Position;

use super::{
    adoption_refusal, compare_scope_owner, exact_key, unreadable_history, ClosedOwnerPayerTarget,
    LineageKey, LineageRegistry, StoredScopeOwner,
};
use crate::registry::OpenError;
use crate::serve::ServeError;
use crate::session_cmd::OwnerPayerReply;
use crate::store_authorization::{OwnershipChecks, PayerFacts};
use crate::store_open::{DeadlineDecision, OwnershipProbe};
use crate::store_reads::query;

#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClosedOwnerUnavailable {
    Closing,
    RepairDependent,
    Raced,
    Inconclusive,
}

#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClosedOwnerRead {
    Absent,
    NoScope,
    AwaitingImport,
    Left,
    Expired,
    PolicyDeleted,
    DifferentOwner,
    /// The stored owner binds, and nothing of this chat can go to another payer by it.
    NothingToCompare,
    SameOwner,
    Unavailable(ClosedOwnerUnavailable),
}

impl ClosedOwnerRead {
    #[doc(hidden)]
    pub fn needs_no_observation(self) -> bool {
        matches!(
            self,
            Self::Absent
                | Self::NoScope
                | Self::AwaitingImport
                | Self::Left
                | Self::Expired
                | Self::PolicyDeleted
                | Self::DifferentOwner
                | Self::NothingToCompare
        )
    }
}

/// A decision about the stored state read for authorization, not permission to write or spend.
#[doc(hidden)]
pub struct ClosedBindAuthorization {
    target: ClosedOwnerPayerTarget,
    refusal: Option<AdoptionRefusal>,
    read: ClosedOwnerRead,
    stored: Option<ClosedOwnerSession>,
}

impl ClosedBindAuthorization {
    #[doc(hidden)]
    pub fn target(&self) -> &ClosedOwnerPayerTarget {
        &self.target
    }

    #[doc(hidden)]
    pub fn refusal(&self) -> Option<&AdoptionRefusal> {
        self.refusal.as_ref()
    }

    #[doc(hidden)]
    pub fn read(&self) -> ClosedOwnerRead {
        self.read
    }

    #[doc(hidden)]
    pub fn stored(&self) -> Option<&ClosedOwnerSession> {
        self.stored.as_ref()
    }

    /// For the stored owner's bind that can't change the payer now: the comparison found nothing to
    /// compare, or the chat is frozen.
    #[doc(hidden)]
    #[must_use]
    pub fn with_nothing_to_compare(mut self) -> Self {
        if self.read == ClosedOwnerRead::SameOwner {
            self.read = ClosedOwnerRead::NothingToCompare;
        }
        self
    }

    /// The closed proof cannot settle retention here. Let the ordinary opener judge it,
    /// but only for the authenticated stored owner of a locally held, unfrozen chat.
    #[doc(hidden)]
    pub fn needs_retention_open(&self) -> bool {
        self.read == ClosedOwnerRead::SameOwner
            && self.stored.as_ref().is_some_and(|stored| {
                stored.deadline == RetentionDeadline::Unknown && !stored.frozen()
            })
    }

    #[cfg(all(test, feature = "test-clock"))]
    pub(crate) fn with_stale_same_owner_decision_for_test(mut self) -> Self {
        self.read = ClosedOwnerRead::SameOwner;
        self
    }
}

/// The deadline checked by the ownership read, not the bind's own time limit.
#[doc(hidden)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum RetentionDeadline {
    None,
    At { at_ms: u64, released: bool },
    Unknown,
}

#[doc(hidden)]
pub struct ClosedOwnerSession {
    class: StorageClass,
    position: Position,
    facts: PayerFacts,
    checks: OwnershipChecks,
    deadline: RetentionDeadline,
    clock_believed: Option<bool>,
    complete_tail: bool,
}

impl ClosedOwnerSession {
    #[doc(hidden)]
    pub fn class(&self) -> StorageClass {
        self.class
    }

    #[doc(hidden)]
    pub fn position(&self) -> Position {
        self.position
    }

    #[doc(hidden)]
    pub fn session_id(&self) -> Id128 {
        self.facts.session_id
    }

    #[doc(hidden)]
    pub fn incarnation(&self) -> Id128 {
        self.facts.incarnation
    }

    #[doc(hidden)]
    pub fn ownership(&self) -> &SessionOwnershipV1 {
        &self.checks.owner
    }

    #[doc(hidden)]
    pub fn episodes(&self) -> u64 {
        self.facts.episodes
    }

    #[doc(hidden)]
    pub fn binding(&self) -> Option<&BillingBinding> {
        self.facts.binding.as_ref()
    }

    #[doc(hidden)]
    pub fn frozen(&self) -> bool {
        self.facts.frozen
    }

    #[doc(hidden)]
    pub fn awaiting_admission(&self) -> bool {
        self.facts.awaiting_admission
    }

    #[doc(hidden)]
    pub fn owner_lost(&self) -> bool {
        self.checks.owner_lost
    }

    #[doc(hidden)]
    pub fn deadline(&self) -> RetentionDeadline {
        self.deadline
    }

    /// Clock judgment already made by the ordinary expiry check at this position, if it tested a
    /// due time without an owner's release. `None` is not a judgment that the clock is wrong.
    #[doc(hidden)]
    pub fn retention_clock_believed(&self) -> Option<bool> {
        self.clock_believed
    }

    pub(super) fn retention_expiry_reply(&self, expired_at_ms: u64) -> OwnerPayerReply {
        if self.facts.has_policy || self.facts.released {
            OwnerPayerReply::PolicyDeleted
        } else {
            OwnerPayerReply::Expired { expired_at_ms }
        }
    }

    /// A view can answer ownership while ignoring a torn suffix. A payer match or an existing
    /// restriction on spending cannot be confirmed unless the decoder reached the full log.
    #[doc(hidden)]
    pub fn complete_tail(&self) -> bool {
        self.complete_tail
    }
}

impl LineageRegistry {
    /// Performs the existing bind admission before exposing the facts of its ownership read.
    /// The caller keeps using the ordinary admission path unless it captured a closed candidate.
    #[doc(hidden)]
    pub async fn bind_adoption_refusal_closed(
        &self,
        key: &LineageKey,
        principal: Option<&BindPrincipal>,
        scope: &BindScope,
        target: ClosedOwnerPayerTarget,
    ) -> Result<ClosedBindAuthorization, ServeError> {
        let mut probe = OwnershipProbe::default();
        let runtime = self.store_runtime();
        let mut terminal = None;
        let expiry = match &runtime {
            Some(runtime) => self.probe_bind_expiry(runtime, key, None).await,
            None => Ok(Default::default()),
        };
        let store = match expiry {
            Ok(read) => {
                probe.note_expiry(&read);
                if let Some(deadline) = read.deadline {
                    terminal = Some(
                        match crate::store_open::StoreRuntime::expired_refusal(
                            deadline,
                            read.view.as_deref(),
                        ) {
                            OpenError::UnknownSession => ClosedOwnerRead::PolicyDeleted,
                            OpenError::Expired { .. } => ClosedOwnerRead::Expired,
                            _ => ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::Inconclusive),
                        },
                    );
                    Ok(None)
                } else if read.needs_repair {
                    Ok(None)
                } else {
                    self.store_holding(key)
                }
            }
            Err(OpenError::UnknownSession)
                if runtime
                    .as_ref()
                    .is_some_and(|store| store.policy_deleted_without_head(key)) =>
            {
                terminal = Some(ClosedOwnerRead::PolicyDeleted);
                Ok(None)
            }
            Err(_) => {
                // Ordinary bind ignores this error, but its eventual answer can't establish
                // that the stored state was reliable throughout authorization.
                probe.inconclusive = true;
                self.store_holding(key)
            }
        }
        .map_err(|error| unreadable_history(error.to_string()))?;

        let mut checks: OwnershipChecks = Default::default();
        let mut absent = false;
        if let Some(store) = &store {
            let answer = store
                .read_probed(
                    self,
                    key,
                    query::AuthorizationChecks,
                    None,
                    (false, Some(&mut probe)),
                )
                .await
                .map_err(crate::store_reads::open_error)
                .map_err(|error| unreadable_history(error.to_string()))?;
            probe.note_holding_read();
            match answer {
                Some((answer, position)) => {
                    checks = *answer.map_err(unreadable_history)?;
                    probe.inconclusive |= position.is_none()
                        || probe.session.as_ref().map(|session| session.position) != position;
                }
                None if !probe.repair_dependent => absent = probe.prove_absence(store, key),
                None => {}
            }
            self.note_owner(key, &checks.owner);
        } else if terminal.is_none() && !probe.repair_dependent {
            if let Some(runtime) = &runtime {
                probe.note_class(None);
                absent = probe.prove_absence(runtime, key);
            }
        }

        // A reservation is an admission restriction, never proof of a recorded owner.
        // If recovery prevented reading ownership, do not apply adoption to a default owner.
        // The reopened actor will answer the check from its recovered history.
        let refusal = if probe.repair_dependent && probe.session.is_none() {
            None
        } else {
            self.with_scope_reservation(key, checks.owner.clone())
                .await
                .map_err(unreadable_history)
                .and_then(|owner| adoption_refusal(&owner, principal, scope))?
        };
        let (read, stored) = if target.was_closing() {
            (
                ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::Closing),
                None,
            )
        } else if !exact_key(target.key(), key) || !target.is_current(self) || probe.raced {
            (
                ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::Raced),
                None,
            )
        } else if probe.inconclusive {
            (
                ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::Inconclusive),
                None,
            )
        } else if let Some(terminal) = terminal {
            (terminal, None)
        } else if probe.repair_dependent {
            (repair_dependent(), None)
        } else if let Some(at) = probe.session.take() {
            let deadline = retention_deadline(probe.deadline, at.class, &at.facts);
            let left = store
                .as_ref()
                .map(|store| store.was_left(&SessionAddr(broca_core::session_addr(key))))
                .transpose();
            let owner = compare_scope_owner(&checks.owner, scope);
            let inconclusive = ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::Inconclusive);
            let read = if left == Ok(Some(true)) {
                ClosedOwnerRead::Left
            } else if checks.owner_lost {
                inconclusive
            } else if !at.facts.frozen && (!at.complete_tail || at.facts.open_change) {
                repair_dependent()
            } else {
                let admission_decided =
                    left == Ok(Some(false)) && deadline != RetentionDeadline::Unknown;
                match owner {
                    StoredScopeOwner::Different => ClosedOwnerRead::DifferentOwner,
                    // A first-admission route may bind, but a send still refuses linked
                    // spending over an unrecorded past, including an import's seed.
                    _ if admission_decided
                        && at.facts.awaiting_admission
                        && at.facts.binding.is_none() =>
                    {
                        ClosedOwnerRead::AwaitingImport
                    }
                    StoredScopeOwner::NoScope
                        if admission_decided && !at.facts.awaiting_admission =>
                    {
                        ClosedOwnerRead::NoScope
                    }
                    StoredScopeOwner::Same => ClosedOwnerRead::SameOwner,
                    StoredScopeOwner::NoScope => inconclusive,
                }
            };
            (
                read,
                Some(ClosedOwnerSession {
                    class: at.class,
                    position: at.position,
                    facts: at.facts,
                    checks,
                    deadline,
                    clock_believed: probe.clock_believed_at(at.position),
                    complete_tail: at.complete_tail,
                }),
            )
        } else if absent {
            (ClosedOwnerRead::Absent, None)
        } else {
            (
                ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::Inconclusive),
                None,
            )
        };
        // A move or restore can hold the address without changing its registry slot. The
        // terminal and first-admission answers must not turn such a barrier into a success.
        let read = match read {
            ClosedOwnerRead::NoScope
            | ClosedOwnerRead::AwaitingImport
            | ClosedOwnerRead::Expired
            | ClosedOwnerRead::PolicyDeleted
            | ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::RepairDependent)
                if self.check_move(key, true).is_err() =>
            {
                ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::Inconclusive)
            }
            read => read,
        };
        Ok(ClosedBindAuthorization {
            target,
            refusal,
            read,
            stored,
        })
    }
}

fn repair_dependent() -> ClosedOwnerRead {
    ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::RepairDependent)
}

fn retention_deadline(
    decision: DeadlineDecision,
    class: StorageClass,
    facts: &PayerFacts,
) -> RetentionDeadline {
    if matches!(decision, DeadlineDecision::None) || facts.without_retention {
        return RetentionDeadline::None;
    }
    if class != StorageClass::Ephemeral {
        return if facts.has_policy || facts.released {
            RetentionDeadline::Unknown
        } else {
            RetentionDeadline::None
        };
    }
    match decision {
        DeadlineDecision::At(at_ms) => RetentionDeadline::At {
            at_ms,
            released: facts.released,
        },
        DeadlineDecision::Unknown => RetentionDeadline::Unknown,
        DeadlineDecision::None => RetentionDeadline::None,
    }
}
