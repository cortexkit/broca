use broca_protocol::BindIdentity;
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::SessionAddr;
use broca_session_store::head::Residence;
use broca_session_store::session::{Position, Session, SessionError};

use crate::store_authorization::PayerFacts;
use crate::store_open::{triple, DeadlineDecision, ExpiryRead, StoreRuntime};
use crate::store_read::StoredLocalView;
use crate::LineageRegistry;

/// Evidence collected while serving the ordinary authorization checks, not a second ownership
/// read. It distinguishes a complete answer at the original position from a repaired,
/// repinned or incomplete one.
#[derive(Default)]
pub(crate) struct OwnershipProbe {
    class: Option<Option<StorageClass>>,
    // Outer None means no read took place. An observed missing position is not proof of absence:
    // a damaged committed head can also have no readable position.
    position: Option<Option<Position>>,
    markers: Option<(bool, u64)>,
    checked_absent: bool,
    pub(crate) raced: bool,
    pub(crate) inconclusive: bool,
    pub(crate) repair_dependent: bool,
    pub(crate) deadline: DeadlineDecision,
    clock_believed: Option<(Position, bool)>,
    pub(crate) session: Option<ProbedOwnerSession>,
}

pub(crate) struct ProbedOwnerSession {
    pub(crate) class: StorageClass,
    pub(crate) position: Position,
    pub(crate) facts: PayerFacts,
    pub(crate) complete_tail: bool,
}

impl OwnershipProbe {
    pub(crate) fn note_class(&mut self, class: Option<StorageClass>) {
        self.raced |= self.class.is_some_and(|earlier| earlier != class);
        self.class = Some(class);
    }

    pub(in crate::store_open) fn note_position(&mut self, position: Option<Position>) {
        self.raced |= self.position.is_some_and(|earlier| earlier != position);
        self.position = Some(position);
    }

    pub(crate) fn note_position_result(
        &mut self,
        class: StorageClass,
        position: &Result<Option<Position>, SessionError>,
    ) {
        self.note_class(Some(class));
        match position {
            Ok(at) => self.note_position(*at),
            Err(SessionError::NeedsRecovery) => self.repair_dependent = true,
            Err(_) => self.inconclusive = true,
        }
    }

    pub(crate) fn note_expiry(&mut self, expiry: &ExpiryRead) {
        if let Some(class) = expiry.probed_class {
            self.note_class(class);
        }
        if let Some(at) = expiry
            .unexpired_position
            .or_else(|| expiry.view.as_ref().map(|view| view.position()))
        {
            self.note_position(Some(at));
        } else if expiry.checked_absent {
            self.note_position(None);
        }
        if let (Some(believed), Some(view)) = (expiry.clock_believed, &expiry.view) {
            self.clock_believed = Some((view.position(), believed));
        }
        if let Some(has_markers) = expiry.has_markers {
            let markers = (has_markers, expiry.deletion_generation);
            self.raced |= self.markers.is_some_and(|earlier| earlier != markers);
            self.markers = Some(markers);
        }
        self.checked_absent |= expiry.checked_absent;
        self.repair_dependent |= expiry.repaired || expiry.needs_repair;
        self.raced |= expiry.raced;
        self.inconclusive |= expiry.inconclusive;
        self.deadline = expiry.retention_deadline;
    }

    pub(crate) fn clock_believed_at(&self, position: Position) -> Option<bool> {
        self.clock_believed
            .filter(|(at, _)| *at == position)
            .map(|(_, believed)| believed)
    }

    pub(super) fn projected(&mut self, class: StorageClass, at: Position, payer: &PayerFacts) {
        self.session = Some(ProbedOwnerSession {
            class,
            position: at,
            facts: payer.clone(),
            complete_tail: true,
        });
    }

    pub(crate) async fn note_view(
        &mut self,
        store: &StoreRuntime,
        key: &BindIdentity,
        class: StorageClass,
        view: &StoredLocalView,
        registry: &LineageRegistry,
    ) {
        let at = view.position();
        self.note_class(Some(class));
        self.note_position(Some(at));
        let current =
            Session::stored_position(&store.backend(class), view.address(), store.deployment())
                .await;
        self.note_position_result(class, &current);
        self.raced |= registry.slot_state(key).is_some();
        self.inconclusive |= view.head().triple != triple(key);
        self.session = Some(ProbedOwnerSession {
            class,
            position: at,
            facts: PayerFacts::new(view.head(), &view.operations),
            complete_tail: view.open_log() == (at.log, at.len),
        });
    }

    /// A default ownership answer is not evidence that the address is free. Reuse the marker
    /// and movement checks already done by expiry where possible, and distinguish an uncommitted
    /// creation from an unreadable or damaged committed head.
    pub(crate) fn prove_absence(&mut self, store: &StoreRuntime, key: &BindIdentity) -> bool {
        if matches!(self.position, Some(Some(_))) {
            self.raced = true;
        }
        if self.raced
            || self.inconclusive
            || self.repair_dependent
            || !matches!(self.markers, Some((false, _)))
        {
            return false;
        }
        if !self.checked_absent && store.check_absent(key, false).is_err() {
            return false;
        }
        let Ok(class) = store.class_of(key) else {
            return false;
        };
        self.note_class(class);
        if self.raced {
            return false;
        }
        let Some(class) = class else { return true };
        let Ok(Some((stored, _))) = store
            .backend(class)
            .read_stored_head(&SessionAddr(broca_core::session_addr(key)))
        else {
            return false;
        };
        broca_session_store::head::open(&stored, store.deployment()).is_ok_and(|(head, _)| {
            head.triple == triple(key) && matches!(head.residence, Residence::Creating(_))
        })
    }

    pub(crate) fn note_holding_read(&mut self) {
        // The ordinary store selection already found a head. If the read found no class,
        // that is a disappearance, not evidence that the address was never used.
        self.raced |= self.class == Some(None);
    }
}

#[cfg(all(test, feature = "test-clock"))]
pub(crate) mod closed_position_test_hook {
    use std::cell::RefCell;

    use super::Position;

    type AfterProbe = Box<dyn FnOnce(Option<Position>)>;

    thread_local! {
        static AFTER_PROBE: RefCell<Option<AfterProbe>> = const { RefCell::new(None) };
    }

    /// Runs immediately after the next successful expiry or authorization position read on this
    /// thread, before the ordinary read can reopen the head for its fallback view.
    pub(crate) fn after_next_probe(hook: impl FnOnce(Option<Position>) + 'static) {
        AFTER_PROBE.with(|pending| assert!(pending.borrow_mut().replace(Box::new(hook)).is_none()));
    }

    pub(crate) fn observed(position: Option<Position>) {
        if let Some(hook) = AFTER_PROBE.with(|pending| pending.borrow_mut().take()) {
            hook(position);
        }
    }
}
