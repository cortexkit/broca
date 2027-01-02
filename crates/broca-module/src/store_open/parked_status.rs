//! A closed position at which the reader need not open a recovering actor before serving status.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use broca_protocol::{BindIdentity, BindPrincipal, RunId};
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{SessionAddr, SessionBackend};
use broca_session_store::head::Residence;
use broca_session_store::idindex::IdKind;
use broca_session_store::session::{Position, ProjectedLedger, Session, StoredLedger};

use super::{ClosedProjection, StoreRuntime};
use crate::store_reads::{StoreReadReply, StoreReadRequest};
use crate::store_status::{Reader, StatusMemo, StatusSource};

mod send_memo;

const MAX_POSITIONS: usize = 1024;
// Include the full bind identity, not only the store address, which is a short hash.
const MAX_KEY_BYTES: usize = 512;

#[derive(Default)]
pub(super) struct ParkedStatus(Mutex<Positions>);

#[derive(Default)]
struct Positions {
    entries: HashMap<BindIdentity, SafePosition>,
    order: VecDeque<BindIdentity>,
    sends: send_memo::SendMemo<StatusMemo>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct SafePosition {
    class: StorageClass,
    at: Position,
    incarnation: [u8; 16],
    history_version: u64,
}

impl Positions {
    fn remove(&mut self, key: &BindIdentity) {
        if self.entries.remove(key).is_some() {
            self.order.retain(|older| older != key);
            self.sends.remove_session(key);
        }
    }
}

impl ParkedStatus {
    fn lock(&self) -> std::sync::MutexGuard<'_, Positions> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl StoreRuntime {
    /// Learn from a validated closed view or the durable session at idle close. A queued
    /// send can become ready even if the position hasn't changed, so don't keep queued work.
    pub(crate) fn keep_parked_status<B: SessionBackend>(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        session: &Session<B>,
    ) {
        if key.project_root.as_os_str().len() + key.harness.len() + key.session.len()
            > MAX_KEY_BYTES
            || !matches!(session.head().residence, Residence::Local(()))
        {
            return;
        }
        let mut cache = self.parked_status.lock();
        if !session.operations.queue.is_empty()
            || crate::store_actor::recovery_changes_reads(&session.operations)
        {
            cache.remove(key);
            return;
        }
        Self::keep_status_position(
            &mut cache,
            key,
            SafePosition {
                class,
                at: session.position(),
                incarnation: session.head().incarnation.0,
                history_version: session.head().history_version,
            },
        );
    }

    fn keep_status_position(cache: &mut Positions, key: &BindIdentity, position: SafePosition) {
        if cache.entries.get(key) == Some(&position) {
            return;
        }
        cache.remove(key);
        if cache.entries.len() == MAX_POSITIONS {
            if let Some(old) = cache.order.pop_front() {
                cache.entries.remove(&old);
                cache.sends.remove_session(&old);
            }
        }
        cache.entries.insert(key.clone(), position);
        cache.order.push_back(key.clone());
    }

    fn keep_status_memo(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        at: Position,
        request: &StoreReadRequest,
        mut facts: StatusMemo,
    ) {
        let mut cache = self.parked_status.lock();
        if cache
            .entries
            .get(key)
            .is_some_and(|entry| entry.class == class && entry.at == at)
        {
            if let Some(previous) = cache.sends.get(key, request, true) {
                facts.keep_previous(&previous);
            }
            let bytes = facts.bytes;
            cache.sends.keep(key, request, facts, bytes);
        }
    }

    pub(crate) fn parked_send_status_memory(&self) -> broca_wire::ParkedSendStatusCounts {
        self.parked_status.lock().sends.memory()
    }

    pub(super) fn parked_status_memo(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        at: Position,
        request: &StoreReadRequest,
    ) -> Option<Arc<StatusMemo>> {
        let mut cache = self.parked_status.lock();
        let matches = cache
            .entries
            .get(key)
            .is_some_and(|entry| entry.class == class && entry.at == at);
        cache.sends.get(key, request, matches).or_else(|| {
            // Actor close may already have learned the needed receipt while preparing status.
            let StoreReadRequest::AuthorizationRead(access) = request else {
                return None;
            };
            let (assigned, send_id) = access.send.as_ref()?;
            let status = StoreReadRequest::SendStatus {
                assigned: assigned.clone(),
                send_id: send_id.clone(),
                principal: None,
                include_replaced: false,
                recheck_access: false,
            };
            cache.sends.get(key, &status, matches)
        })
    }

    pub(super) fn keep_projected_status_memo<B: SessionBackend>(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        ledger: &ProjectedLedger<B>,
        request: &StoreReadRequest,
        memo: Option<StatusMemo>,
    ) {
        if !ledger.operations().queue.is_empty()
            || crate::store_actor::recovery_changes_reads(ledger.operations())
            || !matches!(ledger.head().residence, Residence::Local(()))
            || key.project_root.as_os_str().len() + key.harness.len() + key.session.len()
                > MAX_KEY_BYTES
        {
            return;
        }
        let at = ledger.position();
        let safe = SafePosition {
            class,
            at,
            incarnation: ledger.head().incarnation.0,
            history_version: ledger.head().history_version,
        };
        Self::keep_status_position(&mut self.parked_status.lock(), key, safe);
        if let Some(memo) = memo {
            self.keep_status_memo(key, class, at, request, memo);
        }
    }

    /// After checking session expiry, use cached run or send facts without opening a whole view
    /// if the closed session is still at the position known not to need recovery.
    pub(super) async fn read_parked_status(
        &self,
        registry: &crate::LineageRegistry,
        key: &BindIdentity,
        class: StorageClass,
        checked_at: Option<Position>,
        request: &StoreReadRequest,
        deletion_generation: u64,
    ) -> Option<(StoreReadReply, Position)> {
        let send = matches!(request, StoreReadRequest::SendStatus { .. });
        let status = send
            || matches!(
                request,
                StoreReadRequest::RunStatus(_) | StoreReadRequest::RunStatusReply(_)
            );
        if (!status && request.parked_run().is_none()) || registry.slot_state(key).is_some() {
            return None;
        }
        let position = self
            .checked_status_position(registry, key, class, checked_at)
            .await;
        if status {
            let facts = {
                let mut cache = self.parked_status.lock();
                let matches = position
                    .as_ref()
                    .is_some_and(|(_, checked)| cache.entries.get(key) == Some(checked));
                cache.sends.get(key, request, matches)
            };
            if let (Some(facts), Some((addr, cached))) = (facts, &position) {
                let source =
                    StatusSource::<broca_session_store::backend::LocalBackend>::memo(&facts)
                        .with_deletion_generation(deletion_generation)
                        .with_cache(Some(&self.cache));
                let reply = Box::pin(self.read_status_source(class, addr, &source, request)).await;
                if send {
                    self.parked_status.lock().sends.count(reply.is_some());
                }
                if let Some(reply) = reply.filter(|_| registry.slot_state(key).is_none()) {
                    return Some((reply, cached.at));
                }
            } else if send {
                self.parked_status.lock().sends.count(false);
            }
        }
        let (addr, cached) = position?;
        let run = request.parked_run()?;
        let run_key = (
            addr,
            cached.incarnation,
            cached.history_version,
            run.0.clone(),
        );
        let settled = self.settled_runs();
        let reply = match request {
            StoreReadRequest::RunAdmission(_) => {
                StoreReadReply::RunAdmission(Ok(Some(settled.parked_admission(&run_key)?)))
            }
            StoreReadRequest::RunStatus(_) | StoreReadRequest::RunStatusReply(_) => {
                let status = settled.parked_status(
                    &run_key,
                    cached.at,
                    crate::store_awaits::Labels(Some(self.executor.clone()), None),
                )?;
                if matches!(request, StoreReadRequest::RunStatus(_)) {
                    StoreReadReply::RunStatus(status)
                } else {
                    StoreReadReply::RunStatusReply(status.map(Into::into))
                }
            }
            _ => return None,
        };
        Some((reply, cached.at))
    }

    pub(super) async fn read_cold_status(
        &self,
        registry: &crate::LineageRegistry,
        key: &BindIdentity,
        class: StorageClass,
        at: Option<Position>,
        request: &StoreReadRequest,
        deletion_generation: u64,
    ) -> Option<(StoreReadReply, Position)> {
        if !matches!(
            request,
            StoreReadRequest::SendStatus { .. }
                | StoreReadRequest::RunStatus(_)
                | StoreReadRequest::RunStatusReply(_)
        ) || registry.slot_state(key).is_some()
        {
            return None;
        }
        let addr = SessionAddr(broca_core::session_addr(key));
        // The encoded log and the projected records can still be large. Share the view
        // builder's admission limit, and release it before the caller can open an actor.
        let _slot =
            crate::closed_view_load::acquire(&addr.0, super::stored_view_reason(request, false))
                .await;
        if registry.slot_state(key).is_some() {
            return None;
        }
        let backend = self.backend(class);
        let ledger = Box::pin(StoredLedger::project_at(
            &backend,
            addr.clone(),
            &super::triple(key),
            self.deployment(),
            at,
            crate::store_status::project_record,
            &[IdKind::RunId, IdKind::SendId, IdKind::SubmissionId],
        ))
        .await
        .ok()??;
        let ledger = ClosedProjection::new(ledger);
        let proved = ledger.position();
        if !matches!(ledger.head().residence, Residence::Local(()))
            || crate::store_actor::recovery_changes_reads(ledger.operations())
            || Session::stored_position(&backend, &addr, self.deployment())
                .await
                .ok()?
                != Some(proved)
            || registry.slot_state(key).is_some()
        {
            return None;
        }
        let source = StatusSource::ledger(&ledger)
            .with_deletion_generation(deletion_generation)
            .with_cache(Some(&self.cache));
        let reply = Box::pin(self.read_status_source(class, &addr.0, &source, request)).await?;
        // A queued send can come to need recovery just because time passed (it expires), with no
        // new record. Don't keep status facts read at a position where that can happen.
        if crate::store_actor::recovery_changes_reads(ledger.operations())
            || Session::stored_position(&backend, &addr, self.deployment())
                .await
                .ok()?
                != Some(proved)
            || registry.slot_state(key).is_some()
        {
            return None;
        }
        self.keep_projected_status_memo(key, class, &ledger, request, source.take_memo());
        Some((reply, proved))
    }

    /// Answers a poll of a send's status that the session's open actor sent to storage, from the
    /// ledger exactly at `at`, the position the actor named, without loading a view. `None` when
    /// the ledger there can't answer it, or the head has changed since: a view then decides.
    /// A writer cannot open a moving head, and freezing the head changes its version, so a
    /// position named by the actor cannot pin a moving head.
    pub(crate) async fn read_open_send_status(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        at: Position,
        request: &StoreReadRequest,
        deletion_generation: u64,
    ) -> Option<StoreReadReply> {
        if !matches!(request, StoreReadRequest::SendStatus { .. }) {
            return None;
        }
        let addr = SessionAddr(broca_core::session_addr(key));
        let _slot = crate::closed_view_load::acquire(&addr.0, request.name()).await;
        let ledger = Box::pin(StoredLedger::project_at(
            self.backend(class),
            addr.clone(),
            &super::triple(key),
            self.deployment(),
            Some(at),
            crate::store_status::project_record,
            &[IdKind::RunId, IdKind::SendId, IdKind::SubmissionId],
        ))
        .await
        .ok()??;
        let ledger = ClosedProjection::new(ledger);
        let source = StatusSource::ledger(&ledger)
            .with_deletion_generation(deletion_generation)
            .with_cache(Some(&self.cache));
        Box::pin(self.read_status_source(class, &addr.0, &source, request)).await
    }

    /// Learn the latest run and its admitted send from an already validated fold. Do not
    /// reread an unbounded run on idle close just to save a possible later status poll.
    pub(crate) async fn learn_parked_status<B: SessionBackend>(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        session: &Session<B>,
        deletion_generation: Option<u64>,
    ) {
        self.keep_parked_status(key, class, session);
        let Some(run) = session.operations.run.as_ref() else {
            return;
        };
        let Some(start_seq) = session.kept_run_start(&run.run_id) else {
            return;
        };
        if session.next_seq().saturating_sub(start_seq) > 16_384
            || !self
                .parked_status
                .lock()
                .entries
                .get(key)
                .is_some_and(|entry| entry.class == class && entry.at == session.position())
        {
            return;
        }
        let run = RunId(run.run_id.clone());
        let addr = broca_core::session_addr(key);
        let _memory_read = session.in_memory();
        let source = StatusSource::session(session).recording();
        let request = StoreReadRequest::RunStatusReply(run.clone());
        Box::pin(self.read_status_source(class, &addr, &source, &request)).await;
        if let Some(facts) = source.take_memo() {
            self.keep_status_memo(key, class, session.position(), &request, facts);
        }
        let Ok(Some(start)) = session.find_run_start(&run.0).await else {
            return;
        };
        if let Some(send_id) = start.send_id {
            let deletion_generation = match deletion_generation {
                Some(generation) => generation,
                None if send_id.is_empty() => {
                    let Ok(markers) = self.expiry_markers(key) else {
                        return;
                    };
                    super::expiry::deletion_generation(&markers)
                }
                None => 0,
            };
            let principal = start
                .principal
                .and_then(|value| serde_json::from_value::<BindPrincipal>(value).ok());
            let request = StoreReadRequest::SendStatus {
                assigned: None,
                send_id,
                principal,
                include_replaced: false,
                recheck_access: false,
            };
            let source = StatusSource::session(session)
                .with_deletion_generation(deletion_generation)
                .recording();
            Box::pin(self.read_status_source(class, &addr, &source, &request)).await;
            if let Some(facts) = source.take_memo() {
                self.keep_status_memo(key, class, session.position(), &request, facts);
            }
        }
    }

    pub(super) async fn read_status_source<B: SessionBackend>(
        &self,
        class: StorageClass,
        addr: &str,
        source: &StatusSource<'_, B>,
        request: &StoreReadRequest,
    ) -> Option<StoreReadReply> {
        let reader = Reader {
            parts: self.parts_for(class, source.head().cipher()),
            live: false,
            settled: Some((self.settled_runs(), addr)),
            labels: crate::store_awaits::Labels(Some(self.executor.clone()), None),
            session_name: &source.head().triple.session,
            live_step: None,
        };
        let reply = match request {
            StoreReadRequest::RunStatus(run) => {
                StoreReadReply::RunStatus(reader.run_status_from(source, run, true).await)
            }
            StoreReadRequest::RunStatusReply(run) => StoreReadReply::RunStatusReply(
                reader.run_status_reply_from(source, run, true).await,
            ),
            StoreReadRequest::SendStatus {
                assigned,
                send_id,
                principal,
                include_replaced,
                recheck_access,
            } => {
                if *recheck_access {
                    // The absent-status recheck needs authorization at the very cut that
                    // supplies the reply. A full view can run reader admission at that cut.
                    return None;
                }
                reader
                    .read_send_status_from(
                        source,
                        assigned.as_ref(),
                        send_id,
                        principal.as_ref(),
                        true,
                        *include_replaced,
                    )
                    .await
            }
            _ => return None,
        };
        use crate::serve::ServeError;
        let unsupported = match &reply {
            // A projection that cannot account for the opening name isn't evidence of loss.
            // Let the full reader distinguish an absent name from incomplete projected facts.
            StoreReadReply::SendStatusMiss {
                stored_name: crate::store_status::outgoing::StoredName::MissingRequired,
                ..
            } => true,
            StoreReadReply::SendStatus(Err(error)) => !matches!(
                error,
                ServeError::UnknownSend
                    | ServeError::SendRetracted { .. }
                    | ServeError::SendEnded { .. }
            ),
            StoreReadReply::RunStatus(Err(_)) | StoreReadReply::RunStatusReply(Err(_)) => true,
            _ => false,
        };
        (!source.missed() && !unsupported).then_some(reply)
    }

    async fn checked_status_position(
        &self,
        registry: &crate::LineageRegistry,
        key: &BindIdentity,
        class: StorageClass,
        checked_at: Option<Position>,
    ) -> Option<(String, SafePosition)> {
        let cached = *self.parked_status.lock().entries.get(key)?;
        let addr = broca_core::session_addr(key);
        let current = match checked_at {
            Some(at) => Some(at),
            None => Session::stored_position(
                &self.backend(class),
                &SessionAddr(addr.clone()),
                self.deployment(),
            )
            .await
            .ok()
            .flatten(),
        };
        if cached.class != class || current != Some(cached.at) {
            let mut cache = self.parked_status.lock();
            if cache.entries.get(key) == Some(&cached) {
                cache.remove(key);
            }
            return None;
        }
        registry.slot_state(key).is_none().then_some((addr, cached))
    }
}
