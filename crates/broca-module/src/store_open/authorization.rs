use broca_protocol::BindIdentity;
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{LocalBackend, SessionAddr, SessionBackend};
use broca_session_store::head::Residence;
use broca_session_store::idindex::IdKind;
use broca_session_store::record::Record;
use broca_session_store::session::{Position, Session, StoredLedger};

use super::{stored_view_reason, triple, ClosedProjection, StoreRuntime};
use crate::reader_admission::{self, ReadAccess, ReadPolicy};
use crate::store_authorization::PayerFacts;
use crate::store_reads::{StoreReadReply, StoreReadRequest};
use crate::store_status::{self, StatusSource};

mod probe;
#[cfg(all(test, feature = "test-clock"))]
pub(crate) use probe::closed_position_test_hook;
pub(crate) use probe::OwnershipProbe;

impl StoreRuntime {
    /// Serve authorization at the same cut the caller probed (and, for ephemeral chats,
    /// checked for expiry). A failed projection leaves the ordinary read path in charge.
    pub(super) async fn read_closed_authorization(
        &self,
        registry: &crate::LineageRegistry,
        key: &BindIdentity,
        class: StorageClass,
        at: Position,
        request: &StoreReadRequest,
        (deletion_generation, mut proof): (u64, Option<&mut OwnershipProbe>),
    ) -> Option<StoreReadReply> {
        let addr = SessionAddr(broca_core::session_addr(key));
        if let Some(facts) = self.authorization.get(key, class, at) {
            if let Some(reply) = facts.reply(&addr.0, request) {
                if proof.is_none() || facts.payer().is_some() {
                    if let Some(proof) = proof {
                        proof.projected(class, at, facts.payer()?);
                    }
                    return registry.slot_state(key).is_none().then_some(reply);
                }
            }
            if let StoreReadRequest::AuthorizationRead(access) = request {
                if let Some(policy) = facts.read_policy() {
                    if let Some(memo) = self.parked_status_memo(key, class, at, request) {
                        let source = StatusSource::<LocalBackend>::memo(&memo)
                            .with_deletion_generation(deletion_generation);
                        let reply =
                            Box::pin(read_with_receipt(&addr.0, &source, policy, access)).await;
                        if !source.missed() && registry.slot_state(key).is_none() {
                            return Some(reply);
                        }
                    }
                }
            }
        }

        let _slot =
            crate::closed_view_load::acquire(&addr.0, stored_view_reason(request, false)).await;
        #[cfg(all(test, feature = "test-clock"))]
        self.closed_payer_test
            .probe(super::closed_payer::Probe::ProjectionSlot);
        if registry.slot_state(key).is_some() {
            return None;
        }
        let backend = self.backend(class);
        let project = match request {
            StoreReadRequest::AuthorizationRead(access) if access.may_need_records() => {
                receipt_record
            }
            _ => discard_record,
        };
        let ledger = Box::pin(StoredLedger::project_at(
            &backend,
            addr.clone(),
            &triple(key),
            self.deployment(),
            Some(at),
            project,
            &[IdKind::RunId, IdKind::SendId, IdKind::SubmissionId],
        ))
        .await;
        let ledger = match ledger {
            Ok(Some(ledger)) => ledger,
            Ok(None)
            | Err(
                broca_session_store::session::SessionError::Moved
                | broca_session_store::session::SessionError::Missing,
            ) => {
                if let Some(proof) = &mut proof {
                    proof.raced = true;
                }
                return None;
            }
            Err(_) => return None,
        };
        let ledger = ClosedProjection::new(ledger);
        if !matches!(ledger.head().residence, Residence::Local(())) || ledger.position() != at {
            if let Some(proof) = &mut proof {
                proof.raced |= ledger.position() != at;
            }
            return None;
        }
        let facts = self.authorization.learn_fold(
            key,
            (class, at),
            ledger.operations(),
            self.parts_for(class, ledger.head().cipher()),
            None,
            Some(PayerFacts::new(ledger.head(), ledger.operations())),
        );
        let mut memo = None;
        let reply = if let Some(reply) = facts.reply(&addr.0, request) {
            reply
        } else if let StoreReadRequest::AuthorizationRead(access) = request {
            let policy = facts.read_policy()?;
            let source =
                StatusSource::ledger(&ledger).with_deletion_generation(deletion_generation);
            let reply = Box::pin(read_with_receipt(&addr.0, &source, policy, access)).await;
            if source.missed() {
                return None;
            }
            if matches!(
                reply,
                StoreReadReply::AuthorizationRead(
                    Ok(()) | Err(crate::serve::ServeError::ReadAccessRefused)
                )
            ) {
                memo = source.take_memo();
            }
            reply
        } else {
            return None;
        };
        let current = Session::stored_position(&backend, &addr, self.deployment()).await;
        #[cfg(all(test, feature = "test-clock"))]
        if matches!(current, Ok(Some(_))) {
            self.closed_payer_test
                .probe(super::closed_payer::Probe::AuthorizationLogEnd);
        }
        if !matches!(current, Ok(Some(current)) if current == at)
            || registry.slot_state(key).is_some()
        {
            if let Some(proof) = &mut proof {
                proof.raced = true;
            }
            return None;
        }
        if let Some(proof) = proof {
            proof.projected(class, at, facts.payer()?);
        }
        if let Some(memo) = memo {
            self.keep_projected_status_memo(key, class, &ledger, request, Some(memo));
        }
        Some(reply)
    }
}

async fn read_with_receipt<B: SessionBackend>(
    addr: &str,
    source: &StatusSource<'_, B>,
    policy: &ReadPolicy,
    access: &ReadAccess,
) -> StoreReadReply {
    let result = async {
        let own = store_status::authorization_own_from(source, access, &policy.senders()).await?;
        reader_admission::decide(addr, policy, access, Some(own))
            .unwrap_or(Err(crate::serve::ServeError::ReadAccessRefused))
    }
    .await;
    StoreReadReply::AuthorizationRead(result)
}

/// Sender attribution only uses these indexed records, never conversation placements.
fn receipt_record(record: Record) -> Option<Record> {
    match record {
        Record::RunStart(_)
        | Record::DeliveryOrdered(_)
        | Record::QueuedSend(_)
        | Record::Steer(_) => store_status::project_record(record),
        _ => None,
    }
}

fn discard_record(_: Record) -> Option<Record> {
    None
}
