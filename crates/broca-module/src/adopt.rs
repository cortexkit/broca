//! Authorization checks for `session.adopt`, shared by serve preflight and the writer.

use broca_core::scope_admission::{check_scope_reservation, decide_scope, OwnerMismatch};
use broca_core::{ScopeRefusal, SessionOwnershipV1};
use broca_protocol::{BindPrincipal, SendScope, SessionScope};
use cortexkit_role_llm_runner::adopt::{AdoptReply, AdoptRequest};

use crate::serve::ServeError;

/// A plan fetched for an import must never create a new chat or open a replacement
/// that took the same address during the fetch. Carry the imported message mapping's generation
/// to the writer so it can check that this is still the same import.
#[derive(Clone, Debug)]
pub struct Opening<T> {
    pub value: T,
    pub(crate) import_generation: Option<broca_session_store::codec::Id128>,
}

impl<T> Opening<T> {
    pub fn with<U>(&self, value: U) -> Opening<U> {
        Opening {
            value,
            import_generation: self.import_generation,
        }
    }
}

pub type OpeningPlan = Opening<std::sync::Arc<broca_records::record::PlanManifest>>;

#[derive(Debug)]
pub enum AdoptError {
    Serve(ServeError),
    /// There is no owner principal from the route bind to record or confirm.
    NoOwner,
}

impl From<ServeError> for AdoptError {
    fn from(error: ServeError) -> Self {
        Self::Serve(error)
    }
}

pub(crate) fn scope_for_open(
    ownership: &SessionOwnershipV1,
    principal: Option<&BindPrincipal>,
    scope: &SendScope,
    recorded: bool,
    import_generation: Option<broca_session_store::codec::Id128>,
) -> Result<Option<Opening<SessionScope>>, AdoptError> {
    if !matches!(principal, Some(BindPrincipal::Reserved { .. })) {
        return Err(AdoptError::NoOwner);
    }
    if let SendScope::Stamped(bind) = scope {
        if bind.scope.run_id.is_none()
            && bind.scope.flow_id.is_none()
            && principal != Some(&bind.scope.owner)
        {
            return Err(
                ServeError::ScopeRefused(ScopeRefusal::OwnerMismatch(Box::new(
                    OwnerMismatch::NotTheOwner {
                        stamped: bind.scope.clone(),
                        presented_principal: principal.cloned(),
                    },
                )))
                .into(),
            );
        }
    }
    if recorded {
        if ownership.scope.is_none()
            && !matches!(
                ownership.first_principal,
                Some(BindPrincipal::Reserved { .. })
            )
            && ownership.episodes > 0
        {
            return Err(AdoptError::NoOwner);
        }
        // A module allowed to send on an automation's behalf does not own its session and
        // cannot adopt it.
        if let Some(mismatch) = crate::serve::owner_mismatch(
            ownership.scope.as_ref(),
            ownership.first_principal.as_ref(),
            principal,
            scope,
        ) {
            return Err(
                ServeError::ScopeRefused(ScopeRefusal::OwnerMismatch(Box::new(mismatch))).into(),
            );
        }
        if import_generation.is_none() {
            decide_scope(ownership, principal, scope).map_err(ServeError::ScopeRefused)?;
            return Ok(None);
        }
        if ownership.first_principal.as_ref() != principal
            || !matches!(scope, SendScope::Stamped(bind) if bind.scope.flow_id.is_none() && bind.scope.run_id.is_none())
        {
            return Err(AdoptError::NoOwner);
        }
    }
    check_scope_reservation(ownership, principal, scope).map_err(ServeError::ScopeRefused)?;
    if !matches!(scope, SendScope::Stamped(bind) if bind.scope.flow_id.is_none() && bind.scope.run_id.is_none())
    {
        return Ok(None);
    }
    Ok(decide_scope(ownership, principal, scope)
        .map_err(ServeError::ScopeRefused)?
        .scope()
        .cloned()
        .map(|value| Opening {
            value,
            import_generation,
        }))
}

pub(crate) fn plan_identity(request: &AdoptRequest) -> Result<String, AdoptError> {
    broca_fetch_plan::plan_identity(&serde_json::Value::Object(request.plan.clone()))
        .map_err(|refusal| ServeError::PlanRefused(refusal).into())
}

/// Preserve the role's field names for typed item lists, and check the legacy `items`
/// list that send and refresh also recognize before any plan is applied.
pub fn check_output_refs(request: &AdoptRequest, advertised: bool) -> Result<(), ServeError> {
    use broca_fetch_plan::OutputRefsSupport;
    let plan = serde_json::Value::Object(request.plan.clone());
    cortexkit_role_llm_runner::output_refs::check_plan(&plan, advertised)
        .map_err(|field| ServeError::PlanRefused(broca_fetch_plan::Refusal::invalid(field)))?;
    let support = if advertised {
        OutputRefsSupport::Supported
    } else {
        OutputRefsSupport::Unsupported
    };
    broca_fetch_plan::plan::check_output_refs(&plan, support).map_err(ServeError::PlanRefused)
}

pub(crate) fn reply(receipt: &broca_session_store::record::SessionAdopted) -> AdoptReply {
    let reply = AdoptReply::new(&receipt.plan_identity);
    match receipt.last_ordinal {
        Some(ordinal) => reply.with_last_ordinal(ordinal),
        None => reply,
    }
}

pub(crate) fn request_plan_digest(request: &AdoptRequest) -> String {
    let mut plan = serde_json::Value::Object(request.plan.clone());
    plan.sort_all_objects();
    broca_fetch_plan::plan::sha256_hex(&serde_json::to_vec(&plan).expect("a request plan encodes"))
}

pub(crate) fn policy_value(
    policy: &cortexkit_role_llm_runner::session_retention::RetentionPolicy,
) -> serde_json::Value {
    serde_json::to_value(policy).expect("a retention policy encodes")
}

pub(crate) fn transient(
    key: &broca_protocol::BindIdentity,
    operation: &str,
    error: impl std::fmt::Debug,
) -> ServeError {
    tracing::warn!(session = %key.session, operation, ?error, "could not adopt the session");
    ServeError::Transient(format!("broca could not {operation}. Try again."))
}
