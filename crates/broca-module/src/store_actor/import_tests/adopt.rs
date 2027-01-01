use std::sync::Arc;

use broca_protocol::{BindPrincipal, BindScope, ScopeKind, SendScope};
use broca_session_store::codec::Id128;
use cortexkit_role_llm_runner::adopt::{AdoptReply, AdoptRequest};
use serde_json::json;

use super::{core, scope};
use crate::adopt::{self, AdoptError, OpeningPlan};
use crate::serve::ServeError;

mod actor;
mod registry;

fn stamped(owner: BindPrincipal) -> SendScope {
    SendScope::Stamped(BindScope {
        scope: broca_protocol::SessionScope { owner, ..scope() },
        owner_authorized: true,
        kind: ScopeKind::Head,
        parent: None,
        parent_state: None,
    })
}

fn adoption(send_id: &str, model: &str) -> AdoptRequest {
    serde_json::from_value(json!({
        "send_id": send_id,
        "plan": {
            "model": {"provider": "stub", "model": model},
            "compaction_item": {"provider": "magic-context", "preset": "head"},
        },
    }))
    .unwrap()
}

fn manifest(request: &AdoptRequest) -> Arc<broca_records::record::PlanManifest> {
    Arc::new(crate::store_actor::tests::plan_manifest(
        &adopt::plan_identity(request).unwrap(),
        request.plan.clone().into(),
    ))
}

fn opening(request: &AdoptRequest, generation: Id128) -> OpeningPlan {
    adopt::Opening {
        value: manifest(request),
        import_generation: Some(generation),
    }
}

fn transient(answer: Result<AdoptReply, AdoptError>, expected: &str) {
    assert!(
        matches!(answer, Err(AdoptError::Serve(ServeError::Transient(ref message)))
        if message == expected),
        "{answer:?}"
    );
}
