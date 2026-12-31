use broca_records::floor::REPLACED_HISTORY_FEATURE;
use broca_session_store::backend::{SessionAddr, SessionBackend};
use broca_session_store::{
    codec::{hex, Id128},
    head,
    keys::DeploymentKey,
};

use crate::registry::{LineageKey, LineageRegistry};

/// Installs just the served identity through the normal head codec, with no actor holding the log.
/// Existing records, their physical identity and their history version are unchanged.
pub(super) async fn mark(registry: &LineageRegistry, key: &LineageKey) -> String {
    assert_eq!(registry.slot_state(key), None);
    let runtime = registry.store_runtime().unwrap();
    let class = runtime.class_of(key).unwrap().unwrap();
    let backend = runtime.class_backend(class);
    let addr = SessionAddr(broca_core::session_addr(key));
    mark_head(&backend, &addr, runtime.deployment()).await
}

pub(super) async fn mark_head<B: SessionBackend>(
    backend: &B,
    addr: &SessionAddr,
    deployment: &DeploymentKey,
) -> String {
    let (bytes, version) = backend.read_head(addr).await.unwrap().unwrap();
    let (mut head, key) = head::open(&bytes, deployment).unwrap();
    let identity = [Id128([33; 16]), Id128([34; 16])]
        .into_iter()
        .find(|id| *id != head.incarnation)
        .unwrap();
    assert_eq!(head.history_identity, None);
    head.history_identity = Some(identity);
    head.features.push(REPLACED_HISTORY_FEATURE.into());
    head.features.sort_unstable();
    head.features.dedup();
    backend
        .require_features(&[REPLACED_HISTORY_FEATURE])
        .unwrap();
    backend
        .write_head(addr, &head::seal(&head, &key), Some(version), version + 1)
        .await
        .unwrap();
    hex(&identity.0)
}
