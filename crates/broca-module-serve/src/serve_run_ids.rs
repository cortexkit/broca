//! Run IDs assigned at the serve boundary: minted unkeyed sends and deterministic imports.

use std::sync::atomic::Ordering;

use broca_protocol::BindIdentity as BrocaBindIdentity;

use super::launch_nonce;

/// Mint a globally-unique run_id for a fresh send. `run-<session>-<launch-nonce>-<seq>`:
/// unique across connections (process-global seq) and restarts (per-launch nonce), so a
/// new run NEVER collides with a finished run's id — which would otherwise let the
/// durable run index clobber a terminal row, or `run.cancel` target the wrong run. A
/// RESUME reuses its OWN original run_id (the coordinator reads it from the session's log);
/// only a FRESH send mints here, so re-indexing the same id on resume stays correct.
pub(super) fn mint_run_id(session: &str) -> broca_protocol::RunId {
    use std::sync::atomic::AtomicU64;
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let seq = SEQ.fetch_add(1, Ordering::SeqCst);
    broca_protocol::RunId(format!("run-{session}-{}-{seq}", launch_nonce()))
}

/// Derive an import's deterministic run id under the already resolved storage identity.
pub(super) fn run_id_for_import(
    session: &BrocaBindIdentity,
    import_id: &str,
) -> broca_protocol::RunId {
    let seed = format!(
        "{}\u{1f}{}\u{1f}{}\u{1f}import:{import_id}",
        session.project_root.display(),
        session.harness,
        session.session
    );
    let digest = broca_provider::hash::fnv1a128(&seed);
    broca_protocol::RunId(format!("run-iid-{}", broca_provider::hash::base62(digest)))
}
