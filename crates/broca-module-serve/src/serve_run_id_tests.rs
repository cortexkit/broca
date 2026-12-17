//! The run IDs broca assigns before opening the store: unkeyed sends and imports.

use super::*;

#[test]
fn minted_run_ids_are_unique_and_carry_the_launch_nonce() {
    let a = mint_run_id("s1");
    let b = mint_run_id("s1");
    // Distinct sends never collide (the process-global counter).
    assert_ne!(
        a.0, b.0,
        "two sends in the same session mint distinct run_ids"
    );
    // The id carries the per-launch nonce, so a restarted process (a new nonce) can
    // never re-mint an id an earlier process used (the cross-restart collision that
    // let the run index clobber an old terminal / cancel target the wrong run).
    let nonce = launch_nonce();
    assert!(
        a.0.contains(nonce) && b.0.contains(nonce),
        "minted ids embed the launch nonce: {} / {}",
        a.0,
        b.0
    );
    assert!(a.0.starts_with("run-s1-"), "id is session-scoped: {}", a.0);
}

#[test]
fn import_ids_are_deterministic_and_session_scoped() {
    let session_a = BrocaBindIdentity::new("/tmp/project-a", "runner", "s1");
    let session_b = BrocaBindIdentity::new("/tmp/project-b", "runner", "s1");
    let a1 = run_id_for_import(&session_a, "logical-import");
    let a2 = run_id_for_import(&session_a, "logical-import");
    let b = run_id_for_import(&session_b, "logical-import");
    assert_eq!(a1, a2);
    assert_ne!(a1, b);
    assert_eq!(a1.0, "run-iid-leIYmTTyNizjswNnLzSfV4");
}
