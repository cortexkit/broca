//! `ck upgrade` compares the numbers in `release-manifest.json` between releases, so they must be
//! the ones this build was compiled with.

use broca_records::floor::{SESSIONS_FORMAT, SESSIONS_FORMAT_NAME};
use serde_json::json;

#[test]
fn the_release_manifest_declares_this_builds_stores_and_formats() {
    let manifest: serde_json::Value =
        serde_json::from_str(include_str!("../../../../release-manifest.json")).unwrap();
    assert_eq!(
        manifest["stores"],
        json!({
            "grants.db": broca_store::grants::SCHEMA_VERSION,
            "late-results.db": broca_module::late_results_store::SCHEMA_VERSION,
            "run-index.db": broca_store::STORE_SCHEMA_VERSION,
            "system-one.db": broca_store::system_one::SCHEMA_VERSION,
        }),
        "set each database's number in release-manifest.json to its schema constant"
    );
    assert_eq!(
        manifest["formats"],
        json!({ SESSIONS_FORMAT_NAME: SESSIONS_FORMAT }),
        "set `formats.sessions` in release-manifest.json to the length of FORMAT_FEATURES"
    );
}
