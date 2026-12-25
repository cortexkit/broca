//! The model list and trust record that a computer with a working Model Catalog has on disk.

use std::path::Path;

use fusiform_protocol::{
    catalog_trust_path, read_catalog_trust, CatalogTrust, CatalogTrustFormat, CatalogTrustState,
    CatalogUse,
};
use serde_json::Value;

/// The list a rig gets that saved none of its own. Its single model is a real one.
const MINIMAL_LIST: &str =
    include_str!("../../broca-module-serve/tests/fixtures/fusiform-lkg-minimal.json");

/// The id of the first trust period in the shared `fusiform-catalog-trust-v1` samples
/// (`upgraded-file.json`), whose list was read before Model Catalog kept trust records.
const FIRST_PERIOD_ID: &str = "173606f05a72c4ea3aa76781a68c4c19";

/// Gives a rig that starts the real ck-broca the verified trust record of its model list, in the
/// file where broca reads it. Without that record broca refuses every model call once it checks
/// the list's trust.
///
/// `data_home` is the `XDG_DATA_HOME` of the rig's broca, and `state_root` its state root. Call
/// this after the rig saved its list and before it starts broca. A rig that saved no list gets a
/// minimal one, because a verified record alone permits nothing. A rig that shows what broca does
/// without a list or without a record must not call this.
///
/// The record never expires, and a rig that starts its program again keeps the one it has.
pub fn save_verified_model_list(data_home: &Path, state_root: &Path) {
    let list_path = state_root.join("catalog").join("fusiform-lkg.json");
    if !list_path.exists() {
        let folder = list_path.parent().unwrap();
        std::fs::create_dir_all(folder).expect("create the rig's list folder");
        std::fs::write(&list_path, MINIMAL_LIST).expect("save the rig's model list");
        // Broca keeps its state readable by its own user only, and some rigs check that.
        #[cfg(unix)]
        for (path, mode) in [(folder, 0o700), (list_path.as_path(), 0o600)] {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
                .expect("make the rig's model list private");
        }
    }
    let list = std::fs::read(&list_path).expect("read the rig's model list");
    let list: Value = serde_json::from_slice(&list).expect("the rig's model list is JSON");
    let list_id = list.get("trust_id").and_then(Value::as_str);

    let path = catalog_trust_path(&data_home.join("cortexkit"));
    if read_catalog_trust(&path).is_ok_and(|kept| permits(&kept, list_id)) {
        return;
    }
    let record = CatalogTrust {
        format: CatalogTrustFormat::V1,
        state: CatalogTrustState::Verified,
        id: list_id.unwrap_or(FIRST_PERIOD_ID).to_owned(),
        // Only the first trust period, which has no start time, takes over a list read before
        // there were trust ids. A later period began before its list was read.
        since_ms: match list_id {
            None => 0,
            Some(_) => list["resolved_at_ms"]
                .as_i64()
                .expect("the rig's model list says when it was read"),
        },
        key_list_seq: 0,
        reason: String::new(),
    };
    std::fs::create_dir_all(path.parent().unwrap()).expect("create the rig's trust folder");
    std::fs::write(&path, serde_json::to_vec(&record).unwrap()).expect("save the trust record");
    // Reading it back also checks the id, which the type doesn't do when it is built here.
    let saved = read_catalog_trust(&path).expect("the saved trust record is readable");
    assert!(
        permits(&saved, list_id),
        "the trust record must permit the rig's model list"
    );
}

fn permits(record: &CatalogTrust, list_id: Option<&str>) -> bool {
    record.permits(list_id) == CatalogUse::Current
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rig(name: &str) -> (std::path::PathBuf, std::path::PathBuf) {
        let root =
            crate::scratch_root().join(format!("rig-model-list-{name}-{}", std::process::id()));
        (root.join("data"), root.join("state"))
    }

    fn record(data_home: &Path) -> CatalogTrust {
        read_catalog_trust(&catalog_trust_path(&data_home.join("cortexkit"))).unwrap()
    }

    #[test]
    fn a_rig_without_a_list_gets_one_with_the_record_a_real_upgrade_leaves() {
        let (data, state) = rig("upgraded");
        save_verified_model_list(&data, &state);
        let sample: CatalogTrust = serde_json::from_str(include_str!(
            "../../broca-module-serve/tests/fixtures/catalog-trust/upgraded-file.json"
        ))
        .unwrap();
        assert_eq!(record(&data), sample);
        let list = std::fs::read_to_string(state.join("catalog/fusiform-lkg.json")).unwrap();
        assert_eq!(list, MINIMAL_LIST);
    }

    #[test]
    fn a_list_with_a_trust_id_gets_the_record_of_that_id_and_a_restart_keeps_it() {
        let (data, state) = rig("identified");
        let path = state.join("catalog/fusiform-lkg.json");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut list: Value = serde_json::from_str(MINIMAL_LIST).unwrap();
        let first = "b5c5d3e41310b47d2bf2e7e3663c8c4f";
        list["trust_id"] = first.into();
        std::fs::write(&path, list.to_string()).unwrap();
        save_verified_model_list(&data, &state);
        let saved = record(&data);
        assert_eq!(saved.id, first);
        assert_eq!(Some(saved.since_ms), list["resolved_at_ms"].as_i64());

        // The same list read again later keeps its trust period, which began at the same time.
        list["resolved_at_ms"] = (saved.since_ms + 1).into();
        std::fs::write(&path, list.to_string()).unwrap();
        save_verified_model_list(&data, &state);
        assert_eq!(record(&data), saved);

        let second = "598f601da6e7505aaeba4f0d3e481e32";
        list["trust_id"] = second.into();
        std::fs::write(&path, list.to_string()).unwrap();
        save_verified_model_list(&data, &state);
        assert_eq!(record(&data).id, second);
    }
}
