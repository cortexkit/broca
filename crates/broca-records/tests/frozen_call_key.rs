use std::collections::{BTreeMap, BTreeSet};

use broca_records::record::{DispatchSchemaPin, FrozenProviderDeclarations, FrozenResultFormat};
use serde::Deserialize;

/// The layout read by broca 0.4.243, the last release before `call_key` was frozen.
#[derive(Debug, PartialEq, Deserialize)]
struct RollbackDeclarations {
    call_keepalive: Option<bool>,
    result_formats: Option<BTreeMap<String, FrozenResultFormat>>,
    late_results: Option<bool>,
    schema_pins: Option<BTreeMap<String, DispatchSchemaPin>>,
    yield_tools: Option<BTreeSet<String>>,
    routed_tools: Option<BTreeSet<String>>,
}

#[test]
fn frozen_call_key_writes_only_when_declared_and_rollback_ignores_it() {
    let old = r#"{"call_keepalive":true,"result_formats":{"bash":"tool-result/v1"},"late_results":true,"schema_pins":{"bash":{"schema_digest":"digest","semantics":1}},"yield_tools":["bash"],"routed_tools":["bash"]}"#;
    let declarations: FrozenProviderDeclarations = serde_json::from_str(old).unwrap();
    assert_eq!(serde_json::to_string(&declarations).unwrap(), old);

    let with_key = format!("{},\"call_key\":true}}", old.strip_suffix('}').unwrap());
    let declarations: FrozenProviderDeclarations = serde_json::from_str(&with_key).unwrap();
    let written = serde_json::to_vec(&declarations).unwrap();
    let value: serde_json::Value = serde_json::from_slice(&written).unwrap();
    assert_eq!(value["call_key"], true);
    assert_eq!(
        serde_json::from_slice::<RollbackDeclarations>(&written).unwrap(),
        serde_json::from_str::<RollbackDeclarations>(old).unwrap(),
    );
}
