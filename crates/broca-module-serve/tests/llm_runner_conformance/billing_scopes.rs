use super::{json, sibling_bin, sleep, Duration, HarnessError, Instant, Path, Value};

pub(super) const PARENT_MODULE: &str = "conformance-payer-parent";
pub(super) const LATE_PARENT_MODULE: &str = "conformance-payer-late-parent";

/// Send a single real scope sync through the owner module's registered connection. A fresh
/// owner after daemon exec has no polling file that could publish the old payer first.
pub(super) async fn sync_owner(
    root: &Path,
    owner: &str,
    records: &Value,
    generation: u64,
) -> Result<(), HarnessError> {
    let staging = root.join(format!("{owner}-control.staging"));
    let request = root.join(format!("{owner}-control.json"));
    let events = root.join(format!("{owner}-scope-events.jsonl"));
    // The stub journals replies in this correlation range as explicit control responses.
    let corr = 2_000_000 + generation;
    let body =
        json!({"corr":corr,"body":{"op":"scope.sync","generation":generation,"scopes":records}});
    std::fs::write(&staging, body.to_string())
        .and_then(|_| std::fs::rename(staging, request))
        .map_err(|error| HarnessError::new(format!("preparing {owner} scope.sync: {error}")))?;
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let response = std::fs::read_to_string(&events)
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .find(|event| {
                event["corr"] == corr
                    && matches!(event["kind"].as_str(), Some("control_response" | "error"))
            });
        if let Some(response) = response {
            if response["kind"] == "control_response"
                && response["body_json"]["op"] == "scope.sync"
                && response["body_json"]["generation"] == generation
                && response["body_json"]["results"]
                    .as_array()
                    .is_some_and(|rows| rows.iter().all(|row| row["outcome"] != "refused"))
            {
                return Ok(());
            }
            return Err(HarnessError::new(format!(
                "{owner} scope.sync refused: {response}"
            )));
        }
        if Instant::now() >= deadline {
            return Err(HarnessError::new(format!(
                "{owner} did not answer scope.sync generation {generation}; request: {body}; events: {:?}",
                std::fs::read_to_string(events),
            )));
        }
        sleep(Duration::from_millis(10)).await;
    }
}

pub(super) fn configure_explicit_sync(root: &Path, config: &mut Value) {
    for (module, owner) in [(super::OWNER_MODULE, "owner"), (PARENT_MODULE, "parent")] {
        let env = config["modules"][module]["env"].as_object_mut().unwrap();
        env.remove("FAKE_AFT_SCOPE_SYNC_PATH");
        env.insert(
            "FAKE_AFT_CONTROL_PATH".into(),
            json!(root.join(format!("{owner}-control.json"))),
        );
    }
}

pub(super) fn configure_parent(root: &Path, config: &mut Value) -> Result<(), HarnessError> {
    for file in [
        "parent.nonce",
        "parent-scopes.json",
        "parent-scope-events.jsonl",
    ] {
        match std::fs::remove_file(root.join(file)) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(HarnessError::new(format!(
                    "resetting the billing parent fixture: {error}"
                )))
            }
        }
    }
    config["scope_authority_owners"]
        .as_array_mut()
        .unwrap()
        .push(json!(PARENT_MODULE));
    config["modules"][PARENT_MODULE] = json!({
        "program": sibling_bin("fake-aft-stub", "FAKE_AFT_STUB_BIN"),
        "args": [],
        "env": {
            "FAKE_AFT_MODULE_ID": PARENT_MODULE,
            "FAKE_AFT_LAUNCH_NONCE_PATH": root.join("parent.nonce"),
            "FAKE_AFT_SCOPE_SYNC_PATH": root.join("parent-scopes.json"),
            "FAKE_AFT_EVENTS_PATH": root.join("parent-scope-events.jsonl"),
        },
        "enabled": true,
        "reserved": true,
    });
    config["scope_authority_owners"]
        .as_array_mut()
        .unwrap()
        .push(json!(LATE_PARENT_MODULE));
    config["modules"][LATE_PARENT_MODULE] = json!({
        "program": sibling_bin("fake-aft-stub", "FAKE_AFT_STUB_BIN"),
        "args": [],
        "env": {"FAKE_AFT_MODULE_ID": LATE_PARENT_MODULE},
        "enabled": true,
        "reserved": true,
    });
    Ok(())
}

pub(super) struct ScopeReader;

impl ScopeReader {
    pub(super) fn manifest() -> subc_protocol::manifest::ModuleManifest {
        use subc_protocol::{manifest::CapabilityDeclarations, scope};
        subc_protocol::manifest::ModuleManifest::builder(
            "billing-scope-reader",
            env!("CARGO_PKG_VERSION"),
        )
        .capabilities(Some(CapabilityDeclarations {
            provides: [
                scope::SCOPE_BILLED_TO_PARENT_CAPABILITY,
                scope::SCOPE_ON_BEHALF_OF_CAPABILITY,
                scope::SCOPE_WORKDIR_CAPABILITY,
            ]
            .map(str::to_owned)
            .to_vec(),
            requires: vec![],
            must_never_reach: vec![],
        }))
        .build()
    }
}

#[super::async_trait]
impl subc_client_rs::ModuleHandler for ScopeReader {
    async fn handle(
        &self,
        _: subc_client_rs::RequestCtx,
        _: Vec<u8>,
    ) -> subc_client_rs::HandlerOutcome {
        unreachable!("scope reader does not provide any application methods")
    }
}
