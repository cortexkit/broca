use super::*;
use std::collections::HashMap;
use subc_protocol::manifest::{CapabilityDeclarations, ModuleManifest};
use subc_protocol::scope::{
    ScopeSelector, ScopeStamp, AGENT_RUN_SCOPES_CAPABILITY, SCOPE_ON_BEHALF_OF_CAPABILITY,
    WORKER_RUNS_CAPABILITY,
};
use subc_protocol::Principal;

pub(super) const OWNER: &str = "prefrontal-core";
pub(super) const REFERENCE: &str = "routing-account-scope";
const AGENT: &str = "routing-test-alfonso";
pub(super) const EPOCH: u64 = 7;

type Caller = (Option<Principal>, Option<ScopeStamp>);

#[derive(Default)]
pub(super) struct RoutingScopeCapture {
    binds: Mutex<HashMap<(u16, u32), Caller>>,
    account_requests: Mutex<Vec<(Value, Caller)>>,
}

impl RoutingScopeCapture {
    pub(super) fn bind(&self, bind: &subc_client_rs::RouteBindRequest) {
        self.binds.lock().unwrap().insert(
            (bind.handle.channel, bind.handle.epoch),
            (bind.principal.clone(), bind.scope.clone()),
        );
    }

    pub(super) fn request(&self, route: subc_client_rs::RouteHandle, request: &Value) {
        if request["method"] != "route.account_for" {
            return;
        }
        let caller = self.binds.lock().unwrap()[&(route.channel, route.epoch)].clone();
        self.account_requests
            .lock()
            .unwrap()
            .push((request["params"].clone(), caller));
    }

    async fn for_run(&self, run_id: &str) -> Vec<(Value, Caller)> {
        broca_test_support::wait_until(
            "routing saw admission and continuation on their binds",
            || async {
                let requests: Vec<_> = self
                    .account_requests
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(params, _)| params["admission_id"] == run_id)
                    .cloned()
                    .collect();
                if requests
                    .iter()
                    .any(|(params, _)| params["mode"] == "continue")
                {
                    Ok(requests)
                } else {
                    Err(format!("no continuation for {run_id}: {requests:?}"))
                }
            },
        )
        .await
    }
}

pub(super) fn declare_routing_scope_capabilities(manifest: &mut ModuleManifest) {
    manifest.capabilities = Some(CapabilityDeclarations {
        provides: [
            AGENT_RUN_SCOPES_CAPABILITY,
            SCOPE_ON_BEHALF_OF_CAPABILITY,
            WORKER_RUNS_CAPABILITY,
        ]
        .map(str::to_owned)
        .to_vec(),
        requires: Vec::new(),
        must_never_reach: Vec::new(),
    });
}

pub(super) fn add_scope_owner(root: &Path, config: &mut Value) {
    let scopes = json!([{
        "ref": REFERENCE, "scope_epoch": EPOCH, "kind": "head", "workdir": project_folder(root),
        "attributes": {"agent_id": AGENT},
        "carriers": [{"principal": {"kind": "reserved", "module_id": "broca"}}]
    }]);
    add_scope_owner_as(root, config, OWNER, &scopes);
}

/// The folder of the rig's project. A head's chat starts no turn without one.
pub(super) fn project_folder(root: &Path) -> PathBuf {
    root.join("project").canonicalize().unwrap()
}

/// Adds the supervised module `owner`, which owns `scopes`.
pub(super) fn add_scope_owner_as(root: &Path, config: &mut Value, owner: &str, scopes: &Value) {
    let stub = sibling_bin("fake-aft-stub", "FAKE_AFT_STUB_BIN");
    assert!(stub.is_file(), "scope owner stub is missing: {stub:?}");
    let sync_path = root.join("owner-scopes.json");
    std::fs::write(&sync_path, scopes.to_string()).unwrap();
    config["scope_authority_owners"] = json!([owner]);
    config["modules"]["broca"]["reserved"] = json!(true);
    config["modules"][owner] = json!({
        "program": stub, "args": [], "enabled": true, "reserved": true,
        "env": {
            "FAKE_AFT_MODULE_ID": owner,
            "FAKE_AFT_SCOPE_SYNC_PATH": sync_path,
            "FAKE_AFT_EVENTS_PATH": root.join("owner-events.jsonl"),
            "FAKE_AFT_LAUNCH_NONCE_PATH": root.join("owner.nonce"),
        }
    });
}

/// A connection of the module that owns the rig's scope, once the daemon has taken the scope in.
pub(super) async fn connect_owner(rig: &Rig) -> SubcConnection {
    connect_owner_as(rig, OWNER).await
}

/// [`connect_owner`] for the scope owner `owner`.
pub(super) async fn connect_owner_as(rig: &Rig, owner: &str) -> SubcConnection {
    let nonce = broca_test_support::wait_until("owner synced and published its nonce", || async {
        let events =
            std::fs::read_to_string(rig.root.join("owner-events.jsonl")).unwrap_or_default();
        let accepted = events
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .any(|event| {
                event["kind"] == "scope_sync_response"
                    && event["corr"] == 1_000_001
                    && event["body_json"]["results"]
                        .as_array()
                        .is_some_and(|results| {
                            results.len() == 1 && results[0]["outcome"] != "refused"
                        })
            });
        if !accepted {
            return Err(events);
        }
        std::fs::read_to_string(rig.root.join("owner.nonce")).map_err(|error| error.to_string())
    })
    .await;
    connect_module(rig, owner, nonce.trim()).await
}

/// A connection that the daemon attests as the supervised module `id`, by the nonce it gave it.
pub(super) async fn connect_module(rig: &Rig, id: &str, nonce: &str) -> SubcConnection {
    SubcConnection::connect_with_consumer_identity(
        &rig.connection_file,
        Some(subc_control::ConsumerIdentity {
            module_id: id.into(),
            launch_nonce: nonce.into(),
        }),
    )
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn routing_account_calls_arrive_with_the_sessions_daemon_stamp() {
    use cortexkit_role_routing::account_continue::{ContinueAnswer, ContinueOffer};
    let offer = || {
        ContinuePlan::Answer(ContinueAnswer::Offer(ContinueOffer::new(
            "oauth:anthropic:acct2",
            "acct2",
            "decision-acct2",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64
                + 300_000,
        )))
    };
    let rig = Rig::start_with_owner(
        json!({}),
        ROUTING,
        None,
        true,
        |routing, vault, upstream| {
            Rig::script_continuation_wall(routing, vault, upstream, offer());
        },
    )
    .await
    .expect("stamped routing requires the real daemon");
    let owner = Principal::Reserved {
        module_id: OWNER.into(),
    };
    let broca = Principal::Reserved {
        module_id: "broca".into(),
    };
    let conn = connect_owner(&rig).await;
    let route = conn
        .route_open_management_scoped_within(
            "broca",
            &rig.session("scoped-accounts"),
            ScopeSelector::new(owner.clone(), REFERENCE, Some(EPOCH)),
            broca_subc::RouteOpenRetry::default_patience(),
        )
        .await
        .unwrap();
    let sent = Rig::request_on(&conn, &route, "session.send", json!({
        "prompt": "hello", "model": {"provider": "anthropic", "model": MODEL}, "send_id": "scoped-accounts"
    })).await.unwrap();
    let scoped = rig
        .routing
        .scope_capture
        .for_run(sent["run_id"].as_str().unwrap())
        .await;

    rig.routing.continuations.script_next(offer());
    let sent = rig
        .raw_send("unscoped-accounts", "unscoped-accounts", json!({}))
        .await
        .unwrap();
    let unscoped = rig
        .routing
        .scope_capture
        .for_run(sent["run_id"].as_str().unwrap())
        .await;

    for (requests, should_be_scoped) in [(unscoped, false), (scoped, true)] {
        assert_eq!(requests.len(), 2);
        for ((params, (principal, stamp)), mode) in requests.into_iter().zip(["admit", "continue"])
        {
            assert_eq!(params["mode"], mode);
            assert_eq!(principal.as_ref(), Some(&broca), "{mode} caller");
            if should_be_scoped {
                let stamp =
                    stamp.unwrap_or_else(|| panic!("scoped {mode} arrived without a daemon stamp"));
                assert_eq!(stamp.owner, owner);
                assert_eq!(stamp.scope_ref, REFERENCE);
                assert_eq!(stamp.scope_epoch, EPOCH);
                assert_eq!(
                    serde_json::to_value(stamp.attributes).unwrap()["agent_id"],
                    AGENT
                );
            } else {
                assert!(stamp.is_none(), "unscoped {mode}: {stamp:?}");
            }
        }
    }
}
