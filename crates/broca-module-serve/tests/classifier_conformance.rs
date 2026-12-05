//! The `classifier/v1` conformance suite (`cortexkit-role-classifier-conformance`) against the
//! real `ck-broca`, through a real daemon route, with the role's capability golden captured
//! from the same route.
//!
//! The suite drives broca's management route opened the way an outside caller opens it
//! (`SubcConnection::route_open_classifier_within`, declaring `role_versions
//! {"classifier": "v1"}`). The provider is a stand-in on a loopback port that broca reaches
//! through its ordinary `providers.<id>.base_url` overrides: TypeSafe's `/v1/systemone`, and
//! Cloudflare Workers AI's `/client/v4/accounts/{account}/ai/run/@cf/cloudflare/{model}`,
//! answered in Cloudflare's `{result, success, errors, messages}` envelope. It counts and
//! scripts calls by the JCS of the item `state` it receives, as the suite's `ClassifierSubject`
//! requires, and can hold a call until the suite releases it. The model catalog is seeded into
//! broca's state root as the saved copy broca keeps of the catalog module's last good answer
//! (`catalog/`), so broca starts with it without asking the catalog module. It holds Jev, Clef,
//! Clef-flash and OpenAI Decisions as priced decision models (which of them depends on the
//! test), a chat row, and a row that states no kind. The OpenAI row is used to check `role.describe`, not to dispatch calls.
//!
//! Needs the daemon binary (`SUBC_CORE_BIN`, or `.test-rigs/ck-subc`). Without it the test
//! skips, loudly; `BROCA_REQUIRE_SUBC=1` turns that into a failure.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine};
use broca_module_serve::system_one::OPENAI_DECISIONS;
use broca_subc::{RouteHandle, RouteOpenRetry, SubcConnection};
use cortexkit_role_classifier_conformance::{
    run_suite, state_key, CheckOutcome, ClassifierRoute, ClassifierSubject, Reply, RouteFailure,
    Scripted, ServedModel, SuiteVerdict, CHECKS,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;

#[path = "classifier_conformance/routed.rs"]
mod routed;

const JEV: &str = "typesafe/jev-1.13.0";
const CLEF: &str = "cloudflare-workers-ai/@cf/cloudflare/clef";
const CLEF_FLASH: &str = "cloudflare-workers-ai/@cf/cloudflare/clef-flash";
const WORKERS_AI_RUN_PREFIX: &str = "/client/v4/accounts/";
const CHAT_ROW: &str = "openai/conformance-chat";
const KINDLESS_ROW: &str = "openai/conformance-kindless";

fn require_subc() -> bool {
    std::env::var_os("BROCA_REQUIRE_SUBC").is_some()
}

// ---- the stand-in provider ----------------------------------------------------------------

#[derive(Default)]
struct StandIn {
    routing: Option<Arc<routed::State>>,
    scripts: Mutex<HashMap<String, Scripted>>,
    calls: Mutex<HashMap<String, usize>>,
    /// Keys whose next call waits; the notify releases it.
    hold_next: Mutex<HashMap<String, Arc<Notify>>>,
    held: Mutex<HashMap<String, Arc<Notify>>>,
    /// Every request's path and body, in arrival order.
    received: Mutex<Vec<(String, Value)>>,
}

async fn start_stand_in(state: Arc<StandIn>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let state = state.clone();
            tokio::spawn(async move {
                let _ = serve_one(stream, state).await;
            });
        }
    });
    format!("http://{address}")
}

/// Read one HTTP request, answer it, and close the connection.
async fn serve_one(mut stream: tokio::net::TcpStream, state: Arc<StandIn>) -> std::io::Result<()> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 16384];
    let body_start = loop {
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            return Ok(());
        }
        buffer.extend_from_slice(&chunk[..n]);
        if let Some(at) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
            break at + 4;
        }
    };
    let head = String::from_utf8_lossy(&buffer[..body_start]).to_ascii_lowercase();
    let path = head
        .lines()
        .next()
        .and_then(|line| line.split(' ').nth(1))
        .unwrap_or_default()
        .to_owned();
    // Workers AI wraps an answer in its API envelope and names an error by code; TypeSafe
    // answers bare and documents no error body.
    let workers_ai = path.contains("/ai/run/");
    let length: usize = head
        .lines()
        .find_map(|line| line.strip_prefix("content-length:"))
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(0);
    while buffer.len() < body_start + length {
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..n]);
    }
    let request: Value = serde_json::from_slice(&buffer[body_start..]).unwrap_or(Value::Null);
    let wait_for_renewal = state.routing.as_ref().and_then(|routing| {
        routing
            .provider_request(&head, &path, &request)
            .then_some(routing)
    });
    let key = state_key(&request["state"]);
    state
        .received
        .lock()
        .unwrap()
        .push((path.clone(), request.clone()));
    *state.calls.lock().unwrap().entry(key.clone()).or_default() += 1;
    if let Some(routing) = wait_for_renewal {
        routing.await_renewal_request().await;
    }
    let hold = state.hold_next.lock().unwrap().remove(&key);
    if let Some(release) = hold {
        let released = release.notified();
        state
            .held
            .lock()
            .unwrap()
            .insert(key.clone(), release.clone());
        released.await;
        state.held.lock().unwrap().remove(&key);
    }
    let scripted = state.scripts.lock().unwrap().get(&key).cloned();
    let response = match scripted {
        Some(Scripted::Answer(body)) => {
            let body = if workers_ai {
                format!(r#"{{"result":{body},"success":true,"errors":[],"messages":[]}}"#)
            } else {
                body
            };
            format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            )
        }
        Some(Scripted::Status {
            status,
            retry_after_ms,
        }) => {
            let retry = retry_after_ms.map_or(String::new(), |ms| {
                format!("retry-after: {}\r\n", ms.div_ceil(1000))
            });
            // Cloudflare's API answers a bad token with its general authentication error, a
            // code the role's Workers AI table does not list, so the status decides; other
            // statuses carry no code here.
            let body = match (workers_ai, status) {
                (false, _) => String::new(),
                (true, 401) => r#"{"result":null,"success":false,"errors":[{"code":10000,"message":"Authentication error"}],"messages":[]}"#.to_owned(),
                (true, _) => r#"{"result":null,"success":false,"errors":[],"messages":[]}"#.to_owned(),
            };
            format!(
                "HTTP/1.1 {status} Scripted\r\ncontent-type: application/json\r\ncontent-length: {}\r\n{retry}connection: close\r\n\r\n{body}",
                body.len()
            )
        }
        None => {
            "HTTP/1.1 500 Unscripted\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".to_owned()
        }
    };
    stream.write_all(response.as_bytes()).await?;
    stream.shutdown().await
}

// ---- the rig --------------------------------------------------------------------------------

/// Which System One rows the seeded catalog lists, beside the chat and kindless rows.
#[derive(Clone, Copy)]
enum Served {
    /// TypeSafe's Jev only.
    Jev,
    /// Cloudflare Workers AI's Clef and Clef-flash only.
    WorkersAi,
    /// The Jev and Workers AI rows plus OpenAI Decisions, for `role.describe`.
    All,
}

fn seed_catalog(state_root: &Path, served: Served) {
    let dir = state_root.join("catalog");
    std::fs::create_dir_all(&dir).unwrap();
    let priced = |units: u64| {
        json!({"currency": "USD", "exponent": 9, "state": "priced", "units": units,
               "unit_provenance": {"kind": "stated"}})
    };
    let mut models = json!({
        CHAT_ROW: {
            "existence": "present",
            "model.kind": "chat",
            "limit.context": 128000,
            "capability.tool_call": true,
            "wire.npm": {"value":"@ai-sdk/openai-compatible", "from":"fixture"},
            "wire.api": {"value":"https://conformance.invalid/v1", "from":"fixture"},
        },
        KINDLESS_ROW: {
            "existence": "present",
            "limit.context": 128000,
            "capability.tool_call": true,
            "wire.npm": {"value":"@ai-sdk/openai-compatible", "from":"fixture"},
            "wire.api": {"value":"https://conformance.invalid/v1", "from":"fixture"},
        },
    });
    if matches!(served, Served::Jev | Served::All) {
        models[JEV] = json!({
            "existence": "present",
            "model.kind": "decision",
            "rate.input": priced(42_000_000),
            "rate.output": {"state": "stated_zero"},
        });
    }
    if matches!(served, Served::WorkersAi | Served::All) {
        // As fusiform curates them from Cloudflare's model pages: input priced at 0.24 and
        // 0.038 USD per million tokens, output stated free, images taken.
        for (model, context, input) in [
            (CLEF, 65_536, 240_000_000),
            (CLEF_FLASH, 24_576, 38_000_000),
        ] {
            models[model] = json!({
                "existence": "present",
                "model.kind": "decision",
                "limit.context": context,
                "capability.attachment": true,
                "rate.input": priced(input),
                "rate.output": {"state": "stated_zero"},
            });
        }
    }
    if matches!(served, Served::All) {
        models[OPENAI_DECISIONS] = json!({
            "existence": "present",
            "model.kind": "decision",
            "capability.attachment": true,
            "rate.input": priced(100_000_000),
            "rate.output": {"state": "stated_zero"},
        });
    }
    let lkg = json!({
        "catalog_version": 1,
        "resolved_at_ms": 1,
        "source": "models.dev",
        "models": models,
    });
    std::fs::write(
        dir.join("fusiform-lkg.json"),
        serde_json::to_vec_pretty(&lkg).unwrap(),
    )
    .unwrap();
}

struct Rig {
    routed: Option<routed::Services>,
    // Dropping the rig stops the supervised process tree, including the scope owner.
    daemon: broca_test_support::RigChild,
    served: Served,
    connection_file: PathBuf,
    project_root: PathBuf,
    egress_host: String,
    state: Arc<StandIn>,
    state_root: PathBuf,
    owner_nonce: PathBuf,
    basal_nonce: PathBuf,
    image_fixtures: Option<PathBuf>,
}

async fn start_rig(name: &str, served: Served) -> Option<Rig> {
    start_rig_with_references(name, served, None).await
}

async fn start_rig_with_references(
    name: &str,
    served: Served,
    surface: Option<PathBuf>,
) -> Option<Rig> {
    let subc = broca_test_support::subc_bin("ck-subc", "SUBC_CORE_BIN");
    if !subc.exists() {
        assert!(
            !require_subc(),
            "BROCA_REQUIRE_SUBC=1 but the daemon binary is missing: {}",
            subc.display()
        );
        println!("SKIP {name}: {} missing", subc.display());
        return None;
    }
    let root = broca_test_support::scratch_root().join(format!(
        "classifier-conformance-{name}-{}",
        std::process::id()
    ));
    broca_test_support::remove_rig_dir(&root);
    let (config_home, runtime_dir, data_home, home) = (
        root.join("config"),
        root.join("runtime"),
        root.join("data-home"),
        root.join("home"),
    );
    for dir in [&config_home, &runtime_dir, &data_home, &home] {
        std::fs::create_dir_all(dir).unwrap();
    }
    std::fs::create_dir_all(config_home.join("cortexkit")).unwrap();
    let project_root = root.join("project");
    std::fs::create_dir_all(&project_root).unwrap();
    let state_root = root.join("broca-state");
    seed_catalog(&state_root, served);
    let routing_state = Arc::new(routed::State::new(served));
    let state = Arc::new(StandIn {
        routing: Some(routing_state.clone()),
        ..Default::default()
    });
    let stand_in = start_stand_in(state.clone()).await;
    let egress_host = url::Url::parse(&stand_in)
        .unwrap()
        .host_str()
        .unwrap()
        .to_owned();
    let broca_config = config_home.join("cortexkit/broca.jsonc");
    std::fs::write(
        &broca_config,
        serde_json::to_vec(
            &json!({"account_selection":{"routing_module":routed::ROUTER},
                "session_storage":{"deployment_key_id":1},
                "llm_tools":{"image_references":surface.is_some()},"providers": {
                "typesafe": {"base_url": format!("{stand_in}/v1")},
                "cloudflare-workers-ai": {"base_url": format!("{stand_in}/client/v4")},
                "openai": {"base_url": format!("{stand_in}/v1")},
            }}),
        )
        .unwrap(),
    )
    .unwrap();
    let connection_file = runtime_dir.join("subc-connection.json");
    let stub = broca_test_support::subc_bin("fake-aft-stub", "FAKE_AFT_STUB_BIN");
    assert!(
        stub.exists(),
        "classifier scoped rig needs fake-aft-stub: {}",
        stub.display()
    );
    let owner_nonce = root.join("owner.nonce");
    let basal_nonce = root.join("basal.nonce");
    let owner_events = root.join("owner-events.jsonl");
    let scopes = root.join("scopes.json");
    std::fs::write(
        &scopes,
        serde_json::to_vec(&json!([{
            "ref": "classifier-run", "scope_epoch": 1, "kind": "head",
        "attributes": {"agent_id": "classifier-agent", "run_id": "classifier-run"}
        , "carriers": [{"principal": {"kind": "reserved", "module_id": "basal"}}]
        }]))
        .unwrap(),
    )
    .unwrap();
    let mut config = json!({
        "version": 1,
        "scope_authority_owners": ["classifier-owner"],
        "modules": {
            "basal": {
                "program": broca_test_support::ckdev_binary(&stub, broca_test_support::scratch_root()),
                "args": [], "reserved": true, "enabled": true,
                "env": {"FAKE_AFT_MODULE_ID": "basal", "FAKE_AFT_LAUNCH_NONCE_PATH": basal_nonce}
            },
            "classifier-owner": {
                "program": broca_test_support::ckdev_binary(&stub, broca_test_support::scratch_root()),
                "args": [], "reserved": true, "enabled": true,
                "env": {"FAKE_AFT_MODULE_ID": "classifier-owner", "FAKE_AFT_SCOPE_SYNC_PATH": scopes,
                    "FAKE_AFT_EVENTS_PATH": owner_events, "FAKE_AFT_LAUNCH_NONCE_PATH": owner_nonce}
            },
            "broca": {
                "program": broca_test_support::ckdev_binary(
                    Path::new(env!("CARGO_BIN_EXE_ck-broca")),
                    broca_test_support::scratch_root(),
                ),
                "args": [],
                "env": {
                    "BROCA_STATE_ROOT": state_root,
                    "XDG_DATA_HOME": data_home,
                    "CK_LOG": if name == "kill" {
                        "info,broca.lifecycle=debug,broca.system_one=debug"
                    } else {
                        "info"
                    },
                },
                "enabled": true
            }
        }
    });
    let image_fixtures = surface.map(|surface| {
        let fixtures = root.join("images.fixtures.json");
        std::fs::write(&fixtures, "[]").unwrap();
        let hex = |path: &Path| path.to_string_lossy().as_bytes().iter()
            .map(|byte| format!("{byte:02x}")).collect::<String>();
        config["modules"]["cerebellum"] = json!({
            "program":broca_test_support::ckdev_binary(surface, broca_test_support::scratch_root()),
            // The daemon names neither the module id nor a FAKE_AFT_MODULE_ID for a supervised
            // module, so the stand-in is told it is `cerebellum` here; without it, it exits at once.
            "args":["--module-id","cerebellum",format!("--SURFACE_FIXTURES={}",hex(&fixtures)),format!("--SURFACE_REQUESTS={}",hex(&root.join("images.requests")))],
            "reserved":true,"enabled":true,"env":{"SUBC_CONNECTION":connection_file}
        });
        fixtures
    });
    std::fs::write(
        config_home.join("cortexkit/subc.jsonc"),
        serde_json::to_vec_pretty(&config).unwrap(),
    )
    .unwrap();
    let daemon = broca_test_support::retry_executable_file_busy(|| {
        broca_test_support::tokio_rig_command(
            broca_test_support::ckdev_binary(&subc, broca_test_support::scratch_root()),
            &root,
            "daemon",
        )?
        .env("XDG_CONFIG_HOME", &config_home)
        .env("XDG_RUNTIME_DIR", &runtime_dir)
        .env("XDG_DATA_HOME", &data_home)
        .env("HOME", &home)
        .env_remove("BROCA_STATE_ROOT")
        .env_remove("BROCA_CONFIG_PATH")
        .env_remove("BROCA_PROVIDER_BASE_URL")
        .env("SUBC_PORT", "0")
        .env_remove("SUBC_LAUNCH_NONCE")
        .env_remove("SUBC_LAUNCH_NONCE_FD")
        .env_remove("SUBC_MODULE_ID")
        .kill_on_drop(true)
        .spawn()
    })
    .unwrap();
    let daemon = broca_test_support::RigChild::new(daemon, &root, "daemon");
    broca_test_support::wait_until("the daemon's connection file", || {
        let published = connection_file.exists();
        async move {
            published
                .then_some(())
                .ok_or_else(|| "not published yet".to_owned())
        }
    })
    .await;
    broca_test_support::wait_until("classifier scope sync", || async {
        let text = std::fs::read_to_string(&owner_events).unwrap_or_default();
        if text
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .any(|event| event["kind"] == "scope_sync_response")
        {
            Ok(())
        } else {
            Err("scope not synced".to_owned())
        }
    })
    .await;
    if image_fixtures.is_some() {
        broca_test_support::wait_until("Cerebellum image source registered", || async {
            std::fs::read_to_string(root.join("images.requests"))
                .ok()
                .filter(|text| text.contains("hello-ack"))
                .map(|_| ())
                .ok_or_else(|| "image source not registered".to_owned())
        })
        .await;
    }
    Some(Rig {
        routed: Some(routed::register(&connection_file, routing_state).await),
        daemon,
        served,
        connection_file,
        project_root: project_root.canonicalize().unwrap(),
        egress_host,
        state,
        state_root,
        owner_nonce,
        basal_nonce,
        image_fixtures,
    })
}

/// A classifier route to the real `ck-broca`, opened as an outside caller opens it.
struct BrocaClassifierRoute {
    connection: Arc<SubcConnection>,
    route: RouteHandle,
}

impl Rig {
    async fn open(&self) -> Result<BrocaClassifierRoute, String> {
        self.open_as(true, false).await
    }

    async fn open_as(&self, scoped: bool, basal: bool) -> Result<BrocaClassifierRoute, String> {
        let nonce = if basal {
            &self.basal_nonce
        } else {
            &self.owner_nonce
        };
        broca_test_support::wait_until("classifier caller nonce", || async {
            std::fs::read_to_string(nonce)
                .map_err(|e| e.to_string())
                .and_then(|s| {
                    if s.trim().is_empty() {
                        Err("empty nonce".into())
                    } else {
                        Ok(())
                    }
                })
        })
        .await;
        let connection = Arc::new(
            SubcConnection::connect_with_consumer_identity(
                &self.connection_file,
                Some(subc_control::ConsumerIdentity {
                    module_id: if basal {
                        "basal".into()
                    } else {
                        "classifier-owner".into()
                    },
                    launch_nonce: std::fs::read_to_string(nonce)
                        .map_err(|e| e.to_string())?
                        .trim()
                        .into(),
                }),
            )
            .await
            .map_err(|e| format!("connect: {e}"))?,
        );
        let identity =
            broca_protocol::BindIdentity::new(self.project_root.clone(), "core", "classifier");
        let route = if !scoped {
            connection
                .route_open_classifier_within(
                    "broca",
                    &identity,
                    RouteOpenRetry::within(Duration::from_secs(60), Duration::from_millis(200)),
                )
                .await
                .map_err(|e| format!("route.open: {e}"))?
        } else {
            connection
                .route_open_classifier_scoped_within(
                    "broca",
                    &identity,
                    subc_protocol::scope::ScopeSelector::new(
                        subc_protocol::Principal::Reserved {
                            module_id: "classifier-owner".into(),
                        },
                        "classifier-run",
                        Some(1),
                    ),
                    RouteOpenRetry::within(Duration::from_secs(60), Duration::from_millis(200)),
                )
                .await
                .map_err(|e| format!("route.open: {e}"))?
        };
        Ok(BrocaClassifierRoute { connection, route })
    }
}

#[async_trait]
impl ClassifierRoute for BrocaClassifierRoute {
    async fn request(&self, method: &str, params: &str) -> Result<Reply, RouteFailure> {
        let body = format!(
            "{{\"method\":{},\"params\":{params}}}",
            serde_json::to_string(method).unwrap()
        );
        let terminal = self
            .connection
            .route_request_terminal_with_deadline(
                &self.route,
                body.into_bytes(),
                Duration::from_secs(120),
            )
            .await
            .map_err(|e| RouteFailure::new(e.to_string()))?;
        match terminal {
            Ok(response) => {
                #[derive(serde::Deserialize)]
                struct Envelope<'a> {
                    #[serde(borrow)]
                    result: &'a serde_json::value::RawValue,
                }
                let envelope: Envelope<'_> = serde_json::from_slice(&response)
                    .map_err(|e| RouteFailure::new(format!("undecodable response: {e}")))?;
                Ok(Reply::Response(envelope.result.get().to_owned()))
            }
            Err(error) => Ok(Reply::Error(serde_json::from_slice(&error).map_err(
                |e| RouteFailure::new(format!("undecodable error body: {e}")),
            )?)),
        }
    }
}

struct Subject<'a> {
    rig: &'a Rig,
}

#[async_trait]
impl ClassifierSubject for Subject<'_> {
    type Route = BrocaClassifierRoute;

    async fn route(&self) -> Result<Self::Route, String> {
        self.rig.open().await
    }

    fn served_models(&self) -> Vec<ServedModel> {
        let model = |model: &str, images_max, context_tokens| ServedModel {
            model: model.into(),
            priced: true,
            images_max,
            context_tokens,
            egress_host: self.rig.egress_host.clone(),
        };
        let jev = || model(JEV, None, None);
        let workers_ai = || {
            [
                model(CLEF, Some(4), Some(65_536)),
                model(CLEF_FLASH, Some(4), Some(24_576)),
            ]
        };
        match self.rig.served {
            Served::Jev => vec![jev()],
            Served::WorkersAi => workers_ai().into(),
            Served::All => std::iter::once(jev())
                .chain(workers_ai())
                .chain([model(OPENAI_DECISIONS, Some(4), None)])
                .collect(),
        }
    }

    fn non_classifier_model(&self) -> Option<String> {
        Some(CHAT_ROW.into())
    }

    fn kindless_model(&self) -> Option<String> {
        Some(KINDLESS_ROW.into())
    }

    async fn script(&self, key: &str, scripted: Scripted) {
        self.rig
            .state
            .scripts
            .lock()
            .unwrap()
            .insert(key.to_owned(), scripted);
    }

    async fn calls(&self, key: &str) -> usize {
        self.rig
            .state
            .calls
            .lock()
            .unwrap()
            .get(key)
            .copied()
            .unwrap_or(0)
    }

    fn can_hold_calls(&self) -> bool {
        true
    }

    async fn hold_next(&self, key: &str) {
        self.rig
            .state
            .hold_next
            .lock()
            .unwrap()
            .insert(key.to_owned(), Arc::new(Notify::new()));
    }

    async fn is_held(&self, key: &str) -> bool {
        self.rig.state.held.lock().unwrap().contains_key(key)
    }

    async fn release(&self, key: &str) {
        let held = self.rig.state.held.lock().unwrap().get(key).cloned();
        if let Some(release) = held {
            release.notify_one();
        }
        self.rig.state.hold_next.lock().unwrap().remove(key);
    }

    async fn pause(&self) {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    async fn script_routing(
        &self,
        outcomes: Vec<cortexkit_role_classifier_conformance::RoutingOutcome>,
    ) -> bool {
        let Some(services) = &self.rig.routed else {
            return false;
        };
        services.state.script(outcomes);
        true
    }

    async fn routing_observations(
        &self,
    ) -> Option<cortexkit_role_classifier_conformance::RoutingObservations> {
        self.rig
            .routed
            .as_ref()
            .map(|services| services.state.observations())
    }

    async fn script_routing_admission_refusal(
        &self,
        refusal: cortexkit_role_classifier_conformance::RoutingRefusalFixture,
    ) -> bool {
        let Some(services) = &self.rig.routed else {
            return false;
        };
        services.state.admission_refusal(refusal);
        true
    }

    async fn script_routing_renewal(
        &self,
        refusal: cortexkit_role_classifier_conformance::RoutingRefusalFixture,
    ) -> bool {
        let Some(services) = &self.rig.routed else {
            return false;
        };
        services.state.renewal_refusal(refusal);
        true
    }

    async fn finish_routing(&self) {
        if let Some(services) = &self.rig.routed {
            services.state.finish();
        }
    }

    async fn issue_image_reference(&self, content_type: &str, bytes: Vec<u8>) -> Option<String> {
        let path = self.rig.image_fixtures.as_ref()?;
        let mut fixtures: Vec<Value> =
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let handle = format!("ih{:032x}", fixtures.len());
        // The stand-in answers `image.resolve` with the binary reply body (a `u32`
        // big-endian head length, the head as JSON, then the image bytes), so the fixture
        // carries those exact body bytes base64-encoded; the stand-in only pipes them.
        let head = serde_json::to_vec(&json!({
            "content_type": content_type,
            "length": bytes.len(),
            "sha256": format!("{:x}", Sha256::digest(&bytes)),
        }))
        .unwrap();
        let mut body = (head.len() as u32).to_be_bytes().to_vec();
        body.extend_from_slice(&head);
        body.extend_from_slice(&bytes);
        fixtures.push(
            json!({"match":{"method":"image.resolve","scope_ref":"classifier-run","handle":handle},
            "stdout":STANDARD.encode(body)}),
        );
        let temporary = path.with_extension("new");
        std::fs::write(&temporary, serde_json::to_vec(&fixtures).unwrap()).unwrap();
        std::fs::rename(temporary, path).unwrap();
        Some(handle)
    }

    async fn set_image_source_down(&self, down: bool) {
        let path = self
            .rig
            .image_fixtures
            .as_ref()
            .expect("image source configured")
            .with_extension("down");
        if down {
            std::fs::write(path, "").unwrap();
        } else {
            std::fs::remove_file(path).unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn classifier_image_reference_conformance_uses_stand_in_cerebellum() {
    let Some(surface) = std::env::var_os("FAKE_SURFACE_BIN")
        .map(PathBuf::from)
        .filter(|path| path.is_file())
    else {
        assert!(
            !require_subc(),
            "image-reference conformance requires a rebuilt FAKE_SURFACE_BIN"
        );
        eprintln!(
            "SKIP image-reference conformance: set FAKE_SURFACE_BIN to the rebuilt fake-surface"
        );
        return;
    };
    let Some(rig) =
        start_rig_with_references("image-references", Served::WorkersAi, Some(surface)).await
    else {
        return;
    };
    let report = run_suite(&Subject { rig: &rig }).await;
    assert_workers_ai_conformance(&report, true);
    let received = rig.state.received.lock().unwrap();
    assert!(
        received
            .iter()
            .any(|(_, body)| body["images"][0]["base64"].is_string()),
        "resolved images reached Workers AI"
    );
}

const ROUTED_CASES: [&str; 9] = [
    "routed_replay_keeps_decision",
    "routed_partial_failure_keeps_model",
    "routed_reply_has_decision_id",
    "routed_pin_never_substituted",
    "routed_admission_refusals",
    "routed_transient_admission_refusals",
    "routed_permanent_admission_refusal",
    "routed_renewal_refusals",
    "routed_initial_account_failure_bounded",
];

fn assert_workers_ai_conformance(
    report: &cortexkit_role_classifier_conformance::SuiteReport,
    image_references: bool,
) {
    assert_eq!(report.checks.len(), CHECKS.len());
    let mut not_applicable = Vec::new();
    for (check, spec) in report.checks.iter().zip(CHECKS) {
        assert_eq!(check.check, spec.name);
        let reference_only = matches!(
            check.check,
            "image_reference_resolved_and_answered"
                | "image_reference_oversized_refused_like_inline"
                | "image_source_down_refused_transient"
                | "image_reference_identity_is_its_handle"
        );
        if let Some(reason) = routed::fixed_account_only_reason(check.check) {
            not_applicable.push(check.check);
            assert_eq!(
                check.outcome,
                CheckOutcome::NotApplicable {
                    reason: reason.into()
                },
                "{check:?}"
            );
        } else if reference_only && !image_references {
            not_applicable.push(check.check);
            assert!(
                matches!(check.outcome, CheckOutcome::NotApplicable { .. }),
                "{check:?}"
            );
        } else {
            assert_eq!(check.outcome, CheckOutcome::Passed, "{check:?}");
        }
    }
    assert_eq!(
        report.verdict,
        SuiteVerdict::PassedExceptNotApplicable { not_applicable }
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn classifier_conformance_suite_passes_against_the_real_serve_path() {
    let Some(rig) = start_rig("suite", Served::Jev).await else {
        return;
    };
    let report = run_suite(&Subject { rig: &rig }).await;
    for check in &report.checks {
        println!("{}: {:?}", check.check, check.outcome);
    }
    routed::validate_report(&report).unwrap_or_else(|failures| panic!("{failures}"));
    // The batch store is broca's own file, beside (never inside) the run index.
    assert!(rig.state_root.join("system-one.db").exists());
}

/// The suite again, with every served model a Cloudflare Workers AI one (Clef and Clef-flash),
/// so each check runs through broca's Workers AI client against a stand-in answering in
/// Cloudflare's shapes. Every provider call must have gone to the Workers AI run endpoint of
/// the model the batch named, with that model's own value in the body.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn classifier_conformance_suite_passes_through_workers_ai() {
    let Some(rig) = start_rig("workers-ai", Served::WorkersAi).await else {
        return;
    };
    let report = run_suite(&Subject { rig: &rig }).await;
    for check in &report.checks {
        println!("{}: {:?}", check.check, check.outcome);
    }
    assert_workers_ai_conformance(&report, false);
    let received = rig.state.received.lock().unwrap().clone();
    assert!(!received.is_empty(), "the suite reached the stand-in");
    for (path, body) in &received {
        let model = path
            .strip_prefix(WORKERS_AI_RUN_PREFIX)
            .and_then(|suffix| suffix.split_once("/ai/run/@cf/cloudflare/"))
            .map(|(_, model)| model)
            .unwrap_or_else(|| panic!("a call outside the Workers AI run endpoint: {path}"));
        assert!(
            matches!(model, "clef" | "clef-flash"),
            "an unrouted model path: {path}"
        );
        assert_eq!(body["model"], model, "the body names the endpoint's model");
    }
}

/// The `classifier/v1` `role.describe` bytes, as broca serves them on a classifier route, are
/// the role's capability golden. Regenerate with `BROCA_UPDATE_GOLDEN=1`. The stand-in's
/// loopback host is the egress host here, since that is where this rig sends item text.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn classifier_role_describe_matches_its_golden_through_the_real_serve_path() {
    let Some(rig) = start_rig("golden", Served::All).await else {
        return;
    };
    let route = rig.open().await.expect("the classifier route opens");
    let Reply::Response(served) = route.request("role.describe", "{}").await.unwrap() else {
        panic!("role.describe was refused");
    };
    let golden = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../broca-wire/tests/golden/classifier_role_describe.json");
    if std::env::var_os("BROCA_UPDATE_GOLDEN").is_some() {
        std::fs::write(&golden, &served).unwrap();
    }
    let expected = std::fs::read_to_string(&golden).expect("the golden exists");
    assert_eq!(
        served,
        expected.trim_end(),
        "classifier role.describe moved"
    );
    let describe: cortexkit_role_classifier::describe::RoleDescribe =
        serde_json::from_str(&served).unwrap();
    cortexkit_role_classifier::describe::check_describe(&describe).unwrap();
    let listed: Vec<&str> = describe.models.iter().map(|m| m.model.as_str()).collect();
    assert_eq!(
        listed,
        [JEV, CLEF, CLEF_FLASH, OPENAI_DECISIONS],
        "exactly the models broca can serve now"
    );
}

/// One route, one role, decided at the bind through the real daemon: a classifier route serves
/// no llm-runner op, an llm-runner route serves no `classify.run`, and a bind declaring both
/// roles, or a classifier version broca does not serve, is refused so the open fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn route_roles_are_chosen_at_the_bind_through_the_real_daemon() {
    let Some(rig) = start_rig("roles", Served::Jev).await else {
        return;
    };
    let classifier = rig.open().await.expect("the classifier route opens");
    match classifier.request("session.read", "{}").await.unwrap() {
        Reply::Error(body) => assert_eq!(body.code, "unknown_method"),
        Reply::Response(text) => panic!("a classifier route served session.read: {text}"),
    }
    let connection = classifier.connection.clone();
    let identity =
        broca_protocol::BindIdentity::new(rig.project_root.clone(), "core", "classifier");
    let runner = BrocaClassifierRoute {
        connection: connection.clone(),
        route: connection
            .route_open_management("broca", &identity)
            .await
            .expect("an llm-runner route opens"),
    };
    match runner
        .request(
            "classify.run",
            &json!({"batch_id": "b", "model": JEV, "questions": {}, "items": []}).to_string(),
        )
        .await
        .unwrap()
    {
        Reply::Error(body) => assert_eq!(body.code, "unknown_method"),
        Reply::Response(text) => panic!("an llm-runner route served classify.run: {text}"),
    }
    let quick = RouteOpenRetry::within(Duration::from_secs(2), Duration::from_millis(200));
    for roles in [
        vec![("classifier", "v2")],
        vec![("classifier", "v1"), ("llm-runner", "v1")],
    ] {
        let roles: std::collections::BTreeMap<String, String> = roles
            .into_iter()
            .map(|(role, version)| (role.to_owned(), version.to_owned()))
            .collect();
        let refused = connection
            .route_open_management_roles_within("broca", &identity, roles.clone(), quick)
            .await;
        let error = refused.expect_err("the bind must be refused").to_string();
        assert!(
            error.contains("role_versions_unsupported"),
            "{roles:?}: the open failed without broca's refusal: {error}"
        );
    }
}

/// Select broca alone from the daemon roster so crash tests leave the scope owner alive.
fn children(state_root: &Path) -> Vec<(u32, u64)> {
    let path = state_root
        .parent()
        .unwrap()
        .join("data-home/cortexkit/run/live-children.json");
    let roster: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    roster["children"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|child| child["module_id"] == "broca")
        .map(|child| {
            (
                u32::try_from(child["pid"].as_u64().unwrap()).unwrap(),
                child["start_time"]
                    .as_u64()
                    .expect("roster child start time"),
            )
        })
        .collect()
}

/// The batch's `(state, owner)` and its recorded outcomes `(index, kind, body)`, read straight
/// from broca's batch store file, read-only.
fn store_view(
    state_root: &Path,
    batch_id: &str,
) -> (String, Option<String>, Vec<(i64, String, String)>) {
    let conn = rusqlite::Connection::open_with_flags(
        state_root.join("system-one.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let (state, owner) = conn
        .query_row(
            "SELECT state, owner FROM batch WHERE role = 'classifier' AND batch_id = ?1",
            [batch_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    let mut statement = conn
        .prepare(
            "SELECT item_index, kind, body FROM item_outcome
              WHERE role = 'classifier' AND batch_id = ?1 ORDER BY item_index",
        )
        .unwrap();
    let outcomes = statement
        .query_map([batch_id], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .unwrap()
        .map(Result::unwrap)
        .collect();
    (state, owner, outcomes)
}

/// Boot must release the dead owner's claim before serving, but routing replay in the new
/// process can temporarily hold the same batch while it reports the interrupted provider run.
fn crash_batch_is_idle(
    state: &str,
    owner: Option<&str>,
    dead_owner: &str,
    replacement_pid: u32,
) -> Result<bool, String> {
    match (state, owner) {
        ("idle", None) => Ok(true),
        ("running", Some(owner))
            if owner != dead_owner
                && owner.split_once('-').and_then(|(pid, _)| pid.parse().ok())
                    == Some(replacement_pid) =>
        {
            Ok(false)
        }
        _ => Err(format!(
            "unexpected batch claim: state={state:?}, owner={owner:?}"
        )),
    }
}

#[test]
fn only_the_replacement_process_may_temporarily_hold_a_released_batch() {
    assert_eq!(crash_batch_is_idle("idle", None, "21-old", 42), Ok(true));
    assert_eq!(
        crash_batch_is_idle("running", Some("42-new"), "21-old", 42),
        Ok(false)
    );
    assert!(crash_batch_is_idle("running", Some("21-old"), "21-old", 42).is_err());
    assert!(crash_batch_is_idle("running", Some("42-old"), "42-old", 42).is_err());
    assert!(crash_batch_is_idle("running", Some("99-other"), "21-old", 42).is_err());
    assert!(crash_batch_is_idle("idle", Some("42-new"), "21-old", 42).is_err());
}

/// broca is force-killed while a Clef batch is in flight, with its
/// second item's provider call held open at the stand-in. The daemon starts broca again; the
/// new process releases the batch the dead one left running, before it serves anything; and a
/// re-send of the batch calls the provider only for the two items that had no answer, serving
/// the answered one byte for byte as the provider spelled it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_in_flight_when_broca_is_killed_is_released_and_resumed() {
    let Some(rig) = start_rig("kill", Served::WorkersAi).await else {
        return;
    };
    let key = |state: &str| state_key(&Value::String(state.to_owned()));
    // Spellings a decoder would change, so a served answer that was re-encoded shows.
    let answered = r#"{"q":{"type":"noul","noul":0.950}}"#;
    let answer = |answers: &str| {
        format!(
            r#"{{"model":"clef","answers":{answers},"usage":{{"input_tokens":12,"output_tokens":0}}}}"#
        )
    };
    for (state, answers) in [
        ("killed-a", answered),
        ("killed-b", r#"{"q":{"type":"noul","noul":0.5}}"#),
        ("killed-c", r#"{"q":{"type":"noul","noul":0.25}}"#),
    ] {
        rig.state
            .scripts
            .lock()
            .unwrap()
            .insert(key(state), Scripted::Answer(answer(answers)));
    }
    rig.state
        .hold_next
        .lock()
        .unwrap()
        .insert(key("killed-b"), Arc::new(Notify::new()));
    let params = json!({
        "batch_id": "killed",
        "model": CLEF,
        "questions": {"q": {"type": "noul", "instructions": "Is it flagged?"}},
        "items": [{"state": "killed-a"}, {"state": "killed-b"}, {"state": "killed-c"}],
    })
    .to_string();

    let route = rig.open().await.expect("the classifier route opens");
    let in_flight = {
        let params = params.clone();
        tokio::spawn(async move { route.request("classify.run", &params).await })
    };
    broca_test_support::wait_until("the second item's call is held at the stand-in", || {
        let held = rig
            .state
            .held
            .lock()
            .unwrap()
            .contains_key(&key("killed-b"));
        async move { held.then_some(()).ok_or_else(|| "not held yet".to_owned()) }
    })
    .await;
    let (state, owner, outcomes) = store_view(&rig.state_root, "killed");
    assert_eq!(state, "running");
    let original_owner = owner.expect("the running batch has an owner");
    let owner_marker = rig.state_root.join(format!(
        "system-one.db.owner-{:x}.lock",
        Sha256::digest(original_owner.as_bytes())
    ));
    assert!(
        owner_marker.is_file(),
        "claimed batch has no owner marker: {owner_marker:?}"
    );
    assert_eq!(
        outcomes.len(),
        1,
        "only the first item is answered: {outcomes:?}"
    );
    assert_eq!((outcomes[0].0, outcomes[0].1.as_str()), (0, "answered"));

    let before_facts = system_one_facts(&rig.state_root, "killed");
    assert_eq!(before_facts.len(), 1);
    let broca = children(&rig.state_root);
    assert_eq!(broca.len(), 1, "the daemon supervises one broca: {broca:?}");
    assert_eq!(
        original_owner.split_once('-').unwrap().0,
        broca[0].0.to_string(),
        "the killed process owns the batch"
    );
    let cut_at = std::time::Instant::now();
    for &(pid, birth) in &broca {
        let process = subc_os::Process::open(pid).unwrap().expect("broca is live");
        assert_eq!(
            subc_os::parent_pid(pid),
            Some(rig.daemon.id().expect("rig daemon is live")),
            "only terminate children of this rig's daemon"
        );
        assert_eq!(process.observe().expect("broca is live").start_time, birth);
        #[cfg(unix)]
        assert!(process.signal(subc_os::Signal::Kill).unwrap());
        #[cfg(windows)]
        assert!(process.force_stop(birth, Duration::from_secs(5)).unwrap());
    }
    let killed_in = cut_at.elapsed();
    // The call that was in flight never gets its reply.
    let lost = in_flight.await.unwrap();
    assert!(
        !matches!(lost, Ok(Reply::Response(_))),
        "the killed call answered: {lost:?}"
    );

    // A route opens only once the restarted broca serves, and it releases left-running
    // batches before it serves.
    let route = rig
        .open()
        .await
        .expect("the restarted broca serves a route");
    let after = children(&rig.state_root);
    assert!(
        after.len() == 1 && !broca.contains(&after[0]),
        "a new broca process serves: before {broca:?}, after {after:?}"
    );
    let outcomes =
        broca_test_support::wait_until("replacement routing replay releases the batch", || {
            let (state, owner, outcomes) = store_view(&rig.state_root, "killed");
            std::future::ready(match crash_batch_is_idle(
                &state,
                owner.as_deref(),
                &original_owner,
                after[0].0,
            ) {
                Ok(true) => Ok(outcomes),
                Ok(false) => Err(format!("replacement is replaying routing reports: {owner:?}")),
                Err(error) => panic!(
                    "the dead owner's batch was not released before serving: {error}; \
                     previous_owner={original_owner:?}, marker={:?}, processes={broca:?}->{after:?}, \
                     killed_in={killed_in:?}, reopened_in={:?}\n{}",
                    std::fs::metadata(&owner_marker),
                    cut_at.elapsed(),
                    broca_test_support::rig_log_diagnostics(
                        &rig.state_root.parent().unwrap().join("data-home/cortexkit"),
                        &rig.state_root,
                    )
                ),
            })
        })
        .await;
    assert_eq!(outcomes.len(), 1);

    let Reply::Response(reply) = route.request("classify.run", &params).await.unwrap() else {
        panic!("the re-send was refused");
    };
    let calls = |state: &str| {
        rig.state
            .calls
            .lock()
            .unwrap()
            .get(&key(state))
            .copied()
            .unwrap_or(0)
    };
    assert_eq!(
        (calls("killed-a"), calls("killed-b"), calls("killed-c")),
        (1, 2, 1),
        "the re-send called only the unanswered items"
    );
    #[derive(serde::Deserialize)]
    struct Raw<'a> {
        #[serde(borrow)]
        items: Vec<RawItem<'a>>,
    }
    #[derive(serde::Deserialize)]
    struct RawItem<'a> {
        #[serde(borrow, default)]
        answers: Option<&'a serde_json::value::RawValue>,
    }
    let raw: Raw<'_> = serde_json::from_str(&reply).unwrap();
    let texts: Vec<Option<&str>> = raw
        .items
        .iter()
        .map(|item| item.answers.map(|answers| answers.get()))
        .collect();
    assert_eq!(
        texts,
        [
            Some(answered),
            Some(r#"{"q":{"type":"noul","noul":0.5}}"#),
            Some(r#"{"q":{"type":"noul","noul":0.25}}"#),
        ],
        "the stored answer is served as the provider spelled it"
    );
    let (state, _, outcomes) = store_view(&rig.state_root, "killed");
    assert_eq!(state, "idle");
    assert_eq!(outcomes.len(), 3);
    let facts = system_one_facts(&rig.state_root, "killed");
    assert_eq!(facts.len(), 3);
    assert_eq!(
        facts[0], before_facts[0],
        "restart must preserve the first paid item's exact bytes"
    );
    assert!(matches!(
        route.request("classify.run", &params).await.unwrap(),
        Reply::Response(_)
    ));
    assert_eq!(system_one_facts(&rig.state_root, "killed"), facts);
    // Let the held connection from the killed process go.
    let held = rig
        .state
        .held
        .lock()
        .unwrap()
        .get(&key("killed-b"))
        .cloned();
    if let Some(release) = held {
        release.notify_one();
    }
}

fn system_one_facts(state_root: &Path, batch: &str) -> Vec<String> {
    let conn = rusqlite::Connection::open_with_flags(
        state_root.join("run-index.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let mut statement = conn.prepare("SELECT segment_json FROM export_facts WHERE json_extract(segment_json, '$.kind')='system_one' AND json_extract(segment_json, '$.batch_id')=?1 ORDER BY json_extract(segment_json, '$.item_index')").unwrap();
    statement
        .query_map([batch], |row| row.get(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

fn assert_no_batch_or_fact(rig: &Rig, batch: &str) {
    let conn = rusqlite::Connection::open_with_flags(
        rig.state_root.join("system-one.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let batches: i64 = conn
        .query_row(
            "SELECT count(*) FROM batch WHERE batch_id=?1",
            [batch],
            |row| row.get(0),
        )
        .unwrap();
    let items: i64 = conn
        .query_row(
            "SELECT count(*) FROM item_outcome WHERE batch_id=?1",
            [batch],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!((batches, items), (0, 0));
    assert!(system_one_facts(&rig.state_root, batch).is_empty());
    assert!(rig.state.calls.lock().unwrap().is_empty());
}

fn simple_params(batch: &str) -> String {
    json!({"batch_id": batch, "model": JEV,
        "questions": {"q": {"type": "noul", "instructions": "Is it flagged?"}},
        "items": [{"state": "a"}, {"state": "b"}]})
    .to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unscoped_real_classifier_route_refuses_without_writes_or_provider_calls() {
    let Some(rig) = start_rig("unscoped", Served::Jev).await else {
        return;
    };
    let route = rig.open_as(false, false).await.unwrap();
    let Reply::Error(error) = route
        .request("classify.run", &simple_params("unscoped"))
        .await
        .unwrap()
    else {
        panic!("unscoped request admitted")
    };
    assert_eq!(error.code, "scope_required");
    assert_no_batch_or_fact(&rig, "unscoped");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn basal_real_classifier_route_without_flow_is_refused() {
    let Some(rig) = start_rig("basal", Served::Jev).await else {
        return;
    };
    for scoped in [false, true] {
        let route = rig.open_as(scoped, true).await.unwrap();
        let Reply::Error(error) = route
            .request("classify.run", &simple_params("basal"))
            .await
            .unwrap()
        else {
            panic!("Basal request admitted without flow")
        };
        assert_eq!(error.code, "flow_scope_required");
        assert_no_batch_or_fact(&rig, "basal");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scoped_real_classifier_route_exports_paid_items_once_across_resends() {
    let Some(rig) = start_rig("facts", Served::Jev).await else {
        return;
    };
    for state in ["a", "b"] {
        rig.state.scripts.lock().unwrap().insert(state_key(&Value::String(state.into())),
            Scripted::Answer(r#"{"model":"jev-1.13.0","answers":{"q":{"type":"noul","noul":0.5}},"usage":{"input_tokens":100}}"#.into()));
    }
    let route = rig.open().await.unwrap();
    let params = simple_params("paid");
    assert!(matches!(
        route.request("classify.run", &params).await.unwrap(),
        Reply::Response(_)
    ));
    let facts = system_one_facts(&rig.state_root, "paid");
    assert_eq!(facts.len(), 2);
    for (index, json) in facts.iter().enumerate() {
        let fact: Value = serde_json::from_str(json).unwrap();
        assert_eq!(fact["item_index"], index);
        assert_eq!(fact["agent_id"], "classifier-agent");
        assert_eq!(fact["run_id"], "classifier-run");
        assert!(fact.get("flow_id").is_none());
        assert_eq!(fact["usage"]["input_tokens"], 100);
        assert!(fact["usage"].get("output_tokens").is_none());
    }
    assert!(matches!(
        route.request("classify.run", &params).await.unwrap(),
        Reply::Response(_)
    ));
    assert_eq!(system_one_facts(&rig.state_root, "paid"), facts);
    assert!(rig
        .state
        .calls
        .lock()
        .unwrap()
        .values()
        .all(|calls| *calls == 1));
}
