use super::*;
use broca_module_serve::account_routing::{
    AccountSelectionConfig, RoutingClient, SubcRoutingTransport,
};
use broca_protocol::{BindPrincipal, SessionScope};
use serde_json::{json, Value};
use subc_control::{ClientControlRequest, ClientControlResponse};
use subc_protocol::scope::{ScopeKind, ScopeSelector, ScopeStamp, ScopeStatus, CAP_SCOPES_V1};
use subc_protocol::{Frame, FrameType, Principal, RouteTarget};

pub(super) const OWNER: &str = "fixture-owner";
pub(super) const ROUTER: &str = "fixture-routing";

#[derive(Clone)]
pub(super) struct DaemonScopes(pub(super) Vec<ScopeStamp>);

#[async_trait::async_trait]
impl broca_subc::ScopeDescriber for DaemonScopes {
    async fn describe(
        &self,
        owner: &Principal,
        reference: &str,
    ) -> Result<broca_subc::DescribedScope, String> {
        let stamp = self
            .0
            .iter()
            .find(|stamp| &stamp.owner == owner && stamp.scope_ref == reference)
            .expect("describe a fixture scope")
            .clone();
        Ok(broca_subc::DescribedScope {
            status: ScopeStatus::Live,
            scope_epoch: Some(stamp.scope_epoch),
            stamp: Some(stamp),
            owner_synced: true,
            owner_configured: true,
        })
    }
}

#[derive(Debug)]
pub(super) struct SeenAccountCall {
    channel: u16,
    pub(super) params: Value,
    pub(super) stamp: Option<ScopeStamp>,
}

pub(super) async fn routing_socket(
    root: &std::path::Path,
    scopes: DaemonScopes,
) -> (
    Arc<broca_subc::SubcConnection>,
    Arc<Mutex<Vec<SeenAccountCall>>>,
    Arc<Mutex<Vec<u16>>>,
    tokio::task::JoinHandle<()>,
) {
    use subc_transport::connection_file::{ConnectionInfo, Endpoint, SCHEMA_VERSION};
    let path = root.join("scoped-routing.json");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let key = vec![0x19; 32];
    let daemon_id = [0x51; 16];
    subc_transport::connection_file::write_atomic(
        &path,
        &ConnectionInfo {
            schema: SCHEMA_VERSION,
            wire_version: None,
            endpoints: vec![Endpoint {
                host: "127.0.0.1".into(),
                port: listener.local_addr().unwrap().port(),
            }],
            key: key.clone(),
            daemon_id,
            pid: std::process::id(),
            daemon_ver: "scoped-routing-fixture".into(),
        },
    )
    .unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let seen = calls.clone();
    let closed = Arc::new(Mutex::new(Vec::new()));
    let goodbyes = closed.clone();
    let task = tokio::spawn(async move {
        use subc_transport::{read_frame, write_frame};
        let (mut socket, _) = listener.accept().await.unwrap();
        subc_transport::authenticate_server(
            &mut socket,
            &key,
            &daemon_id,
            "scoped-routing-fixture",
            broca_test_support::STAND_IN_AUTH_DEADLINE,
        )
        .await
        .unwrap();
        let mut next_channel = 10;
        let mut routes = HashMap::new();
        while let Some(frame) = read_frame(&mut socket).await.unwrap() {
            let (ty, body) = match (frame.header.channel, frame.header.ty) {
                (0, FrameType::Ping) => (FrameType::Pong, Vec::new()),
                (0, FrameType::Request) => {
                    let request =
                        serde_json::from_slice::<ClientControlRequest>(&frame.body).unwrap();
                    let reply = match request {
                        ClientControlRequest::ServerDescribe {} => {
                            ClientControlResponse::ServerDescribe {
                                protocol_ver: 1,
                                subc_ops: vec![],
                                capabilities: vec![CAP_SCOPES_V1.into()],
                                connected_clients: 1,
                                counters: None,
                                build_git_sha: None,
                                build_lock_digest: None,
                                capability_requirements: vec![],
                                machine_id: None,
                                config_path: None,
                                pid: None,
                                uptime_ms: None,
                                disk: None,
                            }
                        }
                        ClientControlRequest::RouteOpen {
                            target,
                            scope,
                            consumer_identity,
                            consumer_capabilities,
                            ..
                        } => {
                            assert_eq!(
                                consumer_capabilities,
                                Some(vec![
                                    "open-spend-limit/v1".into(),
                                    "account-final-on-resume/v1".into(),
                                    "spend-check-wait/v1".into(),
                                ])
                            );
                            assert_eq!(
                                target,
                                RouteTarget::ManagementSurface {
                                    module_id: ROUTER.into()
                                }
                            );
                            assert_eq!(consumer_identity, supervised_broca_identity());
                            let stamp = scope.map(|selected| {
                                scopes
                                    .0
                                    .iter()
                                    .find(|stamp| {
                                        selected
                                            == ScopeSelector::new(
                                                stamp.owner.clone(),
                                                &stamp.scope_ref,
                                                Some(stamp.scope_epoch),
                                            )
                                    })
                                    .expect(
                                        "route.open selected a fixture's frozen owner/ref/epoch",
                                    )
                                    .clone()
                            });
                            next_channel += 1;
                            routes.insert(next_channel, stamp);
                            ClientControlResponse::RouteOpen {
                                route_channel: next_channel,
                                route_epoch: 1,
                                request_window: None,
                                watch_window: None,
                            }
                        }
                        other => panic!("unexpected routing control: {other:?}"),
                    };
                    (FrameType::Response, serde_json::to_vec(&reply).unwrap())
                }
                (_, FrameType::Goodbye) => {
                    routes.remove(&frame.header.channel);
                    goodbyes.lock().unwrap().push(frame.header.channel);
                    continue;
                }
                (channel, FrameType::Request) => {
                    let req = serde_json::from_slice::<Value>(&frame.body).unwrap();
                    match req["method"].as_str().unwrap() {
                        "role.describe" => {
                            let describe =
                                cortexkit_role_routing::describe::RoleDescribe::new(vec![], false)
                                    .with_capability("account_continue")
                                    .with_capability("account_continue_resume");
                            (
                                FrameType::Response,
                                serde_json::to_vec(&json!({"result": describe})).unwrap(),
                            )
                        }
                        "route.account_for" => {
                            seen.lock().unwrap().push(SeenAccountCall {
                                channel,
                                params: req["params"].clone(),
                                stamp: routes[&channel].clone(),
                            });
                            if req["params"]["mode"] == "continue" {
                                let hold = json!({"result": {
                                    "kind":"hold", "routing_code":"spend_limit_reached", "until_ms":30,
                                    "detail":{"limit":{"scope":"overall", "period":"day",
                                        "limit_nanos":20, "spent_nanos":19, "held_nanos":17,
                                        "resets_at_ms":30, "later_member":1}}
                                }});
                                (FrameType::Response, serde_json::to_vec(&hold).unwrap())
                            } else {
                                (
                                    FrameType::Error,
                                    br#"{"code":"pool_exhausted","message":"fixture pool exhausted"}"#
                                        .to_vec(),
                                )
                            }
                        }
                        other => panic!("unexpected routing method: {other}"),
                    }
                }
                other => panic!("unexpected routing frame: {other:?}"),
            };
            let response = Frame::build(
                ty,
                frame.header.flags,
                frame.header.channel,
                frame.header.epoch,
                frame.header.corr,
                body,
            )
            .unwrap();
            write_frame(&mut socket, &response).await.unwrap();
        }
    });
    let conn = broca_subc::SubcConnection::connect_with_consumer_identity(
        &path,
        supervised_broca_identity(),
    )
    .await
    .unwrap();
    (Arc::new(conn), calls, closed, task)
}

pub(super) fn scope_stamp(reference: &str, kind: ScopeKind, attrs: Value) -> ScopeStamp {
    ScopeStamp::new(
        Principal::Reserved {
            module_id: OWNER.into(),
        },
        reference,
        7,
        kind,
    )
    .with_attributes(serde_json::from_value(attrs).unwrap())
    .with_owner_authorized(true)
}

async fn ask_routing(live: &LiveLoopExecutor, req: &broca_core::RunRequest) {
    let _ = live
        .choose_account_for_episode(
            req,
            true,
            EpisodeAccountPreference {
                pin: (Some(AuthMethod::Oauth), None),
                pool: None,
                credential_id: None,
                reuse: None,
                warm_credential: None,
                admission_id: None,
                moved: false,
                first_step: None,
            },
            &AdmissionList::default(),
            (None, None),
            Default::default(),
            None,
        )
        .await
        .0;
    let selection: broca_core::AuthSelection = serde_json::from_value(json!({
        "credential_id": "oauth:anthropic:fixture", "account_ref": "fixture-account",
        "account_decision": {"path": "routed", "admission_id": "test-admission", "decision_id": "test-decision",
            "conversation_key": "test-conversation"},
    })).unwrap();
    let frozen = broca_provider::families::anthropic_frozen_config("test-model");
    let config: broca_records::record::RunConfig = serde_json::from_value(json!({
        "model": req.model, "tools": [], "tool_choice": req.tool_choice, "generation": req.generation,
        "response_format": broca_protocol::request::ResponseFormat::default(), "context_epoch": 0,
        "renderer_version": frozen.renderer_version, "frozen_render_config": frozen, "auth_selection": selection,
    })).unwrap();
    let wall = broca_session_loop::account_move::Wall {
        run_id: &req.run_id.0,
        step_id: 1,
        selection: &selection,
        predecessor: "test-decision",
        credential_id: &selection.credential_id,
        account: "fixture-account",
        limit_window: "seven_day",
        resets_at_ms: None,
        retry_after_s: None,
        observed_at_ms: 1,
        attempt_seq: 2,
        refusals: &[],
        renderer_version: config.renderer_version,
        render_config: &config.frozen_render_config,
        run_config: &config,
        routed_limits: false,
        reask: false,
        waited: 0,
        head_turn: false,
    };
    let Err(broca_session_loop::account_move::Answer::Hold(answer)) =
        AccountMoves::new(live, req, None, None).offer(&wall).await
    else {
        panic!("expected a spending hold on the pooled channel");
    };
    let limit = answer.spend_limit.unwrap().limit;
    assert_eq!(limit.spent_nanos, 19);
    assert_eq!(limit.held_nanos, Some(17));
}

#[tokio::test]
async fn session_account_admission_and_continuation_use_the_frozen_scope_route() {
    let root = fresh_vault_root("scoped-account-routing");
    let stamps = DaemonScopes(vec![
        scope_stamp("head", ScopeKind::Head, json!({"agent_id": "head-agent"})),
        scope_stamp(
            "worker",
            ScopeKind::Ephemeral,
            json!({"on_behalf_of_agent": "worker-alfonso", "run_id": "worker-run"}),
        ),
    ]);
    let (conn, seen, _, daemon) = routing_socket(&root, stamps.clone()).await;
    let vault = CapturingVaultDaemon::start(&root).await;
    let mut live = executor_with_capturing_vault(&root, &vault).await;
    live.vault.as_ref().unwrap().listing.store(
        serde_json::from_value(json!({
            "credentials": [], "grants": 1, "grant_tuples": [], "view": "scoped-routing",
        }))
        .unwrap(),
    );
    live.plane = Arc::new(SubcToolPlane::new(conn.clone(), "unused"));
    live.plane.set_scope_describer(Arc::new(stamps.clone()));
    live.routing = Some(Arc::new(RoutingClient::new(
        Arc::new(SubcRoutingTransport::new(
            conn,
            Some(ROUTER.into()),
            BindIdentity::new(&root, "broca", "accounts"),
        )),
        AccountSelectionConfig::default(),
    )));

    let mut req = drift_request(&root);
    for (index, stamp) in std::iter::once(None)
        .chain(stamps.0.iter().map(Some))
        .enumerate()
    {
        req.run_id.0 = format!("fixture-run-{index}");
        req.scope = stamp.map(|stamp| SessionScope {
            owner: BindPrincipal::Reserved {
                module_id: OWNER.into(),
            },
            scope_ref: stamp.scope_ref.clone(),
            scope_epoch: stamp.scope_epoch,
            agent_id_frozen: true,
            flow_id: None,
            sender: None,
            agent_id: (stamp.scope_ref == "head").then(|| "head-agent".into()),
            run_id: (stamp.scope_ref == "worker").then(|| "worker-run".into()),
        });
        ask_routing(&live, &req).await;
    }
    let calls = std::mem::take(&mut *seen.lock().unwrap());
    daemon.abort();
    let _ = daemon.await;
    std::fs::remove_dir_all(&root).unwrap();

    assert_eq!(calls.len(), 6, "two calls from each run: {calls:?}");
    let mut channels = std::collections::HashSet::new();
    for (pair, stamp) in calls
        .as_chunks::<2>()
        .0
        .iter()
        .zip(std::iter::once(None).chain(stamps.0.iter().map(Some)))
    {
        assert_eq!(pair[0].params["mode"], "admit");
        assert_eq!(pair[1].params["mode"], "continue");
        let received = (pair[0].stamp.as_ref(), pair[1].stamp.as_ref());
        assert_eq!(
            received,
            (stamp, stamp),
            "daemon stamps on admission and continuation"
        );
        assert_eq!(
            pair[0].channel, pair[1].channel,
            "continuation uses the pooled admission route"
        );
        assert!(
            channels.insert(pair[0].channel),
            "scopes must not share routes"
        );
    }
}

#[tokio::test]
async fn a_cold_heads_fork_admits_under_its_scope_and_closes_the_route() {
    let root = fresh_vault_root("cold-head-routing");
    let stamp = scope_stamp(
        "cold-head",
        ScopeKind::Head,
        json!({"agent_id":"head-agent"}),
    );
    let scopes = DaemonScopes(vec![stamp.clone()]);
    let (conn, seen, closed, daemon) = routing_socket(&root, scopes.clone()).await;
    let mut live = LiveLoopExecutor::new(
        &root,
        Arc::new(SubcToolPlane::new(conn.clone(), "unused")),
        None,
    );
    live.plane.set_scope_describer(Arc::new(scopes));
    live.routing = Some(Arc::new(RoutingClient::new(
        Arc::new(SubcRoutingTransport::new(
            conn,
            Some(ROUTER.into()),
            BindIdentity::new(&root, "broca", "accounts"),
        )),
        AccountSelectionConfig::default(),
    )));
    let mut job = fork_job(&root, "http://127.0.0.1:1/unused");
    let head = job.head.clone();
    job.head_scope = Some(SessionScope {
        owner: BindPrincipal::Reserved {
            module_id: OWNER.into(),
        },
        scope_ref: stamp.scope_ref.clone(),
        scope_epoch: stamp.scope_epoch,
        agent_id_frozen: false,
        flow_id: None,
        sender: None,
        agent_id: None,
        run_id: None,
    });
    assert!(matches!(
        live.fork_call(job).await,
        broca_module::executor::ForkCallOutcome::Refused(_)
    ));
    let channel = {
        let calls = seen.lock().unwrap();
        assert_eq!(
            calls.len(),
            1,
            "the fork sent exactly one account admission"
        );
        assert_eq!(calls[0].stamp.as_ref(), Some(&stamp));
        calls[0].channel
    };
    broca_test_support::wait_until("the cold fork closed its owned routing channel", || async {
        let closed = closed.lock().unwrap();
        closed
            .contains(&channel)
            .then_some(())
            .ok_or_else(|| format!("closed {closed:?}"))
    })
    .await;
    assert!(live.plane.existing_session_lifecycle_token(&head).is_none());
    daemon.abort();
    let _ = daemon.await;
    std::fs::remove_dir_all(&root).unwrap();
}
