//! Role declarations select isolated management routes; sessionless roles never touch a lineage.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use broca_module::fanout::Delivery;
use broca_module::registry::{ActorHandle, LineageOpener, OpenError, RegistryHandle};
use broca_module::serve::{
    CancelResponse, RetractResponse, RunStatusResponse, SendRequest, SendResponse, ServeError,
    ServeHandler, SessionReadRequest, SessionReadResponse, StatusResponse, SubscribeFrom,
};
use broca_module::LineageRegistry;
use broca_module_serve::llm_tools::{LlmTools, NoPrivateContent};
use broca_module_serve::serve::{
    serve_connection_with_llm_tools, ServeEnd, ServeIoError, VaultGauge,
};
use broca_module_serve::system_one::{BatchCatalog, Config, SystemOne};
use broca_protocol::BindIdentity;
use broca_store::grants::{
    Card, CardAnswer, CardState, Decision, Grant, GrantsStore, ScopeIdentity,
};
use serde_json::{json, Value};
use subc_protocol::session::ModuleControlRequest;
use subc_protocol::{
    BindIdentity as SubcBindIdentity, Flags, Frame, FrameType, ModuleHelloAckBody, Principal,
    Priority, PROTOCOL_VERSION,
};
use subc_transport::{read_frame, write_frame};
use tokio::sync::mpsc;

// The manifest walk sends empty params to every operation. A transient refusal keeps a valid
// empty read from panicking the fixture; role-isolation tests still fail because they require
// unknown_method, and NoLineages separately proves that no session actor opens.
struct NoSessions;

#[async_trait::async_trait]
impl ServeHandler for NoSessions {
    async fn send(&self, _: SendRequest) -> Result<SendResponse, ServeError> {
        Err(ServeError::Transient("role fixture has no sessions".into()))
    }
    async fn retract(
        &self,
        _: &BindIdentity,
        _: broca_protocol::SubmissionId,
    ) -> Result<RetractResponse, ServeError> {
        Err(ServeError::Transient("role fixture has no sessions".into()))
    }
    async fn subscribe(
        &self,
        _: &BindIdentity,
        _: SubscribeFrom,
        _: mpsc::Sender<Delivery>,
    ) -> Result<(), ServeError> {
        Err(ServeError::Transient("role fixture has no sessions".into()))
    }
    async fn read(&self, _: SessionReadRequest) -> Result<SessionReadResponse, ServeError> {
        Err(ServeError::Transient("role fixture has no sessions".into()))
    }
    async fn cancel(
        &self,
        _: &BindIdentity,
        _: broca_protocol::RunId,
    ) -> Result<CancelResponse, ServeError> {
        Err(ServeError::Transient("role fixture has no sessions".into()))
    }
    async fn status(&self, _: &BindIdentity) -> Result<StatusResponse, ServeError> {
        Err(ServeError::Transient("role fixture has no sessions".into()))
    }
    async fn run_status(
        &self,
        _: &BindIdentity,
        _: broca_protocol::RunId,
    ) -> Result<RunStatusResponse, ServeError> {
        Err(ServeError::Transient("role fixture has no sessions".into()))
    }
}

#[derive(Default)]
struct NoLineages(AtomicUsize);

#[async_trait::async_trait]
impl LineageOpener for NoLineages {
    /// A session store whose runtime never opens: this opener keeps no sessions.
    fn store_slot(&self) -> &std::sync::Arc<broca_module::store_open::StoreSlot> {
        static SLOT: std::sync::OnceLock<std::sync::Arc<broca_module::store_open::StoreSlot>> =
            std::sync::OnceLock::new();
        SLOT.get_or_init(|| {
            std::sync::Arc::new(broca_module::store_open::StoreSlot::awaiting_key(
                std::path::Path::new("/nonexistent-broca-test-store"),
                1,
            ))
        })
    }
    async fn open(
        &self,
        _: &BindIdentity,
        _: u64,
        _: RegistryHandle,
    ) -> Result<ActorHandle, OpenError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(OpenError::Open("sessionless route opened a lineage".into()))
    }
}

/// The session-address inventory counts history authorization reads. Most role tests poison
/// those reads; permission tests allow the bind itself, then prove the operations add none.
struct PoisonAddresses {
    reads: AtomicUsize,
    refuse_reads: bool,
    inventory: Arc<broca_store::SqliteStore>,
}

impl PoisonAddresses {
    fn new(refuse_reads: bool) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let root = broca_test_support::scratch_root().join(format!(
            "role-binding-inventory-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&root).unwrap();
        let db = root.join("run-index.db");
        let inventory = Arc::new(broca_store::SqliteStore::open(&db).unwrap());
        broca_store::session_refs::migrate(
            &db,
            &broca_store::session_refs::StoredSessions::new(&root),
        )
        .unwrap();
        Self {
            reads: AtomicUsize::new(0),
            refuse_reads,
            inventory,
        }
    }
}

impl broca_store::SessionAddressResolver for PoisonAddresses {
    fn resolve_session_address(
        &self,
        bind: &BindIdentity,
        workdir: Option<&std::path::Path>,
        reservation: Option<&broca_store::session_address::ScopeReservation>,
    ) -> Result<BindIdentity, broca_store::session_address::SessionAddressError> {
        broca_store::SessionAddressResolver::resolve_session_address(
            &*self.inventory,
            bind,
            workdir,
            reservation,
        )
    }

    fn scope_reservation(
        &self,
        _: &BindIdentity,
    ) -> Result<
        Option<broca_store::session_address::ScopeReservation>,
        broca_store::session_address::SessionAddressError,
    > {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if !self.refuse_reads {
            return Ok(None);
        }
        Err(
            broca_store::session_address::SessionAddressError::Unavailable(
                broca_store::session_address::InventoryUnavailable::StoreError(
                    "poisoned inventory".into(),
                ),
            ),
        )
    }
}

struct EmptyCatalog;

impl BatchCatalog for EmptyCatalog {
    fn row(&self, _: &str) -> Option<broca_catalog::ModelBatchRow> {
        None
    }
}

fn flags() -> Flags {
    Flags::new(false, Priority::Passive, false)
}

struct Rig {
    daemon: tokio::io::DuplexStream,
    opens: Arc<NoLineages>,
    history: Arc<PoisonAddresses>,
    grants: Option<Arc<GrantsStore>>,
    serve: tokio::task::JoinHandle<Result<ServeEnd, ServeIoError>>,
}

impl Rig {
    async fn start(model_batches: bool) -> Self {
        Self::start_configured(model_batches, false).await
    }

    async fn start_with_tools() -> Self {
        Self::start_configured(true, true).await
    }

    async fn start_configured(model_batches: bool, with_tools: bool) -> Self {
        let (daemon, module) = tokio::io::duplex(1 << 20);
        let (reader, writer) = tokio::io::split(module);
        let opens = Arc::new(NoLineages::default());
        let history = Arc::new(PoisonAddresses::new(!with_tools));
        let system_one = model_batches.then(|| {
            use broca_module_serve::system_one::{
                credential::NoCredential, workers_ai::WorkersAi, CLAIRIC_MODEL_PATH,
            };
            let config = Config::default();
            let adapter = WorkersAi::new(
                None,
                CLAIRIC_MODEL_PATH,
                Arc::new(NoCredential),
                config.attempt_timeout,
            )
            .unwrap();
            Arc::new(
                SystemOne::new(
                    Arc::new(broca_store::SystemOneStore::open_in_memory().unwrap()),
                    "test",
                    Arc::new(EmptyCatalog),
                    vec![],
                    config,
                    Arc::new(AtomicUsize::new(0)),
                )
                .with_clairic(Arc::new(adapter)),
            )
        });
        let grants = with_tools.then(|| Arc::new(GrantsStore::open_in_memory().unwrap()));
        let llm_tools = match (&system_one, &grants) {
            (Some(system), Some(grants)) => Some(Arc::new(
                LlmTools::new(
                    Arc::new(system.fork_for_tools()),
                    Default::default(),
                    Arc::new(NoPrivateContent),
                )
                .with_held(Arc::new(
                    broca_module_serve::llm_tools::held::HeldCalls::new(
                        grants.clone(),
                        "role-binding".into(),
                    ),
                )),
            )),
            _ => None,
        };
        let serve = tokio::spawn(serve_connection_with_llm_tools(
            reader,
            writer,
            "broca",
            Arc::new(NoSessions),
            Arc::new({
                let registry = LineageRegistry::new(opens.clone());
                registry.set_session_address_resolver(history.clone());
                registry
            }),
            VaultGauge::not_in_use(),
            None,
            Default::default(),
            None,
            None,
            None,
            None,
            system_one,
            llm_tools,
            None,
            None,
        ));
        let mut rig = Self {
            daemon,
            opens,
            history,
            grants,
            serve,
        };
        let hello = rig.reply().await;
        assert_eq!(hello.header.ty, FrameType::Hello);
        rig.write(
            Frame::build(
                FrameType::HelloAck,
                flags(),
                0,
                0,
                hello.header.corr,
                serde_json::to_vec(&ModuleHelloAckBody {
                    resume_token: None,
                    negotiated_ver: PROTOCOL_VERSION,
                    subc_ops: vec![],
                    subc_capabilities: vec![],
                    storage: None,
                    machine_id: None,
                })
                .unwrap(),
            )
            .unwrap(),
        )
        .await;
        rig
    }

    async fn write(&mut self, frame: Frame) {
        write_frame(&mut self.daemon, &frame).await.unwrap();
    }

    async fn reply(&mut self) -> Frame {
        tokio::time::timeout(Duration::from_secs(10), read_frame(&mut self.daemon))
            .await
            .expect("serve did not answer within 10 seconds")
            .unwrap()
            .unwrap()
    }

    async fn bind(
        &mut self,
        channel: u16,
        roles: Option<&[(&str, &str)]>,
        sessionless: bool,
    ) -> Frame {
        self.bind_with_stamp(channel, roles, sessionless, sessionless)
            .await
    }

    async fn bind_with_stamp(
        &mut self,
        channel: u16,
        roles: Option<&[(&str, &str)]>,
        sessionless: bool,
        stamped: bool,
    ) -> Frame {
        self.bind_with_caller(channel, roles, sessionless, stamped, None)
            .await
    }

    async fn bind_with_caller(
        &mut self,
        channel: u16,
        roles: Option<&[(&str, &str)]>,
        sessionless: bool,
        stamped: bool,
        principal: Option<Principal>,
    ) -> Frame {
        // Sessionless binds send an invalid identity to prove they bypass key validation.
        // They also carry a scope stamp, which must not trigger session-history authorization.
        let identity = if sessionless {
            SubcBindIdentity::new("runner", "not\u{1f}keyable")
        } else {
            SubcBindIdentity::new("runner", "role-binding")
        };
        let bind = ModuleControlRequest::RouteBind {
            route_channel: channel,
            epoch: 1,
            target: subc_protocol::RouteTarget::ManagementSurface {
                module_id: "broca".into(),
            },
            identity,
            principal,
            consumer_capabilities: None,
            admission_facts: None,
            scope: stamped.then(|| {
                serde_json::from_value(json!({
                    "owner": {"kind": "reserved", "module_id": "prefrontal-core"},
                    "ref": "run", "scope_epoch": 1, "kind": "head", "owner_authorized": true,
                    "attributes": {"agent_id": "agent", "run_id": "run"}
                }))
                .unwrap()
            }),
            role_versions: roles.map(|roles| {
                roles
                    .iter()
                    .map(|(role, version)| (role.to_string(), version.to_string()))
                    .collect::<BTreeMap<_, _>>()
            }),
            call_mode: None,
        };
        self.write(
            Frame::build(
                FrameType::Request,
                flags(),
                0,
                0,
                1000 + u64::from(channel),
                serde_json::to_vec(&bind).unwrap(),
            )
            .unwrap(),
        )
        .await;
        self.reply().await
    }

    async fn request(&mut self, channel: u16, method: &str) -> Frame {
        self.request_params(channel, method, json!({})).await
    }

    async fn request_params(&mut self, channel: u16, method: &str, params: Value) -> Frame {
        self.request_body(channel, json!({"method": method, "params": params}))
            .await
    }

    async fn request_body(&mut self, channel: u16, body: Value) -> Frame {
        self.write_body(channel, 1, body).await;
        self.reply().await
    }

    async fn write_body(&mut self, channel: u16, corr: u64, body: Value) {
        self.write(
            Frame::build(
                FrameType::Request,
                flags(),
                channel,
                1,
                corr,
                serde_json::to_vec(&body).unwrap(),
            )
            .unwrap(),
        )
        .await;
    }

    async fn cancel(&mut self, channel: u16, corr: u64) {
        self.write(Frame::build(FrameType::Cancel, flags(), channel, 1, corr, vec![]).unwrap())
            .await;
    }

    async fn finish(mut self) {
        self.write(Frame::build(FrameType::Goodbye, flags(), 0, 0, 9999, vec![]).unwrap())
            .await;
        assert_eq!(self.serve.await.unwrap().unwrap(), ServeEnd::Goodbye);
        assert_eq!(
            self.opens.0.load(Ordering::SeqCst),
            0,
            "a route opened session history"
        );
    }
}

#[tokio::test]
async fn capture_extract_unknown_model_on_serve_path() {
    let mut rig = Rig::start(true).await;
    assert_eq!(
        rig.bind(1, Some(&[("extractor", "v1")]), true)
            .await
            .header
            .ty,
        FrameType::Response
    );
    let reply = rig
        .request_params(
            1,
            "extract.run",
            json!({
                "batch_id":"unknown", "model":"clairic", "fields":{"total":{"type":"number"}},
                "items":[{"state":"unused"}]
            }),
        )
        .await;
    assert_eq!(reply.header.ty, FrameType::Error);
    assert_eq!(body(&reply)["code"], "model_unknown");
    if let Some(path) = std::env::var_os("BROCA_EXTRACT_SERVE_UNKNOWN_SAMPLE") {
        std::fs::write(path, &reply.body).unwrap();
    }
    rig.finish().await;
}

#[tokio::test]
async fn extract_unknown_model_serve_refusal_lists_accepted_models() {
    let mut rig = Rig::start(true).await;
    assert_eq!(
        rig.bind(1, Some(&[("extractor", "v1")]), true)
            .await
            .header
            .ty,
        FrameType::Response
    );
    let reply = rig
        .request_params(
            1,
            "extract.run",
            json!({
                "batch_id":"unknown", "model":"clairic", "fields":{"total":{"type":"number"}},
                "items":[{"state":"unused"}]
            }),
        )
        .await;
    assert_eq!(reply.header.ty, FrameType::Error);
    let body = body(&reply);
    assert_eq!(body["code"], "model_unknown");
    assert_eq!(
        body["detail"]["accepted_models"],
        json!(["cloudflare-workers-ai/@cf/cloudflare/clairic"])
    );
    assert!(body["message"]
        .as_str()
        .unwrap()
        .contains("cloudflare-workers-ai/@cf/cloudflare/clairic"));
    rig.finish().await;
}

fn body(frame: &Frame) -> Value {
    serde_json::from_slice(&frame.body).unwrap()
}

fn assert_unknown(frame: &Frame, method: &str) {
    assert_eq!(
        frame.header.ty,
        FrameType::Error,
        "{method}: {}",
        body(frame)
    );
    assert_eq!(
        body(frame)["code"],
        "unknown_method",
        "{method}: {}",
        body(frame)
    );
}

fn grant_identity(run: &str) -> ScopeIdentity {
    ScopeIdentity {
        owner: "reserved:owner".into(),
        scope_ref: run.into(),
        scope_epoch: 1,
    }
}

fn seed_grant(store: &GrantsStore, key: &str, at: i64) -> Grant {
    store
        .put_card(&Card {
            project_id: None,
            dedup_key: key.into(),
            scope: grant_identity(key),
            agent_id: "agent".into(),
            provider: "typesafe".into(),
            content: "{}".into(),
            card_id: Some(format!("card-{key}")),
            state: CardState::Pending,
        })
        .unwrap();
    store
        .apply_answer(
            &grant_identity(key),
            CardAnswer {
                dedup_key: key.into(),
                card_id: format!("card-{key}"),
                decision: Decision::Allow24h,
                run_live: true,
            },
            at,
        )
        .unwrap();
    store
        .grants()
        .unwrap()
        .into_iter()
        .find(|grant| grant.source_card_id == format!("card-{key}"))
        .unwrap()
}

fn management_body(method: &str, params: Value) -> Value {
    json!({"method":method,"params":params})
}

fn role_body(name: &str, arguments: Value) -> Value {
    json!({"name":name,"arguments":arguments})
}

async fn bind_permission_pair(
    rig: &mut Rig,
    management_channel: u16,
    role_channel: u16,
    principal: Principal,
    agent_scoped: bool,
) {
    for (channel, roles, sessionless) in [
        (management_channel, None, false),
        (role_channel, Some(&[("permissions", "v1")][..]), true),
    ] {
        let bound = rig
            .bind_with_caller(
                channel,
                roles,
                sessionless,
                agent_scoped,
                Some(principal.clone()),
            )
            .await;
        assert_eq!(
            bound.header.ty,
            FrameType::Response,
            "binding {channel}: {}",
            body(&bound)
        );
    }
}

async fn request_permission_forms(
    rig: &mut Rig,
    management_channel: u16,
    role_channel: u16,
    method: &str,
    params: Value,
) -> (Frame, Frame) {
    let management = rig
        .request_body(management_channel, management_body(method, params.clone()))
        .await;
    let role = rig
        .request_body(role_channel, role_body(method, params))
        .await;
    assert_eq!(
        management.header.ty, role.header.ty,
        "{method}: frame kinds differ"
    );
    assert_eq!(management.body, role.body, "{method}: reply bodies differ");
    (management, role)
}

#[tokio::test]
async fn legacy_and_explicit_runner_bindings_keep_the_same_bytes() {
    // These binds all target ManagementSurface, including the llm-runner declarations. Configure
    // the permission service so their permissions calls test dispatch, not a missing service.
    let mut rig = Rig::start_with_tools().await;
    let declarations: &[Option<&[(&str, &str)]>] = &[
        None,
        Some(&[]),
        Some(&[("unrelated-role", "v9")]),
        Some(&[("llm-runner", "v1")]),
    ];
    let mut legacy = None;
    for (index, roles) in declarations.iter().enumerate() {
        let channel = index as u16 + 1;
        assert_eq!(
            rig.bind(channel, *roles, false).await.header.ty,
            FrameType::Response
        );
        let reply = rig.request(channel, "role.describe").await;
        assert_eq!(reply.header.ty, FrameType::Response);
        assert!(body(&reply)["result"]["majors"].is_array());
        if let Some(bytes) = &legacy {
            assert_eq!(&reply.body, bytes);
        } else {
            legacy = Some(reply.body);
        }
        for method in [
            "classify.run",
            "tool.catalog",
            "tool.call",
            "late_results",
            "late_results.ack",
        ] {
            assert_unknown(&rig.request(channel, method).await, method);
        }
        for method in ["permissions.list", "permissions.revoke"] {
            let reply = rig.request(channel, method).await;
            assert_eq!(reply.header.ty, FrameType::Error);
            assert_eq!(body(&reply)["code"], "permissions_operator_required");
        }
    }
    rig.finish().await;
}

#[tokio::test]
async fn classifier_binding_remains_sessionless_and_role_isolated() {
    let mut rig = Rig::start(true).await;
    assert_eq!(
        rig.bind(1, Some(&[("classifier", "v1")]), true)
            .await
            .header
            .ty,
        FrameType::Response
    );
    let reply = rig.request(1, "role.describe").await;
    assert_eq!(reply.header.ty, FrameType::Response);
    assert_eq!(body(&reply)["result"]["role"], "classifier/v1");
    for method in [
        "extract.run",
        "session.send",
        "session.read",
        "session.subscribe",
        "tool.catalog",
        "tool.call",
        "late_results",
        "late_results.ack",
        "permissions.list",
        "permissions.revoke",
    ] {
        assert_unknown(&rig.request(1, method).await, method);
    }
    rig.finish().await;
}

#[tokio::test]
async fn extractor_binding_is_sessionless_but_extract_run_requires_a_scope() {
    let mut rig = Rig::start(true).await;
    for (channel, stamped, code) in [(1, true, "invalid_params"), (2, false, "scope_required")] {
        let bind = rig
            .bind_with_stamp(channel, Some(&[("extractor", "v1")]), true, stamped)
            .await;
        assert_eq!(bind.header.ty, FrameType::Response);
        let describe = rig.request(channel, "role.describe").await;
        assert_eq!(body(&describe)["result"]["role"], "extractor/v1");
        assert_eq!(
            body(&rig.request(channel, "extract.run").await)["code"],
            code
        );
        for method in ["classify.run", "session.read", "tool.call"] {
            assert_unknown(&rig.request(channel, method).await, method);
        }
    }
    rig.finish().await;
}

#[tokio::test]
async fn new_roles_are_sessionless_and_answer_only_unknown_method() {
    // Neither placeholder role depends on the classifier being configured.
    let mut rig = Rig::start(false).await;
    // The poisoned reader must refuse an ordinary stamped bind, so a passing sessionless
    // bind cannot be explained by a fixture that silently skips history authorization.
    let ordinary = rig
        .bind_with_stamp(3, Some(&[("llm-runner", "v1")]), false, true)
        .await;
    assert_eq!(ordinary.header.ty, FrameType::Error);
    assert!(rig.history.reads.swap(0, Ordering::SeqCst) > 0);
    for (channel, role) in [(1, "tool-provider"), (2, "permissions")] {
        let bound = rig.bind(channel, Some(&[(role, "v1")]), true).await;
        assert_eq!(
            bound.header.ty,
            FrameType::Response,
            "{role}: {}",
            body(&bound)
        );
        for method in [
            "role.describe",
            "classify.run",
            "session.send",
            "session.read",
            "session.head",
            "session.subscribe",
            "run.status",
            "vault.audit",
            "memory.report",
            "tool.catalog",
            "tool.call",
            "late_results",
            "late_results.ack",
            "permissions.list",
            "permissions.revoke",
            "unrecognized.op",
        ] {
            assert_unknown(&rig.request(channel, method).await, method);
        }
    }
    assert_eq!(
        rig.history.reads.load(Ordering::SeqCst),
        0,
        "sessionless routes read session history"
    );
    rig.finish().await;
}

#[tokio::test]
async fn mixed_roles_are_refused_as_one_role_per_route() {
    let mut rig = Rig::start(true).await;
    let roles = ["llm-runner", "classifier", "tool-provider", "permissions"];
    for (index, first) in roles.iter().enumerate() {
        for second in &roles[index + 1..] {
            let reply = rig
                .bind(1, Some(&[(first, "v1"), (second, "v1")]), false)
                .await;
            assert_eq!(reply.header.ty, FrameType::Error);
            assert_eq!(body(&reply)["code"], "role_versions_unsupported");
            assert!(body(&reply)["message"]
                .as_str()
                .unwrap()
                .starts_with("a route serves one role;"));
        }
    }
    rig.finish().await;
}

#[tokio::test]
async fn unsupported_role_versions_are_refused() {
    let mut rig = Rig::start(true).await;
    for role in [
        "llm-runner",
        "classifier",
        "extractor",
        "tool-provider",
        "permissions",
    ] {
        let reply = rig.bind(1, Some(&[(role, "v2")]), false).await;
        assert_eq!(reply.header.ty, FrameType::Error);
        assert_eq!(body(&reply)["code"], "role_versions_unsupported");
        assert!(body(&reply)["message"]
            .as_str()
            .unwrap()
            .contains(&format!("this build serves {role} v1 only")));
    }
    rig.finish().await;
}

#[tokio::test]
async fn unconfigured_classifier_is_still_refused() {
    let mut rig = Rig::start(false).await;
    let reply = rig.bind(1, Some(&[("classifier", "v1")]), false).await;
    assert_eq!(reply.header.ty, FrameType::Error);
    assert_eq!(body(&reply)["code"], "role_versions_unsupported");
    assert_eq!(
        body(&reply)["message"],
        "this build does not serve classifier v1"
    );
    rig.finish().await;
}

#[tokio::test]
async fn management_permissions_match_role_bytes_for_callers_params_revokes_and_cancel() {
    let mut rig = Rig::start_with_tools().await;
    let store = rig.grants.clone().unwrap();
    let at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let management_grant = seed_grant(&store, "management", at);
    let role_grant = seed_grant(&store, "role", at);

    bind_permission_pair(&mut rig, 1, 2, Principal::Direct, false).await;
    bind_permission_pair(
        &mut rig,
        3,
        4,
        Principal::Reserved {
            module_id: "cingulate".into(),
        },
        false,
    )
    .await;
    bind_permission_pair(
        &mut rig,
        5,
        6,
        Principal::Reserved {
            module_id: "basal".into(),
        },
        false,
    )
    .await;
    // A scope's agent and run attributes never stand in for the attested caller. This pair must
    // bind successfully so the request reaches the permission caller check itself.
    bind_permission_pair(
        &mut rig,
        7,
        8,
        Principal::Reserved {
            module_id: "owner".into(),
        },
        true,
    )
    .await;
    let opens_after_binds = rig.opens.0.load(Ordering::SeqCst);
    let reads_after_binds = rig.history.reads.load(Ordering::SeqCst);

    let revoked_sample: Value = serde_json::from_str(include_str!(
        "fixtures/permissions-v1/provider-revoke-revoked.json"
    ))
    .unwrap();
    let not_found_sample: Value = serde_json::from_str(include_str!(
        "fixtures/permissions-v1/provider-revoke-not-found.json"
    ))
    .unwrap();
    for (management_channel, role_channel) in [(1, 2), (3, 4)] {
        for params in [json!({}), json!({"agent_id":"agent"})] {
            let (management, _) = request_permission_forms(
                &mut rig,
                management_channel,
                role_channel,
                "permissions.list",
                params,
            )
            .await;
            assert_eq!(management.header.ty, FrameType::Response);
            assert_eq!(body(&management)["grants"].as_array().unwrap().len(), 2);
        }
        let (management, _) = request_permission_forms(
            &mut rig,
            management_channel,
            role_channel,
            "permissions.revoke",
            json!({"id":"absent"}),
        )
        .await;
        assert_eq!(body(&management), not_found_sample["reply"]);
    }

    // The provider contract makes the mint time mandatory because a reader drops rows without it.
    // Keep the provider sample beside this test so that requirement is checked without the ignored
    // contract-reference folder that supplied the sample.
    let provider_list: Value =
        serde_json::from_str(include_str!("fixtures/permissions-v1/provider-list.json")).unwrap();
    let sample_row = &provider_list["reply"]["grants"][0];
    let listing = body(
        &request_permission_forms(&mut rig, 1, 2, "permissions.list", json!({}))
            .await
            .0,
    );
    for row in listing["grants"].as_array().unwrap() {
        for member in [
            "id",
            "agent_id",
            "holder",
            "module",
            "subject_label",
            "scope",
            "scope_label",
            "granted_at_ms",
            "card_ref",
        ] {
            assert!(sample_row.get(member).is_some(), "sample lacks {member}");
            assert!(row.get(member).is_some(), "broca row lacks {member}: {row}");
        }
        assert_eq!(row["granted_at_ms"], json!(at));
    }

    for (method, params) in [
        ("permissions.list", json!({"agent_id":7})),
        ("permissions.revoke", json!({})),
    ] {
        let (management, _) = request_permission_forms(&mut rig, 1, 2, method, params).await;
        assert_eq!(management.header.ty, FrameType::Error);
        assert_eq!(body(&management)["code"], "invalid_params");
    }
    for (management_channel, role_channel) in [(5, 6), (7, 8)] {
        for (method, params) in [
            ("permissions.list", json!({})),
            ("permissions.revoke", json!({"id":"absent"})),
        ] {
            let (management, _) = request_permission_forms(
                &mut rig,
                management_channel,
                role_channel,
                method,
                params,
            )
            .await;
            assert_eq!(management.header.ty, FrameType::Error);
            assert_eq!(body(&management)["code"], "permissions_operator_required");
        }
    }

    // A CANCEL must not cut off a grant mutation. Use one grant per envelope so both forms can
    // prove the same successful answer, then prove each repeated revoke reports not_found.
    rig.write_body(
        1,
        50,
        management_body("permissions.revoke", json!({"id":management_grant.id})),
    )
    .await;
    rig.cancel(1, 50).await;
    let management = rig.reply().await;
    rig.write_body(
        2,
        51,
        role_body("permissions.revoke", json!({"id":role_grant.id})),
    )
    .await;
    rig.cancel(2, 51).await;
    let role = rig.reply().await;
    assert_eq!(management.header.ty, FrameType::Response);
    assert_eq!(management.header.ty, role.header.ty);
    assert_eq!(management.body, role.body);
    assert_eq!(body(&management), revoked_sample["reply"]);

    let management_repeat = rig
        .request_body(
            1,
            management_body("permissions.revoke", json!({"id":management_grant.id})),
        )
        .await;
    let role_repeat = rig
        .request_body(
            2,
            role_body("permissions.revoke", json!({"id":role_grant.id})),
        )
        .await;
    assert_eq!(management_repeat.body, role_repeat.body);
    assert_eq!(body(&management_repeat), not_found_sample["reply"]);
    assert_eq!(store.generation("agent", "typesafe").unwrap(), 2);
    assert_eq!(rig.opens.0.load(Ordering::SeqCst), opens_after_binds);
    assert_eq!(
        rig.history.reads.load(Ordering::SeqCst),
        reads_after_binds,
        "permission requests touched session history"
    );
    rig.finish().await;
}

#[tokio::test]
async fn management_permissions_without_tools_match_the_role_form() {
    let mut rig = Rig::start(true).await;
    bind_permission_pair(&mut rig, 1, 2, Principal::Direct, false).await;
    for (method, params) in [
        ("permissions.list", json!({})),
        ("permissions.revoke", json!({"id":"absent"})),
    ] {
        let (management, _) = request_permission_forms(&mut rig, 1, 2, method, params).await;
        assert_eq!(management.header.ty, FrameType::Error);
        assert_eq!(body(&management)["code"], "unknown_method");
    }
    rig.finish().await;
}

#[tokio::test]
async fn every_manifest_management_operation_answers_or_names_its_role() {
    // These operations belong to a separate role envelope. The table is deliberately exhaustive:
    // an entry fails if management starts answering it, and any other unknown_method fails too.
    let role_only = BTreeMap::from([
        ("classify.run", "classifier"),
        ("extract.run", "extractor"),
        ("harness_move.list_page", "compaction-runner"),
        ("late_results", "tool-provider"),
        ("late_results.ack", "tool-provider"),
        ("tool.catalog", "tool-provider"),
    ]);
    let manifest = broca_module_serve::manifest::manifest("broca");
    let operations = manifest
        .provides
        .iter()
        .find_map(|role| match role {
            subc_protocol::manifest::ProviderRole::ManagementSurface { operations, .. } => {
                Some(operations)
            }
            _ => None,
        })
        .unwrap();
    for name in role_only.keys() {
        assert!(
            operations.iter().any(|operation| operation.name == *name),
            "stale role-only table entry: {name}"
        );
    }
    let mut rig = Rig::start_with_tools().await;
    bind_permission_pair(&mut rig, 1, 2, Principal::Direct, false).await;
    for operation in operations {
        let reply = rig.request(1, &operation.name).await;
        let unknown =
            reply.header.ty == FrameType::Error && body(&reply)["code"] == json!("unknown_method");
        if let Some(role) = role_only.get(operation.name.as_str()) {
            assert!(
                unknown,
                "{} now answers on management; remove its {role} table entry: {}",
                operation.name,
                body(&reply)
            );
        } else {
            assert!(
                !unknown,
                "manifest operation {} is unanswered on management: {}",
                operation.name,
                body(&reply)
            );
        }
    }
    rig.finish().await;
}

/// Every word in the program's own source that could be an operation's name: each string of lower
/// case letters, underscores and dots, and each contract constant (`ops::RUN_STATUS`) as the name
/// it stands for.
fn possible_operations() -> std::collections::BTreeSet<String> {
    fn files(folder: &std::path::Path, found: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                files(&path, found);
            } else if path.extension().is_some_and(|kind| kind == "rs") {
                found.push(path);
            }
        }
    }
    let name = |c: char| c.is_ascii_lowercase() || c == '_' || c == '.';
    let constant = |c: char| c.is_ascii_uppercase() || c == '_';
    let mut names = std::collections::BTreeSet::new();
    for source in ["broca-module-serve", "broca-module", "broca-wire"] {
        let folder = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join(source)
            .join("src");
        let mut found = Vec::new();
        files(&folder, &mut found);
        for file in found {
            let text = std::fs::read_to_string(file).unwrap();
            names.extend(
                text.split('"')
                    .filter(|word| !word.is_empty() && word.chars().all(name))
                    .map(str::to_owned),
            );
            for after in text.split("ops::").skip(1) {
                let end = after.find(|c| !constant(c)).unwrap_or(after.len());
                names.insert(after[..end].to_ascii_lowercase().replacen('_', ".", 1));
            }
        }
    }
    names
}

/// The other direction of the walk above: an operation the management route answers is in the
/// manifest. Every possible name in the source is asked for, so one that is served and forgotten
/// in the manifest is found without a second list to keep.
#[tokio::test]
async fn every_operation_management_answers_is_in_the_manifest() {
    // broca knows this operation and says that it doesn't serve it, as llm-runner asks for.
    let answered_as_unsupported = "session.promote";
    let manifest = broca_module_serve::manifest::manifest("broca");
    let listed: std::collections::BTreeSet<_> = manifest
        .provides
        .iter()
        .filter_map(|role| match role {
            subc_protocol::manifest::ProviderRole::ManagementSurface {
                operations,
                observability,
                ..
            } => Some((operations, observability)),
            _ => None,
        })
        .flat_map(|(operations, observability)| {
            let operations = operations.iter().map(|operation| operation.name.clone());
            operations.chain(observability.iter().map(|surface| surface.name.clone()))
        })
        .collect();
    let possible = possible_operations();
    for name in [
        "session.fork_prepare",
        "session.send",
        "events_get",
        answered_as_unsupported,
    ] {
        assert!(possible.contains(name), "the source scan misses {name}");
    }
    let mut rig = Rig::start_with_tools().await;
    bind_permission_pair(&mut rig, 1, 2, Principal::Direct, false).await;
    let mut unlisted = Vec::new();
    for name in possible.difference(&listed) {
        let reply = rig.request(1, name).await;
        let refused = reply.header.ty == FrameType::Error;
        if refused && body(&reply)["code"] == json!("unknown_method") {
            continue;
        }
        if name == answered_as_unsupported {
            assert!(refused && body(&reply)["code"] == json!("unsupported"));
            continue;
        }
        unlisted.push(name.clone());
    }
    assert!(
        unlisted.is_empty(),
        "served, but not in the manifest: {unlisted:?}"
    );
    rig.finish().await;
}

#[test]
fn manifest_does_not_advertise_unimplemented_roles_or_operations() {
    use subc_protocol::manifest::ProviderRole;
    let manifest = broca_module_serve::manifest::manifest("broca");
    let capabilities = manifest.capabilities.as_ref().unwrap();
    for capability in [
        "llm-runner/v1",
        "classifier/v1",
        "extractor/v1",
        "tool-provider/v1",
        "permissions/v1",
    ] {
        assert!(
            capabilities
                .provides
                .iter()
                .any(|provided| provided == capability),
            "missing {capability}"
        );
    }
    let operations = manifest
        .provides
        .iter()
        .find_map(|role| match role {
            ProviderRole::ManagementSurface { operations, .. } => Some(operations),
            _ => None,
        })
        .unwrap();
    for name in [
        "extract.run",
        "tool.catalog",
        "late_results",
        "late_results.ack",
        "permissions.list",
        "permissions.revoke",
    ] {
        assert!(
            operations.iter().any(|operation| operation.name == name),
            "missing implemented operation: {name}"
        );
    }
    for name in ["send.status", "session.send_status"] {
        let operation = operations
            .iter()
            .find(|operation| operation.name == name)
            .unwrap_or_else(|| panic!("missing implemented operation: {name}"));
        assert!(matches!(
            operation.kind,
            subc_protocol::manifest::ManagementOperationKind::Query
        ));
    }
    assert!(
        !operations
            .iter()
            .any(|operation| operation.name == "tool.call"),
        "unimplemented operation advertised: tool.call"
    );
}
