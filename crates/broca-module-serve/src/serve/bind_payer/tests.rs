use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use broca_core::{session_addr, FileLeaseStore};
use broca_module::executor::RunExecutor;
#[cfg(feature = "test-clock")]
use broca_module::registry::OwnerPayerTargetSlot;
use broca_module::registry::{
    ActorHandle, CutLockMode, LineageKey, LineageOpener, OpenError, RegistryHandle,
};
use broca_module::store_open::{triple, StoreRuntime, StoreSlot};
use broca_module::DefaultOpener;
use broca_protocol::{ModelHandle, RunFinishReason, SessionScope};
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::{BillingBinding, Record, RunEnd, RunStart};
use broca_session_store::session::Session;
use broca_store::session_address::{ScopeReservation, SessionAddressError};
use broca_store::SessionAddressResolver;
use broca_test_support::EVENT_HANG_GUARD;
use serde_json::json;
use subc_protocol::scope::{ParentState, ScopeKind, ScopeParent};
use subc_protocol::{Frame, FrameType, Principal};

use super::super::{
    control_flags, finish_bind, handle_control_request, EgressReceiver, EgressSender,
    ModuleControlRequest, Routes, SubcBindIdentity, VaultGauge,
};
use super::*;

mod closed_admission;
mod ended_link;
#[cfg(feature = "test-clock")]
mod frames;
mod handoff;
#[cfg(feature = "test-clock")]
mod mailbox;
mod payers;
mod publication;
mod reopened;
mod timing;

const DECLARED: Declarations = Declarations {
    billed_to_parent: true,
    on_behalf_of: true,
    workdir: true,
};
const LONG_WINDOW: Duration = Duration::from_secs(30);
const ACTOR_IDLE: Duration = Duration::from_secs(600);
const TRANSIENT_MESSAGE: &str = "transient admission failure: session payer could not be confirmed";

async fn guarded<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(EVENT_HANG_GUARD, future)
        .await
        .expect("bind test event did not arrive")
}

fn principal(module: &str) -> Principal {
    Principal::Reserved {
        module_id: module.into(),
    }
}

fn owner() -> Principal {
    principal("prefrontal-core")
}

fn stamp(project: &str) -> ScopeStamp {
    let mut stamp =
        ScopeStamp::new(owner(), "fixture-scope", 5, ScopeKind::Head).with_owner_authorized(true);
    stamp.billed_to_parent = true;
    stamp.project_id = Some(project.into());
    stamp.attributes.on_behalf_of_agent = Some("fixture-agent".into());
    stamp.parent = Some(ScopeParent::new(
        principal("fixture-parent"),
        "fixture-parent-scope",
        1,
    ));
    stamp.parent_state = Some(ParentState::Linked);
    stamp
}

/// The stamp of a scope that pays for itself.
fn ordinary(project: &str) -> ScopeStamp {
    let mut stamp = stamp(project);
    stamp.billed_to_parent = false;
    stamp
}

fn different_owner(mut stamp: ScopeStamp) -> ScopeStamp {
    stamp.owner = principal("fixture-different-caller");
    stamp.scope_ref = "fixture-different-scope".into();
    stamp.scope_epoch = 1;
    stamp
}

fn incumbent(linked: bool) -> BillingBinding {
    BillingBinding::initial(
        linked,
        Some("fixture-agent".into()),
        Some("incumbent".into()),
        0,
    )
    .unwrap()
}

fn stored_scope() -> SessionScope {
    super::super::to_bind_scope(&stamp("incumbent"), Some(&owner())).scope
}

fn episode(scope: Option<&SessionScope>) -> [Record; 2] {
    let principal = scope.map(|scope| json!(scope.owner));
    [
        Record::RunStart(Box::new(RunStart {
            run_id: "fixture-run".into(),
            model: ModelHandle::new("fixture", "model"),
            setup: vec![],
            renderer_version: 1,
            submission_id: None,
            send_id: None,
            request_identity_digest: None,
            ts_ms: Some(1),
            written_at_ms: None,
            session_class: None,
            retention_secs: None,
            title: None,
            context_limit: None,
            service_tier: None,
            route_decision_id: None,
            compaction_plan_version: None,
            auth_selection: None,
            run_choices: None,
            origin: None,
            principal,
            scope: scope.map(|scope| json!(scope)),
            hooks: None,
            keep_warm: None,
            on_restart: None,
            seeded: None,
            refusal_schedule: None,
            imported_ids: None,
            message_marks: None,
            named_speaker: None,
            kept_notice: None,
            render_identity: None,
            model_follow: None,
            refuse_spend_limit: None,
        })),
        Record::RunEnd(RunEnd {
            run_id: "fixture-run".into(),
            reason: RunFinishReason::Completed,
            usage: None,
            ts_ms: Some(2),
            retries_used: 0,
            interrupt_reason: None,
            error: None,
        }),
    ]
}

#[derive(Default)]
struct NoRuns {
    close: Option<Arc<TestPause>>,
}

#[async_trait::async_trait]
impl RunExecutor for NoRuns {
    async fn on_session_close(&self, _: &LineageKey) {
        if let Some(close) = &self.close {
            close.wait().await;
        }
    }
}

struct Opener {
    real: DefaultOpener<FileLeaseStore>,
    opening: Option<Arc<TestPause>>,
    #[cfg(feature = "test-clock")]
    opens: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait::async_trait]
impl LineageOpener for Opener {
    fn store_slot(&self) -> &Arc<StoreSlot> {
        self.real.store_slot()
    }

    fn try_recovery_lease(&self, key: &LineageKey) -> Option<Box<dyn broca_core::LeaseHandle>> {
        self.real.try_recovery_lease(key)
    }

    #[cfg(feature = "test-clock")]
    async fn check_creating_plan_selection(
        &self,
        plan: &serde_json::Value,
    ) -> broca_module::executor::CreatingPlanSelection {
        self.real.check_creating_plan_selection(plan).await
    }

    async fn open(
        &self,
        key: &LineageKey,
        gen: u64,
        registry: RegistryHandle,
    ) -> Result<ActorHandle, OpenError> {
        #[cfg(feature = "test-clock")]
        self.opens
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if let Some(opening) = &self.opening {
            opening.wait().await;
        }
        self.real.open(key, gen, registry).await
    }
}

#[derive(Default)]
struct HeldRead {
    reached: tokio::sync::Notify,
    gate: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
}

impl HeldRead {
    fn arm(&self) -> std::sync::mpsc::Sender<()> {
        let (send, receive) = std::sync::mpsc::channel();
        *self.gate.lock().unwrap() = Some(receive);
        send
    }

    fn wait(&self) {
        let gate = self.gate.lock().unwrap().take();
        if let Some(gate) = gate {
            self.reached.notify_one();
            let _ = gate.recv_timeout(EVENT_HANG_GUARD);
        }
    }
}

struct AddressResolver {
    project: PathBuf,
    address: HeldRead,
    reservation: HeldRead,
    refuse_address: std::sync::atomic::AtomicBool,
    refuse_reservation: std::sync::atomic::AtomicBool,
    named_reservation: Mutex<Option<ScopeReservation>>,
}

impl SessionAddressResolver for AddressResolver {
    fn resolve_session_address(
        &self,
        bind: &LineageKey,
        _: Option<&Path>,
        _: Option<&ScopeReservation>,
    ) -> Result<LineageKey, SessionAddressError> {
        let refuse = self
            .refuse_address
            .swap(false, std::sync::atomic::Ordering::Relaxed);
        self.address.wait();
        if refuse {
            return Err(SessionAddressError::Ambiguous);
        }
        Ok(LineageKey::new(&self.project, &bind.harness, &bind.session))
    }

    fn scope_reservation(
        &self,
        _: &LineageKey,
    ) -> Result<Option<ScopeReservation>, SessionAddressError> {
        let refuse = self
            .refuse_reservation
            .swap(false, std::sync::atomic::Ordering::Relaxed);
        self.reservation.wait();
        Ok(refuse
            .then(|| ScopeReservation {
                owner: BindPrincipal::Reserved {
                    module_id: "fixture-reserver".into(),
                },
                scope_ref: "fixture-reservation".into(),
            })
            .or_else(|| self.named_reservation.lock().unwrap().clone()))
    }
}

struct Rig {
    root: PathBuf,
    key: LineageKey,
    registry: LineageRegistry,
    resolver: Arc<AddressResolver>,
    #[cfg(feature = "test-clock")]
    opens: Arc<std::sync::atomic::AtomicUsize>,
}

impl Rig {
    async fn new(name: &str) -> Self {
        Self::with_pauses(name, None, None).await
    }

    async fn with_pauses(
        name: &str,
        opening: Option<Arc<TestPause>>,
        close: Option<Arc<TestPause>>,
    ) -> Self {
        Self::with_executor(name, opening, Arc::new(NoRuns { close })).await
    }

    async fn with_executor(
        name: &str,
        opening: Option<Arc<TestPause>>,
        executor: Arc<dyn RunExecutor>,
    ) -> Self {
        Self::with_deployment(name, opening, executor, Self::deployment()).await
    }

    async fn with_deployment(
        name: &str,
        opening: Option<Arc<TestPause>>,
        executor: Arc<dyn RunExecutor>,
        deployment: DeploymentKey,
    ) -> Self {
        let root = broca_test_support::scratch_root().join(format!("bind-payer-{name}"));
        let project = root.join("project");
        std::fs::create_dir_all(&project).unwrap();
        let runtime = StoreRuntime::open(&root, deployment, executor.clone(), ACTOR_IDLE)
            .await
            .unwrap();
        #[cfg(feature = "test-clock")]
        let opens = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let registry = LineageRegistry::new(Arc::new(Opener {
            real: DefaultOpener::new(
                Arc::new(FileLeaseStore::new(root.join("leases"))),
                executor,
                Arc::new(StoreSlot::loaded(Arc::new(runtime))),
            ),
            opening,
            #[cfg(feature = "test-clock")]
            opens: opens.clone(),
        }));
        let key = LineageKey::new(&project, "runner", name);
        let resolver = Arc::new(AddressResolver {
            project,
            address: HeldRead::default(),
            reservation: HeldRead::default(),
            refuse_address: Default::default(),
            refuse_reservation: Default::default(),
            named_reservation: Default::default(),
        });
        registry.set_session_address_resolver(resolver.clone());
        Self {
            root,
            key,
            registry,
            resolver,
            #[cfg(feature = "test-clock")]
            opens,
        }
    }

    fn deployment() -> DeploymentKey {
        DeploymentKey::new(1, &[19; 32])
    }

    fn backend(&self) -> LocalBackend {
        LocalBackend::for_state_root(StorageClass::Ordinary.store_root(&self.root), &self.root)
    }

    async fn position(&self) -> Option<broca_session_store::session::Position> {
        Session::stored_position(
            &self.backend(),
            &SessionAddr(session_addr(&self.key)),
            &Self::deployment(),
        )
        .await
        .unwrap()
    }

    async fn create(&self) -> Session<LocalBackend> {
        self.create_with(&Self::deployment()).await
    }

    async fn create_with(&self, deployment: &DeploymentKey) -> Session<LocalBackend> {
        self.create_key(&self.key, deployment).await
    }

    async fn create_key(
        &self,
        key: &LineageKey,
        deployment: &DeploymentKey,
    ) -> Session<LocalBackend> {
        Session::create(
            self.backend(),
            SessionAddr(session_addr(key)),
            triple(key),
            deployment,
            false,
        )
        .await
        .unwrap()
    }

    async fn seed(
        &self,
        scope: Option<&SessionScope>,
        bindings: &[BillingBinding],
        extra: &[Record],
    ) {
        self.seed_with(&Self::deployment(), scope, bindings, extra)
            .await;
    }

    async fn seed_with(
        &self,
        deployment: &DeploymentKey,
        scope: Option<&SessionScope>,
        bindings: &[BillingBinding],
        extra: &[Record],
    ) {
        let mut stored = self.create_with(deployment).await;
        assert_eq!(stored.head().cipher(), deployment.new_sessions());
        let mut records: Vec<_> = bindings
            .iter()
            .cloned()
            .map(Record::BillingBinding)
            .collect();
        records.extend(episode(scope));
        records.extend_from_slice(extra);
        stored.append(&records, true).await.unwrap();
    }

    async fn open(&self) -> ActorHandle {
        guarded(self.registry.actor_for(&self.key)).await.unwrap()
    }

    async fn retire(&self) {
        self.retire_key(&self.key).await;
    }

    async fn retire_key(&self, key: &LineageKey) {
        let cut = guarded(self.registry.lock_move_sessions_with_mode(
            std::slice::from_ref(key),
            false,
            CutLockMode::Mutate,
        ))
        .await
        .unwrap();
        assert!(
            cut.holds_tenure(key),
            "the actor did not hand off tenure: {:?}",
            cut.busy
        );
        drop(cut);
    }

    async fn records(&self, expected: &[BillingBinding]) {
        self.check_records(expected).await;
    }

    async fn check_records(&self, expected: &[BillingBinding]) -> Session<LocalBackend> {
        if self.registry.slot_state(&self.key).is_some() {
            self.retire().await;
        }
        assert_eq!(self.registry.slot_state(&self.key), None);
        let stored = Session::load(
            self.backend(),
            SessionAddr(session_addr(&self.key)),
            &triple(&self.key),
            &Self::deployment(),
        )
        .await
        .unwrap();
        let mut bindings = vec![];
        stored
            .visit_records(|_, record| {
                if let Record::BillingBinding(binding) = record {
                    bindings.push(binding.clone());
                }
            })
            .await
            .unwrap();
        assert_eq!(bindings, expected);
        stored
    }
}

struct Ingress {
    routes: Routes,
    registry: LineageRegistry,
    writer: EgressSender<Frame>,
    written: EgressReceiver<Frame>,
}

impl Ingress {
    fn new(rig: &Rig) -> Self {
        let (writer, written) = broca_diagnostics::channel(16, Arc::default());
        Self {
            routes: Routes::new(true),
            registry: rig.registry.clone(),
            writer,
            written,
        }
    }

    fn declare(&mut self, timing: TestTiming) {
        install_for_test(
            &mut self.routes,
            DECLARED,
            TestTiming {
                window: timing.window.or(Some(LONG_WINDOW)),
                ..timing
            },
        );
    }

    async fn bind(&mut self, corr: u64, input: Input) {
        handle_control_request(
            input.frame(corr),
            &self.writer,
            &mut self.routes,
            &self.registry,
            &VaultGauge::not_in_use(),
            None,
            None,
        )
        .await
        .unwrap();
    }

    async fn joined(&mut self) -> BindCompletion {
        guarded(self.routes.bind_tasks.join_next())
            .await
            .unwrap()
            .unwrap()
    }

    async fn finish(&mut self, completed: BindCompletion) {
        finish_bind(completed, &self.writer, &mut self.routes, &self.registry)
            .await
            .unwrap();
    }

    async fn check(&mut self, corr: u64, candidate: bool, submissions: usize, reply: Reply) {
        let completed = self.joined().await;
        assert_eq!(completed.header.corr, corr);
        assert_eq!(completed.payer.is_candidate(), candidate);
        assert_eq!(
            completed.payer.submissions, submissions,
            "bind {corr}: {:?}",
            completed.refusal
        );
        self.finish(completed).await;
        self.check_reply(corr, reply).await;
    }

    async fn check_reply(&mut self, corr: u64, reply: Reply) {
        if matches!(reply, Reply::Silent) {
            assert!(
                self.written.try_recv().is_err(),
                "cancelled bind emitted a reply"
            );
            return;
        }
        let frame = guarded(self.written.recv()).await.unwrap();
        assert_eq!(frame.header.corr, corr);
        let body: serde_json::Value = serde_json::from_slice(&frame.body).unwrap();
        match reply {
            Reply::Ack => {
                assert_eq!(frame.header.ty, FrameType::Response, "{body}");
                assert_eq!(
                    body,
                    serde_json::to_value(super::super::ModuleControlResponse::RouteBindAck {})
                        .unwrap()
                );
                assert_eq!(self.routes.by_channel[&7].0, u32::try_from(corr).unwrap());
            }
            Reply::Transient => {
                assert_eq!(frame.header.ty, FrameType::Error, "{body}");
                assert_eq!(
                    body,
                    json!({"code": "transient", "detail": {"class": "transient"}, "message": TRANSIENT_MESSAGE})
                );
                assert!(self
                    .routes
                    .by_channel
                    .get(&7)
                    .is_none_or(|(epoch, _, _)| u64::from(*epoch) != corr));
            }
            Reply::OrdinaryError => {
                assert_eq!(frame.header.ty, FrameType::Error);
                assert_ne!(body["message"], TRANSIENT_MESSAGE);
            }
            Reply::Silent => unreachable!(),
        }
        assert!(
            self.written.try_recv().is_err(),
            "bind emitted duplicate replies"
        );
    }
}

enum Reply {
    Ack,
    Transient,
    OrdinaryError,
    Silent,
}

#[derive(Clone)]
struct Input {
    target: RouteTarget,
    role: Option<(&'static str, &'static str)>,
    session: String,
    principal: Option<Principal>,
    stamp: Option<ScopeStamp>,
    caps: bool,
}

impl Input {
    fn frame(self, corr: u64) -> Frame {
        let request = ModuleControlRequest::RouteBind {
            route_channel: 7,
            epoch: u32::try_from(corr).unwrap(),
            identity: SubcBindIdentity::new("runner", self.session),
            target: self.target,
            principal: self.principal,
            scope: self.stamp,
            role_versions: self
                .role
                .map(|(role, version)| [(role.into(), version.into())].into()),
            consumer_capabilities: self.caps.then(|| {
                [
                    "scope-billed-to-parent/v1",
                    "scope-on-behalf-of/v1",
                    "scope-workdir/v1",
                ]
                .map(str::to_owned)
                .to_vec()
            }),
            admission_facts: None,
            call_mode: None,
        };
        Frame::build(
            FrameType::Request,
            control_flags(),
            0,
            0,
            corr,
            serde_json::to_vec(&request).unwrap(),
        )
        .unwrap()
    }

    fn owner(rig: &Rig, stamp: ScopeStamp) -> Self {
        Self {
            target: RouteTarget::ManagementSurface {
                module_id: "broca".into(),
            },
            role: Some(("llm-runner", "v1")),
            session: rig.key.session.clone(),
            principal: Some(owner()),
            stamp: Some(stamp),
            caps: false,
        }
    }

    fn other(rig: &Rig, stamp: ScopeStamp) -> Self {
        let principal = Some(stamp.owner.clone());
        Self {
            principal,
            ..Self::owner(rig, stamp)
        }
    }
}

#[tokio::test]
async fn receiving_declarations_are_required_for_a_changed_payer_to_lock() {
    let rig = Rig::new("declarations").await;
    let original = incumbent(true);
    rig.seed(Some(&stored_scope()), std::slice::from_ref(&original), &[])
        .await;
    let mut ingress = Ingress::new(&rig);
    for (corr, declarations, caps) in [
        (1, Declarations::default(), false),
        (
            2,
            Declarations {
                workdir: false,
                ..DECLARED
            },
            false,
        ),
        (3, Declarations::default(), true),
        (4, DECLARED, false),
    ] {
        rig.open().await;
        install_for_test(
            &mut ingress.routes,
            declarations,
            TestTiming {
                window: Some(LONG_WINDOW),
                ..TestTiming::default()
            },
        );
        let mut input = Input::owner(&rig, stamp("changed"));
        input.caps = caps;
        ingress.bind(corr, input).await;
        let enabled = corr == 4;
        ingress
            .check(corr, enabled, usize::from(enabled), Reply::Ack)
            .await;
        if enabled {
            rig.records(&[original.clone(), original.locked_copy().unwrap()])
                .await;
        } else {
            rig.records(std::slice::from_ref(&original)).await;
        }
    }
}

#[tokio::test]
async fn explicit_legacy_and_unrelated_role_session_routes_match_including_an_alias() {
    let rig = Rig::new("roles").await;
    let original = incumbent(true);
    rig.seed(Some(&stored_scope()), std::slice::from_ref(&original), &[])
        .await;
    rig.open().await;
    let mut ingress = Ingress::new(&rig);
    ingress.declare(TestTiming::default());
    for (corr, role, opener) in [
        (1, Some(("llm-runner", "v1")), owner()),
        (2, None, principal("prefrontal")),
        (3, Some(("fixture-unrelated-role", "v1")), owner()),
    ] {
        let mut live = stamp("incumbent");
        live.scope_epoch = 6;
        let mut input = Input::owner(&rig, live);
        input.role = role;
        input.principal = Some(opener);
        ingress.bind(corr, input).await;
        ingress.check(corr, true, 1, Reply::Ack).await;
    }
    rig.records(&[original]).await;
}

#[tokio::test]
async fn excluded_openers_roles_targets_and_scopes_keep_the_ordinary_reply() {
    let rig = Rig::new("excluded").await;
    let original = incumbent(true);
    rig.seed(Some(&stored_scope()), std::slice::from_ref(&original), &[])
        .await;
    rig.open().await;
    let mut ingress = Ingress::new(&rig);
    ingress.declare(TestTiming::default());

    for corr in 1..=8 {
        let mut input = Input::owner(&rig, stamp("changed"));
        match corr {
            1 => {
                input.principal = Some(principal("fixture-plan-reader"));
                input.stamp = None;
            }
            2 => input.principal = Some(principal("fixture-sender")),
            3 => input.principal = Some(Principal::Unverified),
            4 => input.stamp = None,
            5 => input.stamp.as_mut().unwrap().attributes.run_id = Some("fixture-run".into()),
            6 => input.stamp.as_mut().unwrap().attributes.flow_id = Some("fixture-flow".into()),
            7 => input.role = Some(("compaction-runner", "v1")),
            8 => input.role = Some(("permissions", "v1")),
            _ => unreachable!(),
        }
        // Compare with exactly the same encoded input under the ordinary registration.
        let mut baseline = Ingress::new(&rig);
        baseline.bind(corr, input.clone()).await;
        if corr == 8 {
            assert!(
                baseline.routes.bind_tasks.is_empty(),
                "permissions is sessionless"
            );
        } else {
            let base_completion = baseline.joined().await;
            baseline.finish(base_completion).await;
        }
        let base = guarded(baseline.written.recv()).await.unwrap();
        ingress.bind(corr, input).await;
        if corr == 8 {
            assert!(
                ingress.routes.bind_tasks.is_empty(),
                "permissions is sessionless"
            );
        } else {
            let completed = ingress.joined().await;
            assert!(!completed.payer.is_candidate());
            assert_eq!(completed.payer.submissions, 0);
            ingress.finish(completed).await;
        }
        let actual = guarded(ingress.written.recv()).await.unwrap();
        assert_eq!(
            (actual.header.ty, actual.header.corr, actual.body),
            (base.header.ty, corr, base.body)
        );
    }

    let mut input = Input::owner(&rig, stamp("changed"));
    input.target = RouteTarget::InternalService {
        module_id: "broca".into(),
        service_id: broca_wire::agent_data::SERVICE_ID.into(),
    };
    ingress.bind(9, input).await;
    assert!(
        ingress.routes.bind_tasks.is_empty(),
        "agent-data is sessionless"
    );
    ingress.check_reply(9, Reply::Ack).await;
    let mut input = Input::owner(&rig, stamp("changed"));
    input.session.clear();
    ingress.bind(10, input).await;
    ingress.check(10, false, 0, Reply::Ack).await;
    rig.records(&[original]).await;
}

#[tokio::test]
async fn an_opening_chat_refuses_only_the_owner_that_spends_on_its_parents_account() {
    let pause = Arc::new(TestPause::default());
    let rig = Rig::with_pauses("opening", Some(pause.clone()), None).await;
    let original = incumbent(true);
    rig.seed(Some(&stored_scope()), std::slice::from_ref(&original), &[])
        .await;
    let registry = rig.registry.clone();
    let key = rig.key.clone();
    let opening = tokio::spawn(async move { registry.actor_for(&key).await });
    guarded(pause.reached.notified()).await;
    assert_eq!(rig.registry.slot_state(&rig.key), Some("opening"));
    let mut ingress = Ingress::new(&rig);
    ingress.declare(TestTiming::default());
    let mut app = stamp("changed");
    app.owner = principal("fixture-app");
    let mut input = Input::owner(&rig, app);
    input.principal = Some(principal("fixture-app"));
    ingress.bind(1, input).await;
    ingress.check(1, true, 0, Reply::Ack).await;
    ingress.bind(2, Input::owner(&rig, stamp("changed"))).await;
    ingress.check(2, true, 0, Reply::Transient).await;
    ingress
        .bind(3, Input::owner(&rig, ordinary("incumbent")))
        .await;
    ingress.check(3, true, 0, Reply::Ack).await;
    pause.release.notify_one();
    guarded(opening).await.unwrap().unwrap();
    rig.records(&[original]).await;
}
