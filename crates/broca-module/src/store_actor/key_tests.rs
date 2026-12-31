//! A session kept in the session store while the deployment key hasn't loaded: refused
//! `key_unavailable`, and served once the key loads, without a restart. A run that ends on such a session writes its spend facts to the usage export.

use std::sync::Arc;
use std::time::Duration;

use broca_core::FileLeaseStore;
use broca_protocol::{BindIdentity, RunId};
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::session::Session;
use sha2::Digest;

use super::tests::{executor, request, text_step};
use crate::actor::{SendKey, SendOutcome};
use crate::executor::{RunExecutor, RunKind};
use crate::opener::DefaultOpener;
use crate::registry::{LineageRegistry, OpenError};
use crate::store_billing::StoreBilling;
use crate::store_open::{StoreRuntimeSetup, StoreSlot};

/// The deployment key the held session was created under.
const KEY: [u8; 32] = [0x5a; 32];

/// Long enough that no actor closes while a test runs.
const OPEN: Duration = Duration::from_secs(600);

/// A module over a scratch state root holding one session in the session store (`held`), whose
/// deployment key hasn't loaded, and naming one no storage holds (`absent`).
struct Module {
    dir: std::path::PathBuf,
    registry: LineageRegistry,
    slot: Arc<StoreSlot>,
    setup: StoreRuntimeSetup,
    held: BindIdentity,
    absent: BindIdentity,
}

impl Drop for Module {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn triple(key: &BindIdentity) -> SessionTriple {
    SessionTriple {
        project_root: key.project_root.display().to_string(),
        harness: key.harness.clone(),
        session: key.session.clone(),
    }
}

async fn module(name: &str, billing: Option<StoreBilling>) -> Module {
    module_with(name, billing, Cipher::XChaCha20Poly1305).await
}

/// [`module`] whose new storage creates sessions in mode `new_sessions`.
async fn module_with(name: &str, billing: Option<StoreBilling>, new_sessions: Cipher) -> Module {
    let dir =
        broca_test_support::scratch_root().join(format!("store-key-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let held = BindIdentity::new(dir.join("project"), "store-actor", "held");
    let absent = BindIdentity::new(dir.join("project"), "store-actor", "absent");
    Session::create(
        LocalBackend::new(dir.join(broca_records::SESSION_STORAGE_DIR)),
        SessionAddr(broca_core::session_addr(&held)),
        triple(&held),
        &DeploymentKey::new(1, &KEY),
        false,
    )
    .await
    .unwrap();
    let executor: Arc<dyn RunExecutor> = Arc::new(executor(vec![text_step("a1", "hello")], None));
    let slot = Arc::new(StoreSlot::awaiting_key(&dir, 1).creating(new_sessions));
    let registry = LineageRegistry::new(Arc::new(
        DefaultOpener::new(
            Arc::new(FileLeaseStore::new(dir.join("leases"))),
            Arc::clone(&executor),
            Arc::clone(&slot),
        )
        .with_idle_ttl(OPEN),
    ));
    let setup = StoreRuntimeSetup {
        outgoing_receipts: None,
        state_root: dir.clone(),
        run_index: None,
        executor,
        idle_ttl: OPEN,
        import_roots: None,
        omp_agent_folders: Default::default(),
        billing,
        run_events: None,
        send_states: None,
        part_folders: Vec::new(),
    };
    Module {
        dir,
        registry,
        slot,
        setup,
        held,
        absent,
    }
}

impl Module {
    async fn load_key(&self) {
        self.slot
            .load(&self.setup, DeploymentKey::new(1, &KEY))
            .await
            .expect("the runtime opens under the key");
    }
}

/// The refusal a session kept in the session store gets while its key hasn't loaded.
fn assert_key_unavailable(error: OpenError) {
    match error {
        OpenError::Classified { reason, class } => {
            assert!(reason.starts_with("key_unavailable:"), "{reason}");
            assert!(reason.contains("deployment key 1"), "{reason}");
            assert_eq!(class, broca_protocol::ErrorClass::Transient);
        }
        other => panic!("expected the transient key_unavailable refusal, got {other:?}"),
    }
}

/// With no key loaded, a session kept in the session store is refused with the transient
/// `key_unavailable` on open and on a read.
#[tokio::test]
async fn a_held_session_is_refused_key_unavailable_while_the_key_loads() {
    let module = module("refused", None).await;
    assert!(!module.slot.key_loaded());
    assert_key_unavailable(
        module
            .registry
            .actor_for(&module.held)
            .await
            .err()
            .expect("the held session is refused"),
    );
    assert_key_unavailable(
        module
            .registry
            .store_holding(&module.held)
            .err()
            .expect("a read of the held session is refused"),
    );
    // A session the storage doesn't hold is unknown, key or no key: nothing creates it.
    assert!(matches!(
        module.registry.actor_for(&module.absent).await,
        Err(OpenError::UnknownSession)
    ));
    assert_eq!(module.slot.take_refused(), vec![module.held.clone()]);
}

/// The key loading after the module started serves the held session in the same module, with
/// no restart, and the refusals made before it are handed back, so the module can open those
/// sessions and run the recovery their refused opens put off.
#[tokio::test]
async fn the_key_loading_later_serves_a_held_session_without_a_restart() {
    let module = module("later", None).await;
    assert!(module.registry.actor_for(&module.held).await.is_err());
    module.load_key().await;
    assert!(module.slot.key_loaded());
    module
        .registry
        .actor_for(&module.held)
        .await
        .expect("the held session is served once the key has loaded");
    assert_eq!(module.slot.take_refused(), vec![module.held.clone()]);
    assert!(module.slot.take_refused().is_empty());
}

/// A key the slot doesn't name is not installed: the held session stays refused.
#[tokio::test]
async fn a_key_with_another_id_is_not_installed() {
    let module = module("other-id", None).await;
    assert!(module
        .slot
        .load(&module.setup, DeploymentKey::new(2, &KEY))
        .await
        .is_err());
    assert!(!module.slot.key_loaded());
    assert_key_unavailable(module.registry.actor_for(&module.held).await.err().unwrap());
}

impl Module {
    /// Creates the session `name` beside the held one, in mode `cipher`, as a module creating
    /// sessions in that mode would have.
    async fn create(&self, name: &str, cipher: Cipher) -> BindIdentity {
        let session = BindIdentity::new(self.dir.join("project"), "store-actor", name);
        let deployment = DeploymentKey::new(1, &KEY).creating(cipher);
        Session::create(
            LocalBackend::new(self.dir.join(broca_records::SESSION_STORAGE_DIR)),
            SessionAddr(broca_core::session_addr(&session)),
            triple(&session),
            &deployment,
            false,
        )
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
        session
    }

    /// The mode the stored head of `session` names.
    fn stored_mode(&self, session: &BindIdentity) -> Cipher {
        let (stored, _) = LocalBackend::new(self.dir.join(broca_records::SESSION_STORAGE_DIR))
            .read_stored_head(&SessionAddr(broca_core::session_addr(session)))
            .unwrap()
            .unwrap();
        broca_session_store::head::stored_cipher(&stored).unwrap()
    }

    /// Rewrites the head of `session` to name mode `cipher` (`None` names none, which reads as
    /// encrypted), keeping the rest of its bytes: the change no writer makes.
    async fn flip_mode(&self, session: &BindIdentity, cipher: Option<Cipher>) {
        use broca_session_store::backend::SessionBackend;
        use broca_session_store::codec::Message;
        let backend = LocalBackend::new(self.dir.join(broca_records::SESSION_STORAGE_DIR));
        let addr = SessionAddr(broca_core::session_addr(session));
        let (stored, version) = backend.read_stored_head(&addr).unwrap().unwrap();
        // The head's body follows its 40-byte tag or check.
        let (prefix, body) = stored.split_at(40);
        let mut head = broca_session_store::head::Head::decode(body).unwrap();
        head.cipher = cipher;
        let mut flipped = prefix.to_vec();
        flipped.extend(head.encode());
        backend
            .write_head(&addr, &flipped, Some(version), version + 1)
            .await
            .unwrap();
    }
}

/// Whether `error` is the open refusing a head as damage: it failed its check in the mode it
/// names.
fn refused_as_damage(error: &OpenError) -> bool {
    matches!(error, OpenError::Open(reason) if reason == "broca could not verify this session's saved data. Retrying won't help.")
}

/// A plain session is served while the deployment key hasn't loaded, by the runtime the module
/// opened at its start without the key, and an encrypted session at the same root is refused
/// `key_unavailable` until the key loads.
#[tokio::test]
async fn a_plain_session_is_served_before_the_key_loads_and_an_encrypted_one_is_refused() {
    let module = module("plain", None).await;
    let plain = module.create("plain", Cipher::None).await;
    module
        .slot
        .open_without_key(&module.setup)
        .await
        .expect("the runtime opens without the key");
    assert!(!module.slot.key_loaded());
    module
        .registry
        .actor_for(&plain)
        .await
        .expect("the plain session is served without the key");
    assert!(module.registry.store_holding(&plain).unwrap().is_some());
    assert_key_unavailable(
        module
            .registry
            .actor_for(&module.held)
            .await
            .err()
            .expect("the encrypted session is refused"),
    );
    assert_eq!(module.slot.take_refused(), vec![module.held.clone()]);
    module.load_key().await;
    module
        .registry
        .actor_for(&module.held)
        .await
        .expect("the encrypted session is served once the key has loaded");
}

/// A head whose mode was flipped is never served. An encrypted head that names plain mode is
/// routed as plain before the key loads, and its open refuses it as damage: its bytes fail the
/// plain check. A plain head that names no mode reads as encrypted: refused `key_unavailable`
/// before the key loads, and as damage after, since it wraps no key.
#[tokio::test]
async fn a_flipped_head_mode_is_refused_as_damage_both_ways() {
    let module = module("flipped", None).await;
    let plain = module.create("was-plain", Cipher::None).await;
    module.flip_mode(&module.held, Some(Cipher::None)).await;
    module.flip_mode(&plain, None).await;
    assert_eq!(module.stored_mode(&module.held), Cipher::None);
    assert_eq!(module.stored_mode(&plain), Cipher::XChaCha20Poly1305);
    module.slot.open_without_key(&module.setup).await.unwrap();

    let error = module.registry.actor_for(&module.held).await.err().unwrap();
    assert!(refused_as_damage(&error), "{error:?}");
    assert_key_unavailable(module.registry.actor_for(&plain).await.err().unwrap());

    module.load_key().await;
    for session in [&module.held, &plain] {
        let error = module.registry.actor_for(session).await.err().unwrap();
        assert!(refused_as_damage(&error), "{}: {error:?}", session.session);
    }
}

/// A head's creating send while the session store can't create its session, because it creates
/// encrypted sessions and the deployment key hasn't loaded, is refused `key_unavailable`,
/// transient, and nothing of it is created.
/// Once the key loads, the same send starts the head in the session store's durable root.
#[tokio::test]
async fn a_head_is_refused_transient_until_the_new_storage_can_create_it() {
    let module = module("head", None).await;
    module.slot.open_without_key(&module.setup).await.unwrap();
    let head = BindIdentity::new(module.dir.join("project"), "store-actor", "new-head");
    let send = || {
        module.registry.route_submission(
            &head,
            crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: Some(crate::registry::HEAD_SESSION_CLASS.into()),
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId("r1".into())),
                request: Box::new(request("first")),
                kind: RunKind::FreshOrResume,
                key: SendKey::Minted,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: None,
            },
        )
    };
    assert_key_unavailable(send().await.expect_err("the head is refused"));
    let address = broca_core::session_addr(&head);
    assert_eq!(
        broca_records::session_storage::session_storage_class(&module.dir, &address).unwrap(),
        None
    );
    assert_eq!(module.registry.slot_state(&head), None);

    module.load_key().await;
    let outcome = send().await.expect("the head opens once the key loads");
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    assert_eq!(
        broca_records::session_storage::session_storage_class(&module.dir, &address).unwrap(),
        Some(broca_records::session_storage::StorageClass::Durable)
    );
}

/// A worker or sidekick is held to the same rule as a head: its creating send, sent before the
/// deployment key loads (the first seconds after a start), is refused `key_unavailable`,
/// transient, and leaves nothing behind. Once the key loads, the same send starts the session.
#[tokio::test]
async fn a_creating_send_is_refused_transient_until_the_new_storage_can_create_it() {
    let module = module_with("sidekick-early", None, Cipher::XChaCha20Poly1305).await;
    module.slot.open_without_key(&module.setup).await.unwrap();
    let session = BindIdentity::new(module.dir.join("project"), "store-actor", "early-sidekick");
    let send = || {
        module.registry.route_submission(
            &session,
            crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: Some("sidekick".into()),
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId("r1".into())),
                request: Box::new(request("first")),
                kind: RunKind::FreshOrResume,
                key: SendKey::Minted,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: None,
            },
        )
    };
    assert_key_unavailable(send().await.expect_err("the sidekick is refused"));
    let address = broca_core::session_addr(&session);
    assert_eq!(
        broca_records::session_storage::session_storage_class(&module.dir, &address).unwrap(),
        None
    );

    module.load_key().await;
    let outcome = send().await.expect("the sidekick opens once the key loads");
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    assert!(
        broca_records::session_storage::session_storage_class(&module.dir, &address)
            .unwrap()
            .is_some()
    );
}

/// A plan naming `readers` (the apps it lets read the session), as every worker plan core sends
/// does, takes the same retryable refusal while the key loads. Its check runs before the session
/// opens, and must never refuse the launch for good with `invalid_params`.
#[tokio::test]
async fn a_worker_plan_with_readers_is_refused_transient_until_the_key_loads() {
    let module = module_with("mason-early", None, Cipher::XChaCha20Poly1305).await;
    module.slot.open_without_key(&module.setup).await.unwrap();
    let session = BindIdentity::new(module.dir.join("project"), "store-actor", "early-mason");
    let composition = serde_json::json!({
        "providers": [{"provider": "fixture", "tools": []}],
        "step_transform_items": [],
    });
    let plan = serde_json::json!({
        "tool_items": [],
        "system_text_items": [{"provider": "fixture", "params": {"text": "you work"}}],
        "step_transform_items": [],
        "composition_digest":
            cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),
        "composition": composition,
        "readers": ["occipital"],
    });
    let manifest = Arc::new(broca_records::record::PlanManifest {
        route_providers: Vec::new(),
        rich_ui: None,
        plan: broca_records::record::OpaqueJson::from_json_text(plan.to_string()).unwrap(),
        plan_identity: "plan-1".into(),
        composition_digest: plan["composition_digest"].as_str().unwrap().into(),
        fetches: vec![],
        tools: Arc::new(vec![]),
        system_digest: "you work".into(),
        system_text: "you work".into(),
        join_version: 1,
        role_versions: Default::default(),
        declarations: vec![],
    });
    let send = || {
        let mut request = request("first");
        request.principal = Some(broca_protocol::BindPrincipal::Reserved {
            module_id: "prefrontal-core".into(),
        });
        request.tools = None;
        request.policy_allowed = Default::default();
        module.registry.route_submission(
            &session,
            crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: Some("mason".into()),
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId("r1".into())),
                request: Box::new(request),
                kind: RunKind::FreshOrResume,
                key: SendKey::Minted,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: Some(Box::new(crate::actor::SendPlan {
                    identity: "plan-1".into(),
                    manifest: Some(manifest.clone()),
                    model_check: None,
                })),
                order: None,
            },
        )
    };
    // The send's front check, which runs before its admission, refuses it the same way.
    let front = || {
        crate::serve::ServeHandler::plan_readers_supported(
            &module.registry,
            &session,
            Some("mason"),
        )
    };
    match front() {
        Err(crate::serve::ServeError::Open(
            reason,
            Some(broca_protocol::ErrorClass::Transient),
        )) => {
            assert!(reason.starts_with("key_unavailable:"), "{reason}")
        }
        other => panic!("expected the transient key_unavailable refusal, got {other:?}"),
    }
    assert_key_unavailable(send().await.expect_err("the mason is refused"));
    let address = broca_core::session_addr(&session);
    assert_eq!(
        broca_records::session_storage::session_storage_class(&module.dir, &address).unwrap(),
        None
    );

    module.load_key().await;
    assert!(
        matches!(front(), Ok(true)),
        "readers are supported once the key loads"
    );
    let outcome = send().await.expect("the mason opens once the key loads");
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    assert!(
        broca_records::session_storage::session_storage_class(&module.dir, &address)
            .unwrap()
            .is_some()
    );
}

/// With new sessions plain, a send that creates a session creates it plain, before the key has
/// loaded, and the encrypted session created before keeps its mode once served.
#[tokio::test]
async fn a_module_creating_plain_sessions_creates_the_next_one_plain() {
    let module = module_with("creates-plain", None, Cipher::None).await;
    module.slot.open_without_key(&module.setup).await.unwrap();
    let fresh = BindIdentity::new(module.dir.join("project"), "store-actor", "fresh");
    let outcome = module
        .registry
        .route_submission(
            &fresh,
            crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId("r1".into())),
                request: Box::new(request("hi")),
                kind: RunKind::FreshOrResume,
                key: SendKey::Minted,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: None,
            },
        )
        .await
        .expect("a plain session is created without the key");
    assert!(matches!(outcome, SendOutcome::Active { .. }));
    assert!(!module.slot.key_loaded());
    assert_eq!(module.stored_mode(&fresh), Cipher::None);
    module.load_key().await;
    module.registry.actor_for(&module.held).await.unwrap();
    assert_eq!(module.stored_mode(&module.held), Cipher::XChaCha20Poly1305);
}

/// The fact id today's runs are exported under: SHA-256 over the source instance, the bind
/// triple and the run, each length-prefixed, then the segment ordinal.
fn todays_fact_id(source: &str, session: &BindIdentity, run_id: &str, ordinal: u64) -> String {
    let mut input = Vec::new();
    for value in [
        source.to_string(),
        session.project_root.to_string_lossy().into_owned(),
        session.harness.clone(),
        session.session.clone(),
        run_id.to_string(),
    ] {
        input.extend_from_slice(&(value.len() as u64).to_le_bytes());
        input.extend_from_slice(value.as_bytes());
    }
    input.extend_from_slice(&ordinal.to_le_bytes());
    sha2::Sha256::digest(input)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// A run that ends on a held session, served once the key has loaded, writes exactly one spend
/// fact to the usage export it was wired with, under today's fact id rule.
#[tokio::test]
async fn a_run_ending_on_a_held_session_writes_one_spend_fact_under_todays_fact_id() {
    let export = Arc::new(broca_store::SqliteStore::open_in_memory().unwrap());
    let billing = StoreBilling {
        index: Arc::clone(&export) as Arc<dyn broca_core::ExportIndex>,
    };
    let module = module("billing", Some(billing)).await;
    module.load_key().await;
    let outcome = module
        .registry
        .route_submission(
            &module.held,
            crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId("r1".into())),
                request: Box::new(request("hi")),
                kind: RunKind::FreshOrResume,
                key: SendKey::Minted,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: None,
            },
        )
        .await
        .expect("the held session takes the send");
    assert!(matches!(outcome, SendOutcome::Active { .. }));
    let facts = broca_test_support::wait_until("the run's spend fact", || {
        let export = Arc::clone(&export);
        async move {
            let facts = export.read_export_page(None, 100).unwrap().facts;
            if facts.is_empty() {
                Err("no fact yet".to_string())
            } else {
                Ok(facts)
            }
        }
    })
    .await;
    assert_eq!(facts.len(), 1, "one fact for the one run");
    let fact = facts[0].segment.as_session().expect("a session's fact");
    assert_eq!(fact.run_id.0, "r1");
    assert_eq!(fact.session, module.held);
    assert_eq!(
        fact.fact_id,
        todays_fact_id(
            export.source_instance_id(),
            &module.held,
            "r1",
            fact.segment_ordinal
        )
    );
    // The actor settles the run billed once the insert committed; reopening it bills nothing
    // more, so the run still has one fact.
    let runtime = module.slot.runtime().unwrap();
    broca_test_support::wait_until("the run settled billed", || {
        let runtime = Arc::clone(&runtime);
        let held = module.held.clone();
        async move {
            let view = runtime
                .current_view(&held)
                .await
                .map_err(|error| format!("{error}"))?
                .ok_or("no view")?;
            if view.operations.billing_owed.is_empty() {
                Ok(())
            } else {
                Err("billing still owed".to_string())
            }
        }
    })
    .await;
    assert_eq!(export.read_export_page(None, 100).unwrap().facts.len(), 1);
}

/// How long the session store's check of a session costs on a state root that keeps no session
/// there, the case of every open on today's storage: one `symlink_metadata` of a head that
/// doesn't exist. A measurement, so it runs only when asked: `--ignored --nocapture`.
#[test]
#[ignore = "a measurement; run with --ignored --nocapture"]
fn holds_cost_on_a_root_without_the_new_storage() {
    let dir = broca_test_support::scratch_root()
        .join(format!("store-key-holds-cost-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let slot = StoreSlot::awaiting_key(&dir, 1);
    let sessions: Vec<_> = (0..1_000)
        .map(|n| BindIdentity::new(dir.join("project"), "runner", format!("s{n}")))
        .collect();
    const ROUNDS: usize = 100;
    let started = std::time::Instant::now();
    for _ in 0..ROUNDS {
        for session in &sessions {
            assert!(slot.holding(session).unwrap().is_none());
        }
    }
    let per_check = started.elapsed() / (ROUNDS * sessions.len()) as u32;
    println!(
        "StoreSlot::holding on a root without the new storage: {per_check:?} per check \
         over {} checks",
        ROUNDS * sessions.len()
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

const OTHER_ID: u16 = 9;

fn other_deployment() -> DeploymentKey {
    DeploymentKey::new(OTHER_ID, &[0x49; 32])
}

async fn held_by_other_key(module: &Module) -> BindIdentity {
    let key = BindIdentity::new(module.dir.join("project"), "store-actor", "paired");
    Session::create(
        LocalBackend::new(module.dir.join(broca_records::SESSION_STORAGE_DIR)),
        SessionAddr(broca_core::session_addr(&key)),
        triple(&key),
        &other_deployment(),
        false,
    )
    .await
    .unwrap();
    key
}

#[tokio::test]
async fn sessions_setup_parts_and_expiry_markers_open_under_both_deployment_keys() {
    use broca_records::session_storage::StorageClass;
    use broca_session_loop::parts::Parts as _;
    use broca_session_store::{expired, keys::random_id, record::PartKind, setup::SetupStore};

    let module = module("mixed-keys", None).await;
    let paired = held_by_other_key(&module).await;
    let root = StorageClass::Ordinary.store_root(&module.dir);
    let backend = LocalBackend::new(&root);
    let configured = DeploymentKey::new(1, &KEY);
    let other = other_deployment();
    let mut parts = Vec::new();
    for (key, bytes) in [(&configured, b"[1]"), (&other, b"[9]")] {
        let (part, _) = SetupStore::new(&backend, &key.setup_key())
            .put(PartKind::Tools, bytes)
            .await
            .unwrap();
        parts.push((
            part,
            serde_json::from_slice::<serde_json::Value>(bytes).unwrap(),
        ));
    }
    let expiry_root = StorageClass::Ephemeral.store_root(&module.dir);
    for (key, session) in [(&configured, &module.held), (&other, &paired)] {
        expired::write(
            &expiry_root,
            &SessionAddr(broca_core::session_addr(session)),
            &random_id(),
            expired::Marker {
                format: 1,
                triple: triple(session),
                expired_at_ms: 100,
                seq: 0,
                next_tag: 1,
                next_notice_seq: 1,
                runs: vec![],
                history_version: None,
                policy_deleted: None,
                deleted_at_ms: None,
            },
            Cipher::XChaCha20Poly1305,
            key,
        )
        .unwrap();
    }
    module.load_key().await;
    load_discovered(&module).await;
    let runtime = module.slot.runtime().unwrap();
    for (part, value) in parts {
        assert_eq!(
            runtime
                .parts_for(StorageClass::Ordinary, Cipher::XChaCha20Poly1305)
                .get(&part)
                .unwrap(),
            value
        );
    }
    for session in [&module.held, &paired] {
        let marks = runtime
            .expiry_markers(session)
            .expect("both expiry markers open");
        assert_eq!(marks[0].triple, triple(session));
        // These fixtures use a different expiry root from the live head.
        module
            .registry
            .actor_for(session)
            .await
            .expect("both sessions open");
    }
}

#[tokio::test]
async fn new_sessions_and_setup_parts_use_the_configured_deployment_key() {
    use broca_records::session_storage::StorageClass;
    use broca_session_store::{backend::SessionBackend as _, setup::SetupStore};

    let module = module("configured-write-key", None).await;
    let paired = held_by_other_key(&module).await;
    module.slot.open_without_key(&module.setup).await.unwrap();
    load_discovered(&module).await;
    let runtime = module.slot.runtime().unwrap();
    assert!(
        module.registry.actor_for(&paired).await.is_ok(),
        "loading an old key permits opening its sessions"
    );
    assert!(
        !runtime.can_create(),
        "an old key must not enable new encrypted sessions"
    );
    module.load_key().await;
    let new = &module.absent;
    let outcome = module
        .registry
        .route_submission(
            new,
            crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: Some(crate::registry::HEAD_SESSION_CLASS.into()),
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId("new".into())),
                request: Box::new(request("a new setup")),
                kind: RunKind::FreshOrResume,
                key: SendKey::Minted,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: None,
            },
        )
        .await
        .unwrap();
    assert!(matches!(outcome, SendOutcome::Active { .. }));
    let backend = LocalBackend::new(StorageClass::Durable.store_root(&module.dir));
    let addr = SessionAddr(broca_core::session_addr(new));
    let configured = DeploymentKey::new(1, &KEY);
    let configured_setup = configured.setup_key();
    broca_test_support::wait_until("the new run to persist setup parts", || async {
        match backend.list_setup().await {
            Ok(parts) if !parts.is_empty() => Ok(()),
            _ => Err("no durable setup parts yet".to_owned()),
        }
    })
    .await;
    let (head, _) = backend.read_stored_head(&addr).unwrap().unwrap();
    broca_session_store::head::open(&head, &configured)
        .expect("new sessions use the configured key");
    assert!(
        !SetupStore::new(&backend, &configured_setup)
            .load_all()
            .await
            .unwrap()
            .is_empty(),
        "new parts are sealed and named with the configured key"
    );
}

#[tokio::test]
async fn restore_opens_a_retained_head_wrapped_by_the_other_deployment_key() {
    use broca_records::session_storage::StorageClass;
    use broca_session_store::{backend::SessionBackend as _, head, keys, session::restore::*};

    let module = module("other-key-retained-head", None).await;
    let paired = held_by_other_key(&module).await;
    let backend = LocalBackend::new(StorageClass::Ordinary.store_root(&module.dir));
    let addr = SessionAddr(broca_core::session_addr(&paired));
    let configured = DeploymentKey::new(1, &KEY);
    let (old, old_version) = backend.read_stored_head(&addr).unwrap().unwrap();
    let (mut current, data) = head::open(&old, &other_deployment()).unwrap();
    current.keys[0].deployment = 1;
    current.keys[0].wrapped.0 = keys::wrap(&configured, &current.session_id, &data).unwrap();
    // Synthesize an incomplete backup: the current head names a log that was not copied.
    current.open_log.as_mut().unwrap().change = keys::random_id();
    let current_version = old_version + 1;
    backend
        .write_head(
            &addr,
            &head::seal(&current, &data),
            Some(old_version),
            current_version,
        )
        .await
        .unwrap();

    module.load_key().await;
    load_discovered(&module).await;
    let runtime = module.slot.runtime().unwrap();
    assert_eq!(
        restore(&backend, &addr, runtime.deployment(), 42)
            .await
            .unwrap(),
        Restored::Repaired {
            from: current_version,
            to: old_version,
            written: Some(current_version + 1),
            cut: None
        },
    );
    let (restored, _) = backend.read_stored_head(&addr).unwrap().unwrap();
    head::open(&restored, &other_deployment()).expect("restore must not rewrap the retained head");
}

/// Puts a message into the queue of the held session whose tool list only the other deployment
/// key opens: a part that was stored under that key before is not stored again.
async fn queue_with_setup_under_the_other_key(module: &Module) {
    use broca_session_loop::{parts::MemoryParts, queue};
    use broca_session_store::record::{PartKind, Record};
    use broca_session_store::setup::SetupStore;

    let root = module.dir.join(broca_records::SESSION_STORAGE_DIR);
    let mut stored = MemoryParts::default();
    let send = queue::queued_send(
        "sub-waiting",
        None,
        &request("hi"),
        &Default::default(),
        Default::default(),
        None,
        &mut stored,
    )
    .unwrap();
    assert_eq!(send.setup.len(), 1, "the message carries its tool list");
    let (backend, key) = (LocalBackend::new(&root), other_deployment().setup_key());
    for bytes in stored.parts.values() {
        SetupStore::new(&backend, &key)
            .put(PartKind::Tools, bytes)
            .await
            .unwrap();
    }
    let mut session = Session::load(
        LocalBackend::new(&root),
        SessionAddr(broca_core::session_addr(&module.held)),
        &triple(&module.held),
        &DeploymentKey::new(1, &KEY),
    )
    .await
    .unwrap();
    session
        .append(&[Record::QueuedSend(send)], true)
        .await
        .unwrap();
    session.close().await.unwrap();
}

/// How many messages wait in the held session's queue, and which runs and which ends of messages
/// its log records.
async fn waiting_started_ended(module: &Module) -> (usize, Vec<String>, Vec<String>) {
    use broca_session_store::record::Record;
    let runtime = module.slot.runtime().unwrap();
    let view = runtime.current_view(&module.held).await.unwrap().unwrap();
    let (mut started, mut ended) = (Vec::new(), Vec::new());
    for (_, record) in view.open_log_records().await.unwrap() {
        match record {
            Record::RunStart(start) => started.push(start.run_id),
            Record::Retraction(end) => ended.push(end.submission_id),
            _ => {}
        }
    }
    (view.operations.queue.len(), started, ended)
}

/// After a restart the key of the chat has loaded and another granted one not yet, and the message
/// that waits in the chat needs a part under that one. The message stays in the queue, and its run
/// starts once the key arrives, without anybody opening the chat.
#[tokio::test]
async fn a_queued_send_waits_for_the_key_of_its_setup() {
    let module = module("queued-setup-key", None).await;
    queue_with_setup_under_the_other_key(&module).await;
    module.load_key().await;
    let runtime = module.slot.runtime().unwrap();
    runtime.deployment().set_granted([1, OTHER_ID].into());
    let sweep = module.registry.recover_store_crash_orphans().await.unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    assert_eq!(
        waiting_started_ended(&module).await,
        (1, vec![], vec![]),
        "the message waits for the key"
    );
    load_discovered(&module).await;
    broca_test_support::wait_until("the message's run starts", || async {
        match waiting_started_ended(&module).await {
            (0, started, ended) if started == ["waiting"] && ended.is_empty() => Ok(()),
            other => Err(format!("{other:?}")),
        }
    })
    .await;
}

/// With every granted key loaded, a part that none of them opens is gone, and the message that
/// needs it ends.
#[tokio::test]
async fn a_queued_send_ends_when_no_key_opens_its_setup() {
    let module = module("queued-setup-gone", None).await;
    queue_with_setup_under_the_other_key(&module).await;
    module.load_key().await;
    let sweep = module.registry.recover_store_crash_orphans().await.unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    assert_eq!(
        waiting_started_ended(&module).await,
        (0, vec![], vec!["sub-waiting".to_owned()])
    );
}

async fn load_discovered(module: &Module) {
    module
        .slot
        .load_read_key(&module.setup, other_deployment())
        .await
        .unwrap();
}

#[tokio::test]
async fn an_encrypted_setup_miss_is_only_retryable_while_a_granted_key_is_pending() {
    use broca_records::session_storage::StorageClass;
    use broca_session_loop::parts::Parts as _;
    use broca_session_store::{
        record::{PartKind, PartRef},
        setup::digest,
    };

    let module = module("pending-setup-key", None).await;
    module.load_key().await;
    let runtime = module.slot.runtime().unwrap();
    let mut parts = runtime
        .parts_for(StorageClass::Ordinary, Cipher::XChaCha20Poly1305)
        .clone();
    let missing = PartRef {
        kind: PartKind::Tools,
        digest: digest(b"missing"),
    };
    assert_eq!(parts.get(&missing).unwrap_err(), "setup part missing");
    runtime.deployment().set_granted([1, OTHER_ID].into());
    assert_eq!(
        parts.get(&missing).unwrap_err(),
        crate::store_open::SETUP_KEY_UNAVAILABLE
    );
    parts
        .put(PartKind::Tools, &serde_json::json!(["new value"]))
        .expect("a pending old key does not block new parts");
    load_discovered(&module).await;
    assert_eq!(parts.get(&missing).unwrap_err(), "setup part missing");
}
