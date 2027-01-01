//! `session.warm` on a session kept in the session store, through the module's registry.
//!
//! The module runs a scripted model whose frozen render config is a first-party Anthropic one
//! with one-hour cache markers, so the session's cache policy allows a warm, read with the
//! provider families' own rules, as the serving layer installs them. Each refusal decided before
//! anything is sent is pinned. A warm the store sends re-sends the session's most recent request,
//! rebuilt from its records, rendered by the real Anthropic transport and checked against the
//! digest its attempt recorded; its record dates the session's cache, which a restarted module
//! reads back.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use broca_core::{FileLeaseStore, OutputEvent};
use broca_protocol::{BindIdentity, CallOptions, NormalizedEvent, RunId, StepId};
use broca_provider::families::{anthropic_frozen_config, AnthropicMessages};
use broca_provider::wire::{
    AuthHandle, CacheClass, CachePolicy, CacheTtl, FrozenRenderConfig, MarkerSyntax,
};
use broca_session_store::keys::Cipher;
use serde_json::json;
use tokio::sync::mpsc;

use super::{request, IDLE};
use crate::actor::{LineageStatus, SendKey, SendOutcome, WarmOutcome};
use crate::cache::{CacheDeclaration, CacheDeclarer};
use crate::executor::{RunExecutor, RunKind, StoreRunEnd, StoreRunJob, WarmError, WarmJob};
use crate::registry::LineageRegistry;

mod marked;
mod restart_shapes;
mod startup_shapes;

cipher_tests!(
    warm_refusals_answer_alike,
    a_warm_resends_the_next_request_and_dates_the_cache,
);

/// A first-party Anthropic config frozen with one-hour markers and adaptive thinking, which a
/// warm may refresh.
pub(super) fn warmable() -> FrozenRenderConfig {
    let mut frozen = anthropic_frozen_config("claude-opus-4-8");
    frozen.cache = Some(CachePolicy {
        version: 1,
        class: CacheClass::Markers {
            syntax: MarkerSyntax::AnthropicCacheControl,
            ttl: CacheTtl::OneHour,
            max_breakpoints: 4,
            lookback_blocks: 20,
            tail: None,
            omit_ttl: false,
        },
    });
    // Manual thinking can't accompany a zero-output request; adaptive thinking can.
    frozen.variant = Some(broca_provider::variant::FrozenVariant {
        name: "high".into(),
        request: broca_provider::variant::VariantRequest::Anthropic {
            thinking: Some(json!({"type": "adaptive", "display": "summarized"})),
            effort: Some("high".into()),
        },
    });
    frozen
}

/// Declares a session's cache with the provider families' own rules, as the serving layer does.
pub(super) struct FamilyDeclarer;

impl CacheDeclarer for FamilyDeclarer {
    fn declare(&self, config: &broca_records::record::RunConfig) -> Option<CacheDeclaration> {
        let frozen: FrozenRenderConfig =
            serde_json::from_value(config.frozen_render_config.clone()).ok()?;
        let declared = broca_provider::cache_warm::cache_declaration(
            &config.model.provider_module_id,
            &frozen,
            &config.tool_choice,
            &config.response_format,
        );
        Some(CacheDeclaration {
            ttl_ms: declared.ttl_ms,
            ttl_options_ms: declared.ttl_options_ms,
            read_refreshes_ttl: declared.read_refreshes_ttl,
            warm: declared.warm,
            basis: declared.basis.map(str::to_owned),
            requested_ttl_ms: declared.requested_ttl_ms,
        })
    }
}

/// The provider a warm goes through: the real Anthropic transport renders the request, and the
/// warm is answered here instead of over the network, keeping the bytes it was asked to send.
pub(super) struct Probe {
    pub(super) live: broca_provider::LiveProvider<AnthropicMessages>,
    pub(super) sent: Arc<Mutex<Vec<Vec<u8>>>>,
}

#[async_trait]
impl broca_core::provider::Provider for Probe {
    async fn step(&self, _step_id: StepId, _opts: &CallOptions) -> mpsc::Receiver<NormalizedEvent> {
        unreachable!("a warm calls no model step")
    }

    fn render_request(&self, opts: &CallOptions) -> Vec<u8> {
        broca_core::provider::Provider::render_request(&self.live, opts)
    }

    fn set_media_request_renderer(
        &self,
        renderer: Arc<broca_core::provider::MediaRequestRenderer>,
    ) {
        broca_core::provider::Provider::set_media_request_renderer(&self.live, renderer);
    }

    async fn warm(&self, base: &[u8]) -> Result<broca_core::WarmSent, broca_core::WarmFailure> {
        self.sent.lock().unwrap().push(base.to_vec());
        Ok(broca_core::WarmSent {
            request_body_bytes: None,
            warm_body_sha256: broca_core::render::request_digest_hex(base),
            sent_at_ms: crate::actor::epoch_ms(),
            usage: broca_protocol::Usage {
                input_tokens: Some(3),
                cached_input_tokens: Some(1_000),
                ..Default::default()
            },
            provider_paid_credits: None,
            served_account_ref: None,
            ratelimit_headers: Vec::new(),
            http_status: 200,
        })
    }
}

/// The new loop, and a warm through [`Probe`].
struct Loops {
    store: crate::store_actor::tests::LoopExecutor,
    sent: Arc<Mutex<Vec<Vec<u8>>>>,
    gate: Option<WarmGate>,
}

/// Notified when a warm is sent, and when its answer may come.
type WarmGate = Arc<(tokio::sync::Notify, tokio::sync::Notify)>;

tokio::task_local! {
    /// Holds the warms of the modules opened in this task.
    static WARM_GATE: WarmGate;
}

#[async_trait]
impl RunExecutor for Loops {
    fn warm_costs(
        &self,
        _: &broca_records::record::RunConfig,
        _: u64,
        _: u64,
    ) -> Result<broca_core::keep_warm::WarmCosts, String> {
        Ok(broca_core::keep_warm::WarmCosts {
            warm: 0.4,
            bust: 1.0,
        })
    }

    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        self.store.execute_on_store(job, out).await
    }

    async fn warm(&self, job: WarmJob) -> crate::executor::WarmResult {
        let frozen: FrozenRenderConfig =
            serde_json::from_value(job.config.frozen_render_config.clone())
                .map_err(|error| WarmError::Unsupported(error.to_string()))?;
        let probe = Probe {
            live: broca_provider::LiveProvider::new(
                AnthropicMessages,
                frozen,
                AuthHandle::Bearer("t".into()),
            ),
            sent: Arc::clone(&self.sent),
        };
        if let Some(gate) = &self.gate {
            gate.0.notify_one();
            gate.1.notified().await;
        }
        crate::executor::send_warm(&probe, job.base)
            .await
            .map(|sent| (sent, None))
    }
}

/// A module over the state root `dir` whose sessions start in the session store when `store`.
/// With `declares`, it reads sessions' cache policies; with `config`, its model freezes that
/// render config.
struct Side {
    dir: std::path::PathBuf,
    registry: LineageRegistry,
    key: BindIdentity,
    sent: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl Drop for Side {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn scratch() -> std::path::PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let dir = broca_test_support::scratch_root().join(format!(
        "store-warm-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// The module over the state root `dir`; its new storage creates sessions in mode `cipher`.
pub(super) async fn registry_at(
    dir: &std::path::Path,
    declares: bool,
    config: Option<&FrozenRenderConfig>,
    steps: Vec<Vec<NormalizedEvent>>,
    sent: &Arc<Mutex<Vec<Vec<u8>>>>,
    cipher: Cipher,
) -> LineageRegistry {
    registry_at_with(dir, declares, config, steps, sent, cipher, |_| {}).await
}

pub(super) async fn registry_at_with(
    dir: &std::path::Path,
    declares: bool,
    config: Option<&FrozenRenderConfig>,
    steps: Vec<Vec<NormalizedEvent>>,
    sent: &Arc<Mutex<Vec<Vec<u8>>>>,
    cipher: Cipher,
    configure: impl FnOnce(&mut crate::store_actor::tests::LoopExecutor),
) -> LineageRegistry {
    let render_config = config.map(|config| {
        let mut stored = serde_json::to_value(config).unwrap();
        if LEGACY_ECHO.try_with(|_| ()).is_ok() {
            stored["reasoning"]
                .as_object_mut()
                .unwrap()
                .remove("echo_scope");
        }
        if UNUSED_LEGACY_FALLBACK.try_with(|_| ()).is_ok() {
            let mut fallback = stored.clone();
            fallback["wire_model_id"] = "claude-opus-4-5".into();
            fallback["reasoning"].as_object_mut().unwrap().remove("echo_scope");
            stored["refusal_fallback"] = json!({"model": broca_protocol::ModelHandle::new("anthropic", "claude-opus-4-5"), "frozen": fallback});
        }
        stored
    });
    let mut store_loop = super::executor(steps, None);
    store_loop.provider.render_config = render_config;
    // Each attempt records the digest the real transport gives its request, as it would.
    store_loop.provider.attempt_digest = config.cloned().map(|frozen| {
        Arc::new(move |opts: &CallOptions| {
            let live = broca_provider::LiveProvider::new(
                AnthropicMessages,
                frozen.clone(),
                AuthHandle::Bearer("t".into()),
            );
            broca_core::render::request_digest_hex(&broca_core::provider::Provider::render_request(
                &live, opts,
            ))
        }) as crate::store_actor::tests::AttemptDigest
    });
    configure(&mut store_loop);
    let executor: Arc<dyn RunExecutor> = Arc::new(Loops {
        store: store_loop,
        sent: Arc::clone(sent),
        gate: WARM_GATE.try_with(Arc::clone).ok(),
    });
    let runtime = crate::store_open::StoreRuntime::open(
        dir,
        broca_session_store::keys::DeploymentKey::new(1, &[7; 32]).creating(cipher),
        Arc::clone(&executor),
        IDLE,
    )
    .await
    .unwrap();
    let registry = LineageRegistry::new(Arc::new(
        crate::opener::DefaultOpener::new(
            Arc::new(FileLeaseStore::new(dir.join("leases"))),
            executor,
            std::sync::Arc::new(crate::store_open::StoreSlot::loaded(Arc::new(runtime))),
        )
        .with_idle_ttl(IDLE),
    ));
    if declares {
        registry.set_cache_declarer(Arc::new(FamilyDeclarer));
    }
    registry
}

/// A side whose session ran one send to its end. A store side's session is in mode `cipher`.
async fn side(
    store: bool,
    declares: bool,
    config: Option<&FrozenRenderConfig>,
    steps: Vec<Vec<NormalizedEvent>>,
    cipher: Cipher,
) -> Side {
    let dir = scratch();
    let sent = Arc::default();
    let registry = registry_at(&dir, declares, config, steps, &sent, cipher).await;
    let key = BindIdentity::new(dir.join("project"), "store-actor", "s1");
    let side = Side {
        dir,
        registry,
        key,
        sent,
    };
    let mut first = request("hello");
    first.principal = Some(owner());
    first.model = broca_protocol::ModelHandle::new("anthropic", "claude-opus-4-8");
    let outcome = side
        .registry
        .route_submission(
            &side.key,
            crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId("r1".into())),
                request: Box::new(first),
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
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    broca_test_support::wait_until("the session is idle", || async {
        match side.registry.route_status(&side.key).await {
            Ok(LineageStatus::Idle) => Ok(()),
            other => Err(format!("{other:?}")),
        }
    })
    .await;
    if store {
        assert_eq!(super::media::stored_mode(&side.dir, &side.key), cipher);
    }
    side
}

impl Side {
    async fn warm(&self, lineage_id: Option<&str>) -> WarmOutcome {
        self.registry
            .route_warm(&self.key, lineage_id.map(str::to_owned))
            .await
            .unwrap()
    }
}

/// A model step that answers `text`, after an attempt that reached the provider at `sent_at_ms`.
pub(super) fn attempted_step(id: &str, text: &str, sent_at_ms: u64) -> Vec<NormalizedEvent> {
    let attempt = serde_json::from_value(json!({
        "attempt": 0,
        "request_body_len": 10,
        "request_body_sha256": "0".repeat(64),
        "http_status": 200,
        "response_body_len": 0,
        "response_body_sha256": "0".repeat(64),
        "outcome": "complete",
        "ts_ms": sent_at_ms,
        "sent_at_ms": sent_at_ms,
    }))
    .unwrap();
    let mut step = vec![NormalizedEvent::Control(
        broca_protocol::ProviderControl::AttemptFinished { attempt },
    )];
    step.extend(crate::store_actor::tests::text_step(id, text));
    step
}

/// What a restarted module's recovery sweep did for an automatic session run to its end.
struct Reboot {
    sweep: crate::store_open::recovery::StoreRecoverySweep,
    /// The session has its idle warming timer back.
    warm: bool,
    /// The sweep loaded the session to do it.
    opened: bool,
    /// When the sweep's timer is due, and when the session's own actor, opened afterwards with
    /// no timer armed, arms it.
    due_ms: Option<u64>,
    actor_due_ms: Option<u64>,
}

/// An automatic head whose last request reached the provider at `sent_at_ms`, run to its end and
/// its module restarted.
async fn reboot_an_automatic_head(sent_at_ms: u64) -> Reboot {
    reboot_an_automatic_session(sent_at_ms, Some("head")).await
}

/// As [`reboot_an_automatic_head`], for a session of class `class`.
async fn reboot_an_automatic_session(sent_at_ms: u64, class: Option<&str>) -> Reboot {
    reboot_with(sent_at_ms, class, None).await
}

/// A session of class `class` that keeps its cache warm by itself, run to its end on a module
/// serving `dir`. Its last request reached the provider at `sent_at_ms`.
async fn an_automatic_session(
    dir: &std::path::Path,
    sent: &Arc<Mutex<Vec<Vec<u8>>>>,
    sent_at_ms: u64,
    class: Option<&str>,
) -> (LineageRegistry, BindIdentity) {
    let config = warmable();
    let registry = registry_at(
        dir,
        true,
        Some(&config),
        vec![attempted_step("a1", "hello", sent_at_ms)],
        sent,
        Cipher::None,
    )
    .await;
    let key = BindIdentity::new(dir.join("project"), "store-actor", "automatic-head");
    let mut first = request("hello");
    first.model = broca_protocol::ModelHandle::new("anthropic", "claude-opus-4-8");
    first.cache = Some(serde_json::from_value(serde_json::json!({"keep_warm": "auto"})).unwrap());
    assert!(matches!(
        registry
            .route_submission(
                &key,
                crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: class.map(str::to_owned),
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId("r1".into())),
                    request: Box::new(first),
                    kind: RunKind::FreshOrResume,
                    key: SendKey::Minted,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: None,
                    order: None,
                },
            )
            .await
            .unwrap(),
        SendOutcome::Active { .. }
    ));
    broca_test_support::wait_until("the automatic head's run ends", || async {
        match registry.route_status(&key).await {
            Ok(LineageStatus::Idle) => Ok(()),
            other => Err(format!("{other:?}")),
        }
    })
    .await;
    (registry, key)
}

/// As [`reboot_an_automatic_session`], with `last` written after the module stopped.
async fn reboot_with(
    sent_at_ms: u64,
    class: Option<&str>,
    last: Option<broca_session_store::record::Record>,
) -> Reboot {
    let dir = scratch();
    let config = warmable();
    let sent = Arc::default();
    let (registry, key) = an_automatic_session(&dir, &sent, sent_at_ms, class).await;
    assert!(registry.stop_and_seal().await);
    let reboot = registry_at(&dir, true, Some(&config), Vec::new(), &sent, Cipher::None).await;
    assert!(reboot.slot_state(&key).is_none());
    assert!(!reboot.handle().has_idle_warm(&key));
    if let Some(last) = last {
        let runtime = reboot.store_runtime().unwrap();
        let class = runtime.class_of(&key).unwrap().unwrap();
        let mut session = broca_session_store::session::Session::load(
            runtime.backend(class),
            broca_session_store::backend::SessionAddr(broca_core::session_addr(&key)),
            &crate::store_open::triple(&key),
            runtime.deployment(),
        )
        .await
        .unwrap();
        session.append(&[last], true).await.unwrap();
        session.close().await.unwrap();
    }
    let sweep = reboot.recover_store_crash_orphans().await.unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    let warm = reboot.handle().has_idle_warm(&key);
    let opened = reboot.slot_state(&key).is_some();
    let due_ms = reboot.handle().idle_warm_due_ms(&key);
    // Stopped as a real run stops it, which leaves the session free to arm again. A status read of
    // a closed session answers from the store, so the actor is opened as the sweep used to.
    reboot.handle().stop_idle_warm(&key, "real_run");
    open_actor(&reboot, &key).await;
    let actor_due_ms = reboot.handle().idle_warm_due_ms(&key);
    assert!(reboot.stop_and_seal().await);
    std::fs::remove_dir_all(dir).unwrap();
    Reboot {
        sweep,
        warm,
        opened,
        due_ms,
        actor_due_ms,
    }
}

/// Opens the session's actor, and returns once it serves commands.
async fn open_actor(registry: &LineageRegistry, key: &BindIdentity) {
    let actor = registry
        .actor_for_mode(key, None, None, true, None)
        .await
        .unwrap();
    let (reply, response) = tokio::sync::oneshot::channel();
    assert!(actor
        .send(crate::actor::LineageCmd::Status { reply })
        .await
        .is_ok());
    response.await.unwrap();
}

/// A move to another computer takes a chat and is called off before it publishes anything. The
/// chat's next open gives it the warm-up back that the move stopped, due when it was before.
#[tokio::test]
async fn an_aborted_move_to_another_computer_gives_the_stopped_warm_back() {
    let (dir, sent) = (scratch(), Arc::default());
    let now = crate::actor::epoch_ms();
    let (registry, key) = an_automatic_session(&dir, &sent, now, Some("head")).await;
    let due = registry.handle().idle_warm_due_ms(&key);
    assert!(due.is_some(), "a warm is due");
    let taken = registry
        .lock_move_sessions_with_mode(
            std::slice::from_ref(&key),
            false,
            crate::registry::CutLockMode::Mutate,
        )
        .await
        .unwrap();
    assert!(taken.holds_tenure(&key), "the actor closed for the move");
    assert!(!registry.handle().has_idle_warm(&key));

    drop(taken);
    open_actor(&registry, &key).await;
    assert_eq!(registry.handle().idle_warm_due_ms(&key), due);
    assert!(registry.stop_and_seal().await);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Warming follows the session's cache policy, not its class: a session with no class whose
/// run asked for `keep_warm: auto` is warmed between turns like a head.
#[tokio::test]
async fn startup_rearms_a_classless_session_that_asked_for_warming() {
    let reboot = reboot_an_automatic_session(crate::actor::epoch_ms(), None).await;
    assert_eq!(reboot.sweep.warm_armed, 1, "{:?}", reboot.sweep);
    assert!(reboot.warm, "{:?}", reboot.sweep);
}

/// The sweep gives an idle head its warming timer back without loading it: the timer opens the
/// head when the warm is due, at the time the head's own actor would arm.
#[tokio::test]
async fn startup_rearms_an_untouched_automatic_head_without_opening_it() {
    let reboot = reboot_an_automatic_head(crate::actor::epoch_ms()).await;
    assert_eq!(reboot.sweep.recovered, 0, "{:?}", reboot.sweep);
    assert!(reboot.sweep.opened_for.is_empty(), "{:?}", reboot.sweep);
    assert_eq!(reboot.sweep.warm_armed, 1, "{:?}", reboot.sweep);
    assert!(
        reboot.warm,
        "startup restores the timer without a session command"
    );
    assert!(!reboot.opened, "the sweep loaded the head to arm its timer");
    assert!(reboot.due_ms.is_some());
    assert_eq!(
        reboot.due_ms, reboot.actor_due_ms,
        "the sweep's timer is due when the head's actor would arm it"
    );
}

/// A head whose cache has expired has nothing to keep warm, so the sweep leaves it closed and
/// arms nothing. Opening it would only load it: every such head was opened at each restart,
/// 860 at one.
#[tokio::test]
async fn startup_leaves_closed_an_automatic_head_whose_cache_expired() {
    let two_hours_ago = crate::actor::epoch_ms() - 2 * 60 * 60 * 1000;
    let reboot = reboot_an_automatic_head(two_hours_ago).await;
    assert_eq!(reboot.sweep.recovered, 0, "{:?}", reboot.sweep);
    assert_eq!(reboot.sweep.warm_armed, 0, "{:?}", reboot.sweep);
    assert!(
        reboot.sweep.inspected >= 1,
        "the sweep read the head: {:?}",
        reboot.sweep
    );
    assert!(!reboot.warm);
    assert!(!reboot.opened);
}

/// A head frozen for a move to another harness is warmed no more, though its cache is still live.
#[tokio::test]
async fn harness_freeze_sweep_arms_no_warm_for_an_automatic_head() {
    let frozen = broca_session_store::record::HarnessFrozen {
        move_id: "move-one".into(),
        request_key: "freeze-one".into(),
    };
    let frozen = broca_session_store::record::Record::HarnessFrozen(frozen);
    let reboot = reboot_with(crate::actor::epoch_ms(), Some("head"), Some(frozen)).await;
    assert!(reboot.sweep.failed.is_empty(), "{:?}", reboot.sweep);
    assert_eq!(reboot.sweep.warm_armed, 0, "{:?}", reboot.sweep);
    assert!(!reboot.warm);
    assert_eq!(reboot.actor_due_ms, None, "its own actor arms none either");
}

/// The module that owns the comparisons' chats, as its route would attest it.
fn owner() -> broca_protocol::BindPrincipal {
    broca_protocol::BindPrincipal::Reserved {
        module_id: "prefrontal-core".into(),
    }
}

/// A warm that is being sent when the freeze comes still writes its record, so the chat isn't idle
/// before that.
#[tokio::test]
async fn harness_freeze_waits_for_a_warm_that_is_being_sent() {
    use crate::harness_move::{MoveAnswer, MoveCaller, MoveRequest};
    let gate = WarmGate::default();
    let config = warmable();
    let step = attempted_step("a1", "hi", crate::actor::epoch_ms() - 60_000);
    let opened = side(true, true, Some(&config), vec![step], Cipher::None);
    let side = WARM_GATE.scope(Arc::clone(&gate), Box::pin(opened)).await;
    let freeze = || async {
        let caller = MoveCaller {
            principal: Some(owner()),
            scope: broca_protocol::SendScope::Unstamped,
        };
        let request =
            cortexkit_role_llm_runner::sealed::FreezeRequest::new("move-one", "freeze-one");
        let request = MoveRequest::Freeze(request);
        let answer = side.registry.route_harness_move(&side.key, caller, request);
        match answer.await.unwrap() {
            MoveAnswer::Freeze(answer) => answer,
            _ => panic!("a freeze is answered as one"),
        }
    };
    let during = async {
        gate.0.notified().await;
        let answer = freeze().await;
        gate.1.notify_one();
        answer
    };
    let (warmed, answer) = tokio::join!(side.warm(None), during);
    assert!(matches!(warmed, WarmOutcome::Warmed(_)), "{warmed:?}");
    assert!(!answer.idle && answer.queued == 0 && answer.paused.is_none());
    assert!(freeze().await.idle);
}

/// The refusals decided before anything is sent answer alike: a warm naming a lineage, a module
/// that can't read the session's cache policy, a session whose policy allows no warm, and a cache
/// whose lifetime is unknown because no request of the session reached it.
async fn warm_refusals_answer_alike(cipher: Cipher) {
    let steps = || vec![crate::store_actor::tests::text_step("a1", "hi")];
    let config = warmable();
    let unknown_clock = |detail: &broca_wire::WarmRefusalDetail| {
        matches!(detail, broca_wire::WarmRefusalDetail::CacheExpired { .. })
    };
    let unsupported = |detail: &broca_wire::WarmRefusalDetail| {
        matches!(
            detail,
            broca_wire::WarmRefusalDetail::WarmUnsupported { .. }
        )
    };
    for (declares, config, what, expected) in [
        (
            true,
            Some(&config),
            "a cache whose clock is unknown",
            &unknown_clock as &dyn Fn(&broca_wire::WarmRefusalDetail) -> bool,
        ),
        (
            false,
            Some(&config),
            "a module that can't read the cache policy",
            &unsupported,
        ),
        (
            true,
            None,
            "a session that froze no cache policy",
            &unsupported,
        ),
    ] {
        let store = side(true, declares, config, steps(), cipher).await;
        let new = store.warm(None).await;
        let WarmOutcome::Refused(refusal) = &new else {
            panic!("{what}: {new:?}");
        };
        assert!(expected(&refusal.detail), "{what}: {new:?}");
        broca_test_support::pin!(what, new);
        assert!(
            store.sent.lock().unwrap().is_empty(),
            "{what}: nothing sent"
        );
    }
    let store = side(true, true, Some(&config), steps(), cipher).await;
    let named = |outcome: WarmOutcome| match outcome {
        WarmOutcome::Refused(refusal) => refusal.detail,
        other => panic!("refused: {other:?}"),
    };
    assert_eq!(
        named(store.warm(Some("another-lineage")).await),
        broca_wire::WarmRefusalDetail::LineageChanged {
            requested: "another-lineage".into()
        },
    );
}

/// A warm of a session whose last request reached the cache re-sends that request: the bytes the
/// real transport renders from the request rebuilt from the session's records, which have the
/// digest the request's attempt recorded. It answers with the policy's lifetime counted from the
/// warm's own send, and its record dates the cache: a module restarted on the same state root
/// warms the session again from that clock.
async fn a_warm_resends_the_next_request_and_dates_the_cache(cipher: Cipher) {
    let now = crate::actor::epoch_ms();
    let config = warmable();
    let store = side(
        true,
        true,
        Some(&config),
        vec![attempted_step("a1", "hi", now - 60_000)],
        cipher,
    )
    .await;
    let outcome = store.warm(None).await;
    let WarmOutcome::Warmed(reply) = outcome else {
        panic!("warmed: {outcome:?}");
    };
    let sent = store.sent.lock().unwrap().clone();
    assert_eq!(sent.len(), 1, "one warm sent");
    assert_eq!(
        reply.request_body_sha256,
        broca_core::render::request_digest_hex(&sent[0]),
        "the request warmed is the one the transport rendered"
    );
    let body: serde_json::Value = serde_json::from_slice(&sent[0]).unwrap();
    let texts: Vec<String> = body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| message["content"].as_array().cloned().unwrap_or_default())
        .filter_map(|block| block["text"].as_str().map(str::to_owned))
        .collect();
    assert_eq!(
        texts,
        ["hello"],
        "the session's most recent request, not the one its loop would send next"
    );
    assert_eq!(reply.ttl_ms, 3_600_000);
    assert_eq!(reply.cache_read_tokens, Some(1_000));
    assert_eq!(reply.expiry_basis, broca_wire::EXPIRY_BASIS_ESTIMATED);
    assert!(store.registry.stop_and_seal().await);
    // The warm's record dates the cache: the session's clock now reads the warm's own send,
    // not the request a minute before it.
    let runtime = crate::store_open::StoreRuntime::open(
        &store.dir,
        broca_session_store::keys::DeploymentKey::new(1, &[7; 32]).creating(cipher),
        Arc::new(super::super::tests::executor(Vec::new(), None)),
        IDLE,
    )
    .await
    .unwrap();
    let view = runtime.current_view(&store.key).await.unwrap().unwrap();
    let clock = broca_session_loop::writer::Writer::operations(&***view)
        .last_cache_send
        .clone()
        .expect("the cache is dated");
    assert_eq!(clock.sent_at_ms, reply.expires_at_ms - reply.ttl_ms);
    assert!(clock.sent_at_ms >= now);

    let restarted = registry_at(
        &store.dir,
        true,
        Some(&config),
        Vec::new(),
        &store.sent,
        cipher,
    )
    .await;
    let again = restarted.route_warm(&store.key, None).await.unwrap();
    let WarmOutcome::Warmed(again) = again else {
        panic!("warmed after a restart: {again:?}");
    };
    assert_eq!(again.request_body_sha256, reply.request_body_sha256);
    assert!(again.expires_at_ms >= reply.expires_at_ms);
    assert!(restarted.stop_and_seal().await);
}

tokio::task_local! { static LEGACY_ECHO: (); }

#[tokio::test]
async fn legacy_echo_warm_is_skipped_without_sending() {
    let now = crate::actor::epoch_ms();
    let config = warmable();
    let store = LEGACY_ECHO
        .scope(
            (),
            Box::pin(side(
                true,
                true,
                Some(&config),
                vec![attempted_step("a1", "old prefix", now - 60_000)],
                Cipher::XChaCha20Poly1305,
            )),
        )
        .await;
    let outcome = store.warm(None).await;
    let WarmOutcome::Refused(refusal) = outcome else {
        panic!("legacy warm should be unsupported, got {outcome:?}")
    };
    assert!(
        matches!(refusal.detail, broca_wire::WarmRefusalDetail::WarmUnsupported { reason }
        if reason.contains("retired last-assistant thinking echo"))
    );
    assert!(store.sent.lock().unwrap().is_empty());
}

tokio::task_local! { static UNUSED_LEGACY_FALLBACK: (); }

#[tokio::test]
async fn a_primary_attempt_can_warm_with_an_unused_retired_fallback() {
    let now = crate::actor::epoch_ms();
    let config = warmable();
    let store = UNUSED_LEGACY_FALLBACK
        .scope(
            (),
            Box::pin(side(
                true,
                true,
                Some(&config),
                vec![attempted_step("a1", "primary reply", now - 60_000)],
                Cipher::XChaCha20Poly1305,
            )),
        )
        .await;
    let outcome = store.warm(None).await;
    assert!(matches!(outcome, WarmOutcome::Warmed(_)), "{outcome:?}");
    assert_eq!(store.sent.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn an_error_ended_fallback_attempt_is_warmed_using_its_actual_route() {
    use broca_protocol::{FinishReason, ModelHandle, ProviderControl};
    use broca_provider::wire::RefusalFallbackConfig;
    let now = crate::actor::epoch_ms();
    let mut config = warmable();
    let mut fallback = config.clone();
    fallback.wire_model_id = "claude-opus-4-5".into();
    config.refusal_fallback = Some(Box::new(RefusalFallbackConfig {
        model: ModelHandle::new("anthropic", "claude-opus-4-5"),
        frozen: fallback,
        context_limit: Some(100_000),
    }));
    let mut rejected = crate::store_actor::tests::text_step("refused", "no primary answer");
    for event in &mut rejected {
        if let NormalizedEvent::Control(ProviderControl::Finished { finish_reason, .. }) = event {
            *finish_reason = FinishReason::ContentFilter;
        }
    }
    let mut fallback = attempted_step("fallback", "no completed answer", now - 30_000);
    fallback.truncate(1);
    fallback.push(NormalizedEvent::Control(ProviderControl::Error {
        error: serde_json::from_value(
            json!({"class":"permanent", "message":"stream stopped after the attempt"}),
        )
        .unwrap(),
        retries_used: 0,
    }));
    let store = LEGACY_ECHO
        .scope(
            (),
            Box::pin(side(
                true,
                true,
                Some(&config),
                vec![rejected, fallback],
                Cipher::XChaCha20Poly1305,
            )),
        )
        .await;
    let outcome = store.warm(None).await;
    assert!(matches!(outcome, WarmOutcome::Warmed(_)), "{outcome:?}");
    assert_eq!(store.sent.lock().unwrap().len(), 1);
    assert!(store.registry.stop_and_seal().await);

    let reboot = registry_at(
        &store.dir,
        false,
        Some(&config),
        Vec::new(),
        &store.sent,
        Cipher::XChaCha20Poly1305,
    )
    .await;
    let runtime = reboot.store_runtime().unwrap();
    let candidate = crate::store_actor::preview_warm::Candidate {
        class: runtime.class_of(&store.key).unwrap().unwrap(),
        addr: broca_session_store::backend::SessionAddr(broca_core::session_addr(&store.key)),
        triple: crate::store_open::triple(&store.key),
        key: store.key.clone(),
    };
    let ranked = restart_shapes::rank(&runtime, &candidate).await;
    assert_eq!(
        ranked.sent_at_ms,
        now - 30_000,
        "rank the real fallback send, not the cache warm"
    );
    let full = crate::store_actor::preview_warm::tests::rank_with_full_view(
        &runtime,
        &ranked,
        &ModelHandle::new("anthropic", "claude-opus-4-5"),
    )
    .await;
    let deadline = tokio::time::Instant::now() + broca_test_support::EVENT_HANG_GUARD;
    let stopping = reboot.stopping_signal();
    let projected_ready =
        crate::store_actor::preview_warm::prepare(runtime.clone(), ranked, deadline, &stopping)
            .await
            .unwrap();
    let full_ready = crate::store_actor::preview_warm::prepare(runtime, full, deadline, &stopping)
        .await
        .unwrap();
    assert_eq!(
        projected_ready, full_ready,
        "startup preparation makes the same decision for the fallback route"
    );
}
