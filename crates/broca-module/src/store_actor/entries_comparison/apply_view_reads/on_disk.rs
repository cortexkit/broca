//! One chat under a state root of its own on disk, served as the module serves it, so a test can
//! start broca again over the same files.

use super::beside::BuildGate;
use super::*;
use crate::actor::SendPlan;
use crate::opener::DefaultOpener;
use crate::registry::LineageRegistry;
use crate::store_actor::tests::Caller;
use crate::store_open::{StoreRuntime, StoreSlot};
use broca_session_store::backend::LocalBackend;
use broca_session_store::keys::{Cipher, DeploymentKey};

pub(super) struct OnDisk {
    pub(super) dir: std::path::PathBuf,
    pub(super) runtime: Arc<StoreRuntime>,
    pub(super) registry: LineageRegistry,
    pub(super) key: BindIdentity,
    pub(super) addr: SessionAddr,
    caller: Arc<Caller>,
}

pub(super) fn deployment() -> DeploymentKey {
    DeploymentKey::new(1, &[7; 32]).creating(Cipher::XChaCha20Poly1305)
}

/// A provider that answers one run.
fn answering() -> Gated {
    Gated {
        inner: broca_core::provider::StubProvider::new(vec![text_step("a1", "Done.")]),
        gate: None,
        render_config: None,
        notes_sends: false,
        hold: None,
        attempt_digest: None,
        draft_shape: None,
    }
}

impl OnDisk {
    /// Broca started over `dir` with the provider `store`, whose summary builds wait for `gate`
    /// when one is given.
    async fn started(
        dir: std::path::PathBuf,
        gate: Option<&BuildGate>,
        caller: Arc<Caller>,
        store: Gated,
    ) -> Self {
        let executor: Arc<dyn RunExecutor> = Arc::new(Loops {
            store,
            compaction: Some(Arc::new(ReadyProvider)),
            hooks: None,
        });
        let idle_ttl = std::time::Duration::from_millis(100);
        let mut runtime = StoreRuntime::open(&dir, deployment(), Arc::clone(&executor), idle_ttl)
            .await
            .unwrap();
        if let Some(gate) = gate {
            runtime = runtime.with_summary_build_gate(gate.held());
        }
        let runtime = Arc::new(runtime);
        let opener = DefaultOpener::new(
            Arc::new(broca_core::FileLeaseStore::new(dir.join("leases"))),
            executor,
            Arc::new(StoreSlot::loaded(Arc::clone(&runtime))),
        )
        .with_idle_ttl(idle_ttl);
        let key = bind();
        Self {
            dir,
            runtime,
            registry: LineageRegistry::new(Arc::new(opener)),
            addr: SessionAddr(broca_core::session_addr(&key)),
            key,
            caller,
        }
    }

    /// Broca over a new state root, with one chat whose run froze a compaction plan, closed.
    pub(super) async fn seeded(name: &str, gate: Option<&BuildGate>) -> Self {
        Self::seeded_with(name, gate, answering()).await
    }

    /// [`OnDisk::seeded`], with the provider `store`.
    pub(super) async fn seeded_with(name: &str, gate: Option<&BuildGate>, store: Gated) -> Self {
        let dir = broca_test_support::scratch_root().join(format!("{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let chat = Self::started(dir, gate, Arc::default(), store).await;
        chat.run("seed", Some(compacting_manifest(false))).await;
        chat
    }

    /// Broca started again over the same files, holding nothing in memory. The chat must be
    /// closed.
    pub(super) async fn restarted(&self) -> Self {
        self.restarted_with(answering()).await
    }

    /// [`OnDisk::restarted`], with the provider `store`.
    pub(super) async fn restarted_with(&self, store: Gated) -> Self {
        Self::started(self.dir.clone(), None, Arc::clone(&self.caller), store).await
    }

    /// Runs the chat's next run, `run_id`, to its end, and waits until the chat closed.
    pub(super) async fn run(
        &self,
        run_id: &str,
        manifest: Option<broca_records::record::PlanManifest>,
    ) {
        let sent = self
            .registry
            .route_submission(
                &self.key,
                crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId(run_id.into())),
                    request: Box::new(self.caller.shape(
                        run_id,
                        &SendKey::Minted,
                        untooled("go on"),
                    )),
                    kind: RunKind::FreshOrResume,
                    key: SendKey::Minted,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: Some(Box::new(SendPlan {
                        identity: "plan-1".into(),
                        manifest: manifest.map(Arc::new),
                        model_check: None,
                    })),
                    order: None,
                },
            )
            .await
            .unwrap();
        assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
        self.closed().await;
    }

    /// Waits until the chat's actor closed for being idle.
    pub(super) async fn closed(&self) {
        broca_test_support::wait_until("the chat to close", || async {
            match self.registry.slot_state(&self.key) {
                None => Ok(()),
                Some(state) => Err(format!("{state:?}")),
            }
        })
        .await
    }

    pub(super) fn store(&self) -> LocalBackend {
        let root = self.dir.join(broca_records::SESSION_STORAGE_DIR);
        LocalBackend::for_state_root(root, &self.dir)
    }

    /// The chat, read from its files for writing. It must be closed.
    pub(super) async fn load(&self) -> Session<LocalBackend> {
        Session::load(self.store(), self.addr.clone(), &triple(), &deployment())
            .await
            .unwrap()
    }

    /// Hands `view` to the chat's actor, opening the chat when it is closed.
    pub(super) async fn send_view(&self, view: &View) -> oneshot::Receiver<StoreOutcome> {
        let handle = self.registry.actor_for(&self.key).await.unwrap();
        let (reply, answer) = oneshot::channel();
        handle
            .tx
            .send(LineageCmd::Store {
                command: StoreCommand::ApplyView(Box::new(ApplyViewCommand {
                    view: to_raw_value(view).unwrap(),
                    caller: Some("ck-mc".into()),
                })),
                reply,
            })
            .await
            .unwrap();
        answer
    }
}
