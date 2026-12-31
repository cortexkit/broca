use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use broca_module::executor::{RunExecutor, RunKind, StoreRunEnd, StoreRunError, StoreRunJob};
use broca_module::serve::{SendRequest, ServeError, ServeHandler};
use broca_module::store_open::{StoreRuntimeSetup, StoreSlot};
use broca_module::{DefaultOpener, LineageRegistry};
use broca_protocol::spend_budget::VerdictRequest;
use broca_protocol::{BindIdentity, SessionScope};
use broca_provider::spec::CostSchedule;
use broca_records::record::AuthSelection;
use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, Question};

use super::*;
use crate::state_root_lock::StateRootLock;
use crate::store_replacement::evidence::load_send_checkpoint;

#[derive(Default)]
struct Calls {
    model: AtomicUsize,
    spending: AtomicUsize,
}

struct Executor(Arc<Calls>);

#[async_trait::async_trait]
impl RunExecutor for Executor {
    fn spend_budget(&self) -> Option<Arc<dyn BudgetOwner>> {
        Some(self.0.clone())
    }

    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        _: tokio::sync::mpsc::Sender<broca_core::OutputEvent>,
    ) -> StoreRunEnd {
        self.0.model.fetch_add(1, Ordering::Relaxed);
        StoreRunEnd {
            parts: job.parts,
            result: Err(StoreRunError::Admission(broca_core::RunError::Config(
                "the retry must not start a run".into(),
            ))),
        }
    }
}

#[async_trait::async_trait]
impl BudgetOwner for Calls {
    fn needs_check(&self, _: &AuthSelection) -> bool {
        true
    }

    fn rates(&self, _: &str, _: &str) -> Option<CostSchedule> {
        None
    }

    async fn verdict(
        &self,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        _: VerdictRequest,
        _: Question,
        _: tokio::time::Instant,
    ) -> BudgetReply {
        self.spending.fetch_add(1, Ordering::Relaxed);
        BudgetReply::Unavailable
    }

    async fn release(&self, _: &str, _: String) -> bool {
        self.spending.fetch_add(1, Ordering::Relaxed);
        false
    }
}

pub(super) fn send(chat: &Chat, id: &str) -> SendRequest {
    let triple = chat.triple();
    let mut request: broca_protocol::request::SubmissionRequest = serde_json::from_value(json!({
        "model": {"provider_module_id": "fixture", "model_id": "fixture"},
        "input": [{"role": "user", "content": [{"type": "text", "text": "keep this turn"}]}],
        "stop_when": [{"type": "step_count", "n": 1}],
    }))
    .unwrap();
    request.principal = Some(sender("fixture-sender"));
    SendRequest {
        opening_agent_id: None,
        session: BindIdentity::new(&triple.project_root, &triple.harness, &triple.session),
        list_wait: Default::default(),
        session_class: None,
        retention: None,
        conversation_key: None,
        run_id: None,
        send_id: Some(id.into()),
        title: None,
        request: Box::new(request),
        skip_materialization: false,
        kind: RunKind::FreshOrResume,
        delivery: broca_protocol::Delivery::Queue,
        stop_sequences_named: false,
        plan: None,
        order: None,
    }
}

async fn cold_start(
    store: &EditedStore,
    cipher: Cipher,
    calls: &Arc<Calls>,
) -> (StateRootLock, LineageRegistry) {
    let rig = &store.rig;
    rig.start(&Attempt::default()).await.unwrap();
    let lock = acquire(&rig.state).unwrap();
    let executor = Arc::new(Executor(calls.clone()));
    let setup = StoreRuntimeSetup {
        state_root: rig.state.clone(),
        outgoing_receipts: load_send_checkpoint(&lock).unwrap().map(Arc::new),
        executor: executor.clone(),
        idle_ttl: Duration::from_secs(60),
        import_roots: None,
        omp_agent_folders: Default::default(),
        billing: None,
        run_events: None,
        send_states: None,
        part_folders: vec![],
    };
    let runtime = match cipher {
        Cipher::None => setup.open_without_key(None, cipher).await,
        _ => setup.open(store.key.duplicate_for_worker()).await,
    }
    .unwrap();
    let registry = LineageRegistry::new(Arc::new(DefaultOpener::new(
        Arc::new(broca_core::FileLeaseStore::new(rig.state.join("leases"))),
        executor,
        Arc::new(StoreSlot::loaded(Arc::new(runtime))),
    )));
    (lock, registry)
}

#[tokio::test]
async fn cold_undo_start_blocks_retries_in_returned_and_removed_chats_before_model_or_budget() {
    for cipher in CIPHERS {
        let store = EditedStore::new(cipher, true).await;
        let rig = &store.rig;
        let calls = Arc::new(Calls::default());
        {
            let (_lock, registry) = cold_start(&store, cipher, &calls).await;
            // Place kept the original receipt. Its synthetic legacy record has no request
            // digest, so the live receipt refuses reuse before the displaced list is consulted.
            let result = registry.send(send(&store.local, "before")).await;
            assert!(
                matches!(result, Err(ServeError::SendIdReuse { .. })),
                "{result:?}"
            );
            assert!(registry.stop_and_seal().await);
        }
        let run = Attempt {
            keys: Some(&|| Ok(keys(&store.key))),
            ..Attempt::default()
        };
        assert_eq!(repeat(rig).await, Ok(UndoOutcome::Staged));
        rig.start_return(&run, AT + 1).await.unwrap();

        let (_lock, registry) = cold_start(&store, cipher, &calls).await;
        for (chat, id) in [(&store.local, "open"), (&store.later, "new")] {
            let result = registry.send(send(chat, id)).await;
            assert!(
                matches!(result, Err(ServeError::ReplacedChatOutcomeUnknown)),
                "{result:?}"
            );
        }
        assert!(registry.stop_and_seal().await);
        assert_eq!(calls.model.load(Ordering::Relaxed), 0);
        assert_eq!(calls.spending.load(Ordering::Relaxed), 0);
    }
}
