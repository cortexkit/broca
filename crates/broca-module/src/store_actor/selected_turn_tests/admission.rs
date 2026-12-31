//! Cross-layer checks of the read-only decision over reopened local stores.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use broca_core::{admission::selected_turn_identity_digest, OutputEvent};
use broca_protocol::{BindPrincipal, ModelHandle, RunFinishReason, SubmissionRequest};
use broca_session_loop::durable::{store_unstored, SetupParts};
use broca_session_loop::parts::{DeploymentParts, SetupSource};
use broca_session_loop::queue::{self, Receipt};
use broca_session_loop::writer::Writer as _;
use broca_session_store::codec::hex;
use broca_session_store::idindex::IdKind;
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::record::{PartKind, QueueEnd, RunEnd, RunStart, SessionRefresh, Steer};
use broca_session_store::synthetic::{Runs, Shape};
use cortexkit_role_llm_runner::head_selection::PlanModel;
use cortexkit_role_llm_runner::selected_turn::{decode, Request};
use serde_json::{json, Value};

use super::super::selected_turn::decision::{Decision, ReadFault, Refusal, Reuse};
use super::super::tests::{plan_manifest, LoopExecutor};
use super::{addr, bind, executor, text_step, triple, untooled};
use crate::executor::{RunExecutor, StoreRunEnd, StoreRunJob};
use crate::store_actor::{Record, Retraction, SendOutcome, Session, StoreActor};
use crate::store_send_states::{SendStateChange, SendStateSink};

pub(in crate::store_actor) mod backend;
mod fresh;
mod keyed;
#[cfg(all(debug_assertions, feature = "test-clock"))]
mod writer;

use backend::{Disk, IoProbe};

const NEW: &str = "guarded-retry";
const OLD: &str = "prior-send";
const OWNER: &str = "synthetic-owner";
const PREVIOUS: &str = "synthetic-previous";
const OTHER: &str = "synthetic-unrelated";
const PROMPT: &str = "synthetic selected retry";
const SELECTED: &str = "sub-selected";
const GOLDEN: &str =
    "broca.selected-turn.v1:1bd87b63b5a66158a7de77fd3219f0db0e99b4a7349190ec6b9859b442ad06f4";

type Actor = StoreActor<Disk>;

fn principal(module_id: &str) -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: module_id.into(),
    }
}

fn choice() -> Value {
    json!({"provider": "fake", "model": "fake"})
}

fn senders_with_succession() -> Value {
    json!([
        {"module": OWNER, "succeeds": PREVIOUS, "idle_start": true},
        {"module": PREVIOUS, "succeeds": "synthetic-two-back", "idle_start": true}
    ])
}

fn request() -> Request {
    request_with(|_| {})
}

fn request_with(change: impl FnOnce(&mut Value)) -> Request {
    let mut params = json!({
        "delivery": "selected_turn",
        "send_id": NEW,
        "model": choice(),
        "replaces": {"send_id": OLD},
        "prompt": PROMPT,
    });
    change(&mut params);
    decode(params.as_object().unwrap(), true).unwrap().unwrap()
}

struct Effects {
    runner: LoopExecutor,
    sends: AtomicUsize,
    accounts: AtomicUsize,
    tools: Arc<Mutex<Vec<String>>>,
    #[cfg(all(debug_assertions, feature = "test-clock"))]
    held_budget: Option<Arc<writer::HeldBudget>>,
}

#[async_trait::async_trait]
impl RunExecutor for Effects {
    fn check_account_route(&self, _: &SubmissionRequest) -> Result<(), String> {
        self.accounts.fetch_add(1, Relaxed);
        Ok(())
    }

    fn spend_budget(&self) -> Option<Arc<dyn broca_session_loop::spend_limit::BudgetOwner>> {
        self.accounts.fetch_add(1, Relaxed);
        #[cfg(all(debug_assertions, feature = "test-clock"))]
        if let Some(budget) = &self.held_budget {
            return Some(budget.clone());
        }
        None
    }

    fn cached_account_email(&self, _: &broca_records::record::AuthSelection) -> Option<String> {
        self.accounts.fetch_add(1, Relaxed);
        None
    }

    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: tokio::sync::mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        self.sends.fetch_add(1, Relaxed);
        #[cfg(all(debug_assertions, feature = "test-clock"))]
        if let Some(budget) = &self.held_budget {
            job.spend_budget
                .as_ref()
                .unwrap()
                .learn_hold("selected-hold".into());
            budget.reserved.notify_one();
        }
        self.runner.execute_on_store(job, out).await
    }
}

impl SendStateSink for Effects {
    fn durable(
        &self,
        _: &broca_protocol::BindIdentity,
        changes: Vec<SendStateChange>,
    ) -> Option<broca_session_store::session::AppendWait> {
        self.sends.fetch_add(changes.len(), Relaxed);
        None
    }
}

struct Fixture {
    root: PathBuf,
    cipher: Cipher,
    deployment: DeploymentKey,
    io: Arc<IoProbe>,
    effects: Arc<Effects>,
}

#[derive(Debug, PartialEq, Eq)]
struct Work {
    store_writes: usize,
    sends: usize,
    run_starts: usize,
    provider_calls: usize,
    tool_dispatches: usize,
    account_calls: usize,
}

impl Fixture {
    fn new(cipher: Cipher) -> Self {
        Self::scripted(cipher, 1)
    }

    fn scripted(cipher: Cipher, replies: usize) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = broca_test_support::scratch_root().join(format!(
            "selected-admission-{}-{nonce}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Relaxed),
        ));
        let tools = Arc::new(Mutex::new(Vec::new()));
        let mut runner = executor(
            (1..=replies)
                .map(|i| text_step(&format!("a{i}"), "unused answer"))
                .collect(),
            None,
        );
        runner.tool_dispatches = Some(tools.clone());
        Self {
            root,
            cipher,
            deployment: super::deployment().creating(cipher),
            io: Arc::new(IoProbe::default()),
            effects: Arc::new(Effects {
                runner,
                sends: AtomicUsize::new(0),
                accounts: AtomicUsize::new(0),
                tools,
                #[cfg(all(debug_assertions, feature = "test-clock"))]
                held_budget: None,
            }),
        }
    }

    fn backend(&self) -> Disk {
        Disk::new(&self.root, self.io.clone())
    }

    fn setup_key(&self) -> broca_session_store::setup::SetupKey {
        self.deployment.setup_key_for(self.cipher).unwrap()
    }

    async fn actor(&self, session: Session<Disk>, backend: Disk) -> Actor {
        assert_eq!(session.head().cipher(), self.cipher);
        let parts = DeploymentParts::stored(Arc::new(SetupSource {
            backend: backend.clone(),
            key: self.setup_key(),
        }));
        StoreActor::new(bind(), session, self.effects.clone(), Box::new(parts))
            .with_storage(SetupParts {
                backend,
                key: self.setup_key(),
            })
            .with_send_states(self.effects.clone())
            .await
    }

    async fn create(&self) -> Actor {
        let backend = self.backend();
        let session = Session::create(backend.clone(), addr(), triple(), &self.deployment, false)
            .await
            .unwrap();
        self.actor(session, backend).await
    }

    async fn reopen(&self, actor: Actor) -> Actor {
        actor.into_session().close().await.unwrap();
        let backend = self.backend();
        let session = Session::load(backend.clone(), addr(), &triple(), &self.deployment)
            .await
            .unwrap();
        self.actor(session, backend).await
    }

    fn effects(&self) -> Work {
        Work {
            store_writes: self.io.writes.load(Relaxed),
            sends: self.effects.sends.load(Relaxed),
            run_starts: self.effects.runner.rebuild_points.lock().unwrap().len(),
            provider_calls: self.effects.runner.provider.inner.calls().len(),
            tool_dispatches: self.effects.tools.lock().unwrap().len(),
            account_calls: self.effects.accounts.load(Relaxed),
        }
    }

    async fn decide(&self, actor: &Actor, request: &Request, sender: &BindPrincipal) -> Decision {
        let effects = self.effects();
        let bytes = stored_bytes(&self.root);
        let next = actor.session.next_seq();
        let queue = actor.session.operations().queue.clone();
        let result = tokio::time::timeout(
            broca_test_support::EVENT_HANG_GUARD,
            actor.decide_selected_turn(request, sender),
        )
        .await
        .expect("the local decision should not wait for a send to run");
        assert_eq!(actor.session.next_seq(), next);
        assert_eq!(actor.session.operations().queue, queue);
        assert_eq!(
            self.effects(),
            effects,
            "write, send, run, provider, tool or account work"
        );
        assert_eq!(
            stored_bytes(&self.root),
            bytes,
            "the decision changed durable bytes"
        );
        result
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        broca_test_support::remove_rig_dir(&self.root);
    }
}

fn stored_bytes(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn visit(root: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                visit(root, &path, out);
            } else {
                out.insert(
                    path.strip_prefix(root).unwrap().to_owned(),
                    std::fs::read(path).unwrap(),
                );
            }
        }
    }
    let mut files = BTreeMap::new();
    visit(root, root, &mut files);
    files
}

async fn append(actor: &mut Actor, records: &[Record]) {
    store_unstored(&mut actor.parts, actor.storage.as_ref())
        .await
        .unwrap();
    actor.session.append(records, true).await.unwrap();
}

async fn seal(actor: &mut Actor) -> String {
    let sealed = actor.session.seal(None, 1_700_000_100_000).await.unwrap();
    assert!(sealed.index_entries > 0);
    format!("{}/l", hex(&sealed.change.0))
}

async fn queue_send(
    actor: &mut Actor,
    submission: &str,
    send_id: &str,
    sender: Option<BindPrincipal>,
    selected: Option<(&Request, Option<&str>)>,
) {
    let prompt = selected
        .and_then(|(request, _)| request.params().get("prompt"))
        .and_then(Value::as_str)
        .unwrap_or(PROMPT);
    let mut request = untooled(prompt);
    if let Some((selected, _)) = selected {
        assert_eq!(selected.send_id(), send_id);
        let model = selected.model();
        request.model = ModelHandle::new(&model.provider, &model.model);
        request.variant = model.variant.clone();
    }
    let mut queued = queue::queued_send(
        submission,
        Some(send_id),
        &request,
        &Receipt {
            principal: sender.clone(),
            sent_by: sender,
            request_identity_digest: selected.and_then(|(_, digest)| digest.map(str::to_owned)),
            ..Receipt::default()
        },
        queue::Queued {
            written_at_ms: Some(1_700_000_000_000),
            ..Default::default()
        },
        None,
        &mut actor.parts,
    )
    .unwrap();
    if let Some((request, _)) = selected {
        queue::freeze_queued_tier(
            &mut queued,
            request.model().service_tier.map(|tier| tier.as_str()),
        )
        .unwrap();
        queued.delivery = Some("selected_turn".into());
        queued.replaces_send_id = Some(request.replaces().send_id.clone());
    }
    append(actor, &[Record::QueuedSend(queued)]).await;
}

async fn refuse_before_delivery(actor: &mut Actor, submission: &str, sender: BindPrincipal) {
    queue_send(actor, submission, OLD, Some(sender), None).await;
    append(
        actor,
        &[Record::Retraction(Retraction {
            submission_id: submission.into(),
            failure: None,
            ended: Some(QueueEnd {
                reason: json!({"kind": "catalog_withdrawn"}),
                at_ms: 1_700_000_000_001,
            }),
        })],
    )
    .await;
}

fn runs() -> Runs {
    Runs::new(&Shape::production(2), 0)
}

async fn begin(
    actor: &mut Actor,
    runs: &mut Runs,
    id: &str,
    fields: impl FnOnce(&mut Actor, &mut RunStart),
) {
    let mut opening = runs.start(id);
    let Record::RunStart(start) = &mut opening[0][0] else {
        panic!("a synthetic run must start with RunStart");
    };
    fields(actor, start);
    if let Some(submission) = &start.submission_id {
        let records = actor
            .session
            .find_id(IdKind::SubmissionId, submission)
            .await
            .unwrap();
        let [(_, Record::QueuedSend(send))] = &records[..] else {
            panic!("a synthetic queued run must start from one queued send");
        };
        let Record::Input(input) = &mut opening[1][0] else {
            panic!("a synthetic run must place an input");
        };
        input.message = send.input[0].clone().into();
        input.written_at_ms = send.written_at_ms;
    }
    for batch in opening {
        append(actor, &batch).await;
    }
}

async fn first_plan(actor: &mut Actor, runs: &mut Runs) -> broca_session_store::codec::Digest {
    let mut part = None;
    begin(actor, runs, "first", |actor, start| {
        let manifest = plan_manifest("first-plan", json!({"model": choice()}));
        let rest =
            broca_session_loop::run::manifest_parts(&manifest, &mut actor.parts, &mut start.setup)
                .unwrap();
        start.model = ModelHandle::new("fake", "fake");
        start.run_choices = Some(json!({"manifest": rest}));
        part = Some(
            start
                .setup
                .iter()
                .find(|ref_| ref_.kind == PartKind::Plan)
                .unwrap()
                .digest,
        );
    })
    .await;
    part.unwrap()
}

async fn finish(actor: &mut Actor, runs: &mut Runs, id: &str) {
    for batch in runs.finish(id, 1) {
        append(actor, &batch).await;
    }
}

async fn end_in_error(actor: &mut Actor, id: &str) {
    append(
        actor,
        &[Record::RunEnd(RunEnd {
            run_id: id.into(),
            reason: RunFinishReason::Error,
            usage: None,
            ts_ms: Some(1_700_000_008_000),
            retries_used: 0,
            interrupt_reason: None,
            error: Some(json!({"class": "transient", "message": "Synthetic failure"}).into()),
        })],
    )
    .await;
}

async fn steer(
    actor: &mut Actor,
    runs: &mut Runs,
    run: &str,
    key: &str,
    sender: Option<BindPrincipal>,
) {
    let mut receipt = json!({"send_id": key});
    if let Some(sender) = sender {
        receipt["sent_by"] = json!(sender);
    }
    let seq = actor.session.next_seq();
    let placement = runs.steered(run, "synthetic steer", Some(seq));
    let Record::Input(input) = &placement[0] else {
        panic!("a synthetic steer must place an input");
    };
    append(
        actor,
        &[Record::Steer(Steer {
            input: vec![input.message.as_ref().clone()],
            written_at_ms: input.written_at_ms,
            tags_v1: None,
            receipt: Some(receipt.into()),
            media: Vec::new(),
            message_marks: None,
            named_speaker: None,
            kept_notice: None,
        })],
    )
    .await;
    append(actor, &placement).await;
}

async fn refresh(actor: &mut Actor, generation: u64, senders: Value, selection: Option<Value>) {
    let mut plan = json!({"senders": senders});
    if let Some(model) = &selection {
        plan["model"] = model.clone();
    }
    let manifest = plan_manifest("refreshed-plan", plan);
    let mut setup = Vec::new();
    let manifest =
        broca_session_loop::run::manifest_parts(&manifest, &mut actor.parts, &mut setup).unwrap();
    let run_in_progress = actor.session.operations().run.is_some();
    append(
        actor,
        &[Record::SessionRefresh(SessionRefresh {
            generation,
            policy: "immediately".into(),
            run_in_progress,
            applies_from_next_run: true,
            setup,
            manifest,
            selection,
            refetch: Vec::new(),
            system_note: None,
            accepted_at_ms: None,
            model_timing: None,
        })],
    )
    .await;
}

fn assert_refusal(decision: Decision, expected: Refusal) {
    match decision {
        Decision::Refused(actual) => assert_eq!(actual, expected),
        other => panic!("expected {expected:?}; got {other:?}"),
    }
}

fn assert_fresh(decision: Decision, request: &Request) {
    assert!(
        matches!(&decision, Decision::Fresh(digest) if *digest == selected_turn_identity_digest(request)),
        "expected Fresh for {}, got {decision:?}",
        request.send_id()
    );
}
