use super::*;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use broca_core::{provider::StubProvider, OutputEvent};
use broca_module::{
    executor::{RunExecutor, StoreRunEnd, StoreRunError, StoreRunJob, StoreRunMode},
    store_actor::StoreActor,
};
use broca_protocol::{BindPrincipal, Message, PauseReason, RunFinishReason, SubmissionRequest};
use broca_session_loop::{
    account_move::{AccountContinue, Answer, Wall},
    admit::admission,
    durable::{self, SetupParts},
    parts::{DeploymentParts, SetupSource, SharedParts},
    queue::{queued_send, Queued, Receipt},
    run::{self, LoopError, Seams},
    Writer,
};
use broca_session_store::{
    backend::LocalBackend,
    record::{Placement, RoutingAdmission, SpendLimitPause, SpendLimitQuestion},
    session::{NewInputMedia, SessionError},
};
use sha2::{Digest as _, Sha256};
use std::path::PathBuf;
use tokio::sync::mpsc;

#[path = "cross_layer/no_work.rs"]
mod no_work;
#[path = "cross_layer/writer.rs"]
mod writer;
use no_work::{NoWork, Refused};
use writer::StartWriter;

const SEND: &str = "fixture-send";
const PROVIDER: &str = "fixture-catalog-provider";
const MODEL: &str = "fixture-catalog-model";

type LocalSession = Session<LocalBackend>;

pub(super) struct LocalStore {
    root: PathBuf,
    addr: SessionAddr,
    triple: SessionTriple,
    key: DeploymentKey,
}

impl LocalStore {
    // A reopen must read from disk, not reuse an earlier backend's open files or head cache.
    fn backend(&self) -> LocalBackend {
        LocalBackend::for_state_root(self.root.join("sessions"), &self.root)
    }

    pub(super) async fn view(&self) -> SessionView<LocalBackend> {
        Session::view(self.backend(), self.addr.clone(), &self.triple, &self.key)
            .await
            .unwrap()
    }

    fn setup_parts(&self, cipher: Cipher) -> SetupParts<LocalBackend> {
        SetupParts {
            backend: self.backend(),
            key: self.key.setup_key_for(cipher).unwrap(),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Change {
    None,
    PauseRequest,
    TerminalRetries,
}

#[derive(Clone, Copy)]
struct Case {
    cipher: Cipher,
    replacement: bool,
    media: bool,
    held: bool,
    terminal: bool,
    change: Change,
}

impl Case {
    const BARE: Self = Self {
        cipher: Cipher::None,
        replacement: false,
        media: false,
        held: false,
        terminal: false,
        change: Change::None,
    };

    const REPLACEMENT: Self = Self {
        cipher: Cipher::XChaCha20Poly1305,
        replacement: true,
        media: true,
        held: true,
        ..Self::BARE
    };
}

struct Fixture {
    store: Arc<LocalStore>,
    bind: BindIdentity,
    run_id: String,
    submission: String,
    input: Vec<Message>,
    image: Option<Vec<u8>>,
}

impl Fixture {
    async fn seed(case: Case) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let root = broca_test_support::scratch_root().join(format!(
            "queued-spend-actor-{}",
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir(&root).unwrap();
        let bind = bind();
        let store = Arc::new(LocalStore {
            root,
            addr: SessionAddr("queued-spend-actor".into()),
            triple: SessionTriple {
                project_root: bind.project_root.to_str().unwrap().into(),
                harness: bind.harness.clone(),
                session: bind.session.clone(),
            },
            key: DeploymentKey::new(1, &[7; 32]).creating(case.cipher),
        });
        let mut session = Session::create(
            store.backend(),
            store.addr.clone(),
            store.triple.clone(),
            &store.key,
            false,
        )
        .await
        .unwrap();
        let run_id = if case.replacement {
            "r".repeat(128)
        } else {
            RUN.into()
        };
        let submission = format!("sub-{run_id}");
        let image = case.media.then(|| {
            STANDARD.decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==").unwrap()
        });
        let mut blocks = vec![json!({"type":"text", "text":"original queued message"})];
        if let Some(bytes) = &image {
            blocks.push(json!({
                "type":"media", "kind":"image", "mime":"image/png",
                "byte_size":bytes.len(), "sha256":format!("{:x}", Sha256::digest(bytes)),
                "width":1, "height":1,
            }));
        }
        let request: SubmissionRequest = serde_json::from_value(json!({
            "model":{"provider_module_id":PROVIDER, "model_id":MODEL},
            "input":[{"role":"user", "content":blocks}], "tools":[],
        }))
        .unwrap();
        let mut parts = SharedParts::new(Box::new(DeploymentParts::default()));
        let mut send = queued_send(
            &submission,
            Some(SEND),
            &request,
            &Receipt {
                principal: Some(BindPrincipal::Reserved {
                    module_id: "fixture-sender".into(),
                }),
                ..Receipt::default()
            },
            Queued::default(),
            None,
            &mut parts,
        )
        .unwrap();
        assert!(!send.setup.is_empty());
        send.wait_for_account = Some(true);
        durable::store_unstored(&mut parts, Some(&store.setup_parts(case.cipher)))
            .await
            .unwrap();
        let records = [Record::QueuedSend(send)];
        if let Some(bytes) = &image {
            session
                .append_input_media(
                    &records,
                    vec![NewInputMedia {
                        record: 0,
                        message: 0,
                        block: 1,
                        part: None,
                        bytes: bytes.clone(),
                    }],
                    true,
                )
                .await
                .unwrap();
        } else {
            session.append(&records, true).await.unwrap();
        }
        session.close().await.unwrap();
        Self {
            store,
            bind,
            run_id,
            submission,
            input: request.input,
            image,
        }
    }

    async fn reopen(&self) -> LocalSession {
        Session::load(
            self.store.backend(),
            self.store.addr.clone(),
            &self.store.triple,
            &self.store.key,
        )
        .await
        .unwrap()
    }

    fn serve(
        &self,
        case: Case,
        session: LocalSession,
        executor: Arc<Executor>,
    ) -> StoreActor<LocalBackend> {
        StoreActor::new(
            self.bind.clone(),
            session,
            executor,
            Box::new(self.stored_parts(case.cipher)),
        )
        .with_storage(self.store.setup_parts(case.cipher))
    }

    fn stored_parts(&self, cipher: Cipher) -> DeploymentParts {
        let SetupParts { backend, key } = self.store.setup_parts(cipher);
        DeploymentParts::stored(Arc::new(SetupSource { backend, key }))
    }
}

struct Executor {
    case: Case,
    router: Arc<Router>,
    plane: Arc<SubcToolPlane>,
    client: RoutingClient,
    listing: ListingCache,
    observed: Mutex<Option<oneshot::Sender<Observation>>>,
}

struct Observation {
    question: AccountQuestion,
    id: String,
    first: u64,
    last: u64,
}

#[async_trait::async_trait]
impl RunExecutor for Executor {
    fn admits_replay_aware_sends(&self) -> bool {
        true
    }

    async fn execute_on_store(
        &self,
        mut job: StoreRunJob,
        _: mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        let observed = self
            .observed
            .lock()
            .unwrap()
            .take()
            .expect("only the reopened queued send should run");
        assert_eq!(job.mode, StoreRunMode::Fresh);
        assert_eq!(job.req.send_id.as_deref(), Some(SEND));
        let bind = job.req.session.clone();
        let submission = job.req.submission_id.as_ref().unwrap().0.clone();
        let run_id = job.req.run_id.0.clone();
        assert_eq!(submission, self.router.submission);
        let clock = broca_core::clock::Clock::default();
        let now_ms = || clock.now_ms();
        let provider = StubProvider::new(vec![]).with_render_config(json!({}));
        let admission = admission(
            &mut job.req,
            &job.control,
            &provider,
            job.writer.operations(),
            Some(now_ms()),
        )
        .unwrap();
        let wire_mode = admission
            .render_config
            .get("wire_mode")
            .and_then(Value::as_str)
            .is_some();

        let models: &[_] = if self.case.replacement {
            &[MODEL, "fixture-model-b", MODEL]
        } else {
            &[MODEL]
        };
        let mut ids = Vec::new();
        let mut latest = None;
        for (index, model) in models.iter().enumerate() {
            let mut fresh = proposal(|p| {
                p["admission_id"] = json!(run_id);
                p["model"] = json!(model);
                p["affinity_model"] = json!(model);
                p.as_object_mut().unwrap().remove("card");
            });
            fresh.model = (*model).into();
            let mut question = inputs(&bind, fresh);
            question.submission_id = &submission;
            question.run_id = &run_id;
            question.wire_mode_present = wire_mode;
            question.indications.person_changed_choice = index != 0;
            let (arrived, reply) = self.router.ask_reply.hold_next();
            let (result, ()) = tokio::join!(
                exchange_queued_account(QueuedExchangeContext {
                    client: &self.client,
                    plane: &self.plane,
                    writer: &mut job.writer,
                    question,
                    listing: &self.listing,
                    catalog_serves: &|_| false,
                    deadline: Instant::now() + ADMISSION_BUDGET,
                }),
                async {
                    broca_test_support::wait_for(
                        "durable account question",
                        async { arrived.await.unwrap() },
                        || "routing did not see the saved request".into(),
                    )
                    .await;
                    self.router.wait_for_releases(index).await;
                    assert!(reply.send(AskReply::SpendingRefused).is_ok());
                },
            );
            let question = result.question.expect("routing answered a saved question");
            let id = question
                .validated(&submission, wire_mode)
                .unwrap()
                .admission
                .params
                .admission_id;
            assert_eq!(id == run_id, index == 0);
            assert!(!ids.contains(&id));
            assert_eq!(
                self.router.pending_question(job.writer.operations()),
                &question
            );
            ids.push(id);
            let QueuedExchangeOutcome::SpendingRefused { proof, .. } = result.outcome else {
                panic!(
                    "expected a checked spending refusal, got {:?}",
                    result.outcome
                );
            };
            latest = Some((question, proof));
        }
        let (question, proof) = latest.unwrap();
        let id = ids.last().unwrap().clone();
        if self.case.replacement {
            assert!(broca_records::admission_id::is_of_run(&id, &run_id));
            assert!(
                !id.starts_with(&run_id),
                "the replacement ID must shorten the run ID"
            );
        }
        let probes_before = self.routing_probes();
        let (pause, evidence, check) = proof.prepare(wire_mode).unwrap();
        job.writer.guard_queued_start(check).unwrap();
        let accounts = Refused(pause, evidence);
        let seams = Seams {
            provider: &provider,
            tools: &NoWork,
            bind,
            out: None,
            ordered: None,
            cancel: Default::default(),
            stop: Default::default(),
            accepting_drain: None,
            held: None,
            approval: &NoWork,
            hook_plane: None,
            now_ms: &now_ms,
            session_address: None,
            compaction_plane: None,
            compaction_session: None,
            compaction_changes: false,
            keep_warm: None,
            shutdown_seal: None,
            account_reports: None,
            max_same_account_wait: Default::default(),
            auth_selection: None,
            step_progress: None,
            model_call_ready: None,
            pause_for_auth_at_start: None,
            account_continue: Some(&accounts),
            steer_yields: None,
        };
        if self.case.terminal {
            seams.cancel.cancel();
        }

        let before = job.writer.open_log_records().await.unwrap();
        let first = job.writer.next_seq();
        let head = job.writer.durable_head();
        assert!(head.load(Ordering::Acquire) < first);
        let mut writer = StartWriter::new(&mut job.writer, self.case);
        let result = run::run(&mut writer, &mut *job.parts, admission, &seams).await;
        let (written_first, last) = writer
            .attempted
            .expect("the loop must submit one start batch");
        assert_eq!(written_first, first);
        assert!(provider.calls().is_empty());
        if self.case.change == Change::None {
            let finished = result.as_ref().unwrap();
            if self.case.terminal {
                assert_eq!(finished.reason, RunFinishReason::Cancelled);
                assert_eq!(finished.paused, None);
            } else {
                assert_eq!(finished.paused, Some(PauseReason::SpendLimit));
            }
            assert_eq!(
                head.load(Ordering::Acquire),
                last,
                "the start and close must already be synced"
            );
            assert!(job.writer.operations().queue.is_empty());
        } else {
            assert!(
                matches!(
                    result,
                    Err(LoopError::Session(SessionError::StartedTooLate))
                ),
                "the actor must refuse before store preflight: {result:?}"
            );
            assert_eq!(job.writer.next_seq(), first);
            assert!(head.load(Ordering::Acquire) < first);
            assert_eq!(job.writer.open_log_records().await.unwrap(), before);
            self.router
                .store
                .with_operations(|pending| {
                    assert!(pending.run.is_none());
                    assert_eq!(pending.queue.len(), 1);
                    assert_eq!(pending.queue[0].send_id.as_deref(), Some(SEND));
                    assert_eq!(self.router.pending_question(pending), &question);
                })
                .await;
        }
        self.assert_routing_requests(&ids);
        assert_eq!(self.routing_probes(), probes_before);
        assert!(observed
            .send(Observation {
                question,
                id,
                first,
                last
            })
            .is_ok());
        StoreRunEnd {
            parts: job.parts,
            result: result.map_err(StoreRunError::Loop),
        }
    }
}

impl Executor {
    fn routing_probes(&self) -> (usize, usize) {
        (
            self.router.card_calls.load(Ordering::SeqCst),
            self.router.tier_calls.load(Ordering::SeqCst),
        )
    }

    fn assert_routing_requests(&self, ids: &[String]) {
        let asked: Vec<_> = self
            .router
            .ask_bodies()
            .into_iter()
            .map(|body| {
                let rpc: Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(rpc["method"], ACCOUNT_FOR_OP);
                rpc["params"]["admission_id"].as_str().unwrap().to_owned()
            })
            .collect();
        assert_eq!(asked, ids);
        let mut released = self.router.released_ids();
        released.sort_unstable();
        let mut replaced = ids[..ids.len() - 1].to_vec();
        replaced.sort_unstable();
        assert_eq!(released, replaced);
        assert_eq!(
            self.router.request_calls.load(Ordering::SeqCst),
            ids.len() + replaced.len()
        );
    }
}

async fn run_case(case: Case) {
    let fixture = Fixture::seed(case).await;
    let (observed, receive) = oneshot::channel();
    let router = Arc::new(Router::with_view(
        DurableView::Local(fixture.store.clone()),
        fixture.submission.clone(),
        None,
    ));
    let client = RoutingClient::new(router.clone(), Default::default());
    let listing = ListingCache::default();
    listing.store(super::listing(AuthMethod::Oauth, &[A, B, C]));
    let (plane, stand_in) = stand_in_plane().await;
    let actor = fixture.serve(
        case,
        fixture.reopen().await,
        Arc::new(Executor {
            case,
            router,
            client,
            listing,
            plane,
            observed: Mutex::new(Some(observed)),
        }),
    );
    let (commands, inbox) = mpsc::unbounded_channel();
    let (mut session, observation) = broca_test_support::wait_for(
        "reopened actor executes the queued send and closes",
        async {
            tokio::join!(Box::pin(actor.serve(inbox)), async {
                let observation = receive
                    .await
                    .expect("executor dropped the start observation");
                drop(commands);
                observation
            })
        },
        || "the actor did not report the start append and stop".into(),
    )
    .await;
    stand_in.abort();

    if case.change == Change::None {
        session
            .seal(None, broca_core::clock::Clock::default().now_ms())
            .await
            .unwrap();
        session.close().await.unwrap();
        session = fixture.reopen().await;
        assert_reopened(&fixture, &session, case, observation).await;
    }
    session.close().await.unwrap();
    broca_test_support::remove_rig_dir(&fixture.store.root);
}

async fn assert_reopened(
    fixture: &Fixture,
    session: &LocalSession,
    case: Case,
    observation: Observation,
) {
    assert_eq!(session.head().cipher(), case.cipher);
    assert!(
        session.head().ledger_dir.is_some(),
        "the read must include sealed history"
    );
    assert!(session.operations.queue.is_empty());
    let records = session.records_from(0).await.unwrap();
    let starts: Vec<_> = records
        .iter()
        .filter_map(|(seq, record)| match record {
            Record::RunStart(start) => Some((*seq, start)),
            _ => None,
        })
        .collect();
    let [(start_seq, start)] = starts.as_slice() else {
        panic!("expected one durable start")
    };
    assert!(*start_seq >= observation.first);
    assert_eq!(start.run_id, fixture.run_id);
    assert_eq!(
        start.submission_id.as_deref(),
        Some(fixture.submission.as_str())
    );
    assert_eq!(start.send_id.as_deref(), Some(SEND));
    assert!(start.auth_selection.is_none());

    let questions: Vec<_> = records
        .iter()
        .filter_map(|(seq, record)| match record {
            Record::QueuedAdmission(admission) => Some((*seq, admission.question.as_ref())),
            _ => None,
        })
        .collect();
    assert_eq!(questions.len(), if case.replacement { 3 } else { 1 });
    let (saved_seq, saved) = questions.last().unwrap();
    assert!(*saved_seq < observation.first);
    assert_eq!(*saved, &observation.question);

    let inputs: Vec<_> = records
        .iter()
        .filter_map(|(seq, record)| match record {
            Record::Input(input) => Some((*seq, input)),
            _ => None,
        })
        .collect();
    let [(input_seq, input)] = inputs.as_slice() else {
        panic!("expected the queued input once")
    };
    assert!(*input_seq > *start_seq && *input_seq < observation.last);
    assert_eq!(input.run_id, fixture.run_id);
    assert_eq!(input.placement, Placement::RunInput);
    assert_eq!(std::slice::from_ref(input.message.as_ref()), fixture.input);
    if let Some(bytes) = &fixture.image {
        assert_eq!(&session.input_media(input, 1, None).await.unwrap(), bytes);
    }

    let closes: Vec<_> = records
        .iter()
        .filter(|(_, record)| matches!(record, Record::Pause(_) | Record::RunEnd(_)))
        .collect();
    let [(seq, close)] = closes.as_slice() else {
        panic!("expected only one close")
    };
    assert_eq!(*seq, observation.last);
    let marker = start.queued_placement_id().unwrap();
    match (case.terminal, close) {
        (true, Record::RunEnd(end)) => {
            assert_eq!(marker, None);
            assert_eq!(end.run_id, fixture.run_id);
            assert_eq!(end.reason, RunFinishReason::Cancelled);
            assert_eq!(end.retries_used, 0);
        }
        (false, Record::Pause(pause)) => {
            assert_eq!(marker, case.replacement.then_some(observation.id.as_str()));
            assert_eq!(pause.run_id, fixture.run_id);
            assert_eq!(pause.reason, PauseReason::SpendLimit);
            let detail = pause.spend_limit.as_deref().unwrap();
            assert_eq!(detail.question, SpendLimitQuestion::RoutingAdmission);
            assert_eq!(detail.request_id, observation.id);
            let frozen = run::run_frozen_facts(start, &fixture.stored_parts(case.cipher)).unwrap();
            let render = &frozen.frozen_render_config;
            let wire_mode = render["wire_mode"].is_string();
            let saved = saved
                .validated(&fixture.submission, wire_mode)
                .unwrap()
                .admission;
            let paused = pause
                .validated_routing_admission_for_start(start, render)
                .unwrap()
                .unwrap();
            assert_eq!(paused.params.admission_id, observation.id);
            assert_eq!(paused.params_json(), saved.params_json());
            assert_eq!(paused.auth_method, saved.auth_method);
            assert_eq!(
                paused.conversation_key_source,
                saved.conversation_key_source
            );
            assert_eq!(paused.pinned_credential_id, saved.pinned_credential_id);
            assert_eq!(paused.base_wire_model_id, saved.base_wire_model_id);
        }
        _ => panic!("the durable close differs from the loop's result"),
    }
}

#[tokio::test]
async fn bare_pause_is_synced_on_append_and_survives_seal() {
    run_case(Case::BARE).await;
}

#[tokio::test]
async fn third_question_is_synced_under_hold_with_the_original_input_media() {
    run_case(Case::REPLACEMENT).await;
}

#[tokio::test]
async fn actor_rejects_a_changed_pause_without_consuming_the_send() {
    run_case(Case {
        change: Change::PauseRequest,
        ..Case::BARE
    })
    .await;
}

#[tokio::test]
async fn actor_accepts_an_unstepped_cancel_but_rejects_claimed_retries() {
    let terminal = Case {
        terminal: true,
        ..Case::REPLACEMENT
    };
    run_case(terminal).await;
    run_case(Case {
        change: Change::TerminalRetries,
        ..terminal
    })
    .await;
}
