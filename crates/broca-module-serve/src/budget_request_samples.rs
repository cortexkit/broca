//! Capture the body bytes the budget client puts on its management route.

use super::scoped_account_routing::{scope_stamp, DaemonScopes, OWNER};
use super::{fresh_vault_root, install_test_catalog, store_session, supervised_broca_identity};
use crate::spend_budget::Client;
use broca_core::{Provider, RunRequest, StubProvider, StubToolPlane};
use broca_protocol::content::{AssistantMessage, ContentBlock, ToolCall};
use broca_protocol::spend_budget::{ReleaseReply, ReleaseRequest, Verdict, VerdictRequest};
use broca_protocol::{
    BindIdentity, BindPrincipal, FinishReason, MessageId, NormalizedEvent, PauseReason,
    ProviderControl, RunFinishReason, RunId, SessionScope, StepId, SubmissionId, ToolCallId, Usage,
};
use broca_records::record::AuthSelection;
use broca_session_loop::account_move::{AccountContinue, Answer, Wall};
use broca_session_loop::spend_limit::RunBudget;
use broca_session_loop::{MemoryParts, Seams};
use broca_session_store::record::Record;
use broca_subc::{CatalogEntry, SubcConnection};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use subc_control::{ClientControlRequest, ClientControlResponse};
use subc_protocol::manifest::CapabilityDeclarations;
use subc_protocol::scope::ScopeKind;
use subc_protocol::{Frame, FrameType, RouteTarget};
use subc_transport::connection_file::{ConnectionInfo, Endpoint, SCHEMA_VERSION};
use tokio::sync::{mpsc, oneshot};

const RUN: &str = "example-budget-run";
const FIRST_EXTENSION: &str = "example-budget-run:step-1";
const EXTENSION: &str = "example-budget-run:step-2";
const HOLD: &str = "example-hold";
const ALFONSO: &str = "example-alfonso";
const PROJECT: &str = "example-project";
const CREDENTIAL: &str = "example-api-key";
const OWNER_MODULE: &str = "example-budget-owner";
const NOW: u64 = 1_900_000_000_000;

struct Exchange {
    request: Vec<u8>,
    reply: Vec<u8>,
}

type Exchanges = Arc<Mutex<Vec<Exchange>>>;

async fn budget_socket(
    root: &Path,
) -> (Arc<SubcConnection>, Exchanges, tokio::task::JoinHandle<()>) {
    let path = root.join("budget-connection.json");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let key = vec![0x21; 32];
    let daemon_id = [0x35; 16];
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
            daemon_ver: "budget-sample-stand-in".into(),
        },
    )
    .unwrap();
    let exchanges = Exchanges::default();
    let seen = exchanges.clone();
    let task = tokio::spawn(async move {
        use subc_transport::{read_frame, write_frame};
        let (mut socket, _) = listener.accept().await.unwrap();
        subc_transport::authenticate_server(
            &mut socket,
            &key,
            &daemon_id,
            "budget-sample-stand-in",
            broca_test_support::STAND_IN_AUTH_DEADLINE,
        )
        .await
        .unwrap();
        let mut channel = 10;
        while let Some(frame) = read_frame(&mut socket).await.unwrap() {
            let (ty, response, done) = match (frame.header.channel, frame.header.ty) {
                (0, FrameType::Ping) => (FrameType::Pong, Vec::new(), false),
                (0, FrameType::Request) => {
                    let control: ClientControlRequest =
                        serde_json::from_slice(&frame.body).unwrap();
                    let response = match control {
                        ClientControlRequest::CatalogList { module_id } => {
                            assert!(module_id.is_none());
                            let module = CatalogEntry::new(OWNER_MODULE, vec![], vec![])
                                .with_capabilities(Some(CapabilityDeclarations {
                                    provides: vec!["budget/v1".into()],
                                    requires: vec![],
                                    must_never_reach: vec![],
                                }));
                            let mut answer = json!({
                                "op": "catalog.list", "generation": 1,
                                "modules": [module], "subc_ops": [],
                            });
                            answer["modules"][0]["state"] = json!("running");
                            answer
                        }
                        ClientControlRequest::RouteOpen {
                            target,
                            scope,
                            consumer_identity,
                            ..
                        } => {
                            assert_eq!(
                                target,
                                RouteTarget::ManagementSurface {
                                    module_id: OWNER_MODULE.into()
                                }
                            );
                            assert!(scope.is_none(), "the runner opens its own management route");
                            assert_eq!(consumer_identity, supervised_broca_identity());
                            channel += 1;
                            serde_json::to_value(ClientControlResponse::RouteOpen {
                                route_channel: channel,
                                route_epoch: 1,
                                request_window: None,
                                watch_window: None,
                            })
                            .unwrap()
                        }
                        other => panic!("unexpected daemon operation: {other:?}"),
                    };
                    (
                        FrameType::Response,
                        serde_json::to_vec(&response).unwrap(),
                        false,
                    )
                }
                (_, FrameType::Goodbye) => continue,
                (routed, FrameType::Request) if routed == channel => {
                    let (reply, done) = owner_reply(&frame.body);
                    seen.lock().unwrap().push(Exchange {
                        request: frame.body,
                        reply: reply.clone(),
                    });
                    (FrameType::Response, reply, done)
                }
                other => panic!("unexpected budget frame: {other:?}"),
            };
            let response = Frame::build(
                ty,
                frame.header.flags,
                frame.header.channel,
                frame.header.epoch,
                frame.header.corr,
                response,
            )
            .unwrap();
            write_frame(&mut socket, &response).await.unwrap();
            if done {
                break;
            }
        }
    });
    let conn = SubcConnection::connect_with_consumer_identity(&path, supervised_broca_identity())
        .await
        .unwrap();
    (Arc::new(conn), exchanges, task)
}

fn owner_reply(body: &[u8]) -> (Vec<u8>, bool) {
    let request: Value = serde_json::from_slice(body).unwrap();
    let params = request["params"].clone();
    let (answer, done) = match request["method"].as_str().unwrap() {
        "budget.verdict" => {
            let verdict: VerdictRequest = serde_json::from_value(params).unwrap();
            verdict.validate().unwrap();
            (
                json!({"result": Verdict::allow_with_hold(HOLD, NOW + 600_000)}),
                false,
            )
        }
        "budget.release" => {
            let release: ReleaseRequest = serde_json::from_value(params).unwrap();
            assert_eq!(release.hold_id, HOLD);
            (json!({"result": ReleaseReply::new(true)}), true)
        }
        method => panic!("unexpected budget method: {method}"),
    };
    (serde_json::to_vec(&answer).unwrap(), done)
}

struct Model {
    scripted: StubProvider,
    before_send: Mutex<Option<oneshot::Sender<()>>>,
    sent: Arc<Mutex<Vec<StepId>>>,
}

#[async_trait::async_trait]
impl Provider for Model {
    async fn step(
        &self,
        step: StepId,
        opts: &broca_protocol::request::CallOptions,
    ) -> mpsc::Receiver<NormalizedEvent> {
        if step == StepId(2) {
            let cut = self.before_send.lock().unwrap().take();
            if let Some(cut) = cut {
                cut.send(()).unwrap();
                return std::future::pending().await;
            }
        }
        self.sent.lock().unwrap().push(step);
        self.scripted.step(step, opts).await
    }
}

fn step_reply(tool: bool) -> Vec<NormalizedEvent> {
    let (content, finish_reason) = if tool {
        (
            ContentBlock::ToolCall(ToolCall {
                tool_call_id: ToolCallId("example-call".into()),
                tool_name: "read".into(),
                input: json!({"path":"example.txt"}).into(),
                thought_signature: None,
                provider_state: None,
            }),
            FinishReason::ToolCalls,
        )
    } else {
        (
            ContentBlock::Text {
                text: "The sample run finished.".into(),
            },
            FinishReason::Stop,
        )
    };
    vec![
        NormalizedEvent::Control(ProviderControl::AssistantMessage {
            message: AssistantMessage {
                message_id: MessageId(
                    if tool {
                        "example-step-1"
                    } else {
                        "example-step-2"
                    }
                    .into(),
                ),
                content: vec![content],
            },
        }),
        NormalizedEvent::Control(ProviderControl::Finished {
            usage: Usage {
                input_tokens: Some(1_000),
                output_tokens: Some(20),
                ..Usage::default()
            },
            finish_reason,
            retries_used: 0,
        }),
    ]
}

struct Accounts(Arc<RunBudget>);

#[async_trait::async_trait]
impl AccountContinue<Model> for Accounts {
    async fn ask(&self, _: &Wall<'_>) -> Answer<Model> {
        unreachable!("both steps use the same sign-in")
    }

    fn adopted(&self, _: &AuthSelection) {}

    fn spend_budget(&self) -> Option<&RunBudget> {
        Some(&self.0)
    }
}

fn seams<'a>(
    provider: &'a Model,
    tools: &'a StubToolPlane,
    accounts: &'a Accounts,
    identity: &BindIdentity,
) -> Seams<'a, Model, StubToolPlane> {
    Seams {
        ordered: None,
        provider,
        tools,
        bind: identity.clone(),
        out: None,
        cancel: Default::default(),
        stop: Default::default(),
        accepting_drain: None,
        held: None,
        approval: &broca_core::AllowAll,
        hook_plane: None,
        now_ms: &|| NOW,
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
        account_continue: Some(accounts),
        steer_yields: None,
    }
}

#[test]
fn budget_requests_replay_exact_wire_samples_after_a_dispatch_cut() {
    let _catalog = install_test_catalog();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(broca_test_support::wait_for(
            "capturing the budget requests across a run restart",
            Box::pin(capture_run()),
            || "the stand-in did not finish its wire exchange".into(),
        ));
}

async fn capture_run() {
    let root = fresh_vault_root("budget-request-samples");
    let (connection, exchanges, owner) = budget_socket(&root).await;
    let mut stamp = scope_stamp(
        "example-scope",
        ScopeKind::Head,
        json!({"agent_id": ALFONSO}),
    );
    stamp.project_id = Some(PROJECT.into());
    let mut session = store_session().await;
    let triple = session.head().triple.clone();
    let address = session.address().clone();
    let backend = *session.backend();
    let identity = BindIdentity::new(&triple.project_root, &triple.harness, &triple.session);
    let sample_client = || {
        Arc::new(Client::new(
            connection.clone(),
            BindIdentity::new(&root, "broca", "budget"),
            Arc::new(DaemonScopes(vec![stamp.clone()])),
            Arc::new(broca_module_serve::ChargeBasisTable::shipped_defaults()),
        ))
    };
    let mut request = RunRequest::from_submission(
        serde_json::from_value(json!({
            "model": {"provider_module_id": "openai", "model_id": "gpt-4.1"},
            "input": [{"role": "user", "content": [{"type":"text", "text":"Read the example and answer."}]}],
            "tools": [{"name":"read", "description":"Reads a file.", "input_schema": {"type":"object"}}],
            "policy_allowed": ["read"],
            "stop_when": [{"type": "step_count", "n": 2}],
        })).unwrap(),
        RunId(RUN.into()), identity.clone(), SubmissionId("example-submission".into()),
    );
    request.scope = Some(SessionScope {
        owner: BindPrincipal::Reserved {
            module_id: OWNER.into(),
        },
        scope_ref: stamp.scope_ref.clone(),
        scope_epoch: stamp.scope_epoch,
        flow_id: None,
        sender: None,
        agent_id: None,
        run_id: None,
        agent_id_frozen: false,
    });
    let control = broca_core::RunControl {
        auth_selection: Some(
            serde_json::from_value(json!({
                "credential_id": CREDENTIAL, "auth_method": "apikey",
            }))
            .unwrap(),
        ),
        ..Default::default()
    };
    let tools = StubToolPlane::new().with_canned_text("read", "The example.");
    let sent = Arc::new(Mutex::new(Vec::new()));
    let mut parts = MemoryParts::default();
    {
        let (before_send, cut_reached) = oneshot::channel();
        let provider = Model {
            scripted: StubProvider::new(vec![step_reply(true)]),
            before_send: Mutex::new(Some(before_send)),
            sent: sent.clone(),
        };
        let accounts = Accounts(Arc::new(RunBudget::new(sample_client(), identity.clone())));
        let seams = seams(&provider, &tools, &accounts, &identity);
        let admission = broca_session_loop::admit::admission(
            &mut request,
            &control,
            &provider,
            &session.operations,
            Some(NOW),
        )
        .unwrap();
        let mut run = Box::pin(broca_session_loop::run(
            &mut session,
            &mut parts,
            admission,
            &seams,
        ));
        tokio::select! {
            result = &mut run => panic!("the run ended before the cut: {result:?}"),
            reached = cut_reached => reached.unwrap(),
        }
        // Discard the unfinished run and its volatile reservation state without cancellation
        // or a terminal write. The second verdict was answered, but no second model call left.
    }
    assert_eq!(*sent.lock().unwrap(), [StepId(1)]);
    assert_eq!(exchanges.lock().unwrap().len(), 3);
    assert!(session
        .open_log_records()
        .await
        .unwrap()
        .iter()
        .any(|(_, record)| matches!(record, Record::BatchEnd(batch) if batch.run_id == RUN)));
    drop(session);

    let mut session = broca_session_store::session::Session::load(
        backend,
        address,
        &triple,
        &broca_session_store::keys::DeploymentKey::new(1, &[7; 32]),
    )
    .await
    .unwrap();
    let provider = Model {
        scripted: StubProvider::new(vec![step_reply(false)]),
        before_send: Mutex::new(None),
        sent: sent.clone(),
    };
    let accounts = Accounts(Arc::new(RunBudget::new(sample_client(), identity.clone())));
    let seams = seams(&provider, &tools, &accounts, &identity);
    let sealed = Box::pin(broca_session_loop::seal(
        &mut session,
        &parts,
        &seams,
        broca_core::seal::SealCause::CrashOrphan,
    ))
    .await
    .unwrap();
    assert_eq!(sealed.paused, Some(PauseReason::Restart));
    let finished = Box::pin(broca_session_loop::resume(&mut session, &parts, &seams))
        .await
        .unwrap();
    assert!(matches!(
        finished.reason,
        RunFinishReason::Completed | RunFinishReason::MaxSteps
    ));
    assert!(finished.paused.is_none());
    assert_eq!(*sent.lock().unwrap(), [StepId(1), StepId(2)]);
    let records = session.open_log_records().await.unwrap();
    let end = records
        .iter()
        .find_map(|(_, record)| match record {
            Record::RunEnd(end) => Some(end),
            _ => None,
        })
        .expect("the resumed run wrote its terminal");
    assert_eq!(end.run_id, RUN);
    // The store actor calls this release helper once its RunEnd is durable.
    accounts.0.release(&end.run_id, || async { Ok(None) }).await;
    owner.await.unwrap();
    validate_and_write(&exchanges.lock().unwrap());
    std::fs::remove_dir_all(root).unwrap();
}

fn validate_and_write(exchanges: &[Exchange]) {
    assert_eq!(exchanges.len(), 6);
    for (index, (id, hold)) in [
        (RUN, None),
        (FIRST_EXTENSION, Some(HOLD)),
        (EXTENSION, Some(HOLD)),
        (RUN, None),
        (EXTENSION, Some(HOLD)),
    ]
    .into_iter()
    .enumerate()
    {
        let body: Value = serde_json::from_slice(&exchanges[index].request).unwrap();
        assert_eq!(body["method"], "budget.verdict");
        let request: VerdictRequest = serde_json::from_value(body["params"].clone()).unwrap();
        assert_eq!(request.request_id, id);
        assert_eq!(request.kind, broca_protocol::spend_budget::Kind::Model);
        assert_eq!(request.hold_id.as_deref(), hold);
        assert_eq!(request.agent_id.as_deref(), Some(ALFONSO));
        assert_eq!(request.project_id.as_deref(), Some(PROJECT));
        assert_eq!(request.credential_id.as_deref(), Some(CREDENTIAL));
        if hold.is_none() {
            assert_eq!(
                request.est_cost_nanos, 0,
                "opening or recovering a hold doesn't add a reservation"
            );
        } else {
            assert!(
                request.est_cost_nanos > 0,
                "the priced fixture must have a nonzero estimate"
            );
        }
    }
    assert_eq!(exchanges[2].request, exchanges[4].request);
    let release: Value = serde_json::from_slice(&exchanges[5].request).unwrap();
    assert_eq!(
        release,
        json!({"method":"budget.release", "params":{"hold_id":HOLD}})
    );

    let Some(dir) = std::env::var_os("BROCA_BUDGET_REQUEST_SAMPLE_DIR") else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut sums = String::new();
    for (name, exchange) in [
        "01-open-hold",
        "02-step-one-extension",
        "03-step-two-extension",
        "04-recover-hold",
        "05-step-two-retry",
        "06-release",
    ]
    .into_iter()
    .zip(exchanges)
    {
        for (kind, body) in [("reply", &exchange.reply), ("request", &exchange.request)] {
            use std::fmt::Write as _;
            let file = format!("{name}.{kind}.json");
            std::fs::write(dir.join(&file), body).unwrap();
            writeln!(sums, "{:x}  {file}", Sha256::digest(body)).unwrap();
        }
    }
    std::fs::write(dir.join("SHA256SUMS"), sums).unwrap();
}

struct ScopeAnswer(Result<broca_subc::DescribedScope, String>);

#[async_trait::async_trait]
impl broca_subc::ScopeDescriber for ScopeAnswer {
    async fn describe(
        &self,
        _: &subc_protocol::Principal,
        _: &str,
    ) -> Result<broca_subc::DescribedScope, String> {
        self.0.clone()
    }
}

fn scope_answer(stamp: Option<subc_protocol::scope::ScopeStamp>) -> ScopeAnswer {
    ScopeAnswer(Ok(broca_subc::DescribedScope {
        status: subc_protocol::scope::ScopeStatus::Live,
        scope_epoch: stamp.as_ref().map(|stamp| stamp.scope_epoch),
        stamp,
        owner_synced: true,
        owner_configured: true,
    }))
}

async fn audit_attribution(
    label: &str,
    scope_answer: impl broca_subc::ScopeDescriber + 'static,
    expected_project: Option<&str>,
    describe_entered: Option<Arc<tokio::sync::Notify>>,
) {
    use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, Question};
    let root = fresh_vault_root(label);
    let (connection, exchanges, owner) = budget_socket(&root).await;
    let frozen = scope_stamp(
        "scope-audit",
        ScopeKind::Head,
        json!({"agent_id": "original-agent"}),
    );
    let scope = SessionScope {
        owner: BindPrincipal::Reserved {
            module_id: OWNER.into(),
        },
        scope_ref: frozen.scope_ref,
        scope_epoch: frozen.scope_epoch,
        flow_id: None,
        sender: None,
        agent_id: Some("original-agent".into()),
        run_id: None,
        agent_id_frozen: true,
    };
    let identity = BindIdentity::new(&root, "broca", "scope-audit-session");
    let client = Client::new(
        connection,
        identity.clone(),
        Arc::new(scope_answer),
        Arc::new(broca_module_serve::ChargeBasisTable::shipped_defaults()),
    );
    let log = broca_test_support::LogCapture::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let verdict = log.scope_future(client.verdict(
        &identity,
        Some(&scope),
        VerdictRequest::new(RUN, broca_protocol::spend_budget::Kind::Model, 0),
        Question::Dispatch,
        deadline,
    ));
    tokio::pin!(verdict);
    if let Some(entered) = describe_entered {
        tokio::select! {
            () = entered.notified() => {},
            _ = &mut verdict => panic!("the verdict ended before the scope describe"),
        }
        // Expire the scope lookup's allotted time while leaving time for the budget owner.
        tokio::time::pause();
        tokio::time::advance(
            deadline.saturating_duration_since(tokio::time::Instant::now()) * 3 / 4,
        )
        .await;
        tokio::time::resume();
    }
    let answer = verdict.await;
    client.release(RUN, HOLD.into()).await;
    owner.await.unwrap();
    std::fs::remove_dir_all(root).unwrap();
    assert!(
        matches!(answer, BudgetReply::Answer(Verdict::Allow { .. })),
        "the owner must still check overall/sign-in limits"
    );
    let requests = exchanges.lock().unwrap();
    let request: Value = serde_json::from_slice(&requests[0].request).unwrap();
    assert!(request["params"].get("agent_id").is_none());
    assert_eq!(request["params"]["project_id"].as_str(), expected_project);
    let events = log.events();
    assert!(events
        .iter()
        .any(|entry| entry.level == tracing::Level::WARN
            && entry
                .fields
                .get("session")
                .is_some_and(|session| session == "scope-audit-session")));
    assert!(!events
        .iter()
        .any(|entry| entry.message() == "budget owner unavailable"));
}

#[tokio::test]
async fn spend_limit_audit_failed_scope_describe_still_calls_the_budget_owner() {
    audit_attribution(
        "describe-failed",
        ScopeAnswer(Err("daemon describe failed".into())),
        None,
        None,
    )
    .await;
}

#[tokio::test]
async fn spend_limit_audit_unconfirmed_scope_still_calls_budget_without_attribution() {
    audit_attribution("describe-no-stamp", scope_answer(None), None, None).await;
}

#[tokio::test]
async fn spend_limit_audit_rebound_agent_is_not_charged_for_the_original_session() {
    let mut stamp = scope_stamp(
        "scope-audit",
        ScopeKind::Head,
        json!({"agent_id":"another-agent"}),
    );
    stamp.project_id = Some(PROJECT.into());
    audit_attribution(
        "scope-rebound",
        scope_answer(Some(stamp)),
        Some(PROJECT),
        None,
    )
    .await;
}

struct HungDescribe(Arc<tokio::sync::Notify>);

#[async_trait::async_trait]
impl broca_subc::ScopeDescriber for HungDescribe {
    async fn describe(
        &self,
        _: &subc_protocol::Principal,
        _: &str,
    ) -> Result<broca_subc::DescribedScope, String> {
        self.0.notify_one();
        std::future::pending().await
    }
}

#[tokio::test]
async fn spend_limit_recheck_audit_hung_describe_logs_attribution_failure_not_owner_outage() {
    let entered = Arc::new(tokio::sync::Notify::new());
    audit_attribution(
        "describe-hung",
        HungDescribe(entered.clone()),
        None,
        Some(entered),
    )
    .await;
}
