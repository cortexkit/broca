//! A run moves to another provider account when the provider refuses a step because the run's
//! account has spent its usage window (a quota wall), and routing offers another account.
//!
//! Every test runs the real loop on a real session in memory. The provider is scripted per
//! account, and the executor's side of a move (`AccountContinue`) is scripted too: it answers
//! with the offer, hold or refusal a test names, and hands over the provider of the account it
//! offers. A writer wrapped around the session logs every append with its barrier, and the
//! providers log every request into the same log, so a test can read the order in which records
//! became durable and requests went out.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use broca_core::provider::{AcceptedSendEvidence, Provider, StepRuntime};
use broca_core::stub_plane::StubToolPlane;
use broca_protocol::content::{AssistantMessage, ContentBlock, FinishReason, ToolCall};
use broca_protocol::error::{AccountContinueAnswer, AccountLimitWindow, ProviderError};
use broca_protocol::provider::{
    AccountLimitDisposition, AttemptAccountLimit, AttemptAccountObservation, AttemptOutcome,
};
use broca_protocol::request::CallOptions;
use broca_protocol::{
    BindIdentity, MessageId, ModelAttempt, NormalizedEvent, ProviderControl, RunFinishReason,
    RunId, StepId, SubmissionRequest, ToolCallId, Usage,
};
use broca_session_loop::account_move::{AccountContinue, Answer, Move, Refusal, Wall};
use broca_session_loop::parts::MemoryParts;
use broca_session_loop::run::{AccountReports, Seams};
use broca_session_loop::writer::{SendRecords, Writer};
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::fold::conversation::Conversation;
use broca_session_store::fold::operations::Operations;
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::Record;
use broca_session_store::session::{Session, SessionError};
use serde_json::{json, Value};
use tokio::sync::mpsc;

#[path = "account_move/paid.rs"]
mod paid;
#[path = "account_move/saved_reset.rs"]
mod saved_reset;

/// The time every test runs at.
const NOW: u64 = 1_000_000;
/// How long the offers in these tests are reserved for: a minute.
const OFFER_VALID_MS: u64 = 60_000;
const RUN: &str = "moving-run";

fn bind() -> BindIdentity {
    BindIdentity::new("/project", "account-move", "s1")
}

async fn session(backend: &MemoryBackend) -> Session<&MemoryBackend> {
    Session::create(
        backend,
        SessionAddr("0123456789abcdef".into()),
        SessionTriple {
            project_root: "/project".into(),
            harness: "account-move".into(),
            session: "s1".into(),
        },
        &DeploymentKey::new(1, &[7; 32]),
        false,
    )
    .await
    .unwrap()
}

/// The provider account a request on `account` names. An API key, here a name that begins with
/// "key", names none.
fn named(account: &str) -> Option<String> {
    (!account.starts_with("key")).then(|| account.into())
}

/// The selection routing gave the run for `account`, under the decision `decision`.
fn routed(account: &str, decision: &str) -> broca_records::record::AuthSelection {
    let named = named(account);
    serde_json::from_value(json!({
        "credential_id": format!("cred-{account}"),
        "account_ref": named,
        "resolved_credential_id": format!("cred-{account}"),
        "auth_method": if named.is_some() { "oauth" } else { "apikey" },
        "account_decision": {
            "path": "routed",
            "admission_id": RUN,
            "decision_id": decision,
            "conversation_key": "broca-session:conversation",
        },
    }))
    .unwrap()
}

/// The render config of a run on `account`: a persona that names it, as the Claude
/// subscription route's does.
fn render_config(account: &str) -> Value {
    json!({"claude_code_persona": {"account_uuid": account}})
}

/// What one account's provider answers for a step.
#[derive(Clone)]
enum Reply {
    Auth,
    /// The model calls `read`.
    Tool,
    /// The model answers in text.
    Answer,
    /// A quota wall on `window` that resets at `resets_at_ms`.
    Wall {
        window: &'static str,
        resets_at_ms: u64,
    },
    /// The account has no credit left.
    Credit,
    Prepaid {
        partial: bool,
    },
}

/// A request a provider was asked to send.
#[derive(Clone)]
struct Sent {
    account: String,
    step: u64,
    first_attempt: u32,
    opts: CallOptions,
}

/// The order of what became durable and what was sent.
type Log = Arc<Mutex<Vec<String>>>;

/// One account's provider.
struct Account {
    name: String,
    replies: Mutex<VecDeque<Reply>>,
    sent: Arc<Mutex<Vec<Sent>>>,
    log: Log,
    render_config: Value,
    /// When the account last accepted a request, which a timed pause on it weighs.
    accepted_at_ms: Option<u64>,
    /// What the loop told the provider about accepted requests, by account or API key.
    evidence: Mutex<HashMap<String, AcceptedSendEvidence>>,
    /// The output caps the provider allows, which let the loop lower a step's cap.
    output_limits: Option<broca_core::output_reservation::OutputLimits>,
}

impl Account {
    fn new(name: &str, replies: Vec<Reply>, sent: &Arc<Mutex<Vec<Sent>>>, log: &Log) -> Self {
        Self {
            name: name.into(),
            replies: Mutex::new(replies.into()),
            sent: Arc::clone(sent),
            log: Arc::clone(log),
            render_config: render_config(name),
            accepted_at_ms: None,
            evidence: Default::default(),
            output_limits: None,
        }
    }
}

fn attempt(ordinal: u32, account: &str, failed: Option<AttemptAccountLimit>) -> ModelAttempt {
    let refused = failed.is_some();
    ModelAttempt {
        attempt: ordinal,
        request_body_len: 10,
        request_body_sha256: "0".repeat(64),
        http_status: Some(if refused { 429 } else { 200 }),
        content_type: None,
        response_body_len: 0,
        response_body_sha256: "0".repeat(64),
        response_body_cap: None,
        outcome: if refused {
            AttemptOutcome::HttpError
        } else {
            AttemptOutcome::Complete
        },
        ts_ms: NOW,
        content_progress: Default::default(),
        sent_at_ms: Some(NOW),
        transport: None,
        websocket_request: None,
        cache_evidence: None,
        websocket_close_code: None,
        input_transformations: None,
        input_transformations_unmeasured: false,
        credential_refresh: None,
        served_account_ref: named(account),
        stopped_usage: None,
        tier_observation: None,
        account_observation: Box::new(AttemptAccountObservation {
            failure_received_at_ms: None,
            ratelimit_headers: Default::default(),
            limit: failed,
            model_retired: None,
            empty_balance_proof: None,
        }),
    }
}

fn message(step: u64, tool: bool) -> AssistantMessage {
    let mut content = vec![ContentBlock::Text {
        text: format!("step {step}").into(),
    }];
    if tool {
        content.push(ContentBlock::ToolCall(ToolCall {
            thought_signature: None,
            provider_state: None,
            tool_call_id: ToolCallId(format!("call-{step}")),
            tool_name: "read".into(),
            input: json!({"path": "src/main.rs"}).into(),
        }));
    }
    AssistantMessage {
        message_id: MessageId(format!("m-{step}")),
        content,
    }
}

impl Account {
    fn events(&self, step: u64, first_attempt: u32, reply: Reply) -> Vec<NormalizedEvent> {
        let finished = |tool: bool| {
            vec![
                NormalizedEvent::Control(ProviderControl::AttemptFinished {
                    attempt: attempt(first_attempt, &self.name, None),
                }),
                NormalizedEvent::Control(ProviderControl::AssistantMessage {
                    message: message(step, tool),
                }),
                NormalizedEvent::Control(ProviderControl::Finished {
                    usage: Usage {
                        input_tokens: Some(1_000),
                        output_tokens: Some(10),
                        ..Usage::default()
                    },
                    finish_reason: if tool {
                        FinishReason::ToolCalls
                    } else {
                        FinishReason::Stop
                    },
                    retries_used: 0,
                }),
            ]
        };
        let refused = |window: AccountLimitWindow, resets_at_ms: Option<u64>, error: Value| {
            vec![
                NormalizedEvent::Control(ProviderControl::AttemptFinished {
                    attempt: attempt(
                        first_attempt,
                        &self.name,
                        Some(AttemptAccountLimit {
                            disposition: AccountLimitDisposition::ACCOUNT,
                            observed_at_ms: NOW - 10,
                            resets_at_ms,
                            resets_at_source: None,
                            limit_window: Some(window),
                        }),
                    ),
                }),
                NormalizedEvent::Control(ProviderControl::Error {
                    error: serde_json::from_value::<ProviderError>(error).unwrap(),
                    retries_used: 0,
                }),
            ]
        };
        match reply {
            Reply::Auth => vec![NormalizedEvent::Control(ProviderControl::Error {
                error: serde_json::from_value(json!({"class":"auth_required","provider_code":"needs_reauth","message":"vault needs sign-in"})).unwrap(),
                retries_used: 0,
            })],
            Reply::Tool => finished(true),
            Reply::Answer => finished(false),
            Reply::Wall {
                window,
                resets_at_ms,
            } => refused(
                window.into(),
                Some(resets_at_ms),
                json!({
                    "class": "transient",
                    "message": "the account's usage window is spent",
                    "status": 429,
                    "provider_code": "account_limit_exhausted",
                    "resets_at_ms": resets_at_ms,
                    "limit_window": window,
                }),
            ),
            Reply::Credit => refused(
                AccountLimitWindow::Credit,
                None,
                json!({
                    "class": "permanent",
                    "message": "the account has no credit left",
                    "status": 402,
                    "provider_code": "account_limit_exhausted",
                    "limit_window": "credit",
                }),
            ),
            Reply::Prepaid { partial } => {
                let mut failed = attempt(first_attempt, &self.name, None);
                failed.http_status = Some(400);
                failed.transport = Some("https".into());
                failed.outcome = AttemptOutcome::HttpError;
                failed.account_observation.failure_received_at_ms = Some(NOW);
                failed.account_observation.empty_balance_proof =
                    Some(broca_protocol::provider::EmptyBalanceProof::Anthropic);
                let mut events = Vec::new();
                if partial {
                    events.push(NormalizedEvent::Control(ProviderControl::AssistantMessage {
                        message: message(step, false),
                    }));
                }
                events.push(NormalizedEvent::Control(ProviderControl::AttemptFinished { attempt: failed }));
                events.push(NormalizedEvent::Control(ProviderControl::Error {
                    error: serde_json::from_value(json!({"class":"permanent","status":400,"provider_code":"billing_exhausted","message":"no prepaid credit"})).unwrap(),
                    retries_used: 0,
                }));
                events
            }
        }
    }
}

#[async_trait::async_trait]
impl Provider for Account {
    async fn step(&self, _step_id: StepId, _opts: &CallOptions) -> mpsc::Receiver<NormalizedEvent> {
        unreachable!("the loop calls step_with_runtime")
    }

    async fn step_with_runtime(
        &self,
        step_id: StepId,
        opts: Arc<CallOptions>,
        runtime: StepRuntime,
    ) -> mpsc::Receiver<NormalizedEvent> {
        self.log
            .lock()
            .unwrap()
            .push(format!("send {} step {}", self.name, step_id.0));
        self.sent.lock().unwrap().push(Sent {
            account: self.name.clone(),
            step: step_id.0,
            first_attempt: runtime.first_attempt,
            opts: (*opts).clone(),
        });
        let reply = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| panic!("{} has no reply for step {}", self.name, step_id.0));
        let (tx, rx) = mpsc::channel(16);
        for event in self.events(step_id.0, runtime.first_attempt, reply) {
            tx.send(event).await.unwrap();
        }
        rx
    }

    fn reports_attempt_evidence(&self) -> bool {
        true
    }

    fn render_config_blob(&self) -> Value {
        self.render_config.clone()
    }

    fn output_limits(&self) -> Option<broca_core::output_reservation::OutputLimits> {
        self.output_limits
    }

    fn seed_accepted_send(&self, account: &str, evidence: AcceptedSendEvidence) {
        let mut known = self.evidence.lock().unwrap();
        known.insert(account.into(), evidence);
    }

    fn accepted_send_evidence(&self, account: &str) -> AcceptedSendEvidence {
        let known = self.evidence.lock().unwrap();
        *known
            .get(account)
            .unwrap_or(&AcceptedSendEvidence::NotLoaded)
    }

    /// Of the accounts, only an API key is weighed by what the loop said about it.
    fn last_accepted_at_ms(&self, account: &str) -> Option<u64> {
        if named(&self.name).is_some() {
            return self.accepted_at_ms;
        }
        self.accepted_send_evidence(account).loaded_at_ms()?
    }

    fn bind_run_transport(&self, _session: &BindIdentity) {
        self.log.lock().unwrap().push(format!("bind {}", self.name));
    }

    fn close_run_transport(&self) {
        self.log
            .lock()
            .unwrap()
            .push(format!("close {}", self.name));
    }

    fn complete_run_transport(&self) {
        self.log
            .lock()
            .unwrap()
            .push(format!("complete {}", self.name));
    }
}

/// What the scripted routing answers, in turn.
enum Scripted {
    /// An offer of `account`, reserved until `valid_until_ms`. `persona` says whether the run's
    /// render config names the account, so the move refreezes it.
    Offer {
        account: &'static str,
        valid_until_ms: u64,
        persona: bool,
    },
    /// An offer whose selection names another account than the offer: what the executor's
    /// vault check refuses, checked here again by the loop.
    OfferNaming {
        account: &'static str,
        names: &'static str,
    },
    Hold(&'static str, Option<u64>),
    Refuse(&'static str),
    /// Routing has a saved reset used: ask again this long after now, by the test's clock.
    /// `refusal` says which of its two forms the answer has.
    AskAgain {
        in_ms: i64,
        refusal: bool,
    },
    /// No usable answer: routing unreachable, or not declaring the operation.
    Nothing,
    /// The runner is asked to stop while routing is asked, and routing never answers.
    StopWhileAsked(tokio_util::sync::CancellationToken),
    /// An offer of `account`, with the runner asked to stop just before the move is written.
    OfferThenStop(&'static str, tokio_util::sync::CancellationToken),
}

/// What a wall asked, as the executor saw it.
#[derive(Debug, Clone, PartialEq)]
struct Asked {
    credential_id: String,
    account: String,
    limit_window: String,
    resets_at_ms: Option<u64>,
    /// The predecessor the question names, which routing's continue request carries as
    /// `previous_decision_id`.
    decision_id: Option<String>,
    refused: Vec<String>,
    reask: bool,
    waited: u32,
    /// The step's phase as `run.status` shows it while the question is asked.
    phase: Option<String>,
    /// When it was asked, after the run began, by tokio's clock.
    after: std::time::Duration,
    attempt_seq: u64,
    /// Whether the question names the run as a head's turn.
    head_turn: bool,
}

/// The accounts `refusals` name, one for each refusal.
fn accounts(refusals: &[Refusal]) -> Vec<String> {
    refusals
        .iter()
        .map(|refusal| refusal.account.clone())
        .collect()
}

/// The phase `run.status` shows for the run's step.
fn phase(progress: &broca_core::provider::LiveStepProgress) -> Option<String> {
    let step = progress.lock().unwrap();
    let phase = step.as_ref()?.liveness.phase.as_ref()?;
    Some(phase.as_str().to_owned())
}

impl Routing {
    /// How long the run has been going, by tokio's clock; nothing when the test keeps no time.
    fn elapsed(&self) -> std::time::Duration {
        self.live
            .as_ref()
            .map_or_else(Default::default, |(_, began)| began.elapsed())
    }
}

/// The executor's side of a move, scripted.
struct Routing {
    answers: Mutex<VecDeque<Scripted>>,
    providers: Mutex<HashMap<String, Box<dyn Provider>>>,
    asked: Mutex<Vec<Asked>>,
    adopted: Mutex<Vec<broca_records::record::AuthSelection>>,
    /// The run's live progress, and when the run began.
    live: Option<(broca_core::provider::LiveStepProgress, tokio::time::Instant)>,
}

#[async_trait::async_trait]
impl AccountContinue<Box<dyn Provider>> for Routing {
    async fn ask(&self, wall: &Wall<'_>) -> Answer<Box<dyn Provider>> {
        self.asked.lock().unwrap().push(Asked {
            credential_id: wall.credential_id.into(),
            account: wall.account.into(),
            limit_window: wall.limit_window.into(),
            resets_at_ms: wall.resets_at_ms,
            decision_id: Some(wall.predecessor.to_owned()),
            refused: accounts(wall.refusals),
            reask: wall.reask,
            waited: wall.waited,
            phase: self.live.as_ref().and_then(|(progress, _)| phase(progress)),
            after: self.elapsed(),
            attempt_seq: wall.attempt_seq,
            head_turn: wall.head_turn,
        });
        let answer = self
            .answers
            .lock()
            .unwrap()
            .pop_front()
            .expect("routing was asked more often than the test scripted");
        let offer = |account: &str,
                     selection: broca_records::record::AuthSelection,
                     valid_until_ms: u64,
                     persona: bool| {
            let mut providers = self.providers.lock().unwrap();
            let provider = providers
                .remove_entry(account)
                .or_else(|| providers.remove_entry(&format!("{account} again")))
                .map(|(_, provider)| provider)
                .unwrap_or_else(|| panic!("no provider for {account}"));
            let render =
                persona.then(|| (provider.renderer_version(), provider.render_config_blob()));
            Answer::Move(Box::new(Move {
                selection,
                account: account.into(),
                valid_until_ms,
                render,
                context_limit: None,
                provider,
            }))
        };
        match answer {
            Scripted::Offer {
                account,
                valid_until_ms,
                persona,
            } => offer(
                account,
                routed(account, &format!("decision-{account}")),
                valid_until_ms,
                persona,
            ),
            Scripted::OfferNaming { account, names } => offer(
                account,
                routed(names, &format!("decision-{account}")),
                NOW + OFFER_VALID_MS,
                false,
            ),
            Scripted::Hold(code, until_ms) => Answer::Stay(Some(AccountContinueAnswer {
                routing_code: code.into(),
                until_ms,
                reason: None,
                spend_limit: None,
            })),
            Scripted::Refuse(code) => Answer::Stay(Some(AccountContinueAnswer {
                routing_code: code.into(),
                until_ms: None,
                reason: None,
                spend_limit: None,
            })),
            Scripted::AskAgain { in_ms, refusal } => {
                let now = NOW + self.elapsed().as_millis() as u64;
                let at_ms = now.saturating_add_signed(in_ms);
                Answer::AskAgain {
                    at_ms,
                    answer: AccountContinueAnswer {
                        routing_code: if refusal {
                            "no_route"
                        } else {
                            "account_pool_exhausted"
                        }
                        .into(),
                        until_ms: Some(at_ms),
                        reason: refusal.then(|| "concurrency_full".into()),
                        spend_limit: None,
                    },
                    refusal,
                }
            }
            Scripted::Nothing => Answer::Stay(None),
            Scripted::StopWhileAsked(stop) => {
                stop.cancel();
                std::future::pending::<()>().await;
                unreachable!("routing never answers")
            }
            Scripted::OfferThenStop(account, stop) => {
                stop.cancel();
                offer(
                    account,
                    routed(account, &format!("decision-{account}")),
                    NOW + OFFER_VALID_MS,
                    true,
                )
            }
        }
    }

    fn adopted(&self, selection: &broca_records::record::AuthSelection) {
        if let Some((progress, _)) = &self.live {
            assert_eq!(
                *progress.lock().unwrap(),
                None,
                "a step that goes on no longer shows its wait"
            );
        }
        self.adopted.lock().unwrap().push(selection.clone());
    }
}

/// The run's reports to routing, in the order the loop made them.
struct Reports(Log);

impl AccountReports for Reports {
    fn run_started(&self, _event_id: &str, _seq: u64) {
        self.0.lock().unwrap().push("report started".into());
    }

    fn attempt_recorded(&self, _event_id: &str, _seq: u64, attempt: &ModelAttempt) {
        self.0.lock().unwrap().push(format!(
            "report attempt {}",
            attempt.served_account_ref.as_deref().unwrap_or("?")
        ));
    }

    /// The loop hands each attempt's report the selection it was sent under, which must name
    /// the account that served it: after a move, the new one.
    fn attempt_recorded_on(
        &self,
        event_id: &str,
        seq: u64,
        attempt: &ModelAttempt,
        selection: Option<&broca_records::record::AuthSelection>,
    ) {
        assert_eq!(
            selection.and_then(|selection| selection.account_ref.as_deref()),
            attempt.served_account_ref.as_deref(),
            "an attempt's report names the selection it was sent under"
        );
        self.attempt_recorded(event_id, seq, attempt);
    }

    fn account_moved(
        &self,
        _event_id: &str,
        _seq: u64,
        selection: &broca_records::record::AuthSelection,
    ) {
        self.0.lock().unwrap().push(format!(
            "report moved {}",
            selection.account_ref.as_deref().unwrap_or("?")
        ));
    }
}

/// A session's writer that logs each append: the kinds of its records, and whether it waited
/// for them to be durable. `refuse_moves` makes the append of a move's records fail.
struct Logging<'s, 'b> {
    session: &'s mut Session<&'b MemoryBackend>,
    log: Log,
    refuse_moves: bool,
    /// Asks the runner to stop once this many tool batches are durable, so the run pauses for
    /// a restart at the boundary after the last of them.
    stop_after_batches: Option<(usize, tokio_util::sync::CancellationToken)>,
    paid_fixture: Option<&'s paid::FixtureWriter>,
}

fn kind(record: &Record) -> String {
    let debug = format!("{record:?}");
    debug.split('(').next().unwrap_or_default().to_owned()
}

impl Logging<'_, '_> {
    fn batch_written(&mut self, records: &[Record]) {
        if !records
            .iter()
            .any(|record| matches!(record, Record::BatchEnd(_)))
        {
            return;
        }
        if let Some((left, stop)) = self.stop_after_batches.as_mut() {
            *left = left.saturating_sub(1);
            if *left == 0 {
                stop.cancel();
            }
        }
    }
}

impl Writer for Logging<'_, '_> {
    fn record_tool_outcome_watermarks(&self, records: &mut [Record]) -> Result<(), SessionError> {
        self.session.record_tool_outcome_watermarks(records)
    }

    async fn require_cycle_guidance(&mut self) -> Result<(), SessionError> {
        self.session.require_cycle_guidance().await
    }

    async fn require_persistent_reasoning(&mut self) -> Result<(), SessionError> {
        self.session.require_persistent_reasoning().await
    }

    async fn require_chat_arrival_order(&mut self) -> Result<(), SessionError> {
        self.session.require_chat_arrival_order().await
    }

    async fn append(&mut self, records: &[Record], barrier: bool) -> Result<u64, SessionError> {
        let mut adjusted;
        let records = if let Some(fixture) = self.paid_fixture {
            adjusted = records.to_vec();
            fixture.before(&mut adjusted);
            &adjusted
        } else {
            records
        };
        if self.refuse_moves
            && records
                .iter()
                .any(|record| matches!(record, Record::AuthRefrozen(_)))
        {
            return Err(SessionError::Poisoned);
        }
        let seq = Writer::append(&mut *self.session, records, barrier).await?;
        let kinds: Vec<String> = records.iter().map(kind).collect();
        self.log.lock().unwrap().push(format!(
            "append {} {}",
            if barrier { "durable" } else { "buffered" },
            kinds.join(",")
        ));
        self.batch_written(records);
        if let Some(fixture) = self.paid_fixture {
            fixture.after(records, barrier).await;
        }
        Ok(seq)
    }

    async fn caught_up(&mut self) -> Result<(), SessionError> {
        Writer::caught_up(&mut *self.session).await
    }

    fn names_selected_turn(&self) -> bool {
        Writer::names_selected_turn(&*self.session)
    }

    fn names_refusal_mode(&self) -> bool {
        Writer::names_refusal_mode(&*self.session)
    }

    fn watch_queue_boundary(
        &self,
        submission_ids: &[&str],
    ) -> broca_session_loop::writer::QueueBoundary {
        Writer::watch_queue_boundary(&*self.session, submission_ids)
    }

    async fn send_records(&mut self, submission_id: &str) -> Result<SendRecords, SessionError> {
        Writer::send_records(&mut *self.session, submission_id).await
    }

    async fn append_with(
        &mut self,
        build: &mut (dyn for<'s> FnMut(&'s Conversation, &'s Operations, u64) -> Vec<Record>
                  + Send),
        barrier: bool,
    ) -> Result<Vec<Record>, SessionError> {
        let refuse = self.refuse_moves;
        let paid_fixture = self.paid_fixture;
        let mut refused = false;
        let mut checked = |conversation: &Conversation, operations: &Operations, first_seq: u64| {
            let mut records = build(conversation, operations, first_seq);
            if refuse
                && records
                    .iter()
                    .any(|record| matches!(record, Record::AuthRefrozen(_)))
            {
                refused = true;
                return Vec::new();
            }
            if let Some(fixture) = paid_fixture {
                fixture.before(&mut records);
            }
            records
        };
        let records = Writer::append_with(&mut *self.session, &mut checked, barrier).await?;
        if refused {
            return Err(SessionError::Poisoned);
        }
        if !records.is_empty() {
            let kinds: Vec<String> = records.iter().map(kind).collect();
            self.log.lock().unwrap().push(format!(
                "append {} {}",
                if barrier { "durable" } else { "buffered" },
                kinds.join(",")
            ));
        }
        if let Some(fixture) = self.paid_fixture {
            fixture.after(&records, barrier).await;
        }
        self.batch_written(&records);
        Ok(records)
    }

    fn conversation(&self) -> &Conversation {
        &self.session.conversation
    }

    fn operations(&self) -> &Operations {
        &self.session.operations
    }

    fn session_id(&self) -> String {
        Writer::session_id(&*self.session)
    }

    fn account_history(&self) -> broca_session_store::codec::Id128 {
        Writer::account_history(&*self.session)
    }

    fn next_seq(&self) -> u64 {
        self.session.next_seq()
    }

    fn retired_tag_floor(&self) -> u64 {
        self.session.retired_tag_floor()
    }

    fn message_id_prefix(&self) -> String {
        self.session.message_id_prefix()
    }

    async fn open_log_records(&self) -> Result<Vec<(u64, Record)>, SessionError> {
        if self.session.operations.run.is_some() {
            self.log.lock().unwrap().push("open-log-read".into());
        }
        self.session.open_log_records().await
    }

    async fn run_starts(
        &self,
        run_ids: &[String],
    ) -> Result<Vec<Option<broca_session_store::record::RunStart>>, SessionError> {
        Writer::run_starts(&*self.session, run_ids).await
    }

    async fn run_start(
        &self,
        run_id: &str,
    ) -> Result<Option<broca_session_store::record::RunStart>, SessionError> {
        Writer::run_start(&*self.session, run_id).await
    }

    async fn window_message_whole(
        &self,
        ordinal: u64,
    ) -> Result<std::sync::Arc<broca_protocol::Message>, SessionError> {
        Writer::window_message_whole(&*self.session, ordinal).await
    }

    async fn release(&mut self, blocks: &[(u64, Vec<usize>)]) -> Result<(), SessionError> {
        Writer::release(&mut *self.session, blocks).await
    }

    async fn tool_intent(
        &self,
        call_key: &str,
    ) -> Result<Option<broca_session_store::record::ToolIntent>, SessionError> {
        Writer::tool_intent(&*self.session, call_key).await
    }

    async fn enrollment(
        &self,
    ) -> Result<Option<broca_session_store::session::EnrollmentOverlay>, SessionError> {
        Writer::enrollment(&*self.session).await
    }

    async fn put_enrollment(
        &mut self,
        entries: &broca_session_store::record::EnrolledEntries,
    ) -> Result<broca_session_store::record::EnrollmentOverlayRef, SessionError> {
        Writer::put_enrollment(&mut *self.session, entries).await
    }

    async fn seal_at_entry(
        &mut self,
        ordinal: u64,
        carry: &broca_session_store::session::Carry<'_>,
        now_ms: u64,
    ) -> Result<(), SessionError> {
        Writer::seal_at_entry(&mut *self.session, ordinal, carry, now_ms).await
    }

    async fn seal_ledger(
        &mut self,
        carry: &broca_session_store::session::Carry<'_>,
        now_ms: u64,
    ) -> Result<(), SessionError> {
        Writer::seal_ledger(&mut *self.session, carry, now_ms).await
    }

    async fn entry_by_mid(
        &self,
        mid: &str,
    ) -> Result<Option<broca_session_store::session::StoredEntry>, SessionError> {
        Writer::entry_by_mid(&*self.session, mid).await
    }

    async fn entry_at(
        &self,
        ordinal: u64,
    ) -> Result<Option<broca_session_store::session::StoredEntry>, SessionError> {
        Writer::entry_at(&*self.session, ordinal).await
    }

    async fn moved_through(
        &self,
    ) -> Result<Option<broca_session_store::session::MovedThrough>, SessionError> {
        Writer::moved_through(&*self.session).await
    }

    async fn in_earlier_part(&self, mid: &str) -> Result<bool, SessionError> {
        Writer::in_earlier_part(&*self.session, mid).await
    }

    async fn entries_by_mid(
        &self,
        mids: &[String],
    ) -> Result<Vec<broca_session_store::session::StoredEntry>, SessionError> {
        Writer::entries_by_mid(&*self.session, mids).await
    }

    async fn entries_between(
        &self,
        from: u64,
        through: u64,
    ) -> Result<Vec<broca_session_store::session::StoredEntry>, SessionError> {
        Writer::entries_between(&*self.session, from, through).await
    }

    async fn sealed_derived(
        &self,
    ) -> Result<Option<Arc<dyn std::any::Any + Send + Sync>>, SessionError> {
        Writer::sealed_derived(&*self.session).await
    }

    async fn keep_sealed_derived(
        &self,
        value: Arc<dyn std::any::Any + Send + Sync>,
    ) -> Result<(), SessionError> {
        Writer::keep_sealed_derived(&*self.session, value).await
    }
}

/// One run's scenario.
struct Case {
    /// Each account's replies, in order. The run starts on the first account.
    accounts: Vec<(&'static str, Vec<Reply>)>,
    /// Routing's answers, in turn.
    answers: Vec<Scripted>,
    /// The selection the run starts on; routing's decision for the first account by default.
    selection: Option<broca_records::record::AuthSelection>,
    /// Whether the session's executor can ask routing at all.
    can_ask: bool,
    /// A timed pause on the same account: the run consented, the boot cap and the time the
    /// account last accepted a request.
    account_limit_pause: bool,
    wait: broca_core::SameAccountWait,
    accepted_at_ms: Option<u64>,
    refuse_moves: bool,
    /// Every account's output limits, and the run's context limit, so a step's cap is lowered.
    output_limits: Option<broca_core::output_reservation::OutputLimits>,
    context_limit: Option<u64>,
    /// The session's compaction provider: the run is admitted under a plan that names it.
    compaction: Option<Arc<Compactor>>,
    /// The caller's routing selection the send carried.
    route_decision: Option<&'static str>,
    /// The send is a head's turn.
    head_turn: bool,
    /// The account a second run of the session is admitted on, once the first has ended.
    next: Option<&'static str>,
    /// The run's clock moves with tokio's, which a paused test moves without waiting.
    /// Otherwise every moment is `NOW`.
    time_passes: bool,
    cancel: tokio_util::sync::CancellationToken,
    stop: tokio_util::sync::CancellationToken,
    /// Where the run's output goes, for a test that reads it.
    out: Option<mpsc::Sender<broca_core::OutputEvent>>,
    /// The run's live progress, which `run.status` reads.
    progress: broca_core::provider::LiveStepProgress,
}

impl Case {
    fn new(accounts: Vec<(&'static str, Vec<Reply>)>, answers: Vec<Scripted>) -> Self {
        Self {
            accounts,
            answers,
            selection: None,
            can_ask: true,
            account_limit_pause: false,
            wait: Default::default(),
            accepted_at_ms: None,
            refuse_moves: false,
            output_limits: None,
            context_limit: None,
            compaction: None,
            next: None,
            route_decision: None,
            head_turn: false,
            time_passes: false,
            cancel: Default::default(),
            stop: Default::default(),
            out: None,
            progress: Default::default(),
        }
    }
}

/// A wall on the seven-day window, resetting in three days.
fn wall() -> Reply {
    Reply::Wall {
        window: "seven_day",
        resets_at_ms: NOW + 3 * 86_400_000,
    }
}

fn offer(account: &'static str) -> Scripted {
    Scripted::Offer {
        account,
        valid_until_ms: NOW + OFFER_VALID_MS,
        persona: false,
    }
}

/// What a run did.
struct Ran {
    finished: Result<broca_session_loop::Finished, broca_session_loop::LoopError>,
    records: Vec<(u64, Record)>,
    sent: Vec<Sent>,
    log: Vec<String>,
    asked: Vec<Asked>,
    adopted: Vec<broca_records::record::AuthSelection>,
    segments: Vec<broca_core::billing::SpendSegment>,
    operations: Operations,
    /// What the session's records say each of the API keys `key-1` to `key-3` accepted.
    accepted_by_key: Vec<AcceptedSendEvidence>,
}

fn request() -> broca_core::RunRequest {
    let request: SubmissionRequest = serde_json::from_value(json!({
        "model": {"provider_module_id": "stub", "model_id": "m"},
        "input": [{"role": "user", "content": [{"type": "text", "text": "read the file"}]}],
        "tools": [{
            "name": "read",
            "description": "Reads a file.",
            "input_schema": {"type": "object", "properties": {"path": {"type": "string"}}},
        }],
        "stop_when": [{"type": "step_count", "n": 50}],
    }))
    .unwrap();
    broca_core::RunRequest::from_submission(
        request,
        RunId(RUN.into()),
        bind(),
        broca_protocol::SubmissionId(String::new()),
    )
}

#[allow(clippy::too_many_arguments, clippy::borrowed_box)]
fn seams<'a>(
    provider: &'a Box<dyn Provider>,
    tools: &'a StubToolPlane,
    now: &'a (dyn Fn() -> u64 + Sync),
    routing: Option<&'a Routing>,
    log: &Log,
    selection: broca_records::record::AuthSelection,
    wait: broca_core::SameAccountWait,
    stop: tokio_util::sync::CancellationToken,
) -> Seams<'a, Box<dyn Provider>, StubToolPlane> {
    Seams {
        ordered: None,
        steer_yields: None,
        provider,
        tools,
        bind: bind(),
        out: None,
        cancel: Default::default(),
        stop,
        held: None,
        approval: &broca_core::capability::AllowAll,
        hook_plane: None,
        now_ms: now,
        session_address: None,
        compaction_plane: None,
        compaction_session: None,
        compaction_changes: false,
        keep_warm: None,
        account_reports: Some(Arc::new(Reports(Arc::clone(log)))),
        max_same_account_wait: wait,
        auth_selection: Some(selection),
        step_progress: None,
        accepting_drain: None,
        model_call_ready: None,
        shutdown_seal: None,
        pause_for_auth_at_start: None,
        account_continue: routing.map(|routing| routing as &dyn AccountContinue<Box<dyn Provider>>),
    }
}

async fn run_case(case: Case) -> Ran {
    let backend = MemoryBackend::default();
    let mut session = session(&backend).await;
    let mut parts = MemoryParts::default();
    let sent = Arc::new(Mutex::new(Vec::new()));
    let log: Log = Arc::default();
    let mut accounts = case.accounts.into_iter();
    let (first, replies) = accounts.next().expect("a first account");
    let mut first_account = Account::new(first, replies, &sent, &log);
    first_account.accepted_at_ms = case.accepted_at_ms;
    first_account.output_limits = case.output_limits;
    let output_limits = case.output_limits;
    let provider: Box<dyn Provider> = Box::new(first_account);
    let progress = Arc::clone(&case.progress);
    let began = tokio::time::Instant::now();
    let routing = Routing {
        answers: Mutex::new(case.answers.into()),
        providers: Mutex::new(accounts.fold(HashMap::new(), |mut built, (name, replies)| {
            let provider: Box<dyn Provider> = Box::new(Account {
                output_limits,
                ..Account::new(name, replies, &sent, &log)
            });
            // An account listed twice is offered twice, in that order.
            let key = if built.contains_key(name) {
                format!("{name} again")
            } else {
                name.to_owned()
            };
            assert!(built.insert(key, provider).is_none());
            built
        })),
        asked: Default::default(),
        adopted: Default::default(),
        live: case.time_passes.then(|| (Arc::clone(&progress), began)),
    };
    let selection = case
        .selection
        .unwrap_or_else(|| routed(first, &format!("decision-{first}")));
    let mut request = request();
    request.route_decision_id = case.route_decision.map(str::to_owned);
    request.head_turn = case.head_turn;
    let compacted = case.compaction.is_some();
    let context_limit = case.context_limit.or(compacted.then_some(COMPACTED_LIMIT));
    request.context_limit = context_limit;
    let control = broca_core::RunControl {
        cancel: Some(Default::default()),
        auth_selection: Some(selection.clone()),
        account_limit_pause: case.account_limit_pause,
        admitted_context_limit: context_limit,
        manifest: compacted.then(|| compacted_manifest(&request.tools)),
        new_log_compaction_plan_version: compacted
            .then_some(broca_core::compaction_v2::conditions::RECORDED_PLAN_VERSION),
        ..Default::default()
    };
    let time_passes = case.time_passes;
    let now = move || {
        if time_passes {
            NOW + began.elapsed().as_millis() as u64
        } else {
            NOW
        }
    };
    let admission = broca_session_loop::admit::admission(
        &mut request,
        &control,
        &provider,
        Writer::operations(&session),
        Some(now()),
    )
    .unwrap();
    let tools = StubToolPlane::new().with_canned_text("read", "fn main() {}");
    let mut seams = seams(
        &provider,
        &tools,
        &now,
        case.can_ask.then_some(&routing),
        &log,
        selection,
        case.wait,
        case.stop.clone(),
    );
    seams.cancel = case.cancel.clone();
    seams.step_progress = Some(progress);
    seams.out = case.out.as_ref();
    if let Some(compactor) = &case.compaction {
        seams.session_address = Some(broca_core::session_refs::session_addr(&bind()));
        seams.compaction_plane = Some(&**compactor as &dyn broca_core::CompactionPlane);
    }
    let mut writer = Logging {
        session: &mut session,
        log: Arc::clone(&log),
        refuse_moves: case.refuse_moves,
        paid_fixture: None,
        stop_after_batches: None,
    };
    let finished = broca_session_loop::run::run(&mut writer, &mut parts, admission, &seams).await;
    drop(seams);
    if let Some(next) = case.next {
        run_next(&mut session, &mut parts, next, case.compaction.as_deref()).await;
    }
    let records = session.open_log_records().await.unwrap();
    let rebuilt = broca_session_loop::billing::run_records(&session, RUN, &bind(), &parts)
        .await
        .unwrap();
    let segments =
        broca_core::billing::compute_segments_for_run(&rebuilt, &RunId(RUN.into()), "test-source");
    let mut accepted_by_key = Vec::new();
    for key in ["cred-key-1", "cred-key-2", "cred-key-3"] {
        accepted_by_key.push(session.accepted_send(key, NOW).await.unwrap());
        assert!(matches!(
            session.accepted_send(key, NOW + 1).await.unwrap(),
            AcceptedSendEvidence::None | AcceptedSendEvidence::NoneWithinWindow
        ));
    }
    let sent = sent.lock().unwrap().clone();
    let log = log.lock().unwrap().clone();
    Ran {
        finished,
        records,
        sent,
        log,
        asked: routing.asked.into_inner().unwrap(),
        adopted: routing.adopted.into_inner().unwrap(),
        segments,
        accepted_by_key,
        operations: Operations::clone(&session.operations),
    }
}

/// Runs a second, answered run of the session on `account`.
async fn run_next(
    session: &mut Session<&MemoryBackend>,
    parts: &mut MemoryParts,
    account: &'static str,
    compactor: Option<&Compactor>,
) {
    let log: Log = Arc::default();
    let provider: Box<dyn Provider> = Box::new(Account::new(
        account,
        vec![Reply::Answer],
        &Arc::default(),
        &log,
    ));
    let mut request = request();
    request.run_id = RunId("next-run".into());
    request.context_limit = Some(COMPACTED_LIMIT);
    let selection = routed(account, "decision-next");
    let control = broca_core::RunControl {
        cancel: Some(Default::default()),
        auth_selection: Some(selection.clone()),
        admitted_context_limit: Some(COMPACTED_LIMIT),
        manifest: Some(compacted_manifest(&request.tools)),
        new_log_compaction_plan_version: Some(
            broca_core::compaction_v2::conditions::RECORDED_PLAN_VERSION,
        ),
        ..Default::default()
    };
    let now = || NOW;
    let operations = Writer::operations(session);
    let admission = broca_session_loop::admit::admission(
        &mut request,
        &control,
        &provider,
        operations,
        Some(NOW),
    )
    .unwrap();
    // A restart loses what the runner held of the previous run: the account is unknown then.
    let (run, context) =
        broca_session_loop::compaction::earlier_context(&*session, &admission, parts, None)
            .await
            .unwrap()
            .expect("the first run sent");
    assert_eq!(run, RUN);
    assert_eq!(context.unwrap().account, None);
    let tools = StubToolPlane::new();
    let mut seams = seams(
        &provider,
        &tools,
        &now,
        None,
        &log,
        selection,
        Default::default(),
        Default::default(),
    );
    seams.session_address = Some(broca_core::session_refs::session_addr(&bind()));
    seams.compaction_plane = compactor.map(|plane| plane as &dyn broca_core::CompactionPlane);
    let finished = broca_session_loop::run::run(session, parts, admission, &seams)
        .await
        .unwrap();
    assert_eq!(finished.reason, RunFinishReason::Completed);
}

impl Ran {
    fn reason(&self) -> RunFinishReason {
        self.finished.as_ref().expect("the loop runs").reason
    }

    /// The error the run ended with, as its end records it.
    fn end_error(&self) -> Value {
        (self
            .records
            .iter()
            .find_map(|(_, record)| match record {
                Record::RunEnd(end) => end.error.clone(),
                _ => None,
            })
            .expect("the run ended with an error"))
        .parse()
    }

    fn auth_refreezes(&self) -> Vec<broca_records::record::AuthSelection> {
        self.records
            .iter()
            .filter_map(|(_, record)| match record {
                Record::AuthRefrozen(refrozen) => {
                    Some(serde_json::from_value(refrozen.auth_selection.clone()).unwrap())
                }
                _ => None,
            })
            .collect()
    }

    /// Each attempt record's step, ordinal and account.
    fn attempts(&self) -> Vec<(u64, u32, String)> {
        self.records
            .iter()
            .filter_map(|(_, record)| match record {
                Record::Attempt(attempt) => Some((
                    attempt.step_id,
                    attempt.attempt,
                    attempt.served_account_ref.clone().unwrap_or_default(),
                )),
                _ => None,
            })
            .collect()
    }

    fn sent_on(&self, account: &str) -> Vec<&Sent> {
        self.sent
            .iter()
            .filter(|sent| sent.account == account)
            .collect()
    }
}

/// The request a step's options render to, without the transport's diagnostics (the step
/// context names the credential and account, and is never rendered).
fn rendered(opts: &CallOptions) -> Vec<u8> {
    let mut opts = opts.clone();
    opts.step_context = None;
    broca_core::render::canonical_request_bytes(&opts)
}

fn position(log: &[String], from: usize, entry: &str) -> usize {
    log[from..]
        .iter()
        .position(|line| line == entry)
        .map(|at| at + from)
        .unwrap_or_else(|| panic!("{entry:?} is not in the log after {from}: {log:#?}"))
}

/// A wall on account A at step 2, an offer of B: the step completes on B as the next attempt of
/// the same step, and nothing went to B before the move was durable.
#[tokio::test]
async fn a_wall_moves_the_step_to_the_offered_account() {
    let ran = run_case(Case::new(
        vec![("A", vec![Reply::Tool, wall()]), ("B", vec![Reply::Answer])],
        vec![offer("B")],
    ))
    .await;
    assert_eq!(ran.reason(), RunFinishReason::Completed);

    // The refused attempt is durable, then the move, then the request on B.
    let log = &ran.log;
    let walled = position(log, 0, "send A step 2");
    let refused = position(log, walled, "append durable Attempt");
    let moved = position(log, refused, "append durable AuthRefrozen");
    let resent = position(log, moved, "send B step 2");
    assert!(walled < refused && refused < moved && moved < resent);
    // The new account's provider owns the run's transport from the move on, as the run's own
    // provider did before it: A's is closed, B's is bound before its first send and completed
    // with the run.
    let left = position(log, moved, "close A");
    let bound = position(log, left, "bind B");
    assert!(bound < resent);
    position(log, resent, "complete B");
    // Routing hears of the refused attempt, then of the move, then of the attempt on B.
    let reported = position(log, walled, "report attempt A");
    let reported_move = position(log, reported, "report moved B");
    position(log, reported_move, "report attempt B");
    assert!(reported_move < resent);

    // The re-sent request renders the refused one's bytes; only the step context, which the
    // transport reads for its diagnostics, names the new account.
    let on_a = ran.sent_on("A");
    let on_b = ran.sent_on("B");
    let (refused, resent) = (on_a[1], on_b[0]);
    assert_eq!((refused.step, resent.step), (2, 2));
    assert_eq!(rendered(&refused.opts), rendered(&resent.opts));
    let context = |sent: &Sent| {
        let context = sent.opts.step_context.clone().unwrap();
        (context.credential_id, context.account_ref)
    };
    assert_eq!(context(refused), (Some("cred-A".into()), Some("A".into())));
    assert_eq!(context(resent), (Some("cred-B".into()), Some("B".into())));

    // The attempts of step 2 are one sequence over both accounts.
    assert_eq!(resent.first_attempt, 1);
    assert_eq!(
        ran.attempts(),
        vec![(1, 0, "A".into()), (2, 0, "A".into()), (2, 1, "B".into())]
    );

    // What routing was asked, from the refused attempt's own record.
    assert_eq!(ran.asked.len(), 1);
    let asked = &ran.asked[0];
    assert_eq!(asked.credential_id, "cred-A");
    assert_eq!(asked.account, "A");
    assert_eq!(asked.limit_window, "seven_day");
    assert_eq!(asked.resets_at_ms, Some(NOW + 3 * 86_400_000));
    assert_eq!(asked.decision_id.as_deref(), Some("decision-A"));
    assert_eq!(asked.refused, vec!["A".to_owned()]);
    assert!(!asked.reask);

    // The move names B under the offer's decision, and the run's state, which its status
    // reads, names B from then on.
    let b = routed("B", "decision-B");
    assert_eq!(ran.auth_refreezes(), vec![b.clone()]);
    assert_eq!(ran.adopted, vec![b.clone()]);
    assert_eq!(
        ran.operations.run.as_ref().unwrap().refrozen_auth,
        Some(serde_json::to_value(&b).unwrap())
    );
    // What a steer's auth pin is checked against while the run goes on: B.
    assert_eq!(
        broca_session_loop::account_move::current_auth_selection(
            ran.operations.run.as_ref().unwrap(),
            &MemoryParts::default()
        )
        .unwrap(),
        Some(b.clone())
    );
    // A move that leaves the render config alone refreezes no config.
    assert!(!ran
        .records
        .iter()
        .any(|(_, record)| matches!(record, Record::ConfigRefrozen(_))));

    // The run's spend: A up to the wall, B after.
    let accounts: Vec<_> = ran
        .segments
        .iter()
        .map(|segment| (segment.account_ref.clone(), segment.usage.input_tokens))
        .collect();
    assert_eq!(
        accounts,
        vec![
            (Some("A".into()), Some(1_000)),
            (Some("B".into()), Some(1_000))
        ]
    );
}

/// A move on a route whose render config names the account refreezes the config with the
/// account, in one durable batch. Billing closes a segment at each of the two records, so the
/// spend has an empty segment between A's and B's; it carries no quantity, and the segments
/// around it don't depend on it.
#[tokio::test]
async fn a_move_that_refreezes_the_persona_writes_both_records_in_one_batch() {
    let ran = run_case(Case::new(
        vec![("A", vec![Reply::Tool, wall()]), ("B", vec![Reply::Answer])],
        vec![Scripted::Offer {
            account: "B",
            valid_until_ms: NOW + OFFER_VALID_MS,
            persona: true,
        }],
    ))
    .await;
    assert_eq!(ran.reason(), RunFinishReason::Completed);
    let moved = position(&ran.log, 0, "append durable ConfigRefrozen,AuthRefrozen");
    position(&ran.log, moved, "send B step 2");
    let run = ran.operations.run.as_ref().unwrap();
    assert_eq!(
        run.refrozen_render.as_ref().unwrap()["render_config"],
        render_config("B")
    );
    let segments: Vec<_> = ran
        .segments
        .iter()
        .map(|segment| {
            (
                segment.account_ref.clone(),
                segment.usage,
                segment.usage_policy_version,
            )
        })
        .collect();
    for segment in &ran.segments {
        eprintln!("segment {}", serde_json::to_string(segment).unwrap());
    }
    assert_eq!(segments.len(), 3, "{segments:#?}");
    assert_eq!(segments[0].0.as_deref(), Some("A"));
    assert_eq!(segments[0].1.input_tokens, Some(1_000));
    assert_eq!(segments[1].0.as_deref(), Some("A"));
    assert_eq!(segments[1].1, Usage::default());
    let empty = serde_json::to_value(ran.segments[1].usage).unwrap();
    assert!(
        empty
            .as_object()
            .unwrap()
            .values()
            .all(|value| !value.is_number()),
        "the empty segment carries no quantity, not a zero: {empty}"
    );
    assert_eq!(segments[2].0.as_deref(), Some("B"));
    assert_eq!(segments[2].1.input_tokens, Some(1_000));
}

/// The error a run ends with at a wall when it doesn't move, with routing's answer in it.
async fn ends_without_moving(answers: Vec<Scripted>) -> (Ran, Value) {
    let ran = run_case(Case::new(
        vec![
            ("A", vec![Reply::Tool, wall()]),
            ("A", vec![Reply::Answer]),
            ("B", vec![Reply::Answer]),
            ("C", vec![Reply::Answer]),
        ],
        answers,
    ))
    .await;
    assert_eq!(ran.reason(), RunFinishReason::Error);
    assert!(ran.auth_refreezes().is_empty());
    assert!(ran.adopted.is_empty());
    assert_eq!(ran.sent.len(), 2, "only A's two requests went out");
    assert!(
        !ran.log.iter().any(|line| line.starts_with("report moved")),
        "no move is reported to routing: {:#?}",
        ran.log
    );
    let error = ran.end_error();
    (ran, error)
}

/// The same run when it can't ask: today's ending, which the other endings are compared with.
async fn todays_ending() -> Value {
    let mut case = Case::new(vec![("A", vec![Reply::Tool, wall()])], vec![]);
    case.can_ask = false;
    let ran = run_case(case).await;
    assert_eq!(ran.reason(), RunFinishReason::Error);
    ran.end_error()
}

/// `error` is today's, plus routing's answer under `account_continue` when it gave one.
fn is_todays_with(error: &Value, answer: Option<Value>, today: &Value) {
    let mut without = error.clone();
    let member = without.as_object_mut().unwrap().remove("account_continue");
    assert_eq!(member, answer);
    assert_eq!(&without, today);
    assert_eq!(error["provider_code"], "account_limit_exhausted");
}

#[tokio::test]
async fn a_hold_ends_the_run_with_routings_answer() {
    let today = todays_ending().await;
    let (_, error) = ends_without_moving(vec![Scripted::Hold(
        "no_compatible_account",
        Some(NOW + 3_600_000),
    )])
    .await;
    eprintln!("before: {}", serde_json::to_string(&today).unwrap());
    eprintln!("after:  {}", serde_json::to_string(&error).unwrap());
    // A hold that names a time also says when to retry: an hour from now, as whole seconds.
    let mut error = error;
    assert_eq!(today.get("retry_after_secs"), None);
    let retry = error.as_object_mut().unwrap().remove("retry_after_secs");
    assert_eq!(retry, Some(json!(3600.0)));
    is_todays_with(
        &error,
        Some(json!({"routing_code": "no_compatible_account", "until_ms": NOW + 3_600_000})),
        &today,
    );
    let (_, error) = ends_without_moving(vec![Scripted::Hold("no_compatible_account", None)]).await;
    is_todays_with(
        &error,
        Some(json!({"routing_code": "no_compatible_account"})),
        &today,
    );
}

#[tokio::test]
async fn a_refusal_ends_the_run_with_routings_code() {
    let today = todays_ending().await;
    let (_, error) = ends_without_moving(vec![Scripted::Refuse("account_pinned")]).await;
    is_todays_with(
        &error,
        Some(json!({"routing_code": "account_pinned"})),
        &today,
    );
}

#[tokio::test]
async fn no_answer_from_routing_ends_the_run_as_today() {
    let today = todays_ending().await;
    let (ran, error) = ends_without_moving(vec![Scripted::Nothing]).await;
    assert_eq!(ran.asked.len(), 1);
    is_todays_with(&error, None, &today);
}

/// An offer that lapsed before the move could be written is dead: routing is asked once more,
/// at the same wall, and a second dead offer ends the run.
#[tokio::test]
async fn an_expired_offer_asks_once_more_and_then_ends_the_run() {
    let today = todays_ending().await;
    let expired = |account| Scripted::Offer {
        account,
        valid_until_ms: NOW,
        persona: false,
    };
    let (ran, error) = ends_without_moving(vec![expired("B"), expired("C")]).await;
    is_todays_with(&error, None, &today);
    assert_eq!(ran.asked.len(), 2);
    assert!(!ran.asked[0].reask && ran.asked[1].reask);
    assert_eq!(ran.asked[0].attempt_seq, ran.asked[1].attempt_seq);
}

#[tokio::test]
async fn an_expired_offer_followed_by_a_valid_one_moves() {
    let ran = run_case(Case::new(
        vec![
            ("A", vec![Reply::Tool, wall()]),
            ("B", vec![]),
            ("C", vec![Reply::Answer]),
        ],
        vec![
            Scripted::Offer {
                account: "B",
                valid_until_ms: NOW - 1,
                persona: false,
            },
            offer("C"),
        ],
    ))
    .await;
    assert_eq!(ran.reason(), RunFinishReason::Completed);
    assert_eq!(ran.auth_refreezes(), vec![routed("C", "decision-C")]);
    assert!(ran.sent_on("B").is_empty());
}

/// Routing may offer the walled account itself, once it has seen the account open again. The
/// step takes it once more, and not a second time.
#[tokio::test]
async fn the_walled_account_is_taken_once_more_and_then_ends_the_run() {
    let ran = run_case(Case::new(
        vec![
            ("A", vec![Reply::Tool, wall()]),
            ("A", vec![wall()]),
            ("A", vec![Reply::Answer]),
        ],
        vec![offer("A"), offer("A")],
    ))
    .await;
    assert_eq!(ran.reason(), RunFinishReason::Error);
    assert_eq!(ran.end_error()["provider_code"], "account_limit_exhausted");
    assert_eq!(ran.auth_refreezes(), vec![routed("A", "decision-A")]);
    assert_eq!(ran.sent.len(), 3, "step 2 went to A twice");
    assert_eq!(ran.asked[0].refused, vec!["A".to_owned()]);
    assert_eq!(ran.asked[1].refused, vec!["A".to_owned(), "A".to_owned()]);
}

#[tokio::test]
async fn an_offer_whose_credential_names_another_account_ends_the_run() {
    let today = todays_ending().await;
    let (_, error) = ends_without_moving(vec![Scripted::OfferNaming {
        account: "B",
        names: "C",
    }])
    .await;
    is_todays_with(&error, None, &today);
}

/// The move's records can't be written: the run stops with the store's error, and nothing was
/// sent on, or adopted for, the offered account.
#[tokio::test]
async fn a_move_that_cant_be_written_sends_nothing_on_the_new_account() {
    let mut case = Case::new(
        vec![("A", vec![Reply::Tool, wall()]), ("B", vec![Reply::Answer])],
        vec![offer("B")],
    );
    case.refuse_moves = true;
    let ran = run_case(case).await;
    assert!(
        matches!(
            ran.finished,
            Err(broca_session_loop::LoopError::Session(
                SessionError::Poisoned
            ))
        ),
        "{:?} {:#?}",
        ran.finished.as_ref().map(|finished| finished.reason),
        ran.log
    );
    assert!(ran.sent_on("B").is_empty());
    assert!(ran.adopted.is_empty());
    assert!(ran.auth_refreezes().is_empty());
}

#[tokio::test]
async fn a_credit_wall_does_not_ask() {
    let ran = run_case(Case::new(
        vec![("A", vec![Reply::Tool, Reply::Credit])],
        vec![],
    ))
    .await;
    assert_eq!(ran.reason(), RunFinishReason::Error);
    assert!(ran.asked.is_empty());
}

#[tokio::test]
async fn a_fixed_key_does_not_ask() {
    let mut case = Case::new(vec![("A", vec![Reply::Tool, wall()])], vec![]);
    let mut pinned = routed("A", "decision-A");
    pinned.account_decision.as_mut().unwrap().path = "pinned".into();
    case.selection = Some(pinned);
    let ran = run_case(case).await;
    assert_eq!(ran.reason(), RunFinishReason::Error);
    assert!(ran.asked.is_empty());
}

#[tokio::test]
async fn an_unrouted_auth_pause_does_not_read_the_open_log() {
    let mut case = Case::new(vec![("A", vec![Reply::Auth])], vec![]);
    case.selection = Some(
        serde_json::from_value(json!({"credential_id":"fixed-key","account_ref":"A"})).unwrap(),
    );
    let ran = run_case(case).await;
    assert_eq!(
        ran.finished.as_ref().unwrap().paused,
        Some(broca_protocol::PauseReason::AuthRequired)
    );
    assert!(ran.asked.is_empty());
    assert!(
        !ran.log.iter().any(|entry| entry == "open-log-read"),
        "{:?}",
        ran.log
    );
}

#[tokio::test]
async fn a_pause_lift_binds_the_offered_transport_after_its_durable_batch() {
    let backend = MemoryBackend::default();
    let mut session = session(&backend).await;
    let mut parts = MemoryParts::default();
    let sent = Arc::new(Mutex::new(Vec::new()));
    let log: Log = Arc::default();
    let provider: Box<dyn Provider> = Box::new(Account::new("A", vec![Reply::Auth], &sent, &log));
    let selection = routed("A", "decision-A");
    let control = broca_core::RunControl {
        auth_selection: Some(selection.clone()),
        ..Default::default()
    };
    let mut request = request();
    let admission = broca_session_loop::admit::admission(
        &mut request,
        &control,
        &provider,
        Writer::operations(&session),
        Some(NOW),
    )
    .unwrap();
    let tools = StubToolPlane::new();
    let now = || NOW;
    let first = seams(
        &provider,
        &tools,
        &now,
        None,
        &log,
        selection.clone(),
        Default::default(),
        Default::default(),
    );
    let mut writer = Logging {
        session: &mut session,
        log: log.clone(),
        refuse_moves: false,
        paid_fixture: None,
        stop_after_batches: None,
    };
    let paused = broca_session_loop::run::run(&mut writer, &mut parts, admission, &first)
        .await
        .unwrap();
    assert_eq!(
        paused.paused,
        Some(broca_protocol::PauseReason::AuthRequired)
    );
    drop(first);
    let routing = moving_routing(&sent, &log);
    let mut second = seams(
        &provider,
        &tools,
        &now,
        Some(&routing),
        &log,
        selection,
        Default::default(),
        Default::default(),
    );
    second.pause_for_auth_at_start = Some(serde_json::from_value(json!({"class":"auth_required","provider_code":"needs_reauth","message":"vault needs sign-in"})).unwrap());
    let finished = broca_session_loop::resume(&mut writer, &parts, &second)
        .await
        .unwrap();
    assert_eq!(finished.reason, RunFinishReason::Completed);
    let log = log.lock().unwrap();
    let durable = log
        .iter()
        .position(|entry| {
            entry.starts_with("append durable")
                && entry.contains("AuthRefrozen")
                && entry.contains("Resumed")
        })
        .unwrap();
    let bound = log.iter().position(|entry| entry == "bind B").unwrap();
    assert!(durable < bound, "{log:?}");
}

/// Pauses a run for sign-in at `NOW`, then resumes it `waited_ms` later with its login still
/// unusable. Returns how the resume finished, the run's end record and the requests sent.
async fn resume_sign_in_pause_after(
    waited_ms: u64,
) -> (
    broca_session_loop::run::Finished,
    Option<broca_session_store::record::RunEnd>,
    usize,
) {
    let backend = MemoryBackend::default();
    let mut session = session(&backend).await;
    let mut parts = MemoryParts::default();
    let sent = Arc::new(Mutex::new(Vec::new()));
    let log: Log = Arc::default();
    let provider: Box<dyn Provider> = Box::new(Account::new(
        "A",
        vec![Reply::Auth, Reply::Auth],
        &sent,
        &log,
    ));
    let selection = routed("A", "decision-A");
    let control = broca_core::RunControl {
        auth_selection: Some(selection.clone()),
        ..Default::default()
    };
    let mut request = request();
    let admission = broca_session_loop::admit::admission(
        &mut request,
        &control,
        &provider,
        Writer::operations(&session),
        Some(NOW),
    )
    .unwrap();
    let tools = StubToolPlane::new();
    let now = || NOW;
    let first = seams(
        &provider,
        &tools,
        &now,
        None,
        &log,
        selection.clone(),
        Default::default(),
        Default::default(),
    );
    let mut writer = Logging {
        session: &mut session,
        log: log.clone(),
        refuse_moves: false,
        paid_fixture: None,
        stop_after_batches: None,
    };
    let paused = broca_session_loop::run::run(&mut writer, &mut parts, admission, &first)
        .await
        .unwrap();
    assert_eq!(
        paused.paused,
        Some(broca_protocol::PauseReason::AuthRequired)
    );
    drop(first);
    let later = move || NOW + waited_ms;
    let mut second = seams(
        &provider,
        &tools,
        &later,
        None,
        &log,
        selection,
        Default::default(),
        Default::default(),
    );
    second.pause_for_auth_at_start = Some(serde_json::from_value(json!({"class":"auth_required","provider_code":"needs_reauth","message":"vault needs sign-in"})).unwrap());
    let finished = broca_session_loop::resume(&mut writer, &parts, &second)
        .await
        .unwrap();
    let end = Writer::open_log_records(&writer)
        .await
        .unwrap()
        .into_iter()
        .find_map(|(_, record)| match record {
            Record::RunEnd(end) => Some(end),
            _ => None,
        });
    let sent = sent.lock().unwrap().len();
    (finished, end, sent)
}

const DAY_MS: u64 = 24 * 60 * 60 * 1000;

#[tokio::test]
async fn a_sign_in_pause_older_than_fourteen_days_ends_interrupted_without_sending() {
    let (finished, end, sent) = resume_sign_in_pause_after(15 * DAY_MS).await;
    assert_eq!(finished.reason, RunFinishReason::Interrupted);
    assert_eq!(finished.paused, None);
    let end = end.expect("the stale pause ends the run");
    assert_eq!(end.reason, RunFinishReason::Interrupted);
    let error = end.error.unwrap().parse();
    assert_eq!(
        error["message"],
        "this run waited 15 days for a sign-in, longer than the 14-day limit, and was ended"
    );
    // The error kept is the one that paused the run, with only its message replaced.
    assert_eq!(error["class"], "auth_required");
    assert_eq!(sent, 1, "the resume sends nothing");
}

#[tokio::test]
async fn a_sign_in_pause_within_fourteen_days_keeps_its_resume() {
    let (finished, end, sent) = resume_sign_in_pause_after(13 * DAY_MS).await;
    assert_ne!(
        end.as_ref()
            .and_then(|end| end.error.as_ref())
            .map(|error| error.parse()["message"].clone()),
        Some(json!(
            "this run waited 13 days for a sign-in, longer than the 14-day limit, and was ended"
        ))
    );
    assert!(
        finished.paused == Some(broca_protocol::PauseReason::AuthRequired) || sent > 1,
        "a young pause resumes as before: {finished:?}, {sent} sent"
    );
}

#[tokio::test]
async fn a_session_whose_executor_cant_ask_does_not_ask() {
    let mut case = Case::new(vec![("A", vec![Reply::Tool, wall()])], vec![]);
    case.can_ask = false;
    let ran = run_case(case).await;
    assert_eq!(ran.reason(), RunFinishReason::Error);
    assert!(ran.asked.is_empty());
}

/// A wall that resets soon, on a run that consented to wait, pauses on the same account as
/// today, and routing isn't asked.
#[tokio::test]
async fn a_wall_today_answers_with_a_timed_pause_pauses_and_does_not_ask() {
    let mut case = Case::new(
        vec![(
            "A",
            vec![
                Reply::Tool,
                Reply::Wall {
                    window: "five_hour",
                    resets_at_ms: NOW + 60_000,
                },
            ],
        )],
        vec![],
    );
    case.account_limit_pause = true;
    case.wait = broca_core::SameAccountWait::Minutes(15);
    case.accepted_at_ms = Some(NOW - 1_000);
    let ran = run_case(case).await;
    let finished = ran.finished.as_ref().unwrap();
    assert_eq!(
        finished.paused,
        Some(broca_protocol::caller::PauseReason::AccountLimit)
    );
    assert!(ran.asked.is_empty());
    assert!(ran.auth_refreezes().is_empty());
    // Its resume continues on its own account: the executor doesn't ask routing for another.
    assert!(
        !broca_session_loop::account_move::resume_can_record_account_change(
            ran.operations.run.as_ref().unwrap()
        )
    );
}

/// A wall that resets in a minute.
fn short_wall() -> Reply {
    Reply::Wall {
        window: "five_hour",
        resets_at_ms: NOW + 60_000,
    }
}

/// A run that consented to wait on its account, on API keys.
fn waiting(accounts: Vec<(&'static str, Vec<Reply>)>, answers: Vec<Scripted>) -> Case {
    Case {
        account_limit_pause: true,
        wait: broca_core::SameAccountWait::Minutes(15),
        ..Case::new(accounts, answers)
    }
}

/// An API key names no account, neither in its selection nor in its attempts. It is an account of
/// its own: a wall that resets soon pauses the run on the key that accepted the step before.
#[tokio::test]
async fn a_short_wall_on_an_api_key_that_accepted_a_request_pauses_the_run() {
    let ran = run_case(waiting(
        vec![("key-1", vec![Reply::Tool, short_wall()])],
        vec![],
    ))
    .await;
    assert_eq!(
        ran.finished.as_ref().unwrap().paused,
        Some(broca_protocol::caller::PauseReason::AccountLimit)
    );
    assert!(ran.asked.is_empty());
    let pause = ran.operations.run.as_ref().unwrap();
    let pause = pause.account_limit_pause.as_ref().unwrap();
    assert_eq!(pause["credential_id"], "cred-key-1");
    assert_eq!(pause["account_ref"], Value::Null);
    assert_eq!(ran.accepted_by_key[0], AcceptedSendEvidence::At(NOW));
    assert_eq!(ran.accepted_by_key[1], AcceptedSendEvidence::None);
    assert!(pause["resume_not_before_ms"].as_u64() >= Some(NOW + 60_000));
}

/// A key that accepted nothing has no prompt cache to wait for.
#[tokio::test]
async fn a_short_wall_on_an_api_key_that_accepted_nothing_does_not_pause() {
    let mut case = waiting(vec![("key-1", vec![short_wall()])], vec![]);
    case.can_ask = false;
    let ran = run_case(case).await;
    assert_eq!(ran.reason(), RunFinishReason::Error);
}

/// The session's records keep what each key accepted apart, although no attempt names its key:
/// only the start of the run it belongs to does.
#[tokio::test]
async fn the_records_say_which_api_key_accepted_a_request() {
    let mut case = waiting(vec![("key-1", vec![Reply::Answer])], vec![]);
    case.compaction = Some(Arc::new(Compactor::default()));
    case.next = Some("key-2");
    let ran = run_case(case).await;
    assert_eq!(ran.reason(), RunFinishReason::Completed);
    assert_eq!(
        ran.accepted_by_key,
        [
            AcceptedSendEvidence::At(NOW),
            AcceptedSendEvidence::At(NOW),
            AcceptedSendEvidence::None,
        ]
    );
}

/// Two walls in one step with three accounts: A, then B, then C, and the second question
/// names the account the first offer gave and its decision.
#[tokio::test]
async fn two_walls_in_one_step_move_from_a_to_b_to_c() {
    let ran = run_case(Case::new(
        vec![
            ("A", vec![Reply::Tool, wall()]),
            ("B", vec![wall()]),
            ("C", vec![Reply::Answer]),
        ],
        vec![offer("B"), offer("C")],
    ))
    .await;
    assert_eq!(ran.reason(), RunFinishReason::Completed);
    assert_eq!(
        ran.attempts(),
        vec![
            (1, 0, "A".into()),
            (2, 0, "A".into()),
            (2, 1, "B".into()),
            (2, 2, "C".into())
        ]
    );
    let second = &ran.asked[1];
    assert_eq!(second.account, "B");
    assert_eq!(second.credential_id, "cred-B");
    assert_eq!(second.decision_id.as_deref(), Some("decision-B"));
    assert_eq!(second.refused, vec!["A".to_owned(), "B".to_owned()]);
    assert_eq!(
        ran.auth_refreezes(),
        vec![routed("B", "decision-B"), routed("C", "decision-C")]
    );
    let on_c = ran.sent_on("C");
    assert_eq!(on_c[0].first_attempt, 2);
    assert_eq!(rendered(&ran.sent_on("A")[1].opts), rendered(&on_c[0].opts));
}

/// A head's turn stays one across moves: the question at the second wall, asked after the run
/// moved to B, still names the run as a head's turn, as the first did.
#[tokio::test]
async fn a_head_turn_names_itself_at_every_wall() {
    let ran = run_case(Case {
        head_turn: true,
        ..Case::new(
            vec![
                ("A", vec![Reply::Tool, wall()]),
                ("B", vec![wall()]),
                ("C", vec![Reply::Answer]),
            ],
            vec![offer("B"), offer("C")],
        )
    })
    .await;
    assert_eq!(ran.reason(), RunFinishReason::Completed);
    let named: Vec<_> = ran
        .asked
        .iter()
        .map(|asked| (asked.account.as_str(), asked.head_turn))
        .collect();
    assert_eq!(named, [("A", true), ("B", true)]);
}

/// A run admitted under a caller's routing selection names that selection as its predecessor on
/// its first question, as routing's continue requires (contract 0.7.34), and the decision of
/// the offer it moved on after that.
#[tokio::test]
async fn a_selection_backed_run_names_its_selection_first_and_then_the_offer() {
    let ran = run_case(Case {
        route_decision: Some("dec-select"),
        ..Case::new(
            vec![
                ("A", vec![Reply::Tool, wall()]),
                ("B", vec![wall()]),
                ("C", vec![Reply::Answer]),
            ],
            vec![offer("B"), offer("C")],
        )
    })
    .await;
    assert_eq!(ran.reason(), RunFinishReason::Completed);
    let named: Vec<_> = ran
        .asked
        .iter()
        .map(|asked| asked.decision_id.as_deref())
        .collect();
    assert_eq!(named, [Some("dec-select"), Some("decision-B")]);
}

/// Later walls in the step go back to an account that refused it once, and never to one that
/// refused it twice, whatever accounts came between.
#[tokio::test]
async fn a_step_never_moves_back_to_an_account_that_refused_it_twice() {
    let ran = run_case(Case::new(
        vec![
            ("A", vec![Reply::Tool, wall()]),
            ("B", vec![wall()]),
            ("A", vec![wall()]),
            ("B", vec![wall()]),
            ("A", vec![Reply::Answer]),
        ],
        vec![offer("B"), offer("A"), offer("B"), offer("A")],
    ))
    .await;
    assert_eq!(ran.reason(), RunFinishReason::Error);
    assert_eq!(
        ran.auth_refreezes(),
        vec![
            routed("B", "decision-B"),
            routed("A", "decision-A"),
            routed("B", "decision-B")
        ]
    );
    assert_eq!(ran.sent.len(), 5, "one accepted step, then A, B, A and B");
}

/// A run that moved pauses for a restart, and its resume continues on the account it moved
/// to, under the render config the move refroze and the model list it started with: no drift,
/// and no second refreeze.
#[tokio::test]
async fn a_moved_run_resumes_on_the_account_it_moved_to() {
    let backend = MemoryBackend::default();
    let mut session = session(&backend).await;
    let mut parts = MemoryParts::default();
    let sent = Arc::new(Mutex::new(Vec::new()));
    let log: Log = Arc::default();
    let stop = tokio_util::sync::CancellationToken::new();
    let provider: Box<dyn Provider> =
        Box::new(Account::new("A", vec![Reply::Tool, wall()], &sent, &log));
    let b = Account::new("B", vec![Reply::Tool], &sent, &log);
    let routing = Routing {
        answers: Mutex::new(
            vec![Scripted::Offer {
                account: "B",
                valid_until_ms: NOW + OFFER_VALID_MS,
                persona: true,
            }]
            .into(),
        ),
        providers: Mutex::new(HashMap::from([(
            "B".to_owned(),
            Box::new(b) as Box<dyn Provider>,
        )])),
        asked: Default::default(),
        adopted: Default::default(),
        live: None,
    };
    let a = routed("A", "decision-A");
    let mut request = request();
    request.on_restart = Some(broca_protocol::request::OnRestart::Resume);
    let control = broca_core::RunControl {
        cancel: Some(Default::default()),
        auth_selection: Some(a.clone()),
        trust_id: Some("list-a".into()),
        ..Default::default()
    };
    let now = || NOW;
    let admission = broca_session_loop::admit::admission(
        &mut request,
        &control,
        &provider,
        Writer::operations(&session),
        Some(now()),
    )
    .unwrap();
    let tools = StubToolPlane::new().with_canned_text("read", "fn main() {}");
    let first = seams(
        &provider,
        &tools,
        &now,
        Some(&routing),
        &log,
        a,
        Default::default(),
        stop.clone(),
    );
    let mut writer = Logging {
        session: &mut session,
        log: Arc::clone(&log),
        refuse_moves: false,
        // The runner is asked to stop once step 2's batch, run after the move, is durable: the
        // run pauses for a restart at the next boundary.
        paid_fixture: None,
        stop_after_batches: Some((2, stop.clone())),
    };
    let paused = broca_session_loop::run::run(&mut writer, &mut parts, admission, &first)
        .await
        .unwrap();
    assert_eq!(
        paused.paused,
        Some(broca_protocol::caller::PauseReason::Restart),
        "{paused:?} {:#?}",
        log.lock().unwrap()
    );
    drop(first);
    // What the executor reads before it admits the resume: the run moved at a wall, and its
    // restart pause's resume can record another account if routing gives one.
    assert!(broca_session_loop::account_move::moved_at_a_wall(
        RUN,
        &writer.session.open_log_records().await.unwrap()
    ));
    assert!(
        broca_session_loop::account_move::resume_can_record_account_change(
            writer.operations().run.as_ref().unwrap()
        )
    );

    // The runner starts again. The executor admits the resume from the run's recorded config,
    // which names B and B's render config (see `run_config_of_run`).
    let recorded = broca_session_loop::run::run_config_of_run(
        writer.operations().run.as_ref().unwrap(),
        &parts,
    )
    .unwrap();
    let b = routed("B", "decision-B");
    assert_eq!(recorded.auth_selection.as_ref(), Some(&b));
    assert_eq!(recorded.frozen_render_config, render_config("B"));
    assert_eq!(
        recorded.trust_id.as_deref(),
        Some("list-a"),
        "the move changes the account, not the model list the settings came from"
    );
    let resumed_on: Box<dyn Provider> =
        Box::new(Account::new("B", vec![Reply::Answer], &sent, &log));
    let second = seams(
        &resumed_on,
        &tools,
        &now,
        Some(&routing),
        &log,
        b.clone(),
        Default::default(),
        Default::default(),
    );
    let finished = broca_session_loop::resume(&mut writer, &parts, &second)
        .await
        .unwrap();
    assert_eq!(finished.reason, RunFinishReason::Completed);
    drop(second);
    let records = session.open_log_records().await.unwrap();
    let refreezes = records
        .iter()
        .filter(|(_, record)| matches!(record, Record::AuthRefrozen(_)))
        .count();
    let config_refreezes = records
        .iter()
        .filter(|(_, record)| matches!(record, Record::ConfigRefrozen(_)))
        .count();
    assert_eq!((refreezes, config_refreezes), (1, 1));
    let sent = sent.lock().unwrap();
    let last = sent.last().unwrap();
    assert_eq!((last.account.as_str(), last.step), ("B", 3));
    assert_eq!(
        last.opts
            .step_context
            .as_ref()
            .unwrap()
            .account_ref
            .as_deref(),
        Some("B")
    );
}

/// The ride before a step entered again after a move compares the account of the run's last
/// accepted request (its admission before the move) with the account it moved to, so the
/// compaction provider hears `account_change`: the two send contexts name different accounts,
/// and the rule (`ride_causes`) names the change exactly when both name one and they differ.
#[test]
fn the_ride_after_a_move_compares_the_old_account_with_the_new_one() {
    let context = |account: &str| {
        let mut request = request();
        let control = broca_core::RunControl {
            auth_selection: Some(routed(account, &format!("decision-{account}"))),
            ..Default::default()
        };
        let provider: Box<dyn Provider> = Box::new(Account::new(
            account,
            Vec::new(),
            &Arc::default(),
            &Arc::default(),
        ));
        let admission = broca_session_loop::admit::admission(
            &mut request,
            &control,
            &provider,
            &Operations::default(),
            Some(NOW),
        )
        .unwrap();
        broca_core::compaction_v2::host::context_of(
            &broca_session_loop::compaction::frozen(&admission),
            None,
        )
    };
    let (before, after) = (context("A"), context("B"));
    assert!(before.account.is_some() && after.account.is_some());
    assert_ne!(before.account, after.account);
    assert_eq!(before.model, after.model);
    assert_eq!(before.surface, after.surface);
}

/// The context limit a compacted run freezes.
const COMPACTED_LIMIT: u64 = 200_000;

/// A plan that names a compaction provider, for a run with `tools`.
fn compacted_manifest(tools: &[broca_protocol::Tool]) -> Arc<broca_records::record::PlanManifest> {
    let tools = Arc::new(tools.to_vec());
    Arc::new(broca_records::record::PlanManifest {
        route_providers: Vec::new(),
        rich_ui: None,
        plan: broca_records::record::OpaqueJson::from_json_text(
            json!({
                "tool_items": [{"provider": "provider"}],
                "compaction_item": {"provider": "compactor", "preset": "head", "params": {}},
                "composition": {},
                "render_tags": true,
            })
            .to_string(),
        )
        .unwrap(),
        plan_identity: "plan-compacted".into(),
        composition_digest: "composition-1".into(),
        fetches: vec![broca_records::record::ProviderFetch {
            provider: "provider".into(),
            outcome: broca_records::record::FetchOutcome::Answered {
                catalog_digest: "catalog-1".into(),
                tools: Arc::clone(&tools),
                text: None,
                result_ops: None,
                reply: None,
                declarations_frozen: None,
                reference_slots: None,
            },
        }],
        tools,
        system_text: "You compact.".into(),
        system_digest: "system-1".into(),
        join_version: 1,
        role_versions: [("tool-provider".to_string(), "v1".to_string())].into(),
        declarations: Vec::new(),
    })
}

/// A compaction provider that records every ride and answers it from a script: `nothing`, or
/// a view that shortens the tool output it was told about.
#[derive(Default)]
struct Compactor {
    /// Whether rides are answered with a view.
    view: bool,
    rides: Mutex<Vec<Value>>,
    /// The tool part the notices named last: its entry id, part id and digest. The run has one.
    tool_part: Mutex<Option<(String, String, String)>>,
}

impl Compactor {
    fn remember(&self, value: &Value) {
        match value {
            Value::Object(members) => {
                if let (Some(mid), Some(parts)) = (
                    members.get("mid").and_then(Value::as_str),
                    members.get("parts").and_then(Value::as_array),
                ) {
                    if let Some(tool) = parts.iter().find(|part| part["kind"] == "tool") {
                        // The newest digest wins: a replacement names the completed output,
                        // not the running call an earlier notice described.
                        *self.tool_part.lock().unwrap() = Some((
                            mid.to_owned(),
                            tool["id"].as_str().unwrap().to_owned(),
                            tool["digest"].as_str().unwrap().to_owned(),
                        ));
                    }
                }
                members.values().for_each(|member| self.remember(member));
            }
            Value::Array(items) => items.iter().for_each(|item| self.remember(item)),
            _ => {}
        }
    }
}

#[async_trait::async_trait]
impl broca_core::CompactionPlane for Compactor {
    async fn setup(
        &self,
        _: &str,
        _: &broca_protocol::BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        _: broca_core::compaction_provider::setup::SetupRequest,
    ) -> Result<
        broca_core::compaction_provider::setup::SetupAnswer,
        broca_core::CompactionUnavailable,
    > {
        panic!("a session on the current compaction contract never calls the first protocol")
    }

    async fn provider_capabilities(&self, _: &str) -> broca_core::ProviderCapabilities {
        broca_core::ProviderCapabilities::Declared(Vec::new())
    }

    async fn call_v2(
        &self,
        _: &str,
        _: &broca_protocol::BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        method: &str,
        params: Value,
        _: u64,
    ) -> Result<Box<serde_json::value::RawValue>, broca_core::compaction_v2::runtime::CallError>
    {
        self.remember(&params);
        let answer = match method {
            "compaction.setup" => json!({"answer": "ready"}),
            "compaction.notice" => json!({"answer": "received"}),
            "compaction.ride" => {
                self.rides.lock().unwrap().push(params);
                let part = self.tool_part.lock().unwrap().clone();
                match part.filter(|_| self.view) {
                    None => json!({"answer": "nothing"}),
                    Some((mid, part, expect)) => {
                        use cortexkit_role_compaction::view::{Edit, EditOp, View};
                        let view = View::seal(
                            1,
                            vec![Edit::new(
                                1,
                                EditOp::Replace {
                                    mid,
                                    part,
                                    field: "output".into(),
                                    value: json!("compacted tool output"),
                                    expect: expect.into(),
                                },
                            )],
                        );
                        json!({"answer": "view", "view": view})
                    }
                }
            }
            other => panic!("unexpected compaction method {other}"),
        };
        Ok(serde_json::value::to_raw_value(&answer).unwrap())
    }
}

/// On a compacted session, the step entered again on the new account rides first, naming the
/// account change, and with no view to apply sends the refused request's bytes.
#[tokio::test]
async fn a_move_on_a_compacted_session_rides_with_account_change() {
    let compactor = Arc::new(Compactor::default());
    let mut case = Case::new(
        vec![("A", vec![Reply::Tool, wall()]), ("B", vec![Reply::Answer])],
        vec![offer("B")],
    );
    case.compaction = Some(Arc::clone(&compactor));
    let ran = run_case(case).await;
    assert_eq!(ran.reason(), RunFinishReason::Completed, "{:#?}", ran.log);
    let rides = compactor.rides.lock().unwrap().clone();
    assert_eq!(
        rides.len(),
        1,
        "one ride, before the re-sent request: {rides:#?}"
    );
    assert_eq!(
        rides[0]["causes"],
        json!(["account_change"]),
        "{:#}",
        rides[0]
    );
    let (refused, resent) = (ran.sent_on("A")[1], ran.sent_on("B")[0]);
    assert_eq!(rendered(&refused.opts), rendered(&resent.opts));
    assert!(!ran
        .records
        .iter()
        .any(|(_, record)| matches!(record, Record::ViewApplied(_))));
}

/// The next run of a compacted session compares its account with the one the run before it moved
/// to, not with the one that run started on: staying there is no change, and going back is one.
#[tokio::test]
async fn the_next_run_compares_with_the_account_the_moved_run_ended_on() {
    for (next, expected) in [("B", None), ("A", Some(json!(["account_change"])))] {
        let compactor = Arc::new(Compactor::default());
        let mut case = Case::new(
            vec![("A", vec![Reply::Tool, wall()]), ("B", vec![Reply::Answer])],
            vec![offer("B")],
        );
        case.compaction = Some(Arc::clone(&compactor));
        case.next = Some(next);
        run_case(case).await;
        let rides = compactor.rides.lock().unwrap().clone();
        let after_the_move = rides.get(1).map(|ride| ride["causes"].clone());
        assert_eq!(after_the_move, expected, "next run on {next}: {rides:#?}");
    }
}

/// On a compacted session whose provider answers the move's ride with a newer view, the re-sent
/// request renders under it, and the step records the view it applied.
#[tokio::test]
async fn a_move_applies_the_view_its_ride_brings_to_the_re_sent_request() {
    let compactor = Arc::new(Compactor {
        view: true,
        ..Compactor::default()
    });
    let mut case = Case::new(
        vec![("A", vec![Reply::Tool, wall()]), ("B", vec![Reply::Answer])],
        vec![offer("B")],
    );
    case.compaction = Some(Arc::clone(&compactor));
    let ran = run_case(case).await;
    assert_eq!(ran.reason(), RunFinishReason::Completed, "{:#?}", ran.log);
    let rides = compactor.rides.lock().unwrap().clone();
    assert_eq!(rides.len(), 1, "{rides:#?}");
    assert_eq!(rides[0]["causes"], json!(["account_change"]));
    let applied: Vec<_> = ran
        .records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::ViewApplied(applied) => Some((applied.step_id, applied.version)),
            _ => None,
        })
        .collect();
    assert_eq!(
        applied,
        vec![(2, 1)],
        "tool part {:?}\nride {:#}\nlog {:#?}",
        compactor.tool_part.lock().unwrap(),
        rides[0],
        ran.log
    );
    let (refused, resent) = (ran.sent_on("A")[1], ran.sent_on("B")[0]);
    let text = |sent: &Sent| String::from_utf8(rendered(&sent.opts)).unwrap();
    // The step-1 tool result the view replaces: what the refused request carried, and what the
    // re-sent one no longer does.
    let original = "not in this run's capability manifest";
    assert!(text(refused).contains(original), "{}", text(refused));
    assert!(!text(refused).contains("compacted tool output"));
    assert!(!text(resent).contains(original), "{}", text(resent));
    assert!(text(resent).contains("compacted tool output"));
}

/// The run of the first test, on `session`, as a session's store actor runs it: a wall on A at
/// step 2, routing offering B with a persona to refreeze, step 2 answered on B. Its outcome and
/// the requests it sent.
async fn moving_run(
    session: &mut Session<&MemoryBackend>,
    parts: &mut MemoryParts,
) -> (
    Result<broca_session_loop::Finished, broca_session_loop::LoopError>,
    Vec<Sent>,
) {
    let sent = Arc::new(Mutex::new(Vec::new()));
    let log: Log = Arc::default();
    let provider: Box<dyn Provider> =
        Box::new(Account::new("A", vec![Reply::Tool, wall()], &sent, &log));
    let routing = moving_routing(&sent, &log);
    let a = routed("A", "decision-A");
    let mut request = request();
    request.on_restart = Some(broca_protocol::request::OnRestart::Resume);
    let control = broca_core::RunControl {
        cancel: Some(Default::default()),
        auth_selection: Some(a.clone()),
        ..Default::default()
    };
    let now = || NOW;
    let admission = broca_session_loop::admit::admission(
        &mut request,
        &control,
        &provider,
        Writer::operations(&*session),
        Some(now()),
    )
    .unwrap();
    let tools = StubToolPlane::new().with_canned_text("read", "fn main() {}");
    let seams = seams(
        &provider,
        &tools,
        &now,
        Some(&routing),
        &log,
        a,
        Default::default(),
        Default::default(),
    );
    let finished = broca_session_loop::run::run(session, parts, admission, &seams).await;
    drop(seams);
    let sent = sent.lock().unwrap().clone();
    (finished, sent)
}

/// Routing that offers B, whose provider answers the step it is given.
fn moving_routing(sent: &Arc<Mutex<Vec<Sent>>>, log: &Log) -> Routing {
    Routing {
        answers: Mutex::new(
            vec![Scripted::Offer {
                account: "B",
                valid_until_ms: NOW + OFFER_VALID_MS,
                persona: true,
            }]
            .into(),
        ),
        providers: Mutex::new(HashMap::from([(
            "B".to_owned(),
            Box::new(Account::new("B", vec![Reply::Answer], sent, log)) as Box<dyn Provider>,
        )])),
        asked: Default::default(),
        adopted: Default::default(),
        live: None,
    }
}

/// A crash at every point of the move, then a restart: the store reopened from what it holds,
/// and the run resumed through the real loop.
///
/// This lives here rather than in broca-crash-harness because the move exists only on the
/// session store, whose appends are atomic: a crash falls between appends (the store fails
/// every write after the `n`th), never inside the batch that holds the config and account
/// refreezes. The crash harness drives only the older storage's log.
///
/// At every crash point: no attempt names B unless the record moving the run to B precedes it;
/// the config and account refreezes are both there or both absent; the run's fold names the
/// account of the newest refreeze; and a resume renders the run's request from the log, on the
/// account and with the persona `run_config_of_run` reads, the same bytes the run sends without
/// a crash, with no drift refusal.
#[tokio::test]
async fn a_crash_at_every_point_of_a_move_resumes_on_what_the_log_holds() {
    // The step-2 request the run sends without a crash, on either account.
    let reference = {
        let backend = MemoryBackend::default();
        let mut session = session(&backend).await;
        let mut parts = MemoryParts::default();
        let (finished, sent) = moving_run(&mut session, &mut parts).await;
        assert_eq!(finished.unwrap().reason, RunFinishReason::Completed);
        let step2: Vec<_> = sent.iter().filter(|sent| sent.step == 2).collect();
        assert_eq!(step2.len(), 2);
        assert_eq!(rendered(&step2[0].opts), rendered(&step2[1].opts));
        rendered(&step2[0].opts)
    };
    let mut crashes = 0;
    let mut resumed_sends = 0;
    let mut attempts_on_b_checked = 0;
    for mutations in 0.. {
        let backend = MemoryBackend::default();
        let mut session = session(&backend).await;
        let mut parts = MemoryParts::default();
        backend.crash_after(Some(mutations));
        let (outcome, _) = moving_run(&mut session, &mut parts).await;
        backend.crash_after(None);
        if outcome.is_ok() {
            break;
        }
        crashes += 1;
        drop(session);
        let mut loaded = Session::load(
            &backend,
            SessionAddr("0123456789abcdef".into()),
            &SessionTriple {
                project_root: "/project".into(),
                harness: "account-move".into(),
                session: "s1".into(),
            },
            &DeploymentKey::new(1, &[7; 32]),
        )
        .await
        .unwrap();
        let context = format!("crash after {mutations} writes");
        let records = loaded.open_log_records().await.unwrap();
        // 1. No attempt on B before the record that moves the run to B.
        let mut moved_to_b = false;
        for (_, record) in &records {
            match record {
                Record::AuthRefrozen(auth) if auth.auth_selection["account_ref"] == "B" => {
                    moved_to_b = true;
                }
                Record::Attempt(attempt) if attempt.served_account_ref.as_deref() == Some("B") => {
                    assert!(moved_to_b, "{context}: an attempt on B before the move");
                    attempts_on_b_checked += 1;
                }
                _ => {}
            }
        }
        // 2. The config and account refreezes are written together or not at all.
        let count = |is: fn(&Record) -> bool| records.iter().filter(|(_, r)| is(r)).count();
        let configs = count(|record| matches!(record, Record::ConfigRefrozen(_)));
        let auths = count(|record| matches!(record, Record::AuthRefrozen(_)));
        assert_eq!(configs, auths, "{context}");
        let Some(run) = loaded.operations.run.clone() else {
            continue;
        };
        // 3. The fold names the newest refreeze's account.
        let newest = records.iter().rev().find_map(|(_, record)| match record {
            Record::AuthRefrozen(auth) => Some(auth.auth_selection.clone()),
            _ => None,
        });
        assert_eq!(run.refrozen_auth, newest, "{context}");
        if run.finished.is_some() {
            continue;
        }
        // 4. The restart resumes the run on what the log holds.
        let recorded = broca_session_loop::run::run_config_of_run(&run, &parts).unwrap();
        let selection = recorded.auth_selection.clone().unwrap();
        let account = selection.account_ref.clone().unwrap();
        assert_eq!(account, if moved_to_b { "B" } else { "A" }, "{context}");
        let sent = Arc::new(Mutex::new(Vec::new()));
        let log: Log = Arc::default();
        // A answers the steps the log has no answer for yet: step 1's tool call, then the wall.
        let step_one_ended = records
            .iter()
            .any(|(_, record)| matches!(record, Record::StepEnd(end) if end.step_id == 1));
        let replies = if account == "A" && step_one_ended {
            vec![wall()]
        } else if account == "A" {
            vec![Reply::Tool, wall()]
        } else {
            vec![Reply::Answer]
        };
        let mut resumed_on = Account::new(&account, replies, &sent, &log);
        resumed_on.render_config = recorded.frozen_render_config.clone();
        let resumed_on: Box<dyn Provider> = Box::new(resumed_on);
        let routing = moving_routing(&sent, &log);
        let tools = StubToolPlane::new().with_canned_text("read", "fn main() {}");
        let now = || NOW;
        let seams = seams(
            &resumed_on,
            &tools,
            &now,
            Some(&routing),
            &log,
            selection,
            Default::default(),
            Default::default(),
        );
        let finished = broca_session_loop::resume(&mut loaded, &parts, &seams)
            .await
            .unwrap_or_else(|error| panic!("{context}: {error:?}"));
        drop(seams);
        assert_eq!(finished.reason, RunFinishReason::Completed, "{context}");
        let sent = sent.lock().unwrap().clone();
        for request in sent.iter().filter(|sent| sent.step == 2) {
            resumed_sends += 1;
            assert_eq!(rendered(&request.opts), reference, "{context}");
            assert_eq!(
                request
                    .opts
                    .step_context
                    .as_ref()
                    .unwrap()
                    .account_ref
                    .as_deref(),
                Some(request.account.as_str()),
                "{context}"
            );
        }
        let after = loaded.open_log_records().await.unwrap();
        assert!(
            !after
                .iter()
                .any(|(_, record)| matches!(record, Record::RunEnd(end) if end.error.is_some())),
            "{context}: no drift refusal"
        );
    }
    assert!(crashes > 5, "the run was cut at {crashes} points");
    assert!(resumed_sends > 0, "some resume sent step 2 again");
    assert!(
        attempts_on_b_checked > 0,
        "some cut kept an attempt on B, so check 1 ran"
    );
}
/// A run on A pauses for a restart after its first step, then resumes on `account` (routing
/// gave it that one) with a provider rendering `render`. What the resume did: its end, the log
/// and the requests sent.
async fn resume_paused_run_on(
    account: &str,
    render: Value,
) -> (
    Result<broca_session_loop::Finished, broca_session_loop::LoopError>,
    Vec<(u64, Record)>,
    Vec<Sent>,
) {
    resume_paused_run_from(render_config("A"), account, render).await
}

/// [`resume_paused_run_on`], with the run first rendering on A under `first`.
async fn resume_paused_run_from(
    first: Value,
    account: &str,
    render: Value,
) -> (
    Result<broca_session_loop::Finished, broca_session_loop::LoopError>,
    Vec<(u64, Record)>,
    Vec<Sent>,
) {
    let backend = MemoryBackend::default();
    let mut session = session(&backend).await;
    let mut parts = MemoryParts::default();
    let sent = Arc::new(Mutex::new(Vec::new()));
    let log: Log = Arc::default();
    let stop = tokio_util::sync::CancellationToken::new();
    let mut on_a = Account::new("A", vec![Reply::Tool], &sent, &log);
    on_a.render_config = first;
    let provider: Box<dyn Provider> = Box::new(on_a);
    let a = routed("A", "decision-A");
    let mut request = request();
    request.on_restart = Some(broca_protocol::request::OnRestart::Resume);
    let control = broca_core::RunControl {
        cancel: Some(Default::default()),
        auth_selection: Some(a.clone()),
        ..Default::default()
    };
    let now = || NOW;
    let admission = broca_session_loop::admit::admission(
        &mut request,
        &control,
        &provider,
        Writer::operations(&session),
        Some(now()),
    )
    .unwrap();
    let tools = StubToolPlane::new().with_canned_text("read", "fn main() {}");
    let first = seams(
        &provider,
        &tools,
        &now,
        None,
        &log,
        a,
        Default::default(),
        stop.clone(),
    );
    let mut writer = Logging {
        session: &mut session,
        log: Arc::clone(&log),
        refuse_moves: false,
        paid_fixture: None,
        stop_after_batches: Some((1, stop.clone())),
    };
    let paused = broca_session_loop::run::run(&mut writer, &mut parts, admission, &first)
        .await
        .unwrap();
    assert_eq!(
        paused.paused,
        Some(broca_protocol::caller::PauseReason::Restart)
    );
    drop(first);
    let mut resumed_on = Account::new(account, vec![Reply::Answer], &sent, &log);
    resumed_on.render_config = render;
    let resumed_on: Box<dyn Provider> = Box::new(resumed_on);
    let second = seams(
        &resumed_on,
        &tools,
        &now,
        None,
        &log,
        routed(account, &format!("decision-{account}")),
        Default::default(),
        Default::default(),
    );
    let finished = broca_session_loop::resume(&mut writer, &parts, &second).await;
    drop(second);
    let records = session.open_log_records().await.unwrap();
    let sent = sent.lock().unwrap().clone();
    (finished, records, sent)
}

/// A paused run that resumes on another account than it ran on, after provider calls, takes
/// the provider's persona refrozen for that account: the config and the account are refrozen
/// in one batch, and the next request goes out on the new account.
#[tokio::test]
async fn a_resume_on_another_account_refreezes_the_persona_with_it() {
    let (finished, records, sent) = resume_paused_run_on("C", render_config("C")).await;
    assert_eq!(
        finished.unwrap().reason,
        RunFinishReason::Completed,
        "{records:#?}"
    );
    let refreezes: Vec<_> = records
        .iter()
        .filter_map(|(seq, record)| match record {
            Record::ConfigRefrozen(config) => Some((*seq, config.render_config.clone())),
            Record::AuthRefrozen(auth) => Some((*seq, auth.auth_selection["account_ref"].clone())),
            _ => None,
        })
        .collect();
    assert_eq!(refreezes.len(), 2, "{refreezes:#?}");
    assert_eq!(refreezes[0].1, render_config("C"));
    assert_eq!(refreezes[1].1, json!("C"));
    // A resume's refreeze is not a move at a wall: a later resume of this run keeps C.
    assert!(!broca_session_loop::account_move::moved_at_a_wall(
        RUN, &records
    ));
    assert_eq!(
        refreezes[0].0 + 1,
        refreezes[1].0,
        "one batch, config first"
    );
    let last = sent.last().unwrap();
    assert_eq!((last.account.as_str(), last.step), ("C", 2));
}

/// Any other change of the render config after a provider call still ends the run, account
/// change or not, and so does a persona change without one.
#[tokio::test]
async fn a_resume_whose_config_changes_beyond_the_persona_still_ends_the_run() {
    let mut beyond = render_config("C");
    beyond["other"] = json!(1);
    for (account, render) in [("C", beyond), ("A", render_config("C"))] {
        let (finished, records, sent) = resume_paused_run_on(account, render).await;
        assert_eq!(finished.unwrap().reason, RunFinishReason::Interrupted);
        assert!(!records
            .iter()
            .any(|(_, record)| matches!(record, Record::ConfigRefrozen(_))));
        assert_eq!(sent.len(), 1, "only the first step was sent");
    }
}

/// A render config naming `account`'s persona, with a refusal-fallback model whose own config
/// names `fallback_account`'s, as an eligible Claude OAuth episode freezes it.
fn render_config_with_fallback(account: &str, fallback_account: &str) -> Value {
    let mut config = render_config(account);
    config["refusal_fallback"] = json!({
        "model": {"provider_module_id": "stub", "model_id": "fallback"},
        "frozen": {"claude_code_persona": {"account_uuid": fallback_account}, "wire_model_id": "fallback"},
    });
    config
}

/// A paused run whose render config holds a refusal-fallback config resumes on another account
/// only when the fallback's persona follows the account too: one left naming the old account
/// is a change beyond the persona, and ends the run.
#[tokio::test]
async fn a_resume_on_another_account_refreezes_the_fallbacks_persona_too() {
    let (finished, records, sent) = resume_paused_run_from(
        render_config_with_fallback("A", "A"),
        "C",
        render_config_with_fallback("C", "C"),
    )
    .await;
    assert_eq!(
        finished.unwrap().reason,
        RunFinishReason::Completed,
        "{records:#?}"
    );
    let refrozen: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::ConfigRefrozen(config) => Some(config.render_config.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(refrozen, vec![render_config_with_fallback("C", "C")]);
    assert_eq!(sent.last().map(|sent| sent.account.as_str()), Some("C"));

    let (finished, records, sent) = resume_paused_run_from(
        render_config_with_fallback("A", "A"),
        "C",
        render_config_with_fallback("C", "A"),
    )
    .await;
    assert_eq!(finished.unwrap().reason, RunFinishReason::Interrupted);
    assert!(!records
        .iter()
        .any(|(_, record)| matches!(record, Record::ConfigRefrozen(_))));
    assert_eq!(sent.len(), 1, "only the first step was sent");
}

/// Runs a run on A that walls at step 2 while `script` answers routing, with the runner's stop
/// token handed to the script, and returns how it paused, its records and what was sent; then
/// resumes it on `resume_on`, as the executor does from the run's recorded account, and returns
/// how that ended.
async fn stopped_at_a_wall(
    script: impl FnOnce(tokio_util::sync::CancellationToken) -> Scripted,
    resume_on: &str,
) -> (
    broca_session_loop::Finished,
    Vec<(u64, Record)>,
    broca_session_loop::Finished,
    Vec<Sent>,
) {
    let backend = MemoryBackend::default();
    let mut session = session(&backend).await;
    let mut parts = MemoryParts::default();
    let sent = Arc::new(Mutex::new(Vec::new()));
    let log: Log = Arc::default();
    let stop = tokio_util::sync::CancellationToken::new();
    let provider: Box<dyn Provider> =
        Box::new(Account::new("A", vec![Reply::Tool, wall()], &sent, &log));
    let routing = Routing {
        answers: Mutex::new(vec![script(stop.clone())].into()),
        providers: Mutex::new(HashMap::from([(
            "B".to_owned(),
            Box::new(Account::new("B", vec![Reply::Answer], &sent, &log)) as Box<dyn Provider>,
        )])),
        asked: Default::default(),
        adopted: Default::default(),
        live: None,
    };
    let a = routed("A", "decision-A");
    let mut request = request();
    request.on_restart = Some(broca_protocol::request::OnRestart::Resume);
    let control = broca_core::RunControl {
        cancel: Some(Default::default()),
        auth_selection: Some(a.clone()),
        ..Default::default()
    };
    let now = || NOW;
    let admission = broca_session_loop::admit::admission(
        &mut request,
        &control,
        &provider,
        Writer::operations(&session),
        Some(now()),
    )
    .unwrap();
    let tools = StubToolPlane::new().with_canned_text("read", "fn main() {}");
    let first = seams(
        &provider,
        &tools,
        &now,
        Some(&routing),
        &log,
        a,
        Default::default(),
        stop.clone(),
    );
    let mut writer = Logging {
        session: &mut session,
        log: Arc::clone(&log),
        refuse_moves: false,
        paid_fixture: None,
        stop_after_batches: None,
    };
    let paused = broca_session_loop::run::run(&mut writer, &mut parts, admission, &first)
        .await
        .unwrap();
    drop(first);
    let records = writer.session.open_log_records().await.unwrap();
    let resumed_on: Box<dyn Provider> =
        Box::new(Account::new(resume_on, vec![Reply::Answer], &sent, &log));
    let second = seams(
        &resumed_on,
        &tools,
        &now,
        None,
        &log,
        routed(resume_on, &format!("decision-{resume_on}")),
        Default::default(),
        Default::default(),
    );
    let resumed = broca_session_loop::resume(&mut writer, &parts, &second)
        .await
        .unwrap();
    drop(second);
    let sent = sent.lock().unwrap().clone();
    (paused, records, resumed, sent)
}

/// A stop while routing is asked at a wall doesn't wait for its answer: the run pauses for the
/// restart with nothing recorded about a move, and its resume asks for the walled step again.
#[tokio::test]
async fn a_stop_while_routing_is_asked_pauses_the_run_for_the_restart() {
    let (paused, records, resumed, sent) = stopped_at_a_wall(Scripted::StopWhileAsked, "A").await;
    assert_eq!(
        paused.paused,
        Some(broca_protocol::caller::PauseReason::Restart),
        "{records:#?}"
    );
    assert!(!records
        .iter()
        .any(|(_, record)| matches!(record, Record::AuthRefrozen(_))));
    let Some((_, Record::Pause(pause))) = records.last() else {
        panic!("the run's last record is its pause: {records:#?}");
    };
    assert_eq!(pause.reason, broca_protocol::caller::PauseReason::Restart);
    assert_eq!(resumed.reason, RunFinishReason::Completed);
    let steps: Vec<_> = sent
        .iter()
        .map(|sent| (sent.account.as_str(), sent.step))
        .collect();
    assert_eq!(steps, vec![("A", 1), ("A", 2), ("A", 2)]);
}

/// A stop that comes while the move is written pauses the run for the restart before anything
/// is sent on the new account. The move is durable, so the resume continues on it.
#[tokio::test]
async fn a_stop_while_the_move_is_written_pauses_before_the_new_account_is_sent_to() {
    let (paused, records, resumed, sent) =
        stopped_at_a_wall(|stop| Scripted::OfferThenStop("B", stop), "B").await;
    assert_eq!(
        paused.paused,
        Some(broca_protocol::caller::PauseReason::Restart),
        "{records:#?}"
    );
    let kinds: Vec<_> = records
        .iter()
        .rev()
        .take(3)
        .map(|(_, record)| kind(record))
        .collect();
    assert_eq!(
        kinds,
        vec![
            "Pause".to_owned(),
            "AuthRefrozen".to_owned(),
            "ConfigRefrozen".to_owned()
        ]
    );
    assert_eq!(resumed.reason, RunFinishReason::Completed);
    let steps: Vec<_> = sent
        .iter()
        .map(|sent| (sent.account.as_str(), sent.step))
        .collect();
    assert_eq!(
        steps,
        vec![("A", 1), ("A", 2), ("B", 2)],
        "nothing went to B before the pause; the resume sends step 2 there"
    );
}

/// A run that A refused twice at step 2 moved to B and paused for a restart before sending
/// there. It resumes with that step's refusals read from its log: when B walls too and routing
/// offers A, the offer is refused, so the step never goes back to an account that already
/// refused it twice.
#[tokio::test]
async fn a_resumed_step_never_moves_back_to_an_account_that_refused_it_twice() {
    let backend = MemoryBackend::default();
    let mut session = session(&backend).await;
    let mut parts = MemoryParts::default();
    let sent = Arc::new(Mutex::new(Vec::new()));
    let log: Log = Arc::default();
    let stop = tokio_util::sync::CancellationToken::new();
    let provider: Box<dyn Provider> =
        Box::new(Account::new("A", vec![Reply::Tool, wall()], &sent, &log));
    let first_routing = Routing {
        answers: Mutex::new(vec![offer("A"), Scripted::OfferThenStop("B", stop.clone())].into()),
        providers: Mutex::new(HashMap::from([
            (
                "A".to_owned(),
                Box::new(Account::new("A", vec![wall()], &sent, &log)) as Box<dyn Provider>,
            ),
            (
                "B".to_owned(),
                Box::new(Account::new("B", Vec::new(), &sent, &log)) as Box<dyn Provider>,
            ),
        ])),
        asked: Default::default(),
        adopted: Default::default(),
        live: None,
    };
    let a = routed("A", "decision-A");
    let mut request = request();
    request.on_restart = Some(broca_protocol::request::OnRestart::Resume);
    let control = broca_core::RunControl {
        cancel: Some(Default::default()),
        auth_selection: Some(a.clone()),
        ..Default::default()
    };
    let now = || NOW;
    let admission = broca_session_loop::admit::admission(
        &mut request,
        &control,
        &provider,
        Writer::operations(&session),
        Some(now()),
    )
    .unwrap();
    let tools = StubToolPlane::new().with_canned_text("read", "fn main() {}");
    let first = seams(
        &provider,
        &tools,
        &now,
        Some(&first_routing),
        &log,
        a,
        Default::default(),
        stop.clone(),
    );
    let mut writer = Logging {
        session: &mut session,
        log: Arc::clone(&log),
        refuse_moves: false,
        paid_fixture: None,
        stop_after_batches: None,
    };
    let paused = broca_session_loop::run::run(&mut writer, &mut parts, admission, &first)
        .await
        .unwrap();
    assert_eq!(
        paused.paused,
        Some(broca_protocol::caller::PauseReason::Restart)
    );
    drop(first);
    assert_eq!(
        broca_session_loop::account_move::refused_in_step(
            &writer.session.open_log_records().await.unwrap(),
            RUN,
            2
        ),
        vec![Refusal::usage_limit("A"), Refusal::usage_limit("A")]
    );

    // The resume sends step 2 on B, which walls too; routing offers A.
    let on_b: Box<dyn Provider> = Box::new(Account::new("B", vec![wall()], &sent, &log));
    let second_routing = Routing {
        answers: Mutex::new(
            vec![Scripted::Offer {
                account: "A",
                valid_until_ms: NOW + OFFER_VALID_MS,
                persona: true,
            }]
            .into(),
        ),
        providers: Mutex::new(HashMap::from([(
            "A".to_owned(),
            Box::new(Account::new("A", vec![Reply::Answer], &sent, &log)) as Box<dyn Provider>,
        )])),
        asked: Default::default(),
        adopted: Default::default(),
        live: None,
    };
    let second = seams(
        &on_b,
        &tools,
        &now,
        Some(&second_routing),
        &log,
        routed("B", "decision-B"),
        Default::default(),
        Default::default(),
    );
    let finished = broca_session_loop::resume(&mut writer, &parts, &second)
        .await
        .unwrap();
    drop(second);
    assert_eq!(finished.reason, RunFinishReason::Error);
    let asked = second_routing.asked.lock().unwrap().clone();
    assert_eq!(asked.len(), 1);
    assert_eq!(
        asked[0].refused,
        vec!["A".to_owned(), "A".to_owned(), "B".to_owned()]
    );
    let steps: Vec<_> = sent
        .lock()
        .unwrap()
        .iter()
        .map(|sent| (sent.account.clone(), sent.step))
        .collect();
    assert_eq!(
        steps,
        vec![
            ("A".into(), 1),
            ("A".into(), 2),
            ("A".into(), 2),
            ("B".into(), 2)
        ],
        "step 2 never went back to A"
    );
}
