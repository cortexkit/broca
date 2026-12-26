//! Every place that sends a request to a provider, each with a model list that stops being usable
//! right before that request. The places are the callers of the provider client in
//! `broca-provider`'s transport and of its raw connections in `system_one`;
//! [`every_sender_is_a_known_site`] fails when a file starts sending that this table doesn't know.

use super::*;
use broca_core::provider::ModelsReadFailure;
use broca_core::refusal_fallback::StepRoute;
use broca_core::Provider;
use broca_module_serve::system_one::{
    self, openai_decisions, typesafe, workers_ai, SystemOne, LLM_CLASSIFY_STORE_ROLE,
};
use broca_protocol::{CallOptions, NormalizedEvent, ProviderControl};
use broca_provider::wire::FrozenRenderConfig;
use broca_provider::ProviderHttpClient;
use futures::future::LocalBoxFuture;
use futures::{SinkExt, StreamExt};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_tungstenite::tungstenite::{self, Message as Frame};

mod withdrawal_wait;

/// When the model list of a request stops being usable.
#[derive(Clone, Copy, Debug, PartialEq)]
enum When {
    /// Never: the request is sent, which shows that the other cases stop a real one.
    Never,
    /// Withdrawn before the site is reached.
    Withdrawn,
    /// The same, but wake waiting checks without advancing their clock.
    StalledWithdrawal,
    /// Another list is published before the site is reached.
    Replaced,
    /// Withdrawn while the request's reservation is written.
    Reserving,
    Pending,
}

struct Site {
    name: &'static str,
    /// What the provider receives before the site is reached (see [`Provider::events`]).
    before: &'static [&'static str],
    /// The event the site itself causes when nothing stops it.
    sends: &'static str,
    /// Whether the request is reserved in a journal first.
    reserved: bool,
    run: fn(Arc<Case>) -> LocalBoxFuture<'static, Seen>,
}

macro_rules! sites {
    ($($name:literal, [$($before:literal),*] => $sends:literal, $reserved:literal, $run:expr;)*) => {
        &[$(Site {
            name: $name,
            before: &[$($before),*],
            sends: $sends,
            reserved: $reserved,
            run: |case| Box::pin($run(case)),
        }),*]
    };
}

const SITES: &[Site] = sites![
    "a first attempt", [] => "claude-test", true, |case| http_step(case, vec![]);
    "a retry", ["claude-test"] => "claude-test", true, |case| http_step(case, vec![Reply::Busy]);
    "a retry on the HTTP/1.1 client", ["claude-test"] => "claude-test", true,
        |case| http_step(case, vec![Reply::Dropped]);
    "an uncompressed resend", ["gzip claude-test"] => "claude-test", true, gzip_step;
    "a model fallback", ["claude-test"] => "claude-fallback", true, fallback_step;
    "a socket connection", [] => "connect", false, |case| socket_steps(case, true, 1);
    "the first write on a new socket", ["connect"] => "write gpt-test", true,
        |case| socket_steps(case, true, 1);
    "a write on a reused socket", ["connect", "write gpt-test"] => "write gpt-test", true,
        |case| socket_steps(case, true, 2);
    "a request over HTTPS after a refused socket", ["connect"] => "gpt-test", true,
        |case| socket_steps(case, false, 1);
    "a fork", [] => "claude-test", false, fork;
    "a run resumed after a restart", ["listed"] => "listed", false, |case| resumed(case, false);
    "a run resumed after an approval", ["listed", "listed"] => "listed", false,
        |case| resumed(case, true);
    "a warm without a journal", [] => "claude-test", false, |case| warm(case, false);
    "a warm with a journal", [] => "claude-test", true, |case| warm(case, true);
    "a read of ChatGPT's models for a frozen run", [] => "models", false, models_read;
    "a read of ChatGPT's models during admission", [] => "models", false, models_read_at_admission;
    "a TypeSafe classification", ["jev-1.13.0"] => "jev-1.13.0", false,
        |case| classification(case, system_one::JEV_1_13_0);
    "an OpenAI classification", ["gpt-6-luna"] => "gpt-6-luna", false,
        |case| classification(case, system_one::OPENAI_DECISIONS);
    "a Workers AI classification", ["clef"] => "clef", false,
        |case| classification(case, system_one::CLEF);
    "an extraction", ["clairic"] => "clairic", false, extraction;
    "a completion", [] => "test-ultrafast", false, completion;
];

/// One run of a site.
struct Case {
    name: String,
    before: &'static [&'static str],
    when: When,
    trust: Arc<TestTrust>,
    list_id: Option<&'static str>,
    remembered: bool,
}

/// What a case left behind.
#[derive(Debug, Default)]
struct Seen {
    events: Vec<String>,
    blocked: Option<Blocked>,
    /// The attempts recorded as sent, where the site records attempts.
    attempts: Option<usize>,
    journal: Option<Vec<Option<AttemptEnvelope>>>,
}

/// How the caller was told that its request was held back.
#[derive(Debug, PartialEq)]
enum Blocked {
    /// A provider error's code and cause.
    Error(String, Option<String>),
    /// Surfaces with a code of their own only pass the message on.
    Message(String),
}

impl Blocked {
    fn of(error: &broca_protocol::ProviderError) -> Self {
        Self::Error(error.provider_code.clone().unwrap(), error.cause.clone())
    }
}

const WITHDRAWN: &str = "The model list was withdrawn. The next request was not sent.";
const REPLACED: &str = "The model list changed while this run was active.";

impl Case {
    fn new(site: &Site, index: usize, when: When) -> Self {
        let name = format!("site-{index}-{when:?}");
        Self {
            trust: trust(&name, record(CatalogTrustState::Verified, A, 0)),
            before: site.before,
            name,
            when,
            list_id: Some(A),
            remembered: false,
        }
    }

    /// The list stops being usable, and every permission given before has run out.
    fn stop(&self) {
        if self.remembered {
            self.trust.refuse_as_withdrawn();
        }
        let next = match self.when {
            When::Replaced => record(CatalogTrustState::Verified, B, 9),
            When::Pending => pending_after_reset(),
            _ => withdrawn(),
        };
        if self.when == When::StalledWithdrawal {
            reread(&self.trust, next);
        } else {
            turn(&self.trust, Some(next));
        }
    }

    /// The provider the case sends to. The list stops being usable once the provider has received
    /// everything that comes before the site, and before it answers that.
    async fn provider(self: &Arc<Self>, sockets: bool, script: Vec<Reply>) -> Standin {
        let early = matches!(
            self.when,
            When::Withdrawn | When::StalledWithdrawal | When::Replaced | When::Pending
        );
        if early && self.before.is_empty() {
            // The permission of an earlier request must not carry over.
            let check = self
                .trust
                .reader
                .request_check(FrozenListId::known(Some(A)));
            check.check().await.unwrap();
            self.stop();
        }
        let case = self.clone();
        Standin::start(sockets, script, move |received| {
            if early && received == case.before.len() {
                case.stop();
            }
        })
        .await
    }

    /// How many model requests come before the site.
    fn requests_before(&self) -> usize {
        self.before
            .iter()
            .filter(|event| **event != "connect")
            .count()
    }

    fn journal(self: &Arc<Self>, root: &std::path::Path) -> Arc<FileJournal> {
        let (case, reserved) = (self.clone(), AtomicUsize::new(0));
        FileJournal::new(root, "attempts", move || {
            let earlier = reserved.fetch_add(1, Ordering::SeqCst);
            if case.when == When::Reserving && earlier == case.requests_before() {
                case.stop();
            }
        })
    }

    fn root(&self) -> std::path::PathBuf {
        fresh_vault_root(&self.name)
    }
}

/// How the stand-in answers one HTTP request. It answers as its path's provider without a script.
enum Reply {
    Busy,
    /// Ends the connection without an answer.
    Dropped,
    /// Refuses the request's compression.
    NotAccepted,
    /// Asks for a tool that the run doesn't offer.
    ToolCall,
}

/// A provider. `events` names what it received, in order: "connect" for a socket upgrade, whether
/// it is accepted or not, "models" for a read of ChatGPT's models, and a model request by its
/// model, after "gzip" for a compressed body and "write" for one that came over a socket.
struct Standin {
    address: std::net::SocketAddr,
    events: Arc<Mutex<Vec<String>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Standin {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Standin {
    async fn start(
        sockets: bool,
        script: Vec<Reply>,
        received: impl Fn(usize) + Send + Sync + 'static,
    ) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let events = Arc::new(Mutex::new(Vec::new()));
        let noted = events.clone();
        let note: Arc<dyn Fn(String) + Send + Sync> = Arc::new(move |event| {
            let count = {
                let mut events = noted.lock().unwrap();
                events.push(event);
                events.len()
            };
            received(count);
        });
        let script = Arc::new(Mutex::new(VecDeque::from(script)));
        let task = tokio::spawn(async move {
            let mut clients = tokio::task::JoinSet::new();
            loop {
                let (tcp, _) = listener.accept().await.unwrap();
                clients.spawn(serve(tcp, sockets, script.clone(), note.clone()));
            }
        });
        Self {
            address,
            events,
            task,
        }
    }

    fn url(&self) -> String {
        format!("http://{}/v1", self.address)
    }

    fn events(&self) -> Vec<String> {
        self.events.lock().unwrap().clone()
    }

    /// This provider for a rig that reads no requests from it.
    fn fixture(&self) -> ResumeHttpFixture {
        ResumeHttpFixture {
            url: self.url(),
            requests: Default::default(),
            task: tokio::spawn(async {}),
        }
    }
}

const RESPONSE: [&str; 2] = [
    r#"{"type":"response.output_text.delta","delta":"done"}"#,
    r#"{"type":"response.completed","response":{"id":"r","status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1}}}"#,
];

/// A success from the provider that `path` belongs to.
pub(super) fn success(path: &str) -> String {
    let stream = |events: &[&str]| {
        events
            .iter()
            .map(|event| format!("data: {event}\n\n"))
            .collect()
    };
    if path.ends_with("/messages") {
        stream(&[
            r#"{"type":"message_start","message":{"id":"m","role":"assistant","content":[],"usage":{"input_tokens":1}}}"#,
            r#"{"type":"content_block_start","index":0,"content_block":{"type":"text","text":"done"}}"#,
            r#"{"type":"content_block_stop","index":0}"#,
            r#"{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":1}}"#,
            r#"{"type":"message_stop"}"#,
        ])
    } else if path.ends_with("/responses") {
        stream(&RESPONSE)
    } else if path.ends_with("/chat/completions") {
        chat(json!({"role": "assistant", "content": "done"}), "stop")
    } else if path.ends_with("/systemone") {
        CLASSIFIED.into()
    } else if path.ends_with("/decisions") {
        json!({"model": openai_decisions::MODEL, "usage": {"input_tokens": 5, "output_tokens": 0},
            "answers": [{"name": "q", "type": "predicate", "probability": 0.9}]})
        .to_string()
    } else if path.ends_with(workers_ai::CLEF_MODEL_PATH) {
        format!(r#"{{"success":true,"errors":[],"messages":[],"result":{CLASSIFIED}}}"#)
    } else if path.ends_with(system_one::CLAIRIC_MODEL_PATH) {
        r#"{"success":true,"errors":[],"messages":[],"result":{"answers":{},"truncated":false,"usage":{"input_tokens":5,"output_tokens":0}}}"#.into()
    } else {
        panic!("no provider serves {path}")
    }
}

const CLASSIFIED: &str =
    r#"{"answers":{"q":{"type":"noul","noul":0.9}},"usage":{"input_tokens":5,"output_tokens":0}}"#;

pub(super) fn chat(delta: serde_json::Value, finish: &str) -> String {
    let first =
        json!({"id": "c", "choices": [{"index": 0, "delta": delta, "finish_reason": null}]});
    let last = json!({"id": "c", "choices": [{"index": 0, "delta": {}, "finish_reason": finish}],
        "usage": {"prompt_tokens": 1, "completion_tokens": 1}});
    format!("data: {first}\n\ndata: {last}\n\ndata: [DONE]\n\n")
}

fn model_of(body: &[u8], path: &str) -> String {
    let body: serde_json::Value = serde_json::from_slice(body).unwrap();
    // Workers AI names Clairic only in the path.
    let named = body["model"].as_str().or(path.rsplit('/').next());
    named.unwrap().rsplit('/').next().unwrap().to_owned()
}

async fn serve(
    mut tcp: tokio::net::TcpStream,
    sockets: bool,
    script: Arc<Mutex<VecDeque<Reply>>>,
    note: Arc<dyn Fn(String) + Send + Sync>,
) {
    let mut head = vec![0; 64 * 1024];
    let (headers, body_at) = loop {
        let read = tcp.peek(&mut head).await.unwrap();
        if read == 0 {
            return;
        }
        if let Some(end) = head[..read]
            .windows(4)
            .position(|bytes| bytes == b"\r\n\r\n")
        {
            break (String::from_utf8(head[..end].to_vec()).unwrap(), end + 4);
        }
        tokio::task::yield_now().await;
    };
    let target = headers.split(' ').nth(1).unwrap().to_owned();
    let path = target.split('?').next().unwrap();
    let header = |name: &str| {
        headers.lines().find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case(name)
                .then(|| value.trim().to_owned())
        })
    };
    if header("upgrade").is_some() {
        note("connect".into());
        if sockets {
            return serve_socket(tcp, note).await;
        }
        let refused =
            b"HTTP/1.1 426 Upgrade Required\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        tcp.write_all(refused).await.unwrap();
        return;
    }
    let length = header("content-length").map_or(0, |length| length.parse().unwrap());
    let mut request = vec![0; body_at + length];
    tcp.read_exact(&mut request).await.unwrap();
    let mut body = request.split_off(body_at);
    let (status, kind, answer) = if path.ends_with("/models") {
        note("models".into());
        let budget = json!({"instructions": "Check the clock.", "budget_seconds": 86400,
            "deadline_template": "By {{ deadline }}.", "refresh_interval_seconds": 43200});
        let messages = json!({"persistent_turn_budget": budget});
        let models = json!({"models": [{"slug": "listed", "model_messages": messages}]});
        (200, "application/json", models.to_string())
    } else {
        let mut event = String::new();
        if header("content-encoding").as_deref() == Some("gzip") {
            let mut plain = Vec::new();
            let mut decoder = flate2::read::GzDecoder::new(&body[..]);
            std::io::Read::read_to_end(&mut decoder, &mut plain).unwrap();
            (body, event) = (plain, "gzip ".into());
        }
        event.push_str(&model_of(&body, path));
        // Taken before the event is noted, so that the script follows the order of the events.
        let scripted = script.lock().unwrap().pop_front();
        note(event);
        let refused = |status| (status, "application/json", "{}".to_owned());
        match scripted {
            Some(Reply::Busy) => refused(503),
            Some(Reply::Dropped) => return,
            Some(Reply::NotAccepted) => refused(415),
            Some(Reply::ToolCall) => {
                let call = json!({"index": 0, "id": "call", "type": "function",
                    "function": {"name": "not_offered", "arguments": "{}"}});
                let delta = json!({"role": "assistant", "tool_calls": [call]});
                (200, "text/event-stream", chat(delta, "tool_calls"))
            }
            None => (200, "text/event-stream", success(path)),
        }
    };
    let response = format!(
        "HTTP/1.1 {status} Stand-in\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{answer}",
        answer.len()
    );
    tcp.write_all(response.as_bytes()).await.unwrap();
}

async fn serve_socket(tcp: tokio::net::TcpStream, note: Arc<dyn Fn(String) + Send + Sync>) {
    // The client always offers compression, which a server without it refuses.
    let mut config = tungstenite::protocol::WebSocketConfig::default();
    config.extensions.permessage_deflate = Some(Default::default());
    let accepted = tokio_tungstenite::accept_async_with_config(tcp, Some(config)).await;
    let mut socket = accepted.unwrap();
    while let Some(Ok(frame)) = socket.next().await {
        let Frame::Text(text) = frame else { continue };
        note(format!("write {}", model_of(text.as_bytes(), "")));
        for event in RESPONSE {
            if socket.send(Frame::Text(event.into())).await.is_err() {
                return;
            }
        }
    }
}

fn prompt(text: &str) -> Arc<CallOptions> {
    let message = json!({"role": "user", "content": [{"type": "text", "text": text}]});
    Arc::new(serde_json::from_value(json!({"prompt": [message]})).unwrap())
}

/// A provider as a run gets it, for settings frozen under list A.
fn frozen_provider(
    executor: &LiveLoopExecutor,
    frozen: FrozenRenderConfig,
    auth: (&AuthMode, Option<AuthMethod>, Option<&str>),
) -> Box<dyn Provider> {
    provider_with_id(executor, frozen, auth, Some(A))
}

fn provider_with_id(
    executor: &LiveLoopExecutor,
    frozen: FrozenRenderConfig,
    auth: (&AuthMode, Option<AuthMethod>, Option<&str>),
    list_id: Option<&str>,
) -> Box<dyn Provider> {
    let provider_id = match frozen.family_id {
        WireFamilyId::OpenAiResponsesChatgpt => "openai",
        _ => "anthropic",
    };
    let model = frozen.wire_model_id.clone();
    broca_catalog::live::provider_for_recorded_config_with_quota_observer(
        provider_id,
        &model,
        frozen,
        auth.0,
        &Default::default(),
        auth.1,
        None,
        auth.2,
        executor.run_client(FrozenListId::known(list_id)),
        &Default::default(),
        None,
    )
    .unwrap()
}

fn claude(model: &str, url: &str) -> FrozenRenderConfig {
    let mut frozen = broca_provider::families::anthropic_frozen_config(model);
    frozen.base_url = Some(url.into());
    frozen
}

/// Runs steps in turn, up to the first that ends in an error.
async fn steps(
    case: Arc<Case>,
    standin: &Standin,
    root: &std::path::Path,
    provider: &dyn Provider,
    each: impl IntoIterator<Item = (StepRoute, Arc<CallOptions>)>,
) -> Seen {
    let journal = case.journal(root);
    let (mut attempts, mut blocked) = (0, None);
    for (step, (route, opts)) in each.into_iter().enumerate() {
        provider.set_step_route(route);
        let runtime = StepRuntime {
            cancel: Default::default(),
            deadline: None,
            seal: None,
            progress: None,
            first_attempt: 0,
            before_attempt: None,
            attempt_hook: Some(journal.clone()),
        };
        let step = broca_protocol::StepId(step as u64 + 1);
        let mut stream = provider.step_with_runtime(step, opts, runtime).await;
        while let Some(event) = stream.recv().await {
            match event {
                NormalizedEvent::Control(ProviderControl::AttemptFinished { .. }) => attempts += 1,
                NormalizedEvent::Control(ProviderControl::Error {
                    error,
                    retries_used,
                }) => {
                    // Nothing in this table sends two requests in one step before its site.
                    assert_eq!(retries_used, 0, "{error:?}");
                    blocked = Some(Blocked::of(&error));
                }
                _ => {}
            }
        }
        if blocked.is_some() {
            break;
        }
    }
    Seen {
        events: standin.events(),
        blocked,
        attempts: Some(attempts),
        journal: Some(journal.reopen()),
    }
}

async fn http_step(case: Arc<Case>, script: Vec<Reply>) -> Seen {
    let root = &case.root();
    let standin = case.provider(false, script).await;
    let (executor, _subc) = stand_in_executor(root).await;
    let executor = executor.with_catalog_trust(case.trust.reader.clone());
    let frozen = claude("claude-test", &standin.url());
    let auth = AuthMode::Secret("stand-in-token".into());
    let provider = frozen_provider(&executor, frozen, (&auth, Some(AuthMethod::ApiKey), None));
    let step = [(StepRoute::Source, prompt("hello"))];
    steps(case, &standin, root, provider.as_ref(), step).await
}

/// Anthropic's own host, which the stand-in answers, gets a compressed body and refuses it.
async fn gzip_step(case: Arc<Case>) -> Seen {
    let root = &case.root();
    let standin = case.provider(false, vec![Reply::NotAccepted]).await;
    let (mut executor, _subc) = stand_in_executor(root).await;
    executor.provider_client =
        ProviderHttpClient::resolving_anthropic_api_to(standin.address, true);
    let executor = executor.with_catalog_trust(case.trust.reader.clone());
    let url = format!("http://api.anthropic.com:{}/v1", standin.address.port());
    let frozen = claude("claude-test", &url);
    let provider = frozen_provider(&executor, frozen, (&AuthMode::None, None, None));
    let step = [(StepRoute::Source, prompt(&"n".repeat(20_000)))];
    steps(case, &standin, root, provider.as_ref(), step).await
}

/// The run's next step goes to the model that answers in place of one that refuses.
async fn fallback_step(case: Arc<Case>) -> Seen {
    let root = &case.root();
    let standin = case.provider(false, vec![]).await;
    let (executor, _subc) = stand_in_executor(root).await;
    let executor = executor.with_catalog_trust(case.trust.reader.clone());
    let mut frozen = claude("claude-test", &standin.url());
    frozen.refusal_fallback = Some(Box::new(broca_provider::wire::RefusalFallbackConfig {
        model: broca_protocol::ModelHandle::new("anthropic", "claude-fallback"),
        frozen: claude("claude-fallback", &standin.url()),
        context_limit: None,
    }));
    let auth = AuthMode::Bearer("stand-in-token".into());
    let provider = frozen_provider(&executor, frozen, (&auth, Some(AuthMethod::Oauth), None));
    let routes = [StepRoute::Source, StepRoute::Fallback].map(|route| (route, prompt("hello")));
    steps(case, &standin, root, provider.as_ref(), routes).await
}

/// A ChatGPT sign-in's run, with settings from `list_id`.
fn chatgpt(
    executor: &LiveLoopExecutor,
    standin: &Standin,
    list_id: Option<&str>,
) -> Box<dyn Provider> {
    let mut frozen = broca_provider::families::openai_responses_chatgpt_frozen_config("gpt-test");
    frozen.base_url = Some(standin.url());
    let identity = include_str!(
        "../../../../../../broca-provider/tests/fixtures/chatgpt_codex_0_163_identity.json"
    );
    frozen.chatgpt_wire = Some(serde_json::from_str(identity).unwrap());
    let auth = AuthMode::Bearer(chatgpt_test_token(1, false));
    let account = Some("acct-chatgpt");
    provider_with_id(
        executor,
        frozen,
        (&auth, Some(AuthMethod::Chatgpt), account),
        list_id,
    )
}

async fn socket_steps(case: Arc<Case>, accepted: bool, count: usize) -> Seen {
    let root = &case.root();
    let standin = case.provider(accepted, vec![]).await;
    let (executor, _subc) = stand_in_executor(root).await;
    let executor = executor.with_catalog_trust(case.trust.reader.clone());
    let provider = chatgpt(&executor, &standin, case.list_id);
    let each = std::iter::repeat_with(|| (StepRoute::Source, prompt("hello"))).take(count);
    steps(case, &standin, root, provider.as_ref(), each).await
}

async fn fork(case: Arc<Case>) -> Seen {
    let standin = case.provider(false, vec![]).await;
    let router = fork_routing(fork_chosen("head-account", "apikey:anthropic", None));
    let (root, _vault, executor, _) = fork_fixture(&case.name, router).await;
    let executor = executor.with_catalog_trust(case.trust.reader.clone());
    let outcome = executor.fork_call(frozen_job(&root, &standin.url())).await;
    Seen {
        events: standin.events(),
        blocked: match outcome {
            ForkCallOutcome::Answered { .. } => None,
            ForkCallOutcome::Refused(ForkCallRefusal::CatalogWithdrawn(refusal)) => {
                Some(Blocked::Error(
                    cortexkit_role_llm_runner::errors::CATALOG_WITHDRAWN.into(),
                    refusal.cause,
                ))
            }
            refused => panic!("{refused:?}"),
        },
        ..Default::default()
    }
}

async fn warm(case: Arc<Case>, journaled: bool) -> Seen {
    let standin = case.provider(false, vec![]).await;
    let router = fork_routing(fork_chosen("head-account", "apikey:anthropic", None));
    let (root, _vault, executor, _) = fork_fixture(&case.name, router).await;
    let executor = executor.with_catalog_trust(case.trust.reader.clone());
    let journal = case.journal(&root);
    let mut job = frozen_job(&root, &standin.url());
    job.base.config.trust_id = case.list_id.map(str::to_owned);
    let result = executor
        .warm(broca_module::WarmJob {
            session: job.head,
            scope: job.head_scope,
            prefix_tokens: Some(100),
            config: job.base.config.clone(),
            base: broca_module::executor::WarmBase::Recorded(job.base),
            attempt_hook: journaled.then(|| journal.clone() as Arc<dyn AttemptHook>),
        })
        .await;
    Seen {
        events: standin.events(),
        blocked: match result {
            Ok(_) => None,
            Err(broca_module::WarmError::Withheld(error)) => Some(Blocked::of(&error)),
            Err(error) => panic!("{error:?}"),
        },
        attempts: None,
        journal: journaled.then(|| journal.reopen()),
    }
}

async fn models_read(case: Arc<Case>) -> Seen {
    let root = &case.root();
    let standin = case.provider(false, vec![]).await;
    let (executor, _subc) = stand_in_executor(root).await;
    let executor = executor.with_catalog_trust(case.trust.reader.clone());
    let read = chatgpt(&executor, &standin, case.list_id)
        .read_chatgpt_models("sign-in")
        .await;
    Seen {
        events: standin.events(),
        blocked: match read.expect("a ChatGPT run reads the endpoint") {
            Ok(_) => None,
            Err(ModelsReadFailure {
                withheld: Some(error),
                auth_rejected: false,
                ..
            }) => Some(Blocked::of(&error)),
            Err(failure) => panic!("{failure:?}"),
        },
        ..Default::default()
    }
}

/// A new persistent run reads the endpoint before anything is frozen.
async fn models_read_at_admission(case: Arc<Case>) -> Seen {
    let root = case.root();
    let standin = case.provider(false, vec![]).await;
    let _list = install_catalog(persistent_list());
    let expiry = ExpiryScript {
        chatgpt_jwt: true,
        account_id: Some("acct-chatgpt"),
        ..Default::default()
    };
    let reports = ReportScript::MarksStale;
    let accept = RouteOpenScript::Accept;
    let vault = CapturingVaultDaemon::start_scripted(&root, accept, false, reports, expiry).await;
    let overrides = json!({"providers": {"openai": {"base_url": standin.url()}}}).to_string();
    let executor = executor_with_capturing_vault(&root, &vault)
        .await
        .with_provider_overrides(
            broca_module_serve::provider_overrides::ProviderOverrides::parse(&overrides).unwrap(),
        )
        .with_catalog_trust(case.trust.reader.clone());
    let mut req = drift_request(&root);
    req.model = broca_protocol::ModelHandle::new("openai", "listed");
    req.reasoning_mode = Some(broca_protocol::reasoning_mode::ReasoningMode::Persistent);
    req.input = prompt("hello").prompt.clone();
    let mut session = store_session().await;
    let end = serve_store_run_with_control(
        &executor,
        &mut session,
        &SharedParts::new(Box::new(MemoryParts::default())),
        req,
        StoreRunMode::Fresh,
        Default::default(),
        Some(broca_protocol::AuthRequest {
            method: "chatgpt".into(),
            account: None,
            pool: None,
            credential_id: None,
        }),
    )
    .await;
    vault.assert_healthy();
    let blocked = match end.result {
        Ok(_) => None,
        Err(StoreRunError::Admission(error)) => {
            assert!(starts(&session).await.is_empty(), "nothing was frozen");
            Some(match error {
                RunError::CatalogWithdrawn(refusal) => {
                    Blocked::Error("catalog_withdrawn".into(), refusal.cause)
                }
                // A replaced list alone doesn't refuse a send as withdrawn.
                RunError::Transient(message) => Blocked::Message(message),
                error => panic!("{error:?}"),
            })
        }
        Err(error) => panic!("{error:?}"),
    };
    Seen {
        events: standin.events(),
        blocked,
        ..Default::default()
    }
}

/// List A, with one OpenAI model that takes persistent reasoning.
pub(super) fn persistent_list() -> Arc<CatalogCache> {
    let models = json!({"openai/listed": {
        "existence": "present",
        "model.kind": "chat",
        "wire.npm": {"value": "@ai-sdk/openai", "from": "test"},
        "wire.api": {"value": "https://provider.invalid/v1", "from": "test"},
        "limit.context": 32_000,
        "limit.output": 4096,
        "capability.attachment": false,
        "capability.reasoning": true,
        "capability.tool_call": true,
        "capability.persistent_reasoning": true,
    }});
    let mut response: FusiformCatalogResponse = serde_json::from_value(json!({
        "source": "test", "resolved_at_ms": 1, "catalog_version": 1,
        "models": models, "withheld": [], "uncertain": [],
    }))
    .unwrap();
    response.trust_id = Some(A.into());
    let cache = Arc::new(CatalogCache::empty());
    cache
        .install_for_test(response, CatalogSource::Fusiform)
        .unwrap();
    cache
}

/// A run that stopped before its last request, resumed from its records. After an approval, the
/// call that waited for a person has its result, and the run's next step is due.
async fn resumed(case: Arc<Case>, approved: bool) -> Seen {
    let script = if approved {
        vec![Reply::ToolCall]
    } else {
        vec![]
    };
    let standin = case.provider(false, script).await;
    let _list = install_catalog(list(Some(A), 4096));
    let rig = Rig::start_with(&case.name, standin.fixture(), |executor| {
        executor.with_catalog_trust(case.trust.reader.clone())
    })
    .await;
    let mut session = store_session().await;
    rig.completed(&mut session, "stopped").await;
    let mut cut = if approved {
        cut_after_the_approval(&session).await
    } else {
        cut_before_the_first_answer(&session).await
    };
    let end = rig.run(&mut cut, "stopped", StoreRunMode::Resume).await;
    let blocked = match end.result.unwrap().reason {
        RunFinishReason::Completed => None,
        _ => {
            let ((code, cause), attempts) = ended(&cut, "stopped").await;
            // The request that was answered before the approval, and none for the one held back.
            assert_eq!(attempts.len(), usize::from(approved));
            Some(Blocked::Error(code, cause))
        }
    };
    rig.close().await;
    Seen {
        events: standin.events(),
        blocked,
        ..Default::default()
    }
}

/// The run's records up to its second step, with the pause it was in until its call was answered.
async fn cut_after_the_approval(
    session: &Session<&'static MemoryBackend>,
) -> Session<&'static MemoryBackend> {
    let mut prefix = Vec::new();
    let mut steps = 0;
    for (_, record) in session.open_log_records().await.unwrap() {
        steps += usize::from(matches!(record, Record::StepStart(_)));
        if steps == 2 {
            break;
        }
        prefix.push(record);
    }
    assert_eq!(steps, 2);
    prefix.push(Record::Pause(broca_session_store::record::Pause {
        run_id: "stopped".into(),
        reason: broca_protocol::PauseReason::ToolHeld,
        ts_ms: None,
        error: None,
        account_limit: None,
        spend_limit: None,
        routing_admission: None,
    }));
    let mut cut = store_session().await;
    cut.append(&prefix, true).await.unwrap();
    cut
}

/// The catalog rows returned to System One for classification and extraction.
struct Listed(&'static str, Option<&'static str>);

impl system_one::BatchCatalog for Listed {
    fn row(&self, _: &str) -> Option<broca_catalog::ModelBatchRow> {
        Some(broca_catalog::ModelBatchRow {
            model_name: None,
            provider_name: None,
            kind: Some(self.0.into()),
            context_tokens: Some(32_000),
            attachment: false,
            input_rate_nanos: Some(1_000_000),
            output_rate_nanos: Some(0),
        })
    }

    fn listed(&self, id: &str) -> Option<system_one::ListedRow> {
        Some(system_one::ListedRow {
            row: self.row(id)?,
            trust_id: self.1.map(str::to_owned),
        })
    }
}

fn decisions(case: &Case, kind: &'static str, pins: Vec<system_one::ModelPin>) -> SystemOne {
    let root = case.root();
    let store = broca_store::SystemOneStore::open(root.join("system-one.db")).unwrap();
    SystemOne::new(
        Arc::new(store.with_feature_floor(root.join(broca_records::FEATURE_FLOOR_FILENAME))),
        "sites",
        Arc::new(Listed(kind, case.list_id)),
        pins,
        Default::default(),
        Arc::default(),
    )
}

/// Two items, the second held back: the first keeps its answer, and the second gets the
/// retryable error that says nothing about the provider's health.
fn item_blocked(system: &SystemOne, reply: &str, earlier: usize) -> Option<Blocked> {
    let reply: serde_json::Value = serde_json::from_str(reply).unwrap();
    let items = &reply["items"];
    if earlier == 1 {
        assert!(items[0]["answers"].is_object(), "{reply}");
        assert!(items[0]["usage"]["input_tokens"].as_u64().unwrap() > 0);
    }
    assert_eq!(system.health()["last_provider_error"], json!({}));
    if items[earlier]["answers"].is_object() {
        return None;
    }
    for item in &items.as_array().unwrap()[earlier..] {
        let error = &item["error"];
        assert_eq!(error["code"], "provider_error", "{reply}");
        assert_eq!(error["class"], "transient", "{reply}");
        assert!(error.get("retry_after_ms").is_none(), "{reply}");
        assert!(item.get("usage").is_none(), "{reply}");
    }
    let error = &items[earlier]["error"];
    Some(Blocked::Message(error["message"].as_str().unwrap().into()))
}

async fn classification(case: Arc<Case>, model: &'static str) -> Seen {
    let standin = case.provider(false, vec![]).await;
    let url = standin.url();
    let (base, limit) = (Some(url.as_str()), Duration::from_secs(10));
    let credential = Arc::new(system_one::credential::NoCredential);
    let pin = match model {
        system_one::JEV_1_13_0 => {
            let client = typesafe::TypeSafe::new(base, credential, limit).unwrap();
            system_one::ModelPin::jev(Arc::new(client))
        }
        system_one::OPENAI_DECISIONS => {
            let client = openai_decisions::OpenAiDecisions::new(base, credential, limit).unwrap();
            system_one::ModelPin::openai_decisions(Arc::new(client))
        }
        _ => {
            let path = workers_ai::CLEF_MODEL_PATH;
            let client = workers_ai::WorkersAi::new(base, path, credential, limit).unwrap();
            system_one::ModelPin::clef(Arc::new(client))
        }
    };
    let system = Arc::new(
        decisions(&case, "decision", vec![pin])
            .with_store_role(LLM_CLASSIFY_STORE_ROLE)
            .with_catalog_trust(case.trust.reader.clone()),
    );
    let params = json!({"batch_id": "batch", "model": model,
        "questions": {"q": {"type": "noul", "instructions": "Is it?"}},
        "items": [{"state": "first"}, {"state": "second"}]});
    let scope = broca_store::system_one::BatchScope::Run {
        agent_id: "agent".into(),
        run_id: "run".into(),
    };
    let reply = system.clone().spawn_call(params.to_string(), scope).await;
    let reply = reply.unwrap_or_else(|body| panic!("{}", String::from_utf8_lossy(&body)));
    capture_pending_item(&case, reply.get());
    Seen {
        events: standin.events(),
        blocked: item_blocked(&system, reply.get(), case.requests_before()),
        ..Default::default()
    }
}

async fn extraction(case: Arc<Case>) -> Seen {
    let standin = case.provider(false, vec![]).await;
    let url = standin.url();
    let clairic = workers_ai::WorkersAi::new(
        Some(&url),
        system_one::CLAIRIC_MODEL_PATH,
        Arc::new(system_one::credential::NoCredential),
        Duration::from_secs(10),
    )
    .unwrap();
    let system = decisions(&case, "extraction", vec![])
        .with_clairic(Arc::new(clairic))
        .with_catalog_trust(case.trust.reader.clone());
    let params = json!({"batch_id": "batch", "model": "cloudflare-workers-ai/@cf/cloudflare/clairic",
        "fields": {"f": {"type": "text"}}, "items": [{"state": "first"}, {"state": "second"}]});
    let body = json!({"method": system_one::OP_EXTRACT_RUN, "params": params}).to_string();
    let basal = broca_protocol::BindPrincipal::Reserved {
        module_id: "basal".into(),
    };
    let scope = completion_scope(&basal);
    let reply = system
        .answer_extractor(body.as_bytes(), Some(&basal), &scope)
        .await;
    let reply = reply.unwrap_or_else(|body| panic!("{}", String::from_utf8_lossy(&body)));
    capture_pending_item(&case, reply.get());
    Seen {
        events: standin.events(),
        blocked: item_blocked(&system, reply.get(), case.requests_before()),
        ..Default::default()
    }
}

async fn completion(case: Arc<Case>) -> Seen {
    let root = case.root();
    let standin = case.provider(false, vec![]).await;
    let _catalog = install_tier_catalog_under(false, case.list_id);
    let (executor, subc) = stand_in_executor(&root).await;
    let executor = executor.with_catalog_trust(case.trust.reader.clone());
    let url = standin.url();
    let rig = TierServeRig::start_in(&root, Some(&url), executor, Some(subc), None).await;
    let complete = completion_on(&root, &rig.registry);
    let basal = broca_protocol::BindPrincipal::Reserved {
        module_id: "basal".into(),
    };
    let (scope, arguments) = (completion_scope(&basal), completion_arguments());
    let answer = complete
        .answer(
            Some(&basal),
            &scope,
            &arguments,
            Some("key"),
            &AnyProvider,
            None,
        )
        .await;
    drop(complete);
    rig.close().await;
    let blocked = answer.err().map(|body| {
        capture_pending_item(&case, std::str::from_utf8(&body).unwrap());
        let refusal: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(refusal["code"], "provider_error", "{refusal}");
        assert_eq!(refusal["detail"]["class"], "transient", "{refusal}");
        assert!(
            refusal["detail"].get("retry_after_ms").is_none(),
            "{refusal}"
        );
        Blocked::Message(refusal["message"].as_str().unwrap().into())
    });
    Seen {
        events: standin.events(),
        blocked,
        ..Default::default()
    }
}

fn capture_pending_item(case: &Case, body: &str) {
    if case.when == When::Pending && case.list_id.is_some() && !case.remembered {
        capture_sample(
            &format!("system-one-{}", case.name),
            &serde_json::from_str(body).unwrap(),
        );
    }
}

#[tokio::test]
async fn pending_blocks_warms_models_reads_and_system_one() {
    if !run_catalog_drift_child(
        "model_list_id::requests::sites::pending_blocks_warms_models_reads_and_system_one",
    ) {
        return;
    }
    for remembered in [false, true] {
        for id in [Some(A), None] {
            for (index, site) in SITES.iter().enumerate().filter(|(_, s)| {
                s.name.starts_with("a warm")
                    || s.name == "a read of ChatGPT's models for a frozen run"
                    || s.name.ends_with("classification")
                    || matches!(s.name, "an extraction" | "a completion")
            }) {
                let name = format!("site-pending-{index}-{}-{remembered}", id.is_some());
                let case = Arc::new(Case {
                    trust: trust(&name, record(CatalogTrustState::Verified, A, 0)),
                    name,
                    before: site.before,
                    when: When::Pending,
                    list_id: id,
                    remembered,
                });
                let seen = (site.run)(case.clone()).await;
                assert_eq!(seen.events, site.before, "{}: {seen:?}", site.name);
                if site.name.starts_with("a warm") || site.name.contains("models for a frozen run")
                {
                    let expected = if id.is_some() {
                        Blocked::Error(
                            "catalog_withdrawn".into(),
                            Some("model_list_replaced".into()),
                        )
                    } else {
                        Blocked::Error("transient".into(), None)
                    };
                    assert_eq!(seen.blocked, Some(expected), "{}", site.name);
                    assert!(seen.journal.unwrap_or_default().is_empty());
                } else {
                    assert!(
                        matches!(seen.blocked, Some(Blocked::Message(_))),
                        "{}: {seen:?}",
                        site.name
                    );
                }
                assert_downgrade_after_reset(&case.trust, remembered).await;
            }
        }
    }
}

/// Each row sends its request while its list may be used. In every other case nothing further
/// reaches the provider, the caller gets the reason, no attempt is recorded for the request, and
/// its journal says that it never left, or nothing at all if it wasn't reserved yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_site_sends_a_request_once_its_list_may_not_be_used() {
    if !run_catalog_drift_child(
        "model_list_id::requests::sites::no_site_sends_a_request_once_its_list_may_not_be_used",
    ) {
        return;
    }
    for (index, site) in SITES.iter().enumerate() {
        for when in [
            When::Never,
            When::Withdrawn,
            When::Replaced,
            When::Reserving,
        ] {
            if when == When::Reserving && !site.reserved {
                continue;
            }
            let label = format!("{}, {when:?}", site.name);
            let case = Arc::new(Case::new(site, index, when));
            let earlier = case.requests_before();
            let seen = (site.run)(case).await;
            if when == When::Never {
                let expected = [site.before, &[site.sends]].concat();
                let events = seen.events.get(..expected.len());
                assert_eq!(events.unwrap_or(&seen.events), expected, "{label}");
                assert_eq!(seen.blocked, None, "{label}");
                let closes = seen.journal.unwrap_or_default();
                assert!(closes.iter().all(Option::is_some), "{label}: {closes:?}");
                continue;
            }
            assert_eq!(seen.events, site.before, "{label}");
            let (cause, message) = match when {
                When::Replaced => (Some("model_list_replaced".to_owned()), REPLACED),
                _ => (None, WITHDRAWN),
            };
            let expected = match seen.blocked {
                Some(Blocked::Message(_)) => Blocked::Message(message.into()),
                _ => Blocked::Error("catalog_withdrawn".into(), cause),
            };
            assert_eq!(seen.blocked, Some(expected), "{label}");
            if let Some(attempts) = seen.attempts {
                assert_eq!(attempts, earlier, "{label}");
            }
            if let Some(closes) = seen.journal {
                let (sent, held) = closes.split_at(earlier.min(closes.len()));
                assert_eq!(sent.len(), earlier, "{label}");
                assert!(sent.iter().all(Option::is_some), "{label}: {closes:?}");
                if when == When::Reserving {
                    assert_closed_as_never_sent(held);
                } else {
                    assert!(held.is_empty(), "{label}: {held:?}");
                }
            }
        }
    }
}

/// How code gets to send past the provider client's own check, or to open a connection itself.
const RAW_SENDS: [&str; 6] = [
    ".for_host(",
    ".for_model_host(",
    ".without_response_decoding(",
    // Also `connect_async_with_config` and `connect_async_tls_with_config`.
    "connect_async",
    "client_async",
    "reqwest::Client::",
];

/// The shipped sources that send with such a client, and how often. A new one needs its own check
/// and a row in [`SITES`], unless it sends nothing to a model provider.
#[test]
fn every_sender_is_a_known_site() {
    fn visit(folder: &std::path::Path, found: &mut Vec<(String, usize)>) {
        for entry in std::fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_str().unwrap();
            if path.is_dir() {
                if !["tests", "differential"].contains(&name) && !name.ends_with("_tests") {
                    visit(&path, found);
                }
                continue;
            }
            if !name.ends_with(".rs") || name.ends_with("tests.rs") {
                continue;
            }
            let source = std::fs::read_to_string(&path).unwrap();
            let sends = source
                .lines()
                // Test modules come last in a file.
                .take_while(|line| !(line.starts_with("mod ") && line.ends_with("tests {")))
                .map(str::trim_start)
                .filter(|line| {
                    !["//", "use ", "fn "]
                        .iter()
                        .any(|start| line.starts_with(start))
                })
                // A name without a call is a line of an import.
                .filter(|line| line.contains('('))
                .filter(|line| RAW_SENDS.iter().any(|raw| line.contains(raw)))
                .count();
            if sends > 0 {
                let crates = path.strip_prefix(crates_folder()).unwrap();
                let parts: Vec<_> = crates.iter().map(|part| part.to_str().unwrap()).collect();
                found.push((parts.join("/"), sends));
            }
        }
    }
    let mut found = Vec::new();
    for package in std::fs::read_dir(crates_folder()).unwrap() {
        let source = package.unwrap().path().join("src");
        if source.is_dir() {
            visit(&source, &mut found);
        }
    }
    found.sort();
    let found: Vec<_> = found.iter().map(|(path, n)| (path.as_str(), *n)).collect();
    let known = [
        ("broca-module-serve/src/system_one/openai_decisions.rs", 1),
        ("broca-module-serve/src/system_one/typesafe.rs", 1),
        ("broca-module-serve/src/system_one/workers_ai.rs", 1),
        // The read of ChatGPT's models.
        ("broca-provider/src/persistent_reasoning.rs", 1),
        // The one place that builds the requests of steps and warms, the choice of its pool, and
        // the settings that every pool is built with.
        ("broca-provider/src/transport.rs", 3),
        // The connection of a Responses socket, directly or through a proxy.
        ("broca-provider/src/transport_websocket.rs", 1),
    ];
    assert_eq!(found, known);
}

fn crates_folder() -> &'static std::path::Path {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
}
