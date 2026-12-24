//! A run whose next request its model list no longer allows, over the real HTTP transport. The
//! request that was held back leaves nothing behind but the run's error, live and after the
//! session is opened again.

use std::{
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use broca_core::{provider::BeforeAttempt, OutputEvent, Provider};
use broca_protocol::{ControlUnit, ModelAttempt, ProviderError, RunId};
use broca_provider::{
    families::openai_chat_frozen_config,
    live_provider_with_options,
    transport::{build_provider_http_client, ProviderHttpClient},
    wire::AuthHandle,
};
use broca_session_loop::account_move::{AccountContinue, Answer, Wall};
use broca_session_store::{
    backend::{MemoryBackend, SessionAddr},
    record::Record,
    session::Session,
};
use cortexkit_role_llm_runner::step_events::{decode_step_finished, StepFinished};
use futures::FutureExt;
use serde_json::json;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::mpsc,
};

use super::{
    actor_read, display_status,
    retry_samples::{reply, request},
    subscribe_actor,
};
use crate::{
    actor::SendKey,
    executor::{RunExecutor, StoreRunEnd, StoreRunError, StoreRunJob},
    fanout::Delivery,
    step_events::{StepEventPublisher, StepEvents},
    store_actor::{account_move_tests::routed, tests, StoreActor},
    store_reads::StoreReadRequest,
};

const ANSWER: &str = concat!(
    r#"data: {"id":"a","choices":[{"index":0,"delta":{"role":"assistant","content":"done"},"finish_reason":"stop"}]}"#,
    "\n\n",
    r#"data: {"id":"a","choices":[],"usage":{"prompt_tokens":5,"completion_tokens":2}}"#,
    "\n\ndata: [DONE]\n\n",
);
/// Some of an answer and its usage, on a stream that then ends early.
const CUT_ANSWER: &str = concat!(
    r#"data: {"id":"a","choices":[{"index":0,"delta":{"role":"assistant","content":"do"}}],"usage":{"prompt_tokens":7,"completion_tokens":3}}"#,
    "\n\n",
);

fn withdrawn() -> ProviderError {
    serde_json::from_value(json!({
        "class": "transient",
        "message": "The model list was withdrawn. The next request was not sent.",
        "provider_code": "catalog_withdrawn",
    }))
    .unwrap()
}

/// The run's model list, allowed until it is withdrawn.
#[derive(Default)]
struct List {
    withdrawn: AtomicBool,
}

#[async_trait::async_trait]
impl BeforeAttempt for List {
    async fn check(&self) -> Result<(), ProviderError> {
        match self.withdrawn.load(Ordering::SeqCst) {
            true => Err(withdrawn()),
            false => Ok(()),
        }
    }
}

/// What the run told the services that follow its account.
#[derive(Default)]
struct Accounts {
    asked_to_move: AtomicUsize,
    attempts: AtomicUsize,
}

#[async_trait::async_trait]
impl AccountContinue<Box<dyn Provider>> for Accounts {
    async fn ask(&self, _wall: &Wall<'_>) -> Answer<Box<dyn Provider>> {
        self.asked_to_move.fetch_add(1, Ordering::SeqCst);
        Answer::Ignored
    }

    fn adopted(&self, _selection: &broca_records::record::AuthSelection) {}
}

impl broca_session_loop::run::AccountReports for Accounts {
    fn run_started(&self, _event_id: &str, _seq: u64) {}

    fn attempt_recorded(&self, _event_id: &str, _seq: u64, _attempt: &ModelAttempt) {
        self.attempts.fetch_add(1, Ordering::SeqCst);
    }
}

struct Executor {
    url: String,
    client: ProviderHttpClient,
    accounts: Arc<Accounts>,
}

#[async_trait::async_trait]
impl RunExecutor for Executor {
    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        let StoreRunJob {
            mut req,
            mut control,
            mut writer,
            mut parts,
            ..
        } = job;
        control.auth_selection = Some(routed("A"));
        let mut frozen = openai_chat_frozen_config("gpt-test");
        frozen.base_url = Some(self.url.clone());
        let provider = live_provider_with_options(
            Some(self.client.clone()),
            frozen,
            AuthHandle::None,
            Default::default(),
        )
        .unwrap();
        let now = crate::store_awaits::now_ms;
        let result = async {
            let admission = broca_session_loop::admit::admission(
                &mut req,
                &control,
                &provider,
                broca_session_loop::writer::Writer::operations(&writer),
                Some(now()),
            )
            .map_err(StoreRunError::Admission)?;
            let seams = broca_session_loop::Seams {
                ordered: None,
                steer_yields: None,
                provider: &provider,
                tools: &broca_core::StubToolPlane::new(),
                bind: req.session.clone(),
                out: Some(&out),
                cancel: control.cancel.clone().unwrap_or_default(),
                stop: Default::default(),
                held: None,
                approval: &broca_core::AllowAll,
                hook_plane: None,
                now_ms: &now,
                session_address: None,
                compaction_plane: None,
                compaction_session: None,
                compaction_changes: true,
                keep_warm: None,
                account_reports: Some(self.accounts.clone()),
                max_same_account_wait: Default::default(),
                auth_selection: Some(routed("A")),
                step_progress: control.step_progress.clone(),
                accepting_drain: None,
                model_call_ready: None,
                shutdown_seal: None,
                pause_for_auth_at_start: None,
                account_continue: Some(self.accounts.as_ref()),
            };
            broca_session_loop::run(&mut writer, parts.as_mut(), admission, &seams)
                .await
                .map_err(StoreRunError::Loop)
        }
        .await;
        StoreRunEnd { parts, result }
    }
}

struct Published(mpsc::UnboundedSender<StepFinished>);

#[async_trait::async_trait]
impl StepEventPublisher for Published {
    async fn publish(&self, subject: &str, body: Vec<u8>) -> Result<(), String> {
        let event = decode_step_finished(subject, &body).unwrap();
        self.0.send(event).unwrap();
        Ok(())
    }
}

/// The run's units on the control lane through its end.
pub(super) async fn units(events: &mut mpsc::Receiver<Delivery>, run: &str) -> Vec<ControlUnit> {
    let mut units = Vec::new();
    broca_test_support::wait_for(
        "the run's end",
        async {
            while let Some(delivery) = events.recv().await {
                let Delivery::Control(event) = delivery else {
                    continue;
                };
                let Some(unit) = event.1.clone() else {
                    continue;
                };
                let ended =
                    matches!(&unit, ControlUnit::RunFinished { run_id: Some(id), .. } if id.0 == run);
                units.push(unit);
                if ended {
                    return;
                }
            }
            panic!("the subscription ended before the run");
        },
        || "no run end".into(),
    )
    .await;
    units
}

/// The first answer a run gets before its list is withdrawn, if any.
#[derive(Clone, Copy, Debug)]
enum First {
    None,
    Busy,
    Cut,
}

/// The run ended without a finished step, and reports no retry.
fn assert_blocked(case: First, units: &[ControlUnit]) {
    assert!(
        !units
            .iter()
            .any(|unit| matches!(unit, ControlUnit::StepFinished { .. })),
        "{case:?}: {units:?}"
    );
    let Some(ControlUnit::RunFinished { retries_used, .. }) = units.last() else {
        panic!("{case:?}: {units:?}");
    };
    assert_eq!(*retries_used, 0, "{case:?}");
}

async fn next_request(listener: &TcpListener) -> TcpStream {
    broca_test_support::wait_for("a request", request(listener), || "no request".into()).await
}

async fn send(commands: &tests::Commands, run: &str) {
    let mut submission = tests::request("hello");
    submission.model.provider_module_id = "openai".into();
    submission.model.model_id = "gpt-test".into();
    tests::send_with(commands, run, submission, SendKey::Minted).await;
}

async fn withdraw_the_list(case: First) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let list = Arc::new(List::default());
    let accounts = Arc::new(Accounts::default());
    let executor = Arc::new(Executor {
        url: format!("http://{}", listener.local_addr().unwrap()),
        client: build_provider_http_client().with_send_check(list.clone()),
        accounts: accounts.clone(),
    });
    let (publish, mut published) = mpsc::unbounded_channel();
    let step_events =
        StepEvents::start("synthetic-account", "broca", Arc::new(Published(publish))).unwrap();
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let address = || SessionAddr(tests::ADDR.into());
    let session = Session::create(
        backend,
        address(),
        tests::triple(),
        &tests::deployment(),
        false,
    )
    .await
    .unwrap();
    let parts = broca_session_loop::parts::SharedParts::new(Box::new(
        broca_session_loop::parts::MemoryParts::default(),
    ));
    let serve = |session| {
        let actor = StoreActor::new(
            tests::bind(),
            session,
            executor.clone() as Arc<dyn RunExecutor>,
            Box::new(parts.clone()),
        )
        .with_readers(Arc::new(move || backend))
        .with_step_events(&step_events);
        let (commands, receive) = mpsc::unbounded_channel();
        let served = tokio::spawn(actor.serve(receive));
        (tests::Commands::over(commands, backend), served)
    };
    let (commands, served) = serve(session);
    let mut events = subscribe_actor(&commands).await;

    let sent = match case {
        First::None => {
            list.withdrawn.store(true, Ordering::SeqCst);
            send(&commands, "r1").await;
            0
        }
        First::Busy | First::Cut => {
            send(&commands, "r1").await;
            let mut first = next_request(&listener).await;
            if matches!(case, First::Busy) {
                reply(first, "503 Service Unavailable", "", "busy").await;
            } else {
                // Promises more of the answer than it sends.
                use tokio::io::AsyncWriteExt;
                let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\
                            Content-Length: 9999\r\nConnection: close\r\n\r\n";
                first.write_all(head.as_bytes()).await.unwrap();
                first.write_all(CUT_ANSWER.as_bytes()).await.unwrap();
                drop(first);
            }
            // The retry is scheduled, and its wait announced, before the list is withdrawn.
            display_status(&mut events).await;
            list.withdrawn.store(true, Ordering::SeqCst);
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(60)).await;
            tokio::time::resume();
            1
        }
    };
    assert_blocked(case, &units(&mut events, "r1").await);
    tests::idle(&commands).await;
    assert!(listener.accept().now_or_never().is_none(), "{case:?}");
    assert_eq!(accounts.attempts.load(Ordering::SeqCst), sent, "{case:?}");
    let head = actor_read(&commands, StoreReadRequest::Head).await;
    assert_eq!(
        head["last_run_error"]["provider_code"], "catalog_withdrawn",
        "{case:?}: {head}"
    );

    // The next run is allowed again. Its events show that nothing more of the first one comes.
    list.withdrawn.store(false, Ordering::SeqCst);
    send(&commands, "r2").await;
    let second = next_request(&listener).await;
    reply(
        second,
        "200 OK",
        "Content-Type: text/event-stream\r\n",
        ANSWER,
    )
    .await;
    units(&mut events, "r2").await;
    let mut step_events = Vec::new();
    while step_events.last().is_none_or(|(run, _)| run != "r2") {
        let event = broca_test_support::wait_for("a step event", published.recv(), || {
            "no step event".into()
        })
        .await
        .unwrap();
        step_events.push((event.run_id, event.terminal_status));
    }
    let failed = std::iter::repeat_n(("r1".to_owned(), "failed".to_owned()), sent);
    let expected: Vec<_> = failed
        .chain([("r2".to_owned(), "completed".to_owned())])
        .collect();
    assert_eq!(step_events, expected, "{case:?}");
    assert_eq!(accounts.asked_to_move.load(Ordering::SeqCst), 0);

    drop((commands, events));
    served.await.unwrap();
    let session = Session::load(backend, address(), &tests::triple(), &tests::deployment())
        .await
        .unwrap();
    let attempts: Vec<_> = session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::Attempt(attempt) if attempt.run_id == "r1" => Some(attempt),
            _ => None,
        })
        .collect();
    assert_eq!(attempts.len(), sent, "{case:?}: {attempts:?}");
    let usage = attempts.first().and_then(|attempt| attempt.stopped_usage);
    let tokens = usage.map(|usage| (usage.input_tokens, usage.output_tokens));
    let measured = matches!(case, First::Cut).then_some((Some(7), Some(3)));
    assert_eq!(tokens, measured, "{case:?}");

    let reader = crate::store_status::Reader {
        labels: Default::default(),
        parts: &parts,
        live: true,
        settled: None,
        session_name: &tests::bind().session,
        live_step: None,
    };
    let status = reader.run_status(&session, &RunId("r1".into())).await;
    let status = serde_json::to_value(status.unwrap()).unwrap();
    assert_eq!(status["state"], "error", "{case:?}: {status}");
    assert_eq!(status["retries_used"], 0, "{case:?}: {status}");
    assert_eq!(status["error"]["provider_code"], "catalog_withdrawn");
    let (input, output) = tokens.unwrap_or_default();
    assert_eq!(status["usage"]["input_tokens"], json!(input), "{case:?}");
    assert_eq!(status["usage"]["output_tokens"], json!(output), "{case:?}");

    let (commands, served) = serve(session);
    let mut events = subscribe_actor(&commands).await;
    assert_blocked(case, &units(&mut events, "r1").await);
    drop((commands, events));
    served.await.unwrap();
}

/// The first answer schedules a retry, and the list is withdrawn while the run waits for it: one
/// request was sent, so no retry is reported, and only that request's record, usage and step
/// event exist. The run asks for no other account.
#[tokio::test]
async fn a_list_withdrawn_during_the_backoff_leaves_only_the_sent_attempt() {
    for case in [First::Busy, First::Cut] {
        withdraw_the_list(case).await;
    }
}

#[tokio::test]
async fn a_run_blocked_before_its_first_request_reports_no_retry_and_no_attempt() {
    withdraw_the_list(First::None).await;
}
