//! How long a run waits for the compaction provider's ride, the call made before a request that
//! rewrites the prompt cache, and what ends that wait before the answer.

use std::sync::Mutex;
use std::time::Duration;

use broca_core::compaction_v2::protocol::view::{Edit, EditOp, View};
use broca_core::compaction_v2::received::ReceivedView;
use broca_protocol::caller::{PauseReason, RunFinishReason};
use broca_protocol::request::CallOptions;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::between_runs::{addr, mid, triple};
use super::*;
use crate::run::Finished;

/// A compaction provider that answers each ride with `view` once `takes` has passed, or never.
struct Compactor {
    /// Whether a Setup reaches it at all.
    reachable: bool,
    /// Whether it answers the Setup that reaches it.
    answers_setup: bool,
    /// How many Setups fail before one reaches it, as while it restarts.
    missed_setups: Mutex<usize>,
    /// How many Setups reached it.
    setups: Mutex<usize>,
    setting_up: tokio::sync::Notify,
    takes: Option<Duration>,
    view: View,
    rides: Mutex<Vec<Value>>,
    riding: tokio::sync::Notify,
}

impl Compactor {
    fn new(takes: Option<Duration>, view: &View) -> Self {
        Self {
            reachable: true,
            answers_setup: true,
            missed_setups: Mutex::default(),
            setups: Mutex::default(),
            setting_up: tokio::sync::Notify::new(),
            takes,
            view: view.clone(),
            rides: Mutex::default(),
            riding: tokio::sync::Notify::new(),
        }
    }

    /// Whether this Setup is one that fails to reach it.
    fn misses_setup(&self) -> bool {
        let mut missed = self.missed_setups.lock().unwrap();
        let misses = !self.reachable || *missed > 0;
        *missed = missed.saturating_sub(1);
        misses
    }

    /// The one ride it was asked for.
    fn ride(&self) -> Value {
        let rides = self.rides.lock().unwrap();
        assert_eq!(rides.len(), 1, "{rides:?}");
        rides[0].clone()
    }
}

#[async_trait]
impl broca_core::CompactionPlane for Compactor {
    async fn setup(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        _: broca_core::compaction_provider::setup::SetupRequest,
    ) -> Result<
        broca_core::compaction_provider::setup::SetupAnswer,
        broca_core::CompactionUnavailable,
    > {
        panic!("a session on the current compaction contract never calls the first protocol")
    }

    async fn call_v2(
        &self,
        _: &str,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        method: &str,
        params: Value,
        _: u64,
    ) -> Result<Box<serde_json::value::RawValue>, broca_core::compaction_v2::runtime::CallError>
    {
        let answer = match method {
            "compaction.setup" if self.misses_setup() => {
                return Err(broca_core::compaction_v2::runtime::CallError::Unavailable)
            }
            "compaction.setup" => {
                *self.setups.lock().unwrap() += 1;
                self.setting_up.notify_one();
                if !self.answers_setup {
                    std::future::pending::<()>().await;
                }
                json!({"answer": "ready"})
            }
            "compaction.notice" => json!({"answer": "received"}),
            "compaction.ride" => {
                self.rides.lock().unwrap().push(params);
                self.riding.notify_one();
                match self.takes {
                    Some(takes) => tokio::time::sleep(takes).await,
                    None => std::future::pending().await,
                }
                json!({"answer": "view", "view": self.view})
            }
            other => panic!("unexpected compaction method {other}"),
        };
        Ok(serde_json::value::to_raw_value(&answer).unwrap())
    }
}

/// What tells a run to stop.
#[derive(Default)]
struct Signals {
    cancel: CancellationToken,
    stop: CancellationToken,
    drain: CancellationToken,
}

fn deployment() -> DeploymentKey {
    DeploymentKey::new(1, &[7; 32])
}

/// An open chat, with the compaction state it keeps between its runs.
struct Chat<'b> {
    backend: &'b MemoryBackend,
    session: Session<&'b MemoryBackend>,
    parts: MemoryParts,
    compaction: Arc<v2::session::Session>,
}

impl<'b> Chat<'b> {
    /// A chat whose first run read a file, on the model `m`, and the view that drops that call.
    async fn with_a_run(backend: &'b MemoryBackend) -> (Self, View) {
        let session = Session::create(backend, addr(), triple(), &deployment(), false)
            .await
            .unwrap();
        let mut chat = Self {
            backend,
            session,
            parts: MemoryParts::default(),
            compaction: Arc::default(),
        };
        let steps = vec![tool_step("r1-0"), answer_step("r1")];
        let (ended, _) = chat
            .serve(Some(("r1", "m")), steps, &Quiet, &Signals::default())
            .await;
        assert_eq!(ended.reason, RunFinishReason::Completed);
        let call = mid(&chat.session, 2).await;
        let drop_call = EditOp::Drop {
            mid: call,
            part: None,
        };
        (chat, View::seal(1, vec![Edit::new(1, drop_call)]))
    }

    /// The chat as the next process opens it.
    async fn restarted(self) -> Self {
        self.session.close().await.unwrap();
        Self {
            backend: self.backend,
            session: Session::load(self.backend, addr(), &triple(), &deployment())
                .await
                .unwrap(),
            parts: self.parts,
            compaction: Arc::default(),
        }
    }

    /// Runs `send`, a run's id and model, or without one resumes the chat's last run. Answers how
    /// it ended and the requests the model was sent.
    async fn serve(
        &mut self,
        send: Option<(&str, &str)>,
        steps: Vec<Vec<NormalizedEvent>>,
        compactor: &dyn broca_core::CompactionPlane,
        signals: &Signals,
    ) -> (Finished, Vec<CallOptions>) {
        let provider = StubProvider::new(steps);
        let tools = StubToolPlane::new().with_canned_text("read", "fn main() {}");
        let now = || 1_000_u64;
        let seams = Seams {
            ordered: None,
            steer_yields: None,
            provider: &provider,
            tools: &tools,
            bind: bind(),
            out: None,
            cancel: signals.cancel.clone(),
            stop: signals.stop.clone(),
            held: None,
            approval: &broca_core::capability::AllowAll,
            hook_plane: None,
            now_ms: &now,
            session_address: None,
            compaction_plane: Some(compactor),
            compaction_session: Some(Arc::clone(&self.compaction)),
            compaction_changes: true,
            keep_warm: None,
            account_reports: None,
            max_same_account_wait: Default::default(),
            auth_selection: None,
            step_progress: None,
            accepting_drain: Some(signals.drain.clone()),
            model_call_ready: None,
            shutdown_seal: None,
            pause_for_auth_at_start: None,
            account_continue: None,
        };
        let ended = match send {
            Some((run_id, model)) => {
                let request: SubmissionRequest = serde_json::from_value(json!({
                    "model": {"provider_module_id": "stub", "model_id": model},
                    "input": [{"role": "user", "content": [
                        {"type": "text", "text": format!("task {run_id}")},
                    ]}],
                    "stop_when": [{"type": "step_count", "n": 50}],
                    "context_limit": 1_000_000,
                }))
                .unwrap();
                let mut request = broca_core::RunRequest::from_submission(
                    request,
                    RunId(run_id.into()),
                    bind(),
                    broca_protocol::SubmissionId(String::new()),
                );
                let control = broca_core::RunControl {
                    cancel: Some(Default::default()),
                    manifest: Some(manifest()),
                    admitted_context_limit: Some(1_000_000),
                    new_log_compaction_plan_version: Some(v2::conditions::RECORDED_PLAN_VERSION),
                    ..Default::default()
                };
                let admission = crate::admit::admission(
                    &mut request,
                    &control,
                    &provider,
                    Writer::operations(&self.session),
                    Some(now()),
                )
                .unwrap();
                crate::run::run(&mut self.session, &mut self.parts, admission, &seams).await
            }
            None => crate::run::resume(&mut self.session, &self.parts, &seams).await,
        };
        let ended = ended.unwrap_or_else(|error| panic!("{send:?}: {error:?}"));
        (ended, provider.calls())
    }
}

/// Whether `request` was rendered under version `version` of the view that drops the first run's
/// call.
fn sent_under(request: &CallOptions, version: u64) -> bool {
    request.applied_view_version == version && !format!("{:?}", request.prompt).contains("r1-0")
}

/// The provider's answers for very large chats take a few seconds. The view such an answer brings
/// is in the request the ride came before, so the large prompt isn't written twice.
#[tokio::test(start_paused = true)]
async fn a_ride_answered_after_five_seconds_shapes_the_request_it_came_before() {
    let backend = MemoryBackend::default();
    let (mut chat, view) = Chat::with_a_run(&backend).await;
    let compactor = Compactor::new(Some(Duration::from_secs(5)), &view);
    let steps = vec![answer_step("r2")];
    let (ended, sent) = chat
        .serve(Some(("r2", "m2")), steps, &compactor, &Signals::default())
        .await;
    assert_eq!(ended.reason, RunFinishReason::Completed);
    let ride = compactor.ride();
    assert_eq!(ride["causes"], json!(["model_change"]));
    assert_eq!(ride["deadline_ms"], 15_000);
    assert_eq!(sent.len(), 1);
    assert!(sent_under(&sent[0], 1), "{:?}", sent[0].prompt);
}

/// A stop doesn't wait for the ride's answer. Afterwards the chat is as if the ride had not been
/// asked: the view may still come by itself, and the next send rides again.
#[tokio::test(start_paused = true)]
async fn a_stop_during_a_ride_ends_the_run_at_once_and_the_next_send_rides_again() {
    let backend = MemoryBackend::default();
    let (mut chat, view) = Chat::with_a_run(&backend).await;
    let silent = Compactor::new(None, &view);
    let signals = Signals::default();
    let stop = async {
        silent.riding.notified().await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        signals.cancel.cancel();
        Instant::now()
    };
    let send = Some(("r2", "m2"));
    let ((ended, sent), stopped) = tokio::join!(
        chat.serve(send, vec![answer_step("r2")], &silent, &signals),
        stop
    );
    assert_eq!(stopped.elapsed(), Duration::ZERO, "the stop waited");
    assert_eq!(ended.reason, RunFinishReason::Cancelled);
    assert_eq!(ended.paused, None);
    assert!(sent.is_empty(), "a stopped run asked the model");
    silent.ride();
    assert!(chat.session.operations.view_accepted.is_none());
    assert!(chat.compaction.state.lock().await.latest().is_none());

    // The provider hands the view over by itself, as `session.apply_view` takes it.
    let ctx = crate::compaction::Ctx {
        session: Arc::clone(&chat.compaction),
        provider: "compactor".into(),
        preset: "head".into(),
        earlier: None,
        window: Default::default(),
    };
    let transcript = crate::compaction::transcript(&chat.session, &ctx)
        .await
        .unwrap();
    let bound = bind();
    let journal = crate::compaction::StoreJournal::new(&mut chat.session, &bound);
    chat.compaction
        .state
        .lock()
        .await
        .accept(
            &journal,
            &transcript.entries,
            ReceivedView::from(view.clone()),
            &cortexkit_compaction_view::rules::defaults("m"),
            v2::Floor::none(),
            v2::conditions::ViewPlanVersion::of_run(Some(v2::conditions::RECORDED_PLAN_VERSION)),
        )
        .await
        .unwrap()
        .unwrap();
    drop(journal);

    let newer = View::seal(2, view.edits.clone());
    let compactor = Compactor::new(Some(Duration::from_secs(5)), &newer);
    let steps = vec![answer_step("r3")];
    let (ended, sent) = chat
        .serve(Some(("r3", "m3")), steps, &compactor, &Signals::default())
        .await;
    assert_eq!(ended.reason, RunFinishReason::Completed);
    let ride = compactor.ride();
    assert_eq!(ride["causes"], json!(["model_change"]));
    assert_eq!(ride["applied_view"]["version"], 1, "the late view applied");
    assert_eq!(sent.len(), 1);
    assert!(sent_under(&sent[0], 2), "{:?}", sent[0].prompt);
}

/// A chat without a view waits for a compaction provider that can't be reached, such as one that
/// restarts. A stop ends that wait at once too, and the next send asks the provider again.
#[tokio::test(start_paused = true)]
async fn a_stop_while_the_provider_is_unreachable_ends_the_run_at_once() {
    let backend = MemoryBackend::default();
    let (chat, view) = Chat::with_a_run(&backend).await;
    let mut chat = chat.restarted().await;
    let away = Compactor {
        reachable: false,
        ..Compactor::new(None, &view)
    };
    let signals = Signals::default();
    let stop = async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        signals.cancel.cancel();
        Instant::now()
    };
    let send = Some(("r2", "m"));
    let ((ended, sent), stopped) = tokio::join!(
        chat.serve(send, vec![answer_step("r2")], &away, &signals),
        stop
    );
    assert_eq!(stopped.elapsed(), Duration::ZERO, "the stop waited");
    assert_eq!(ended.reason, RunFinishReason::Cancelled);
    assert!(sent.is_empty(), "a stopped run asked the model");

    let back = Compactor::new(Some(Duration::ZERO), &view);
    let steps = vec![answer_step("r3")];
    let (ended, sent) = chat
        .serve(Some(("r3", "m")), steps, &back, &Signals::default())
        .await;
    assert_eq!(ended.reason, RunFinishReason::Completed);
    assert_eq!(sent.len(), 1);
}

/// A chat without a view asks its compaction provider for Setup before its first request. A stop
/// doesn't wait for that answer either, not even for the two seconds one call gets, and the next
/// send asks for Setup again.
#[tokio::test(start_paused = true)]
async fn a_stop_during_the_first_setup_ends_the_run_at_once() {
    let backend = MemoryBackend::default();
    let (chat, view) = Chat::with_a_run(&backend).await;
    let mut chat = chat.restarted().await;
    let silent = Compactor {
        answers_setup: false,
        ..Compactor::new(None, &view)
    };
    let signals = Signals::default();
    let stop = async {
        silent.setting_up.notified().await;
        signals.cancel.cancel();
        Instant::now()
    };
    let send = Some(("r2", "m"));
    let ((ended, sent), stopped) = tokio::join!(
        chat.serve(send, vec![answer_step("r2")], &silent, &signals),
        stop
    );
    assert_eq!(stopped.elapsed(), Duration::ZERO, "the stop waited");
    assert_eq!(ended.reason, RunFinishReason::Cancelled);
    assert_eq!(ended.paused, None);
    assert!(sent.is_empty(), "a stopped run asked the model");

    let back = Compactor::new(Some(Duration::ZERO), &view);
    let steps = vec![answer_step("r3")];
    let (ended, sent) = chat
        .serve(Some(("r3", "m")), steps, &back, &Signals::default())
        .await;
    assert_eq!(ended.reason, RunFinishReason::Completed);
    assert_eq!(*back.setups.lock().unwrap(), 1, "the next send's Setup");
    assert_eq!(sent.len(), 1);
}

/// A process that stops while a chat's first Setup is unanswered pauses the run at once, and the
/// run goes on after the restart.
#[tokio::test(start_paused = true)]
async fn a_restart_during_the_first_setup_pauses_the_run_at_once() {
    let backend = MemoryBackend::default();
    let (chat, view) = Chat::with_a_run(&backend).await;
    let mut chat = chat.restarted().await;
    let silent = Compactor {
        answers_setup: false,
        ..Compactor::new(None, &view)
    };
    let signals = Signals::default();
    let restart = async {
        silent.setting_up.notified().await;
        signals.stop.cancel();
        Instant::now()
    };
    let send = Some(("r2", "m"));
    let ((ended, sent), stopped) = tokio::join!(
        chat.serve(send, vec![answer_step("r2")], &silent, &signals),
        restart
    );
    assert_eq!(stopped.elapsed(), Duration::ZERO, "the restart waited");
    assert_eq!(ended.paused, Some(PauseReason::Restart));
    assert!(sent.is_empty(), "a paused run asked the model");

    let mut chat = chat.restarted().await;
    let back = Compactor::new(Some(Duration::ZERO), &view);
    let steps = vec![answer_step("r2")];
    let (ended, sent) = chat.serve(None, steps, &back, &Signals::default()).await;
    assert_eq!(ended.reason, RunFinishReason::Completed);
    assert_eq!(ended.paused, None);
    assert_eq!(*back.setups.lock().unwrap(), 1, "the resumed run's Setup");
    assert_eq!(sent.len(), 1);
}

/// broca is asked to restart while a ride waits. While the restart still leaves time the ride
/// goes on, and its request is sent with the view.
#[tokio::test(start_paused = true)]
async fn a_ride_that_ends_before_the_restart_is_still_used() {
    let backend = MemoryBackend::default();
    let (mut chat, view) = Chat::with_a_run(&backend).await;
    let compactor = Compactor::new(Some(Duration::from_secs(5)), &view);
    let signals = Signals::default();
    let drain = async {
        compactor.riding.notified().await;
        signals.drain.cancel();
    };
    let send = Some(("r2", "m2"));
    let ((ended, sent), ()) = tokio::join!(
        chat.serve(send, vec![answer_step("r2")], &compactor, &signals),
        drain
    );
    assert_eq!(ended.reason, RunFinishReason::Completed);
    assert_eq!(sent.len(), 1);
    assert!(sent_under(&sent[0], 1), "{:?}", sent[0].prompt);
}

/// When the time before a restart is over, a run whose ride still waits pauses at once and goes on
/// after the restart, where the same step rides again. It never ends interrupted.
#[tokio::test(start_paused = true)]
async fn a_restart_that_cuts_a_ride_pauses_the_run_which_goes_on_afterwards() {
    let backend = MemoryBackend::default();
    let (mut chat, view) = Chat::with_a_run(&backend).await;
    let silent = Compactor::new(None, &view);
    let signals = Signals::default();
    let restart = async {
        silent.riding.notified().await;
        signals.drain.cancel();
        tokio::time::sleep(Duration::from_secs(3)).await;
        signals.stop.cancel();
        Instant::now()
    };
    let send = Some(("r2", "m2"));
    let ((ended, sent), stopped) = tokio::join!(
        chat.serve(send, vec![answer_step("r2")], &silent, &signals),
        restart
    );
    assert_eq!(stopped.elapsed(), Duration::ZERO, "the restart waited");
    assert_eq!(ended.paused, Some(PauseReason::Restart));
    assert!(sent.is_empty(), "a paused run asked the model");
    let first = silent.ride();

    let mut chat = chat.restarted().await;
    let run = chat.session.operations.run.as_ref().unwrap();
    assert_eq!((run.run_id.as_str(), run.finished), ("r2", None));
    let compactor = Compactor::new(Some(Duration::from_secs(5)), &view);
    let steps = vec![answer_step("r2")];
    let (ended, sent) = chat
        .serve(None, steps, &compactor, &Signals::default())
        .await;
    assert_eq!(ended.reason, RunFinishReason::Completed);
    assert_eq!(ended.paused, None);
    assert_eq!(compactor.ride()["causes"], first["causes"]);
    assert_eq!(sent.len(), 1);
    assert!(sent_under(&sent[0], 1), "{:?}", sent[0].prompt);
    let run = chat.session.operations.run.as_ref().unwrap();
    assert_eq!(
        (run.run_id.as_str(), run.finished),
        ("r2", Some(RunFinishReason::Completed))
    );
}

/// A restart cuts the ride of a chat whose earlier requests already used a view. The resumed step
/// rides for the same cause, and its first request is made with the view that ride brings, not
/// with the one from before the model change.
#[tokio::test(start_paused = true)]
async fn a_restart_that_cuts_a_ride_of_a_chat_with_a_view_rides_again() {
    let backend = MemoryBackend::default();
    let (mut chat, view) = Chat::with_a_run(&backend).await;
    let quick = Compactor::new(Some(Duration::ZERO), &view);
    let steps = vec![answer_step("r2")];
    let (_, sent) = chat
        .serve(Some(("r2", "m2")), steps, &quick, &Signals::default())
        .await;
    assert!(sent_under(&sent[0], 1), "{:?}", sent[0].prompt);

    let silent = Compactor::new(None, &view);
    let signals = Signals::default();
    let restart = async {
        silent.riding.notified().await;
        signals.stop.cancel();
    };
    let send = Some(("r3", "m3"));
    let ((ended, sent), ()) = tokio::join!(
        chat.serve(send, vec![answer_step("r3")], &silent, &signals),
        restart
    );
    assert_eq!(ended.paused, Some(PauseReason::Restart));
    assert!(sent.is_empty(), "a paused run asked the model");
    let first = silent.ride();
    assert_eq!(first["causes"], json!(["model_change"]));

    let mut chat = chat.restarted().await;
    let newer = View::seal(2, view.edits.clone());
    let compactor = Compactor::new(Some(Duration::from_secs(5)), &newer);
    let steps = vec![answer_step("r3")];
    let (ended, sent) = chat
        .serve(None, steps, &compactor, &Signals::default())
        .await;
    assert_eq!(ended.reason, RunFinishReason::Completed);
    let again = compactor.ride();
    assert_eq!(again["causes"], first["causes"]);
    assert_eq!(again["applied_view"]["version"], 1);
    assert_eq!(sent.len(), 1);
    assert!(sent_under(&sent[0], 2), "{:?}", sent[0].prompt);
}

/// Restarts a chat that has a view, then sends on another model with the compaction provider that
/// `compactor` makes. Returns how long the model's request took to go out, the request, and the
/// provider with what it was asked.
async fn first_request_after_a_restart(
    compactor: impl FnOnce(&View) -> Compactor,
) -> (Duration, CallOptions, Compactor) {
    let backend = MemoryBackend::default();
    let (mut chat, view) = Chat::with_a_run(&backend).await;
    let quick = Compactor::new(Some(Duration::ZERO), &view);
    let steps = vec![answer_step("r2")];
    let (_, sent) = chat
        .serve(Some(("r2", "m2")), steps, &quick, &Signals::default())
        .await;
    assert!(sent_under(&sent[0], 1), "{:?}", sent[0].prompt);

    let mut chat = chat.restarted().await;
    let compactor = compactor(&view);
    let started = Instant::now();
    let steps = vec![answer_step("r3")];
    let (ended, mut sent) = chat
        .serve(Some(("r3", "m3")), steps, &compactor, &Signals::default())
        .await;
    let waited = started.elapsed();
    assert_eq!(ended.reason, RunFinishReason::Completed);
    assert_eq!(sent.len(), 1);
    (waited, sent.remove(0), compactor)
}

/// A provider that answers no Setup can't answer a ride either. The request goes out with the view
/// the chat has after a few seconds, not after the fifteen a ride may take.
#[tokio::test(start_paused = true)]
async fn a_provider_that_answers_no_setup_holds_a_request_up_for_a_few_seconds_only() {
    for reachable in [true, false] {
        let (waited, request, compactor) = first_request_after_a_restart(|view| Compactor {
            reachable,
            answers_setup: false,
            ..Compactor::new(None, view)
        })
        .await;
        assert!(waited <= Duration::from_secs(8), "{reachable}: {waited:?}");
        assert!(sent_under(&request, 1), "{reachable}: {:?}", request.prompt);
        assert!(compactor.rides.lock().unwrap().is_empty(), "{reachable}");
    }
}

/// A provider that is back within these seconds gets Setup first and then the ride, with the time
/// that is left, and its view shapes the request.
#[tokio::test(start_paused = true)]
async fn a_provider_that_comes_back_in_time_gets_setup_and_then_the_ride() {
    let (_, request, compactor) = first_request_after_a_restart(|view| Compactor {
        missed_setups: Mutex::new(1),
        ..Compactor::new(
            Some(Duration::from_secs(5)),
            &View::seal(2, view.edits.clone()),
        )
    })
    .await;
    assert_eq!(*compactor.setups.lock().unwrap(), 1);
    let ride = compactor.ride();
    assert_eq!(ride["causes"], json!(["model_change"]));
    // One second of the fifteen went by before the second Setup.
    assert_eq!(ride["deadline_ms"], 14_000);
    assert!(sent_under(&request, 2), "{:?}", request.prompt);
}
