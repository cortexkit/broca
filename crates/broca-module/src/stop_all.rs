//! `session.stop_all` ends the session's turn and then everything that the turn started:
//! background commands, remote builds, workers and side questions.
//!
//! One request goes through these steps, in this order:
//!
//! 1. The caller is admitted as for an immediate `run.cancel`, on every request.
//! 2. A stored answer to the same `request_id` is given again, and nothing else happens.
//! 3. The session's actor records which turn is the latest, before it does anything else. A repeat of
//!    a request that got no answer goes on only while that turn is still the latest: it must not end
//!    one that began after the person pressed "stop". The actor then ends the turn. Once the end is
//!    stored it says which tool modules to ask, and no other turn starts or goes on from a pause until
//!    the request is over: the modules stop whatever belongs to the session when they are
//!    asked, so a turn started meanwhile would lose its first commands.
//! 4. The modules are asked, all at the same time, and the open side questions are cut.
//! 5. The answer is stored, then given.
//!
//! Ending the turn and stopping the modules and side questions share one budget ([`BUDGET_MS`]),
//! counted after admission. When the turn doesn't end in it, the request is refused ([`TURN_NOT_ENDED`]): no
//! module was asked and no answer is stored, so the caller may send it again. That finds the turn's
//! stop recorded already, and the modules are asked once the turn has ended.
//!
//! A caller is told to send a request again only once the turn it is about is stored. Before that a
//! repeat could end a turn that began in the meantime, so whatever goes wrong then, such as a full
//! budget, a locked vault or a failed write, is a final refusal ([`StopAllError::Unconfirmed`]).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use broca_protocol::{BindIdentity, BindPrincipal, RunId, SendScope, SessionScope};
use broca_store::SqliteStore;
use cortexkit_role_llm_runner::stop_all::{
    outcomes, ProviderStop, RunnerStop, StopAllReply, StopAllRequest, BUDGET_MS,
};
use serde_json::Value;
use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::actor::{CancelAuthority, LineageCmd};
use crate::registry::{LineageKey, LineageRegistry, OpenError};
use crate::serve::ServeError;

/// The refusal of a request whose turn didn't end in time. Its class is `transient`.
pub const TURN_NOT_ENDED: &str = cortexkit_role_llm_runner::errors::STOP_ALL_TURN_NOT_ENDED;
/// The refusal of a request that must not be sent again: a later turn has begun since it was sent
/// first, or it couldn't be told which turn it is about. Its class is `permanent`.
pub const SUPERSEDED: &str = cortexkit_role_llm_runner::errors::STOP_ALL_SUPERSEDED;

/// A tool module to ask, and how the session's own tool calls reach it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StopTarget {
    /// The module whose tools the plan offers. The answer names it so on every computer.
    pub provider: String,
    /// The computer it is asked on, as the plan's tool route names it; `None` for this one.
    pub peer: Option<String>,
    /// The id that calls to it are sent to: another one than `provider` on another computer
    /// (`fed:<computer>:<module>`).
    pub module: String,
    /// Whether the session's tool calls to the module carry the session's own identity, because the
    /// module also serves the session as its compaction provider or a hook.
    pub session_identity: bool,
}

/// What a tool module answered.
#[derive(Debug, Clone, PartialEq)]
pub enum ModuleStop {
    /// Its items as they came, also with kinds, outcomes and members this version doesn't know.
    Answered {
        items: Vec<Value>,
        more: Option<u64>,
    },
    /// It was asked and didn't answer in time, or not in a way that can be read.
    NoAnswer,
    /// It doesn't offer to stop a session's work.
    NotDeclared,
    /// It couldn't be asked.
    Unreachable,
}

/// Asks one tool module to stop everything it runs for a session.
#[async_trait::async_trait]
pub trait SessionStopper: Send + Sync {
    /// `scope` is the scope that the session was recorded under. Answers by `deadline`.
    async fn stop_session(
        &self,
        session: &BindIdentity,
        scope: Option<&SessionScope>,
        target: &StopTarget,
        request_id: &str,
        deadline: Instant,
    ) -> ModuleStop;
}

/// The part of a request that the session's actor does.
pub struct Ask {
    pub request_id: String,
    /// Where the turn that the request is about is recorded.
    pub requests: Arc<SqliteStore>,
    pub recorded: Arc<Recorded>,
    /// The run to end. `None` ends whichever is active or paused.
    pub run_id: Option<RunId>,
    /// A caller that is no owner, whose grant is checked once more against the session as it
    /// stands when the actor takes the request.
    pub sender: Option<(Option<BindPrincipal>, SendScope)>,
    /// The actor starts no run until the other end of this is dropped.
    pub hold: oneshot::Receiver<()>,
    pub reply: oneshot::Sender<Ended>,
}

const OPEN: u8 = 0;
const RECORDED: u8 = 1;
const GIVEN_UP: u8 = 2;

/// Whether the turn that a request is about is stored for good. The request can run out of time while
/// the session's actor is storing it, and exactly one of the two decides then: the actor stops
/// nothing for a request that was given up.
#[derive(Debug, Default)]
pub struct Recorded(AtomicU8);

impl Recorded {
    /// Notes that the turn is stored. False when the request was given up before.
    pub(crate) fn set(&self) -> bool {
        let set = self
            .0
            .compare_exchange(OPEN, RECORDED, Ordering::SeqCst, Ordering::SeqCst);
        set.is_ok() || set == Err(RECORDED)
    }

    /// Gives the request up unless its turn is stored. Returns whether it is.
    pub(crate) fn give_up(&self) -> bool {
        let given_up = self
            .0
            .compare_exchange(OPEN, GIVEN_UP, Ordering::SeqCst, Ordering::SeqCst);
        given_up == Err(RECORDED)
    }

    /// The refusal when the actor didn't confirm the end of the turn in time.
    fn expired(&self) -> StopAllError {
        if self.give_up() {
            StopAllError::TurnNotEnded
        } else {
            StopAllError::Unconfirmed
        }
    }

    /// Permission is checked even when an earlier request already stopped everything. A timeout
    /// here says nothing about the turn's end and must not expose the saved answer.
    async fn authorize(
        &self,
        deadline: Instant,
        checks: impl std::future::Future<Output = Result<CancelAuthority, ServeError>>,
    ) -> Result<CancelAuthority, StopAllError> {
        match tokio::time::timeout_at(deadline, checks).await {
            Ok(result) => result.map_err(|error| self.refusal(error)),
            Err(_) if self.give_up() => Err(ServeError::Transient(
                "Model Runner could not check who may stop this chat in time. Send the same request again.".into(),
            ).into()),
            Err(_) => Err(StopAllError::Unconfirmed),
        }
    }

    /// The refusal of a request that met `error`. As long as its turn isn't stored, only an error
    /// that says something certain about the request, its caller or the chat keeps its own words.
    fn refusal(&self, error: impl Into<StopAllError>) -> StopAllError {
        match error.into() {
            StopAllError::Serve(error) if !self.give_up() && !is_certain(&error) => {
                tracing::warn!(target: "stop_all", %error,
                    "a request to stop everything failed before its turn was recorded");
                StopAllError::Unconfirmed
            }
            error => error,
        }
    }
}

fn is_certain(error: &ServeError) -> bool {
    matches!(
        error,
        ServeError::InvalidParams { .. }
            | ServeError::ScopeRefused(_)
            | ServeError::HarnessFrozen
            | ServeError::SessionMoving { .. }
            | ServeError::SessionMoved { .. }
            | ServeError::SessionArchived { .. }
            | ServeError::SessionLeft
            | ServeError::Expired { .. }
            | ServeError::UnknownSession
    )
}

/// How the actor's part ended.
#[derive(Debug, PartialEq)]
pub enum Ended {
    /// No run is active, or the end of the one to stop is stored.
    Stopped(Modules),
    /// The session has no run of the given id. Nothing was written.
    UnknownRun,
    Refused(broca_core::ScopeRefusal),
    /// The run to stop has no task any more, and its end could not be stored.
    NotEnded,
    /// The request was sent before, about a turn that isn't the latest any more.
    Superseded,
    /// The same request may succeed later.
    Transient(&'static str),
    Failed(String),
}

/// The tool modules of a session and the scope its calls to them are made under.
#[derive(Debug, Default, PartialEq)]
pub struct Modules {
    pub targets: Vec<StopTarget>,
    pub scope: Option<SessionScope>,
}

/// Why a request got no answer. No answer is stored for it.
#[derive(Debug)]
pub enum StopAllError {
    /// The turn's end wasn't stored within the budget, so no module was asked.
    TurnNotEnded,
    /// The request was sent before, about a turn that isn't the latest any more. Nothing was done.
    Superseded,
    /// It can't be told which turn the request is about. Its record couldn't be written, belongs to a
    /// deleted chat, or was gone when the answer was to be stored. It must not be sent again.
    Unconfirmed,
    Serve(ServeError),
}

impl From<ServeError> for StopAllError {
    fn from(error: ServeError) -> Self {
        Self::Serve(error)
    }
}

impl From<OpenError> for StopAllError {
    fn from(error: OpenError) -> Self {
        Self::Serve(error.into())
    }
}

type Line = tokio::sync::Mutex<()>;

/// What the registry keeps for this operation.
#[derive(Default)]
pub(crate) struct StopAlls {
    modules: OnceLock<Arc<dyn SessionStopper>>,
    replies: OnceLock<Arc<SqliteStore>>,
    /// The requests going on, by session address and `request_id`: a second one with the same id
    /// waits for the first and finds its answer stored.
    lines: Mutex<HashMap<(String, String), Weak<Line>>>,
    /// Called before the next answer is stored, on the thread that stores it.
    #[cfg(test)]
    pub(crate) before_save: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl StopAlls {
    pub(crate) fn set_modules(&self, modules: Arc<dyn SessionStopper>) {
        let _ = self.modules.set(modules);
    }

    pub(crate) fn set_replies(&self, replies: Arc<SqliteStore>) {
        let _ = self.replies.set(replies);
    }

    fn line(&self, address: &str, request_id: &str) -> Arc<Line> {
        let mut lines = self.lines.lock().unwrap_or_else(|e| e.into_inner());
        lines.retain(|_, line| line.strong_count() > 0);
        let line = lines
            .entry((address.to_owned(), request_id.to_owned()))
            .or_default();
        line.upgrade().unwrap_or_else(|| {
            let new = Arc::new(Line::new(()));
            *line = Arc::downgrade(&new);
            new
        })
    }

    fn requests(&self) -> Result<Arc<SqliteStore>, ServeError> {
        let store = self.replies.get().cloned();
        store.ok_or_else(|| store_failed(&"no store is configured"))
    }

    /// Runs `work` on the stored requests, off the runtime.
    async fn stored<T: Send + 'static>(
        &self,
        kind: broca_diagnostics::JobKind,
        work: impl FnOnce(&SqliteStore) -> Result<T, broca_store::StoreError> + Send + 'static,
    ) -> Result<T, ServeError> {
        on_store(self.requests()?, kind, work).await
    }

    /// Deletes the answers kept longer than they are needed.
    pub(crate) async fn prune(&self, now_ms: u64) {
        if self.replies.get().is_some() {
            let _ = self
                .stored(broca_diagnostics::JobKind::StoreWrite, move |store| {
                    store.prune_stop_all_replies(now_ms)
                })
                .await;
        }
    }

    /// Deletes what is kept of the requests to `session`, which is being deleted. Whoever deletes it
    /// waits for this before it lets go of the session's lease, so a session created at the address
    /// afterwards keeps its own requests. Dropping the wait leaves nothing that still deletes.
    pub(crate) fn forget(&self, session: &LineageKey) -> futures::future::BoxFuture<'static, ()> {
        let store = self.replies.get().cloned();
        let address = broca_core::session_addr(session);
        Box::pin(async move {
            let Some(store) = store else { return };
            let awaited = StillAwaited(Arc::new(Mutex::new(true)));
            let (still, of) = (Arc::clone(&awaited.0), address.clone());
            let kind = broca_diagnostics::JobKind::StoreWrite;
            let forgetting = broca_diagnostics::spawn_blocking(kind, move || {
                let still = still.lock().unwrap_or_else(|e| e.into_inner());
                if *still {
                    store.forget_stop_all_replies(&of).map(drop)
                } else {
                    Ok(())
                }
            });
            let failed = |error: &dyn std::fmt::Display| {
                tracing::warn!(target: "stop_all", session = %address, %error,
                    "the stored answers of a deleted session could not be deleted");
            };
            match forgetting.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => failed(&error),
                Err(error) => failed(&error),
            }
        })
    }
}

/// Whether the session's deletion still waits for its requests to be deleted. Dropping it waits for a
/// deletion of them that has begun, and keeps one from beginning later.
struct StillAwaited(Arc<Mutex<bool>>);

impl Drop for StillAwaited {
    fn drop(&mut self) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = false;
    }
}

const STORE_FAILED: &str = "broca could not use its stored answers. Send the same request again.";

fn store_failed(error: &dyn std::fmt::Display) -> ServeError {
    tracing::warn!(target: "stop_all", %error, "the stored answers of stopped sessions could not be used");
    ServeError::Transient(STORE_FAILED.into())
}

async fn on_store<T: Send + 'static>(
    store: Arc<SqliteStore>,
    kind: broca_diagnostics::JobKind,
    work: impl FnOnce(&SqliteStore) -> Result<T, broca_store::StoreError> + Send + 'static,
) -> Result<T, ServeError> {
    broca_diagnostics::spawn_blocking(kind, move || work(&store))
        .await
        .map_err(|error| store_failed(&error))?
        .map_err(|error| store_failed(&error))
}

/// Names a session's latest turn: the session's incarnation, which another session at the same
/// address doesn't share, and the run. A session without a run, and an address without a session,
/// have names of their own.
pub(crate) fn turn_name(incarnation: Option<&str>, run_id: Option<&str>) -> String {
    serde_json::to_string(&(incarnation, run_id)).expect("two strings encode")
}

/// The incarnation of the session that a turn named by [`turn_name`] belongs to. `None` when the
/// request came before there was a session.
fn session_of(turn: &str) -> Option<String> {
    match serde_json::from_str::<(Option<String>, Option<String>)>(turn) {
        Ok((incarnation, _)) => incarnation,
        // No session has such an incarnation.
        Err(_) => Some(turn.to_owned()),
    }
}

/// The incarnation of the session stored at the address of `session` now.
async fn incarnation(
    registry: &LineageRegistry,
    session: &LineageKey,
) -> Result<Option<String>, ServeError> {
    let runtime = registry
        .store_runtime()
        .ok_or_else(|| store_failed(&"the session store is not open"))?;
    let address = broca_session_store::backend::SessionAddr(broca_core::session_addr(session));
    broca_diagnostics::spawn_blocking(broca_diagnostics::JobKind::StoreRead, move || {
        runtime.stored_incarnation(&address)
    })
    .await
    .map_err(|error| store_failed(&error))?
    .map_err(|error| store_failed(&error))
}

/// How long a refusal may wait to learn whether the request's turn is on record.
const EARLY_LOOKUP: Duration = Duration::from_secs(2);

/// The refusal of a request that failed with `error` before it reached [`serve`], while its caller or
/// the chat was checked. It says whether the request may come again, never what it was answered: the
/// caller may have no right to know.
pub(crate) async fn refuse_early(
    registry: &LineageRegistry,
    session: &LineageKey,
    request_id: &str,
    error: ServeError,
) -> StopAllError {
    let recorded = Recorded::default();
    if !is_certain(&error) {
        let (address, request_id) = (broca_core::session_addr(session), request_id.to_owned());
        let lookup = registry
            .stop_alls()
            .stored(broca_diagnostics::JobKind::StoreRead, move |store| {
                store.stop_all_request(&address, &request_id)
            });
        if let Ok(Ok(Some(_))) = tokio::time::timeout(EARLY_LOOKUP, lookup).await {
            recorded.set();
        }
    }
    recorded.refusal(error)
}

/// [`refuse_early`] for a handler that keeps no requests.
pub fn refuse_unrecorded(error: ServeError) -> StopAllError {
    Recorded::default().refusal(error)
}

/// Records that the request is about `latest`, the latest turn, unless it was recorded about
/// another one before.
pub(crate) async fn record_turn(
    requests: Arc<SqliteStore>,
    session: &LineageKey,
    request_id: &str,
    latest: String,
    recorded: &Recorded,
) -> Result<(), Box<Ended>> {
    let (address, request_id) = (broca_core::session_addr(session), request_id.to_owned());
    let about = on_store(
        requests,
        broca_diagnostics::JobKind::StoreWrite,
        move |store| {
            let about = store.begin_stop_all(&address, &request_id, &latest, now_ms())?;
            Ok(about == latest)
        },
    );
    let Ok(is_latest) = about.await else {
        return Err(Box::new(Ended::Transient(STORE_FAILED)));
    };
    // Nobody waits any more for a request that was given up.
    if recorded.set() && is_latest {
        Ok(())
    } else {
        Err(Box::new(Ended::Superseded))
    }
}

fn now_ms() -> u64 {
    broca_core::clock::epoch_millis().unwrap_or_default()
}

const CLOSED: &str = "the session closed before it was stopped. Send the same request again.";

fn no_such_run() -> ServeError {
    ServeError::InvalidParams {
        field: "run_id".into(),
        message: "this session has no run of that id".into(),
    }
}

/// Checks the members of a request before anything is asked about its session.
pub fn check_params(params: &Value) -> Result<StopAllRequest, ServeError> {
    let checked = match params.as_object() {
        Some(params) => cortexkit_role_llm_runner::stop_all::check_request(params),
        None => Err("request_id".into()),
    };
    checked.map_err(|field| ServeError::InvalidParams {
        message: format!(
            "session.stop_all takes a request_id of 1 to 128 printable ASCII characters and an \
             optional run_id; {field} is missing or wrong"
        ),
        field,
    })
}

/// One request and who sent it, over a route that says `scope`.
struct Call<'a> {
    registry: &'a LineageRegistry,
    session: &'a LineageKey,
    request: &'a StopAllRequest,
    principal: Option<&'a BindPrincipal>,
    scope: &'a SendScope,
}

/// A request that may go on.
struct Entered {
    recorded: Arc<Recorded>,
    authority: CancelAuthority,
    /// The answer that an equal request got before.
    reply: Option<String>,
}

impl Call<'_> {
    /// Checks the caller's right and that the chat is here, and looks for an earlier equal request.
    async fn enter(&self) -> Result<Entered, StopAllError> {
        let Self {
            registry, session, ..
        } = self;
        let deadline = Instant::now() + Duration::from_millis(BUDGET_MS);
        let recorded = Arc::new(Recorded::default());
        let (address, request_id) = (
            broca_core::session_addr(session),
            self.request.request_id.clone(),
        );
        // Read before the caller is checked, so that a caller who was told to send its request again
        // is told so also when the check fails for the moment. The answer is given only after it.
        let earlier = registry
            .stop_alls()
            .stored(broca_diagnostics::JobKind::StoreRead, move |store| {
                store.stop_all_request(&address, &request_id)
            });
        let earlier = tokio::time::timeout_at(deadline, earlier).await;
        if matches!(earlier, Ok(Ok(Some(_)))) {
            recorded.set();
        }
        let checks = async {
            let authority = registry
                .resolve_cancel_authority(
                    session,
                    self.principal,
                    self.scope,
                    broca_records::record::RunCancelAt::Now,
                )
                .await?;
            // A chat that is moving or lives elsewhere is refused also when the answer is still here.
            registry.check_move(session, true)?;
            registry
                .check_expired(session, self.request.run_id.as_deref())
                .await?;
            Ok::<_, ServeError>(authority)
        };
        let authority = recorded.authorize(deadline, checks).await?;
        let Ok(Ok(earlier)) = earlier else {
            return Err(StopAllError::Unconfirmed);
        };
        // A crash can leave requests behind that were about a deleted session of this address.
        let about = earlier
            .as_ref()
            .and_then(|earlier| session_of(&earlier.turn));
        if about.is_some() {
            let here = tokio::time::timeout_at(deadline, incarnation(registry, session))
                .await
                .map_err(|_| recorded.expired())?
                .map_err(|error| recorded.refusal(error))?;
            if here != about {
                return Err(StopAllError::Unconfirmed);
            }
        }
        Ok(Entered {
            recorded,
            authority,
            reply: earlier.and_then(|earlier| earlier.reply),
        })
    }
}

/// Serves `request` for `principal`, over a route that says `scope`.
pub(crate) async fn serve(
    registry: &LineageRegistry,
    session: &LineageKey,
    request: StopAllRequest,
    principal: Option<&BindPrincipal>,
    scope: &SendScope,
) -> Result<Value, StopAllError> {
    let call = Call {
        registry,
        session,
        request: &request,
        principal,
        scope,
    };
    let stops = registry.stop_alls();
    let address = broca_core::session_addr(session);
    let line = stops.line(&address, &request.request_id);
    let first = match Arc::clone(&line).try_lock_owned() {
        Ok(first) => first,
        Err(_) => {
            // A repeat waits for the first request, unless its caller may not ask at all. What was
            // sent to the session after it doesn't wait.
            call.enter().await?;
            crate::store_reads::turn::place_taken().await;
            line.lock_owned().await
        }
    };
    // Also after waiting: the plan can have taken the caller's right away meanwhile, also to read the
    // answer.
    let Entered {
        recorded,
        authority,
        reply,
    } = call.enter().await?;
    if let Some(reply) = reply {
        return serde_json::from_str(&reply).map_err(|error| {
            ServeError::Open(format!("a stored answer can't be read: {error}"), None).into()
        });
    }
    let sender = match authority {
        CancelAuthority::Owner => None,
        CancelAuthority::Sender => Some((principal.cloned(), scope.clone())),
    };

    let deadline = Instant::now() + Duration::from_millis(BUDGET_MS);
    let run_id = request.run_id.clone().map(RunId);
    let ending = end_turn(
        registry,
        session,
        (&request.request_id, &recorded),
        run_id,
        sender,
    );
    // Dropping `held`, also when this request is dropped, lets the actor start runs again.
    let (modules, held) = tokio::time::timeout_at(deadline, ending)
        .await
        .map_err(|_| recorded.expired())?
        .map_err(|error| recorded.refusal(error))?;
    let scope = modules.scope.as_ref();
    let request_id = request.request_id.as_str();
    let asked = futures::future::join_all(modules.targets.iter().map(|target| async move {
        let asking = async {
            match stops.modules.get() {
                Some(stopper) => {
                    stopper
                        .stop_session(session, scope, target, request_id, deadline)
                        .await
                }
                None => ModuleStop::Unreachable,
            }
        };
        let answer = tokio::time::timeout_at(deadline, asking).await;
        entry(target, answer.unwrap_or(ModuleStop::NoAnswer))
    }));
    let own = async {
        match registry.fork_manager() {
            Ok(forks) => forks.cut_asks(session, deadline).await,
            // Without the session store no side question was ever begun.
            Err(_) => Vec::new(),
        }
    };
    let (providers, own) = tokio::join!(asked, own);
    let items = own
        .into_iter()
        .map(|item| serde_json::to_value(item).expect("a stopped item encodes"))
        .collect();
    let reply = serde_json::to_value(StopAllReply::new(providers, RunnerStop::new(items)))
        .expect("the answer encodes");
    let text = reply.to_string();
    let request_id = request_id.to_owned();
    #[cfg(test)]
    let before_save = stops.before_save.lock().unwrap().take();
    // Whoever stores the answer also keeps equal requests waiting and the session from starting a run,
    // even when this request is dropped meanwhile: both may go on only once the answer is stored.
    let kept = stops
        .stored(broca_diagnostics::JobKind::StoreWrite, move |store| {
            #[cfg(test)]
            if let Some(before_save) = before_save {
                before_save();
            }
            let kept = store.keep_stop_all_reply(&address, &request_id, &text);
            drop((held, first));
            kept
        })
        .await?;
    if !kept {
        // Its record is gone, so a repeat would be taken for a new request and never get this answer.
        return Err(StopAllError::Unconfirmed);
    }
    tracing::info!(
        target: "stop_all",
        session = ?session,
        modules = modules.targets.len(),
        answered = reply["providers"].as_array().map_or(0, |all| {
            all.iter().filter(|one| one["outcome"] == outcomes::ANSWERED).count()
        }),
        "stopped everything a session was running",
    );
    Ok(reply)
}

/// Has the session's actor end the turn. The actor starts no run until the sender returned with the
/// modules is dropped. When an actor that was just closing doesn't take the request, the next one gets
/// it; one that was taken isn't given to another.
async fn end_turn(
    registry: &LineageRegistry,
    session: &LineageKey,
    (request_id, recorded): (&str, &Arc<Recorded>),
    run_id: Option<RunId>,
    sender: Option<(Option<BindPrincipal>, SendScope)>,
) -> Result<(Modules, oneshot::Sender<()>), StopAllError> {
    let requests = registry.stop_alls().requests()?;
    loop {
        registry.check_move(session, true)?;
        registry
            .check_expired(session, run_id.as_ref().map(|run_id| run_id.0.as_str()))
            .await?;
        let actor = match registry.actor_for(session).await {
            // Nothing was ever sent to it, so it has no run and no plan.
            Err(OpenError::UnknownSession) if run_id.is_none() => {
                let latest = turn_name(None, None);
                record_turn(requests, session, request_id, latest, recorded)
                    .await
                    .map_err(|ended| refused(*ended))?;
                return Ok((Modules::default(), oneshot::channel().0));
            }
            Err(OpenError::UnknownSession) => return Err(no_such_run().into()),
            actor => actor?,
        };
        let (held, hold) = oneshot::channel();
        let (reply, answer) = oneshot::channel();
        let ask = Ask {
            request_id: request_id.to_owned(),
            requests: Arc::clone(&requests),
            recorded: Arc::clone(recorded),
            run_id: run_id.clone(),
            sender: sender.clone(),
            hold,
            reply,
        };
        if actor
            .send(LineageCmd::StopAll(Box::new(ask)))
            .await
            .is_err()
        {
            continue;
        }
        // Whatever is sent to the session from now on reaches the actor after this command, and
        // needn't wait for the modules.
        crate::store_reads::turn::place_taken().await;
        return match answer.await {
            Ok(Ended::Stopped(modules)) => Ok((modules, held)),
            Ok(other) => Err(refused(other)),
            // The actor closed before it answered. What was sent to the session after this request
            // can come first at the next actor, where another turn could be the latest.
            Err(_) => Err(ServeError::Transient(CLOSED.into()).into()),
        };
    }
}

/// The refusal of a request that the actor didn't carry out.
fn refused(ended: Ended) -> StopAllError {
    match ended {
        Ended::UnknownRun => no_such_run().into(),
        Ended::Refused(refusal) => ServeError::ScopeRefused(refusal).into(),
        Ended::NotEnded => StopAllError::TurnNotEnded,
        Ended::Superseded => StopAllError::Superseded,
        Ended::Transient(message) => ServeError::Transient(message.into()).into(),
        Ended::Failed(error) => ServeError::Open(error, None).into(),
        Ended::Stopped(_) => unreachable!("a request that was carried out isn't refused"),
    }
}

/// The answer's entry for `target`.
fn entry(target: &StopTarget, answer: ModuleStop) -> ProviderStop {
    let outcome = match &answer {
        ModuleStop::Answered { .. } => outcomes::ANSWERED,
        ModuleStop::NoAnswer => outcomes::NO_ANSWER,
        ModuleStop::NotDeclared => outcomes::NOT_DECLARED,
        ModuleStop::Unreachable => outcomes::UNREACHABLE,
    };
    let mut entry = ProviderStop::new(target.provider.clone(), outcome);
    entry.peer.clone_from(&target.peer);
    if let ModuleStop::Answered { items, more } = answer {
        entry.items = Some(items);
        entry.more = more;
    }
    entry
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serve::StoppingAt;
    use broca_protocol::ErrorClass;

    /// What passes by itself invites a caller to repeat its request. That is allowed only once the
    /// turn that the request is about is stored.
    #[test]
    fn a_passing_failure_invites_a_repeat_only_for_a_recorded_turn() {
        let passing: [fn() -> ServeError; 5] = [
            || ServeError::Transient(STORE_FAILED.into()),
            || ServeError::Open("the vault is locked".into(), Some(ErrorClass::Transient)),
            || OpenError::NeedsRecovery.into(),
            || ServeError::ModuleStopping(StoppingAt::Open),
            || ServeError::SessionHeld("another process has it".into()),
        ];
        for error in passing {
            let refusal = Recorded::default().refusal(error());
            assert!(matches!(refusal, StopAllError::Unconfirmed), "{refusal:?}");
            let recorded = Recorded::default();
            assert!(recorded.set());
            let refusal = recorded.refusal(error());
            assert!(matches!(refusal, StopAllError::Serve(_)), "{refusal:?}");
        }
        for error in [
            no_such_run(),
            ServeError::SessionMoving {
                cut_id: "cut".into(),
            },
            ServeError::SessionMoved { holder: None },
            ServeError::SessionArchived {
                archive: "archive".into(),
            },
            ServeError::Expired { expired_at_ms: 1 },
        ] {
            let refusal = Recorded::default().refusal(error);
            assert!(matches!(refusal, StopAllError::Serve(_)), "{refusal:?}");
        }
    }

    /// An actor that lets the first request to stop everything go unanswered, as one that closes does.
    /// It answers a second one.
    struct Closing {
        /// Whether it first records the turn of the request.
        records: bool,
        asked: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl crate::registry::LineageOpener for Closing {
        /// A session store whose runtime never opens: this opener keeps no sessions.
        fn store_slot(&self) -> &Arc<crate::store_open::StoreSlot> {
            static SLOT: OnceLock<Arc<crate::store_open::StoreSlot>> = OnceLock::new();
            SLOT.get_or_init(|| {
                Arc::new(crate::store_open::StoreSlot::awaiting_key(
                    std::path::Path::new("/nonexistent-broca-test-store"),
                    1,
                ))
            })
        }

        async fn open(
            &self,
            _: &LineageKey,
            gen: u64,
            _: crate::registry::RegistryHandle,
        ) -> Result<crate::registry::ActorHandle, OpenError> {
            let (tx, mut commands) = tokio::sync::mpsc::channel(1);
            let (records, asked) = (self.records, self.asked.clone());
            tokio::spawn(async move {
                while let Some(command) = commands.recv().await {
                    let LineageCmd::StopAll(ask) = command else {
                        continue;
                    };
                    if asked.fetch_add(1, Ordering::SeqCst) > 0 {
                        let _ = ask.reply.send(Ended::Stopped(Modules::default()));
                    } else if records {
                        ask.recorded.set();
                    }
                }
            });
            Ok(crate::registry::ActorHandle {
                tx,
                gen,
                session_id: None,
                run_in_flight: Arc::default(),
                first_episode: Arc::default(),
            })
        }
    }

    /// What was sent to the session after the request can come first at another actor, so the
    /// request isn't given to one: its turn would be another.
    #[tokio::test]
    async fn a_request_whose_actor_closed_is_given_to_no_other() {
        for records in [false, true] {
            let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let registry = LineageRegistry::new(Arc::new(Closing {
                records,
                asked: asked.clone(),
            }));
            let requests = Arc::new(SqliteStore::open_in_memory().unwrap());
            registry.stop_alls().set_replies(requests);
            let session = BindIdentity::new("/project", "harness", "s1");
            let recorded = Arc::new(Recorded::default());
            let ended = end_turn(&registry, &session, ("stop", &recorded), None, None).await;
            let refusal = recorded.refusal(ended.unwrap_err());
            assert_eq!(asked.load(Ordering::SeqCst), 1);
            if records {
                assert!(
                    matches!(refusal, StopAllError::Serve(ServeError::Transient(_))),
                    "{refusal:?}"
                );
            } else {
                assert!(matches!(refusal, StopAllError::Unconfirmed), "{refusal:?}");
            }
        }
    }

    /// The deletion of a session is broken off before its requests began to be deleted. The lease is
    /// free then, and they may belong to a new session.
    #[test]
    fn a_deletion_that_was_broken_off_forgets_nothing() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let session = BindIdentity::new("/project", "harness", "s1");
            let address = broca_core::session_addr(&session);
            let store = Arc::new(SqliteStore::open_in_memory().unwrap());
            store.begin_stop_all(&address, "stop", "turn", 1).unwrap();
            let stops = StopAlls::default();
            stops.set_replies(store.clone());
            // The only thread for such work is busy.
            let (release, released) = std::sync::mpsc::channel::<()>();
            let busy = tokio::task::spawn_blocking(move || released.recv().is_err());
            let mut forgetting = stops.forget(&session);
            assert!(futures::FutureExt::now_or_never(&mut forgetting).is_none());
            drop(forgetting);
            drop(release);
            assert!(busy.await.unwrap());
            // Runs after whatever waited for the thread.
            tokio::task::spawn_blocking(|| ()).await.unwrap();
            assert!(store.stop_all_request(&address, "stop").unwrap().is_some());
        });
    }

    #[test]
    fn a_request_is_recorded_or_given_up_but_never_both() {
        let recorded = Recorded::default();
        assert!(matches!(recorded.expired(), StopAllError::Unconfirmed));
        assert!(!recorded.set(), "nothing may be stopped for it any more");
        let recorded = Recorded::default();
        assert!(recorded.set() && recorded.set());
        assert!(matches!(recorded.expired(), StopAllError::TurnNotEnded));
    }

    #[tokio::test(start_paused = true)]
    async fn checking_a_repeat_can_time_out_even_when_the_first_stop_succeeded() {
        for earlier in [false, true] {
            let recorded = Recorded::default();
            if earlier {
                assert!(recorded.set());
            }
            let until = Instant::now() + Duration::from_millis(BUDGET_MS);
            let result = recorded.authorize(until, std::future::pending()).await;
            match result {
                Err(StopAllError::Serve(ServeError::Transient(_))) if earlier => {}
                Err(StopAllError::Unconfirmed) if !earlier => {}
                _ => panic!("a slow permission check cannot say that the turn failed to end"),
            }
            assert_eq!(recorded.set(), earlier);
        }
    }
}
