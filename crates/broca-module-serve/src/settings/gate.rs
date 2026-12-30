//! The settings gate on broca's daemon connection: broca takes its settings from the daemon
//! instead of reading `broca.jsonc`, when the daemon offers that (`config.gate` in HELLO_ACK).
//!
//! broca registers unready, with `config.review` among its control operations, and builds
//! nothing from the settings yet. [`wait_for_settings`] then declares broca's schema and asks
//! for its view (`config.get`). Until a view broca can build from arrives, the connection
//! answers health probes as degraded with the reason, reviews proposed settings, refuses every
//! route bind with the retryable `module_warming`, and asks again whenever the daemon says the
//! settings changed. broca never falls back to the file or to defaults while it waits.
//!
//! With a view in hand, `main` builds every component from it exactly as it would from the
//! file. Then the serve loop sends `catalog.update` with the real provider roles and
//! `ready: true` in one request, and acknowledges the view with `config.applied`
//! ([`Gate::finish_start`]).
//!
//! Later views: one that changes only fields applied in place is
//! applied and acknowledged. One that changes a field read at start is left alone: the daemon
//! restarts broca once it approves that view, and the new process starts from it.
//!
//! An install with no approval stamp is different. Every view there is generation 0 with no
//! delivery attempt, so the generation orders nothing and there is nothing to acknowledge, and
//! the daemon never restarts broca over a file edit. So on each change broca reads the view
//! again and compares its settings with what it runs on: it applies the fields applied in
//! place, keeps the others until its next start, and names those in its health.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::Serialize;
use serde_json::Value;
use subc_config::Schema;
use subc_protocol::config::{
    ConfigAppliedRequest, ConfigApplyResult, ConfigChanged, ConfigDeclareRequest, ConfigGetReply,
    ConfigGetRequest, ConfigReviewRequest, ConfigStatus, ConfigView, CONFIG_CHANGED_OP,
    CONFIG_REVIEW_OP,
};
use subc_protocol::session::{
    HealthStatus, ModuleControlCommand, ModuleControlRequest, ModuleControlRequestFromModule,
    ModuleControlResponse,
};
use subc_protocol::{ErrorBody, Flags, Frame, FrameType, Priority};
use subc_transport::{read_frame, write_frame, FrameIoError};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::sync::oneshot;

use super::Settings;
use crate::ServeIoError;

/// The first correlation id the gate uses for its own requests: above the serve loop's (HELLO
/// is 1) and below the scope describer's (`1 << 40`), so no reply is ever taken for another's.
const FIRST_GATE_CORR: u64 = 1 << 36;

/// How long one of the gate's requests waits for the daemon's answer.
const CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// What a probe reads while broca waits, and why it can't start yet.
const WAITING_FOR_SETTINGS: &str = "waiting for the daemon's settings";

/// What a probe reads between broca's settings and its first served request.
const BUILDING: &str = "starting: the settings are read, the stores and connections are not ready";

/// The same for a person.
const BUILDING_SUMMARY: &str =
    "Model Runner is still starting. Chats can begin as soon as it is done, without a restart";

/// The longest sentence for a person that the daemon passes on.
const SUMMARY_MAX_CHARS: usize = subc_protocol::session::HEALTH_SUMMARY_MAX_CHARS;

/// The daemon's answer to one of the gate's requests.
#[derive(Debug)]
pub enum Reply {
    /// A `Response` frame's body.
    Done(Vec<u8>),
    /// An `Error` frame's body.
    Refused(ErrorBody),
}

/// The gate's requests on channel 0 of the module connection, matched to their answers by
/// correlation id. Before the serve loop runs, [`wait_for_settings`] reads the answers itself;
/// once the loop runs, it hands each frame here first ([`Gate::on_frame`]).
struct Calls {
    next_corr: AtomicU64,
    pending: Mutex<HashMap<u64, Pending>>,
    ready: AtomicBool,
    /// The daemon confirmed this delivery attempt on this wire. Taking settings locally does
    /// not imply the acknowledgement made it through, and a resumed wire starts fresh.
    acknowledged: Mutex<Option<(u64, u64)>>,
    /// The serve loop's outgoing queue, once it runs.
    writer: Mutex<Option<broca_diagnostics::Sender<Frame>>>,
    /// Woken when `writer` is set, for a request made before the serve loop runs.
    writer_set: tokio::sync::Notify,
    ver: u8,
}

struct Pending {
    reply: oneshot::Sender<Reply>,
    publishes_readiness: bool,
}

impl Calls {
    fn new(ver: u8) -> Self {
        Self {
            next_corr: AtomicU64::new(FIRST_GATE_CORR),
            pending: Mutex::new(HashMap::new()),
            ready: AtomicBool::new(false),
            acknowledged: Mutex::new(None),
            writer: Mutex::new(None),
            writer_set: tokio::sync::Notify::new(),
            ver,
        }
    }

    /// A request frame for `body` and the receiver its answer arrives on.
    fn begin(
        &self,
        body: &impl Serialize,
    ) -> Result<(Frame, oneshot::Receiver<Reply>), ServeIoError> {
        self.begin_tracked(body, false)
    }

    fn begin_tracked(
        &self,
        body: &impl Serialize,
        publishes_readiness: bool,
    ) -> Result<(Frame, oneshot::Receiver<Reply>), ServeIoError> {
        let corr = self.next_corr.fetch_add(1, Ordering::Relaxed);
        let body = serde_json::to_vec(body).map_err(|error| ServeIoError(error.to_string()))?;
        let frame = Frame::build_with_version(
            self.ver,
            FrameType::Request,
            control_flags(),
            0,
            0,
            corr,
            body,
        )
        .map_err(|error| ServeIoError(error.to_string()))?;
        let (tx, rx) = oneshot::channel();
        self.pending.lock().unwrap().insert(
            corr,
            Pending {
                reply: tx,
                publishes_readiness,
            },
        );
        Ok((frame, rx))
    }

    /// Takes `frame` when it answers one of the gate's requests.
    fn on_frame(&self, frame: &Frame) -> bool {
        if frame.header.channel != 0
            || !matches!(frame.header.ty, FrameType::Response | FrameType::Error)
        {
            return false;
        }
        let Some(waiter) = self.pending.lock().unwrap().remove(&frame.header.corr) else {
            return false;
        };
        let reply = if frame.header.ty == FrameType::Response {
            // Record the catalog ACK in wire order. An upgrade announcement can be read
            // before the startup task is scheduled to receive this reply.
            if waiter.publishes_readiness {
                self.ready.store(true, Ordering::Release);
            }
            Reply::Done(frame.body.clone())
        } else {
            Reply::Refused(
                serde_json::from_slice(&frame.body).unwrap_or_else(|_| ErrorBody {
                    code: "invalid_reply".into(),
                    message: "the daemon's refusal could not be read".into(),
                    detail: None,
                }),
            )
        };
        let _ = waiter.reply.send(reply);
        true
    }

    /// Sends `body` through the serve loop's queue and waits for its answer. A request made after
    /// the serve loop took the connection but before it set its queue here (a claim for a
    /// connection opened just then) waits for the queue.
    async fn call(&self, body: &impl Serialize) -> Result<Reply, ServeIoError> {
        self.call_tracked(body, false).await
    }

    async fn call_tracked(
        &self,
        body: &impl Serialize,
        publishes_readiness: bool,
    ) -> Result<Reply, ServeIoError> {
        let writer = loop {
            // Created before the check, so a queue set between the two still wakes it.
            let set = self.writer_set.notified();
            if let Some(writer) = self.writer.lock().unwrap().clone() {
                break writer;
            }
            if tokio::time::timeout(CALL_TIMEOUT, set).await.is_err() {
                return Err(ServeIoError(
                    "the settings gate's request has no connection to go out on".into(),
                ));
            }
        };
        let (frame, rx) = self.begin_tracked(body, publishes_readiness)?;
        let corr = frame.header.corr;
        if writer.send(frame).await.is_err() {
            self.pending.lock().unwrap().remove(&corr);
            return Err(ServeIoError("egress channel closed".into()));
        }
        match tokio::time::timeout(CALL_TIMEOUT, rx).await {
            Ok(Ok(reply)) => Ok(reply),
            Ok(Err(_)) => Err(ServeIoError(
                "the connection closed before the daemon answered".into(),
            )),
            Err(_) => {
                self.pending.lock().unwrap().remove(&corr);
                Err(ServeIoError("the daemon did not answer within 30 s".into()))
            }
        }
    }
}

fn control_flags() -> Flags {
    Flags::new(false, Priority::Passive, false)
}

/// The settings view broca runs on.
#[derive(Clone)]
struct Applied {
    /// The settings of the newest view broca took: in-place fields come from it.
    effective: Value,
    generation: u64,
    attempt: Option<u64>,
    /// The settings broca started from, which fields read at start still follow.
    started: Value,
    /// Fields read at start whose newer value waits for broca's next start (unstamped installs,
    /// where the daemon restarts nothing), as JSON pointers.
    waiting_restart: Vec<String>,
    /// Where the newest unstamped view broca refused fails its checks, while broca keeps the
    /// settings it runs on.
    refused_at: Option<String>,
}

/// broca's side of the settings gate on one module connection.
pub struct Gate {
    calls: Calls,
    schema: &'static Schema,
    user_file: Option<String>,
    /// The view broca runs on; `None` when the daemon has no gate and broca read its file.
    applied: Mutex<Option<Applied>>,
    startup_at: Mutex<Option<Instant>>,
}

/// How [`wait_for_settings`] ended.
pub enum GateStart {
    /// A view broca can build from: start from these settings, then serve through the gate.
    Settings(Settings, Arc<Gate>),
    /// The daemon ended the connection, or asked broca to stop, before any view arrived.
    Stopped(crate::ServeEnd),
}

/// What [`Gate::take_in_place`] did with a changed view.
enum InPlace {
    /// broca runs on a newer view with other settings.
    Stale,
    /// A field read at start changed: the view waits for the restart the daemon makes.
    WaitsForRestart,
    /// The view's in-place fields are live, and broca runs on its generation.
    Taken,
}

/// Why broca can't start yet, as a probe reports it.
#[derive(Clone, Debug, PartialEq)]
enum Waiting {
    /// No answer to the declaration or the request for the view yet.
    Asking,
    /// The daemon has no settings broca may use yet (`config_gated`, or no view).
    NotApproved,
    /// The view the daemon offers fails a check broca makes before building from it: where, and
    /// whether the view is the settings file as it is now, because nobody has approved settings.
    Refused { path: String, unstamped: bool },
    /// The daemon can't use the settings file, and nobody has approved settings it could offer
    /// instead. `path` is the setting at fault, when the daemon names one.
    File { path: Option<String> },
    /// The daemon refused a request for a reason other than the two above.
    Failed(String),
}

impl Waiting {
    /// Why the daemon's refusal `error` of the request for the view keeps broca waiting. For a
    /// setting it refuses, the daemon answers `<module>: <JSON pointer>`; for a file it can't
    /// read or parse, a sentence that names no place in it.
    fn refused(error: ErrorBody) -> Self {
        match error.code.as_str() {
            subc_protocol::error_codes::CONFIG_GATED => Self::NotApproved,
            "value_invalid" | "input_unavailable" => Self::File {
                path: error
                    .message
                    .split_once(": ")
                    .map(|(_, path)| path)
                    .filter(|path| path.starts_with('/') && !path.contains(char::is_whitespace))
                    .map(str::to_owned),
            },
            _ => Self::Failed(error.code),
        }
    }

    /// What a person reads when the settings in their file `user_file` are what broca waits for.
    /// The daemon shows a sentence of at most 200 characters, so a longer one loses its details.
    fn summary(&self, user_file: &str) -> Option<String> {
        let path = match self {
            Self::File { path } => path.as_deref(),
            Self::Refused {
                path,
                unstamped: true,
            } => Some(path.as_str()),
            _ => return None,
        };
        let setting = path.map(|path| {
            let setting = path.trim_start_matches('/').replace('/', ".");
            format!(" The setting at fault is {setting}.")
        });
        let long = format!(
            "Model Runner can't read its settings in {user_file}. Correct the file, or open \
             Settings in the Alfonso app.{}",
            setting.unwrap_or_default()
        );
        Some(if long.chars().count() <= SUMMARY_MAX_CHARS {
            long
        } else {
            "Model Runner can't read its settings file. Correct the file, or open Settings in the \
             Alfonso app."
                .into()
        })
    }

    fn detail(&self, user_file: &str) -> String {
        if let Some(summary) = self.summary(user_file) {
            return format!("{WAITING_FOR_SETTINGS}: {summary}");
        }
        match self {
            Self::Asking => WAITING_FOR_SETTINGS.into(),
            Self::NotApproved => format!("{WAITING_FOR_SETTINGS}: none are approved yet"),
            Self::Refused { path, .. } => {
                format!("{WAITING_FOR_SETTINGS}: the offered view is refused at {path}")
            }
            Self::File { .. } => unreachable!("a refused file always has a summary"),
            Self::Failed(code) => format!("{WAITING_FOR_SETTINGS}: the daemon refused ({code})"),
        }
    }
}

/// Declare broca's settings and wait for a view it can start from, on a module connection
/// that has just registered unready. `user_file` is the path the declaration names for
/// `broca.jsonc`. Every frame that arrives meanwhile is answered here; nothing in broca is built
/// yet, so none of them can reach a session.
pub async fn wait_for_settings<R, W>(
    reader: &mut R,
    writer: &mut W,
    negotiated_ver: u8,
    user_file: &str,
) -> Result<GateStart, ServeIoError>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let schema = super::schema();
    let calls = Calls::new(negotiated_ver);
    let declare =
        ConfigDeclareRequest::new(super::schema_document().clone(), user_file, Vec::new());
    let (frame, rx) = calls.begin(&declare)?;
    write(writer, frame).await?;
    // The daemon answers no request for the view before it has taken the declaration, so a
    // refused one is made again rather than followed by such a request.
    let mut declaring = Some(rx);
    let mut declared = false;
    let mut asked: Option<oneshot::Receiver<Reply>> = None;
    let mut waiting = Waiting::Asking;
    loop {
        let frame = match read_frame(reader).await {
            Ok(Some(frame)) => frame,
            Ok(None) => return Ok(GateStart::Stopped(crate::ServeEnd::Eof)),
            Err(FrameIoError::Io(error)) if crate::serve::peer_went_away(error.kind()) => {
                return Ok(GateStart::Stopped(crate::ServeEnd::PeerReset))
            }
            Err(error) => return Err(ServeIoError(error.to_string())),
        };
        if calls.on_frame(&frame) {
            if let Some(reply) = declaring.as_mut().and_then(|rx| rx.try_recv().ok()) {
                declaring = None;
                match reply {
                    Reply::Done(_) => {
                        declared = true;
                        let (frame, rx) = calls.begin(&ConfigGetRequest::new())?;
                        write(writer, frame).await?;
                        asked = Some(rx);
                    }
                    Reply::Refused(error) => {
                        tracing::error!(
                            target: "config",
                            code = %error.code,
                            error_message = %error.message,
                            "the daemon refused broca's settings declaration; broca stays unready",
                        );
                        waiting = Waiting::Failed(error.code);
                    }
                }
            }
            let Some(reply) = asked.as_mut().and_then(|rx| rx.try_recv().ok()) else {
                continue;
            };
            asked = None;
            match view_from(reply) {
                Ok(view) => match start_settings(&view) {
                    Ok(settings) => {
                        tracing::info!(target: "config", generation = view.generation,
                            status = view.status.as_str(), "starting from the daemon's settings");
                        crate::transport_config::set_managed(force_https(&view.effective));
                        let gate = Gate {
                            calls,
                            schema,
                            user_file: Some(user_file.to_owned()),
                            startup_at: Mutex::new(None),
                            applied: Mutex::new(Some(Applied {
                                effective: view.effective.clone(),
                                generation: view.generation,
                                attempt: view.attempt,
                                started: view.effective.clone(),
                                waiting_restart: Vec::new(),
                                refused_at: None,
                            })),
                        };
                        return Ok(GateStart::Settings(settings, Arc::new(gate)));
                    }
                    Err(path) => {
                        tracing::warn!(target: "config", generation = view.generation, %path,
                            "the daemon's settings view is refused; broca stays unready");
                        if let Some(attempt) = view.attempt {
                            let nack = ConfigAppliedRequest::new(
                                view.generation,
                                attempt,
                                ConfigApplyResult::Nack,
                                vec![format!("refused at {path}")],
                            );
                            let (frame, _answer) = calls.begin(&nack)?;
                            write(writer, frame).await?;
                        }
                        waiting = Waiting::Refused {
                            path,
                            unstamped: view.generation == 0,
                        };
                    }
                },
                Err(why) => waiting = why,
            }
            continue;
        }
        match (frame.header.ty, frame.header.channel) {
            (FrameType::Ping, 0) => {
                let pong = Frame::build_with_version(
                    frame.header.ver,
                    FrameType::Pong,
                    frame.header.flags,
                    0,
                    0,
                    frame.header.corr,
                    Vec::new(),
                )
                .map_err(|error| ServeIoError(error.to_string()))?;
                write(writer, pong).await?;
            }
            (FrameType::Goodbye, 0) => return Ok(GateStart::Stopped(crate::ServeEnd::Goodbye)),
            (FrameType::Push, 0) => {
                if let Some(error) = crate::module_connection::cold_start_upgrade(&frame) {
                    return Err(ServeIoError(error.into()));
                }
                if op(&frame.body).as_deref() == Some(CONFIG_CHANGED_OP) {
                    if declaring.is_none() && asked.is_none() && waiting != Waiting::Asking {
                        let (frame, rx) = ask_again(&calls, declared, &declare)?;
                        write(writer, frame).await?;
                        *(if declared { &mut asked } else { &mut declaring }) = Some(rx);
                    }
                } else if let Ok(ModuleControlCommand::Draining { reason, .. }) =
                    serde_json::from_slice(&frame.body)
                {
                    tracing::info!(target: "lifecycle", ?reason,
                        "module draining before broca's settings arrived; nothing to stop");
                    return Ok(GateStart::Stopped(crate::ServeEnd::Goodbye));
                }
            }
            (FrameType::Request, 0) => {
                let mut probe = false;
                let answer = if op(&frame.body).as_deref() == Some(CONFIG_REVIEW_OP) {
                    review_answer(schema, &frame)?
                } else {
                    match serde_json::from_slice::<ModuleControlRequest>(&frame.body) {
                        Ok(ModuleControlRequest::HealthCheck {}) => {
                            probe = true;
                            response(
                                &frame,
                                &ModuleControlResponse::HealthCheck {
                                    status: HealthStatus::Degraded,
                                    detail: Some(waiting.detail(user_file)),
                                    metrics: None,
                                    summary: waiting.summary(user_file),
                                },
                            )?
                        }
                        _ => warming(&frame)?,
                    }
                };
                write(writer, answer).await?;
                // A probe that finds broca still refused or failed asks again, so a refusal the
                // daemon lifts without telling broca doesn't keep it waiting.
                if probe
                    && declaring.is_none()
                    && asked.is_none()
                    && matches!(
                        waiting,
                        Waiting::Failed(_) | Waiting::File { .. } | Waiting::NotApproved
                    )
                {
                    let (frame, rx) = ask_again(&calls, declared, &declare)?;
                    write(writer, frame).await?;
                    *(if declared { &mut asked } else { &mut declaring }) = Some(rx);
                }
            }
            _ => {}
        }
    }
}

/// The request that can end the wait: the view, or the declaration when the daemon refused it.
fn ask_again(
    calls: &Calls,
    declared: bool,
    declare: &ConfigDeclareRequest,
) -> Result<(Frame, oneshot::Receiver<Reply>), ServeIoError> {
    if declared {
        calls.begin(&ConfigGetRequest::new())
    } else {
        calls.begin(declare)
    }
}

/// The view a `config.get` answer gives broca to start from: its pending view if it has one,
/// else its active one. A view in a state the contract forbids activating is not one.
fn view_from(reply: Reply) -> Result<ConfigView, Waiting> {
    let body = match reply {
        Reply::Done(body) => body,
        Reply::Refused(error) => return Err(Waiting::refused(error)),
    };
    let reply: ConfigGetReply =
        serde_json::from_slice(&body).map_err(|_| Waiting::Failed("invalid_reply".into()))?;
    let view = reply.pending.or(reply.active).ok_or(Waiting::NotApproved)?;
    match view.status {
        ConfigStatus::Active | ConfigStatus::Pending | ConfigStatus::Unstamped => Ok(view),
        _ => Err(Waiting::NotApproved),
    }
}

/// The settings `view` gives, or the key of the first section broca would fail to build from.
fn start_settings(view: &ConfigView) -> Result<Settings, String> {
    let settings = Settings::from_view(&view.effective, "managed settings");
    match super::review::refused_key(&settings, &view.effective) {
        Some(key) => Err(key),
        None => Ok(settings),
    }
}

impl Gate {
    /// The gate for a connection that registered unready on a daemon with no settings gate:
    /// broca read its file, and only becomes ready through it.
    pub fn ungated(negotiated_ver: u8) -> Arc<Self> {
        Arc::new(Self {
            calls: Calls::new(negotiated_ver),
            schema: super::schema(),
            user_file: None,
            applied: Mutex::new(None),
            startup_at: Mutex::new(None),
        })
    }

    /// Record when this process began, for the first successful READY acknowledgement.
    pub fn record_startup(&self, started: Instant) {
        *self.startup_at.lock().unwrap() = Some(started);
    }

    /// Whether `frame` is the daemon saying broca's settings changed.
    pub fn is_changed(&self, frame: &Frame) -> bool {
        frame.header.channel == 0 && op(&frame.body).as_deref() == Some(CONFIG_CHANGED_OP)
    }

    /// Lets go of the serve loop's outgoing queue when the loop ends, so the queue can close and
    /// its writer finish. A request made after this waits for a queue that never comes and fails.
    pub fn detach(&self) {
        *self.calls.writer.lock().unwrap() = None;
    }

    pub(crate) fn detach_for_upgrade(&self) {
        self.detach();
        self.calls.pending.lock().unwrap().clear();
    }

    /// Takes `frame` when it answers one of the gate's own requests.
    pub fn on_frame(&self, frame: &Frame) -> bool {
        self.calls.on_frame(frame)
    }

    /// A channel-0 request frame for `body`, numbered among the gate's own, and the receiver its
    /// answer arrives on once [`Self::on_frame`] takes it. For a caller that writes and reads the
    /// module connection itself, before the serve loop runs.
    pub(crate) fn begin_request(
        &self,
        body: &impl Serialize,
    ) -> Result<(Frame, oneshot::Receiver<Reply>), ServeIoError> {
        self.calls.begin(body)
    }

    /// Sends `body` on channel 0 through the serve loop and waits for the daemon's answer.
    pub(crate) async fn request(&self, body: &impl Serialize) -> Result<Reply, ServeIoError> {
        self.calls.call(body).await
    }

    /// broca's answer to a `config.review` request, or `None` for any other channel-0 request.
    pub fn review(&self, frame: &Frame) -> Option<Result<Frame, ServeIoError>> {
        (op(&frame.body).as_deref() == Some(CONFIG_REVIEW_OP))
            .then(|| review_answer(self.schema, frame))
    }

    /// Marks broca ready with its real provider roles, then acknowledges the view it started
    /// from. Runs once the serve loop takes frames, so the daemon's answers reach it.
    pub async fn finish_start(
        &self,
        writer: broca_diagnostics::Sender<Frame>,
        provides: Vec<subc_protocol::manifest::ProviderRole>,
    ) -> Result<(), ServeIoError> {
        let ready_started = Instant::now();
        self.attach(writer);
        self.publish_ready(provides).await?;
        let startup_at = self.startup_at.lock().unwrap().take();
        if let Some(started) = startup_at {
            tracing::debug!(target: "lifecycle", phase = "publish_ready",
                elapsed_ms = ready_started.elapsed().as_millis() as u64, "startup phase complete");
            tracing::info!(target: "lifecycle", startup_ms = started.elapsed().as_millis() as u64,
                "startup ready");
        }
        let applied = self
            .applied
            .lock()
            .unwrap()
            .as_ref()
            .map(|applied| (applied.generation, applied.attempt));
        match applied {
            Some((generation, attempt)) => {
                if let Some(attempt) = attempt {
                    self.acknowledge(generation, attempt).await?;
                }
                tracing::info!(target: "config", generation, "ready on the daemon's settings");
            }
            None => tracing::info!(target: "config", "ready on broca.jsonc"),
        }
        Ok(())
    }

    fn attach(&self, writer: broca_diagnostics::Sender<Frame>) {
        *self.calls.writer.lock().unwrap() = Some(writer);
        self.calls.writer_set.notify_waiters();
    }

    async fn publish_ready(
        &self,
        provides: Vec<subc_protocol::manifest::ProviderRole>,
    ) -> Result<(), ServeIoError> {
        let update = ModuleControlRequestFromModule::CatalogUpdate {
            provides,
            capabilities: None,
            ready: Some(true),
        };
        if let Reply::Refused(error) = self.calls.call_tracked(&update, true).await? {
            return Err(ServeIoError(format!(
                "the daemon refused broca's readiness: {} — {}",
                error.code, error.message
            )));
        }
        Ok(())
    }

    pub(crate) fn ready(&self) -> bool {
        self.calls.ready.load(Ordering::Acquire)
    }

    /// Keep what the process is running with, but never carry old wire calls into the new socket.
    pub(crate) fn resumed(&self, negotiated_ver: u8) -> Arc<Self> {
        let calls = Calls::new(negotiated_ver);
        calls.ready.store(self.ready(), Ordering::Release);
        Arc::new(Self {
            calls,
            schema: self.schema,
            user_file: self.user_file.clone(),
            applied: Mutex::new(self.applied.lock().unwrap().clone()),
            startup_at: Mutex::new(*self.startup_at.lock().unwrap()),
        })
    }

    pub(crate) fn check_resume_mode(&self, config_gate: bool) -> Result<(), ServeIoError> {
        let was_managed = self.user_file.is_some();
        if config_gate != was_managed {
            let mode = |managed| {
                if managed {
                    "daemon managed"
                } else {
                    "local file"
                }
            };
            tracing::warn!(target: "lifecycle", from = mode(was_managed), to = mode(config_gate),
                "settings management changed across daemon upgrade; broca must restart");
            return Err(ServeIoError(
                "settings management changed across daemon upgrade".into(),
            ));
        }
        Ok(())
    }

    pub(crate) async fn finish_resume(
        &self,
        writer: broca_diagnostics::Sender<Frame>,
        provides: Vec<subc_protocol::manifest::ProviderRole>,
        config_gate: bool,
    ) -> Result<(), ServeIoError> {
        self.check_resume_mode(config_gate)?;
        self.attach(writer);
        self.publish_ready(provides).await?;
        if let Some(user_file) = &self.user_file {
            let declare =
                ConfigDeclareRequest::new(super::schema_document().clone(), user_file, Vec::new());
            if let Reply::Refused(_) = self.calls.call(&declare).await? {
                return Err(ServeIoError(
                    "settings declaration refused after daemon upgrade".into(),
                ));
            }
            let view =
                view_from(self.calls.call(&ConfigGetRequest::new()).await?).map_err(|_| {
                    ServeIoError("settings view unavailable after daemon upgrade".into())
                })?;
            let already_applied = view.status == ConfigStatus::Pending
                && self
                    .applied
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|applied| {
                        view.generation == applied.generation && view.effective == applied.effective
                    });
            if already_applied && view.generation != 0 {
                // The replacement can re-offer the same generation under a new attempt. Send
                // the outcome without applying the settings a second time.
                if let Some(attempt) = view.attempt {
                    self.acknowledge(view.generation, attempt).await?;
                }
            } else {
                self.apply_view(view).await?;
            }
        }
        Ok(())
    }

    /// Reads the view the daemon now offers after a `config.changed` push, and applies it when
    /// it changes only fields applied in place. Nothing that goes wrong here ends the
    /// connection: broca keeps the settings it runs on, and says so in its log.
    pub async fn on_changed(&self, push: &[u8]) -> Result<(), ServeIoError> {
        if let Err(error) = self.apply_changed(push).await {
            tracing::warn!(target: "config", %error,
                "the changed settings could not be read; broca keeps its settings");
        }
        Ok(())
    }

    async fn apply_changed(&self, push: &[u8]) -> Result<(), ServeIoError> {
        let Ok(changed) = serde_json::from_slice::<ConfigChanged>(push) else {
            return Ok(());
        };
        // Read the view whatever generation the push names. An unstamped install sends every
        // change as generation 0, and when settings protection is turned on, the daemon offers
        // the settings broca already runs on and stops a module that doesn't acknowledge them.
        let view = match view_from(self.calls.call(&ConfigGetRequest::new()).await?) {
            Ok(view) => view,
            Err(why) => {
                tracing::warn!(target: "config", generation = changed.generation, ?why,
                    "the changed settings view could not be read; broca keeps its settings");
                return Ok(());
            }
        };
        self.apply_view(view).await
    }

    async fn apply_view(&self, view: ConfigView) -> Result<(), ServeIoError> {
        if view.generation == 0 {
            self.apply_unstamped(view);
            return Ok(());
        }
        match self.take_in_place(&view) {
            InPlace::Stale => return Ok(()),
            InPlace::WaitsForRestart => {
                // The daemon restarts broca once it approves this view; the new process reads it.
                tracing::info!(target: "config", generation = view.generation,
                    "the changed settings take effect at broca's next start");
                return Ok(());
            }
            InPlace::Taken => {}
        }
        if let Some(attempt) = view.attempt {
            self.acknowledge(view.generation, attempt).await?;
        }
        tracing::info!(target: "config", generation = view.generation, "took the settings the daemon offers");
        Ok(())
    }

    /// Takes a stamped `view` when it is newer than the one broca runs on and changes only fields
    /// applied in place, or when it holds the very settings broca runs on: those are in force
    /// under any generation, and each attempt to deliver them wants its acknowledgement. Each `config.changed` push runs as its own task, so two pushes can both
    /// pass the freshness check; checking and installing under one hold of the lock keeps an older
    /// view from overwriting a newer one's live value or generation.
    fn take_in_place(&self, view: &ConfigView) -> InPlace {
        let taken = {
            let mut applied = self.applied.lock().unwrap();
            let Some(applied) = applied.as_mut().filter(|applied| {
                view.generation > applied.generation || view.effective == applied.effective
            }) else {
                return InPlace::Stale;
            };
            if restart_fields_differ(self.schema, &applied.effective, &view.effective) {
                return InPlace::WaitsForRestart;
            }
            crate::transport_config::set_managed(force_https(&view.effective));
            applied.effective = view.effective.clone();
            applied.generation = applied.generation.max(view.generation);
            applied.attempt = view.attempt;
            applied.refused_at = None;
            InPlace::Taken
        };
        #[cfg(test)]
        tests::after_freshness_check();
        taken
    }

    /// Takes an unstamped view (generation 0, no attempt): applies its in-place fields when its
    /// settings differ from the newest broca took and pass broca's checks, and records which
    /// fields read at start now wait for broca's next start. Nothing is acknowledged.
    fn apply_unstamped(&self, view: ConfigView) {
        let mut applied = self.applied.lock().unwrap();
        let Some(applied) = applied.as_mut() else {
            return;
        };
        // A stamp that was removed takes its count of generations with it: the next one may
        // start below the last.
        applied.generation = 0;
        applied.attempt = None;
        if view.effective == applied.effective {
            // Settings refused in between are gone with this view: broca runs on what it offers.
            applied.refused_at = None;
            return;
        }
        if let Err(path) = start_settings(&view) {
            tracing::warn!(target: "config", %path,
                "the changed settings are refused; broca keeps the settings it runs on");
            applied.refused_at = Some(path);
            return;
        }
        crate::transport_config::set_managed(force_https(&view.effective));
        applied.waiting_restart =
            restart_fields_changed(self.schema, &applied.started, &view.effective);
        applied.effective = view.effective;
        applied.refused_at = None;
        if applied.waiting_restart.is_empty() {
            tracing::info!(target: "config", "applied changed settings in place");
        } else {
            tracing::info!(target: "config", waiting = ?applied.waiting_restart,
                "applied changed settings in place; the rest take effect at broca's next start");
        }
    }

    /// What `health.check` shows of broca's settings: the generation it runs on, the fields
    /// whose change waits for its next start, and where a refused changed view fails. `None`
    /// when broca read its settings file.
    pub fn health(&self) -> Option<Value> {
        self.applied.lock().unwrap().as_ref().map(|applied| {
            serde_json::json!({
                "generation": applied.generation,
                "waiting_restart": applied.waiting_restart,
                "refused_at": applied.refused_at,
            })
        })
    }

    async fn acknowledge(&self, generation: u64, attempt: u64) -> Result<(), ServeIoError> {
        let delivery = (generation, attempt);
        if *self.calls.acknowledged.lock().unwrap() == Some(delivery) {
            return Ok(());
        }
        let ack =
            ConfigAppliedRequest::new(generation, attempt, ConfigApplyResult::Ack, Vec::new());
        match self.calls.call(&ack).await? {
            Reply::Done(_) => {
                let mut acknowledged = self.calls.acknowledged.lock().unwrap();
                *acknowledged = Some(acknowledged.map_or(delivery, |last| last.max(delivery)));
                Ok(())
            }
            Reply::Refused(error) => {
                // A stale or duplicate outcome is refused and changes nothing on either side.
                tracing::warn!(target: "config", generation, code = %error.code,
                    "the daemon refused broca's settings acknowledgement");
                Ok(())
            }
        }
    }
}

/// Whether any field read only at start differs between `old` and `new`.
fn restart_fields_differ(schema: &Schema, old: &Value, new: &Value) -> bool {
    !restart_fields_changed(schema, old, new).is_empty()
}

/// The fields read at start whose value differs between `old` and `new`, as JSON pointers.
fn restart_fields_changed(schema: &Schema, old: &Value, new: &Value) -> Vec<String> {
    super::review::fields(schema)
        .into_iter()
        .filter(|(_, kind)| *kind != subc_config::ApplyKind::Live)
        .filter(|(pointer, _)| old.pointer(pointer) != new.pointer(pointer))
        .map(|(pointer, _)| pointer)
        .collect()
}

fn force_https(effective: &Value) -> bool {
    effective
        .get("chatgpt_force_https")
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

fn review_answer(schema: &Schema, frame: &Frame) -> Result<Frame, ServeIoError> {
    match serde_json::from_slice::<ConfigReviewRequest>(&frame.body) {
        Ok(request) => response(frame, &super::review::review_request(schema, &request)),
        Err(error) => refusal(frame, "invalid_request", &error.to_string()),
    }
}

/// broca's answer to a health probe while it builds itself from its settings, or `None` when
/// `frame` is anything else. It says degraded, as before the settings: the daemon takes an `ok`
/// from a module that hasn't said it is ready for its readiness, and by default only reports a
/// degraded module, while it restarts one that stays silent.
pub(crate) fn answer_while_building(frame: &Frame) -> Option<Result<Frame, ServeIoError>> {
    let probe = frame.header.ty == FrameType::Request
        && frame.header.channel == 0
        && matches!(
            serde_json::from_slice(&frame.body),
            Ok(ModuleControlRequest::HealthCheck {})
        );
    probe.then(|| {
        response(
            frame,
            &ModuleControlResponse::HealthCheck {
                status: HealthStatus::Degraded,
                detail: Some(BUILDING.into()),
                metrics: None,
                summary: Some(BUILDING_SUMMARY.into()),
            },
        )
    })
}

/// The refusal a route bind, or any other request broca can't take yet, gets while it waits.
fn warming(frame: &Frame) -> Result<Frame, ServeIoError> {
    refusal(
        frame,
        subc_protocol::error_codes::MODULE_WARMING,
        WAITING_FOR_SETTINGS,
    )
}

fn op(body: &[u8]) -> Option<String> {
    #[derive(serde::Deserialize)]
    struct Op {
        op: String,
    }
    serde_json::from_slice::<Op>(body).ok().map(|op| op.op)
}

fn response(request: &Frame, body: &impl Serialize) -> Result<Frame, ServeIoError> {
    let body = serde_json::to_vec(body).map_err(|error| ServeIoError(error.to_string()))?;
    reply_frame(request, FrameType::Response, body)
}

fn refusal(request: &Frame, code: &str, message: &str) -> Result<Frame, ServeIoError> {
    let body = serde_json::to_vec(&ErrorBody {
        code: code.into(),
        message: message.into(),
        detail: None,
    })
    .map_err(|error| ServeIoError(error.to_string()))?;
    reply_frame(request, FrameType::Error, body)
}

fn reply_frame(request: &Frame, ty: FrameType, body: Vec<u8>) -> Result<Frame, ServeIoError> {
    Frame::build_with_version(
        request.header.ver,
        ty,
        control_flags(),
        0,
        0,
        request.header.corr,
        body,
    )
    .map_err(|error| ServeIoError(error.to_string()))
}

async fn write<W: AsyncWrite + Unpin>(writer: &mut W, frame: Frame) -> Result<(), ServeIoError> {
    write_frame(writer, &frame)
        .await
        .map_err(|error| ServeIoError(error.to_string()))?;
    writer
        .flush()
        .await
        .map_err(|error| ServeIoError(error.to_string()))
}

#[cfg(test)]
#[path = "gate_tests.rs"]
mod tests;
