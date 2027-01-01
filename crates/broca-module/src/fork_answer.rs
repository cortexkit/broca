//! Serving llm-runner 0.8.42 §9.20 `fork_answer` on heads kept in the session store: private
//! questions asked of a copy of a head's last served request, without touching the head.
//!
//! `session.fork_prepare` fixes a fork's base at the head's newest served model request (its
//! run, step and request digest), followed by the head's answer to it when that answer finished
//! asking for no tool call, rendered as the head's next request carries it (with the digest of
//! those bytes too), and creates the fork's own short-lived session; `session.fork_ask` rebuilds
//! the base from the head's records, checks it against the digests, appends the fork's earlier
//! questions and answers and the new question, and hands one attempt to the executor
//! ([`crate::executor::RunExecutor::fork_call`]); `session.fork_end` ends the fork.
//!
//! The head is only read: through the same read-only view a read without an actor uses
//! (`StoreRuntime::current_view`), never its actor or its lease, so a fork runs while the head
//! runs, writes nothing of the head's and emits nothing on its stream. The base is rebuilt by the
//! code idle cache warming rebuilds a recorded request with (`store_actor::recorded_warm`).
//!
//! Each fork lives in a session of its own in the session store's ephemeral root, named after the
//! head (its session name, `:fork:` and the fork id, under the head's project and harness) and
//! holding only `Fork` records, which [`ForkState`] folds. Its records say who prepared it, each
//! ask's attempts and stored answers, and its end and revocation; retention keeps the session at
//! least [`FORK_RETAIN_MS`] past the fork's last possible use. The fork's session is written only
//! under its own lease, held while an operation uses it, so retention never deletes it under a
//! running ask.
//!
//! An ask that a restart cut off is settled when its fork is next opened: its spend reaches the
//! usage export, and routing gets its admission back. Few callers use such a fork again, so
//! retention's full passes, the first of them at the start, open each fork that has something to
//! settle ([`ForkManager::settle`]), and a fork is kept past its time while its spend is owed.
//!
//! Who may prepare is the plan member `fork_callers` of the head's plan at acceptance (the
//! plan the head's senders follow), matched against the route's attested module id. A fork
//! answers only its preparer; any other caller, and its preparer once revoked, reads it as
//! unknown. A preparer the head's plan no longer lists is revoked on the fork's next operation,
//! durably, so listing it again revives nothing.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, Weak};

use broca_core::LeaseStore as _;
use broca_protocol::{BindIdentity, BindPrincipal};
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::record::{Fork, ForkEvent, Record};
use broca_session_store::session::{Session, SessionError};

use crate::store_actor::recorded_warm::Through;
use broca_core::run::CatalogWithdrawn;
use broca_records::session_storage::StorageClass;
use cortexkit_role_llm_runner::fork_answer::{
    ForkAskReply, ForkAskRequest, ForkEffort, ForkEndReply, ForkEndRequest, ForkFinish,
    ForkPrepareReply,
};
use cortexkit_role_llm_runner::usage::RunUsage;
use cortexkit_role_tool_provider::stop_session::{outcomes as stop_outcomes, StopItem};
use serde_json::{json, Value};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::executor::{
    fork_admission_id, fork_conversation_key, ForkCallJob, ForkCallOutcome, ForkCallRefusal,
    ForkMedia, ForkReleaseJob,
};
use crate::fork_state::{ForkState, FINISH_MODEL_ERROR};
use crate::registry::OpenError;
use crate::store_open::StoreRuntime;

/// How long a fork lives after its prepare or its last counted ask: `fork_idle_s`, 600 s, as
/// Agent Runner's.
pub const FORK_IDLE_MS: u64 = broca_protocol::FORK_IDLE_S * 1000;
/// How long a fork's stored answers are kept after it can last be used: the contract's minimum.
pub const FORK_RETAIN_MS: u64 = 3_600_000;
/// What a fork's session name puts between the head's session name and the fork id.
pub const FORK_SESSION_INFIX: &str = ":fork:";
/// The prefix of every fork id this runner mints, followed by 32 lowercase hex digits.
const FORK_ID_PREFIX: &str = "fork-";

/// Why a fork operation was refused. A refusal never stores an answer.
#[derive(Debug, Clone, PartialEq)]
pub enum ForkError {
    BillingOwner(broca_core::payer_observation::PayerFailure),
    InvalidParams {
        field: String,
        message: String,
    },
    /// The caller may not prepare forks of this head.
    ScopeOwnerMismatch,
    /// No fork of that id answers this caller: none exists, it is another's, it is revoked, or
    /// it has expired.
    UnknownFork,
    ForkEnded,
    ForkBusy,
    AskIdReuse,
    BaseUnavailable(String),
    Unsupported(String),
    AccountHeld {
        routing_code: Option<String>,
        mismatch: Option<String>,
        /// How many seconds until asking again can work, when routing named a time.
        retry_after_s: Option<u64>,
    },
    AccountBlocked {
        routing_code: String,
    },
    CatalogWithdrawn(CatalogWithdrawn),
    /// The head's chat went on in another session, so nothing forks it here any more.
    SessionLeft,
    /// The head moved to another computer or into an archive. Where it went isn't said: the
    /// caller isn't checked before this refusal.
    HeldElsewhere,
    /// The fork could not be served right now; retrying may succeed.
    Transient(String),
    SpendCheckUnavailable(broca_session_loop::spend_limit::SpendUnavailable),
}

impl ForkError {
    /// The error code the refusal is answered with.
    pub fn code(&self) -> &'static str {
        use cortexkit_role_llm_runner::errors;
        match self {
            Self::BillingOwner(refusal) => refusal.code(),
            Self::InvalidParams { .. } => errors::INVALID_PARAMS,
            Self::ScopeOwnerMismatch => errors::SCOPE_OWNER_MISMATCH,
            Self::UnknownFork => errors::UNKNOWN_FORK,
            Self::ForkEnded => errors::FORK_ENDED,
            Self::ForkBusy => errors::FORK_BUSY,
            Self::AskIdReuse => errors::ASK_ID_REUSE,
            Self::BaseUnavailable(_) => errors::FORK_BASE_UNAVAILABLE,
            Self::Unsupported(_) => errors::FORK_UNSUPPORTED,
            Self::AccountHeld { .. } => errors::FORK_ACCOUNT_HELD,
            Self::AccountBlocked { .. } => errors::FORK_ACCOUNT_BLOCKED,
            Self::CatalogWithdrawn(_) => errors::CATALOG_WITHDRAWN,
            Self::SessionLeft => errors::SESSION_LEFT,
            Self::HeldElsewhere => errors::SESSION_HELD_ELSEWHERE,
            Self::Transient(_) => errors::TRANSIENT,
            Self::SpendCheckUnavailable(_) => {
                broca_session_loop::spend_limit::SpendUnavailable::CODE
            }
        }
    }

    /// The refusal's message, for a person reading it.
    pub fn message(&self) -> String {
        match self {
            Self::BillingOwner(refusal) => refusal.message().into(),
            Self::InvalidParams { message, .. } => message.clone(),
            Self::ScopeOwnerMismatch => "this caller may not fork the session".into(),
            Self::UnknownFork => "no such fork".into(),
            Self::ForkEnded => "the fork has ended".into(),
            Self::ForkBusy => "another ask is in flight on the fork".into(),
            Self::AskIdReuse => {
                "the ask id was used for a different question or effort hint".into()
            }
            Self::BaseUnavailable(reason) | Self::Unsupported(reason) => reason.clone(),
            Self::AccountHeld {
                retry_after_s: Some(seconds),
                ..
            } => format!("the head's account is held; retry in {}", wait_text(*seconds)),
            Self::AccountHeld { .. } => "the head's account is held; retry later".into(),
            Self::AccountBlocked { .. } => "routing refused the head's account".into(),
            Self::CatalogWithdrawn(refusal)
                if refusal.cause.as_deref()
                    == Some(cortexkit_role_llm_runner::errors::causes::MODEL_LIST_REPLACED) =>
            {
                "The model list changed. Prepare a new base from a head request served under the current list.".into()
            }
            Self::CatalogWithdrawn(refusal) => refusal.to_string(),
            Self::SessionLeft => "this session's chat went on in another session".into(),
            Self::HeldElsewhere => "this session moved to another computer or is archived".into(),
            Self::Transient(reason) => reason.clone(),
            Self::SpendCheckUnavailable(error) => error.message.clone(),
        }
    }

    /// The refusal's `detail`, when its code has one.
    pub fn detail(&self) -> Option<Value> {
        match self {
            Self::BillingOwner(refusal) => Some(json!({"class": refusal.class()})),
            Self::InvalidParams { field, .. } => Some(json!({ "field": field })),
            Self::AccountHeld {
                routing_code,
                mismatch,
                retry_after_s,
            } => {
                let mut detail = serde_json::Map::new();
                if let Some(code) = routing_code {
                    detail.insert("routing_code".into(), json!(code));
                }
                if let Some(mismatch) = mismatch {
                    detail.insert("mismatch".into(), json!(mismatch));
                }
                // Named as in the refusals of a send that waits for an account.
                if let Some(seconds) = retry_after_s {
                    detail.insert("retry_after_s".into(), json!(seconds));
                    detail.insert("retry_after_secs".into(), json!(*seconds as f64));
                }
                Some(Value::Object(detail))
            }
            Self::AccountBlocked { routing_code } => Some(json!({ "routing_code": routing_code })),
            Self::CatalogWithdrawn(refusal) => Some(match &refusal.cause {
                Some(cause) => json!({ "cause": cause }),
                None => json!({}),
            }),
            Self::SpendCheckUnavailable(error) => error
                .causes
                .as_ref()
                .map(|causes| json!({"causes": causes})),
            _ => None,
        }
    }
}

/// A wait for a person to read, rounded up so that nobody asks too early.
fn wait_text(seconds: u64) -> String {
    let (count, unit) = match seconds {
        0..=90 => (seconds, "second"),
        91..=5_400 => (seconds.div_ceil(60), "minute"),
        5_401..=172_800 => (seconds.div_ceil(3_600), "hour"),
        _ => (seconds.div_ceil(86_400), "day"),
    };
    let plural = if count == 1 { "" } else { "s" };
    format!("{count} {unit}{plural}")
}

fn transient(
    session: &BindIdentity,
    run_id: Option<&str>,
    operation: &str,
    message: &str,
    error: impl std::fmt::Debug,
) -> ForkError {
    tracing::warn!(target: "fork", ?session, ?run_id, ?error, operation, "fork operation failed");
    ForkError::Transient(message.into())
}

fn base_unavailable(
    session: &BindIdentity,
    run_id: &str,
    error: impl std::fmt::Debug,
) -> ForkError {
    tracing::warn!(target: "fork", ?session, %run_id, ?error, "could not reconstruct the fork's base request");
    ForkError::BaseUnavailable(
        "broca could not recover the earlier request needed for this fork. Retrying won't help."
            .into(),
    )
}

const FORK_READ_FAILED: &str = "broca could not read this fork. Try again.";
const FORK_WRITE_FAILED: &str = "broca could not save this fork. Try again.";
const FORK_OPEN_FAILED: &str = "broca could not open this fork. Try again.";
const FORK_CREATE_FAILED: &str = "broca could not create this fork. Try again.";

/// The session a fork of `head` with id `fork_id` lives in.
pub fn fork_session(head: &BindIdentity, fork_id: &str) -> BindIdentity {
    BindIdentity::new(
        head.project_root.clone(),
        head.harness.clone(),
        format!("{}{FORK_SESSION_INFIX}{fork_id}", head.session),
    )
}

/// The head and the fork id that the session `key` is named after, when it is a fork's.
pub(crate) fn fork_of(key: &BindIdentity) -> Option<(BindIdentity, &str)> {
    let (_, fork_id) = key.session.rsplit_once(FORK_SESSION_INFIX)?;
    minted_fork_id(fork_id).then(|| (head_of(key, fork_id), fork_id))
}

/// Whether `fork_id` is one this runner could have minted. Any other id names no fork, and is
/// never used to name a session.
fn minted_fork_id(fork_id: &str) -> bool {
    fork_id.strip_prefix(FORK_ID_PREFIX).is_some_and(|hex| {
        hex.len() == 32
            && hex
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    })
}

fn mint_fork_id(head: &BindIdentity, run_id: &str) -> Result<String, ForkError> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(|error| {
        transient(
            head,
            Some(run_id),
            "no randomness for a fork id",
            FORK_CREATE_FAILED,
            error,
        )
    })?;
    Ok(bytes
        .iter()
        .fold(String::from(FORK_ID_PREFIX), |mut id, byte| {
            id.push_str(&format!("{byte:02x}"));
            id
        }))
}

/// The principal fork admission matches: a module's id, as plan senders and readers are
/// matched. A caller that is no module matches no `fork_callers` entry.
fn caller_of(principal: Option<&BindPrincipal>) -> Option<&str> {
    match principal {
        Some(BindPrincipal::Reserved { module_id }) => Some(module_id),
        _ => None,
    }
}

/// An empty fork record of `event`, its other fields to be set by the caller.
fn record(fork_id: &str, event: ForkEvent, at_ms: u64) -> Fork {
    Fork {
        fork_id: fork_id.to_owned(),
        event,
        at_ms,
        ask_id: None,
        attempt: None,
        question: None,
        answer: None,
        finish: None,
        usage: None,
        principal: None,
        base: None,
        admission_id: None,
        idle_ms: None,
        retain_ms: None,
        detail: None,
        effort: None,
        effort_applied: None,
    }
}

fn usage_value(usage: &RunUsage) -> Value {
    serde_json::to_value(usage).expect("usage encodes")
}

/// What a fork's prepare recorded about its base (`Fork::base`).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct Base {
    run_id: String,
    step_id: u64,
    request_body_sha256: String,
    /// The digest of the base with the head's answer to that request appended, as rendered at
    /// prepare. Present only when the answer finished and asked for no tool call, so the fork's
    /// questions follow it; absent, the base is the request alone and `request_body_sha256`
    /// covers its bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    prepared_sha256: Option<String>,
    /// Whether answers are cleaned for callers, as the base run's replies are. The fork's
    /// own history keeps the model's text for the next request.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    answer_cleaned: bool,
    /// The head's config when the base was sent: what a restart releases the fork's routing
    /// admissions under, when the base can no longer be rebuilt, and what the fork's spend is
    /// billed under.
    config: broca_records::record::RunConfig,
    /// The refusal-fallback route the base was sent on, when it was.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    route: Option<broca_records::record::StepRoute>,
}

/// A fork's session, open under its lease while an operation uses it.
struct OpenFork {
    key: BindIdentity,
    session: Session<LocalBackend>,
    records: Vec<Record>,
    state: ForkState,
    /// Only the ask owns this marker, through the point where it takes the lock to store its end.
    /// Without it, an attempt still in flight in the records can be recovered as interrupted.
    running: Weak<()>,
}

impl OpenFork {
    fn base(&self, run_id: Option<&str>) -> Result<Base, ForkError> {
        serde_json::from_value(self.state.base.clone()).map_err(|error| {
            transient(
                &self.key,
                run_id,
                "decode the fork's base",
                "broca could not read the earlier request for this fork. Retrying won't help.",
                error,
            )
        })
    }

    /// Appends `facts` durably and folds them into the fork's state.
    async fn append(&mut self, facts: Vec<Fork>) -> Result<(), ForkError> {
        let records: Vec<Record> = facts.into_iter().map(Record::Fork).collect();
        broca_session_loop::writer::Writer::append(&mut self.session, &records, true)
            .await
            .map_err(|error| {
                transient(
                    &self.key,
                    None,
                    "write the fork's session",
                    FORK_WRITE_FAILED,
                    error,
                )
            })?;
        self.records.extend(records);
        self.state = ForkState::fold(&self.records)
            .map_err(|error| {
                transient(
                    &self.key,
                    None,
                    "fold the fork's records",
                    FORK_READ_FAILED,
                    error,
                )
            })?
            .ok_or_else(|| {
                transient(
                    &self.key,
                    None,
                    "fold the fork's records",
                    FORK_READ_FAILED,
                    "the fork's session holds no fork",
                )
            })?;
        Ok(())
    }
}

struct LoadedFork {
    fork: OpenFork,
    lease: Box<dyn broca_core::LeaseHandle>,
}

type OpenForks = Mutex<HashMap<String, Weak<ForkSlot>>>;

enum SlotQuestion {
    Idle,
    Preparing,
    Active(Weak<ActiveQuestion>),
}

/// Decides which side owns the outcome, independently of the lock that stores it.
#[derive(Default)]
struct ActiveQuestion {
    decision: AtomicU8,
    cancel: CancellationToken,
}

impl ActiveQuestion {
    const OPEN: u8 = 0;
    const CANCEL_WON: u8 = 1;
    const ANSWER_WON: u8 = 2;

    fn decide(&self, winner: u8) -> bool {
        // The atomic arbitrates the outcome; it does not publish any associated data.
        self.decision
            .compare_exchange(Self::OPEN, winner, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    }

    fn cut(&self) -> bool {
        if !self.decide(Self::CANCEL_WON) {
            return false;
        }
        self.cancel.cancel();
        true
    }
}

/// Publishes preparation and admission without waiting on the fork's file lock.
struct Question<'a> {
    slot: &'a watch::Sender<SlotQuestion>,
    active: Option<Arc<ActiveQuestion>>,
    // Neither stop nor the usage writer can extend the ask's ownership of its records.
    live: Arc<()>,
}

impl<'a> Question<'a> {
    fn preparing(slot: &'a watch::Sender<SlotQuestion>) -> Self {
        slot.send_replace(SlotQuestion::Preparing);
        Self {
            slot,
            active: None,
            live: Arc::new(()),
        }
    }

    fn admit(&mut self) -> &ActiveQuestion {
        let active = self.active.insert(Arc::new(ActiveQuestion::default()));
        self.slot
            .send_replace(SlotQuestion::Active(Arc::downgrade(active)));
        active
    }
}

impl Drop for Question<'_> {
    fn drop(&mut self) {
        // A stop that already looked up this question cannot claim it once the ask is gone.
        if let Some(active) = &self.active {
            active.decide(ActiveQuestion::ANSWER_WON);
        }
        self.slot.send_replace(SlotQuestion::Idle);
    }
}

/// The map only indexes slots. Operations own them while they need the fork, and a usage
/// writer owns one only while handling a report. The last owner releases the file lease
/// before another operation can install a slot for the same address.
struct ForkSlot {
    addr: String,
    key: BindIdentity,
    open: Arc<OpenForks>,
    loaded: tokio::sync::Mutex<Option<LoadedFork>>,
    question: watch::Sender<SlotQuestion>,
}

struct Entry(Option<Arc<ForkSlot>>);

impl Entry {
    fn slot(&self) -> &Arc<ForkSlot> {
        self.0.as_ref().expect("a live fork entry owns its slot")
    }

    async fn lock(&self) -> tokio::sync::MappedMutexGuard<'_, OpenFork> {
        tokio::sync::MutexGuard::map(self.slot().loaded.lock().await, |loaded| {
            &mut loaded.as_mut().expect("the entry loaded the fork").fork
        })
    }
}

impl Drop for Entry {
    fn drop(&mut self) {
        let slot = self.0.take().expect("a live fork entry owns its slot");
        let open = Arc::clone(&slot.open);
        let closed = {
            let mut open = open.lock().unwrap_or_else(|poison| poison.into_inner());
            let weak = Arc::downgrade(&slot);
            let Some(slot) = Arc::into_inner(slot) else {
                return;
            };
            if open
                .get(&slot.addr)
                .is_some_and(|entry| entry.ptr_eq(&weak))
            {
                open.remove(&slot.addr);
            }
            slot.loaded.into_inner().map(|LoadedFork { fork, lease }| {
                drop(lease);
                fork
            })
        };
        // The session and records can be large; free them outside the map lock.
        drop(closed);
    }
}

/// The head of a fork as an operation reads it: where it is kept, and its view.
struct Head {
    key: BindIdentity,
    class: StorageClass,
    view: crate::store_read::StoredLocalView,
}

struct Rebuilt {
    request: broca_core::RecordedRequest,
    media: Option<ForkMedia>,
}

impl Rebuilt {
    fn digest(&self) -> Result<String, String> {
        Ok(broca_core::render::request_digest_hex(&self.render()?))
    }

    fn render(&self) -> Result<Vec<u8>, String> {
        let request = &self.request;
        let Some(media) = &self.media else {
            return render(&request.config, &request.opts);
        };
        let source: broca_provider::wire::FrozenRenderConfig =
            serde_json::from_value(request.config.frozen_render_config.clone())
                .map_err(|error| format!("the head's media render config: {error}"))?;
        let frozen = match &request.route {
            Some(route) => source
                .routed(&route.model)
                .ok_or("the head's recorded fallback has no frozen render config")?,
            None => &source,
        };
        media.render(frozen, &request.opts)
    }
}

/// Serves the fork operations of every head kept in the session store.
pub struct ForkManager {
    runtime: Arc<StoreRuntime>,
    clock: broca_core::Clock,
    leases: broca_core::SessionLeaseStore,
    /// The forks some operation holds open, by their session's address.
    open: Arc<OpenForks>,
    /// Where each fork attempt's model call is published as a step event, when anywhere.
    step_events: Option<Arc<crate::step_events::StepEvents>>,
}

impl ForkManager {
    /// Serves forks of the sessions `runtime` keeps, dated by `clock`: the clock retention
    /// decides by, so a test that moves it moves fork expiry too.
    pub fn new(runtime: Arc<StoreRuntime>, clock: broca_core::Clock) -> Self {
        let leases = broca_core::session_leases(runtime.state_root());
        Self {
            runtime,
            clock,
            leases,
            open: Arc::default(),
            step_events: None,
        }
    }

    /// Publishes each fork attempt's model call on `events`, as runs' steps are published.
    pub fn with_step_events(mut self, events: Option<Arc<crate::step_events::StepEvents>>) -> Self {
        self.step_events = events;
        self
    }

    fn now_ms(&self) -> u64 {
        // A failed refresh keeps the last time read; it never moves the clock.
        let _ = self.clock.refresh();
        self.clock.now_ms()
    }

    /// The head `key` as it stands now, read-only.
    async fn head(&self, key: &BindIdentity) -> Result<Option<Head>, ForkError> {
        let read_failed = "broca could not read the session you want to fork. Try again.";
        // Also refuses a session whose copy here was deleted after it moved away.
        self.runtime
            .check_move(key, false)
            .map_err(|error| match error {
                OpenError::SessionLeft => ForkError::SessionLeft,
                OpenError::SessionMoved { .. } | OpenError::SessionArchived { .. } => {
                    ForkError::HeldElsewhere
                }
                error => transient(
                    key,
                    None,
                    "check whether the head is still here",
                    read_failed,
                    error,
                ),
            })?;
        let class = self.runtime.class_of(key).map_err(|error| {
            transient(
                key,
                None,
                "read the head's storage class",
                read_failed,
                error,
            )
        })?;
        let Some(class) = class else {
            return Err(ForkError::Unsupported(
                "This session does not support forks. Retrying won't help.".into(),
            ));
        };
        let view = self
            .runtime
            .current_view_for(key, "fork")
            .await
            .map_err(|error| transient(key, None, "read the head", read_failed, error))?;
        Ok(view.map(|view| Head {
            key: key.clone(),
            class,
            view,
        }))
    }

    fn parts<'a>(&'a self, head: &Head) -> &'a dyn broca_session_loop::parts::Parts {
        self.runtime
            .parts_for(head.class, head.view.head().cipher())
    }

    /// Whether the head's plan at acceptance lists `caller` in `fork_callers`.
    fn admits(&self, head: &Head, caller: &str) -> Result<bool, ForkError> {
        let message = "broca could not read the plan for the session you want to fork. Try again.";
        let run_id = head
            .view
            .operations
            .run
            .as_ref()
            .map(|run| run.run_id.as_str());
        let manifest =
            broca_session_loop::plan::sender_manifest(&head.view.operations, self.parts(head))
                .map_err(|error| {
                    transient(
                        &head.key,
                        run_id,
                        "read the head's accepted plan",
                        message,
                        error,
                    )
                })?;
        let Some(manifest) = manifest else {
            return Ok(false);
        };
        let plan: Value = serde_json::from_str(manifest.plan.as_json_text()).map_err(|error| {
            transient(&head.key, run_id, "decode the head's plan", message, error)
        })?;
        let Some(plan) = plan.as_object() else {
            return Ok(false);
        };
        // A plan admitted before its fork_callers were checked reads as admitting nobody.
        Ok(
            cortexkit_role_llm_runner::fork_answer::admit_prepare(plan, None, caller)
                .unwrap_or(false),
        )
    }

    /// The head request `run_id` sent at step `step`, rebuilt from the head's records, with the
    /// digest its bytes render to under the head's frozen render config. Refuses a request it
    /// can't rebuild or whose bytes differ from what the head's attempt recorded.
    async fn rebuild(&self, head: &Head, run_id: &str, step: u64) -> Result<Rebuilt, ForkError> {
        let rebuilt = self
            .rebuild_through(head, run_id, step, Through::Request, None)
            .await?;
        let digest = rebuilt
            .digest()
            .map_err(|error| base_unavailable(&head.key, run_id, error))?;
        let request = &rebuilt.request;
        if digest != request.request_body_sha256 {
            return Err(base_unavailable(
                &head.key,
                run_id,
                format_args!(
                    "the head's request rebuilds to {digest}, not the {} it sent",
                    request.request_body_sha256
                ),
            ));
        }
        Ok(rebuilt)
    }

    /// The fork's base as `base` fixed it: the head's request, checked against the digest it
    /// was sent with, and then, when prepare appended the head's answer, the request with that
    /// answer, checked against the digest prepare fixed for it. The returned request carries
    /// the digest of the bytes it renders to, so the executor's own check holds for either.
    async fn rebuild_base(&self, head: &Head, base: &Base) -> Result<Rebuilt, ForkError> {
        let request = self.rebuild(head, &base.run_id, base.step_id).await?;
        if request.request.request_body_sha256 != base.request_body_sha256 {
            return Err(base_unavailable(
                &head.key,
                &base.run_id,
                "the head's recorded request is not the fork's base",
            ));
        }
        let Some(prepared) = &base.prepared_sha256 else {
            return Ok(request);
        };
        let answered = self
            .answered(head, &base.run_id, base.step_id, request.media)
            .await?;
        if &answered.request.request_body_sha256 != prepared {
            return Err(base_unavailable(
                &head.key,
                &base.run_id,
                format_args!(
                    "the head's request and answer rebuild to {}, not the fork's base {prepared}",
                    answered.request.request_body_sha256
                ),
            ));
        }
        Ok(answered)
    }

    /// The head's request `run_id` sent at step `step` with the step's answer appended as the
    /// head's next request renders it, carrying the digest of those bytes.
    async fn answered(
        &self,
        head: &Head,
        run_id: &str,
        step: u64,
        media: Option<ForkMedia>,
    ) -> Result<Rebuilt, ForkError> {
        let mut answered = self
            .rebuild_through(head, run_id, step, Through::Answer, media)
            .await?;
        answered.request.request_body_sha256 = answered
            .digest()
            .map_err(|error| base_unavailable(&head.key, run_id, error))?;
        Ok(answered)
    }

    async fn rebuild_through(
        &self,
        head: &Head,
        run_id: &str,
        step: u64,
        through: Through,
        media: Option<ForkMedia>,
    ) -> Result<Rebuilt, ForkError> {
        let reader = || self.runtime.class_backend(head.class);
        let parts = self.parts(head);
        let replay = crate::store_actor::recorded_warm::recorded_request(
            &**head.view,
            Some(reader()),
            parts,
            &head.key,
            run_id,
            Some(step),
            through,
        )
        .await
        .map_err(|error| base_unavailable(&head.key, run_id, error))?;
        let media = if let Some(media) = media {
            Some(media)
        } else if let Some(media) = replay.media {
            // An ask can follow more head steps. Fold only to the base's attempt so newer
            // steps cannot age its images or change the media limits it rendered with.
            let index = Box::pin(crate::store_media::SessionIndex::as_of(
                &**head.view,
                reader,
                media.before_attempt,
                parts,
            ))
            .await
            .map_err(|error| {
                tracing::warn!(target: "fork", session = ?head.key, %run_id, ?error, "read the head's media history");
                ForkError::BaseUnavailable("broca could not read the earlier attachments needed for this fork. Retrying won't help.".into())
            })?;
            Some(ForkMedia {
                delivery: index.for_run(),
                render_tags: media.render_tags,
            })
        } else {
            None
        };
        Ok(Rebuilt {
            request: replay.request,
            media,
        })
    }

    /// The fork `fork_id` of `head`, open under its lease; `None` when there is none. A fork
    /// opened from storage with an attempt in flight, or an admission not released, was cut by
    /// a restart: it is settled here before anything else reads it.
    async fn entry(&self, head: &BindIdentity, fork_id: &str) -> Result<Option<Entry>, ForkError> {
        if !minted_fork_id(fork_id) {
            return Ok(None);
        }
        let key = fork_session(head, fork_id);
        let addr = broca_core::session_addr(&key);
        let entry = {
            let mut open = self
                .open
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let slot = open.entry(addr.clone()).or_default();
            Entry(Some(slot.upgrade().unwrap_or_else(|| {
                let new = Arc::new(ForkSlot {
                    addr: addr.clone(),
                    key: key.clone(),
                    open: Arc::clone(&self.open),
                    loaded: tokio::sync::Mutex::new(None),
                    question: watch::channel(SlotQuestion::Idle).0,
                });
                *slot = Arc::downgrade(&new);
                new
            })))
        };
        {
            let mut loaded = entry.slot().loaded.lock().await;
            if loaded.is_none() {
                let Some(fork) = self.load(key, addr).await? else {
                    return Ok(None);
                };
                *loaded = Some(fork);
            }
        }
        Ok(Some(entry))
    }

    /// Settles what an interrupted ask left in the fork whose session is `key`, as the fork's
    /// next use would. A fork that an operation holds open is left to that operation. Whatever
    /// couldn't be settled is logged and stays owed.
    pub(crate) async fn settle(&self, key: &BindIdentity) {
        if let Some((head, fork_id)) = fork_of(key) {
            let _ = self.entry(&head, fork_id).await;
        }
    }

    async fn load(&self, key: BindIdentity, addr: String) -> Result<Option<LoadedFork>, ForkError> {
        if self.runtime.class_of(&key).ok().flatten() != Some(StorageClass::Ephemeral) {
            return Ok(None);
        }
        let lease = self
            .leases
            .acquire(&broca_core::lease_key_for(&key))
            .map_err(|error| {
                transient(
                    &key,
                    None,
                    "acquire the fork's lease",
                    FORK_OPEN_FAILED,
                    error,
                )
            })?;
        let session = match Session::load(
            self.runtime.class_backend(StorageClass::Ephemeral),
            SessionAddr(addr.clone()),
            &crate::store_open::triple(&key),
            self.runtime.deployment(),
        )
        .await
        {
            Ok(session) => session,
            Err(SessionError::Missing) => return Ok(None),
            Err(error) => {
                return Err(transient(
                    &key,
                    None,
                    "open the fork's session",
                    FORK_OPEN_FAILED,
                    error,
                ))
            }
        };
        let records: Vec<Record> = session
            .records_from(0)
            .await
            .map_err(|error| {
                transient(
                    &key,
                    None,
                    "read the fork's session",
                    FORK_READ_FAILED,
                    error,
                )
            })?
            .into_iter()
            .map(|(_, record)| record)
            .collect();
        let Some(state) = ForkState::fold(&records).map_err(|error| {
            transient(
                &key,
                None,
                "fold the fork's records",
                FORK_READ_FAILED,
                error,
            )
        })?
        else {
            return Ok(None);
        };
        let mut fork = OpenFork {
            key,
            session,
            records,
            state,
            running: Weak::new(),
        };
        self.recover(&mut fork).await?;
        Ok(Some(LoadedFork { fork, lease }))
    }

    /// Stores an interrupted attempt as `model_error` with the usage it recorded, and releases
    /// every routing admission no record says was released.
    async fn recover(&self, fork: &mut OpenFork) -> Result<(), ForkError> {
        let now = self.now_ms();
        if let Some(cut) = fork.state.in_flight.clone() {
            let mut finished = record(&fork.state.fork_id, ForkEvent::AskFinished, now);
            finished.ask_id = Some(cut.ask_id);
            finished.attempt = Some(cut.attempt);
            finished.answer = Some(String::new());
            finished.finish = Some(FINISH_MODEL_ERROR.into());
            finished.usage = Some(
                cut.usage
                    .clone()
                    .unwrap_or_else(|| usage_value(&RunUsage::default())),
            );
            finished.detail = Some(json!({"cause": "restart"}));
            fork.append(vec![finished]).await?;
        }
        // Spend a crash kept out of the usage export: the insert keeps a fact it already holds
        // unchanged, so billing an attempt again writes nothing new. No step event is published
        // again; those are hints, and the export is the authority.
        let unbilled: Vec<(String, u64)> = fork.state.unbilled.iter().cloned().collect();
        for (ask_id, attempt) in unbilled {
            if let Err(error) = self.bill(fork, &ask_id, attempt, None).await {
                tracing::warn!(target: "fork", fork = %fork.state.fork_id, ?error, "could not record a fork attempt's spend; it stays owed");
            }
        }
        let unreleased: Vec<String> = fork.state.unreleased.iter().cloned().collect();
        if unreleased.is_empty() {
            return Ok(());
        }
        let base = fork.base(None)?;
        let head = head_of(&fork.key, &fork.state.fork_id);
        for admission_id in unreleased {
            let job = ForkReleaseJob {
                head: head.clone(),
                config: base.config.clone(),
                run_id: admission_id.clone(),
                admission_id: admission_id.clone(),
            };
            match self.runtime.executor().fork_release(job).await {
                Ok(()) => {
                    let mut released = record(&fork.state.fork_id, ForkEvent::Released, now);
                    released.admission_id = Some(admission_id);
                    fork.append(vec![released]).await?;
                }
                Err(error) => tracing::warn!(
                    target: "fork",
                    fork = %fork.state.fork_id,
                    error = %error,
                    "a fork attempt's routing admission was not released",
                ),
            }
        }
        Ok(())
    }

    /// A dropped ask can leave the slot open while another operation holds it.
    async fn recover_cut(&self, fork: &mut OpenFork) -> Result<(), ForkError> {
        if fork.state.in_flight.is_some() && fork.running.strong_count() == 0 {
            self.recover(fork).await?;
        }
        Ok(())
    }
}

/// The head a fork's session `key` names: its own session name without the fork's suffix.
fn head_of(key: &BindIdentity, fork_id: &str) -> BindIdentity {
    let suffix = format!("{FORK_SESSION_INFIX}{fork_id}");
    BindIdentity::new(
        key.project_root.clone(),
        key.harness.clone(),
        key.session
            .strip_suffix(&suffix)
            .unwrap_or(&key.session)
            .to_owned(),
    )
}

/// `opts` rendered by the wire family `config` froze.
pub(crate) fn render(
    config: &broca_records::record::RunConfig,
    opts: &broca_protocol::request::CallOptions,
) -> Result<Vec<u8>, String> {
    let route = broca_core::provider_errors::recorded_render_route(
        &config.frozen_render_config,
        opts.target_model.as_ref(),
    );
    if broca_core::provider_errors::legacy_anthropic_echo_on_route(route) {
        return Err("the head's last request cannot be reproduced: it used the retired last-assistant thinking echo".into());
    }
    // A provider with no render state of its own renders the shared canonical bytes, and froze
    // only a marker saying so (`broca_core::Provider::render_config_blob`).
    if config.frozen_render_config == json!({ "render_config": "stateless" }) {
        return Ok(broca_core::render::canonical_request_bytes(opts));
    }
    let frozen: broca_provider::wire::FrozenRenderConfig =
        serde_json::from_value(config.frozen_render_config.clone())
            .map_err(|error| format!("the head's render config: {error}"))?;
    let frozen = frozen
        .refusal_fallback
        .as_deref()
        .filter(|fallback| opts.target_model.as_ref() == Some(&fallback.model))
        .map_or(&frozen, |fallback| &fallback.frozen);
    let family = broca_provider::registry::wire_family(frozen.family_id);
    Ok(family.render_with_provenance(&frozen.for_step(opts), opts, None))
}

/// The request a fork's ask sends: the base's options with the fork's earlier questions and
/// answers and then `question` appended, and nothing else changed.
pub fn fork_request(
    base: &broca_protocol::request::CallOptions,
    branch: &[crate::fork_state::Turn],
    question: &str,
) -> broca_protocol::request::CallOptions {
    use broca_protocol::content::{ContentBlock, Message, Role};
    let text = |role, text: &str| {
        Message::new(
            role,
            vec![ContentBlock::Text {
                text: text.to_owned().into(),
            }],
        )
    };
    let mut opts = base.clone();
    for turn in branch {
        opts.prompt.push(text(Role::User, &turn.question));
        opts.prompt.push(text(Role::Assistant, &turn.answer));
    }
    opts.prompt.push(text(Role::User, question));
    opts
}

/// Whether the provider served `attempt`: its response streamed to a complete step.
fn served(attempt: &broca_session_store::record::Attempt) -> bool {
    use broca_protocol::provider::AttemptOutcome;
    [
        AttemptOutcome::Complete,
        AttemptOutcome::ToolArgsTrailingGarbage,
    ]
    .iter()
    .any(|outcome| attempt.outcome == outcome.as_str())
}

/// The head's routing conversation key, as its frozen routing decision recorded it.
fn head_conversation_key(config: &broca_records::record::RunConfig) -> Option<&str> {
    config
        .auth_selection
        .as_ref()?
        .account_decision
        .as_ref()?
        .conversation_key
        .as_deref()
}

impl ForkManager {
    /// `session.fork_prepare` on `head`, for the route's attested `principal`.
    pub async fn prepare(
        &self,
        head: &BindIdentity,
        principal: Option<&BindPrincipal>,
    ) -> Result<ForkPrepareReply, ForkError> {
        let read = self.head(head).await?;
        let caller = caller_of(principal);
        let Some(read) = read else {
            // A session that was never written lists no caller.
            return Err(ForkError::ScopeOwnerMismatch);
        };
        let Some(caller) = caller.filter(|caller| self.admits(&read, caller).unwrap_or(false))
        else {
            return Err(ForkError::ScopeOwnerMismatch);
        };
        // The head's newest served request, found by reading its ledger back from the end only
        // as far as that attempt. Newer attempts the provider didn't serve are passed over; the
        // records after the served one say how its step ended.
        let tail = read
            .view
            .ledger_tail_until(
                |record| matches!(record, Record::Attempt(attempt) if served(attempt)),
            )
            .await
            .map_err(|error| {
                transient(
                    head,
                    None,
                    "read the head's last request",
                    "broca could not read the session history needed to create a fork. Try again.",
                    error,
                )
            })?;
        let Some((run_id, step_id)) = tail.iter().find_map(|(_, record)| match record {
            Record::Attempt(attempt) if served(attempt) => {
                Some((attempt.run_id.clone(), attempt.step_id))
            }
            _ => None,
        }) else {
            return Err(ForkError::BaseUnavailable(
                "This session has not sent a request to the model yet. Try again after it does."
                    .into(),
            ));
        };
        let Rebuilt { request, media } = self.rebuild(&read, &run_id, step_id).await?;
        // The answer to that request follows it when it finished asking for no tool call:
        // providers refuse a tool call without its result, and an answer cut off, failed or
        // still streaming isn't one the head's next request carries as it is.
        let answer_finished = tail.iter().any(|(_, record)| {
            matches!(record, Record::StepEnd(end)
                if end.run_id == run_id
                    && end.step_id == step_id
                    && end.call_count == 0
                    && end.finish_reason == Some(broca_protocol::content::FinishReason::Stop))
        });
        let prepared_sha256 = if answer_finished {
            Some(
                self.answered(&read, &run_id, step_id, media)
                    .await?
                    .request
                    .request_body_sha256,
            )
        } else {
            None
        };
        let base = Base {
            run_id,
            step_id,
            request_body_sha256: request.request_body_sha256,
            prepared_sha256,
            answer_cleaned: broca_core::compaction_v2::metadata::clean_replies(
                request.config.render_tags,
                &request.config.frozen_render_config,
            ),
            config: request.config,
            route: request.route,
        };
        let fork_id = mint_fork_id(head, &base.run_id)?;
        let key = fork_session(head, &fork_id);
        let lease = self
            .leases
            .acquire(&broca_core::lease_key_for(&key))
            .map_err(|error| {
                transient(
                    &key,
                    Some(&base.run_id),
                    "acquire the fork's lease",
                    FORK_CREATE_FAILED,
                    error,
                )
            })?;
        let session = self.create_session(&read, &key, &base.run_id).await?;
        let mut prepared = record(&fork_id, ForkEvent::Prepared, self.now_ms());
        prepared.principal = Some(caller.to_owned());
        prepared.base = Some(serde_json::to_value(&base).expect("a fork's base encodes"));
        prepared.idle_ms = Some(FORK_IDLE_MS);
        prepared.retain_ms = Some(FORK_RETAIN_MS);
        let records = vec![Record::Fork(prepared)];
        let mut session = session;
        broca_session_loop::writer::Writer::append(&mut session, &records, true)
            .await
            .map_err(|error| {
                transient(
                    &key,
                    Some(&base.run_id),
                    "write the fork's prepare",
                    FORK_CREATE_FAILED,
                    error,
                )
            })?;
        drop(session);
        drop(lease);
        Ok(ForkPrepareReply::new(fork_id))
    }

    /// Creates the fork's own session `key`, which its `head`'s run `run_id` is the base of.
    async fn create_session(
        &self,
        head: &Head,
        key: &BindIdentity,
        run_id: &str,
    ) -> Result<Session<LocalBackend>, ForkError> {
        let addr = SessionAddr(broca_core::session_addr(key));
        // The fork belongs to the head's chat, so the chat's earlier parts stay for as long as
        // the fork does.
        let named = self
            .runtime
            .name_parts(head.view.earlier(), &addr)
            .await
            .map_err(|error| {
                transient(
                    key,
                    Some(run_id),
                    "name the parts the fork depends on",
                    FORK_CREATE_FAILED,
                    error,
                )
            })?;
        let session = Session::create(
            self.runtime.class_backend(StorageClass::Ephemeral),
            addr,
            crate::store_open::triple(key),
            self.runtime.deployment(),
            false,
        )
        .await
        .map_err(|error| {
            transient(
                key,
                Some(run_id),
                "create the fork's session",
                FORK_CREATE_FAILED,
                error,
            )
        })?;
        drop(named);
        Ok(session)
    }

    /// Refuses `caller` as `unknown_fork` unless it prepared the fork and the head's plan still
    /// lists it. A preparer the plan no longer lists is revoked here, durably.
    async fn check_caller(
        &self,
        fork: &mut OpenFork,
        head: &BindIdentity,
        caller: Option<&str>,
    ) -> Result<(), ForkError> {
        if caller != Some(fork.state.principal.as_str()) || fork.state.revoked_at_ms.is_some() {
            return Err(ForkError::UnknownFork);
        }
        // A head that is gone leaves its forks' stored answers readable.
        let Some(read) = self.head(head).await.or_else(|error| match error {
            ForkError::Unsupported(_) => Ok(None),
            error => Err(error),
        })?
        else {
            return Ok(());
        };
        if self.admits(&read, &fork.state.principal)? {
            return Ok(());
        }
        let revoked = record(&fork.state.fork_id, ForkEvent::Revoked, self.now_ms());
        fork.append(vec![revoked]).await?;
        Err(ForkError::UnknownFork)
    }

    /// `session.fork_ask` on a fork of `head`.
    pub async fn ask(
        &self,
        head: &BindIdentity,
        principal: Option<&BindPrincipal>,
        request: ForkAskRequest,
    ) -> Result<ForkAskReply, ForkError> {
        if let Err(field) = request.check() {
            return Err(ForkError::InvalidParams {
                field: field.into(),
                message: format!("{field} is out of bounds"),
            });
        }
        let Some(entry) = self.entry(head, &request.fork_id).await? else {
            return Err(ForkError::UnknownFork);
        };
        self.ask_on(&entry, head, principal, request).await
    }

    async fn ask_on(
        &self,
        entry: &Entry,
        head: &BindIdentity,
        principal: Option<&BindPrincipal>,
        request: ForkAskRequest,
    ) -> Result<ForkAskReply, ForkError> {
        let caller = caller_of(principal);
        let hint = request.effort.map(effort_name);
        let mut fork = entry.lock().await;
        self.check_caller(&mut fork, head, caller).await?;
        self.recover_cut(&mut fork).await?;
        if let Some(ask) = fork.state.asks.get(&request.ask_id) {
            if let Some(answer) = &ask.answer {
                if ask.question != request.question || ask.effort != hint {
                    return Err(ForkError::AskIdReuse);
                }
                return stored_reply(&fork.key, answer, fork.base(None)?.answer_cleaned);
            }
        }
        if fork.state.in_flight.is_some() {
            return Err(ForkError::ForkBusy);
        }
        if fork.state.expired(self.now_ms()) {
            return Err(ForkError::UnknownFork);
        }
        if fork.state.ended_at_ms.is_some() {
            return Err(ForkError::ForkEnded);
        }
        let mut question = Question::preparing(&entry.slot().question);
        let base = fork.base(None)?;
        let read = self.head(head).await?.ok_or_else(|| {
            ForkError::BaseUnavailable(
                "The session this fork came from is no longer available. Retrying won't help."
                    .into(),
            )
        })?;
        crate::billing_owner::check_fork_payer(&read.view.operations.owner)?;
        let Rebuilt {
            request: rebuilt,
            media,
        } = self.rebuild_base(&read, &base).await?;
        let head_scope = broca_session_loop::owner::ownership(&read.view.operations.owner)
            .map_err(|error| {
                transient(
                    head,
                    None,
                    "read the head's frozen scope",
                    "broca could not read the scope of the session you want to fork. Try again.",
                    error,
                )
            })?
            .scope;
        drop(read);
        let applied = hint
            .as_deref()
            .and_then(|hint| lowered_effort(&rebuilt.config.frozen_render_config, hint));
        let fork_id = fork.state.fork_id.clone();
        let attempt = fork
            .state
            .asks
            .get(&request.ask_id)
            .map_or(0, |ask| ask.attempts)
            + 1;
        let admission_id = fork_admission_id(&fork_id, &request.ask_id, attempt);
        let mut started = record(&fork_id, ForkEvent::AskStarted, self.now_ms());
        started.ask_id = Some(request.ask_id.clone());
        started.attempt = Some(attempt);
        started.question = Some(request.question.clone());
        started.effort.clone_from(&hint);
        started.admission_id = Some(admission_id.clone());
        fork.append(vec![started]).await?;
        fork.running = Arc::downgrade(&question.live);
        let mut call = fork_request(&rebuilt.opts, &fork.state.branch, &request.question);
        if applied.is_some() {
            Arc::make_mut(&mut call.render_episodes)
                .answer_effort
                .clone_from(&applied);
        }
        let conversation_key =
            head_conversation_key(&rebuilt.config).map(|key| fork_conversation_key(&fork_id, key));
        let live = Arc::downgrade(&question.live);
        let active = question.admit();
        drop(fork);

        // Usage the executor reports before the call ends is recorded as it comes, so a restart
        // stores the attempt with what it spent.
        let (usage_tx, mut usage_rx) = tokio::sync::mpsc::unbounded_channel::<RunUsage>();
        // The latest of those reports, for an ask that is cut: its call returns none.
        let reported: Arc<std::sync::Mutex<Option<RunUsage>>> = Arc::default();
        // The provider's latest account of the call, which the usage export is written from.
        let spent: Arc<std::sync::Mutex<Option<crate::executor::ForkStepSpend>>> = Arc::default();
        let spend_detail = |spent: &std::sync::Mutex<Option<crate::executor::ForkStepSpend>>| {
            spent
                .lock()
                .ok()
                .and_then(|spent| spent.clone())
                .map(|spend| json!({ SPEND: spend }))
        };
        let usage_writer = {
            let slot = Arc::downgrade(entry.slot());
            let spent = Arc::clone(&spent);
            let fork_id = fork_id.clone();
            let ask_id = request.ask_id.clone();
            let clock = self.clock.clone();
            tokio::spawn(async move {
                while let Some(usage) = usage_rx.recv().await {
                    let Some(slot) = slot.upgrade() else { break };
                    let entry = Entry(Some(slot));
                    let mut fork = entry.lock().await;
                    // Reports that arrive after the attempt ended are dropped: its end records
                    // its whole usage.
                    if live.strong_count() == 0 {
                        break;
                    }
                    let mut fact = record(&fork_id, ForkEvent::AskUsage, clock.now_ms());
                    fact.ask_id = Some(ask_id.clone());
                    fact.attempt = Some(attempt);
                    fact.usage = Some(usage_value(&usage));
                    fact.detail = spend_detail(&spent);
                    if let Err(error) = fork.append(vec![fact]).await {
                        tracing::warn!(
                            target: "fork",
                            fork = %fork_id,
                            ?error,
                            "could not store fork usage facts; the attempt's spend stays owed"
                        );
                    }
                }
            })
        };
        let reservation = Arc::default();
        let job = ForkCallJob {
            head: head.clone(),
            head_scope,
            reservation: Arc::clone(&reservation),
            fork_id: fork_id.clone(),
            ask_id: request.ask_id.clone(),
            attempt,
            run_id: admission_id.clone(),
            base: Box::new(rebuilt),
            media,
            request: call,
            admission_id: admission_id.clone(),
            conversation_key,
            on_usage: Some({
                let reported = Arc::clone(&reported);
                Arc::new(move |usage: RunUsage| {
                    if let Ok(mut reported) = reported.lock() {
                        *reported = Some(usage.clone());
                    }
                    let _ = usage_tx.send(usage);
                })
            }),
            on_step: Some({
                let spent = Arc::clone(&spent);
                Arc::new(move |step| {
                    if let Ok(mut spent) = spent.lock() {
                        *spent = Some(step);
                    }
                })
            }),
        };
        let executor = Arc::clone(self.runtime.executor());
        let call =
            futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(executor.fork_call(job)));
        let (completed, answer_won) = tokio::select! {
            biased;
            // Dropping the call stops its request.
            () = active.cancel.cancelled() => (None, false),
            // Stop can win while the call is being polled to completion.
            answered = call => (Some(answered), active.decide(ActiveQuestion::ANSWER_WON)),
        };
        // A call that was cut didn't get to release its admission.
        let release_owed = match &completed {
            Some(_) => executor.fork_release_failed(&admission_id),
            None => {
                let release = ForkReleaseJob {
                    head: head.clone(),
                    config: base.config.clone(),
                    run_id: admission_id.clone(),
                    admission_id: admission_id.clone(),
                };
                executor.fork_release(release).await.is_err()
            }
        };
        let publish_step = !matches!(
            &completed,
            Some(Ok(ForkCallOutcome::ModelBlockedAfterSend { .. }))
        );
        let outcome = match completed {
            Some(answered) if answer_won => {
                answered.unwrap_or_else(|_| ForkCallOutcome::ModelFailed {
                    usage: RunUsage::default(),
                    error: "the fork's model call panicked".into(),
                })
            }
            cut => ForkCallOutcome::ModelFailed {
                usage: match cut {
                    Some(Ok(
                        ForkCallOutcome::Answered { usage, .. }
                        | ForkCallOutcome::ModelFailed { usage, .. }
                        | ForkCallOutcome::ModelBlockedAfterSend { usage, .. },
                    )) => usage,
                    _ => reported
                        .lock()
                        .ok()
                        .and_then(|mut reported| reported.take())
                        .unwrap_or_default(),
                },
                error: "everything the session was running was stopped".into(),
            },
        };
        // The usage writer ends when the executor drops its callback or reports after the
        // attempt ends. It does not keep the fork open while waiting for a report.
        drop(usage_writer);

        let mut fork = entry.lock().await;
        drop(question);
        let now = self.now_ms();
        let mut facts = Vec::new();
        let reply = match outcome {
            ForkCallOutcome::Answered {
                answer,
                finish,
                usage,
            } => {
                let refused = finish == ForkFinish::ToolCallRefused.as_str();
                let mut finished = record(&fork_id, ForkEvent::AskFinished, now);
                finished.ask_id = Some(request.ask_id.clone());
                finished.attempt = Some(attempt);
                finished.answer = Some(answer.clone());
                finished.finish = Some(finish.clone());
                finished.usage = Some(usage_value(&usage));
                finished.effort_applied.clone_from(&applied);
                finished.detail = spend_detail(&spent);
                facts.push(finished);
                // A reply that called a tool ends the fork but still returns its text.
                if refused && fork.state.ended_at_ms.is_none() {
                    facts.push(record(&fork_id, ForkEvent::Ended, now));
                }
                Ok(ask_reply(
                    base.answer_cleaned,
                    &answer,
                    ForkFinish::parse(&finish),
                    usage,
                    applied.as_deref(),
                ))
            }
            ForkCallOutcome::ModelFailed { usage, error }
            | ForkCallOutcome::ModelBlockedAfterSend { usage, error } => {
                let mut finished = record(&fork_id, ForkEvent::AskFinished, now);
                finished.ask_id = Some(request.ask_id.clone());
                finished.attempt = Some(attempt);
                finished.answer = Some(String::new());
                finished.finish = Some(FINISH_MODEL_ERROR.into());
                finished.usage = Some(usage_value(&usage));
                finished.effort_applied.clone_from(&applied);
                let mut detail = json!({ "error": error });
                if let Some(spend) = spend_detail(&spent) {
                    detail[SPEND] = spend[SPEND].clone();
                }
                finished.detail = Some(detail);
                facts.push(finished);
                Ok(ask_reply(
                    base.answer_cleaned,
                    "",
                    ForkFinish::ModelError,
                    usage,
                    applied.as_deref(),
                ))
            }
            ForkCallOutcome::Refused(refusal) => {
                let error = match refusal {
                    ForkCallRefusal::BaseUnavailable(reason) => {
                        base_unavailable(&fork.key, &admission_id, reason)
                    }
                    ForkCallRefusal::AccountHeld {
                        routing_code,
                        mismatch,
                        retry_after_s,
                    } => ForkError::AccountHeld {
                        routing_code,
                        mismatch,
                        retry_after_s,
                    },
                    ForkCallRefusal::AccountBlocked { routing_code } => {
                        ForkError::AccountBlocked { routing_code }
                    }
                    ForkCallRefusal::CatalogWithdrawn(refusal) => {
                        ForkError::CatalogWithdrawn(refusal)
                    }
                    ForkCallRefusal::Transient(message) => ForkError::Transient(message),
                    ForkCallRefusal::SpendCheckUnavailable(error) => {
                        ForkError::SpendCheckUnavailable(error)
                    }
                    ForkCallRefusal::Unsupported(reason) => {
                        tracing::warn!(target: "fork", session = ?fork.key, run_id = %admission_id, error = ?reason, "the executor does not support this fork");
                        ForkError::Unsupported(
                            "This session's model does not support this fork. Retrying won't help."
                                .into(),
                        )
                    }
                };
                let mut refused = record(&fork_id, ForkEvent::AskRefused, now);
                refused.ask_id = Some(request.ask_id.clone());
                refused.attempt = Some(attempt);
                refused.detail = Some(json!({ "code": error.code() }));
                facts.push(refused);
                Err(error)
            }
        };
        // The executor released the attempt's admission, if routing granted one, before it
        // returned. A release routing may not have heard of stays owed: with no `Released`
        // record the fork's next opening asks for it again.
        if !release_owed {
            let mut released = record(&fork_id, ForkEvent::Released, now);
            released.admission_id = Some(admission_id);
            facts.push(released);
        }
        let finished = (facts[0].event == ForkEvent::AskFinished).then(|| fork.session.next_seq());
        fork.append(facts).await?;
        // A model call's spend goes to the usage export once its end is stored. An insert that
        // fails leaves the attempt owed, and the fork's next opening writes it.
        if let Some(seq) = finished {
            if let Err(error) = self
                .bill(
                    &mut fork,
                    &request.ask_id,
                    attempt,
                    publish_step.then_some(seq),
                )
                .await
            {
                tracing::warn!(
                    target: "fork",
                    fork = %fork_id,
                    ?error,
                    "could not record a fork attempt's spend; it stays owed",
                )
            }
        }
        drop(reservation);
        // A caller revoked while its ask was in flight gets no answer, though it is stored.
        self.check_caller(&mut fork, head, caller).await?;
        reply
    }

    /// Cuts every ask of `head`'s forks that is going on. Its caller is told what a failed model
    /// call gives, with the usage so far, and the fork stays open. Returns what was stopped, by
    /// `deadline`.
    pub(crate) async fn cut_asks(
        &self,
        head: &BindIdentity,
        deadline: tokio::time::Instant,
    ) -> Vec<StopItem> {
        // Every slot is held as an `Entry`, whose drop takes the map's lock again.
        let entries: Vec<Entry> = {
            let open = self
                .open
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            open.values()
                .filter_map(Weak::upgrade)
                .map(|slot| Entry(Some(slot)))
                .collect()
        };
        let cuts = entries.iter().map(|entry| async move {
            let key = &entry.slot().key;
            let (_, fork_id) = fork_of(key).filter(|(of, _)| of == head)?;
            let item = |outcome: &str| {
                StopItem::new("side_question", "Side question", outcome).with_id(fork_id)
            };
            let mut question = entry.slot().question.subscribe();
            let ready = question.wait_for(|state| !matches!(state, SlotQuestion::Preparing));
            let active = match tokio::time::timeout_at(deadline, ready).await {
                Ok(Ok(state)) => match &*state {
                    SlotQuestion::Active(active) => active.upgrade()?,
                    _ => return None,
                },
                Ok(Err(_)) => return None,
                Err(_) => {
                    return Some(
                        item(stop_outcomes::COULD_NOT_STOP)
                            .with_reason("it was still being prepared when the time was up"),
                    )
                }
            };
            active.cut().then(|| item(stop_outcomes::STOPPED))
        });
        futures::future::join_all(cuts)
            .await
            .into_iter()
            .flatten()
            .collect()
    }

    /// `session.fork_end` on a fork of `head`.
    pub async fn end(
        &self,
        head: &BindIdentity,
        principal: Option<&BindPrincipal>,
        request: ForkEndRequest,
    ) -> Result<ForkEndReply, ForkError> {
        let Some(entry) = self.entry(head, &request.fork_id).await? else {
            return Err(ForkError::UnknownFork);
        };
        let mut fork = entry.lock().await;
        self.check_caller(&mut fork, head, caller_of(principal))
            .await?;
        self.recover_cut(&mut fork).await?;
        if fork.state.ended_at_ms.is_none() {
            let ended = record(&fork.state.fork_id, ForkEvent::Ended, self.now_ms());
            fork.append(vec![ended]).await?;
        }
        Ok(ForkEndReply::new(request.fork_id.clone()))
    }
}

/// A stored answer, replayed as it was given.
fn stored_reply(
    session: &BindIdentity,
    answer: &crate::fork_state::StoredAnswer,
    clean: bool,
) -> Result<ForkAskReply, ForkError> {
    let usage: RunUsage = serde_json::from_value(answer.usage.clone()).map_err(|error| {
        transient(
            session,
            None,
            "decode a stored answer's usage",
            "broca could not read this fork's saved answer. Retrying won't help.",
            error,
        )
    })?;
    Ok(ask_reply(
        clean,
        &answer.answer,
        ForkFinish::parse(&answer.finish),
        usage,
        answer.effort_applied.as_deref(),
    ))
}

/// The wire spelling of an ask's effort hint: `low`, `medium` or `high`.
fn effort_name(effort: ForkEffort) -> String {
    serde_json::to_value(effort)
        .ok()
        .and_then(|name| name.as_str().map(str::to_owned))
        .expect("an effort hint spells as a string")
}

/// The answer for the caller, with the fork's frozen cleaning rule and any lowered effort.
fn ask_reply(
    clean: bool,
    answer: &str,
    finish: ForkFinish,
    usage: RunUsage,
    applied: Option<&str>,
) -> ForkAskReply {
    // Side answers keep the original rule: a fork's records don't name another one yet.
    let clean = clean.then_some(broca_protocol::tags::ReplyCleaning::LEGACY);
    let answer = broca_protocol::tags::exposed_model_text(clean, answer).into_owned();
    let mut reply = ForkAskReply::new(answer, finish, usage);
    reply.effort_applied = applied.and_then(|effort| serde_json::from_value(json!(effort)).ok());
    reply
}

/// The effort an ask with `hint` sends for its answer, for a base whose run froze the render
/// config `frozen`: `broca_provider::effort_change::answer_effort`, which lowers only where the
/// model keeps its cache. A run with no render config of its own lowers nothing.
fn lowered_effort(frozen: &Value, hint: &str) -> Option<String> {
    let frozen: broca_provider::wire::FrozenRenderConfig =
        serde_json::from_value(frozen.clone()).ok()?;
    broca_provider::effort_change::answer_effort(&frozen, hint)
}

#[cfg(test)]
#[path = "fork_answer_tests.rs"]
mod tests;

/// What a fork's records say about one attempt's model call, for its spend.
struct AttemptFacts {
    started_at_ms: u64,
    finished_at_ms: u64,
    failed: bool,
    /// The latest account of the call the provider gave, when it gave one.
    spend: Option<crate::executor::ForkStepSpend>,
}

fn attempt_facts(records: &[Record], ask_id: &str, attempt: u64) -> Option<AttemptFacts> {
    let mut facts: Option<AttemptFacts> = None;
    for record in records {
        let Record::Fork(fork) = record else {
            continue;
        };
        if fork.ask_id.as_deref() != Some(ask_id) || fork.attempt != Some(attempt) {
            continue;
        }
        match fork.event {
            ForkEvent::AskStarted => {
                facts = Some(AttemptFacts {
                    started_at_ms: fork.at_ms,
                    finished_at_ms: fork.at_ms,
                    failed: false,
                    spend: None,
                });
            }
            ForkEvent::AskUsage | ForkEvent::AskFinished => {
                let Some(facts) = facts.as_mut() else {
                    continue;
                };
                if let Some(spend) = fork
                    .detail
                    .as_ref()
                    .and_then(|detail| detail.get(SPEND))
                    .and_then(|spend| serde_json::from_value(spend.clone()).ok())
                {
                    facts.spend = Some(spend);
                }
                if fork.event == ForkEvent::AskFinished {
                    facts.finished_at_ms = fork.at_ms;
                    facts.failed = fork.finish.as_deref() == Some(FINISH_MODEL_ERROR);
                }
            }
            _ => {}
        }
    }
    facts
}

/// The member of a fork record's `detail` that holds the provider's account of the attempt's
/// model call ([`crate::executor::ForkStepSpend`]).
const SPEND: &str = "spend";

impl ForkManager {
    /// Writes attempt `attempt` of ask `ask_id` to the usage export, when its model call
    /// reported what it spent, and records it billed. `published` is the seq of the record that
    /// stored the attempt's end when its step event is to be published now.
    async fn bill(
        &self,
        fork: &mut OpenFork,
        ask_id: &str,
        attempt: u64,
        published: Option<u64>,
    ) -> Result<(), ForkError> {
        let fork_id = fork.state.fork_id.clone();
        let run_id = fork_admission_id(&fork_id, ask_id, attempt);
        let facts = attempt_facts(&fork.records, ask_id, attempt).ok_or_else(|| {
            transient(
                &fork.key,
                Some(&run_id),
                "bill a fork attempt",
                "broca could not recover this fork's saved answer. Retrying won't help.",
                "the fork attempt has no start",
            )
        })?;
        if let Some(spend) = &facts.spend {
            let Some(billing) = self.runtime.billing() else {
                // No usage export to write: the attempt stays owed, as a run's spend does.
                return Ok(());
            };
            let base = fork.base(Some(&run_id))?;
            let attempt_spend = crate::fork_spend::AttemptSpend {
                session: &fork.key,
                run_id: &run_id,
                config: &base.config,
                route: base.route.as_ref(),
                spend,
                started_at_ms: facts.started_at_ms,
                finished_at_ms: facts.finished_at_ms,
                failed: facts.failed,
            };
            billing
                .insert_records(attempt_spend.records(), &run_id)
                .await
                .map_err(|error| {
                    transient(
                        &fork.key,
                        Some(&run_id),
                        "record a fork attempt's usage",
                        "broca could not save this fork's usage. Try again.",
                        error,
                    )
                })?;
            if let (Some(seq), Some(events)) = (published, &self.step_events) {
                let model = base
                    .route
                    .as_ref()
                    .map(|route| &route.model)
                    .unwrap_or(&base.config.model);
                let step = crate::step_events::ForkStep {
                    session: &fork.key,
                    incarnation: fork.session.head().incarnation.0,
                    seq,
                    run_id: &run_id,
                    attempt,
                    provider: &model.provider_module_id,
                    model: &model.model_id,
                    usage: spend.usage,
                    finish_reason: spend.finish_reason,
                    failed: facts.failed,
                    started_at_ms: facts.started_at_ms,
                    finished_at_ms: facts.finished_at_ms,
                };
                match crate::step_events::fork_step_event(&step) {
                    Some(event) => events.publish_fork(event),
                    None => tracing::warn!(target: "fork", fork = %fork_id,
                        "a fork attempt's step event could not be built"),
                }
            }
        }
        let mut billed = record(&fork_id, ForkEvent::Billed, self.now_ms());
        billed.ask_id = Some(ask_id.to_owned());
        billed.attempt = Some(attempt);
        fork.append(vec![billed]).await
    }
}

#[cfg(test)]
mod credit_replay_tests {
    use super::*;

    #[test]
    fn a_malformed_credit_member_does_not_discard_a_newer_fork_spend() {
        use broca_records::PaidCredits;

        let fork_record = |event, at_ms, detail| {
            let mut fact = record("synthetic-fork", event, at_ms);
            fact.ask_id = Some("synthetic-ask".into());
            fact.attempt = Some(1);
            fact.detail = detail;
            let record = Record::Fork(fact);
            Record::decode(record.kind(), &record.encode_body()).unwrap()
        };
        for (estimate, provider, expected) in [
            (json!(false), json!(false), (None, Some(false))),
            (json!(true), json!({"bad": true}), (Some(PaidCredits), None)),
        ] {
            let records = [
                fork_record(ForkEvent::AskStarted, 1, None),
                fork_record(
                    ForkEvent::AskUsage,
                    2,
                    Some(json!({"spend": {"usage": {"input_tokens": 9}}})),
                ),
                fork_record(
                    ForkEvent::AskUsage,
                    3,
                    Some(json!({"spend": {
                        "usage": {"input_tokens": 17, "output_tokens": 4},
                        "paid_credits": estimate,
                        "provider_paid_credits": provider,
                    }})),
                ),
                fork_record(ForkEvent::AskFinished, 4, None),
            ];
            let spend = attempt_facts(&records, "synthetic-ask", 1)
                .unwrap()
                .spend
                .unwrap();
            assert_eq!(spend.usage.input_tokens, Some(17));
            assert_eq!(spend.usage.output_tokens, Some(4));
            assert_eq!((spend.paid_credits, spend.provider_paid_credits), expected);
        }
    }
}
