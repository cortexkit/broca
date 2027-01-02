//! Account selection through the routing module: which provider account a new run uses, and
//! the reports that keep routing's view of each account current.
//!
//! # Admission
//!
//! Every fresh run asks routing (`route.account_for`) which account to use, before its start
//! record is written, whatever its sign-in method and however many accounts serve it; the one
//! exception is a caller that pins an API key with no routing decision or hint. A candidate is
//! a listed credential whose vault metadata names this provider in `provider_ids` and this
//! method as its `auth_method`; a credential id is an opaque record name and is never parsed
//! for either. A listed credential missing either field is unmapped: it is never offered, is
//! warned about once while it stays unmapped, and is counted in `health.check`. The answer,
//! or the reason there was none, is frozen on the run's auth selection as an
//! [`broca_records::record::AccountDecision`], so a resume never asks again. What happens on each answer:
//!
//! * an account: the run reads and uses exactly that credential;
//! * no answer (including no decision within [`ADMISSION_BUDGET`]): the run uses the session's
//!   previous account if it is still usable, otherwise the send is refused `account_selection_refused`;
//! * a pick of a credential broca did not offer: the send is refused `account_selection_refused`;
//! * `auth_required`: the run admits on the static pick and pauses for a fresh login, the same
//!   path a credential the vault reports as needing re-login takes;
//! * `catalog_withdrawn`: routing's model list isn't trusted now. Where this runner checks its own
//!   list too, the send is refused `catalog_withdrawn` and a run that started ends with it, like
//!   when the runner finds its own list withdrawn; elsewhere it is one of the other refusals;
//! * any other refusal: the send is refused with routing's code and detail. Account limits use
//!   `account_limit_exhausted`; other codes use `account_selection_refused`, classified by
//!   [`classify_refusal`]. An account refusal writes no run records.
//!
//! An API key's vault listing need not carry a login account id. Only active, readable API keys
//! for the credential provider (or legacy rows with no provider ids) can satisfy the answer.
//!
//! A caller that names an account offers routing that account alone, so the pinned run is
//! still admitted under routing's blocks and caps.
//!
//! # Reports
//!
//! Every run that holds a routing admission is reported
//! through `route.account_observe`: `admission_started` once `RunStarted` is durable, one report
//! per provider attempt once its record is durable, and `run_finished` once the terminal is.
//! An attempt the provider served carries `attempt_outcome: {status: "served"}` with the
//! account and credential it was served on, when routing declares `account_observe_success`.
//! While routing holds an account (a quota wall) or a credential (no credit, a refused key, a
//! backoff) blocked, it lets one admission through now and then as a test; this typed success
//! is what tells routing the test worked, so it lifts that block. A plain attempt report or
//! `run_finished` never lifts one.
//! Reports are sent once, in order, from a task of their own: they never block a run and are
//! never resent after possible delivery. `run_finished` also ends the run's lease in routing.
//! A run that ends paused on a spending question to routing asks `route.account_release`
//! separately to withdraw the card, even when routing had not granted an admission.

#[path = "account_routing_model_retired.rs"]
mod model_retired;
pub use model_retired::{
    admitted_target, fork_model_retired_body, model_retired_body, AdmittedTarget, MODEL_RETIRED,
};

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use broca_core::clock::SleepAwareInstant;
use broca_core::run::CatalogWithdrawn;
use broca_core::{AccountDecision, AccountSelectionRefusal, AuthSelection, RoutingUnavailable};
use broca_protocol::{
    AttemptOutcome, BindIdentity, ErrorClass, ModelAttempt, PauseReason, ProviderError,
    RunFinishReason, SessionScope,
};
use broca_provider::transport::OAUTH_NOT_ALLOWED_FOR_ORGANIZATION;
use broca_provider::GOOGLE_TOS_VIOLATION;
use broca_records::record::{
    ConversationKeySource, ACCOUNT_DECISION_ROUTED, ACCOUNT_DECISION_UNREACHABLE,
};
use broca_records::PaidCredits;
use broca_session_store::fold::operations::Run;
use broca_subc::vault::{ScopedCredential, ScopedList};
use cortexkit_role_llm_runner::errors::CATALOG_WITHDRAWN;
use cortexkit_role_routing::account::BudgetHold;

mod first_step;
pub use first_step::FirstStepEstimate;
mod routed_hold;
pub use routed_hold::RoutedBudgetHold;
use serde::Deserialize;
use serde_json::{json, Map, Value};

#[path = "account_routing_scope.rs"]
mod account_routing_scope;
use account_routing_scope::ScopedRouting;
#[path = "account_routing_admission_ids.rs"]
mod admission_ids;
pub use admission_ids::UnstartedQuestion;
use admission_ids::{AsksFor, NewAdmissionIds};
use broca_records::admission_id::is_of_run;
#[path = "account_routing_saved.rs"]
mod account_routing_saved;
pub use account_routing_saved::{
    replay_saved_admission, replay_saved_admission_with_end, same_scope,
    take_saved_admission_decline,
};

/// A separate placement for a run that already has an admission.
pub fn new_model_admission_id(run_id: &str) -> String {
    admission_ids::new_id(run_id)
}
#[path = "account_routing_refused.rs"]
mod account_routing_refused;
pub use account_routing_refused::RefusedAdmission;
mod key_search;
mod reply_refusal;
pub use key_search::{other_key_question, OtherKeyAnswer};
mod spend_refuse;
pub(crate) use spend_refuse::direct_spending_refusal;
#[path = "account_routing_tier.rs"]
mod tier;
pub use tier::TierRefusal;
pub mod queued;

use crate::auth_routing::{AuthMethod, CredentialId};
use crate::catalog_trust::CatalogTrustReader;
use crate::routing_capabilities::CapabilitySupport;

/// Choose the account for one admission.
pub const ACCOUNT_FOR_OP: &str = "route.account_for";
/// Report admission, attempt and run-end evidence for an admission.
pub const ACCOUNT_OBSERVE_OP: &str = "route.account_observe";
/// Routing's refusal while account selection is switched off in its policy.
pub const SELECTION_DISABLED: &str = "account_selection_disabled";
/// Routing's refusal when every remaining candidate needs a fresh login.
pub const AUTH_REQUIRED: &str = "auth_required";
/// The refusal broca records when the vault does not serve the credential routing chose.
pub const ACCOUNT_NOT_AUTHORIZED: &str = "account_not_authorized";
/// A fleet spend limit refused an admission or held an account continuation.
pub const SPEND_LIMIT_REACHED: &str = "spend_limit_reached";

/// The most an admission waits for routing, listing broca's candidates included when no
/// listing is cached yet.
///
/// Routing's `route.account_for` is one local store transaction around a pure allocator, so a
/// healthy answer takes milliseconds and this budget only matters when routing is slow or gone.
/// If routing does not answer within it, a send can use the session's previous account if
/// still usable; otherwise it is refused `account_selection_refused` (transient). The bound it has to
/// fit is the caller's: a `session.send` reply waits for the admission barrier, callers give
/// that reply 10 s, and the vault read the admission makes next may itself take up to its 5 s
/// readiness budget. 1.5 s keeps the worst case under the caller's deadline with 3.5 s to
/// spare, while being long enough that a briefly busy routing module still answers. A longer
/// budget would also hold the session's actor longer: until the admission answers, it serves no
/// other command of the session, or for a queued send only a few. A route to routing that is still
/// opening when the budget runs out keeps opening in the background, so the next admission finds
/// it ready.
pub const ADMISSION_BUDGET: Duration = Duration::from_millis(1500);
/// The most a run stopped at an account's usage wall waits for routing to answer its
/// continuation request. Unlike an admission, no caller waits on this reply and the session's
/// actor is free: the run is already stopped, and giving up ends it, which costs far more than
/// waiting. Routing answers a repeated request on the same selection idempotently, so a late
/// answer is safe. On 16 Nov a weekly wall's offer took 3.2 s and arrived after a 1.5 s budget,
/// so the run ended with the offer unused.
pub const CONTINUE_BUDGET: Duration = Duration::from_secs(10);
/// The most one report waits for routing's reply. Reports are sent from a task of their own,
/// so this bounds how far a stuck routing module can delay the NEXT report, never a run.
pub const OBSERVE_BUDGET: Duration = Duration::from_secs(5);
/// How long a run's report is offered again while routing says that it can't take one yet, as it
/// does while it starts. Routing counts a run against its account until it hears of the run's end.
const OBSERVE_AGAIN_FOR: Duration = Duration::from_secs(120);
/// The longest pause between two offers of one report.
const OBSERVE_AGAIN_MAX_WAIT: Duration = Duration::from_secs(10);
/// The most one route fact waits for the bus to acknowledge it, apart from [`OBSERVE_BUDGET`]:
/// a bus that is slow or down must leave the direct call its whole budget.
pub const ROUTE_FACT_PUBLISH_BUDGET: Duration = Duration::from_secs(2);
/// How often a pending attempt report checks whether its record has become durable.
const DURABILITY_POLL: Duration = Duration::from_millis(20);
/// How long an attempt report waits for its record to become durable before giving up. An
/// attempt record rides the next log barrier, which a running step reaches within its own
/// step; a record still not durable after this long belongs to a writer that has stopped.
const DURABILITY_MAX_WAIT: Duration = Duration::from_secs(300);
/// A cached vault listing older than this is refreshed in the background.
pub const LISTING_MAX_AGE: Duration = Duration::from_secs(60);
/// The `caller.runner` routing records with every request. Audit metadata only: routing
/// authorizes by the route's attested principal.
const RUNNER: &str = "broca";

// ------------------------------------------------------------------------------------------
// Configuration
// ------------------------------------------------------------------------------------------

/// The `account_selection` section of `broca.jsonc`.
///
/// Which account serves a send is routing's decision alone, so there is no switch that
/// bypasses routing: the former `legacy_static` key is refused as unknown by the strict loader
/// below, so a leftover setting fails the load instead of silently doing nothing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AccountSelectionConfig {
    /// An explicit routing module id, used as-is without discovery or fallback. Unset resolves
    /// the sole nonce-verified `routing/v1` provider from the daemon catalog. The provider is
    /// cached and resolved again once if an open reports that the module is gone or unavailable.
    pub routing_module: Option<String>,
}

// Strict, like the vault section beside it: an unknown key (a misspelling, or the removed
// `legacy_static`) is refused rather than ignored.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AccountSelectionSection {
    #[serde(default)]
    routing_module: Option<String>,
}

#[derive(Deserialize)]
struct BrocaConfigAccountView {
    #[serde(default)]
    account_selection: Option<AccountSelectionSection>,
}

impl AccountSelectionConfig {
    /// Its section of broca's settings.
    pub fn from_settings(settings: &crate::settings::Settings) -> Result<Self, String> {
        Self::parse(settings.text())
            .map_err(|error| format!("parse broca config {}: {error}", settings.source()))
    }

    pub fn load(path: &std::path::Path) -> Result<Self, String> {
        let text = match std::fs::read_to_string(path) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Self::default())
            }
            Err(error) => return Err(format!("read broca config {}: {error}", path.display())),
        };
        Self::parse(&text)
            .map_err(|error| format!("parse broca config {}: {error}", path.display()))
    }

    pub fn parse(text: &str) -> Result<Self, String> {
        let stripped = crate::cache_routing::strip_trailing_commas(
            &crate::cache_routing::strip_jsonc_comments(text),
        );
        let view: BrocaConfigAccountView = serde_json::from_str(&stripped)
            .map_err(|error| format!("account_selection: {error}"))?;
        let Some(section) = view.account_selection else {
            return Ok(Self::default());
        };
        // Empty, the settings' default, finds the one routing provider, as no name does.
        let routing_module = match section.routing_module {
            Some(module) if module.is_empty() => None,
            Some(module) if module.trim().is_empty() => {
                return Err("account_selection.routing_module must not be empty".into())
            }
            module => module,
        };
        Ok(Self { routing_module })
    }
}

// ------------------------------------------------------------------------------------------
// Counters
// ------------------------------------------------------------------------------------------

/// Lifetime counts for one routing client, reported by `health.check`. They reset on restart.
#[derive(Debug, Default)]
pub struct Counters {
    counts: Mutex<BTreeMap<String, u64>>,
}

/// The counters `health.check` always reports, zero included, so a quiet process reads
/// differently from one that never wired them.
const REPORTED_COUNTERS: &[&str] = &[
    "routed",
    "disabled",
    "unsupported",
    "unreachable",
    "no_decision_within_budget",
    "invalid_pick",
    "auth_required",
    "refused",
    "pinned",
    "single_candidate",
    "candidates_unknown",
    "scoped_not_found",
    "scoped_not_found_still_listed",
    "observe_sent",
    "observe_disabled",
    "observe_failed",
    "route_fact_published",
    "route_fact_unpublished",
];

impl Counters {
    pub fn bump(&self, name: &str) {
        *self
            .counts
            .lock()
            .unwrap()
            .entry(name.to_string())
            .or_default() += 1;
    }

    pub fn get(&self, name: &str) -> u64 {
        self.counts
            .lock()
            .unwrap()
            .get(name)
            .copied()
            .unwrap_or_default()
    }

    /// Every count, the always-reported ones at zero when nothing happened.
    pub fn snapshot(&self) -> Value {
        let counts = self.counts.lock().unwrap();
        let mut out = Map::new();
        for name in REPORTED_COUNTERS {
            out.insert(
                (*name).to_string(),
                json!(counts.get(*name).copied().unwrap_or(0)),
            );
        }
        for (name, count) in counts.iter() {
            out.insert(name.clone(), json!(count));
        }
        Value::Object(out)
    }
}

static PUBLISHED: OnceLock<Arc<Counters>> = OnceLock::new();
static PUBLISHED_UNMAPPED: OnceLock<Arc<UnmappedCredentials>> = OnceLock::new();

/// Make `counters` the ones `health.check` reports. The serve binary calls this once, for its
/// one routing client.
pub fn publish_counters(counters: Arc<Counters>) {
    let _ = PUBLISHED.set(counters);
}

/// Make `unmapped` the unmapped-credential record `health.check` reports. The serve binary
/// calls this once, for the listing cache its admissions read.
pub fn publish_unmapped(unmapped: Arc<UnmappedCredentials>) {
    let _ = PUBLISHED_UNMAPPED.set(unmapped);
}

/// The published counters as `health.check` reports them, with `unmapped_credentials`: how
/// many in-scope credentials in broca's latest vault listing lack the `provider_ids` or
/// recognized `auth_method` metadata account selection needs, and so are never offered to routing. `null` when this
/// process asks no routing module (no vault credential source).
pub fn published_metrics() -> Value {
    let Some(counters) = PUBLISHED.get() else {
        return Value::Null;
    };
    let mut metrics = counters.snapshot();
    metrics["unmapped_credentials"] = json!(PUBLISHED_UNMAPPED
        .get()
        .map_or(0, |unmapped| unmapped.count()));
    metrics
}

pub fn published_unmapped_credentials() -> BTreeMap<String, &'static str> {
    PUBLISHED_UNMAPPED
        .get()
        .map_or_else(BTreeMap::new, |unmapped| unmapped.snapshot())
}

// ------------------------------------------------------------------------------------------
// Transport
// ------------------------------------------------------------------------------------------

/// What one request to the routing module got back: `Ok(Ok(body))` is a Response body,
/// `Ok(Err(body))` an Error frame's body, and `Err(cause)` means no reply arrived.
pub type RoutingReply = Result<Result<Vec<u8>, Vec<u8>>, String>;

/// One request to the routing module. `Ok(Ok(body))` is a Response body, `Ok(Err(body))` an
/// Error frame's body, and `Err(cause)` means no reply arrived.
#[async_trait::async_trait]
pub trait RoutingTransport: Send + Sync {
    /// Select a session scope for a transport that opens daemon routes. In-process transports
    /// have no daemon route to select; they continue to receive the same request bodies.
    fn for_scope(
        &self,
        _plane: &Arc<broca_subc::SubcToolPlane>,
        _bind: &BindIdentity,
        _scope: &SessionScope,
        _existing_pool_only: bool,
    ) -> Option<Arc<dyn RoutingTransport>> {
        None
    }

    async fn capability(&self, _name: &str) -> crate::routing_capabilities::CapabilitySupport {
        crate::routing_capabilities::CapabilitySupport::Unknown
    }
    async fn service_tier_supported(&self) -> Result<bool, String> {
        Ok(false)
    }
    async fn observe_backoff_supported(&self) -> Result<bool, String> {
        Ok(false)
    }
    async fn observe_credential_refused_supported(&self) -> Result<bool, String> {
        Ok(false)
    }
    async fn request(&self, body: Vec<u8>) -> RoutingReply;
    /// The refusal code (`scope_ended`, `scope_not_live`, `scope_parent_ended`) when this
    /// transport's routing route could not open because the run's scope ended or is no longer
    /// live. A request that failed for that reason never reached routing, so it says nothing
    /// about whether routing is reachable. `None` for a transport with no scope.
    fn ended_scope(&self) -> Option<String> {
        None
    }
    /// [`Self::request`], sent only to a routing module known to declare every capability in
    /// `names`; `None` when it doesn't, and then nothing was sent. A transport that can reach
    /// another registration of routing between the check and the send checks again against the
    /// route the request actually goes out on.
    async fn request_where_declared(
        &self,
        body: Vec<u8>,
        names: &[&str],
        started: &std::sync::atomic::AtomicBool,
    ) -> Option<RoutingReply> {
        for name in names {
            if self.capability(name).await
                != crate::routing_capabilities::CapabilitySupport::Declared
            {
                return None;
            }
        }
        started.store(true, Ordering::Release);
        Some(self.request(body).await)
    }
}

enum RouteSlot {
    Empty,
    Opening(tokio::sync::watch::Receiver<Option<Result<broca_subc::RouteHandle, String>>>),
    Ready(broca_subc::RouteHandle),
}

/// Only the daemon's launch-nonce attestation makes a catalog claim eligible: an unverified
/// process registering the same capability must never receive account choices or reports.
async fn resolve_routing_module(conn: &broca_subc::SubcConnection) -> Result<String, String> {
    let mut providers = conn
        .catalog_list()
        .await
        .map_err(|error| format!("routing catalog: {error}"))?
        .iter()
        .filter(|entry| {
            entry.nonce_verified
                && broca_subc::catalog_entry_provides(entry, cortexkit_role_routing::PROVIDES)
        })
        .map(|entry| entry.module_id.clone())
        .collect::<Vec<_>>();
    providers.sort();
    providers.dedup();
    match providers.as_slice() {
        [module] => Ok(module.clone()),
        [] => Err("routing_provider_unavailable: no nonce-verified routing/v1 provider".into()),
        _ => Err(format!(
            "routing_provider_ambiguous: multiple nonce-verified routing/v1 providers: {}",
            providers.join(", ")
        )),
    }
}

/// Cache discovery independently of the route. A disappeared provider gets one fresh catalog
/// read per open, never an id fallback. Warming keeps the existing bounded backoff instead.
async fn open_routing_route(
    conn: &broca_subc::SubcConnection,
    configured: Option<&str>,
    resolved: &Mutex<Option<String>>,
    identity: &BindIdentity,
    scoped: Option<&ScopedRouting>,
    retry: broca_subc::RouteOpenRetry,
) -> Result<broca_subc::RouteHandle, String> {
    if let Some(module) = configured {
        return open_selected_route(conn, identity, module, scoped, retry)
            .await
            .map_err(|error| format!("route.open to routing module '{module}': {error}"));
    }
    let deadline = tokio::time::Instant::now() + retry.budget;
    let mut interval = broca_subc::ROUTE_OPEN_RETRY_INTERVAL.min(retry.max_interval);
    let cached = resolved.lock().unwrap().clone();
    let mut module = match cached {
        Some(module) => module,
        None => resolve_routing_module(conn).await?,
    };
    *resolved.lock().unwrap() = Some(module.clone());
    let mut refreshed = false;
    // Keep disappearance refusals visible here instead of retrying an obsolete id in subc.
    let once = broca_subc::RouteOpenRetry::within(Duration::ZERO, Duration::ZERO);
    loop {
        let error = match open_selected_route(conn, identity, &module, scoped, once).await {
            Ok(route) => return Ok(route),
            Err(error) => error,
        };
        if matches!(
            error.code(),
            Some("unknown_module" | "target_unavailable" | "module_removed")
        ) {
            *resolved.lock().unwrap() = None;
            if !refreshed {
                refreshed = true;
                module = resolve_routing_module(conn).await?;
                *resolved.lock().unwrap() = Some(module.clone());
                continue;
            }
        } else if error.code() == Some("module_warming") {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if !remaining.is_zero() {
                tokio::time::sleep(interval.min(remaining)).await;
                if tokio::time::Instant::now() < deadline {
                    interval = interval.saturating_mul(2).min(retry.max_interval);
                    continue;
                }
            }
        }
        return Err(format!("route.open to routing module '{module}': {error}"));
    }
}

async fn open_selected_route(
    conn: &broca_subc::SubcConnection,
    identity: &BindIdentity,
    module: &str,
    scoped: Option<&ScopedRouting>,
    retry: broca_subc::RouteOpenRetry,
) -> Result<broca_subc::RouteHandle, broca_subc::ConnError> {
    match scoped {
        Some(scoped) => scoped.open(module, retry).await,
        None => {
            conn.route_open_account_within(
                module,
                identity,
                retry,
                broca_module::spend_card::waits_for_spending_checks(),
            )
            .await
        }
    }
}

/// A routing management transport with a process-wide unscoped route or a scoped exchange. An
/// open runs in its own task, so an admission timeout does not abandon it. The tool plane owns
/// scoped channels across exchanges; the slot here only coordinates work within the transport.
/// Connection errors forget the route. Only a stale handle, which proves the request was not
/// sent, reopens and retries once within the caller's budget; other failures wait for the next
/// request.
pub struct SubcRoutingTransport {
    conn: Arc<broca_subc::SubcConnection>,
    module_id: Option<String>,
    resolved_module: Arc<Mutex<Option<String>>>,
    identity: BindIdentity,
    route: Arc<Mutex<RouteSlot>>,
    scoped: Option<ScopedRouting>,
    capability_reader: crate::routing_capabilities::RoutingCapabilities,
    #[cfg(test)]
    stale_opens_for_test: std::sync::atomic::AtomicUsize,
    /// Closes the route a capability-checked request is about to go out on, so a test can make
    /// it stale between the check and the send.
    #[cfg(test)]
    stale_before_checked_send_for_test: std::sync::atomic::AtomicBool,
}

impl SubcRoutingTransport {
    pub fn new(
        conn: Arc<broca_subc::SubcConnection>,
        module_id: Option<String>,
        identity: BindIdentity,
    ) -> Self {
        Self {
            conn,
            module_id,
            resolved_module: Arc::new(Mutex::new(None)),
            identity,
            route: Arc::new(Mutex::new(RouteSlot::Empty)),
            scoped: None,
            capability_reader: Default::default(),
            #[cfg(test)]
            stale_opens_for_test: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            stale_before_checked_send_for_test: std::sync::atomic::AtomicBool::new(false),
        }
    }

    async fn route(&self) -> Result<broca_subc::RouteHandle, String> {
        self.request_connection()?;
        let mut opening = {
            let mut slot = self.route.lock().unwrap();
            match &*slot {
                RouteSlot::Ready(route) => return Ok(*route),
                RouteSlot::Opening(rx) if rx.has_changed().is_ok() => rx.clone(),
                // A closed opening channel means the task exited without updating the slot.
                RouteSlot::Empty | RouteSlot::Opening(_) => {
                    let (tx, rx) = tokio::sync::watch::channel(None);
                    *slot = RouteSlot::Opening(rx.clone());
                    let conn = Arc::clone(&self.conn);
                    let module_id = self.module_id.clone();
                    let resolved_module = Arc::clone(&self.resolved_module);
                    let identity = self.identity.clone();
                    let route = Arc::clone(&self.route);
                    let scoped = self.scoped.clone();
                    tokio::spawn(async move {
                        let opened = open_routing_route(
                            &conn,
                            module_id.as_deref(),
                            &resolved_module,
                            &identity,
                            scoped.as_ref(),
                            broca_subc::RouteOpenRetry::default_patience(),
                        )
                        .await;
                        *route.lock().unwrap() = match &opened {
                            Ok(handle) => RouteSlot::Ready(*handle),
                            Err(_) => RouteSlot::Empty,
                        };
                        let _ = tx.send(Some(opened));
                    });
                    rx
                }
            }
        };
        let handle = {
            let opened = opening
                .wait_for(Option::is_some)
                .await
                .map_err(|_| "the routing route open was abandoned".to_string())?;
            opened.clone().expect("waited for a result")?
        };
        #[cfg(test)]
        if self
            .stale_opens_for_test
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
        {
            // Close before returning so tests can force a stale reopened handle without
            // racing the connection reader's processing of a daemon Goodbye.
            self.conn
                .route_close(&handle)
                .await
                .expect("close test route");
        }
        Ok(handle)
    }

    fn forget(&self, failed: broca_subc::RouteHandle) {
        if let Some(scoped) = &self.scoped {
            scoped.forget(failed);
        }
        let mut slot = self.route.lock().unwrap();
        if matches!(&*slot, RouteSlot::Ready(route) if *route == failed) {
            *slot = RouteSlot::Empty;
        }
    }

    pub(crate) fn capability_route_is_open(&self, route: broca_subc::RouteHandle) -> bool {
        self.request_connection()
            .is_ok_and(|conn| conn.route_is_open(&route))
    }

    fn request_connection(&self) -> Result<&broca_subc::SubcConnection, String> {
        match &self.scoped {
            Some(scoped) => scoped.consumer().map_err(|error| self.request_error(error)),
            None => Ok(&self.conn),
        }
    }

    pub(crate) async fn describe_for_capabilities(
        &self,
    ) -> Result<(broca_subc::RouteHandle, Result<Vec<u8>, Vec<u8>>), String> {
        let route = self.route().await?;
        if !self.capability_route_is_open(route) {
            self.forget(route);
        }
        self.request_on_cached_route(
            serde_json::to_vec(&json!({"method":"role.describe","params":{}}))
                .expect("describe JSON"),
            |error| error.to_string(),
        )
        .await
    }

    async fn request_on_cached_route(
        &self,
        body: Vec<u8>,
        request_error: impl Fn(broca_subc::ConnError) -> String,
    ) -> Result<(broca_subc::RouteHandle, Result<Vec<u8>, Vec<u8>>), String> {
        let mut upgrade = broca_subc::daemon_upgrade::Retry::default();
        let mut reopened = false;
        loop {
            let route = self.route_before(upgrade.deadline()).await?;
            let conn = self.request_connection()?;
            match conn.route_request_terminal(&route, body.clone()).await {
                Ok(reply) => {
                    if let Err(refusal) = &reply {
                        if upgrade.after_frame(refusal, conn).await {
                            self.forget(route);
                            continue;
                        }
                    }
                    return Ok((route, reply));
                }
                Err(error) => {
                    self.forget(route);
                    // A stale handle fails before the request frame reaches the writer.
                    if reopened || !matches!(error, broca_subc::ConnError::StaleRouteHandle(_)) {
                        return Err(request_error(error));
                    }
                    reopened = true;
                }
            }
        }
    }

    async fn route_before(
        &self,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<broca_subc::RouteHandle, String> {
        match deadline {
            Some(deadline) => tokio::time::timeout_at(deadline, self.route())
                .await
                .map_err(|_| {
                    "routing route did not reopen before the daemon upgrade deadline".to_string()
                })?,
            None => self.route().await,
        }
    }
}

#[async_trait::async_trait]
impl RoutingTransport for SubcRoutingTransport {
    fn for_scope(
        &self,
        plane: &Arc<broca_subc::SubcToolPlane>,
        bind: &BindIdentity,
        scope: &SessionScope,
        existing_pool_only: bool,
    ) -> Option<Arc<dyn RoutingTransport>> {
        let mut transport = Self::new(
            self.conn.clone(),
            self.module_id.clone(),
            self.identity.clone(),
        );
        transport.resolved_module = self.resolved_module.clone();
        transport.scoped = Some(ScopedRouting::new(
            plane.clone(),
            bind,
            scope,
            existing_pool_only,
        ));
        Some(Arc::new(transport))
    }

    async fn capability(&self, name: &str) -> crate::routing_capabilities::CapabilitySupport {
        self.capability_reader.read(self, name).await
    }
    async fn service_tier_supported(&self) -> Result<bool, String> {
        self.capability("service_tier")
            .await
            .into_result("service_tier")
    }
    async fn observe_backoff_supported(&self) -> Result<bool, String> {
        self.capability("observe_backoff")
            .await
            .into_result("observe_backoff")
    }
    async fn observe_credential_refused_supported(&self) -> Result<bool, String> {
        self.capability("observe_credential_refused")
            .await
            .into_result("observe_credential_refused")
    }
    async fn request(&self, body: Vec<u8>) -> RoutingReply {
        self.request_on_cached_route(body, |error| self.request_error(error))
            .await
            .map(|(_, reply)| reply)
    }

    fn ended_scope(&self) -> Option<String> {
        self.scoped.as_ref().and_then(ScopedRouting::ended_scope)
    }

    /// A stale route is reopened once, as for any request, and the reopened route may reach a
    /// re-registered routing module that declares other capabilities. Its description is read
    /// again (a closed route drops the cached one) before the request is sent there.
    async fn request_where_declared(
        &self,
        body: Vec<u8>,
        names: &[&str],
        started: &std::sync::atomic::AtomicBool,
    ) -> Option<RoutingReply> {
        let declared = || async {
            for name in names {
                if self.capability(name).await
                    != crate::routing_capabilities::CapabilitySupport::Declared
                {
                    return false;
                }
            }
            true
        };
        if !declared().await {
            return None;
        }
        let route = match self.route().await {
            Ok(route) => route,
            Err(error) => return Some(Err(error)),
        };
        #[cfg(test)]
        if self
            .stale_before_checked_send_for_test
            .swap(false, Ordering::SeqCst)
        {
            self.conn
                .route_close(&route)
                .await
                .expect("close test route");
        }
        let mut route = route;
        let mut reopened = false;
        let mut upgrade = broca_subc::daemon_upgrade::Retry::default();
        loop {
            let conn = match self.request_connection() {
                Ok(conn) => conn,
                Err(error) => return Some(Err(error)),
            };
            match conn
                .route_request_terminal_observed(&route, body.clone(), || {
                    started.store(true, Ordering::Release)
                })
                .await
            {
                Ok(Ok(reply)) => return Some(Ok(Ok(reply))),
                Ok(Err(refusal)) => {
                    if !upgrade.after_frame(&refusal, conn).await {
                        return Some(Ok(Err(refusal)));
                    }
                    started.store(false, Ordering::Release);
                    self.forget(route);
                }
                Err(error) => {
                    self.forget(route);
                    if reopened || !matches!(error, broca_subc::ConnError::StaleRouteHandle(_)) {
                        return Some(Err(self.request_error(error)));
                    }
                    reopened = true;
                }
            }
            // The replacement provider may declare different capabilities.
            let still_declared = match upgrade.deadline() {
                Some(deadline) => tokio::time::timeout_at(deadline, declared())
                    .await
                    .unwrap_or(false),
                None => declared().await,
            };
            if !still_declared {
                return None;
            }
            route = match self.route_before(upgrade.deadline()).await {
                Ok(route) => route,
                Err(error) => return Some(Err(error)),
            };
        }
    }
}

impl SubcRoutingTransport {
    fn request_error(&self, error: broca_subc::ConnError) -> String {
        format!(
            "routing module '{}': {error}",
            self.module_id
                .as_deref()
                .unwrap_or(cortexkit_role_routing::PROVIDES)
        )
    }
}

// ------------------------------------------------------------------------------------------
// route.account_for
// ------------------------------------------------------------------------------------------

/// What `route.account_for` answered, as broca acts on it.
#[derive(Debug, Clone, PartialEq)]
pub enum AccountForOutcome {
    /// Routing chose this account.
    Chosen {
        account_id: String,
        credential_id: String,
        method: Option<String>,
        decision_id: Option<String>,
        service_tier_chosen: Option<String>,
        budget_hold: Option<BudgetHold>,
        /// Routing's estimate for this choice only, independent of any reservation.
        paid_credits: bool,
        limits: Option<Box<cortexkit_role_routing::limits::ResolvedLimits>>,
    },
    /// `auth_required`: every remaining candidate needs a fresh login.
    AuthRequired { decision_id: Option<String> },
    /// Only `account_selection_disabled` enables the configured static credential fallback.
    SelectionDisabled { decision_id: Option<String> },
    /// Any refusal broca passes on to the caller.
    Refused(AccountSelectionRefusal),
    /// Routing did not return a decision before the admission budget expired.
    NoDecisionWithinBudget,
    /// No usable answer: a failed route or a reply broca cannot read.
    Unreachable(String),
    /// The routing route could not open because the run's scope ended or is no longer live
    /// (`code`: `scope_ended`, `scope_not_live` or `scope_parent_ended`). Routing was never
    /// asked, so this is not routing being unreachable.
    ScopeEnded { code: String },
    /// Routing's model list is withdrawn, so it chooses nothing. Only for a client that follows this
    /// runner's own trust in its list (see [`RoutingClient::follow_list_trust`]).
    CatalogWithdrawn,
    /// Routing can't approve the service level the run named, or answered one the request does
    /// not allow. Final, unlike an unusable answer.
    TierRefused(TierRefusal),
}

impl AccountForOutcome {
    /// Keep a diagnostic name, never the value of a rejected field or a list of accounts.
    /// The request builder supplies the field names; the routing contract supplies the reasons.
    fn refusal_hint(&self, params: &Value) -> Option<&str> {
        use cortexkit_role_routing::errors::{AccountUnservableReason, NoRouteReason};

        let Self::Refused(refusal) = self else {
            return None;
        };
        let detail = refusal.routing_detail.as_deref()?;
        match refusal.routing_code.as_str() {
            "invalid_request" => detail["field"]
                .as_str()
                .filter(|field| params.get(*field).is_some()),
            "no_route" => detail["reason"]
                .as_str()
                .filter(|reason| NoRouteReason::KNOWN.contains(reason)),
            "account_unservable" => {
                let reason = detail["reason"].as_str()?;
                match AccountUnservableReason::deserialize(&detail["reason"]).ok()? {
                    AccountUnservableReason::Unknown(_) => None,
                    _ => Some(reason),
                }
            }
            _ => None,
        }
    }

    /// A short label for logs, without account or credential ids.
    pub fn kind(&self) -> &str {
        match self {
            AccountForOutcome::Chosen { .. } => "chosen",
            AccountForOutcome::AuthRequired { .. } => "auth_required",
            AccountForOutcome::SelectionDisabled { .. } => SELECTION_DISABLED,
            AccountForOutcome::Refused(refusal) => &refusal.routing_code,
            AccountForOutcome::NoDecisionWithinBudget => "no_decision_within_budget",
            AccountForOutcome::Unreachable(_) => "unreachable",
            AccountForOutcome::ScopeEnded { .. } => "scope_ended",
            AccountForOutcome::CatalogWithdrawn => CATALOG_WITHDRAWN,
            AccountForOutcome::TierRefused(refusal) => refusal.code(),
        }
    }
}

/// Known refusal classes are pinned by name. A routing code broca does not know is a permanent
/// refusal (routed as `account_selection_final`), never a failed transport and never a wait: until
/// broca learns the code it can't tell that waiting would clear it, and holding a send forever on
/// a refusal that can't clear is the worse failure. A spend limit can clear when the person
/// approves a card, raises the limit, or the period resets. Login pauses and the module
/// off-switch are handled before refusal classification.
pub fn classify_refusal(code: &str) -> ErrorClass {
    match code {
        "account_hold"
        | "no_eligible_account"
        | "account_pool_exhausted"
        | "account_pool_reserve_limited"
        | "account_quota_unknown"
        | "account_selection_unavailable"
        | "routing_not_ready"
        | CATALOG_WITHDRAWN
        | SPEND_LIMIT_REACHED
        | "pin_generation_conflict"
        | "store_error"
        | "internal_error" => ErrorClass::Transient,
        AUTH_REQUIRED => ErrorClass::Auth,
        "admission_conflict"
        | "account_unservable"
        | "invalid_request"
        | "unknown_decision"
        | "unscoped_caller"
        | "account_selection_unsupported"
        | ACCOUNT_NOT_AUTHORIZED => ErrorClass::Permanent,
        // An unknown code is final until broca learns it (see the doc comment).
        _ => ErrorClass::Permanent,
    }
}

/// [`classify_refusal`], with routing's `detail` where it decides the class. `no_route` is final,
/// except when every route was full of running admissions (`detail.reason` `concurrency_full`):
/// that clears as they end, by `detail.reset_at_ms`, so it is a wait.
fn classify_routing_refusal(code: &str, detail: &Value) -> ErrorClass {
    if code == "no_route" && detail["reason"] == "concurrency_full" {
        return ErrorClass::Transient;
    }
    classify_refusal(code)
}

/// The pause that a refusal's `detail` asks for before the next try. Routing names it in seconds,
/// or in milliseconds while it starts.
fn asked_pause(detail: &Value) -> Option<Duration> {
    let seconds = detail["retry_after_s"].as_u64().map(Duration::from_secs);
    seconds.or_else(|| detail["retry_after_ms"].as_u64().map(Duration::from_millis))
}

#[derive(Deserialize)]
struct ErrorBodyView {
    code: String,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    detail: Option<Value>,
}

/// Read one `route.account_for` reply.
pub fn classify_account_for_reply(reply: Result<Vec<u8>, Vec<u8>>) -> AccountForOutcome {
    classify_account_for_reply_at(reply, receipt_time_ms())
}

fn receipt_time_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// A check a successful `route.account_for` result must pass. It returns the exclusive end of
/// the right to start in epoch milliseconds, or names a rejected field without its value.
type ApprovalCheck<'a> = dyn Fn(&Value) -> Result<u64, &'static str> + Sync + 'a;

fn account_for_body(params: &Value) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(&json!({ "method": ACCOUNT_FOR_OP, "params": params }))
}

/// [`classify_account_for_reply`] for an exchange whose successful `result` must pass `check`
/// first. Routing's refusal text is not logged.
fn checked_account_for_reply(
    reply: Result<Vec<u8>, Vec<u8>>,
    check: &ApprovalCheck<'_>,
) -> (AccountForOutcome, Option<u64>) {
    let admission_end = match &reply {
        Ok(body) => {
            match serde_json::from_slice::<Value>(body)
                .map_err(|_| "reply is not JSON")
                .and_then(|parsed| check(&parsed["result"]))
            {
                Ok(end) => Some(end),
                Err(why) => return (AccountForOutcome::Unreachable(why.to_owned()), None),
            }
        }
        Err(_) => None,
    };
    (
        classify_reply(reply, receipt_time_ms(), false, None),
        admission_end,
    )
}

fn classify_account_for_reply_at(
    reply: Result<Vec<u8>, Vec<u8>>,
    received_at_ms: u64,
) -> AccountForOutcome {
    classify_reply(reply, received_at_ms, true, None)
}

/// A selection can restrict which accounts may pay for the run. The grant must
/// answer that admission, not merely name a credential from the offered list.
struct DecisionGrant<'a> {
    admission: &'a str,
    decision: &'a str,
    moved: bool,
}

impl DecisionGrant<'_> {
    fn matches(&self, result: &Value) -> bool {
        // After a confirmed move Routing answers with the serving decision,
        // while the request still names the original selection.
        !self.admission.is_empty()
            && !self.decision.trim().is_empty()
            && result["admission"]["id"].as_str() == Some(self.admission)
            && result["reason"]["decision_id"]
                .as_str()
                .is_some_and(|id| !id.trim().is_empty() && (self.moved || id == self.decision))
    }
}

/// Reads a reply. `log_message` says whether routing's refusal text may be logged: a replayed
/// request's refusal may quote the private request it refused.
fn classify_reply(
    reply: Result<Vec<u8>, Vec<u8>>,
    received_at_ms: u64,
    log_message: bool,
    expected: Option<DecisionGrant<'_>>,
) -> AccountForOutcome {
    match reply {
        Ok(body) => {
            let parsed: Value = match serde_json::from_slice(&body) {
                Ok(parsed) => parsed,
                Err(error) => {
                    return AccountForOutcome::Unreachable(format!("reply is not JSON: {error}"))
                }
            };
            let result = &parsed["result"];
            if expected.is_some_and(|grant| !grant.matches(result)) {
                return AccountForOutcome::Unreachable(
                    "routing did not confirm the requested admission and decision".into(),
                );
            }
            let account_id = result["account"]["account_id"].as_str();
            let credential_id = result["account"]["credential_id"].as_str();
            match (account_id, credential_id) {
                (Some(account_id), Some(credential_id))
                    if !account_id.is_empty() && !credential_id.is_empty() =>
                {
                    let budget_hold = match serde_json::from_value(result["budget_hold"].clone()) {
                        Ok(hold) => hold,
                        Err(error) => {
                            tracing::warn!(target: "accounts", %error, "route.account_for returned an invalid budget hold");
                            None
                        }
                    };
                    let limits = match serde_json::from_value(result["limits"].clone()) {
                        Ok(limits) => limits,
                        Err(error) => {
                            tracing::warn!(target: "accounts", %error, "route.account_for returned invalid resolved limits");
                            None
                        }
                    };
                    AccountForOutcome::Chosen {
                        account_id: account_id.to_string(),
                        credential_id: credential_id.to_string(),
                        method: result["account"]["method"].as_str().map(str::to_owned),
                        decision_id: result["reason"]["decision_id"].as_str().map(str::to_string),
                        paid_credits: match result.get("paid_credits") {
                            Some(Value::Bool(paid)) => *paid,
                            None => false,
                            Some(_) => {
                                return AccountForOutcome::Unreachable(
                                    "routing returned an invalid paid_credits flag".into(),
                                )
                            }
                        },
                        service_tier_chosen: match &result["service_tier_chosen"] {
                            Value::Null => None,
                            Value::String(level) => Some(level.clone()),
                            // Kept as its JSON text, which is no level, so it is never taken
                            // for an omitted answer.
                            other => Some(other.to_string()),
                        },
                        budget_hold,
                        limits,
                    }
                }
                _ => AccountForOutcome::Unreachable(
                    "reply names no account_id and credential_id".to_string(),
                ),
            }
        }
        Err(body) => {
            let error: ErrorBodyView = match serde_json::from_slice(&body) {
                Ok(error) => error,
                Err(decode) => {
                    return AccountForOutcome::Unreachable(format!(
                        "error reply is not an error body: {decode}"
                    ))
                }
            };
            // The daemon's own answer for a route it couldn't serve, not routing's refusal.
            if is_message_plane_code(&error.code) {
                return AccountForOutcome::Unreachable(format!(
                    "the route answered {}, not routing",
                    error.code
                ));
            }
            reply_refusal::classify(error, received_at_ms, log_message)
        }
    }
}

/// The identities of one provider's candidate accounts in broca's vault listing, with the
/// vault's digest of that listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidates {
    pub view_digest: String,
    pub accounts: Vec<Candidate>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    pub account_id: String,
    pub credential_id: String,
}

/// Whether an API key belongs to `provider`, by routing's rule, so broca never offers routing a
/// key it must exclude: the key's `provider_ids` decide when it lists any; a key that lists none
/// belongs to a provider only when exactly one of the vendors it `serves` is a catalog provider
/// (`catalog_serves`), and then to that one.
pub fn key_belongs_to(
    row: &broca_subc::vault::ScopedCredential,
    provider: &str,
    catalog_serves: &dyn Fn(&str) -> bool,
) -> bool {
    if !row.provider_ids.is_empty() {
        return row.provider_ids.iter().any(|id| id == provider);
    }
    let served: std::collections::BTreeSet<&str> = row
        .serves
        .iter()
        .map(String::as_str)
        .filter(|vendor| catalog_serves(vendor))
        .collect();
    served.len() == 1 && served.contains(provider)
}

impl Candidates {
    /// Distinct provider accounts; one account may have several credential records.
    pub fn distinct_accounts(&self) -> usize {
        self.accounts
            .iter()
            .map(|candidate| candidate.account_id.as_str())
            .collect::<std::collections::BTreeSet<_>>()
            .len()
    }

    /// Only keys the runner can read and send with, and that belong to `provider` by routing's
    /// rule (see [`key_belongs_to`]), are eligible. When the vault has no account metadata,
    /// routing identifies the pool account by the public credential id.
    pub fn api_keys(
        listing: &ScopedList,
        provider: &str,
        catalog_serves: &dyn Fn(&str) -> bool,
    ) -> Self {
        let mut accounts: Vec<_> = listing
            .credentials
            .iter()
            .filter(|row| {
                row.state == "active"
                    && row.operations.iter().any(|op| op == "read")
                    && row.auth_method.as_deref() == Some("apikey")
                    && key_belongs_to(row, provider, catalog_serves)
            })
            .map(|row| Candidate {
                account_id: row.account_id.clone().unwrap_or_else(|| row.id.clone()),
                credential_id: row.id.clone(),
            })
            .collect();
        accounts.sort_by(|a, b| a.credential_id.cmp(&b.credential_id));
        Self {
            view_digest: listing.view.clone(),
            accounts,
        }
    }

    /// The company AI gateway keys of `listing` listed under the gateway's provider id, sorted
    /// by credential id. Like an API key, a gateway key that names no account is its own.
    pub fn gateway_keys(listing: &ScopedList, provider: &str) -> Self {
        let mut accounts: Vec<_> = listing
            .credentials
            .iter()
            .filter(|row| {
                is_readable_gateway(row) && row.provider_ids.iter().any(|id| id == provider)
            })
            .map(|row| Candidate {
                account_id: row.account_id.clone().unwrap_or_else(|| row.id.clone()),
                credential_id: row.id.clone(),
            })
            .collect();
        accounts.sort_by(|a, b| a.credential_id.cmp(&b.credential_id));
        Self {
            view_digest: listing.view.clone(),
            accounts,
        }
    }

    /// The rows of `listing` that are credentials of `method` for `provider` and name a
    /// provider account, sorted by credential id so identical listings give identical requests.
    ///
    /// Provider and method come only from the vault's metadata on each row: `provider_ids`
    /// must name `provider` and `auth_method` must be `method`. The credential id is an opaque
    /// record name and is never read for either, so `oauth:openai:x` whose metadata says
    /// anthropic/oauth is an anthropic candidate. A row missing either field is unmapped and
    /// never a candidate (see [`unmapped_field`]).
    pub fn from_listing(listing: &ScopedList, method: AuthMethod, provider: &str) -> Self {
        let mut accounts: Vec<Candidate> = listing
            .credentials
            .iter()
            .filter(|row| {
                unmapped_field(row).is_none()
                    && row.auth_method.as_deref() == Some(method.as_token())
                    && row.provider_ids.iter().any(|id| id == provider)
            })
            .filter_map(|row| {
                row.account_id.as_ref().map(|account_id| Candidate {
                    account_id: account_id.clone(),
                    credential_id: row.id.clone(),
                })
            })
            .collect();
        accounts.sort_by(|a, b| a.credential_id.cmp(&b.credential_id));
        Self {
            view_digest: listing.view.clone(),
            accounts,
        }
    }

    /// The one row of `listing` a caller pinned by its credential id, if it is a credential of
    /// `method`. The id names the row exactly, so its provider metadata is not consulted: a
    /// pinned key may be listed under another provider id that serves the same models.
    pub fn pinned(listing: &ScopedList, method: AuthMethod, credential_id: &str) -> Self {
        let accounts = listing
            .credentials
            .iter()
            .filter(|row| {
                row.id == credential_id
                    && row.state == "active"
                    && row.auth_method.as_deref() == Some(method.as_token())
            })
            .filter_map(|row| {
                let account_id = match method {
                    AuthMethod::ApiKey | AuthMethod::Gateway => {
                        Some(row.account_id.clone().unwrap_or_else(|| row.id.clone()))
                    }
                    AuthMethod::Oauth | AuthMethod::Antigravity | AuthMethod::Chatgpt => {
                        row.account_id.clone()
                    }
                }?;
                Some(Candidate {
                    account_id,
                    credential_id: row.id.clone(),
                })
            })
            .collect();
        Self {
            view_digest: listing.view.clone(),
            accounts,
        }
    }

    /// Whether the exact account and credential pair is in this listing.
    pub fn offers(&self, account_id: &str, credential_id: &str) -> bool {
        self.offers_matching(account_id, credential_id, str::eq)
    }

    fn offers_for_method(&self, account_id: &str, credential_id: &str, method: AuthMethod) -> bool {
        if method == AuthMethod::Oauth {
            self.offers_matching(
                account_id,
                credential_id,
                broca_records::account_identity::same_account,
            )
        } else {
            self.offers(account_id, credential_id)
        }
    }

    fn offers_matching(
        &self,
        account_id: &str,
        credential_id: &str,
        matches: impl Fn(&str, &str) -> bool,
    ) -> bool {
        self.accounts.iter().any(|candidate| {
            candidate.credential_id == credential_id && matches(&candidate.account_id, account_id)
        })
    }
}

pub(crate) fn is_readable_gateway(row: &ScopedCredential) -> bool {
    row.state == "active"
        && row.operations.iter().any(|op| op == "read")
        && row.auth_method.as_deref() == Some(AuthMethod::Gateway.as_token())
}

/// Which account-selection metadata a listed credential lacks, or `None` when it has both
/// provider ids and a recognized authentication method.
/// `auth_method` is derived by the vault for every LLM credential; `provider_ids` is set by the
/// operator. A credential without either cannot be matched to a provider and method without
/// guessing from its id, so it is not offered for subscription account selection. API-key
/// pools use [`Candidates::api_keys`], which permits legacy provider-unmapped rows.
pub fn unmapped_field(row: &ScopedCredential) -> Option<&'static str> {
    if row
        .auth_method
        .as_deref()
        .is_some_and(|method| AuthMethod::from_token(method).is_none())
    {
        return Some(if row.provider_ids.is_empty() {
            "provider_ids and recognized auth_method"
        } else {
            "recognized auth_method"
        });
    }
    match (row.provider_ids.is_empty(), row.auth_method.is_none()) {
        (false, false) => None,
        (true, false) => Some("provider_ids"),
        (false, true) => Some("auth_method"),
        (true, true) => Some("provider_ids and auth_method"),
    }
}

// Cursor's vault record is read only by insula for quota; no broca model route uses it
// for authentication. Unknown or absent adapters remain in scope.
const NON_MODEL_REFRESH_ADAPTERS: &[&str] = &["cursor"];

/// The vault category every model credential carries. broca's model grant is a category grant
/// on it; every other row broca lists reached it through an exact grant.
const MODEL_CATEGORY: &str = "llm-provider";

pub fn metadata_in_chooser_scope(row: &ScopedCredential) -> bool {
    // Only model credentials are judged for routing metadata. broca's grants also list
    // non-model records, such as the session store's deployment key, which have no
    // category and no auth_method. The row's `type` can't tell them apart: the vault derives it
    // from the id's prefix and reports "unknown" for such records.
    row.categories.iter().any(|category| category == MODEL_CATEGORY)
    // API-key pool candidates can lack provider ids, so this subscription metadata check
    // must not mark a loadable, provider-unmapped key as ineligible for routing.
        && row.auth_method
        .as_deref()
        .and_then(AuthMethod::from_token)
        .map(AuthMethod::is_subscription)
        .unwrap_or(true)
        && !row
            .refresh_adapter
            .as_deref()
            .is_some_and(|adapter| NON_MODEL_REFRESH_ADAPTERS.contains(&adapter))
}

/// The in-scope credentials of the latest vault listing that are unmapped (see [`unmapped_field`]),
/// with the field each lacks. Each id is warned about once when it becomes unmapped, never per
/// admission; one that gains its metadata leaves the set and is warned about again only if it
/// loses it again.
#[derive(Debug, Default)]
pub struct UnmappedCredentials {
    ids: Mutex<BTreeMap<String, &'static str>>,
}

impl UnmappedCredentials {
    /// Replace the record with what `listing` shows, warning once for each id newly unmapped.
    pub fn observe(&self, listing: &ScopedList) {
        let current: BTreeMap<String, &'static str> = listing
            .credentials
            .iter()
            .filter(|row| metadata_in_chooser_scope(row))
            .filter_map(|row| unmapped_field(row).map(|missing| (row.id.clone(), missing)))
            .collect();
        let mut known = self.ids.lock().unwrap();
        for (id, missing) in &current {
            if !known.contains_key(id) {
                tracing::warn!(
                    target: "accounts",
                    credential_id = %id,
                    missing = %missing,
                    "vault credential has incomplete metadata, so it is never offered for account selection until the vault lists it with both",
                )
            }
        }
        *known = current;
    }

    /// How many credentials of the latest listing are unmapped.
    pub fn count(&self) -> usize {
        self.ids.lock().unwrap().len()
    }

    pub fn snapshot(&self) -> BTreeMap<String, &'static str> {
        self.ids.lock().unwrap().clone()
    }
}

/// The admission id a run is known by in routing. It is the run id, which is itself derived
/// from the session and the caller's `send_id` when the send carries one, so a genuine retry of
/// the same send (after a crash between asking routing and writing `RunStarted`, say) presents
/// the same admission and routing replays the decision it already made. A send with no
/// `send_id` gets a run id minted for that send alone, so its admission id is unique too.
pub fn admission_id(run_id: &str) -> String {
    run_id.to_string()
}

/// The `conversation_key` routing keeps account affinity under: one per broca session, spelled
/// with the session digest that also names the session's log file rather than with the session's
/// project path, so the path is never sent to routing.
pub fn conversation_key(session: &BindIdentity) -> String {
    format!(
        "broca-session:{}",
        broca_core::session_refs::session_addr(session)
    )
}

/// One admission's request to routing.
pub struct AccountForRequest<'a> {
    pub account_route: Option<&'a broca_protocol::request::AccountRoute>,
    pub decision_id: Option<&'a str>,
    pub service_tier: Option<&'a str>,
    pub pool: Option<&'a str>,
    pub credential_id: Option<&'a str>,
    pub provider: &'a str,
    pub model: &'a str,
    pub conversation_key: &'a str,
    pub admission_id: &'a str,
    /// The serialized size of the episode's new input. Marked estimated: it does not count the
    /// history a later episode renders before it.
    pub initial_input_bytes: u64,
    pub candidates: &'a Candidates,
    pub hold_cap: AccountHoldCap,
    /// The run is a head's turn (see `RunRequest::head_turn`). Sent only to a router that
    /// declares `account_head_turn`; [`RoutingClient::account_for`] drops it otherwise.
    pub head_turn: bool,
    /// The credential a session that moved here last ran on, on its first run here (see
    /// [`ChoiceInputs::warm_credential`]). Sent only to a router that declares
    /// `account_warm_credential`; [`RoutingClient::account_for`] drops it otherwise.
    pub warm_credential: Option<&'a str>,
}

static HOLD_CAP_UNKNOWN: AtomicU64 = AtomicU64::new(0);

/// Admissions offered no hold time because their previous account's evidence was not loaded.
pub fn account_limit_hold_cap_unknown() -> u64 {
    HOLD_CAP_UNKNOWN.load(Ordering::Relaxed)
}

/// Routing's wait allowance and whether its zero is due only to unloaded cache evidence.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AccountHoldCap {
    pub max_s: u64,
    pub evidence_unknown: bool,
}

/// Bound routing's hold by the previous episode's frozen account and cache policy, not the
/// account or cache policy the new episode might choose. The lookup must never load history.
/// Its outer `None` means unloaded; `Some(None)` proves no accepted send on that account.
pub fn account_hold_cap(
    setting: broca_core::SameAccountWait,
    previous: Option<&broca_records::record::RunConfig>,
    now_ms: u64,
    accepted: impl FnOnce(&str) -> Option<Option<u64>>,
) -> AccountHoldCap {
    if !setting.enabled() {
        return AccountHoldCap::default();
    }
    let Some((previous, account)) = previous.and_then(|config| {
        config
            .auth_selection
            .as_ref()?
            .account_ref
            .as_deref()
            .map(|account| (config, account))
    }) else {
        return AccountHoldCap::default();
    };
    let Some(sent) = accepted(account) else {
        return AccountHoldCap {
            max_s: 0,
            evidence_unknown: true,
        };
    };
    let cache_s = broca_core::session_account_cache_expiry_ms(sent, &previous.frozen_render_config)
        .unwrap_or(now_ms)
        .saturating_sub(now_ms)
        / 1000;
    let max_s = match setting {
        broca_core::SameAccountWait::Minutes(minutes) => cache_s.min(minutes.saturating_mul(60)),
        broca_core::SameAccountWait::Max => cache_s,
    };
    AccountHoldCap {
        max_s,
        evidence_unknown: false,
    }
}

/// The provider and model names `route.account_for` gives routing: the account route's when the
/// run has one, else the run's own `provider` and `model`.
fn admitted_names<'a>(
    account_route: Option<&'a broca_protocol::request::AccountRoute>,
    provider: &'a str,
    model: &'a str,
) -> (&'a str, &'a str) {
    account_route.map_or((provider, model), |route| {
        (route.provider.as_str(), route.model.as_str())
    })
}

/// The `route.account_for` params, in routing's field names.
pub fn account_for_params(request: &AccountForRequest<'_>) -> Value {
    let (provider, model) = admitted_names(request.account_route, request.provider, request.model);
    let mut params = json!({
        "provider": provider,
        "model": model,
        "affinity_model": model,
        "conversation_key": request.conversation_key,
        "caller": { "runner": RUNNER },
        "admission_id": request.admission_id,
        "mode": "admit",
        "initial_input_bytes": request.initial_input_bytes,
        "initial_input_estimated": true,
        "hold_wait_max_s": request.hold_cap.max_s,
        "candidates": {
            "view_digest": request.candidates.view_digest,
            "accounts": request
                .candidates
                .accounts
                .iter()
                .map(|candidate| json!({
                    "account_id": candidate.account_id,
                    "credential_id": candidate.credential_id,
                }))
                .collect::<Vec<_>>(),
        },
    });
    if let Some(decision_id) = request.decision_id {
        params["decision_id"] = decision_id.into();
    }
    if let Some(tier) = request.service_tier {
        params["service_tier"] = tier.into();
    }
    if let Some(pool) = request.pool {
        params["pool"] = pool.into();
    }
    if let Some(credential_id) = request.credential_id {
        params["requested_account"] = json!({"credential_id":credential_id});
    }
    if request.head_turn {
        params["head_turn"] = true.into();
    }
    if let Some(credential_id) = request.warm_credential {
        params["warm_credential"] = credential_id.into();
    }
    params
}

// ------------------------------------------------------------------------------------------
// The client
// ------------------------------------------------------------------------------------------

/// broca's client of the routing module.
#[derive(Clone)]
pub struct RoutingClient {
    transport: Arc<dyn RoutingTransport>,
    counters: Arc<Counters>,
    config: AccountSelectionConfig,
    /// Where observations are also published as route facts, once the bus link is set up.
    route_facts: std::sync::OnceLock<Arc<dyn crate::route_facts::RouteFactPublisher>>,
    /// Where a run's end stored its `run_finished` route fact, settled once routing has it.
    route_fact_outbox: std::sync::OnceLock<Arc<dyn crate::route_facts::RouteFactOutbox>>,
    new_ids: Arc<NewAdmissionIds>,
    asks_for: AsksFor,
    /// This runner's own trust in its model list, once it stops work whose list isn't trusted.
    list_trust: OnceLock<Arc<CatalogTrustReader>>,
}

/// Only a chat turn can wait for spending approval. A side question also checks that
/// routing returned the service level of the request it was forked from.
#[derive(Clone, Copy, PartialEq, Eq)]
enum AccountCall {
    Turn,
    TurnRefusingSpendLimit,
    Completion,
    Fork,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AdmissionCardPolicy {
    Unchanged,
    PreferNever,
    RequireNever,
    NeverWhenDeclared,
}

enum AdmissionOptionsError {
    Deadline,
    CardSupportUnconfirmed(CapabilitySupport),
}

/// One `route.account_for` exchange, with what the caller needs beyond its outcome.
struct Admission {
    admission_end: Option<u64>,
    outcome: AccountForOutcome,
    /// The exact params sent, after negotiation, only for an ordinary admission that routing
    /// refused at a spending limit, so the run's pause can keep them. They are moved, never
    /// copied or encoded again, and only then.
    refused_params: Option<Box<Value>>,
    /// The run named a service level, and routing's description couldn't be read, so nobody
    /// knows whether routing would approve that level.
    tier_unnegotiated: bool,
}

impl From<AccountForOutcome> for Admission {
    fn from(outcome: AccountForOutcome) -> Self {
        Self {
            admission_end: None,
            outcome,
            refused_params: None,
            tier_unnegotiated: false,
        }
    }
}

/// An answered refusal is distinct from an unavailable route. Classifier admission must
/// preserve the router's code rather than turning every failure into a retryable outage.
#[derive(Clone, Debug)]
pub enum RoutingCallError {
    Refused {
        code: String,
        message: String,
        detail: Value,
    },
    Unavailable(String),
    /// A response or locally constructed request violates the routing contract.
    Invalid(String),
}

impl RoutingClient {
    /// Use the session's tool-plane consumer for account selection under its daemon scope.
    /// An unscoped session keeps the process-wide management transport unchanged.
    pub fn for_session(
        &self,
        plane: &Arc<broca_subc::SubcToolPlane>,
        bind: &BindIdentity,
        scope: Option<&SessionScope>,
    ) -> Cow<'_, Self> {
        self.with_session_transport(plane, bind, scope, false)
    }

    /// A fork never opens the parent session's actor. It borrows that session's route pool if
    /// one exists; otherwise its scoped channel is leased to this exchange alone.
    pub fn for_fork(
        &self,
        plane: &Arc<broca_subc::SubcToolPlane>,
        bind: &BindIdentity,
        scope: Option<&SessionScope>,
    ) -> Cow<'_, Self> {
        self.with_session_transport(plane, bind, scope, true)
    }

    fn with_session_transport(
        &self,
        plane: &Arc<broca_subc::SubcToolPlane>,
        bind: &BindIdentity,
        scope: Option<&SessionScope>,
        existing_pool_only: bool,
    ) -> Cow<'_, Self> {
        match scope.and_then(|scope| {
            self.transport
                .for_scope(plane, bind, scope, existing_pool_only)
        }) {
            Some(transport) => Cow::Owned(Self {
                transport,
                ..self.clone()
            }),
            None => Cow::Borrowed(self),
        }
    }

    /// Extend an existing account pin without selecting a different account. The caller
    /// retains the request until its answer is durable so a transport retry reuses its id.
    pub async fn renew_account(
        &self,
        request: &cortexkit_role_routing::account::AccountForRequest,
        capabilities: &[String],
    ) -> Result<cortexkit_role_routing::account::AccountForAnswer, RoutingCallError> {
        use cortexkit_role_routing::account::{parse_account_for_request_serving, AccountMode};
        if request.mode() != AccountMode::Renew || request.expected_pin.is_none() {
            return Err(RoutingCallError::Invalid(
                "renewal requires mode renew and expected_pin".into(),
            ));
        }
        parse_account_for_request_serving(
            &serde_json::to_value(request)
                .map_err(|error| RoutingCallError::Invalid(error.to_string()))?,
            capabilities,
        )
        .map_err(|error| RoutingCallError::Invalid(format!("invalid renewal: {error:?}")))?;
        self.classifier_rpc("route.account_for", request).await
    }

    /// A replay or a reopened route can reach another router. It must not get a request
    /// asking for no card unless it understands that choice. Never retry by dropping it.
    async fn request_with_card_policy(&self, body: Vec<u8>, needs_policy: bool) -> RoutingReply {
        if !needs_policy {
            return self.transport.request(body).await;
        }
        self.transport
            .request_where_declared(
                body,
                &[cortexkit_role_routing::capabilities::ACCOUNT_FOR_CARD],
                &std::sync::atomic::AtomicBool::new(false),
            )
            .await
            .unwrap_or_else(|| Err("routing no longer declares account_for_card".into()))
    }

    /// Typed classifier operations share the LLM account client's transport and deadlines.
    pub async fn classifier_rpc<T: serde::de::DeserializeOwned>(
        &self,
        method: &str,
        params: &impl serde::Serialize,
    ) -> Result<T, RoutingCallError> {
        let rpc = json!({"method": method, "params": params});
        let needs_policy = method == ACCOUNT_FOR_OP && rpc["params"].get("card").is_some();
        let body = serde_json::to_vec(&rpc)
            .map_err(|error| RoutingCallError::Invalid(error.to_string()))?;
        let reply = tokio::time::timeout(
            ADMISSION_BUDGET,
            self.request_with_card_policy(body, needs_policy),
        )
        .await
        .map_err(|_| RoutingCallError::Unavailable("routing timed out".into()))?
        .map_err(RoutingCallError::Unavailable)?;
        match reply {
            Ok(body) => {
                #[derive(serde::Deserialize)]
                struct Response<T> {
                    result: T,
                }
                serde_json::from_slice::<Response<T>>(&body)
                    .map(|answer| answer.result)
                    .map_err(|error| {
                        RoutingCallError::Invalid(format!("routing answer did not decode: {error}"))
                    })
            }
            Err(body) => {
                #[derive(serde::Deserialize)]
                struct Refused {
                    code: String,
                    #[serde(default)]
                    message: String,
                    #[serde(default)]
                    detail: Value,
                }
                let error: Refused = serde_json::from_slice(&body).map_err(|error| {
                    RoutingCallError::Invalid(format!("routing refusal did not decode: {error}"))
                })?;
                Err(RoutingCallError::Refused {
                    code: error.code,
                    message: error.message,
                    detail: error.detail,
                })
            }
        }
    }

    pub async fn classifier_describe(
        &self,
    ) -> Result<cortexkit_role_routing::describe::RoleDescribe, RoutingCallError> {
        let describe = self.classifier_rpc("role.describe", &json!({})).await?;
        cortexkit_role_routing::describe::check_describe(&describe)
            .map_err(|error| RoutingCallError::Invalid(error.to_string()))?;
        Ok(describe)
    }

    pub async fn classifier_select(
        &self,
        request: &cortexkit_role_routing::select::SelectRequest,
    ) -> Result<cortexkit_role_routing::select::SelectAnswer, RoutingCallError> {
        let answer = self.classifier_rpc("route.select", request).await?;
        cortexkit_role_routing::select::check_answer(request, &answer)
            .map_err(|error| RoutingCallError::Invalid(error.to_string()))?;
        Ok(answer)
    }

    pub async fn classifier_report(
        &self,
        request: &cortexkit_role_routing::report::ReportRequest,
        capabilities: &[String],
    ) -> Result<cortexkit_role_routing::report::ReportAnswer, RoutingCallError> {
        cortexkit_role_routing::report::parse_report_request_serving(
            &serde_json::to_value(request)
                .map_err(|error| RoutingCallError::Invalid(error.to_string()))?,
            capabilities,
        )
        .map_err(|error| RoutingCallError::Invalid(format!("invalid routing report: {error:?}")))?;
        let answer: cortexkit_role_routing::report::ReportAnswer =
            self.classifier_rpc("route.report", request).await?;
        if answer.decision_id != request.decision_id || answer.outcome != request.outcome {
            return Err(RoutingCallError::Invalid(
                "routing acknowledged a different decision or report outcome".into(),
            ));
        }
        Ok(answer)
    }

    pub fn new(transport: Arc<dyn RoutingTransport>, config: AccountSelectionConfig) -> Self {
        Self {
            transport,
            counters: Arc::new(Counters::default()),
            config,
            route_facts: std::sync::OnceLock::new(),
            route_fact_outbox: std::sync::OnceLock::new(),
            new_ids: Arc::default(),
            asks_for: AsksFor::default(),
            list_trust: OnceLock::new(),
        }
    }

    /// From now on routing's `catalog_withdrawn` counts like a withdrawal this runner finds itself,
    /// and makes `trust` read its record again.
    pub fn follow_list_trust(&self, trust: Arc<CatalogTrustReader>) {
        let _ = self.list_trust.set(trust);
    }

    /// Whether routing refused with `code` because its model list is withdrawn, for a client that
    /// follows this runner's own trust. Routing can know that before this runner does, so the
    /// runner's last answer isn't used again. It says nothing about the runner's own record, so
    /// it isn't remembered as a withdrawal.
    fn refused_for_list(&self, code: &str) -> bool {
        let Some(trust) = self.list_trust.get().filter(|_| code == CATALOG_WITHDRAWN) else {
            return false;
        };
        trust.forget_result();
        true
    }

    /// System One uses the same withdrawal decision as ordinary account admission, but
    /// reports it in the vocabulary of the operation that asked for routing.
    pub(crate) fn system_one_list_block(&self, error: &RoutingCallError) -> Option<String> {
        match error {
            RoutingCallError::Refused { code, .. } if self.refused_for_list(code) => {
                Some(crate::catalog_trust::next_request_withdrawn(None).message)
            }
            _ => None,
        }
    }

    /// Also publish each observation as a route fact through `publisher` (see `route_facts`).
    pub fn set_route_facts(&self, publisher: Arc<dyn crate::route_facts::RouteFactPublisher>) {
        let _ = self.route_facts.set(publisher);
    }

    /// Settle in `outbox` the stored copy of each `run_finished` report routing receives.
    pub fn set_route_fact_outbox(&self, outbox: Arc<dyn crate::route_facts::RouteFactOutbox>) {
        let _ = self.route_fact_outbox.set(outbox);
    }

    /// Routing has `params`: when it is a run's end, its stored copy is not sent again.
    async fn delivered(&self, params: &Value) {
        let (Some(outbox), Some(fact_id)) = (
            self.route_fact_outbox.get(),
            params
                .get("event_id")
                .and_then(Value::as_str)
                .filter(|_| params["kind"] == "run_finished"),
        ) else {
            return;
        };
        let outbox = Arc::clone(outbox);
        let fact_id = fact_id.to_owned();
        let _ = tokio::task::spawn_blocking(move || outbox.settle(&fact_id)).await;
    }

    pub fn counters(&self) -> Arc<Counters> {
        Arc::clone(&self.counters)
    }

    pub fn config(&self) -> &AccountSelectionConfig {
        &self.config
    }

    /// Read an optional routing group without treating discovery failure as absence.
    pub async fn capability(&self, name: &str) -> crate::routing_capabilities::CapabilitySupport {
        self.transport.capability(name).await
    }

    /// Ask routing for an account, giving up at `deadline`.
    pub async fn account_for(
        &self,
        params: Value,
        deadline: tokio::time::Instant,
    ) -> AccountForOutcome {
        self.account_for_inner(params, deadline, AccountCall::Turn)
            .await
            .outcome
    }

    /// Admit a frozen account pin without discarding a chosen account on a tier mismatch.
    /// The fork caller must compare the choice and release even a mismatched admission.
    pub async fn account_for_pinned(
        &self,
        params: Value,
        deadline: tokio::time::Instant,
    ) -> AccountForOutcome {
        self.account_for_inner(params, deadline, AccountCall::Fork)
            .await
            .outcome
    }

    /// The outcome of a routing request that got no reply: the run's scope ended, when that is
    /// why the routing route could not open, or routing unreachable.
    fn no_reply(&self, cause: String) -> AccountForOutcome {
        match self.transport.ended_scope() {
            Some(code) => AccountForOutcome::ScopeEnded { code },
            None => AccountForOutcome::Unreachable(cause),
        }
    }

    /// Asks routing after negotiating the optional members it declares.
    async fn account_for_inner(
        &self,
        mut params: Value,
        deadline: tokio::time::Instant,
        call: AccountCall,
    ) -> Admission {
        let pinned = call == AccountCall::Fork;
        // A plain turn that names no level must not gain a discovery RPC for it.
        // One that names a level never goes out without it: routing would admit the run at
        // Standard while its request asked the provider for the named level.
        if let Some(asked) = tier::asked(&params).filter(|_| !pinned) {
            let outcome =
                match tokio::time::timeout_at(deadline, self.transport.service_tier_supported())
                    .await
                {
                    Ok(Ok(true)) => None,
                    Ok(Ok(false)) => {
                        return AccountForOutcome::TierRefused(TierRefusal::Unsupported {
                            asked: asked.to_owned(),
                        })
                        .into()
                    }
                    Ok(Err(error)) => Some(self.no_reply(error)),
                    Err(_) => Some(AccountForOutcome::NoDecisionWithinBudget),
                };
            if let Some(outcome) = outcome {
                return Admission {
                    tier_unnegotiated: true,
                    ..outcome.into()
                };
            }
        }
        let card = match call {
            AccountCall::Turn => AdmissionCardPolicy::Unchanged,
            AccountCall::TurnRefusingSpendLimit => AdmissionCardPolicy::NeverWhenDeclared,
            _ => AdmissionCardPolicy::PreferNever,
        };
        if let Some(negotiate) = self.negotiate_admission_options(&mut params, card, deadline) {
            if negotiate.await.is_err() {
                return AccountForOutcome::NoDecisionWithinBudget.into();
            }
        }
        let (outcome, admission_end) = self.send_account_for(&params, deadline, pinned, None).await;
        // Only a chat can wait for approval and replay the admission. A completion
        // returns the refusal to its caller, even on a router without card policy.
        let refused_at_spend_limit = call == AccountCall::Turn
            && matches!(&outcome, AccountForOutcome::Refused(refusal)
                if refusal.routing_code == SPEND_LIMIT_REACHED);
        Admission {
            admission_end,
            refused_params: refused_at_spend_limit.then(|| Box::new(params)),
            ..outcome.into()
        }
    }

    /// Sends `params` exactly as given, after any negotiation, and reads the answer: the same
    /// deadline, reply parsing and service level check for every admission. With
    /// `caller_checks_tier` the chosen level is returned unchecked, for a caller that compares it
    /// itself. `approval_check`, when given, must accept the `result` of a successful reply, or
    /// the reply is unusable; such an exchange also keeps routing's refusal text out of the log,
    /// since it may quote the request. Only a checked grant carries its admission end.
    async fn send_account_for(
        &self,
        params: &Value,
        deadline: tokio::time::Instant,
        caller_checks_tier: bool,
        approval_check: Option<&ApprovalCheck<'_>>,
    ) -> (AccountForOutcome, Option<u64>) {
        let body = match account_for_body(params) {
            Ok(body) => body,
            Err(error) => {
                return (
                    AccountForOutcome::Unreachable(format!("encode request: {error}")),
                    None,
                )
            }
        };
        let started = std::time::Instant::now();
        let question = self
            .unstarted_question()
            .zip(params["admission_id"].as_str());
        let request = async {
            if let Some((question, id)) = question {
                question.asking(id, deadline);
            }
            self.request_with_card_policy(body, params.get("card").is_some())
                .await
        };
        let (mut outcome, admission_end) = match tokio::time::timeout_at(deadline, request).await {
            Err(_) => (AccountForOutcome::NoDecisionWithinBudget, None),
            Ok(Err(cause)) => {
                let outcome = self.no_reply(cause);
                if let (AccountForOutcome::ScopeEnded { .. }, Some((question, id))) =
                    (&outcome, question)
                {
                    question.forget(id);
                }
                (outcome, None)
            }
            Ok(Ok(reply)) => {
                let (outcome, admission_end) = match approval_check {
                    None => {
                        let grant = params["decision_id"]
                            .as_str()
                            .map(|decision| DecisionGrant {
                                admission: params["admission_id"].as_str().unwrap_or_default(),
                                decision,
                                moved: matches!(
                                    self.asks_for,
                                    AsksFor::Started { moved: true, .. }
                                ),
                            });
                        if let Some(grant) = grant
                            .as_ref()
                            .filter(|_| matches!(self.asks_for, AsksFor::Unstarted { .. }))
                        {
                            let check = |result: &Value| {
                                if !grant.matches(result) {
                                    return Err("routing did not confirm the requested admission and decision");
                                }
                                result["pin"]["admission_valid_until_ms"]
                                    .as_u64()
                                    .filter(|end| receipt_time_ms() < *end)
                                    .ok_or("routing gave no current right to start this run")
                            };
                            checked_account_for_reply(reply, &check)
                        } else {
                            (classify_reply(reply, receipt_time_ms(), true, grant), None)
                        }
                    }
                    Some(check) => checked_account_for_reply(reply, check),
                };
                // A chosen account can still be refused by the tier check below.
                if let Some((question, _)) = question {
                    question.answered(&outcome);
                }
                (outcome, admission_end)
            }
        };
        if matches!(&outcome, AccountForOutcome::Refused(refusal)
            if self.refused_for_list(&refusal.routing_code))
        {
            outcome = AccountForOutcome::CatalogWithdrawn;
        }
        if matches!(&outcome, AccountForOutcome::Refused(r)
            if r.routing_code == SPEND_LIMIT_REACHED && r.routing_detail.is_none())
        {
            // Use the ID sent to routing, never a value from the malformed reply.
            tracing::warn!(
                target: "accounts",
                routing = self.config().routing_module.as_deref().unwrap_or(cortexkit_role_routing::PROVIDES),
                admission_id = params["admission_id"].as_str(),
                "routing returned invalid spending limit details"
            );
        }
        if let AccountForOutcome::Chosen {
            service_tier_chosen,
            ..
        } = &mut outcome
        {
            if !caller_checks_tier {
                if let Err(refusal) = tier::check_answer(params, service_tier_chosen.as_deref()) {
                    outcome = AccountForOutcome::TierRefused(refusal);
                } else if tier::asked(params).is_none() {
                    *service_tier_chosen = None;
                }
            }
        }
        // Routing records no time of its own for this call, and every send waits on it, so the
        // round trip as broca sees it is logged per call: it decides whether the call can stay
        // ahead of the rest of admission or has to run beside it.
        tracing::info!(
            target: "accounts",
            refusal_hint = outcome.refusal_hint(params),
            elapsed_us = started.elapsed().as_micros(),
            outcome = %outcome.kind(),
            "route.account_for round trip",
        );
        let admission_end =
            admission_end.filter(|_| matches!(outcome, AccountForOutcome::Chosen { .. }));
        (outcome, admission_end)
    }

    /// Read one frozen account's quota over the same transport as account selection. Each warm
    /// decision gets a fresh deadline with the same time budget used to select an account when
    /// accepting a send and freezing its configuration.
    pub async fn account_status(
        &self,
        provider: &str,
        account_id: &str,
        deadline: tokio::time::Instant,
    ) -> crate::keep_warm_quota::StatusOutcome {
        use crate::keep_warm_quota::{classify_status_transport, StatusOutcome, ACCOUNT_STATUS_OP};
        let body = serde_json::to_vec(&json!({ "method": ACCOUNT_STATUS_OP, "params": { "provider": provider, "account_id": account_id } })).expect("string-only account status query encodes");
        match tokio::time::timeout_at(deadline, self.transport.request(body)).await {
            Ok(reply) => classify_status_transport(reply),
            Err(_) => StatusOutcome::Unavailable {
                cause: format!(
                    "no reply within the {} ms routing budget",
                    ADMISSION_BUDGET.as_millis()
                ),
            },
        }
    }

    /// Send one report once. A run's stored end stays pending until delivery; other observations
    /// are not retried.
    pub async fn observe(&self, params: Value) {
        self.offer(params, &mut false).await;
    }

    /// An admission for the returning model must not race an unacknowledged finish.
    /// Bus publication alone does not say that routing has processed the finish.
    pub async fn observe_model_placement_finished(&self, params: Value) -> bool {
        let body = json!({"method": ACCOUNT_OBSERVE_OP, "params": &params})
            .to_string()
            .into_bytes();
        let answered = matches!(
            tokio::time::timeout(OBSERVE_BUDGET, self.transport.request(body)).await,
            Ok(Ok(Ok(_)))
        );
        self.publish_route_fact(ACCOUNT_OBSERVE_OP, &params).await;
        if answered {
            self.counters.bump("observe_sent");
        } else {
            self.counters.bump("observe_failed");
        }
        answered
    }

    /// Send one report, and again while routing can't take it yet, until [`OBSERVE_AGAIN_FOR`] after
    /// `refused_since`: from then on each report is offered once, so that they don't pile up. For
    /// a task of its own: the reports after this one wait behind it, so routing gets a run's
    /// reports in their order.
    async fn observe_until_taken(
        &self,
        params: Value,
        refused_since: &mut Option<tokio::time::Instant>,
    ) {
        let mut published = false;
        let mut wait = Duration::from_secs(1);
        while let Some(refused) = self.offer(params.clone(), &mut published).await {
            let since = *refused_since.get_or_insert_with(tokio::time::Instant::now);
            wait = wait.max(refused.wait).min(OBSERVE_AGAIN_MAX_WAIT);
            if since.elapsed() + wait > OBSERVE_AGAIN_FOR {
                if !published {
                    tracing::warn!(
                        target: "accounts",
                        kind = %params["kind"].as_str().unwrap_or("?"),
                        code = %refused.code,
                        "account report was not delivered: routing can't take it",
                    );
                }
                return;
            }
            tokio::time::sleep(wait).await;
            wait *= 2;
        }
        *refused_since = None;
    }

    /// Offer one report to routing. Capability discovery, bus publish and the direct call have
    /// separate budgets so a slow bus publish does not shorten the direct fallback. `published`
    /// says whether the bus has the report already, and is set once it does. Returns routing's
    /// refusal when it can't take reports yet.
    async fn offer(&self, params: Value, published: &mut bool) -> Option<NotYet> {
        let deadline = tokio::time::Instant::now() + OBSERVE_BUDGET;
        if params["kind"] == "transient_backoff"
            || params["kind"] == "credential_refused"
            || params["kind"] == MODEL_RETIRED
        {
            match tokio::time::timeout_at(deadline, self.transport.observe_backoff_supported())
                .await
            {
                Ok(Ok(true)) => {}
                Ok(Ok(false)) => return None,
                failed => {
                    self.counters.bump("observe_failed");
                    tracing::warn!(target: "accounts", ?failed, "cannot discover routing's observe_backoff group; backoff report dropped");
                    return None;
                }
            }
        }
        let mut params = params;
        if params.get("attempt_outcome").is_some()
            && tokio::time::timeout_at(
                deadline,
                self.capability(cortexkit_role_routing::capabilities::ACCOUNT_OBSERVE_SUCCESS),
            )
            .await
                != Ok(crate::routing_capabilities::CapabilitySupport::Declared)
        {
            // A router that doesn't declare the group refuses the member by name, and an
            // unknown description is not a declaration: the attempt goes out without it.
            if let Some(object) = params.as_object_mut() {
                object.remove("attempt_outcome");
            }
        }
        if params["kind"] == "credential_refused" {
            match tokio::time::timeout_at(
                deadline,
                self.transport.observe_credential_refused_supported(),
            )
            .await
            {
                Ok(Ok(true)) => {}
                Ok(Ok(false)) => return None,
                failed => {
                    self.counters.bump("observe_failed");
                    tracing::warn!(target: "accounts", ?failed, "cannot discover routing's observe_credential_refused group; credential report dropped");
                    return None;
                }
            }
        }
        if params["kind"] == MODEL_RETIRED {
            // Only a positive declaration lets the report out: a router that doesn't declare
            // the group, or whose description can't be read in time, gets nothing.
            match tokio::time::timeout_at(
                deadline,
                self.capability(cortexkit_role_routing::capabilities::OBSERVE_MODEL_RETIRED),
            )
            .await
            {
                Ok(crate::routing_capabilities::CapabilitySupport::Declared) => {}
                Ok(crate::routing_capabilities::CapabilitySupport::NotDeclared) => return None,
                failed => {
                    self.counters.bump("observe_failed");
                    tracing::warn!(target: "accounts", ?failed, "cannot discover routing's observe_model_retired group; model retirement report dropped");
                    return None;
                }
            }
        }
        // Routing 0.7.36 §8.1: every observation also goes on the bus as a route fact. While
        // routing reads route facts from the bus, an acknowledged publish is the whole delivery;
        // otherwise the direct call below delivers it and the publish is extra.
        let streamed = self.route_facts.get().is_some()
            && tokio::time::timeout_at(
                deadline,
                self.capability(cortexkit_role_routing::capabilities::ROUTE_FACT_STREAM),
            )
            .await
                == Ok(crate::routing_capabilities::CapabilitySupport::Declared);
        if streamed {
            *published = *published || self.publish_route_fact(ACCOUNT_OBSERVE_OP, &params).await;
            if *published {
                self.counters.bump("observe_sent");
                self.delivered(&params).await;
                return None;
            }
        }
        let direct = self.observe_directly(&params).await;
        if !streamed && !*published {
            *published = self.publish_route_fact(ACCOUNT_OBSERVE_OP, &params).await;
        }
        match direct {
            Direct::Answered => {
                self.delivered(&params).await;
                None
            }
            Direct::NotDelivered => None,
            Direct::NotYet(refused) => Some(refused),
        }
    }

    /// Publish one observation as a route fact, and say whether the bus acknowledged it. A fact
    /// with no `event_id`, or with no bus link set up, isn't published.
    async fn publish_route_fact(&self, op: &str, params: &Value) -> bool {
        let (Some(publisher), Some(fact_id)) = (
            self.route_facts.get(),
            params.get("event_id").and_then(Value::as_str),
        ) else {
            return false;
        };
        match tokio::time::timeout(
            ROUTE_FACT_PUBLISH_BUDGET,
            publisher.publish_route_fact(op, params, fact_id),
        )
        .await
        {
            Ok(Ok(())) => {
                self.counters.bump("route_fact_published");
                true
            }
            failed => {
                self.counters.bump("route_fact_unpublished");
                tracing::debug!(target: "accounts", fact_id, ?failed, "a route fact was not published");
                false
            }
        }
    }

    /// Send one observation as the direct `route.account_observe` call.
    async fn observe_directly(&self, params: &Value) -> Direct {
        let body =
            match serde_json::to_vec(&json!({ "method": ACCOUNT_OBSERVE_OP, "params": params })) {
                Ok(body) => body,
                Err(_) => {
                    self.counters.bump("observe_failed");
                    return Direct::NotDelivered;
                }
            };
        let kind = params["kind"].as_str().unwrap_or("?").to_string();
        match tokio::time::timeout(OBSERVE_BUDGET, self.transport.request(body)).await {
            Ok(Ok(Ok(_))) => {
                self.counters.bump("observe_sent");
                Direct::Answered
            }
            Ok(Ok(Err(error))) => {
                let decoded = serde_json::from_slice::<ErrorBodyView>(&error).ok();
                let code = decoded.as_ref().map(|body| body.code.as_str());
                if code == Some(SELECTION_DISABLED) {
                    // Routing still records reports for the decisions it computes without
                    // acting on them when account selection is switched off.
                    self.counters.bump("observe_disabled");
                    return Direct::Answered;
                }
                self.counters.bump("observe_failed");
                if let Some(code) = code.filter(|code| is_message_plane_code(code)) {
                    tracing::warn!(
                        target: "accounts",
                        kind = %kind,
                        code = %code,
                        "account report was not delivered",
                    );
                    return Direct::NotDelivered;
                }
                if let Some(refused) =
                    decoded.filter(|body| classify_refusal(&body.code) == ErrorClass::Transient)
                {
                    let detail = refused.detail.unwrap_or(Value::Null);
                    return Direct::NotYet(NotYet {
                        code: refused.code,
                        wait: asked_pause(&detail).unwrap_or_default(),
                    });
                }
                tracing::warn!(
                    target: "accounts",
                    kind = %kind,
                    error = %String::from_utf8_lossy(&error),
                    "routing refused an account report",
                );
                Direct::Answered
            }
            Ok(Err(cause)) => {
                self.counters.bump("observe_failed");
                tracing::warn!(
                    target: "accounts",
                    kind = %kind,
                    error = %cause,
                    "account report was not delivered",
                );
                Direct::NotDelivered
            }
            Err(_) => {
                self.counters.bump("observe_failed");
                tracing::warn!(
                    target: "accounts",
                    kind = %kind,
                    timeout_s = OBSERVE_BUDGET.as_secs(),
                    "account report got no reply",
                );
                Direct::NotDelivered
            }
        }
    }

    /// Release a fork admission, retaining delivery failures so restart recovery can retry.
    /// Its stable event id lets routing deduplicate a release whose reply was lost.
    pub async fn finish_fork(
        &self,
        admission_id: &str,
        run_id: &str,
        account: Option<(&str, &str)>,
    ) -> Result<(), String> {
        let mut params = report(
            "run_finished",
            &format!("{admission_id}:run_finished"),
            admission_id,
        );
        params.insert("run_id".into(), json!(run_id));
        if let Some((account_id, credential_id)) = account {
            params.insert("served_account_id".into(), json!(account_id));
            params.insert("credential_id".into(), json!(credential_id));
        }
        let params = Value::Object(params);
        self.classifier_rpc::<Value>(ACCOUNT_OBSERVE_OP, &params)
            .await
            .map(|_| ())
            .map_err(|error| format!("fork admission release: {error:?}"))
    }
}

/// What became of one direct `route.account_observe` call.
enum Direct {
    /// Routing took the report, or refused it for what it says: it isn't worth sending again.
    Answered,
    /// Routing never answered.
    NotDelivered,
    NotYet(NotYet),
}

/// Routing's word that it can't take any report now.
struct NotYet {
    code: String,
    /// The pause that routing asks for, zero when it names none.
    wait: Duration,
}

/// How a fresh run's account was chosen, before its credential is read.
#[derive(Debug, Clone, PartialEq)]
pub enum AccountChoice {
    /// Routing has nothing to say about this run: no vault or no routing is configured, the
    /// run continues one already admitted (it keeps that admission's account), or a test base
    /// URL replaces the provider. No decision is recorded.
    NotApplicable,
    /// Use the static pick; record `decision`.
    Static(AccountDecision),
    /// Use the credential routing chose; record `decision`.
    Routed {
        account_id: String,
        /// The vault's own credential id, verbatim: read as is, frozen as is, never parsed.
        credential_id: String,
        /// How the credential authenticates, from the vault metadata it was offered under (its
        /// `auth_method` matched this run's method). Frozen with the selection so a resume
        /// takes the method from here rather than from the id.
        method: AuthMethod,
        decision: AccountDecision,
        /// The exclusive deadline to start a caller-decided admission, not a running lease.
        admission_valid_until_ms: Option<u64>,
        /// The digest of the listing the candidates were sent from.
        view_digest: String,
        service_tier_chosen: Option<String>,
        /// Routing's reservation for the run, with the original first-request estimate if it was priced.
        budget_hold: Option<Box<RoutedBudgetHold>>,
        limits: Option<Box<cortexkit_role_routing::limits::ResolvedLimits>>,
    },
    /// Routing gave no answer; read the previous run's credential, with no routing admission.
    Reused(Box<AuthSelection>, AuthMethod),
    /// Admit on the static pick and pause for a fresh login; record `decision`.
    AuthRequired(AccountDecision),
}

impl AccountChoice {
    pub fn admission_valid_until_ms(&self) -> Option<u64> {
        match self {
            Self::Routed {
                admission_valid_until_ms,
                ..
            } => *admission_valid_until_ms,
            _ => None,
        }
    }

    pub fn decision(&self) -> Option<&AccountDecision> {
        match self {
            AccountChoice::NotApplicable => None,
            AccountChoice::Reused(selection, _) => selection.account_decision.as_ref(),
            AccountChoice::Static(decision)
            | AccountChoice::AuthRequired(decision)
            | AccountChoice::Routed { decision, .. } => Some(decision),
        }
    }
}

/// A fresh run may reuse only the immediately preceding run, as held by the session fold.
pub struct AccountReuse<'a> {
    pub previous: &'a Run,
    /// The preceding run's decoded config, superseded by later render or account changes.
    pub previous_config: Option<&'a broca_records::record::RunConfig>,
    pub caller_method: Option<AuthMethod>,
    pub clock: Option<&'a broca_core::Clock>,
    pub listing: &'a ListingCache,
}

/// The preceding run's latest render config, when it went with the credential `selected` names.
fn previous_render<'a>(
    prior: Option<&'a broca_records::record::RunConfig>,
    run: &'a Run,
    selected: &AuthSelection,
) -> Option<&'a Value> {
    fn credential(selection: &AuthSelection) -> &str {
        selection
            .resolved_credential_id
            .as_deref()
            .unwrap_or(&selection.credential_id)
    }

    let prior = prior?;
    // A spending approval can refreeze the tier, and an account move can refreeze the
    // credential. Check the latest render only against the credential it went with.
    let refrozen_auth = run.refrozen_auth.as_ref().map(AuthSelection::deserialize);
    let previous = match &refrozen_auth {
        Some(Ok(auth)) => auth,
        Some(Err(_)) => return None,
        None => prior.auth_selection.as_ref()?,
    };
    let render = match &run.refrozen_render {
        Some(refrozen) => &refrozen["render_config"],
        None => &prior.frozen_render_config,
    };
    (credential(previous) == credential(selected) && previous.account_ref == selected.account_ref)
        .then_some(render)
}

fn previous_chatgpt_tier_matches(
    prior: Option<&broca_records::record::RunConfig>,
    run: &Run,
    selected: &AuthSelection,
    asked: &str,
) -> bool {
    previous_render(prior, run, selected)
        .is_some_and(|render| broca_protocol::frozen_service_tier(render) == asked)
}

fn same_chosen_account(method: AuthMethod, left: &str, right: &str) -> bool {
    left == right
        || (method == AuthMethod::Oauth
            && broca_records::account_identity::same_account(left, right))
}

/// Why a fresh run did not reuse its session's previous account when routing gave no answer.
/// The refusal's warning carries it as the fixed word in its `reuse_declined` field
/// ([`ReuseDecline::as_str`]), so the log says which condition kept the run off the previous
/// account.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReuseDecline {
    /// No preceding run was offered: the session has none in this log, it has no recorded
    /// start, or the run being admitted is not a fresh one.
    NoPreviousRun,
    /// The previous run used a different provider.
    OtherProvider,
    /// Either the catalog model or the model named to Routing changed.
    OtherModel,
    /// The previous run's accounts came from a different routing provider (account route).
    OtherRoutingProvider,
    /// The send names a pool, which may exclude the previous account.
    Pool,
    /// The send carries a routing decision, which may exclude the previous account.
    DecisionId,
    /// The previous run recorded no readable credential selection.
    NoAuthSelection,
    /// The previous run's account was not chosen by routing nor reused during an outage
    /// (a pinned, static, disabled or login-required decision, or none at all).
    NotRouted,
    /// The previous selection's auth method can't be read.
    UnknownMethod,
    /// Broca holds no vault listing to check the previous credential against.
    NoListing,
    /// The vault listing no longer has the previous credential.
    CredentialNotListed,
    /// The previous credential is listed but not active and readable (for example it needs a
    /// fresh login).
    CredentialUnusable,
    /// The caller pinned a different auth method.
    MethodPin,
    /// The caller named a different credential.
    CredentialPin,
    /// The caller named an account the previous credential is not.
    AccountPin,
    /// The previous run ended on that account's usage limit, which has not reset yet, or on
    /// the provider refusing that credential.
    AccountWall,
    /// Routing has not confirmed that this account may use the requested level.
    ServiceTier,
}

impl ReuseDecline {
    fn as_str(self) -> &'static str {
        match self {
            ReuseDecline::NoPreviousRun => "no_previous_run",
            ReuseDecline::OtherProvider => "other_provider",
            ReuseDecline::OtherModel => "other_model",
            ReuseDecline::OtherRoutingProvider => "other_routing_provider",
            ReuseDecline::Pool => "pool",
            ReuseDecline::DecisionId => "decision_id",
            ReuseDecline::NoAuthSelection => "no_auth_selection",
            ReuseDecline::NotRouted => "not_routed",
            ReuseDecline::UnknownMethod => "unknown_method",
            ReuseDecline::NoListing => "no_listing",
            ReuseDecline::CredentialNotListed => "credential_not_listed",
            ReuseDecline::CredentialUnusable => "credential_unusable",
            ReuseDecline::MethodPin => "method_pin",
            ReuseDecline::CredentialPin => "credential_pin",
            ReuseDecline::AccountPin => "account_pin",
            ReuseDecline::AccountWall => "account_wall",
            ReuseDecline::ServiceTier => "service_tier",
        }
    }
}

impl AccountReuse<'_> {
    /// The previous run's selection, when this run may use it. `tier_unnegotiated` says that
    /// routing's description couldn't be read for a run that names a service level.
    fn selection(
        &self,
        inputs: &ChoiceInputs<'_>,
        tier_unnegotiated: bool,
    ) -> Result<(AuthSelection, AuthMethod), ReuseDecline> {
        let start = self
            .previous
            .start
            .as_ref()
            .ok_or(ReuseDecline::NoPreviousRun)?;
        let provider = inputs.static_credential.provider.as_str();
        let previous_provider = start.model.provider_module_id.as_str();
        // A pool or decision can restrict which account is allowed. The previous run alone
        // is not evidence that these constraints are met.
        if previous_provider != provider {
            return Err(ReuseDecline::OtherProvider);
        }
        if start.model.model_id.as_str() != inputs.model {
            return Err(ReuseDecline::OtherModel);
        }
        let previous_route = start
            .run_choices
            .as_ref()
            .and_then(|choices| choices.pointer("/config/account_route"));
        let (routing_provider, routing_model) =
            admitted_names(inputs.account_route, provider, inputs.model);
        let previous_routing_provider = previous_route
            .and_then(|route| route["provider"].as_str())
            .unwrap_or(previous_provider);
        if previous_routing_provider != routing_provider {
            return Err(ReuseDecline::OtherRoutingProvider);
        }
        // One catalog model can use different names or pools at Routing.
        let previous_routing_model = match previous_route {
            None | Some(Value::Null) => start.model.model_id.as_str(),
            Some(route) => route["model"].as_str().ok_or(ReuseDecline::OtherModel)?,
        };
        if previous_routing_model != routing_model {
            return Err(ReuseDecline::OtherModel);
        }
        if inputs.pool.is_some() {
            return Err(ReuseDecline::Pool);
        }
        if inputs.decision_id.is_some() {
            return Err(ReuseDecline::DecisionId);
        }
        // The account the run ended on: a run moved off a full account, or resumed on another
        // one, recorded that after its start.
        let selection = self
            .previous
            .refrozen_auth
            .as_ref()
            .or(start.auth_selection.as_ref())
            .and_then(|selection| AuthSelection::deserialize(selection).ok())
            .ok_or(ReuseDecline::NoAuthSelection)?;
        let path = selection
            .account_decision
            .as_ref()
            .map(|decision| decision.path.as_str());
        if !matches!(
            path,
            Some(ACCOUNT_DECISION_ROUTED | ACCOUNT_DECISION_UNREACHABLE)
        ) {
            return Err(ReuseDecline::NotRouted);
        }
        let method = match selection.auth_method.as_deref() {
            Some(method) => AuthMethod::from_token(method),
            // Older unreachable records froze a static Broca key, not an opaque vault id.
            None => CredentialId::parse(&selection.credential_id).map(|id| id.method),
        }
        .ok_or(ReuseDecline::UnknownMethod)?;
        let vault_id = selection
            .resolved_credential_id
            .as_deref()
            .unwrap_or(&selection.credential_id);
        // A refresh may have finished while routing was silent. Use the rows broca now holds
        // without waiting for any work at the vault.
        let (listing, _) = self.listing.get().ok_or(ReuseDecline::NoListing)?;
        let mut listed = listing
            .credentials
            .iter()
            .filter(|row| row.id == vault_id)
            .peekable();
        if listed.peek().is_none() {
            return Err(ReuseDecline::CredentialNotListed);
        }
        let row = listed
            .find(|row| row.state == "active" && row.operations.iter().any(|op| op == "read"))
            .ok_or(ReuseDecline::CredentialUnusable)?;
        // A subscription pin is offered by its exact vault id. Do not replace it with a
        // different credential, even if they authenticate the same account.
        let matches_account_pin = || {
            vault_id == inputs.static_credential.to_id_string()
                && selection
                    .account_ref
                    .as_deref()
                    .zip(row.account_id.as_deref())
                    .is_some_and(|(previous, listed)| same_chosen_account(method, previous, listed))
        };
        if self.caller_method.is_some_and(|pin| pin != method) {
            return Err(ReuseDecline::MethodPin);
        }
        if inputs.credential_id.is_some_and(|pin| pin != vault_id) {
            return Err(ReuseDecline::CredentialPin);
        }
        if inputs.caller_named_account && !matches_account_pin() {
            return Err(ReuseDecline::AccountPin);
        }
        if self.on_account_wall(&selection, method) {
            return Err(ReuseDecline::AccountWall);
        }
        if let Some(asked) = inputs.service_tier.filter(|asked| *asked != "standard") {
            let confirmed = if method == AuthMethod::Chatgpt {
                previous_chatgpt_tier_matches(
                    self.previous_config,
                    self.previous,
                    &selection,
                    asked,
                )
            } else if tier_unnegotiated {
                // Routing itself must have approved this level for this credential. A run that
                // only reused the account proves nothing, nor does an older record without its
                // applied level.
                path == Some(ACCOUNT_DECISION_ROUTED)
                    && previous_render(self.previous_config, self.previous, &selection)
                        .and_then(broca_protocol::frozen_applied_service_tier)
                        == Some(asked)
            } else {
                true
            };
            if !confirmed {
                return Err(ReuseDecline::ServiceTier);
            }
        }
        Ok((selection, method))
    }

    fn on_account_wall(&self, selection: &AuthSelection, method: AuthMethod) -> bool {
        if self.previous.paused.is_none() && self.previous.finished.is_none() {
            return false;
        }
        let now = self.clock.map_or_else(
            || broca_core::clock::epoch_millis().unwrap_or_default(),
            broca_core::Clock::now_ms,
        );
        let same_account = |account: Option<&str>, credential: Option<&str>| match account {
            Some(account) => selection
                .account_ref
                .as_deref()
                .is_some_and(|chosen| same_chosen_account(method, account, chosen)),
            None => credential.is_none_or(|id| id == selection.credential_id),
        };
        // The fold keeps the final pause and error, not errors recovered by a later attempt.
        if self.previous.paused == Some(PauseReason::AccountLimit)
            && self
                .previous
                .account_limit_pause
                .as_ref()
                .is_some_and(|pause| {
                    same_account(
                        pause["account_ref"].as_str(),
                        pause["credential_id"].as_str(),
                    ) && pause["resets_at_ms"]
                        .as_u64()
                        .or_else(|| pause["resume_not_before_ms"].as_u64())
                        .is_some_and(|reset| reset > now)
                })
        {
            return true;
        }
        self.previous
            .end_error
            .as_ref()
            .and_then(|error| ProviderError::deserialize(error).ok())
            .is_some_and(|error| {
                if error.is_account_limit_exhausted() {
                    error.resets_at_ms.is_some_and(|reset| reset > now)
                        && same_account(
                            error.account_ref.as_deref(),
                            error.credential_id.as_deref(),
                        )
                } else {
                    (payment_refusal::stored_refusal(&error, method)
                        || error.provider_code.as_deref() == Some("credential_refused"))
                        && error
                            .credential_id
                            .as_deref()
                            .is_none_or(|id| id == selection.credential_id)
                }
            })
    }
}

/// Everything [`choose_account`] needs about one fresh run.
pub struct ChoiceInputs<'a> {
    pub account_route: Option<&'a broca_protocol::request::AccountRoute>,
    pub decision_id: Option<&'a str>,
    pub service_tier: Option<&'a str>,
    pub pool: Option<&'a str>,
    pub credential_id: Option<&'a str>,
    /// Whether the model catalog carries a provider id: an API key that lists no provider ids
    /// belongs to the one catalog provider it serves (see [`key_belongs_to`]).
    pub catalog_serves: &'a (dyn Fn(&str) -> bool + Send + Sync),
    /// Caller affinity for this admission; an explicit key always wins.
    pub conversation_key: Option<&'a str>,
    /// Affinity frozen by the latest episode in the durable admission snapshot.
    pub inherited_conversation_key: Option<&'a str>,
    /// The credential chosen without routing: the caller's pinned method and account, else the
    /// provider's configured default method.
    pub static_credential: &'a CredentialId,
    /// True when the caller named an account.
    pub caller_named_account: bool,
    pub model: &'a str,
    pub session: &'a BindIdentity,
    pub send_id: Option<&'a str>,
    pub run_id: &'a str,
    pub initial_input_bytes: u64,
    pub hold_cap: AccountHoldCap,
    /// The run is a head's turn (see `RunRequest::head_turn`).
    pub head_turn: bool,
    /// On a session's first run after it moved here from another computer: the credential its
    /// last run there used. Routing keeps a conversation on one account, but that affinity is
    /// kept per computer and doesn't move, so without this the first run here is a fresh pick
    /// and loses the prompt cache the old account holds. Routing honours it only for a
    /// conversation it has no affinity for, and skips it when that account can't take the run.
    pub warm_credential: Option<&'a str>,
}

impl ChoiceInputs<'_> {
    fn conversation<'a>(&'a self, derived: &'a str) -> (&'a str, ConversationKeySource) {
        if let Some(key) = self.conversation_key {
            (key, ConversationKeySource::Caller)
        } else if let Some(key) = self.inherited_conversation_key {
            (key, ConversationKeySource::Inherited)
        } else {
            (derived, ConversationKeySource::Session)
        }
    }

    fn routing_hints(&self) -> Result<bool, AccountSelectionRefusal> {
        if self.caller_named_account && (self.pool.is_some() || self.credential_id.is_some()) {
            return Err(AccountSelectionRefusal {
                routing_code: "invalid_request".into(),
                retry_after_s: None,
                resets_at_ms: None,
                routing_detail: Some(Box::new(json!({"field":"auth.account"}))),
                decision_id: None,
                class: classify_refusal("invalid_request"),
            });
        }
        Ok(self.pool.is_some() || self.credential_id.is_some() || self.account_route.is_some())
    }

    fn pins_credential(&self, hinted: bool) -> bool {
        self.caller_named_account && self.decision_id.is_none() && !hinted
    }

    // Routing can't tell a pinned paid key from an unhinted key run. It won't spend a paid
    // key on a model subscriptions also serve unless a decision names the key.
    fn keeps_static_key(&self, hinted: bool) -> bool {
        self.static_credential.method == AuthMethod::ApiKey && self.pins_credential(hinted)
    }

    fn candidates(&self, listing: &ScopedList, pinned: bool) -> Candidates {
        let method = self.static_credential.method;
        if pinned {
            // Routing still admits a pinned account under the same blocks as any other.
            return Candidates::pinned(listing, method, &self.static_credential.to_id_string());
        }
        // For an alternate route, the credentials are listed under the routing provider,
        // not under the catalog provider the run's model names.
        let (provider, _) = admitted_names(
            self.account_route,
            &self.static_credential.provider,
            self.model,
        );
        match method {
            AuthMethod::ApiKey => Candidates::api_keys(listing, provider, self.catalog_serves),
            AuthMethod::Gateway => Candidates::gateway_keys(listing, provider),
            _ => Candidates::from_listing(listing, method, provider),
        }
    }

    fn request_params(
        &self,
        conversation_key: &str,
        admission_id: &str,
        candidates: &Candidates,
        warm_credential: Option<&str>,
    ) -> Value {
        account_for_params(&AccountForRequest {
            account_route: self.account_route,
            decision_id: self.decision_id,
            service_tier: self.service_tier,
            pool: self.pool,
            credential_id: self.credential_id,
            provider: &self.static_credential.provider,
            model: self.model,
            conversation_key,
            admission_id,
            initial_input_bytes: self.initial_input_bytes,
            candidates,
            hold_cap: self.hold_cap,
            head_turn: self.head_turn,
            warm_credential,
        })
    }
}

fn decision(
    path: &str,
    admission_id: Option<String>,
    decision_id: Option<String>,
) -> AccountDecision {
    AccountDecision {
        conversation_key: None,
        conversation_key_source: None,
        path: path.to_string(),
        admission_id,
        decision_id,
        routed_ref: None,
        paid_credits: None,
    }
}

/// `decision` for a run routing admitted on `account_id` and `credential_id`, exactly as routing
/// named them: it carries their content-free reference, which the run's step events report.
pub fn routed_decision(
    decision: &AccountDecision,
    account_id: &str,
    credential_id: &str,
) -> AccountDecision {
    AccountDecision {
        routed_ref: Some(cortexkit_role_llm_runner::step_events::account_ref(
            account_id,
            credential_id,
        )),
        ..decision.clone()
    }
}

/// Why a fresh send gets no account: routing's own refusal, or no usable answer from routing.
/// Either way the send is refused before anything is written.
#[derive(Debug, Clone, PartialEq)]
pub enum ChoiceRefusal {
    /// Routing refused; answered as `account_selection_refused`.
    Refused(AccountSelectionRefusal),
    /// Routing gave no usable answer; answered as `account_selection_refused`, class transient.
    Unavailable(RoutingUnavailable),
    /// The routing route could not open because the run's scope ended or is no longer live
    /// (`code` names which). Routing was never asked, so the session's previous account is not
    /// reused: answered as `transient`, since a new send under the scope's live epoch can be
    /// admitted. This send can't, so a queued one doesn't wait.
    ScopeEnded { code: String },
    /// Routing's model list is withdrawn; answered as `catalog_withdrawn` without a cause.
    CatalogWithdrawn,
    /// The run's service level can't be approved as asked: refused as a permanent error, never
    /// answered with the session's previous account.
    ServiceTier(TierRefusal),
}

impl From<ChoiceRefusal> for broca_core::RunError {
    fn from(refusal: ChoiceRefusal) -> Self {
        match refusal {
            ChoiceRefusal::Refused(refusal) => {
                broca_core::RunError::AccountSelectionRefused(refusal)
            }
            ChoiceRefusal::Unavailable(unavailable) => {
                broca_core::RunError::RoutingUnavailable(unavailable)
            }
            ChoiceRefusal::CatalogWithdrawn => {
                broca_core::RunError::CatalogWithdrawn(CatalogWithdrawn { cause: None })
            }
            ChoiceRefusal::ServiceTier(refusal) => {
                broca_core::RunError::Config(refusal.to_string())
            }
            ChoiceRefusal::ScopeEnded { code } => broca_core::RunError::WaitingCantHelp(format!(
                "the routing route could not open because the session's scope ended ({code}); \
                 no account was chosen and nothing was written"
            )),
        }
    }
}

/// The `warm_credential` a run sends: the moved session's last credential, unless the run names
/// its account some other way (a pinned account, a pool, a credential or an account route,
/// which routing follows instead) or this computer doesn't offer that credential, so routing
/// could never pick it.
fn warm_credential<'a>(
    inputs: &ChoiceInputs<'a>,
    hinted: bool,
    candidates: &Candidates,
) -> Result<Option<&'a str>, &'a str> {
    let Some(credential) = inputs.warm_credential else {
        return Ok(None);
    };
    if inputs.caller_named_account || hinted {
        return Ok(None);
    }
    let offered = candidates
        .accounts
        .iter()
        .any(|candidate| candidate.credential_id == credential);
    offered.then_some(Some(credential)).ok_or(credential)
}

/// Decide how a fresh run's account is chosen, asking routing when there is a choice to make.
/// `listing` yields broca's latest vault listing; it is awaited under the same `deadline` as
/// routing's answer. `Err` refuses the send and nothing is written: routing's refusal is
/// answered as `account_selection_refused`, and so is no usable answer, with broca's reason.
pub async fn choose_account<L>(
    client: &RoutingClient,
    inputs: ChoiceInputs<'_>,
    listing: L,
    deadline: tokio::time::Instant,
) -> Result<AccountChoice, ChoiceRefusal>
where
    L: std::future::Future<Output = Option<Arc<ScopedList>>>,
{
    choose_account_with_reuse(client, inputs, listing, deadline, None).await
}

/// Like [`choose_account`], but a fresh run may reuse its preceding run's usable selection
/// if routing never answers. An answered refusal or invalid pick still refuses the send.
pub async fn choose_account_with_reuse<L>(
    client: &RoutingClient,
    inputs: ChoiceInputs<'_>,
    listing: L,
    deadline: tokio::time::Instant,
    reuse: Option<AccountReuse<'_>>,
) -> Result<AccountChoice, ChoiceRefusal>
where
    L: std::future::Future<Output = Option<Arc<ScopedList>>>,
{
    choose_account_keeping_refused(client, inputs, listing, deadline, reuse, &mut None).await
}

/// Like [`choose_account_with_reuse`]. When routing refuses at a spending limit, `refused`
/// also receives the exact request it refused, for the run's pause (see [`RefusedAdmission`]).
pub async fn choose_account_keeping_refused<L>(
    client: &RoutingClient,
    inputs: ChoiceInputs<'_>,
    listing: L,
    deadline: tokio::time::Instant,
    reuse: Option<AccountReuse<'_>>,
    refused: &mut Option<Box<RefusedAdmission>>,
) -> Result<AccountChoice, ChoiceRefusal>
where
    L: std::future::Future<Output = Option<Arc<ScopedList>>>,
{
    choose_account_with_first_step(
        client,
        inputs,
        listing,
        deadline,
        reuse,
        refused,
        (None, false),
    )
    .await
}

/// Like [`choose_account_keeping_refused`], with the estimated size of a new turn's first request.
pub async fn choose_account_with_first_step<L>(
    client: &RoutingClient,
    inputs: ChoiceInputs<'_>,
    listing: L,
    deadline: tokio::time::Instant,
    reuse: Option<AccountReuse<'_>>,
    refused: &mut Option<Box<RefusedAdmission>>,
    (first_step, refuses_spend_limit): (Option<FirstStepEstimate>, bool),
) -> Result<AccountChoice, ChoiceRefusal>
where
    L: std::future::Future<Output = Option<Arc<ScopedList>>>,
{
    let derived = conversation_key(inputs.session);
    let (conversation, key_source) = inputs.conversation(&derived);
    let decision = |path: &str, admission_id, decision_id| {
        // Only an account routing granted holds an admission to report: routing reserves the
        // admission id this `account_for` names, whether or not the send carried a decision, and
        // counts the run only once it hears `admission_started`. A pinned key and a login refusal
        // reserve nothing.
        let mut result = decision(
            path,
            if path == broca_records::record::ACCOUNT_DECISION_ROUTED {
                admission_id
            } else {
                None
            },
            decision_id,
        );
        result.conversation_key = Some(conversation.to_owned());
        result.conversation_key_source = Some(key_source.clone());
        result
    };
    let method = inputs.static_credential.method;
    let provider = inputs.static_credential.provider.as_str();
    let mut admission = client.admission_id_of(inputs.run_id);
    let hinted = inputs.routing_hints().map_err(ChoiceRefusal::Refused)?;
    if inputs.keeps_static_key(hinted) {
        client.counters.bump("pinned");
        return Ok(AccountChoice::Static(decision(
            broca_records::record::ACCOUNT_DECISION_PINNED,
            Some(admission),
            None,
        )));
    }
    // Every other run asks routing, whatever its method and however many accounts serve it,
    // so routing's account blocks, the quota it keeps free on each account and its concurrency
    // caps apply to every run it admits. Without a listing we cannot verify the previous
    // credential is usable; routing's own refusal never lets us use an account anyway.
    let Ok(Some(listing)) = tokio::time::timeout_at(deadline, listing).await else {
        return Err(ChoiceRefusal::Unavailable(RoutingUnavailable::unreachable()));
    };
    let pinned_credential = inputs.pins_credential(hinted);
    let candidates = inputs.candidates(&listing, pinned_credential);
    let first_step = first_step
        .filter(|_| !broca_module::completion_session::is_completion_session(inputs.session));
    let request = |admission_id: &str| {
        let warm = warm_credential(&inputs, hinted, &candidates).unwrap_or_else(|credential| {
            tracing::info!(
                credential,
                "account choice: the moved session's last credential isn't offered here; routing picks afresh"
            );
            None
        });
        let mut params = inputs.request_params(conversation, admission_id, &candidates, warm);
        if let Some(first_step) = &first_step {
            first_step.add_to(&mut params, &candidates, inputs.run_id);
        }
        params
    };
    if inputs.hold_cap.evidence_unknown {
        HOLD_CAP_UNKNOWN.fetch_add(1, Ordering::Relaxed);
    }
    let call = if broca_module::completion_session::is_completion_session(inputs.session) {
        AccountCall::Completion
    } else if refuses_spend_limit {
        AccountCall::TurnRefusingSpendLimit
    } else {
        AccountCall::Turn
    };
    let mut answer = client
        .account_for_inner(request(&admission), deadline, call)
        .await;
    if let Some(new) = client.id_after_conflict(inputs.run_id, &admission, &answer.outcome) {
        answer = client
            .account_for_inner(request(&new), deadline, call)
            .await;
        admission = new;
    }
    let Admission {
        admission_end,
        outcome,
        refused_params,
        tier_unnegotiated,
    } = answer;
    let reuse = |reason: &str| -> Result<AccountChoice, ReuseDecline> {
        let (mut selection, method) = reuse
            .as_ref()
            .ok_or(ReuseDecline::NoPreviousRun)?
            .selection(&inputs, tier_unnegotiated)?;
        tracing::info!(
            target: "accounts",
            session = %broca_core::session_addr(inputs.session),
            run_id = %inputs.run_id,
            credential_id = %selection.credential_id,
            %reason,
            "routing gave no account; reusing the session's previous account"
        );
        selection.account_decision = Some(AccountDecision {
            paid_credits: selection
                .account_decision
                .as_ref()
                .and_then(|previous| previous.paid_credits),
            ..decision(ACCOUNT_DECISION_UNREACHABLE, None, None)
        });
        Ok(AccountChoice::Reused(Box::new(selection), method))
    };
    // A spending pause can only keep a request made under the run id. A refusal under a rotated
    // id cannot become a pause; the send can take back the question instead.
    if let Some(params) = refused_params.filter(|_| admission == inputs.run_id) {
        *refused = Some(Box::new(RefusedAdmission::new(
            *params,
            method,
            key_source.clone(),
            pinned_credential.then(|| inputs.static_credential.to_id_string()),
        )));
    }
    match outcome {
        AccountForOutcome::Chosen {
            account_id,
            credential_id,
            method: answered_method,
            decision_id,
            service_tier_chosen,
            budget_hold,
            paid_credits,
            limits,
        } => {
            // Every answer must name an offered account/credential pair. Answers for a key
            // (an API key or a gateway key) must also confirm the offered key's method.
            let valid_pick = candidates.offers_for_method(&account_id, &credential_id, method)
                && (!matches!(method, AuthMethod::ApiKey | AuthMethod::Gateway)
                    || answered_method.as_deref() == Some(method.as_token()));
            if !valid_pick {
                client.counters.bump("invalid_pick");
                tracing::error!(
                    target: "accounts",
                    credential_id = %credential_id,
                    account_id = %account_id,
                    candidate_count = candidates.accounts.len(),
                    provider = %provider,
                    auth_method = method.as_token(),
                    run_id = %inputs.run_id,
                    "routing picked a credential or account outside the candidates broca offered for this provider; the run is refused routing_unavailable",
                );
                record_diagnostic_refusal(provider, "routing_unavailable");
                // Under the same id routing would repeat this grant to the send's next try.
                client.leave_unused(inputs.run_id, &admission);
                return Err(ChoiceRefusal::Unavailable(
                    RoutingUnavailable::invalid_pick(),
                ));
            }
            client.counters.bump("routed");
            let budget_hold = budget_hold.map(|hold| {
                RoutedBudgetHold::new(
                    hold,
                    first_step.as_ref().map(|quote| quote.terms(&candidates)),
                )
            });
            if let Some(hold) = &budget_hold {
                tracing::info!(target: "accounts", run_id = %inputs.run_id, expires_at_ms = hold.expires_at_ms,
                    "route.account_for offered a budget hold");
            }
            Ok(AccountChoice::Routed {
                account_id,
                credential_id,
                method,
                decision: AccountDecision {
                    paid_credits: paid_credits.then_some(PaidCredits),
                    ..decision(ACCOUNT_DECISION_ROUTED, Some(admission), decision_id)
                },
                admission_valid_until_ms: admission_end,
                view_digest: candidates.view_digest,
                service_tier_chosen,
                budget_hold: budget_hold.map(Box::new),
                limits,
            })
        }
        AccountForOutcome::Unreachable(cause) => {
            client.counters.bump("unreachable");
            let declined = match reuse(&cause) {
                Ok(reused) => return Ok(reused),
                Err(declined) => declined,
            };
            record_diagnostic_refusal(provider, "routing_unavailable");
            tracing::warn!(
                target: "accounts",
                reuse_declined = declined.as_str(),
                run_id = %inputs.run_id,
                error = %cause,
                "routing gave no account; the send is refused routing_unavailable",
            );
            Err(ChoiceRefusal::Unavailable(RoutingUnavailable::unreachable()))
        }
        AccountForOutcome::ScopeEnded { code } => {
            // Routing was never asked: the session's scope ended, so reusing the previous
            // account would bypass routing for a run its scope no longer admits.
            tracing::warn!(
                target: "accounts",
                session = %broca_core::session_addr(inputs.session),
                scope_refusal = %code,
                run_id = %inputs.run_id,
                "routing could not be asked because the session's scope ended; the send is refused as transient without reusing the previous account",
            );
            Err(ChoiceRefusal::ScopeEnded { code })
        }
        AccountForOutcome::TierRefused(refusal) => {
            client.counters.bump("tier_refused");
            record_diagnostic_refusal(provider, refusal.code());
            tracing::warn!(
                target: "accounts",
                session = %broca_core::session_addr(inputs.session),
                run_id = %inputs.run_id,
                refusal = %refusal,
                "the send is refused without reusing the previous account",
            );
            Err(ChoiceRefusal::ServiceTier(refusal))
        }
        AccountForOutcome::NoDecisionWithinBudget => {
            client.counters.bump("no_decision_within_budget");
            let declined = match reuse("no_decision_within_budget") {
                Ok(reused) => return Ok(reused),
                Err(declined) => declined,
            };
            record_diagnostic_refusal(provider, "routing_unavailable");
            let budget_ms = ADMISSION_BUDGET.as_millis() as u64;
            tracing::warn!(
                target: "routing",
                session = %broca_core::session_addr(inputs.session),
                send_id = inputs.send_id.unwrap_or("<none>"),
                provider = %provider,
                auth_method = method.as_token(),
                reuse_declined = declined.as_str(),
                budget_ms,
                run_id = %inputs.run_id,
                "routing did not provide an account decision within the admission budget; the send is refused routing_unavailable",
            );
            Err(ChoiceRefusal::Unavailable(
                RoutingUnavailable::no_decision_within_budget(budget_ms),
            ))
        }
        AccountForOutcome::AuthRequired { decision_id } => {
            client.counters.bump("auth_required");
            Ok(AccountChoice::AuthRequired(decision(
                broca_records::record::ACCOUNT_DECISION_AUTH_REQUIRED,
                Some(admission),
                decision_id,
            )))
        }
        AccountForOutcome::SelectionDisabled { decision_id } => {
            if hinted || inputs.decision_id.is_some() {
                return Err(ChoiceRefusal::Refused(AccountSelectionRefusal {
                    routing_code: SELECTION_DISABLED.into(),
                    retry_after_s: None,
                    resets_at_ms: None,
                    routing_detail: None,
                    decision_id,
                    class: classify_refusal(SELECTION_DISABLED),
                }));
            }
            client.counters.bump("disabled");
            tracing::info!(
                target: "routing",
                session = %broca_core::session_addr(inputs.session),
                send_id = inputs.send_id.unwrap_or("<none>"),
                provider = %provider,
                auth_method = method.as_token(),
                routing_code = SELECTION_DISABLED,
                decision_id = decision_id.as_deref().unwrap_or("<none>"),
                "routing account selection is switched off; using the static credential"
            );
            Ok(AccountChoice::Static(decision(
                broca_records::record::ACCOUNT_DECISION_DISABLED,
                Some(admission),
                decision_id,
            )))
        }
        AccountForOutcome::CatalogWithdrawn => {
            record_diagnostic_refusal(provider, CATALOG_WITHDRAWN);
            client.counters.bump("refused");
            client.counters.bump("refused.catalog_withdrawn");
            tracing::warn!(
                target: "routing",
                session = %broca_core::session_addr(inputs.session),
                send_id = inputs.send_id.unwrap_or("<none>"),
                run_id = inputs.run_id,
                "routing chose no account because its model list is withdrawn"
            );
            Err(ChoiceRefusal::CatalogWithdrawn)
        }
        AccountForOutcome::Refused(refusal) => {
            record_diagnostic_refusal(provider, &refusal.routing_code);
            client.counters.bump("refused");
            client
                .counters
                .bump(&format!("refused.{}", refusal.routing_code));
            // The request holds the conversation key and all candidate accounts.
            // Identify the refused attempt without printing the request or routing's detail.
            tracing::warn!(
                target: "routing",
                session = %broca_core::session_addr(inputs.session),
                send_id = inputs.send_id.unwrap_or("<none>"),
                run_id = inputs.run_id,
                model = inputs.model,
                provider = %provider,
                auth_method = method.as_token(),
                routing_code = %refusal.routing_code,
                class = ?refusal.class,
                retry_after_s = ?refusal.retry_after_s,
                resets_at_ms = ?refusal.resets_at_ms,
                decision_id = refusal.decision_id.as_deref().filter(|_| !refusal.spending_placement_changed()).unwrap_or("<none>"),
                "routing refused account selection"
            );
            if matches!(
                refusal.routing_code.as_str(),
                "admission_conflict" | "invalid_request"
            ) {
                // `admission_conflict` and `invalid_request` both mean broca sent a request
                // routing could not accept: a defect in broca, not a state of the account pool.
                tracing::error!(
                    target: "accounts",
                    run_id = %inputs.run_id,
                    routing_code = %refusal.routing_code,
                    decision_id = ?refusal.decision_id,
                    "routing refused the run's account request",
                )
            }
            Err(ChoiceRefusal::Refused(refusal))
        }
    }
}

fn record_diagnostic_refusal(provider: &str, code: &str) {
    let code = if !code.is_empty()
        && code.len() <= 64
        && code
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        code
    } else {
        "unattributed"
    };
    broca_module::diagnostics::SEND_REFUSALS.record(broca_module::diagnostics::Event {
        at_ms: broca_module::diagnostics::now_ms(),
        module: provider.into(),
        code: code.into(),
    });
}

// ------------------------------------------------------------------------------------------
// Reports
// ------------------------------------------------------------------------------------------

fn report(kind: &str, event_id: &str, admission_id: &str) -> Map<String, Value> {
    let mut body = Map::new();
    body.insert("event_id".into(), json!(event_id));
    body.insert("caller".into(), json!({ "runner": RUNNER }));
    body.insert("kind".into(), json!(kind));
    body.insert("admission_id".into(), json!(admission_id));
    body
}

/// `admission_started`: the run's `RunStarted` is durable.
pub fn admission_started_body(event_id: &str, admission_id: &str, run_id: &str) -> Value {
    let mut body = report("admission_started", event_id, admission_id);
    body.insert("run_id".into(), json!(run_id));
    Value::Object(body)
}

/// `admission_started` again, after the run moved to another account at a quota wall: the same
/// admission and run, now on the offered credential and account. Routing takes it as the offer
/// being used.
pub fn admission_moved_body(
    event_id: &str,
    admission_id: &str,
    run_id: &str,
    credential_id: &str,
    served_account_id: Option<&str>,
) -> Value {
    let mut body = report("admission_started", event_id, admission_id);
    body.insert("run_id".into(), json!(run_id));
    body.insert("credential_id".into(), json!(credential_id));
    if let Some(account) = served_account_id {
        body.insert("served_account_id".into(), json!(account));
    }
    Value::Object(body)
}

/// Whether an attempt ended before any status line arrived.
fn attempt_reached_no_upstream(attempt: &ModelAttempt) -> bool {
    attempt.http_status.is_none()
}

/// One provider attempt's report. An attempt that ended in an account-limit refusal is
/// reported as `account_limit_exhausted` with the reset and window fields it recorded; every
/// other attempt is `attempt`. The rate-limit headers travel exactly as received, under their
/// lowercase names, whenever the response carried any.
/// Stopped-attempt spend evidence is not an account observation and is never sent here.
pub fn attempt_body(
    event_id: &str,
    admission_id: &str,
    attempt: &ModelAttempt,
    view_digest: Option<&str>,
) -> Value {
    attempt_body_on(event_id, admission_id, attempt, view_digest, None)
}

/// The credential and account an attempt was sent on, as an attempt observation names them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServedOn {
    pub credential_id: String,
    pub account: Option<String>,
}

/// [`attempt_body`], naming the credential and account the attempt was sent on when `served`
/// gives them. Routing reads them as the account that served the attempt. After a move at a
/// quota wall that is how it learns which account the run uses even when the report of the move
/// itself was lost.
pub fn attempt_body_on(
    event_id: &str,
    admission_id: &str,
    attempt: &ModelAttempt,
    view_digest: Option<&str>,
    served: Option<&ServedOn>,
) -> Value {
    let named = |mut body: serde_json::Map<String, Value>| {
        if let Some(served) = served {
            body.insert("credential_id".into(), json!(served.credential_id));
            if let Some(account) = &served.account {
                body.insert("served_account_id".into(), json!(account));
            }
        }
        Value::Object(body)
    };
    let observation = &attempt.account_observation;
    let headers = &observation.ratelimit_headers;
    if let Some(limit) = &observation.limit {
        let mut body = report("account_limit_exhausted", event_id, admission_id);
        if let Some(window) = &limit.limit_window {
            body.insert("limit_window".into(), json!(window));
        }
        if let Some(resets_at_ms) = limit.resets_at_ms {
            body.insert("resets_at_ms".into(), json!(resets_at_ms));
        }
        if let Some(source) = &limit.resets_at_source {
            body.insert("resets_at_source".into(), json!(source));
        }
        body.insert("observed_at_ms".into(), json!(limit.observed_at_ms));
        if !headers.is_empty() {
            body.insert("upstream_origin".into(), json!("upstream"));
            body.insert("headers".into(), json!(headers));
        }
        return named(body);
    }
    let mut body = report("attempt", event_id, admission_id);
    body.insert("upstream_origin".into(), json!("upstream"));
    if attempt_reached_no_upstream(attempt) {
        body.insert("terminal_reason".into(), json!("transport_failure"));
        return named(body);
    }
    body.insert("observed_at_ms".into(), json!(attempt.ts_ms));
    if let Some(view_digest) = view_digest {
        body.insert("view_digest".into(), json!(view_digest));
    }
    if !headers.is_empty() {
        body.insert("headers".into(), json!(headers));
    }
    named(body)
}

/// Whether the provider served `attempt`: a response that streamed to a complete step, over
/// HTTPS with a 2xx status or over a Responses socket. A socket attempt records its upgrade's
/// 101 as its status, since the socket has no status line per request. Every other outcome,
/// including a response cut short, is not a success to report.
pub fn attempt_served(attempt: &ModelAttempt) -> bool {
    let answered = match attempt.transport.as_deref() {
        Some("websocket") => attempt.http_status == Some(101),
        _ => attempt
            .http_status
            .is_some_and(|status| (200..300).contains(&status)),
    };
    answered
        && matches!(
            attempt.outcome,
            AttemptOutcome::Complete | AttemptOutcome::ToolArgsTrailingGarbage
        )
}

/// [`attempt_body_on`] for an attempt the provider served on `credential_id` and `account_id`,
/// the account routing admitted: a typed success (`attempt_outcome.status: "served"`). When
/// this admission was routing's test of a blocked account or credential (see the module docs),
/// it lifts that block. Always `served`, never `served_empty`: the attempt record can't tell an
/// empty reply from one whose content wasn't measured.
pub fn served_attempt_body(
    event_id: &str,
    admission_id: &str,
    attempt: &ModelAttempt,
    view_digest: Option<&str>,
    credential_id: &str,
    account_id: &str,
) -> Value {
    let served = ServedOn {
        credential_id: credential_id.to_owned(),
        account: Some(account_id.to_owned()),
    };
    let mut body = attempt_body_on(event_id, admission_id, attempt, view_digest, Some(&served));
    if body["kind"] == "attempt" {
        body["attempt_outcome"] = json!({ "status": "served" });
    }
    body
}

/// `run_finished`: the run's terminal is durable. Carries the latest rate-limit headers the
/// run saw, when it saw any. Routing ends the run's lease on it. It does not carry run usage,
/// which can include estimates for stopped attempts.
pub fn run_finished_body(
    event_id: &str,
    admission_id: &str,
    run_id: &str,
    reason: RunFinishReason,
    latest_headers: Option<&BTreeMap<String, String>>,
) -> Value {
    let mut body = report("run_finished", event_id, admission_id);
    body.insert("run_id".into(), json!(run_id));
    body.insert(
        "terminal_reason".into(),
        serde_json::to_value(reason).unwrap_or(Value::Null),
    );
    body.insert("upstream_origin".into(), json!("upstream"));
    if let Some(headers) = latest_headers.filter(|headers| !headers.is_empty()) {
        body.insert("headers".into(), json!(headers));
    }
    Value::Object(body)
}

/// Retiring a placement does not finish the run. Its outcome record supplies the
/// event id, and live and recovered reports use the same header-free body.
pub fn model_placement_finished_body(event_id: &str, admission_id: &str, run_id: &str) -> Value {
    run_finished_body(
        event_id,
        admission_id,
        run_id,
        RunFinishReason::Interrupted,
        None,
    )
}

/// A provider refusal that makes the admitted credential unusable for every runner.
pub fn credential_refused_body(
    event_id: &str,
    admission_id: &str,
    credential_id: Option<&str>,
    provider_code: Option<&str>,
) -> Value {
    let mut body = report("credential_refused", event_id, admission_id);
    if let Some(credential_id) = credential_id {
        body.insert("credential_id".into(), json!(credential_id));
    }
    if let Some(provider_code) = provider_code {
        body.insert("provider_code".into(), json!(provider_code));
    }
    Value::Object(body)
}

/// `scoped_not_found`: the vault did not serve the credential routing chose. Routing excludes
/// that account for this admission only.
pub fn scoped_not_found_body(
    event_id: &str,
    admission_id: &str,
    credential_id: &str,
    view_digest: &str,
) -> Value {
    let mut body = report("scoped_not_found", event_id, admission_id);
    body.insert("credential_id".into(), json!(credential_id));
    body.insert("view_digest".into(), json!(view_digest));
    Value::Object(body)
}

mod paid_continuation;
mod payment_refusal;
pub use paid_continuation::paid_continue_request;

enum ReportEvent {
    Started {
        wal_seq: u64,
    },
    /// The account and credential routing admitted the run on, from its `route.account_for`
    /// answer.
    Admitted {
        account_id: String,
        credential_id: String,
    },
    /// The model routing admitted the run for, and the names it admitted it under.
    AdmittedTarget(AdmittedTarget),
    Attempt {
        wal_seq: u64,
        attempt: Box<ModelAttempt>,
        served: Option<ServedOn>,
    },
    Finished {
        wal_seq: u64,
        reason: RunFinishReason,
        completed: Option<tokio::sync::oneshot::Sender<bool>>,
    },
    Backoff {
        wal_seq: u64,
        retry_after_secs: f64,
    },
    CredentialRefused {
        wal_seq: u64,
        terminal: payment_refusal::Terminal,
    },
    Moved {
        wal_seq: u64,
        credential_id: String,
        account: Option<String>,
    },
    Replaced {
        admission_id: String,
        served: ServedOn,
    },
}

/// One run's reports. The run loop's hooks queue events here; a task of its own sends them, in
/// order, each only once the record it names is durable.
pub struct RunReporter {
    tx: tokio::sync::mpsc::UnboundedSender<ReportEvent>,
}

fn held_admission_id(decision: &AccountDecision) -> Option<&str> {
    if decision.path == broca_records::record::ACCOUNT_DECISION_ROUTED {
        decision.admission_id.as_deref()
    } else {
        None
    }
}

impl RunReporter {
    /// Report only an allocation routing granted to this runner. Older static decisions can
    /// contain fabricated admission ids; their presence must not enable live or recovery reports.
    /// Reports name records by the run's session id (`session_id`) and each record's sequence
    /// number.
    pub fn start_for_decision(
        client: Arc<RoutingClient>,
        decision: &AccountDecision,
        run_id: String,
        view_digest: Option<String>,
        durable_head: Arc<AtomicU64>,
        session_id: Option<String>,
    ) -> Option<Arc<Self>> {
        let admission_id = held_admission_id(decision)?.to_owned();
        Some(Self::start_named(
            client,
            admission_id,
            run_id,
            view_digest,
            durable_head,
            session_id,
        ))
    }

    /// Start reporting run `run_id`, known to routing as `admission_id`, whose records reports
    /// name by `session_id`. `durable_head` is the sequence of the session's last durable
    /// record. `view_digest` is the listing digest the run's credential was chosen from, when
    /// this process chose it.
    pub fn start(
        client: Arc<RoutingClient>,
        admission_id: String,
        run_id: String,
        view_digest: Option<String>,
        durable_head: Arc<AtomicU64>,
        session_id: String,
    ) -> Arc<Self> {
        Self::start_named(
            client,
            admission_id,
            run_id,
            view_digest,
            durable_head,
            Some(session_id),
        )
    }

    fn start_named(
        client: Arc<RoutingClient>,
        admission_id: String,
        run_id: String,
        view_digest: Option<String>,
        durable_head: Arc<AtomicU64>,
        store_session: Option<String>,
    ) -> Arc<Self> {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ReportEvent>();
        tokio::spawn(async move {
            let mut view_digest = view_digest;
            let mut admission_id = admission_id;
            // The credential and account routing knows the run by, which a typed success must
            // name. Known when this process asked routing (the admission's answer, then any
            // move's offer); unknown for a run resumed after a restart, which then names what the
            // attempt's own record holds, if that names an account.
            let mut routed: Option<ServedOn> = None;
            // The model this run's admission was asked for, once the executor names it; an
            // attempt's model retirement is reported only for that model.
            let mut admitted_target: Option<AdmittedTarget> = None;
            let mut latest_headers: Option<BTreeMap<String, String>> = None;
            let mut last_failed_attempt_at_ms: Option<u64> = None;
            let mut proof = None;
            // Since when routing has taken no report of this run.
            let mut refused_since: Option<tokio::time::Instant> = None;
            while let Some(event) = rx.recv().await {
                match event {
                    ReportEvent::Replaced {
                        admission_id: replacement,
                        served,
                    } => {
                        admission_id = replacement;
                        routed = Some(served);
                        latest_headers = None;
                        last_failed_attempt_at_ms = None;
                        proof = None;
                    }
                    ReportEvent::Admitted {
                        account_id,
                        credential_id,
                    } => {
                        proof = None;
                        routed = Some(ServedOn {
                            credential_id,
                            account: Some(account_id),
                        })
                    }
                    ReportEvent::AdmittedTarget(target) => {
                        // Only this run's own admission was asked for its model: a run that
                        // reuses an earlier run's admission names that run's id instead.
                        if is_of_run(&admission_id, &run_id) {
                            admitted_target = Some(target);
                        }
                    }
                    ReportEvent::Started { wal_seq } => {
                        let Some(id) =
                            event_id_or_count(&client, store_session.as_deref(), wal_seq)
                        else {
                            continue;
                        };
                        client
                            .observe_until_taken(
                                admission_started_body(&id, &admission_id, &run_id),
                                &mut refused_since,
                            )
                            .await;
                    }
                    ReportEvent::Backoff {
                        wal_seq,
                        retry_after_secs,
                    } => {
                        let Some(observed_at_ms) = last_failed_attempt_at_ms else {
                            continue;
                        };
                        let delay_ms = (retry_after_secs * 1000.0).ceil();
                        if !delay_ms.is_finite() || delay_ms < 0.0 || delay_ms >= u64::MAX as f64 {
                            continue;
                        }
                        let Some(retry_at_ms) = observed_at_ms.checked_add(delay_ms as u64) else {
                            continue;
                        };
                        if let Some(id) =
                            event_id_or_count(&client, store_session.as_deref(), wal_seq)
                        {
                            let mut body = report(
                                "transient_backoff",
                                &format!("{id}:backoff"),
                                &admission_id,
                            );
                            body.insert("retry_at_ms".into(), json!(retry_at_ms));
                            client
                                .observe_until_taken(Value::Object(body), &mut refused_since)
                                .await;
                        }
                    }
                    ReportEvent::CredentialRefused { wal_seq, terminal } => {
                        if !terminal.refuses(proof.take(), routed.as_ref()) {
                            continue;
                        }
                        if let Some(id) =
                            event_id_or_count(&client, store_session.as_deref(), wal_seq)
                        {
                            client
                                .observe_until_taken(
                                    credential_refused_body(
                                        &format!("{id}:credential_refused"),
                                        &admission_id,
                                        terminal.credential_id.as_deref(),
                                        terminal.code.as_deref(),
                                    ),
                                    &mut refused_since,
                                )
                                .await;
                        }
                    }
                    ReportEvent::Attempt {
                        wal_seq,
                        attempt,
                        served,
                    } => {
                        last_failed_attempt_at_ms = None;
                        proof = None;
                        if !attempt.account_observation.ratelimit_headers.is_empty() {
                            latest_headers =
                                Some(attempt.account_observation.ratelimit_headers.clone());
                        }
                        if !wait_durable(&durable_head, wal_seq).await {
                            client.counters.bump("observe_failed");
                            tracing::warn!(
                                target: "accounts",
                                run_id = %run_id,
                                wal_seq,
                                "a run's attempt record never became durable; its account report is dropped",
                            );
                            continue;
                        }
                        let Some(id) =
                            event_id_or_count(&client, store_session.as_deref(), wal_seq)
                        else {
                            continue;
                        };
                        proof =
                            payment_refusal::Proof::from_durable_attempt(&attempt, served.as_ref());
                        // Only a failed final attempt can block its account. A successful or
                        // cancelled attempt clears older failures before an internal error can
                        // reuse their receipt time. Attempt records do not link terminal causes:
                        // an unrelated internal error after a final failed attempt can still
                        // cause a five-second false block. This bounded cost is accepted instead
                        // of adding a separate core signal identifying the error that ended the run.
                        // Only the observing process holds receipt evidence. After a restart,
                        // the abandoned run finishes as Interrupted, with no reconstructed
                        // transient report. Never substitute record or report time for a receipt.
                        // An attempt that never connected (`ConnectFailed`) is left out: it got no
                        // answer from the provider, so it says nothing about the login, and a
                        // backoff on it would fence that login for every session. Routing agreed
                        // these reports judge only the login.
                        last_failed_attempt_at_ms = matches!(
                            &attempt.outcome,
                            AttemptOutcome::EofBeforeCompletion
                                | AttemptOutcome::ChunkError
                                | AttemptOutcome::IdleTimeout
                                | AttemptOutcome::SocketSilent
                                | AttemptOutcome::ContentTimeout
                                | AttemptOutcome::ByteLimit
                                | AttemptOutcome::DecodeError
                                | AttemptOutcome::RateFloor
                                | AttemptOutcome::HttpError
                                | AttemptOutcome::ProviderError
                                | AttemptOutcome::HeaderTimeout
                                | AttemptOutcome::NoStatus
                        )
                        .then_some(attempt.account_observation.failure_received_at_ms)
                        .flatten();
                        let success = routed
                            .as_ref()
                            .or(served.as_ref())
                            .filter(|_| attempt_served(&attempt))
                            .and_then(|on| {
                                on.account
                                    .as_deref()
                                    .map(|account| (on.credential_id.as_str(), account))
                            });
                        let body = match success {
                            Some((credential_id, account_id)) => served_attempt_body(
                                &id,
                                &admission_id,
                                &attempt,
                                view_digest.as_deref(),
                                credential_id,
                                account_id,
                            ),
                            None => attempt_body_on(
                                &id,
                                &admission_id,
                                &attempt,
                                view_digest.as_deref(),
                                served.as_ref(),
                            ),
                        };
                        client.observe_until_taken(body, &mut refused_since).await;
                        if let Some(body) = admitted_target.as_ref().and_then(|target| {
                            model_retired_body(&id, &admission_id, target, &attempt)
                        }) {
                            client.observe_until_taken(body, &mut refused_since).await;
                        }
                    }
                    ReportEvent::Moved {
                        wal_seq,
                        credential_id,
                        account,
                    } => {
                        // What the run saw on the account it left is not the new account's: the
                        // run's end reports only rate-limit headers seen after the move, and
                        // attempts on the new account name no listing digest, since its
                        // credential was offered by routing, not chosen from a listing here.
                        latest_headers = None;
                        proof = None;
                        view_digest = None;
                        routed = Some(ServedOn {
                            credential_id: credential_id.clone(),
                            account: account.clone(),
                        });
                        if let Some(id) =
                            event_id_or_count(&client, store_session.as_deref(), wal_seq)
                        {
                            client
                                .observe_until_taken(
                                    admission_moved_body(
                                        &id,
                                        &admission_id,
                                        &run_id,
                                        &credential_id,
                                        account.as_deref(),
                                    ),
                                    &mut refused_since,
                                )
                                .await;
                        }
                    }
                    ReportEvent::Finished {
                        wal_seq,
                        reason,
                        completed,
                    } => {
                        let id = event_id_or_count(&client, store_session.as_deref(), wal_seq);
                        if let Some(completed) = completed {
                            let acknowledged = if let Some(id) = id {
                                // This end can be replayed during recovery under the same id,
                                // so it cannot carry quota headers known only in memory.
                                client
                                    .observe_model_placement_finished(
                                        model_placement_finished_body(&id, &admission_id, &run_id),
                                    )
                                    .await
                            } else {
                                false
                            };
                            let _ = completed.send(acknowledged);
                        } else if let Some(id) = id {
                            client
                                .observe_until_taken(
                                    run_finished_body(
                                        &id,
                                        &admission_id,
                                        &run_id,
                                        reason,
                                        latest_headers.as_ref(),
                                    ),
                                    &mut refused_since,
                                )
                                .await;
                        }
                        break;
                    }
                }
            }
        });
        Arc::new(Self { tx })
    }

    /// The run's terminal, at `wal_seq`, is durable. Sent after every report already queued.
    pub fn finish(&self, wal_seq: u64, reason: RunFinishReason) {
        let _ = self.tx.send(ReportEvent::Finished {
            wal_seq,
            reason,
            completed: None,
        });
    }

    /// Wait for the report lane to offer an admission's end before a new
    /// question competes for the same placement.
    pub fn finish_placement(&self, wal_seq: u64) -> tokio::sync::oneshot::Receiver<bool> {
        let (completed, result) = tokio::sync::oneshot::channel();
        let _ = self.tx.send(ReportEvent::Finished {
            wal_seq,
            reason: RunFinishReason::Interrupted,
            completed: Some(completed),
        });
        result
    }

    /// The run moved, at a quota wall, to the account routing offered; the record naming it, at
    /// `wal_seq`, is durable. Queued once, behind the refused attempt's report and ahead of any
    /// attempt on the new account, and sent once: routing counts it as the offer being used.
    pub fn moved(&self, wal_seq: u64, selection: &broca_records::record::AuthSelection) {
        let _ = self.tx.send(ReportEvent::Moved {
            wal_seq,
            credential_id: selection.credential_id.clone(),
            account: if broca_session_loop::account_move::paid::continues_on_another_paid_key() {
                payment_refusal::account_for_report(selection)
            } else {
                selection.account_ref.clone()
            },
        });
    }

    /// Report an uncleared transient using the final attempt's receipt time. Account limits
    /// have their own reports; other transients use the structured retry delay or five seconds.
    /// Exhausted transport failures use their shared transient classification. A run that ended for
    /// its model list says nothing about the account, so the account isn't held back for it.
    /// The executor calls this only for an error finish on a run admitted by routing.
    pub fn terminal_transient(&self, wal_seq: u64, error: &broca_protocol::ProviderError) {
        if error.class.shared_class() == ErrorClass::Transient
            && !error.is_account_limit_exhausted()
            && error.provider_code.as_deref() != Some(CATALOG_WITHDRAWN)
            && !payment_refusal::payment(error.status, error.provider_code.as_deref())
        {
            let _ = self.tx.send(ReportEvent::Backoff {
                wal_seq,
                retry_after_secs: error.retry_after_secs.unwrap_or(5.0),
            });
        }
    }

    /// Report an unrecovered refusal of the admitted credential, not a resettable limit.
    /// A policy denial makes the credential unusable; an expired subscription login needs
    /// sign-in instead. An authentication failure blocks the credential only when it is a key: a
    /// provider's own API key or a company gateway's.
    /// The executor calls this only for a routed admission's error terminal or a key's auth pause.
    pub fn terminal_credential_refused(
        &self,
        wal_seq: u64,
        error: &broca_protocol::ProviderError,
        auth_method: Option<&str>,
        credential_id: Option<&str>,
    ) {
        let _ = self.tx.send(ReportEvent::CredentialRefused {
            wal_seq,
            terminal: payment_refusal::Terminal::new(error, auth_method, credential_id),
        });
    }
}

impl broca_core::AccountReporter for RunReporter {
    fn run_started(&self, wal_seq: u64) {
        let _ = self.tx.send(ReportEvent::Started { wal_seq });
    }

    fn attempt_recorded(&self, wal_seq: u64, attempt: &ModelAttempt) {
        let _ = self.tx.send(ReportEvent::Attempt {
            wal_seq,
            attempt: Box::new(attempt.clone()),
            served: None,
        });
    }
}

impl RunReporter {
    /// Routing admitted the run on `account_id` with `credential_id`: a served attempt's typed
    /// success names them. Sent before the run's first report.
    pub fn admitted_on(&self, account_id: String, credential_id: String) {
        let _ = self.tx.send(ReportEvent::Admitted {
            account_id,
            credential_id,
        });
    }

    /// The model routing admitted the run for, under the names it was admitted with: an
    /// attempt to that model that the provider refused as retired is also reported as
    /// `model_retired`. Sent before the run's first report; without it no retirement is reported.
    pub fn admitted_target(&self, target: AdmittedTarget) {
        let _ = self.tx.send(ReportEvent::AdmittedTarget(target));
    }

    /// An attempt's record, at `wal_seq`, sent on the credential `selection` names. The report
    /// names that credential and the account that served the attempt: the one the attempt's own
    /// record names, else the selection's.
    pub fn attempt_recorded_on(
        &self,
        wal_seq: u64,
        attempt: &ModelAttempt,
        selection: Option<&broca_records::record::AuthSelection>,
    ) {
        let served = selection.map(|selection| ServedOn {
            credential_id: selection.credential_id.clone(),
            account: attempt
                .served_account_ref
                .clone()
                .or_else(|| selection.account_ref.clone()),
        });
        let _ = self.tx.send(ReportEvent::Attempt {
            wal_seq,
            attempt: Box::new(attempt.clone()),
            served,
        });
    }
}

/// The account history and the record's sequence identify an observation. Without the
/// history, count the failed observation rather than inventing a new id on a retry.
fn event_id_or_count(
    client: &RoutingClient,
    store_session: Option<&str>,
    seq: u64,
) -> Option<String> {
    let id = store_session.map(|session| format!("{session}:{seq}"));
    if id.is_none() {
        client.counters.bump("observe_failed");
        tracing::warn!(
            target: "accounts",
            seq = seq,
            "record has no session id to name it by; its account report is dropped",
        )
    }
    id
}

/// Wait until the writer's durable head reaches `wal_seq`. False when it did not within
/// [`DURABILITY_MAX_WAIT`].
async fn wait_durable(durable_head: &AtomicU64, wal_seq: u64) -> bool {
    let give_up = tokio::time::Instant::now() + DURABILITY_MAX_WAIT;
    while durable_head.load(Ordering::Acquire) < wal_seq {
        if tokio::time::Instant::now() >= give_up {
            return false;
        }
        tokio::time::sleep(DURABILITY_POLL).await;
    }
    true
}

/// The vault did not serve the credential routing chose: tell routing (which excludes that
/// account for this admission only), then re-list. When the fresh listing still names the
/// credential, the vault refused a credential it lists: raise the alarm, once per occurrence.
/// Runs in a task of its own; the admission is refused without waiting for it.
pub fn report_scoped_not_found<F>(
    client: Arc<RoutingClient>,
    admission_id: String,
    credential_id: String,
    view_digest: String,
    relist: F,
) where
    F: std::future::Future<Output = Option<Arc<ScopedList>>> + Send + 'static,
{
    client.counters.bump("scoped_not_found");
    tokio::spawn(async move {
        // No log record names a refused admission, so the event is named by the admission and
        // the moment; each occurrence is a distinct report.
        let id = format!(
            "{admission_id}:scoped_not_found:{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|elapsed| elapsed.as_millis())
                .unwrap_or_default()
        );
        client
            .observe(scoped_not_found_body(
                &id,
                &admission_id,
                &credential_id,
                &view_digest,
            ))
            .await;
        if let Some(listing) = relist.await {
            if listing
                .credentials
                .iter()
                .any(|row| row.id == credential_id)
            {
                client.counters.bump("scoped_not_found_still_listed");
                tracing::warn!(
                    target: "accounts",
                    credential_id = %credential_id,
                    admission_id = %admission_id,
                    "the vault refused a credential although its listing still names it",
                )
            }
        }
    });
}

// ------------------------------------------------------------------------------------------
// The vault listing
// ------------------------------------------------------------------------------------------

/// Process-wide charge-basis evidence, shared by the ordinary listing cache and the separate
/// vault client used by model-tool routes. Remembering each id independently prevents clients with different row
/// subsets from making one another log the same unchanged answer again.
#[derive(Default)]
pub struct ChargeBasisLog {
    last: Mutex<BTreeMap<String, (&'static str, &'static str)>>,
}

impl ChargeBasisLog {
    /// Log each model sign-in on first sight and whenever its normalized basis or source changes.
    /// Missing rows say nothing about the sign-ins a different client can see, so they are ignored.
    pub fn observe(&self, listing: &ScopedList) {
        let answers = charge_basis_log_answers(listing);
        let mut last = self.last.lock().unwrap();
        for (credential_id, answer) in answers {
            let signature = (answer.basis, answer.source);
            if last.get(&credential_id).copied() == Some(signature) {
                continue;
            }
            // Only the opaque id and normalized metadata are logged; account details and every
            // credential payload stay out of this evidence. An answer without an end time logs
            // no `until_ms` field rather than a placeholder.
            match answer.until_ms {
                Some(until_ms) => tracing::info!(
                    target: "accounts",
                    credential_id = %credential_id,
                    basis = answer.basis,
                    source = answer.source,
                    until_ms,
                    "vault charge basis answer"
                ),
                None => tracing::info!(
                    target: "accounts",
                    credential_id = %credential_id,
                    basis = answer.basis,
                    source = answer.source,
                    "vault charge basis answer"
                ),
            }
            last.insert(credential_id, signature);
        }
    }
}

/// The vault answer worth recording for a model sign-in.
#[derive(Debug, PartialEq, Eq)]
struct ChargeBasisLogAnswer {
    basis: &'static str,
    source: &'static str,
    until_ms: Option<u64>,
}

fn charge_basis_log_answers(listing: &ScopedList) -> BTreeMap<String, ChargeBasisLogAnswer> {
    listing
        .credentials
        .iter()
        .filter(|row| {
            // Exact grants can give a model key no model category (gateways, for example), while
            // older model rows can lack auth_method. Either signal includes the sign-in; explicit
            // non-model adapters and records with neither signal do not.
            (row.auth_method.is_some()
                || row
                    .categories
                    .iter()
                    .any(|category| category == MODEL_CATEGORY))
                && !row
                    .refresh_adapter
                    .as_deref()
                    .is_some_and(|adapter| NON_MODEL_REFRESH_ADAPTERS.contains(&adapter))
        })
        .map(|row| {
            (
                row.id.clone(),
                ChargeBasisLogAnswer {
                    basis: row
                        .vault_charge_basis()
                        .map_or("unknown", |basis| basis.as_str()),
                    source: row.vault_charge_basis_source().unwrap_or("unknown"),
                    until_ms: row.charge_basis_until_ms,
                },
            )
        })
        .collect()
}

/// broca's latest `credential.list_scoped` answer, the source of the candidates it sends
/// routing. Kept for [`LISTING_MAX_AGE`]; an older one is still used while a refresh runs.
#[derive(Default)]
pub struct ListingCache {
    latest: Mutex<Option<(Arc<ScopedList>, SleepAwareInstant)>>,
    changed: tokio::sync::watch::Sender<()>,
    /// The ids any listing of this process had, so that one missing now is known to be gone.
    ever_listed: Mutex<std::collections::HashSet<String>>,
    /// Set while a background refresh is in flight, so a burst of admissions starts one.
    refreshing: std::sync::atomic::AtomicBool,
    /// The credentials of the latest listing that lack account-selection metadata.
    unmapped: Arc<UnmappedCredentials>,
    /// Shared with System One's own vault client, so each sign-in's charge-basis answer is
    /// logged once on first sight and again only when it changes.
    charge_basis_log: Arc<ChargeBasisLog>,
    /// The vault's charge basis per credential, from the newest listing no invalidation has
    /// superseded. Kept apart from `latest`, which any completing listing replaces.
    pub(crate) basis: crate::listing_basis::ListingBasis,
}

impl ListingCache {
    /// A cache that shares charge-basis evidence with other vault clients in this process.
    pub fn with_charge_basis_log(charge_basis_log: Arc<ChargeBasisLog>) -> Self {
        Self {
            charge_basis_log,
            ..Self::default()
        }
    }

    /// Claim the one background refresh; false when one is already running.
    pub fn begin_refresh(&self) -> bool {
        !self.refreshing.swap(true, Ordering::AcqRel)
    }

    pub fn end_refresh(&self) {
        self.refreshing.store(false, Ordering::Release);
    }

    /// Keep `listing` as the latest, record (warning once per newly unmapped id) which of its
    /// credentials lack account-selection metadata, and log any new charge-basis answers.
    pub fn store(&self, listing: ScopedList) -> Arc<ScopedList> {
        self.unmapped.observe(&listing);
        self.charge_basis_log.observe(&listing);
        let ids = listing.credentials.iter().map(|row| row.id.clone());
        self.ever_listed.lock().unwrap().extend(ids);
        let listing = Arc::new(listing);
        *self.latest.lock().unwrap() = Some((Arc::clone(&listing), SleepAwareInstant::now()));
        self.changed.send_replace(());
        listing
    }

    /// Whether any listing of this process had the credential `id`.
    pub fn was_listed(&self, id: &str) -> bool {
        self.ever_listed.lock().unwrap().contains(id)
    }

    pub(crate) fn watch(&self) -> tokio::sync::watch::Receiver<()> {
        self.changed.subscribe()
    }

    /// The unmapped credentials of the latest listing, for `health.check`.
    pub fn unmapped(&self) -> Arc<UnmappedCredentials> {
        Arc::clone(&self.unmapped)
    }

    /// The cached listing and whether it is due for a refresh.
    pub fn get(&self) -> Option<(Arc<ScopedList>, bool)> {
        self.latest
            .lock()
            .unwrap()
            .as_ref()
            .map(|(listing, at)| (Arc::clone(listing), at.elapsed() >= LISTING_MAX_AGE))
    }
}

/// What a continue request came to, as the run acts on it.
#[derive(Debug, Clone, PartialEq)]
pub enum ContinueOutcome {
    /// Discovery, route opening or the budget ended before a request could be sent.
    NotAsked,
    /// Routing answered with an offer, a hold or a refusal. A routing error body (an
    /// `invalid_request`, say) reads as a refusal under the error's code.
    Answered(cortexkit_role_routing::account_continue::ContinueAnswer),
    /// Routing doesn't serve continuation, or that couldn't be told: nothing was sent.
    NotDeclared,
    /// No usable answer: a failed route or a reply broca can't read.
    Unreachable(String),
    /// No answer before the budget ran out.
    NoAnswerWithinBudget,
    /// Routing's model list is withdrawn (see [`AccountForOutcome::CatalogWithdrawn`]).
    CatalogWithdrawn,
}

/// The continue request for a usage wall or sign-in loss, in routing's types: the run, its
/// original admission and conversation key, its predecessor decision (`Wall::predecessor`), and
/// the unavailable account with its quota evidence or sign-in observation time. `None` when the
/// selection lacks what routing needs to find the run (an admission id, a conversation key).
pub fn continue_request(
    wall: &broca_session_loop::account_move::Wall<'_>,
) -> Option<cortexkit_role_routing::account_continue::ContinueRequest> {
    use cortexkit_role_routing::account_continue::{ContinueRequest, ExhaustedAccount};
    let decision = wall.selection.account_decision.as_ref()?;
    let mut exhausted = ExhaustedAccount::new(
        wall.credential_id,
        wall.account,
        wall.limit_window,
        wall.observed_at_ms,
    );
    if let Some(resets_at_ms) = wall.resets_at_ms {
        exhausted = exhausted.with_resets_at_ms(resets_at_ms);
    }
    if let Some(retry_after_s) = wall.retry_after_s {
        exhausted = exhausted.with_retry_after_s(retry_after_s);
    }
    let selection_id = if wall.limit_window == "signed_out" {
        // Every credential re-check is a new eligibility question. Transport retries keep
        // this serialized request and its id. Without entropy there is no safe fresh question.
        let mut bytes = [0u8; 16];
        getrandom::fill(&mut bytes).ok()?;
        format!(
            "sign-in-{}",
            bytes
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        )
    } else {
        continue_selection_id(wall)
    };
    Some(
        ContinueRequest::new(
            wall.run_id,
            decision.admission_id.as_deref()?,
            decision.conversation_key.as_deref()?,
            wall.predecessor,
            exhausted,
            selection_id,
        )
        .with_head_turn(wall.head_turn),
    )
}

/// The `selection_id` of a continue request: derived from the run, the step and the refused
/// attempt's record, so it names this wall and is the same for every transport retry of one
/// question, and from whether this is the wall's second question (asked after an offer lapsed)
/// and how often the run waited for a saved reset, since routing must check each of those
/// afresh. 32 hex digits keep it far inside routing's length bound.
pub fn continue_selection_id(wall: &broca_session_loop::account_move::Wall<'_>) -> String {
    use sha2::Digest as _;
    let mut question = format!(
        "broca-account-continue-v1\0{}\0{}\0{}\0{}",
        wall.run_id,
        wall.step_id,
        wall.attempt_seq,
        u8::from(wall.reask)
    );
    if wall.waited > 0 {
        question.push_str(&format!("\0waited\0{}", wall.waited));
    }
    let digest = sha2::Sha256::digest(question.as_bytes());
    let hex: String = digest[..16]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("wall-{hex}")
}

impl RoutingClient {
    /// [`Self::account_continue`], asked only when routing serves continuation: it is known to
    /// declare `account_continue` and `account_continue_resume`, plus
    /// `account_continue_signed_out` for a sign-in question. An unknown description, or one
    /// that doesn't arrive by `deadline`, counts as no, and then nothing is sent.
    pub async fn account_continue_if_served(
        &self,
        request: &cortexkit_role_routing::account_continue::ContinueRequest,
        deadline: tokio::time::Instant,
    ) -> ContinueOutcome {
        self.account_continue_for_turn(request, deadline, None)
            .await
    }

    pub async fn account_continue_for_turn(
        &self,
        request: &cortexkit_role_routing::account_continue::ContinueRequest,
        deadline: tokio::time::Instant,
        refuse_spend_limit: Option<bool>,
    ) -> ContinueOutcome {
        let card = match self.continuation_card(refuse_spend_limit, deadline).await {
            Ok(card) => card,
            Err(outcome) => return outcome,
        };
        let serves = tokio::time::timeout_at(deadline, async {
            self.answers_moved_runs_with_current_account().await
                && (request.exhausted.limit_window != "signed_out"
                    || self
                        .capability(
                            cortexkit_role_routing::capabilities::ACCOUNT_CONTINUE_SIGNED_OUT,
                        )
                        .await
                        == crate::routing_capabilities::CapabilitySupport::Declared)
        })
        .await
        .unwrap_or(false);
        self.send_continuation(serves, request, deadline, card)
            .await
    }

    /// Asks routing for another account after a usage wall or sign-in loss, by
    /// `route.account_for` with `mode: "continue"`, over the admission route, giving up
    /// at `deadline`. `routing_serves_continuation` is true only when routing declares both
    /// `account_continue` and `account_continue_resume` (unknown counts as false); otherwise
    /// nothing is sent.
    pub async fn account_continue(
        &self,
        routing_serves_continuation: bool,
        request: &cortexkit_role_routing::account_continue::ContinueRequest,
        deadline: tokio::time::Instant,
    ) -> ContinueOutcome {
        self.send_continuation(routing_serves_continuation, request, deadline, false)
            .await
    }

    async fn send_continuation(
        &self,
        routing_serves_continuation: bool,
        request: &cortexkit_role_routing::account_continue::ContinueRequest,
        deadline: tokio::time::Instant,
        card_never: bool,
    ) -> ContinueOutcome {
        if !routing_serves_continuation {
            self.counters.bump("continue_not_declared");
            return ContinueOutcome::NotDeclared;
        }
        // A router that doesn't declare `account_head_turn` refuses the member, so a head's turn
        // asks it as any other run; a description that can't be read counts as not declared.
        let unmarked;
        let request = if !paid_continuation::is_paid(request)
            && request.head_turn
            && tokio::time::timeout_at(
                deadline,
                self.capability(cortexkit_role_routing::capabilities::ACCOUNT_HEAD_TURN),
            )
            .await
                != Ok(crate::routing_capabilities::CapabilitySupport::Declared)
        {
            unmarked = request.clone().with_head_turn(false);
            &unmarked
        } else {
            request
        };
        let mut rpc = json!({ "method": ACCOUNT_FOR_OP, "params": request });
        if card_never {
            rpc["params"]["card"] = json!(cortexkit_role_routing::account::AccountCard::Never);
        }
        let body = match serde_json::to_vec(&rpc) {
            Ok(body) => body,
            Err(error) => return ContinueOutcome::Unreachable(format!("encode request: {error}")),
        };
        // Check every required capability again on the route the request goes out on.
        let mut declarations = vec![
            cortexkit_role_routing::capabilities::ACCOUNT_CONTINUE,
            crate::routing_capabilities::ACCOUNT_CONTINUE_RESUME,
        ];
        if request.exhausted.limit_window == "signed_out" {
            declarations.push(cortexkit_role_routing::capabilities::ACCOUNT_CONTINUE_SIGNED_OUT);
        }
        paid_continuation::require(request, card_never, &mut declarations);
        let started = std::sync::atomic::AtomicBool::new(false);
        let sent = self
            .transport
            .request_where_declared(body, &declarations, &started);
        let outcome = match tokio::time::timeout_at(deadline, sent).await {
            Err(_) if !started.load(Ordering::Acquire) => ContinueOutcome::NotAsked,
            Err(_) => ContinueOutcome::NoAnswerWithinBudget,
            Ok(None) => ContinueOutcome::NotDeclared,
            Ok(Some(Err(_))) if !started.load(Ordering::Acquire) => ContinueOutcome::NotAsked,
            Ok(Some(Err(cause))) => ContinueOutcome::Unreachable(cause),
            Ok(Some(Ok(reply))) => match classify_continue_reply(reply) {
                ContinueOutcome::Answered(answer)
                    if continue_code(&answer).is_some_and(|code| self.refused_for_list(code)) =>
                {
                    ContinueOutcome::CatalogWithdrawn
                }
                outcome => outcome,
            },
        };
        self.counters.bump(match &outcome {
            ContinueOutcome::Answered(_) | ContinueOutcome::CatalogWithdrawn => "continue_answered",
            ContinueOutcome::NotDeclared => "continue_not_declared",
            ContinueOutcome::Unreachable(_) => "continue_unreachable",
            ContinueOutcome::NoAnswerWithinBudget => "continue_no_answer_within_budget",
            ContinueOutcome::NotAsked => "continue_unreachable",
        });
        outcome
    }
}

/// Routing's code on an answer that offers no account.
fn continue_code(
    answer: &cortexkit_role_routing::account_continue::ContinueAnswer,
) -> Option<&str> {
    use cortexkit_role_routing::account_continue::ContinueAnswer;
    match answer {
        ContinueAnswer::Refuse(refusal) => Some(&refusal.routing_code),
        ContinueAnswer::Hold(hold) => Some(&hold.routing_code),
        _ => None,
    }
}

/// Reads one continue reply: `result` is the tagged answer. An error body under one of the
/// codes routing's contract names for its own refusals (`RefusalCode`) is routing refusing the
/// question, read as a refusal under that code. Known message-plane errors mean routing did
/// not receive the request, so they are `NotAsked`, even if the frame reached the daemon.
/// Other unreadable answers are `Unreachable`, with no continuation answer on the run's error.
pub fn classify_continue_reply(reply: Result<Vec<u8>, Vec<u8>>) -> ContinueOutcome {
    use cortexkit_role_routing::account_continue::{ContinueAnswer, ContinueRefusal};
    match reply {
        Ok(body) => {
            #[derive(Deserialize)]
            struct Response {
                result: ContinueAnswer,
            }
            match serde_json::from_slice::<Response>(&body) {
                Ok(response) => ContinueOutcome::Answered(response.result),
                Err(error) => {
                    ContinueOutcome::Unreachable(format!("continue answer did not decode: {error}"))
                }
            }
        }
        Err(body) => match serde_json::from_slice::<ErrorBodyView>(&body) {
            Ok(error) if is_message_plane_code(&error.code) => ContinueOutcome::NotAsked,
            Ok(error) if is_routing_refusal(&error.code) => {
                ContinueOutcome::Answered(ContinueAnswer::Refuse(ContinueRefusal::new(
                    error.code,
                    error.detail.unwrap_or(Value::Null),
                )))
            }
            Ok(error) => ContinueOutcome::Unreachable(format!(
                "the continue question was answered {} by the route, not by routing",
                error.code
            )),
            Err(decode) => {
                ContinueOutcome::Unreachable(format!("error reply is not an error body: {decode}"))
            }
        },
    }
}

/// The codes a route's error frame carries when the daemon (or broca's own side of the route)
/// answered instead of routing: the target is warming, reloading, gone or timed out, the
/// channel or route epoch is unknown, or no single routing provider is listed. Such a reply
/// says routing wasn't reached, never what routing decided. Any other code is routing's.
const MESSAGE_PLANE_CODES: [&str; 11] = [
    "module_warming",
    "module_reloading",
    "target_unavailable",
    "module_timeout",
    "unknown_channel",
    "stale_route_epoch",
    "unknown_module",
    "module_removed",
    "module_no_protocol",
    "routing_unavailable",
    "routing_ambiguous",
];

pub(crate) fn is_message_plane_code(code: &str) -> bool {
    MESSAGE_PLANE_CODES.contains(&code)
}

/// Whether an error body's `code` is routing's own refusal: a code routing's contract names,
/// other than the two a consumer answers for itself when it can't find routing at all.
fn is_routing_refusal(code: &str) -> bool {
    use cortexkit_role_routing::errors::{RefusalCode, CONSUMER_CODES};
    RefusalCode::parse(code).is_known() && !CONSUMER_CODES.contains(&code)
}

#[cfg(test)]
#[path = "account_routing_tests.rs"]
pub(crate) mod tests;
