use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use broca_catalog::runtime::CreditPriceInput;
use broca_catalog::{
    CatalogCache, CatalogSnapshot, InstallStep, PackedCatalogResponse, FUSIFORM_FACT_PREFIXES,
};
use broca_diagnostics::JobKind;
use broca_protocol::BindIdentity;
use broca_subc::{ConnError, RouteHandle, SubcConnection};
use fusiform_protocol::CODE_CATALOG_WITHDRAWN;
use serde::de::value::MapDeserializer;
use serde::Deserialize;
use serde_json::value::RawValue;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{sleep_until, timeout_at, Instant};

use crate::catalog_trust::{CatalogTrustReader, TrustCheck, TrustDecision};

mod chatgpt;
mod credit_prices;
mod list_thread;

use list_thread::ListThread;

pub const FUSIFORM_MODULE_ID: &str = "fusiform";
pub const FUSIFORM_CATALOG_TOOL: &str = "catalog.get";
pub const CATALOG_POLL_INTERVAL: Duration = Duration::from_secs(30 * 60);
const CATALOG_WARMUP: Duration = Duration::from_secs(10 * 60);
const MAX_CATALOG_PAGES: usize = 256;
const MAX_CATALOG_BYTES: usize = 64 * 1024 * 1024;
const MAX_CATALOG_PASSES: usize = 3;
/// A reply up to this size is checked where it arrives. Changing threads for it costs more than
/// it saves, and only a page of the list is larger.
const SMALL_REPLY_BYTES: usize = 64 * 1024;
// Bound the delay for work that needs the catalog before it can proceed.
const REQUESTED_REFRESH_BUDGET: Duration = Duration::from_secs(10);
// Startup and periodic polls have no caller to delay. A busy host should still be able to
// finish reading its first list rather than timing out on each poll.
const BACKGROUND_REFRESH_BUDGET: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PollError {
    Transport(String),
    RouteProtocol(String),
    Protocol(String),
    Refused {
        code: Option<String>,
        reason: String,
    },
    Withdrawn,
    TimedOut,
    WaitTimedOut,
    Cache(String),
}

impl std::fmt::Display for PollError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Transport(error) | Self::RouteProtocol(error) => {
                write!(f, "fusiform transport: {error}")
            }
            Self::Protocol(error) => write!(f, "fusiform protocol: {error}"),
            Self::Refused { reason, .. } => write!(f, "fusiform refused: {reason}"),
            Self::Withdrawn => write!(f, "fusiform refused: {CODE_CATALOG_WITHDRAWN}"),
            Self::TimedOut => write!(f, "fusiform catalog refresh exceeded its time limit"),
            Self::WaitTimedOut => write!(f, "timed out waiting for the fusiform catalog refresh"),
            Self::Cache(error) => write!(f, "catalog cache: {error}"),
        }
    }
}

impl std::error::Error for PollError {}

/// Which transport a catalog poll is running over.
///
/// `Fake` is gated to test builds and SUBSTITUTES for the real subc route rather than adding to
/// it, so it is worth being explicit about what a `Fake`-based test does NOT establish: route
/// opening, epoch validation, and every transport failure mode are skipped by construction. The
/// refusal and equal-version rebuild logic below is well covered through this variant; the route
/// beneath it is not covered at all.
///
/// That gap is not theoretical — production has lost a poll to a stale subc route handle, which is
/// precisely the class no test here can reach. Anyone reading a green suite as evidence the poll
/// path is sound should read it as evidence the poll LOGIC is sound.
#[derive(Clone)]
enum PollRouteHandle {
    Subc(RouteHandle),
    #[cfg(test)]
    Fake,
}

trait CatalogRoute: Send + Sync {
    fn open<'a>(
        &'a self,
        module_id: &'a str,
        identity: &'a BindIdentity,
    ) -> Pin<Box<dyn Future<Output = Result<PollRouteHandle, ConnError>> + Send + 'a>>;

    /// The reply's undecoded JSON.
    fn call<'a>(
        &'a self,
        route: &'a PollRouteHandle,
        name: &'a str,
        arguments: &'a serde_json::Value,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, ConnError>> + Send + 'a>>;
}

impl CatalogRoute for SubcConnection {
    fn open<'a>(
        &'a self,
        module_id: &'a str,
        identity: &'a BindIdentity,
    ) -> Pin<Box<dyn Future<Output = Result<PollRouteHandle, ConnError>> + Send + 'a>> {
        Box::pin(async move {
            self.route_open(module_id, identity)
                .await
                .map(PollRouteHandle::Subc)
        })
    }

    fn call<'a>(
        &'a self,
        route: &'a PollRouteHandle,
        name: &'a str,
        arguments: &'a serde_json::Value,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, ConnError>> + Send + 'a>> {
        match route {
            PollRouteHandle::Subc(route) => {
                // This borrows the tool-call envelope shape to reach a module operation; no
                // model asked for it and no provider minted an id, so the request carries none.
                // The reply stays bytes until the list's own thread decodes it.
                Box::pin(self.tool_call_body(route, name, arguments))
            }
            #[cfg(test)]
            PollRouteHandle::Fake => unreachable!("real subc connection received fake route"),
        }
    }
}

/// Lazily opens and reuses the fusiform route. Construction and boot do not contact fusiform; the
/// first invocation of [`Self::poll`] is the first place route opening can occur.
pub struct CatalogPoller {
    route: Arc<dyn CatalogRoute>,
    identity: BindIdentity,
    cache: Arc<CatalogCache>,
    handle: Mutex<Option<PollRouteHandle>>,
    first_refresh: Mutex<Option<FirstRefreshHook>>,
    chatgpt_plane_failed: AtomicBool,
    read_credit_prices: bool,
    trust: Option<Arc<CatalogTrustReader>>,
    flight: Mutex<Option<(RefreshKey, RefreshReceiver)>>,
    /// Started by the first page read.
    list_thread: Arc<OnceLock<ListThread>>,
    #[cfg(test)]
    before_refresh_key: Mutex<Option<BeforeRefreshKey>>,
    #[cfg(test)]
    before_replace: Mutex<Option<BeforeReplace>>,
    #[cfg(test)]
    while_replacing: Mutex<Option<WhileReplacing>>,
}

/// Work that needs a loaded catalog and cannot run at boot because none is loaded yet.
type FirstRefreshHook = Box<dyn FnOnce(&CatalogSnapshot) + Send>;
type RefreshReceiver = watch::Receiver<Option<Result<(), PollError>>>;
#[cfg(test)]
type BeforeRefreshKey = Box<dyn FnOnce(&CatalogTrustReader) + Send>;
#[cfg(test)]
type BeforeReplace = Pin<Box<dyn Future<Output = ()> + Send>>;
#[cfg(test)]
type WhileReplacing = Box<dyn FnOnce() + Send>;

#[derive(Clone, Debug, PartialEq, Eq)]
enum RefreshKey {
    Verified(String),
    LiveLegacy,
}

impl RefreshKey {
    /// The key a list must be read under for `check` to permit it.
    ///
    /// The first refreshes on a new computer often come before Model Catalog can answer, or
    /// before it has a list. Their errors say so in the same words as a list read that fails for
    /// that reason, so the refresh loop takes both for a start that isn't finished yet.
    fn of(check: &TrustCheck) -> Result<Self, PollError> {
        match &check.decision {
            TrustDecision::Verified(record) => Ok(Self::Verified(record.id.clone())),
            TrustDecision::Legacy => Ok(Self::LiveLegacy),
            TrustDecision::Withdrawn => Err(PollError::Withdrawn),
            TrustDecision::Pending => Err(PollError::Refused {
                code: Some(CATALOG_UNAVAILABLE.into()),
                reason: "Model Catalog has no checked release yet".into(),
            }),
            TrustDecision::SavedLegacy | TrustDecision::Unreadable if !check.answered => Err(
                PollError::Transport("Model Catalog didn't answer the trust check".into()),
            ),
            TrustDecision::SavedLegacy | TrustDecision::Unreadable => Err(no_current_trust()),
        }
    }

    fn matches(&self, id: Option<&str>) -> bool {
        match self {
            Self::Verified(expected) => id == Some(expected),
            Self::LiveLegacy => id.is_none(),
        }
    }
}

struct FinishedPass {
    response: PackedCatalogResponse,
    overlays: broca_catalog::runtime::AuthMethodContextLimits,
    credit_prices: Option<CreditPriceInput>,
    page_count: usize,
    /// The key checked against every reply. The pass may replace disk and memory only while the
    /// newest usable trust result still gives this key.
    key: Option<RefreshKey>,
}

struct ReadBudget {
    deadline: Instant,
    passes_left: usize,
    pages_left: usize,
    bytes_left: usize,
    transport_retried: bool,
}

#[derive(Clone, Copy)]
enum RefreshKind {
    Requested,
    Background,
}

impl RefreshKind {
    fn budget(self) -> Duration {
        match self {
            Self::Requested => REQUESTED_REFRESH_BUDGET,
            Self::Background => BACKGROUND_REFRESH_BUDGET,
        }
    }
}

impl CatalogPoller {
    pub fn new(
        connection: Arc<SubcConnection>,
        identity: BindIdentity,
        cache: Arc<CatalogCache>,
        trust: Option<Arc<CatalogTrustReader>>,
    ) -> Self {
        Self::from_route(connection, identity, cache, trust)
    }

    fn from_route(
        route: Arc<dyn CatalogRoute>,
        identity: BindIdentity,
        cache: Arc<CatalogCache>,
        trust: Option<Arc<CatalogTrustReader>>,
    ) -> Self {
        if let Some(trust) = &trust {
            let cache = cache.clone();
            trust.follow_saved_list(move || installed_id(&cache));
        }
        Self {
            route,
            identity,
            cache,
            handle: Mutex::new(None),
            first_refresh: Mutex::new(None),
            chatgpt_plane_failed: AtomicBool::new(false),
            read_credit_prices: false,
            trust,
            flight: Mutex::new(None),
            list_thread: Arc::default(),
            #[cfg(test)]
            before_refresh_key: Mutex::new(None),
            #[cfg(test)]
            before_replace: Mutex::new(None),
            #[cfg(test)]
            while_replacing: Mutex::new(None),
        }
    }

    /// Runs `work` on the thread kept for the list, holding no async worker meanwhile. Dropping
    /// this future leaves work that has begun to finish by itself; work still waiting for the
    /// thread never runs. An error means `work` panicked or the runtime is stopping.
    async fn on_list_thread<R: Send + 'static>(
        &self,
        kind: JobKind,
        work: impl FnOnce() -> R + Send + 'static,
    ) -> Result<R, tokio::task::JoinError> {
        let thread = self.list_thread.clone();
        let runtime = tokio::runtime::Handle::current();
        let (caller, job) = list_thread::job(move || {
            // The work may ask the runtime's clock, as it could on a blocking thread.
            let _runtime = runtime.enter();
            work()
        });
        // A blocking job waits for the thread, so the watchdog's job counts include this work.
        let result = broca_diagnostics::spawn_blocking(kind, move || {
            thread.get_or_init(ListThread::start).run(job)
        })
        .await?;
        drop(caller);
        Ok(result.expect("only a job whose caller is gone has no result"))
    }

    /// Run `hook` once, with the cache's catalog, after the first poll that succeeds.
    pub fn on_first_refresh(self, hook: impl FnOnce(&CatalogSnapshot) + Send + 'static) -> Self {
        *self.first_refresh.lock().unwrap() = Some(Box::new(hook));
        self
    }

    /// Fetch memory-only credit prices alongside a verified catalog for subscription tests.
    #[doc(hidden)]
    pub fn with_credit_prices(mut self) -> Self {
        self.read_credit_prices = true;
        self
    }

    /// See [`crate::catalog_trust::ListSource::installed`].
    pub(crate) fn installed_id(&self) -> Option<Option<String>> {
        installed_id(&self.cache)
    }

    pub async fn poll(self: &Arc<Self>) -> Result<(), PollError> {
        self.poll_with_limits(MAX_CATALOG_PAGES, MAX_CATALOG_BYTES, RefreshKind::Requested)
            .await
    }

    async fn poll_background(self: &Arc<Self>) -> Result<(), PollError> {
        self.poll_with_limits(
            MAX_CATALOG_PAGES,
            MAX_CATALOG_BYTES,
            RefreshKind::Background,
        )
        .await
    }

    async fn poll_with_limits(
        self: &Arc<Self>,
        max_pages: usize,
        max_bytes: usize,
        kind: RefreshKind,
    ) -> Result<(), PollError> {
        let started = Instant::now();
        let deadline = started + kind.budget();
        let mut budget = ReadBudget {
            deadline,
            passes_left: MAX_CATALOG_PASSES,
            pages_left: max_pages,
            bytes_left: max_bytes,
            transport_retried: false,
        };
        let key = match within_refresh(deadline, self.refresh_key()).await {
            Ok(Some(key)) => key,
            // Unchecked polls have no trust key to share with other callers.
            Ok(None) => {
                let done = Self::record_outcome(self.run_poll(None, &mut budget, started).await);
                give_back_read(&budget, max_bytes).await;
                return done;
            }
            Err(error) => return Self::record_outcome(Err(error)),
        };
        let mut result = {
            let mut active = self.flight.lock().unwrap();
            match active
                .as_ref()
                .filter(|(other, rx)| *other == key && rx.has_changed().is_ok())
            {
                Some((_, rx)) => rx.clone(),
                None => {
                    let (tx, rx) = watch::channel(None);
                    *active = Some((key.clone(), rx.clone()));
                    let poller = Arc::clone(self);
                    // Dropping one wait must not cancel the shared catalog read.
                    tokio::spawn(async move {
                        let done = poller.run_until_shutdown(key, &mut budget, started).await;
                        {
                            let mut active = poller.flight.lock().unwrap();
                            if active
                                .as_ref()
                                .is_some_and(|(_, rx)| rx.same_channel(&tx.subscribe()))
                            {
                                *active = None;
                            }
                            tx.send_replace(Some(done));
                        }
                        // After the answer, so that no caller waits for this.
                        give_back_read(&budget, max_bytes).await;
                    });
                    rx
                }
            }
        };
        // The flight keeps the deadline of the poll that started it. Only a requesting caller
        // stops waiting at its own deadline; it must not report a shared failure or end the flight.
        let wait = result.wait_for(Option::is_some);
        let completed = match kind {
            RefreshKind::Requested => {
                let result = timeout_at(deadline, wait).await;
                if Instant::now() >= deadline {
                    return Err(PollError::WaitTimedOut);
                }
                result.map_err(|_| PollError::WaitTimedOut)?
            }
            RefreshKind::Background => wait.await,
        };
        let finished = completed
            .map_err(|error| PollError::Transport(format!("catalog refresh stopped: {error}")))?
            .clone();
        finished.expect("refresh published its result")
    }

    /// Run a poll whose replies are judged by trust. Such a reply can be the first to say that
    /// the list was withdrawn, so a shutdown stops the poll before it records a clean stop.
    async fn run_until_shutdown(
        &self,
        key: RefreshKey,
        budget: &mut ReadBudget,
        started: Instant,
    ) -> Result<(), PollError> {
        let trust = self.trust.as_ref().expect("a trust key came from a check");
        match trust
            .while_open(self.run_poll(Some(key), budget, started))
            .await
        {
            Some(result) => Self::record_outcome(result),
            None => Err(no_current_trust()),
        }
    }

    async fn refresh_key(&self) -> Result<Option<RefreshKey>, PollError> {
        let Some(trust) = &self.trust else {
            return Ok(None);
        };
        let check = trust.check().await;
        // Let tests publish a newer observation in the gap between the check and its use.
        #[cfg(test)]
        if let Some(before_key) = self.before_refresh_key.lock().unwrap().take() {
            before_key(trust);
        }
        let key = RefreshKey::of(&check)?;
        if !trust.is_current(&check) {
            return Err(no_current_trust());
        }
        Ok(Some(key))
    }

    fn record_outcome(result: Result<(), PollError>) -> Result<(), PollError> {
        if let Err(error) = &result {
            let code = match error {
                PollError::Transport(_) | PollError::RouteProtocol(_) | PollError::TimedOut => {
                    "catalog_transport"
                }
                PollError::Protocol(_) => "catalog_protocol",
                PollError::Refused { .. } | PollError::Withdrawn => "catalog_refused",
                PollError::Cache(_) => "catalog_cache_refused",
                PollError::WaitTimedOut => return result,
            };
            broca_module::diagnostics::CATALOG_REFUSALS.record(broca_module::diagnostics::Event {
                at_ms: broca_module::diagnostics::now_ms(),
                module: FUSIFORM_MODULE_ID.into(),
                code: code.into(),
            });
        }
        result
    }

    async fn run_poll(
        &self,
        mut key: Option<RefreshKey>,
        budget: &mut ReadBudget,
        started: Instant,
    ) -> Result<(), PollError> {
        loop {
            let pass = within_refresh(budget.deadline, self.read_passes(key, budget)).await?;
            match self
                .install_pass(pass, budget.deadline, started.into_std())
                .await
            {
                Ok(()) => return Ok(()),
                Err(ReadError::Changed(reason)) => key = self.restart_key(budget, reason).await?,
                Err(ReadError::Failed(error)) => return Err(error),
            }
        }
    }

    /// The key for another pass after one was discarded for `reason`, if the limits allow one.
    async fn restart_key(
        &self,
        budget: &ReadBudget,
        reason: String,
    ) -> Result<Option<RefreshKey>, PollError> {
        if budget.passes_left == 0 {
            return Err(PollError::Refused {
                code: None,
                reason: format!("catalog.get snapshot restart limit exceeded: {reason}"),
            });
        }
        within_refresh(budget.deadline, self.refresh_key()).await
    }

    /// Install a complete pass, unless trust or time runs out before it replaces anything.
    /// [`ReadError::Changed`] means that the list is now another one, so the pass is discarded.
    ///
    /// The install waits for other writers and for the disk on the list's thread, which cannot be
    /// cancelled. So that thread asks here before each step, and once this function has given up,
    /// it finds nobody to answer and writes nothing.
    async fn install_pass(
        &self,
        pass: FinishedPass,
        deadline: Instant,
        poll_started: std::time::Instant,
    ) -> Result<(), ReadError> {
        let FinishedPass {
            response,
            overlays,
            credit_prices,
            page_count,
            key,
        } = pass;
        debug_assert!(key
            .as_ref()
            .is_none_or(|key| key.matches(response.trust_id.as_deref())));
        let (ask, mut asked) = mpsc::channel::<(InstallStep, oneshot::Sender<_>)>(1);
        let trust = self.trust.clone();
        #[cfg(test)]
        let mut while_replacing = self.while_replacing.lock().unwrap().take();
        let may_install = move |step| loop {
            let (answer, answered) = oneshot::channel::<Option<TrustCheck>>();
            if ask.blocking_send((step, answer)).is_err() {
                return false;
            }
            let Some(check) = wait_for_answer(&ask, answered) else {
                return false;
            };
            // The answer may have expired or been overtaken on its way to this thread. Then ask
            // for a newer one instead of losing a pass that may still be right.
            if Instant::now() < deadline
                && trust
                    .as_ref()
                    .zip(check.as_ref())
                    .is_none_or(|(trust, check)| trust.is_current(check))
            {
                // Let tests hold the thread after its last question, as a slow disk would.
                #[cfg(test)]
                if step == InstallStep::Replace {
                    if let Some(hold) = while_replacing.take() {
                        hold();
                    }
                }
                return true;
            }
        };
        let cache = self.cache.clone();
        let span = tracing::Span::current();
        let mut install = std::pin::pin!(self.on_list_thread(JobKind::StoreWrite, move || {
            span.in_scope(|| {
                cache.refresh_polled_with_credit_prices(
                    response,
                    overlays,
                    credit_prices,
                    page_count,
                    poll_started,
                    may_install,
                )
            })
        }));
        // Once the last step is allowed, the pass may already be replacing the old list. Wait for
        // that to end rather than report a time-out for a list that was installed.
        let mut replacing = false;
        let installed = loop {
            tokio::select! {
                installed = &mut install => break installed,
                Some((step, answer)) = asked.recv() => {
                    // Let tests hold a pass whose new copy is on disk beside the old one.
                    #[cfg(test)]
                    if step == InstallStep::Replace {
                        let hold = self.before_replace.lock().unwrap().take();
                        if let Some(hold) = hold {
                            hold.await;
                        }
                    }
                    let check = self.confirm_key(key.as_ref(), deadline).await?;
                    replacing = step == InstallStep::Replace;
                    let _ = answer.send(check);
                }
                () = sleep_until(deadline), if !replacing => {
                    return Err(PollError::TimedOut.into());
                }
            }
        };
        installed
            .map_err(|error| PollError::Cache(format!("catalog install stopped: {error}")))?
            .map_err(|error| PollError::Cache(error.to_string()))?;
        if let Some(trust) = &self.trust {
            trust.saved_list_replaced();
        }
        if let Ok(catalog) = self.cache.snapshot() {
            let hook = self.first_refresh.lock().unwrap().take();
            if let Some(hook) = hook {
                hook(&catalog);
            }
        }
        Ok(())
    }

    /// A trust check under which a list read under `key` may still be installed. The check is
    /// read again if the last one has expired. `None` means that trust is not checked at all.
    async fn confirm_key(
        &self,
        key: Option<&RefreshKey>,
        deadline: Instant,
    ) -> Result<Option<TrustCheck>, ReadError> {
        within_refresh(deadline, async {
            let Some(trust) = &self.trust else {
                return Ok(Ok(None));
            };
            let check = trust.check().await;
            let current = RefreshKey::of(&check)?;
            Ok(if key == Some(&current) {
                Ok(Some(check))
            } else {
                Err(ReadError::Changed(
                    "the catalog trust id changed before the list was installed".into(),
                ))
            })
        })
        .await?
    }

    /// Remember that Model Catalog refused a read as withdrawn, and wait until that is saved.
    /// A write that fails or stalls holds the caller for a bounded time only; the refusal then
    /// stays in memory while the write is retried.
    async fn remember_withdrawal(&self, deadline: Instant) {
        if let Some(trust) = &self.trust {
            trust.note_withdrawal();
            let _ = timeout_at(deadline, trust.check()).await;
        }
    }

    async fn read_passes(
        &self,
        mut key: Option<RefreshKey>,
        budget: &mut ReadBudget,
    ) -> Result<FinishedPass, PollError> {
        let mut filters = serde_json::json!({
            "fact_prefixes": FUSIFORM_FACT_PREFIXES,
            // Preserve the known-negative state. With the default false, an upstream withdrawal
            // is indistinguishable from a model id that never existed.
            "include_retired": true,
            "paged": true,
            // DO NOT ADD `at_ms` HERE. A point-in-time read looks like a good idea for
            // reproducibility and would wedge the catalog permanently.
            //
            // Measured on the live producer: a historical read returns fewer identities while
            // carrying the CURRENT catalog version, because their version describes the store at
            // the time of the read rather than the snapshot the read resolved. That response is
            // byte-identical in shape to a restored producer -- higher version, smaller identity
            // set -- which passes the stale guard and trips the completeness guard. A refused
            // refresh does not install, so the comparison basis never advances and every
            // subsequent poll fails the same way.
            //
            // The refresh path needs the producer's CURRENT view, and this is the only caller.
        });
        if self.read_credit_prices {
            filters["fact_prefixes"]
                .as_array_mut()
                .expect("fact prefixes are a list")
                .push("rate.reasoning".into());
        }
        let mut handle = self.handle.lock().unwrap().clone();
        if handle.is_none() {
            handle = Some(
                self.route
                    .open(FUSIFORM_MODULE_ID, &self.identity)
                    .await
                    .map_err(conn_error)?,
            );
        }
        let mut handle = handle.expect("route was opened above");
        // Keep one budget across all passes, including discarded pages and transport attempts.
        loop {
            budget.passes_left -= 1;
            let result = self
                .read_pass(&mut handle, filters.clone(), key.as_ref(), budget)
                .await;
            match result {
                Ok(pass) => return Ok(pass),
                Err(ReadError::Changed(reason)) => key = self.restart_key(budget, reason).await?,
                Err(ReadError::Failed(error)) => {
                    if error == PollError::Withdrawn {
                        self.remember_withdrawal(budget.deadline).await;
                    }
                    return Err(error);
                }
            }
        }
    }

    async fn read_pass(
        &self,
        handle: &mut PollRouteHandle,
        mut arguments: serde_json::Value,
        key: Option<&RefreshKey>,
        budget: &mut ReadBudget,
    ) -> Result<FinishedPass, ReadError> {
        let mut tokens = BTreeSet::new();
        let mut assembled: Option<PackedCatalogResponse> = None;
        let mut page_count = 0;
        let response = loop {
            let reply = self
                .call_page(
                    handle,
                    &mut budget.transport_retried,
                    &arguments,
                    &mut budget.pages_left,
                    budget.deadline,
                )
                .await?;
            let left = budget.bytes_left;
            let over_limit = reply.len() > left;
            // Charged before it is decoded, so a refresh that ends meanwhile is known to have
            // read something.
            budget.bytes_left = left.saturating_sub(reply.len());
            let list = assembled.take();
            let key = key.cloned();
            let taken = self
                .on_list_thread(JobKind::Projection, move || {
                    take_page(list, &reply, over_limit, key.as_ref())
                })
                .await
                .map_err(decoding_stopped)?;
            if matches!(
                taken,
                Err(ReadError::Failed(
                    PollError::Refused { code: Some(_), .. } | PollError::Withdrawn
                ))
            ) {
                // A refusal is not a page, and it ends the refresh.
                budget.bytes_left = left;
            }
            let (list, next_page_token) = taken?;
            assembled = Some(list);
            page_count += 1;
            let Some(token) = next_page_token else {
                break assembled.expect("first page was assembled");
            };
            if !tokens.insert(token.clone()) {
                return Err(
                    PollError::Protocol("catalog.get repeated next_page_token".into()).into(),
                );
            }
            arguments["page_token"] = token.into();
        };
        let overlays = match self
            .read_chatgpt_context_limits(handle, &response, key, budget.deadline)
            .await
        {
            Ok(updates) => {
                self.chatgpt_plane_failed.store(false, Ordering::Relaxed);
                updates
            }
            Err(
                error @ (ReadError::Changed(_)
                | ReadError::Failed(PollError::Withdrawn | PollError::TimedOut)),
            ) => {
                return Err(error);
            }
            Err(ReadError::Failed(error)) => {
                if !self.chatgpt_plane_failed.swap(true, Ordering::Relaxed) {
                    tracing::warn!(target: "catalog", %error, "ChatGPT catalog plane refresh failed; retaining any prior plane limits");
                }
                Default::default()
            }
        };
        let credit_prices = match key {
            Some(RefreshKey::Verified(trust_id)) if self.read_credit_prices => {
                self.read_plan_credit_prices(handle, trust_id, budget.deadline)
                    .await?
            }
            _ => None,
        };
        Ok(FinishedPass {
            response,
            overlays,
            credit_prices,
            page_count,
            key: key.cloned(),
        })
    }

    async fn call_page(
        &self,
        handle: &mut PollRouteHandle,
        transport_retried: &mut bool,
        arguments: &serde_json::Value,
        pages_left: &mut usize,
        deadline: Instant,
    ) -> Result<Vec<u8>, ReadError> {
        // EVICT AND RETRY ONCE, which is what every other route consumer here does.
        //
        // The tool plane and the vault client both re-open and retry on this class; this
        // poller evicted and returned, so the next attempt was 30 MINUTES away. A target
        // module restarting under us -- an ordinary placement -- therefore cost a
        // half-hour stale window by construction, and a run of them kept the catalog on
        // LKG indefinitely while nothing looked broken.
        //
        // Retrying needs no error classification here, unlike a tool dispatch: `catalog.get`
        // is a pure read, so a second attempt cannot double an effect. The only cost of a
        // needless retry is one round trip.
        let response = loop {
            if Instant::now() >= deadline {
                return Err(PollError::TimedOut.into());
            }
            if *pages_left == 0 {
                return Err(PollError::Refused {
                    code: None,
                    reason: "catalog.get page limit exceeded".into(),
                }
                .into());
            }
            *pages_left -= 1;
            let reply = match self
                .route
                .call(handle, FUSIFORM_CATALOG_TOOL, arguments)
                .await
            {
                // A reply that isn't JSON says the route is broken, like a lost connection.
                Ok(body) if body.len() <= SMALL_REPLY_BYTES => check_json(body),
                Ok(body) => self
                    .on_list_thread(JobKind::Projection, move || check_json(body))
                    .await
                    .map_err(decoding_stopped)?,
                Err(error) => Err(error),
            };
            match reply {
                Ok(response) => break response,
                Err(error) => {
                    if let ConnError::Rejected(message) = &error {
                        *self.handle.lock().unwrap() = Some(handle.clone());
                        if message.code() == CODE_CATALOG_WITHDRAWN {
                            return Err(PollError::Withdrawn.into());
                        }
                        // Keep restarting reads on legacy text-only stale-snapshot refusals.
                        let (code, reason) = message.split_once(" — ").unwrap_or(("", message));
                        if code == "catalog_changed" {
                            return Err(ReadError::Changed(reason.into()));
                        }
                        return Err(PollError::Refused {
                            code: (!message.code().is_empty()).then(|| message.code().to_owned()),
                            reason: format!("catalog.get: {message}"),
                        }
                        .into());
                    }
                    self.handle.lock().unwrap().take();
                    if *transport_retried {
                        return Err(conn_error(error).into());
                    }
                    *transport_retried = true;
                    if Instant::now() >= deadline {
                        return Err(PollError::TimedOut.into());
                    }
                    // A FRESH route, not the evicted one. Re-calling on the same handle
                    // would retry the exact condition that just failed.
                    *handle = match self.route.open(FUSIFORM_MODULE_ID, &self.identity).await {
                        Ok(reopened) => reopened,
                        // Report the ORIGINAL failure: it is the one that describes what
                        // went wrong with the catalog, and a reopen failure on top of it
                        // is a symptom of the same outage.
                        Err(_) => return Err(conn_error(error).into()),
                    };
                }
            }
        };
        // A well-formed terminal proves the route is alive even when the application payload or
        // cache validation fails. Retain it so one bad document cannot leak a route every poll.
        *self.handle.lock().unwrap() = Some(handle.clone());
        Ok(response)
    }
}

fn installed_id(cache: &CatalogCache) -> Option<Option<String>> {
    let list = cache.snapshot().ok()?;
    Some(list.trust_id().map(str::to_owned))
}

/// Gives back the memory of the list a refresh read, whether it was installed, refused or ran out
/// of time. `bytes_left` is what the refresh started with; one that read no page has nothing to
/// give.
async fn give_back_read(budget: &ReadBudget, bytes_left: usize) {
    if budget.bytes_left < bytes_left {
        crate::memory_relief::give_back_freed().await;
    }
}

/// Block this thread until the refresh answers the question it was asked over `ask`. `None` means
/// that the refresh has given up and nothing may be installed.
///
/// Waiting for the answer alone can block forever. A question that is being sent while the refresh
/// drops its receiver can stay in the channel, and the unsent answer with it. The channel lives as
/// long as `ask`, which the waiting thread itself holds. So this also watches for the closed channel.
fn wait_for_answer<Q, A>(ask: &mpsc::Sender<Q>, answered: oneshot::Receiver<A>) -> Option<A> {
    futures::executor::block_on(async {
        tokio::select! {
            biased;
            answer = answered => answer.ok(),
            () = ask.closed() => None,
        }
    })
}

async fn within_refresh<T>(
    deadline: Instant,
    work: impl Future<Output = Result<T, PollError>>,
) -> Result<T, PollError> {
    if Instant::now() >= deadline {
        return Err(PollError::TimedOut);
    }
    let result = timeout_at(deadline, work).await;
    // A withdrawal stays the answer even if saving it used up the time.
    if Instant::now() >= deadline && !matches!(result, Ok(Err(PollError::Withdrawn))) {
        return Err(PollError::TimedOut);
    }
    result.map_err(|_| PollError::TimedOut)?
}

fn no_current_trust() -> PollError {
    PollError::Refused {
        code: None,
        reason: "no current trust result for catalog refresh".into(),
    }
}

/// Which poll failures the LOOP counts toward the refusal streak.
///
/// `cache.refresh` counts its own refusals, so a `Cache` error is already on the books
/// by the time it reaches the loop. Counting it again double-weights it: two refused
/// polls would read as a streak of FOUR and cross the degrade threshold a poll early,
/// while transport failures counted once. A shared counter is only meaningful if every
/// failed poll weighs the same.
///
/// Named rather than inlined so the rule has somewhere to be tested and somewhere to be
/// read; the bug it replaced was four lines of my own, shipped the same evening.
fn counts_at_the_loop(error: &PollError) -> bool {
    match error {
        PollError::Transport(_)
        | PollError::RouteProtocol(_)
        | PollError::Protocol(_)
        | PollError::TimedOut
        | PollError::Withdrawn
        | PollError::Refused { .. } => true,
        PollError::Cache(_) | PollError::WaitTimedOut => false,
    }
}

/// The first retry after a failed poll. Each further consecutive failure doubles the wait.
const CATALOG_RETRY_FIRST: Duration = Duration::from_secs(5);
/// The longest wait between retries of a failing poll.
const CATALOG_RETRY_MAX: Duration = Duration::from_secs(5 * 60);

/// The code with which Model Catalog refuses a read while it has no list yet.
const CATALOG_UNAVAILABLE: &str = "unavailable";

/// How often to poll, and for how long after the first success, on a computer that started
/// without a saved catalog. A newly installed fusiform serves the current models before it has
/// loaded its price history. Rows it derives from the history, such as aliases and the prices of
/// resold models, are missing until then, and this loop doesn't hear when they arrive.
const CATALOG_SETTLING_POLL: Duration = Duration::from_secs(2 * 60);
const CATALOG_SETTLING: Duration = Duration::from_secs(10 * 60);

/// How long to wait before the next poll, given how many polls in a row have just failed and
/// whether the catalog may still be `settling` (see [`CATALOG_SETTLING`]).
///
/// A failure waits a short, doubling delay rather than the full refresh interval. At boot
/// fusiform is often not yet reachable when the first poll runs, and a short fusiform outage
/// is ordinary; waiting the full interval after either kept the catalog on its last-known-good
/// copy for half an hour per failed poll. A success returns to the normal cadence.
fn next_poll_delay(consecutive_failures: u32, settling: bool) -> Duration {
    if consecutive_failures == 0 {
        return if settling {
            CATALOG_SETTLING_POLL
        } else {
            CATALOG_POLL_INTERVAL
        };
    }
    let doublings = (consecutive_failures - 1).min(16);
    CATALOG_RETRY_FIRST
        .saturating_mul(1 << doublings)
        .min(CATALOG_RETRY_MAX)
}

/// Start the refresh loop: every 30 minutes after a successful poll, sooner after a failed one
/// or on a new computer (see [`next_poll_delay`]). The time that the computer sleeps counts, so a
/// poll that fell into it runs at the wake. The first poll runs in the detached task,
/// after startup has finished wiring the cache; no fusiform route is opened by this function
/// itself.
pub fn spawn_catalog_poll(poller: Arc<CatalogPoller>) -> tokio::task::JoinHandle<()> {
    let warmup_until = poller.cache.snapshot().is_err().then(|| {
        let until = tokio::time::Instant::now() + CATALOG_WARMUP;
        poller.cache.start_poll_warmup(until.into_std());
        until
    });
    tokio::spawn(async move {
        // Make startup observably side-effect free toward fusiform. The first poll runs after
        // this first sleep; constructing the poller and spawning this loop never opens the route.
        tokio::time::sleep(Duration::from_millis(1)).await;
        let mut consecutive_failures: u32 = 0;
        let mut settled_at = None;
        loop {
            match poller.poll_background().await {
                Ok(()) => {
                    consecutive_failures = 0;
                    if warmup_until.is_some() && settled_at.is_none() {
                        settled_at = Some(tokio::time::Instant::now() + CATALOG_SETTLING);
                    }
                }
                Err(error) => {
                    consecutive_failures = consecutive_failures.saturating_add(1);
                    let warming_up = warmup_until
                        .is_some_and(|until| tokio::time::Instant::now() < until)
                        && poller.cache.snapshot().is_err();
                    let unavailable = warming_up
                        && matches!(&error, PollError::Refused { code: Some(code), .. } if code == CATALOG_UNAVAILABLE);
                    if warming_up {
                        // A transport failure can be routine before Model Catalog starts, but it
                        // still counts. Only the explicit warm-up refusal is exempt.
                        let informational =
                            unavailable || matches!(&error, PollError::Transport(_));
                        poller
                            .cache
                            .update_poll_warmup(informational.then(|| error.to_string()));
                    }
                    // Count it where the health probe can see it. A transport failure never
                    // reaches `cache.refresh`, so without this the probe would read ZERO
                    // refusals through a total refresh outage. Which
                    // failures count here, and why a Cache error must not, is the rule at
                    // `counts_at_the_loop`.
                    if !unavailable && counts_at_the_loop(&error) {
                        poller.cache.note_poll_failure(error.to_string());
                    }
                    tracing::warn!(
                        target: "catalog",
                        retry_in_s = next_poll_delay(consecutive_failures, false).as_secs(),
                        error = %error,
                        "fusiform catalog refresh failed; retaining last-known-good memory and retrying",
                    )
                }
            }
            let settling = settled_at.is_some_and(|at| tokio::time::Instant::now() < at);
            broca_core::clock::sleep(next_poll_delay(consecutive_failures, settling)).await;
        }
    })
}

#[derive(Deserialize)]
struct ToolTextContent {
    #[serde(rename = "type")]
    kind: String,
    text: String,
}

#[derive(Deserialize)]
struct ToolResult {
    content: Vec<ToolTextContent>,
    #[serde(rename = "isError", default)]
    is_error: bool,
}

#[derive(Debug)]
enum ReadError {
    Changed(String),
    Failed(PollError),
}

impl From<PollError> for ReadError {
    fn from(error: PollError) -> Self {
        Self::Failed(error)
    }
}

/// Adds one reply to the `list` read so far, or starts the list with it, and returns the list
/// with the next page's token. `over_limit` says that the reply went past the byte limit, which
/// refuses it unless it reports a withdrawal.
fn take_page(
    list: Option<PackedCatalogResponse>,
    reply: &[u8],
    over_limit: bool,
    key: Option<&RefreshKey>,
) -> Result<(PackedCatalogResponse, Option<String>), ReadError> {
    let page = read_reply(reply, FUSIFORM_CATALOG_TOOL, |body| body.into_page());
    if over_limit && !matches!(page, Err(ReadError::Failed(PollError::Withdrawn))) {
        return Err(PollError::Refused {
            code: None,
            reason: "catalog.get byte limit exceeded".into(),
        }
        .into());
    }
    let page = page?;
    if key.is_some_and(|key| !key.matches(page.catalog.trust_id.as_deref())) {
        return Err(ReadError::Changed(
            "catalog.get page trust id does not match the refresh key".into(),
        ));
    }
    let Some(mut list) = list else {
        validate_qualifications(&page.catalog)?;
        return Ok((page.catalog, page.next_page_token));
    };
    if page.catalog.trust_id != list.trust_id {
        return Err(ReadError::Changed(
            "catalog.get trust id changed between pages".into(),
        ));
    }
    if page.catalog.catalog_version != list.catalog_version
        || page.catalog.resolved_at_ms != list.resolved_at_ms
    {
        return Err(ReadError::Changed(
            "catalog.get version or resolved instant changed between pages".into(),
        ));
    }
    merge_page(&mut list, page.catalog)?;
    Ok((list, page.next_page_token))
}

/// Returns a reply that is JSON at all, without building anything from it.
fn check_json(reply: Vec<u8>) -> Result<Vec<u8>, ConnError> {
    match serde_json::from_slice::<&RawValue>(&reply) {
        Ok(_) => Ok(reply),
        Err(error) => Err(ConnError::Protocol(format!("decode tool result: {error}"))),
    }
}

struct CatalogPage {
    catalog: PackedCatalogResponse,
    plane: serde_json::Value,
    next_page_token: Option<String>,
}

// Both catalog reads accept a routed tool result or a direct reply. Keep the error bit
// separate from the body so callers cannot mistake an error envelope for a successful read.
pub(crate) fn unwrap_tool_response(
    value: serde_json::Value,
    tool: &str,
) -> Result<(serde_json::Value, bool), PollError> {
    if value.get("content").is_none() {
        return Ok((value, false));
    }
    let (text, is_error) = tool_text(serde_json::from_value(value), tool)?;
    let body = serde_json::from_str(&text)
        .map_err(|error| PollError::Protocol(format!("decode {tool} text: {error}")))?;
    Ok((body, is_error))
}

fn tool_text(
    envelope: serde_json::Result<ToolResult>,
    tool: &str,
) -> Result<(String, bool), PollError> {
    let result = envelope
        .map_err(|error| PollError::Protocol(format!("decode tool result envelope: {error}")))?;
    let text = result
        .content
        .into_iter()
        .find(|content| content.kind == "text")
        .map(|content| content.text)
        .ok_or_else(|| PollError::Protocol(format!("{tool} returned no text content")))?;
    Ok((text, result.is_error))
}

/// The members of a `catalog.get` reply, each still as text. A parsed page would be a tree several
/// times its size beside the rows read so far, so only one row is parsed at a time.
struct ReplyBody<'a> {
    members: BTreeMap<String, &'a RawValue>,
    is_error: bool,
}

/// Opens a reply, routed in a tool-result envelope or direct, for `read`.
fn read_reply<T>(
    reply: &[u8],
    tool: &str,
    read: impl FnOnce(ReplyBody<'_>) -> Result<T, ReadError>,
) -> Result<T, ReadError> {
    let decode_error = |error| PollError::Protocol(format!("decode {tool} response: {error}"));
    let members: BTreeMap<String, &RawValue> =
        serde_json::from_slice(reply).map_err(decode_error)?;
    if !members.contains_key("content") {
        return read(ReplyBody {
            members,
            is_error: false,
        });
    }
    let (text, is_error) = tool_text(serde_json::from_slice(reply), tool)?;
    serde_json::from_str::<&RawValue>(&text)
        .map_err(|error| PollError::Protocol(format!("decode {tool} text: {error}")))?;
    read(ReplyBody {
        members: serde_json::from_str(&text).map_err(decode_error)?,
        is_error,
    })
}

fn undecodable(error: serde_json::Error) -> PollError {
    PollError::Protocol(format!("decode catalog.get response: {error}"))
}

impl ReplyBody<'_> {
    /// A member that is a string.
    fn string(&self, name: &str) -> Option<String> {
        serde_json::from_str(self.members.get(name)?.get()).ok()
    }

    /// The refusal this reply states, or the page it holds.
    fn into_page(mut self) -> Result<CatalogPage, ReadError> {
        if let Some(code) = self.string("code") {
            let message = self.string("message").unwrap_or_default();
            // Only the dedicated code identifies a stale pinned snapshot. Message text is
            // diagnostic.
            if code == "catalog_changed" {
                return Err(ReadError::Changed(message));
            }
            if code == CODE_CATALOG_WITHDRAWN {
                return Err(PollError::Withdrawn.into());
            }
            return Err(PollError::Refused {
                reason: format!("catalog.get {code}: {message}"),
                code: Some(code),
            }
            .into());
        }
        if self.is_error {
            return Err(
                PollError::Protocol("catalog.get returned an application error".into()).into(),
            );
        }
        let next_page_token = match self.members.remove("next_page_token") {
            None => None,
            Some(token) => Some(serde_json::from_str(token.get()).map_err(|_| {
                PollError::Protocol("catalog.get next_page_token is not a string".into())
            })?),
        };
        let plane = self
            .members
            .remove("plane")
            .map(|plane| serde_json::from_str(plane.get()))
            .transpose()
            .map_err(undecodable)?
            .unwrap_or_default();
        let members = MapDeserializer::new(self.members.into_iter());
        Ok(CatalogPage {
            catalog: PackedCatalogResponse::deserialize(members).map_err(undecodable)?,
            plane,
            next_page_token,
        })
    }
}

fn validate_qualifications(catalog: &PackedCatalogResponse) -> Result<(), PollError> {
    for (name, rows) in [
        ("withheld", &catalog.withheld),
        ("uncertain", &catalog.uncertain),
    ] {
        let mut seen = BTreeSet::new();
        for row in rows {
            if !seen.insert(row.to_string()) {
                return Err(PollError::Protocol(format!(
                    "catalog.get duplicate {name} row"
                )));
            }
        }
    }
    Ok(())
}

fn merge_page(
    assembled: &mut PackedCatalogResponse,
    page: PackedCatalogResponse,
) -> Result<(), PollError> {
    if assembled.source != page.source {
        return Err(PollError::Protocol(
            "catalog.get source changed between pages".into(),
        ));
    }
    for (model, facts) in page.models {
        if assembled.models.insert(model.clone(), facts).is_some() {
            return Err(PollError::Protocol(format!(
                "catalog.get duplicate model {model}"
            )));
        }
    }
    assembled.withheld.extend(page.withheld);
    assembled.uncertain.extend(page.uncertain);
    assembled.wire_corrections.extend(page.wire_corrections);
    validate_qualifications(assembled)
}

fn decoding_stopped(error: tokio::task::JoinError) -> PollError {
    PollError::Protocol(format!("catalog.get decoding stopped: {error}"))
}

fn conn_error(error: ConnError) -> PollError {
    // Distinguish a malformed route reply from startup unreachability without changing the
    // transport diagnostic code or message.
    match error {
        ConnError::Protocol(_) => PollError::RouteProtocol(error.to_string()),
        _ => PollError::Transport(error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_catalog::{catalog, CatalogSource, FusiformCatalogResponse};
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use subc_protocol::session::HealthStatus;

    include!("catalog_refresh_chatgpt_tests.rs");
    include!("catalog_refresh_pass_tests.rs");

    mod abandoned;
    mod credit_prices;
    mod memory;
    mod send_list;

    impl CatalogPoller {
        fn with_route(
            route: Arc<dyn CatalogRoute>,
            identity: BindIdentity,
            cache: Arc<CatalogCache>,
        ) -> Arc<Self> {
            Arc::new(Self::from_route(route, identity, cache, None))
        }

        async fn read_catalog(
            &self,
            pages_left: usize,
            bytes_left: usize,
        ) -> Result<(PackedCatalogResponse, usize), PollError> {
            let pass = self
                .read_passes(
                    None,
                    &mut ReadBudget {
                        deadline: Instant::now() + REQUESTED_REFRESH_BUDGET,
                        passes_left: MAX_CATALOG_PASSES,
                        pages_left,
                        bytes_left,
                        transport_retried: false,
                    },
                )
                .await?;
            Ok((pass.response, pass.page_count))
        }
    }

    #[derive(Default)]
    struct FakeRoute {
        opens: AtomicUsize,
        delay: Mutex<Option<Duration>>,
        last_arguments: Mutex<Option<serde_json::Value>>,
        arguments: Mutex<Vec<serde_json::Value>>,
        operations: Mutex<Vec<String>>,
        stall_plan_prices: AtomicBool,
        responses: Mutex<VecDeque<Result<serde_json::Value, ConnError>>>,
        next_call_gate: Mutex<Option<Arc<CallGate>>>,
    }

    struct CallGate {
        entered: tokio::sync::Notify,
        release: tokio::sync::Semaphore,
    }

    impl CatalogRoute for FakeRoute {
        fn open<'a>(
            &'a self,
            _module_id: &'a str,
            _identity: &'a BindIdentity,
        ) -> Pin<Box<dyn Future<Output = Result<PollRouteHandle, ConnError>> + Send + 'a>> {
            Box::pin(async move {
                self.opens.fetch_add(1, Ordering::Relaxed);
                Ok(PollRouteHandle::Fake)
            })
        }

        fn call<'a>(
            &'a self,
            _route: &'a PollRouteHandle,
            name: &'a str,
            arguments: &'a serde_json::Value,
        ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, ConnError>> + Send + 'a>> {
            Box::pin(async move {
                *self.last_arguments.lock().unwrap() = Some(arguments.clone());
                self.arguments.lock().unwrap().push(arguments.clone());
                self.operations.lock().unwrap().push(name.to_owned());
                if name == fusiform_protocol::TOOL_PLAN_PRICES
                    && self.stall_plan_prices.load(Ordering::Relaxed)
                {
                    return std::future::pending().await;
                }
                let gate = self.next_call_gate.lock().unwrap().take();
                let held_reply = gate
                    .as_ref()
                    .map(|_| self.responses.lock().unwrap().pop_front());
                if let Some(gate) = gate {
                    gate.entered.notify_one();
                    gate.release.acquire().await.unwrap().forget();
                }
                let delay = *self.delay.lock().unwrap();
                if let Some(delay) = delay {
                    tokio::time::sleep(delay).await;
                }
                held_reply
                    .unwrap_or_else(|| self.responses.lock().unwrap().pop_front())
                    .unwrap_or_else(|| Err(ConnError::Transport("fusiform unreachable".into())))
                    .map(|reply| serde_json::to_vec(&reply).unwrap())
            })
        }
    }

    fn response(resolved_at_ms: i64) -> FusiformCatalogResponse {
        FusiformCatalogResponse {
            trust_id: None,
            source: "models.dev".into(),
            resolved_at_ms,
            catalog_version: 7,
            models: BTreeMap::from([
                (
                    "anthropic/claude-sonnet-4-5".into(),
                    BTreeMap::from([
                        ("existence".into(), serde_json::json!("present")),
                        ("limit.context".into(), serde_json::json!(200000)),
                        ("capability.attachment".into(), serde_json::json!(false)),
                        ("capability.reasoning".into(), serde_json::json!(true)),
                        ("capability.tool_call".into(), serde_json::json!(true)),
                    ]),
                ),
                (
                    "anthropic/claude-withdrawn".into(),
                    BTreeMap::from([("existence".into(), serde_json::json!("retired"))]),
                ),
            ]),
            withheld: Vec::new(),
            uncertain: Vec::new(),
            wire_corrections: Vec::new(),
        }
    }

    /// The refresh request must ask for the producer's CURRENT view.
    ///
    /// A comment can be read past; this cannot. A point-in-time read returns fewer identities
    /// under the current catalog version, which is indistinguishable from a restored producer
    /// and wedges the completeness guard permanently -- so the absence of a time argument is a
    /// correctness property of this request, not a default nobody got round to changing.
    #[tokio::test]
    async fn the_refresh_request_asks_for_the_current_view() {
        let route = Arc::new(FakeRoute::default());
        let cache = Arc::new(CatalogCache::empty());
        let poller = CatalogPoller::with_route(route.clone(), identity(), cache);
        let _ = poller.poll().await;

        let sent = route
            .last_arguments
            .lock()
            .unwrap()
            .clone()
            .expect("one call");
        let object = sent.as_object().expect("arguments are an object");
        for forbidden in ["at_ms", "as_of_ms", "at", "as_of"] {
            assert!(
                !object.contains_key(forbidden),
                "the refresh must not pin a point in time; found {forbidden} in {sent}"
            );
        }
        assert_eq!(
            object.get("include_retired"),
            Some(&serde_json::json!(true)),
            "withdrawal must stay distinguishable from never-existed"
        );
        assert_eq!(object.get("paged"), Some(&serde_json::json!(true)));
        assert!(!object.contains_key("page_token"));
    }

    /// A failed poll retries after a short, doubling, capped delay; a success restores the
    /// normal interval.
    #[test]
    fn a_failed_poll_retries_on_a_capped_backoff() {
        assert_eq!(next_poll_delay(0, false), CATALOG_POLL_INTERVAL);
        assert_eq!(next_poll_delay(1, false), Duration::from_secs(5));
        assert_eq!(next_poll_delay(2, false), Duration::from_secs(10));
        assert_eq!(next_poll_delay(3, false), Duration::from_secs(20));
        assert_eq!(next_poll_delay(8, false), CATALOG_RETRY_MAX);
        assert_eq!(next_poll_delay(u32::MAX, false), CATALOG_RETRY_MAX);
        assert_eq!(next_poll_delay(1, true), Duration::from_secs(5));
    }

    /// The scripted replies of `polls` successful polls, the first of catalog version 7 and the
    /// later ones of version 8.
    fn growing_catalog(polls: usize) -> Arc<FakeRoute> {
        let replies = (0..polls).flat_map(|poll| {
            let full = full_response(if poll == 0 { 7 } else { 8 }, 10 + poll as i64);
            [
                Ok(tool_reply(serde_json::to_value(full).unwrap(), false)),
                Ok(wrapped_refusal("no_coverage")),
            ]
        });
        scripted_route(replies.collect())
    }

    fn polls(route: &FakeRoute) -> usize {
        // A successful poll reads one page and the ChatGPT plane.
        route.arguments.lock().unwrap().len() / 2
    }

    /// A new computer's fusiform serves its complete catalog minutes after its first one, so a
    /// start without a saved catalog polls again soon, for ten minutes only.
    #[tokio::test(start_paused = true)]
    async fn a_start_without_a_catalog_polls_again_until_the_catalog_settles() {
        let cache = Arc::new(CatalogCache::empty());
        let route = growing_catalog(7);
        let task = start_test_poller(route.clone(), &cache);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(polls(&route), 1);
        assert_eq!(cache.snapshot().unwrap().catalog_version(), 7);
        tokio::time::sleep(CATALOG_SETTLING_POLL).await;
        assert_eq!(polls(&route), 2);
        assert_eq!(cache.snapshot().unwrap().catalog_version(), 8);
        tokio::time::sleep(CATALOG_SETTLING).await;
        assert_eq!(polls(&route), 6);
        tokio::time::sleep(CATALOG_POLL_INTERVAL - CATALOG_SETTLING_POLL).await;
        assert_eq!(polls(&route), 7, "the ordinary interval applies again");
        task.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn a_start_with_a_saved_catalog_keeps_the_ordinary_interval() {
        let cache = Arc::new(CatalogCache::empty());
        let first = CatalogPoller::with_route(growing_catalog(1), identity(), cache.clone());
        first.poll().await.unwrap();
        let route = growing_catalog(2);
        let task = start_test_poller(route.clone(), &cache);
        tokio::time::sleep(CATALOG_POLL_INTERVAL - Duration::from_secs(1)).await;
        assert_eq!(polls(&route), 1);
        task.abort();
    }

    /// The half hour until the next poll passed while the computer slept. The list is read once at
    /// the wake, and then every half hour again.
    #[cfg(feature = "test-clock")]
    #[tokio::test(start_paused = true)]
    async fn a_poll_that_fell_into_a_sleep_runs_at_the_wake() {
        let cache = Arc::new(CatalogCache::empty());
        let first = CatalogPoller::with_route(growing_catalog(1), identity(), cache.clone());
        first.poll().await.unwrap();
        let watcher = tokio::spawn(broca_core::clock::watch_for_wakes());
        let route = growing_catalog(4);
        let task = start_test_poller(route.clone(), &cache);
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(polls(&route), 1);
        broca_core::clock::pretend_sleep(Duration::from_secs(8 * 60 * 60));
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(polls(&route), 2);
        tokio::time::sleep(CATALOG_POLL_INTERVAL - Duration::from_secs(120)).await;
        assert_eq!(polls(&route), 2);
        tokio::time::sleep(Duration::from_secs(120)).await;
        assert_eq!(polls(&route), 3);
        task.abort();
        watcher.abort();
    }

    /// The refresh loop polls again within a minute when fusiform is unreachable at boot,
    /// instead of serving the last-known-good catalog for the full refresh interval.
    #[tokio::test(start_paused = true)]
    async fn an_unreachable_fusiform_at_boot_is_polled_again_promptly() {
        let route = Arc::new(FakeRoute::default());
        let poller =
            CatalogPoller::with_route(route.clone(), identity(), Arc::new(CatalogCache::empty()));
        let task = spawn_catalog_poll(poller);
        tokio::time::sleep(Duration::from_secs(60)).await;
        task.abort();
        // Each failed poll calls once and retries once on a reopened route.
        let polls = route.arguments.lock().unwrap().len() / 2;
        assert!(
            polls >= 3,
            "a failing poll must be retried within a minute, not after the refresh interval \
             ({polls} polls in 60s)"
        );
    }

    fn wrapped_refusal(code: &str) -> serde_json::Value {
        tool_reply(
            serde_json::json!({"code": code, "message": "try again later"}),
            true,
        )
    }

    fn start_test_poller(
        route: Arc<FakeRoute>,
        cache: &Arc<CatalogCache>,
    ) -> tokio::task::JoinHandle<()> {
        spawn_catalog_poll(CatalogPoller::with_route(route, identity(), cache.clone()))
    }

    fn startup_health(cache: &CatalogCache) -> (HealthStatus, Option<String>) {
        let mut faults = crate::serve::Faults::default();
        let info = cache
            .health(0)
            .err()
            .and_then(|error| crate::serve::note_catalog_absence(cache, &error, &mut faults));
        let (status, detail, _) = faults.report(info);
        (status, detail)
    }

    fn assert_waiting(reading: (HealthStatus, Option<String>), outcome: &str) {
        let (status, detail) = reading;
        assert_eq!(status, HealthStatus::Ok, "{detail:?}");
        let detail = detail.expect("an informational warm-up detail");
        assert!(
            detail.contains("waiting for the model catalog's first release"),
            "{detail}"
        );
        assert!(detail.contains(outcome), "{detail}");
    }

    #[tokio::test(start_paused = true)]
    async fn catalog_warmup_before_any_reply_is_informational() {
        let cache = Arc::new(CatalogCache::empty());
        let route = Arc::new(FakeRoute::default());
        let task = start_test_poller(route.clone(), &cache);
        assert_eq!(route.opens.load(Ordering::Relaxed), 0);
        assert_waiting(startup_health(&cache), "no poll reply yet");
        assert_eq!(cache.consecutive_refusals(), (0, None));
        task.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn catalog_warmup_unavailable_does_not_count_or_degrade() {
        let cache = Arc::new(CatalogCache::empty());
        let route = scripted_route(vec![
            Ok(wrapped_refusal("unavailable")),
            Ok(serde_json::json!({"code": "unavailable", "message": "try again later"})),
            Err(ConnError::Rejected(
                broca_subc::connection::RejectedMessage::from_error_frame_body_for_test(
                    br#"{"code":"unavailable","message":"try again later"}"#,
                ),
            )),
        ]);
        let task = start_test_poller(route.clone(), &cache);
        tokio::time::sleep(Duration::from_secs(16)).await;
        assert_eq!(route.arguments.lock().unwrap().len(), 3);
        assert_waiting(startup_health(&cache), "unavailable");
        assert_eq!(cache.consecutive_refusals(), (0, None));
        assert_eq!(cache.total_refusals(), 0);
        task.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn catalog_warmup_transport_failures_count_but_do_not_degrade() {
        let cache = Arc::new(CatalogCache::empty());
        let route = Arc::new(FakeRoute::default());
        let task = start_test_poller(route.clone(), &cache);
        tokio::time::sleep(Duration::from_secs(16)).await;
        assert_eq!(route.arguments.lock().unwrap().len(), 6);
        assert_eq!(cache.consecutive_refusals().0, 3);
        assert_eq!(cache.total_refusals(), 3);
        assert_waiting(
            startup_health(&cache),
            "subc transport: fusiform unreachable",
        );
        route.responses.lock().unwrap().extend([
            Err(ConnError::Protocol("malformed route reply".into())),
            Err(ConnError::Protocol("malformed route reply".into())),
        ]);
        tokio::time::sleep(Duration::from_secs(20)).await;
        assert_eq!(cache.consecutive_refusals().0, 4);
        assert_eq!(startup_health(&cache).0, HealthStatus::Degraded);
        task.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn catalog_warmup_ends_when_a_catalog_is_accepted() {
        let cache = Arc::new(CatalogCache::empty());
        let route = scripted_route(vec![
            Ok(wrapped_refusal("unavailable")),
            Ok(wrapped_refusal("unavailable")),
        ]);
        let task = start_test_poller(route.clone(), &cache);
        tokio::time::sleep(Duration::from_secs(1)).await;
        let initial_streak = cache.consecutive_refusals().0;
        cache.refresh(response(1)).unwrap();
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(route.arguments.lock().unwrap().len(), 2);
        assert_eq!(cache.snapshot().unwrap().resolved_at_ms(), 1);
        assert_eq!(startup_health(&cache), (HealthStatus::Ok, None));
        assert_eq!(cache.consecutive_refusals().0, 1);
        assert_eq!(initial_streak, 0, "only the post-acceptance refusal counts");
        assert_eq!(cache.total_refusals(), 1);
        task.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn catalog_warmup_expires_at_ten_minutes_without_a_catalog() {
        let cache = Arc::new(CatalogCache::empty());
        let route = scripted_route((0..8).map(|_| Ok(wrapped_refusal("unavailable"))).collect());
        let task = start_test_poller(route.clone(), &cache);
        tokio::time::sleep(Duration::from_secs(599)).await;
        assert_waiting(startup_health(&cache), "unavailable");
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(startup_health(&cache).0, HealthStatus::Degraded);
        assert_eq!(cache.consecutive_refusals().0, 0, "no new poll at expiry");
        tokio::time::sleep(Duration::from_secs(16)).await;
        assert_eq!(route.arguments.lock().unwrap().len(), 8);
        assert_eq!(cache.consecutive_refusals().0, 1);
        assert_eq!(cache.total_refusals(), 1);
        task.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn catalog_warmup_other_refusal_counts_and_latches_degraded_health() {
        let cache = Arc::new(CatalogCache::empty());
        let route = scripted_route(vec![
            Ok(wrapped_refusal("unavailable")),
            Ok(wrapped_refusal("temporarily_unavailable")),
            Ok(wrapped_refusal("unavailable")),
        ]);
        let task = start_test_poller(route, &cache);
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert_eq!(startup_health(&cache).0, HealthStatus::Degraded);
        let (streak, reason) = cache.consecutive_refusals();
        assert_eq!(streak, 1, "only the different code counts");
        assert!(reason.unwrap().contains("temporarily_unavailable"));
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(startup_health(&cache).0, HealthStatus::Degraded);
        assert_eq!(cache.consecutive_refusals().0, 1);
        assert_eq!(cache.total_refusals(), 1);
        task.abort();
    }

    fn identity() -> BindIdentity {
        BindIdentity::new("/tmp", "broca", "catalog-refresh")
    }

    fn test_dir() -> std::path::PathBuf {
        static NEXT_DIR: AtomicUsize = AtomicUsize::new(0);
        let dir = broca_test_support::scratch_root().join(format!(
            "catalog-paging-{}-{}",
            std::process::id(),
            NEXT_DIR.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn full_response(version: i64, instant: i64) -> FusiformCatalogResponse {
        let mut full = response(instant);
        full.catalog_version = version;
        full.models.insert(
            "openai/gpt-4o".into(),
            full.models["anthropic/claude-sonnet-4-5"].clone(),
        );
        full
    }

    fn split_pages(full: &FusiformCatalogResponse) -> [serde_json::Value; 2] {
        let mut first = full.clone();
        let mut last = full.clone();
        first
            .models
            .retain(|model, _| model.starts_with("anthropic/"));
        last.models
            .retain(|model, _| !model.starts_with("anthropic/"));
        last.withheld = first.withheld.split_off(full.withheld.len() / 2);
        last.uncertain = first.uncertain.split_off(full.uncertain.len() / 2);
        let mut first = serde_json::to_value(first).unwrap();
        // The cursor is deliberately not a version or an offset; the consumer must echo it.
        first["next_page_token"] = serde_json::json!("opaque +/?= cursor ☃");
        [first, serde_json::to_value(last).unwrap()]
    }

    fn tool_reply(value: serde_json::Value, is_error: bool) -> serde_json::Value {
        serde_json::json!({
            "content": [{"type": "text", "text": value.to_string()}],
            "isError": is_error,
        })
    }

    async fn capture_catalog_info<F: std::future::Future>(
        future: F,
    ) -> (F::Output, Vec<std::collections::BTreeMap<String, String>>) {
        let (output, events) = broca_test_support::capture_logs(future).await;
        let logs = events
            .into_iter()
            .filter(|event| event.target == "catalog" && event.level == tracing::Level::INFO)
            .map(|event| event.fields)
            .collect();
        (output, logs)
    }

    fn scripted_route(responses: Vec<Result<serde_json::Value, ConnError>>) -> Arc<FakeRoute> {
        Arc::new(FakeRoute {
            responses: Mutex::new(responses.into()),
            ..Default::default()
        })
    }

    /// With no catalog loaded at boot, an override for a provider the first refresh serves is
    /// never reported as unused; one the refreshed catalog does not serve is, exactly once.
    #[tokio::test]
    async fn provider_override_notices_wait_for_the_first_refresh() {
        let overrides = crate::provider_overrides::ProviderOverrides::parse(
            r#"{"providers":{
                "openai":{"base_url":"http://127.0.0.1:4010/v1"},
                "not-served":{"base_url":"http://127.0.0.1:4011/v1"}
            }}"#,
        )
        .unwrap();
        let full = full_response(7, 10);
        let [first, last] = split_pages(&full);
        let route = scripted_route(vec![
            Ok(tool_reply(first.clone(), false)),
            Ok(tool_reply(last.clone(), false)),
            Ok(wrapped_refusal("no_coverage")),
            Ok(tool_reply(first, false)),
            Ok(tool_reply(last, false)),
            Ok(wrapped_refusal("no_coverage")),
        ]);
        let cache = Arc::new(CatalogCache::open(test_dir().join("lkg.json")));
        assert!(
            cache.snapshot().is_err(),
            "boot must have no catalog loaded"
        );
        let reported = Arc::new(Mutex::new(Vec::new()));
        let sink = reported.clone();
        let poller = overrides.report_unserved(
            &cache,
            CatalogPoller::from_route(route, identity(), cache.clone(), None),
            move |notice| sink.lock().unwrap().push(notice.to_owned()),
        );
        assert!(
            reported.lock().unwrap().is_empty(),
            "no notice before a catalog loads: {:?}",
            reported.lock().unwrap()
        );
        let poller = Arc::new(poller);
        poller.poll().await.unwrap();
        assert!(cache.snapshot().unwrap().contains_provider("openai"));
        poller.poll().await.unwrap();
        assert_eq!(*reported.lock().unwrap(), vec!["not-served".to_owned()]);
    }

    #[tokio::test]
    async fn paged_catalog_is_byte_identical_to_unpaged_lkg() {
        let full = full_response(7, 10);
        let [first, last] = split_pages(&full);
        let route = scripted_route(vec![
            Ok(tool_reply(first, false)),
            Ok(tool_reply(last, false)),
            Ok(wrapped_refusal("no_coverage")),
        ]);
        let dir = test_dir();
        let paged_path = dir.join("paged.json");
        let cache = Arc::new(CatalogCache::open(&paged_path));
        let (poll_result, logs) = capture_catalog_info(
            CatalogPoller::with_route(route.clone(), identity(), cache.clone()).poll(),
        )
        .await;
        poll_result.unwrap();
        assert_eq!(logs.len(), 1, "one success record per refresh: {logs:?}");
        let success = &logs[0];
        assert_eq!(success["message"], "fusiform catalog refresh succeeded");
        assert_eq!(success["pages"], "2");
        assert_eq!(success["catalog_version"], "7");
        assert_eq!(success["resolved_at_ms"], "10");
        assert_eq!(success["models"], "3");
        let elapsed_ms = success["elapsed_ms"]
            .parse::<u64>()
            .expect("elapsed time is an integer number of milliseconds");
        assert!(elapsed_ms < 10_000, "unexpected poll duration: {success:?}");

        let unpaged_path = dir.join("unpaged.json");
        let unpaged = Arc::new(CatalogCache::open(&unpaged_path));
        let old_route = scripted_route(vec![
            Ok(serde_json::to_value(&full).unwrap()),
            Ok(wrapped_refusal("no_coverage")),
        ]);
        CatalogPoller::with_route(old_route, identity(), unpaged)
            .poll()
            .await
            .unwrap();
        assert_eq!(
            std::fs::read(&paged_path).unwrap(),
            std::fs::read(unpaged_path).unwrap()
        );
        assert_eq!(
            std::fs::read(paged_path).unwrap(),
            serde_json::to_vec(&full).unwrap()
        );
        assert!(cache
            .snapshot()
            .unwrap()
            .model_for_serving("openai", "gpt-4o")
            .is_some());
        assert_eq!(cache.total_refusals(), 0);
        let arguments = route.arguments.lock().unwrap();
        assert_eq!(arguments.len(), 3);
        assert!(arguments[0].get("page_token").is_none());
        assert_eq!(arguments[1]["page_token"], "opaque +/?= cursor ☃");
        for args in &arguments[..2] {
            assert_eq!(args["paged"], true);
            assert_eq!(args["include_retired"], true);
            assert_eq!(
                args["fact_prefixes"],
                serde_json::json!(FUSIFORM_FACT_PREFIXES)
            );
            let prefixes = args["fact_prefixes"].as_array().unwrap();
            assert!(prefixes.contains(&serde_json::json!("model.name")));
            assert!(prefixes.contains(&serde_json::json!("provider.")));
        }
    }

    /// Model Catalog's own sample reply, bare and as a tool result, and the same reply from a
    /// Model Catalog that serves no trust record.
    #[tokio::test]
    async fn a_data_reply_carries_its_trust_id_only_when_the_catalog_sends_one() {
        let reply: serde_json::Value = serde_json::from_str(include_str!(
            "../tests/fixtures/catalog-trust/catalog-get.json"
        ))
        .unwrap();
        let mut legacy = reply.clone();
        legacy.as_object_mut().unwrap().remove("trust_id").unwrap();
        for (sent, trust_id) in [
            (reply.clone(), Some("b5c5d3e41310b47d2bf2e7e3663c8c4f")),
            (
                tool_reply(reply, false),
                Some("b5c5d3e41310b47d2bf2e7e3663c8c4f"),
            ),
            (legacy.clone(), None),
            (tool_reply(legacy, false), None),
        ] {
            let poller = CatalogPoller::with_route(
                scripted_route(vec![Ok(sent)]),
                identity(),
                Arc::new(CatalogCache::empty()),
            );
            let (read, _) = poller
                .read_catalog(MAX_CATALOG_PAGES, MAX_CATALOG_BYTES)
                .await
                .unwrap();
            assert_eq!(read.trust_id.as_deref(), trust_id);
            assert!(read.models.contains_key("fixture/example"));
        }
    }

    #[tokio::test]
    async fn page_qualifications_are_merged_before_the_existing_cache_refusal() {
        let mut full = full_response(7, 10);
        full.withheld = vec![
            serde_json::json!({"model": "anthropic/hidden"}),
            serde_json::json!({"model": "openai/hidden"}),
        ];
        full.uncertain = vec![
            serde_json::json!({"model": "anthropic/uncertain"}),
            serde_json::json!({"model": "openai/uncertain"}),
        ];
        let pages = split_pages(&full);
        let route = scripted_route(pages.iter().cloned().map(Ok).collect());
        let cache = Arc::new(CatalogCache::empty());
        let poller = CatalogPoller::with_route(route.clone(), identity(), cache.clone());
        let (assembled, page_count) = poller
            .read_catalog(MAX_CATALOG_PAGES, MAX_CATALOG_BYTES)
            .await
            .unwrap();
        assert_eq!(page_count, 2);
        assert_eq!(
            serde_json::to_vec(&assembled).unwrap(),
            serde_json::to_vec(&full).unwrap()
        );
        route
            .responses
            .lock()
            .unwrap()
            .extend(pages.into_iter().map(Ok));
        assert!(matches!(poller.poll().await, Err(PollError::Cache(_))));
        assert_eq!(cache.total_refusals(), 1);
        assert!(cache.snapshot().is_err());
    }

    #[tokio::test]
    async fn duplicate_qualifications_across_pages_are_protocol_errors() {
        for field in ["withheld", "uncertain"] {
            let [mut first, mut last] = split_pages(&full_response(7, 10));
            first[field] = serde_json::json!([{"model": "duplicate"}]);
            last[field] = first[field].clone();
            let route = scripted_route(vec![Ok(first), Ok(last)]);
            let poller =
                CatalogPoller::with_route(route, identity(), Arc::new(CatalogCache::empty()));
            assert!(
                matches!(poller.poll().await, Err(PollError::Protocol(message)) if message.contains(field))
            );
        }
    }

    async fn assert_restarts_without_mixing(trigger: Result<serde_json::Value, ConnError>) {
        let abandoned = full_response(7, 10);
        let fresh = full_response(8, 20);
        let [first, _] = split_pages(&abandoned);
        let [fresh_first, fresh_last] = split_pages(&fresh);
        let route = scripted_route(vec![
            Ok(first),
            trigger,
            Ok(fresh_first),
            Ok(fresh_last),
            Ok(wrapped_refusal("no_coverage")),
        ]);
        let dir = test_dir();
        let path = dir.join("catalog.json");
        let cache = Arc::new(CatalogCache::open(&path));
        CatalogPoller::with_route(route.clone(), identity(), cache.clone())
            .poll()
            .await
            .unwrap();
        assert_eq!(
            std::fs::read(path).unwrap(),
            serde_json::to_vec(&fresh).unwrap()
        );
        assert_eq!(
            cache.total_refusals(),
            0,
            "abandoned reads are not failed polls"
        );
        let args = route.arguments.lock().unwrap();
        assert_eq!(args.len(), 5);
        assert!(args[..4].iter().all(|args| args["paged"] == true));
        assert_eq!(args[4]["auth_method"], "chatgpt");
        assert!(
            args[2].get("page_token").is_none(),
            "restart must return to page one"
        );
        assert_eq!(
            route.opens.load(Ordering::Relaxed),
            1,
            "a snapshot refusal is not a dead route"
        );
    }

    #[tokio::test]
    async fn catalog_changed_code_restarts_without_mixing_pages() {
        assert_restarts_without_mixing(Ok(tool_reply(
            serde_json::json!({
                "code": "catalog_changed",
                "message": "snapshot lease is no longer valid",
            }),
            true,
        )))
        .await;
    }

    #[tokio::test]
    async fn routed_catalog_changed_code_restarts_without_mixing_pages() {
        assert_restarts_without_mixing(Err(ConnError::Rejected(
            "catalog_changed — snapshot lease is no longer valid".into(),
        )))
        .await;
    }

    #[tokio::test]
    async fn catalog_version_mismatch_restarts_without_mixing_pages() {
        let [_, mut last] = split_pages(&full_response(7, 10));
        last["catalog_version"] = serde_json::json!(8);
        assert_restarts_without_mixing(Ok(last)).await;
    }

    #[tokio::test]
    async fn resolved_instant_mismatch_restarts_without_mixing_pages() {
        let [_, mut last] = split_pages(&full_response(7, 10));
        last["resolved_at_ms"] = serde_json::json!(11);
        assert_restarts_without_mixing(Ok(last)).await;
    }

    #[tokio::test]
    async fn trust_id_mismatch_restarts_without_mixing_pages() {
        let [_, mut last] = split_pages(&full_response(7, 10));
        last["trust_id"] = serde_json::json!("b5c5d3e41310b47d2bf2e7e3663c8c4f");
        assert_restarts_without_mixing(Ok(last)).await;
    }

    /// A copy saved before trust ids, then one from each trust period in Model Catalog's own
    /// samples: an upgraded store, a verified list, the list after a withdrawal, and a restored
    /// store. Versions go down, as a restored store's can.
    #[tokio::test]
    async fn copies_from_every_trust_period_reload_under_their_own_id() {
        use fusiform_protocol::{CatalogTrust, CatalogUse};

        let dir = test_dir();
        let path = dir.join("lkg.json");
        let cache = Arc::new(
            CatalogCache::open(&path)
                .with_feature_floor(dir.join(broca_records::FEATURE_FLOOR_FILENAME)),
        );
        cache.refresh(full_response(9, 1)).unwrap();
        let mut held = CatalogCache::open(&path).snapshot().unwrap();
        assert_eq!(held.trust_id(), None);
        for (version, file, earlier_copy) in [
            (
                8,
                include_str!("../tests/fixtures/catalog-trust/upgraded-file.json"),
                CatalogUse::Current,
            ),
            (
                7,
                include_str!("../tests/fixtures/catalog-trust/restored-file-before.json"),
                CatalogUse::Refresh,
            ),
            (
                6,
                include_str!("../tests/fixtures/catalog-trust/recovered-file.json"),
                CatalogUse::Refresh,
            ),
            (
                5,
                include_str!("../tests/fixtures/catalog-trust/restored-file-after.json"),
                CatalogUse::Refresh,
            ),
        ] {
            let record: CatalogTrust = serde_json::from_str(file).unwrap();
            assert_eq!(record.permits(held.trust_id()), earlier_copy, "{file}");
            let mut reply = full_response(version, 10);
            reply.trust_id = Some(record.id.clone());
            let route = scripted_route(vec![
                Ok(serde_json::to_value(reply).unwrap()),
                Ok(wrapped_refusal("no_coverage")),
            ]);
            CatalogPoller::with_route(route, identity(), cache.clone())
                .poll()
                .await
                .unwrap();
            let reopened = CatalogCache::open(&path);
            assert_eq!(reopened.lkg_load_error(), None);
            held = reopened.snapshot().unwrap();
            assert_eq!(held.catalog_version(), version);
            assert_eq!(record.permits(held.trust_id()), CatalogUse::Current);
            assert!(held.model_for_serving("openai", "gpt-4o").is_some());
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// The feature floor's lock stands in for a slow disk: the install waits for it. On this
    /// single-threaded runtime nothing else could run if the install waited on the worker.
    #[tokio::test]
    async fn an_install_that_waits_for_the_disk_leaves_the_async_worker_free() {
        let dir = test_dir();
        let floor = dir.join(broca_records::FEATURE_FLOOR_FILENAME);
        let lock = broca_owner_only::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(floor.with_extension("lock"))
            .unwrap();
        lock.lock().unwrap();
        let (progress, observed) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let progressed = observed
                .recv_timeout(broca_test_support::EVENT_HANG_GUARD)
                .is_ok();
            drop(lock);
            progressed
        });

        let mut reply = full_response(7, 10);
        reply.trust_id = Some("b5c5d3e41310b47d2bf2e7e3663c8c4f".into());
        let route = scripted_route(vec![
            Ok(serde_json::to_value(reply).unwrap()),
            Ok(wrapped_refusal("no_coverage")),
        ]);
        let cache = Arc::new(CatalogCache::open(dir.join("lkg.json")).with_feature_floor(&floor));
        let poller = CatalogPoller::with_route(route.clone(), identity(), cache.clone());
        // After the second reply only the install is left. It has the worker to itself until the
        // lock is released, or this future could not go on.
        let (polled, ()) = tokio::join!(poller.poll(), async {
            broca_test_support::wait_until("both replies", || {
                let calls = route.arguments.lock().unwrap().len();
                std::future::ready((calls == 2).then_some(()).ok_or(format!("{calls} calls")))
            })
            .await;
            assert!(cache.snapshot().is_err(), "the install is still waiting");
            // The holder is gone if it already gave up; its own result reports that.
            let _ = progress.send(());
        });
        polled.unwrap();
        assert!(
            holder.join().unwrap(),
            "the install must not run on the async worker"
        );
        assert!(cache.snapshot().is_ok());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn repeated_page_token_fails_closed() {
        let last = serde_json::to_value(response(10)).unwrap();
        let mut first = last.clone();
        first["models"] = serde_json::json!({});
        first["next_page_token"] = serde_json::json!("same");
        let route = scripted_route(vec![Ok(first.clone()), Ok(first), Ok(last)]);
        let cache = Arc::new(CatalogCache::empty());
        cache
            .install_for_test(response(1), CatalogSource::Fusiform)
            .unwrap();
        let poller = CatalogPoller::with_route(route.clone(), identity(), cache.clone());
        let error = poller.poll().await.unwrap_err();
        assert!(
            matches!(error, PollError::Protocol(ref message) if message.contains("repeated next_page_token")),
            "{error}"
        );
        assert_eq!(route.arguments.lock().unwrap().len(), 2);
        assert_eq!(cache.snapshot().unwrap().resolved_at_ms(), 1);
    }

    #[tokio::test]
    async fn catalog_page_limit_is_refused() {
        let mut empty = response(10);
        empty.models.clear();
        let route = scripted_route(
            (0..MAX_CATALOG_PAGES)
                .map(|index| {
                    let mut page = serde_json::to_value(&empty).unwrap();
                    page["next_page_token"] = serde_json::json!(format!("page-{index}"));
                    Ok(page)
                })
                .collect(),
        );
        let cache = Arc::new(CatalogCache::empty());
        let poller = CatalogPoller::with_route(route.clone(), identity(), cache);
        let error = poller.poll().await.unwrap_err();
        assert!(
            matches!(error, PollError::Refused { code: None, ref reason } if reason.contains("page limit")),
            "{error}"
        );
        assert_eq!(route.arguments.lock().unwrap().len(), MAX_CATALOG_PAGES);
    }

    #[tokio::test]
    async fn catalog_byte_limit_is_refused() {
        let route = scripted_route(vec![Ok(serde_json::to_value(response(10)).unwrap())]);
        let poller = CatalogPoller::with_route(route, identity(), Arc::new(CatalogCache::empty()));
        let error = poller.read_catalog(MAX_CATALOG_PAGES, 1).await.unwrap_err();
        assert!(
            matches!(error, PollError::Refused { code: None, ref reason } if reason.contains("byte limit")),
            "{error}"
        );
    }

    #[tokio::test]
    async fn catalog_bounds_charge_continuations_restarts_and_transport_retries() {
        let [first, last] = split_pages(&full_response(7, 10));
        let max_single_page = serde_json::to_vec(&first)
            .unwrap()
            .len()
            .max(serde_json::to_vec(&last).unwrap().len());
        let route = scripted_route(vec![Ok(first.clone()), Ok(last.clone())]);
        let poller =
            CatalogPoller::with_route(route.clone(), identity(), Arc::new(CatalogCache::empty()));
        assert!(
            matches!(poller.read_catalog(MAX_CATALOG_PAGES, max_single_page).await,
            Err(PollError::Refused { code: None, reason }) if reason.contains("byte limit"))
        );
        assert_eq!(route.arguments.lock().unwrap().len(), 2);

        let mut mismatch = last;
        mismatch["catalog_version"] = serde_json::json!(8);
        mismatch["resolved_at_ms"] = serde_json::json!(11);
        let route = scripted_route(vec![Ok(first.clone()), Ok(mismatch), Ok(first)]);
        let poller =
            CatalogPoller::with_route(route.clone(), identity(), Arc::new(CatalogCache::empty()));
        assert!(matches!(poller.read_catalog(3, MAX_CATALOG_BYTES).await,
            Err(PollError::Refused { code: None, reason }) if reason.contains("page limit")));
        assert_eq!(route.arguments.lock().unwrap().len(), 3);

        let route = scripted_route(vec![
            Err(ConnError::Transport("lost route".into())),
            Ok(serde_json::to_value(response(10)).unwrap()),
        ]);
        let poller =
            CatalogPoller::with_route(route.clone(), identity(), Arc::new(CatalogCache::empty()));
        assert!(matches!(poller.read_catalog(1, MAX_CATALOG_BYTES).await,
            Err(PollError::Refused { code: None, reason }) if reason.contains("page limit")));
        assert_eq!(route.arguments.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn snapshot_restart_limit_keeps_lkg_and_counts_one_failed_poll() {
        let full = full_response(7, 10);
        let [first, mut last] = split_pages(&full);
        last["catalog_version"] = serde_json::json!(8);
        last["resolved_at_ms"] = serde_json::json!(11);
        let route = scripted_route(
            (0..MAX_CATALOG_PASSES)
                .flat_map(|_| [Ok(first.clone()), Ok(last.clone())])
                .collect(),
        );
        let dir = test_dir();
        let path = dir.join("catalog.json");
        let cache = Arc::new(CatalogCache::open(&path));
        cache.refresh(full).unwrap();
        let before = std::fs::read(&path).unwrap();
        let poller = CatalogPoller::with_route(route.clone(), identity(), cache.clone());
        let error = poller.poll().await.unwrap_err();
        assert!(
            matches!(error, PollError::Refused { code: None, ref reason } if reason.contains("snapshot restart limit")),
            "{error}"
        );
        assert!(counts_at_the_loop(&error));
        cache.note_poll_failure(error.to_string());
        assert_eq!(cache.total_refusals(), 1);
        assert_eq!(cache.consecutive_refusals().0, 1);
        assert_eq!(cache.snapshot().unwrap().resolved_at_ms(), 10);
        assert_eq!(std::fs::read(path).unwrap(), before);
        assert_eq!(
            route.arguments.lock().unwrap().len(),
            2 * MAX_CATALOG_PASSES
        );
    }

    #[tokio::test]
    async fn malformed_or_duplicate_pages_fail_closed_without_restart() {
        let full = full_response(7, 10);
        let [first, last] = split_pages(&full);
        let mut invalid_pages = Vec::new();
        for field in ["source", "models", "catalog_version", "resolved_at_ms"] {
            let mut missing = last.clone();
            missing.as_object_mut().unwrap().remove(field);
            invalid_pages.push(missing);
        }
        let mut invalid_token = last.clone();
        invalid_token["next_page_token"] = serde_json::Value::Null;
        invalid_pages.push(invalid_token);
        let mut changed_source = last.clone();
        changed_source["source"] = serde_json::json!("other source");
        invalid_pages.push(changed_source);
        let mut duplicate_model = last.clone();
        duplicate_model["models"] = first["models"].clone();
        invalid_pages.push(duplicate_model);
        for field in ["withheld", "uncertain"] {
            let mut duplicate_row = last.clone();
            duplicate_row[field] = serde_json::json!([{"model": "same"}, {"model": "same"}]);
            invalid_pages.push(duplicate_row);
        }
        for invalid in invalid_pages {
            let route = scripted_route(vec![Ok(first.clone()), Ok(invalid.clone())]);
            let cache = Arc::new(CatalogCache::empty());
            let poller = CatalogPoller::with_route(route.clone(), identity(), cache.clone());
            let error = poller.poll().await.unwrap_err();
            assert!(
                matches!(error, PollError::Protocol(_)),
                "{invalid}: {error}"
            );
            assert_eq!(route.arguments.lock().unwrap().len(), 2);
            assert!(cache.snapshot().is_err());
        }
    }

    #[tokio::test]
    async fn unrelated_refusal_does_not_restart() {
        let route = scripted_route(vec![Ok(tool_reply(
            serde_json::json!({
                "code": "refused", "message": "catalog.get denied by policy",
            }),
            true,
        ))]);
        let poller =
            CatalogPoller::with_route(route.clone(), identity(), Arc::new(CatalogCache::empty()));
        assert!(matches!(
            poller.poll().await,
            Err(PollError::Refused { .. })
        ));
        assert_eq!(route.arguments.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn other_continuation_refusals_are_terminal_even_with_catalog_changed_text() {
        for code in ["refused", "permission_denied"] {
            let message = "catalog changed since the first page; restart from page one";
            let refusal = serde_json::json!({"code": code, "message": message});
            for result in [
                Ok(tool_reply(refusal.clone(), true)),
                Ok(refusal),
                Err(ConnError::Rejected(format!("{code} — {message}").into())),
            ] {
                let [first, _] = split_pages(&full_response(7, 10));
                let route = scripted_route(vec![Ok(first), result]);
                let cache = Arc::new(CatalogCache::empty());
                cache
                    .install_for_test(full_response(7, 1), CatalogSource::Fusiform)
                    .unwrap();
                let poller = CatalogPoller::with_route(route.clone(), identity(), cache.clone());
                let error = poller.poll().await.unwrap_err();
                assert!(
                    matches!(error, PollError::Refused { ref reason, .. } if reason.contains(code)),
                    "{error}"
                );
                let arguments = route.arguments.lock().unwrap();
                assert_eq!(
                    arguments.len(),
                    2,
                    "ordinary refusals must not restart the read"
                );
                assert!(arguments[1].get("page_token").is_some());
                assert_eq!(route.opens.load(Ordering::Relaxed), 1);
                assert_eq!(cache.snapshot().unwrap().resolved_at_ms(), 1);
            }
        }
    }

    #[tokio::test]
    async fn first_page_refusal_is_terminal() {
        for message in [
            "snapshot lease is no longer valid",
            "catalog changed since the first page; restart from page one",
        ] {
            let refusal = serde_json::json!({"code": "refused", "message": message});
            for result in [
                Ok(tool_reply(refusal.clone(), true)),
                Ok(refusal),
                Err(ConnError::Rejected(format!("refused — {message}").into())),
            ] {
                let route = scripted_route(vec![result]);
                let cache = Arc::new(CatalogCache::empty());
                cache
                    .install_for_test(response(1), CatalogSource::Fusiform)
                    .unwrap();
                let poller = CatalogPoller::with_route(route.clone(), identity(), cache.clone());
                let error = poller.poll().await.unwrap_err();
                assert!(
                    matches!(error, PollError::Refused { ref reason, .. } if reason.contains(message)),
                    "{error}"
                );
                let arguments = route.arguments.lock().unwrap();
                assert_eq!(
                    arguments.len(),
                    1,
                    "first-page refusals must not be retried"
                );
                assert!(arguments[0].get("page_token").is_none());
                assert_eq!(route.opens.load(Ordering::Relaxed), 1);
                assert_eq!(cache.snapshot().unwrap().resolved_at_ms(), 1);
            }
        }
    }

    #[tokio::test]
    async fn route_is_not_opened_until_the_first_poll() {
        let route = Arc::new(FakeRoute::default());
        let cache = Arc::new(CatalogCache::empty());
        let poller = CatalogPoller::with_route(route.clone(), identity(), cache);
        assert_eq!(route.opens.load(Ordering::Relaxed), 0);

        let error = poller.poll().await.expect_err("scripted route is down");
        assert!(matches!(error, PollError::Transport(_)));
        // TWO opens for one poll: the call fails, the handle is evicted, and the retry
        // opens a FRESH route before giving up. The subject here is still "zero before
        // the first poll"; the exact count is kept rather than loosened to non-zero so
        // that a change to the retry shape has to come through this assertion.
        assert_eq!(route.opens.load(Ordering::Relaxed), 2);
    }

    /// Every failed poll counts exactly ONCE, whatever refused it.
    ///
    /// `cache.refresh` counts its own refusals, so the loop must not count them again.
    /// Before this, two refused polls read as a streak of FOUR and crossed the degrade
    /// threshold a poll early, while transport failures counted once -- a shared counter
    /// whose classes weighed differently. Found by an audit round the same evening the
    /// double count shipped.
    #[test]
    fn the_loop_counts_only_failures_the_cache_did_not_already_count() {
        assert!(counts_at_the_loop(&PollError::Transport(
            "dead route".into()
        )));
        assert!(counts_at_the_loop(&PollError::Protocol("bad frame".into())));
        assert!(
            !counts_at_the_loop(&PollError::Cache("refused".into())),
            "cache.refresh already counted this one"
        );
    }

    /// And the counter itself still moves, so the rule above cannot pass by counting
    /// nothing at all.
    #[test]
    fn note_poll_failure_moves_both_counters() {
        let cache = CatalogCache::empty();
        assert_eq!(cache.consecutive_refusals().0, 0);
        cache.note_poll_failure("stale subc route handle".into());
        assert_eq!(cache.consecutive_refusals().0, 1);
        assert_eq!(cache.total_refusals(), 1);
    }

    /// A transport failure must be VISIBLE on the health probe.
    ///
    /// The counters lived inside `cache.refresh`, so a poll that died in transport left
    /// them at zero. On 2026-09-14 that read 0 refusals through a four-hour outage while
    /// only `catalog_age_ms` moved — a reassuring value returned through the exact
    /// failure the field exists to report.
    #[tokio::test]
    async fn a_transport_failure_is_counted_where_the_health_probe_can_see_it() {
        let route = Arc::new(FakeRoute::default());
        let cache = Arc::new(CatalogCache::empty());
        // Both attempts fail: the retry is exhausted, so the poll genuinely fails.
        for _ in 0..2 {
            route
                .responses
                .lock()
                .unwrap()
                .push_back(Err(ConnError::Transport("stale subc route handle".into())));
        }
        let poller = CatalogPoller::with_route(route.clone(), identity(), cache.clone());
        assert_eq!(cache.consecutive_refusals().0, 0);

        let error = poller.poll().await.expect_err("both attempts fail");
        poller.cache.note_poll_failure(error.to_string());

        let (streak, reason) = cache.consecutive_refusals();
        assert_eq!(
            streak, 1,
            "a transport failure is a poll that did not refresh"
        );
        assert!(
            reason
                .unwrap_or_default()
                .contains("stale subc route handle"),
            "the reason must name the transport cause, since the counter is now shared \
             with cache refusals and only the reason distinguishes them"
        );
        assert_eq!(cache.total_refusals(), 1);
    }

    /// A blip costs a round trip, not thirty minutes.
    ///
    /// The tool plane and the vault client both evict-and-retry-once on this class; this
    /// poller evicted and returned, so an ordinary placement of the target module left
    /// the catalog on LKG until the next interval. Retrying is safe WITHOUT error
    /// classification because `catalog.get` is a pure read -- a second attempt cannot
    /// double an effect, unlike a tool dispatch.
    #[tokio::test]
    async fn a_transport_blip_is_retried_once_rather_than_costing_an_interval() {
        let route = Arc::new(FakeRoute::default());
        let cache = Arc::new(CatalogCache::empty());
        route
            .responses
            .lock()
            .unwrap()
            .push_back(Err(ConnError::Transport("stale subc route handle".into())));
        route
            .responses
            .lock()
            .unwrap()
            .push_back(Ok(serde_json::to_value(response(1)).unwrap()));
        let poller = CatalogPoller::with_route(route.clone(), identity(), cache.clone());

        poller
            .poll()
            .await
            .expect("the retry must recover the poll, not merely be attempted");
        assert_eq!(
            route.opens.load(Ordering::Relaxed),
            2,
            "the retry must open a FRESH route; re-calling the evicted handle would \
             retry the exact condition that just failed"
        );
    }

    #[tokio::test]
    async fn admission_resolves_from_memory_while_fusiform_is_unreachable() {
        let route = Arc::new(FakeRoute::default());
        let cache = Arc::new(CatalogCache::empty());
        cache
            .install_for_test(response(1), CatalogSource::Fusiform)
            .unwrap();
        broca_catalog::install_global_catalog_cache(cache.clone());
        let poller = CatalogPoller::with_route(route, identity(), cache);

        let error = poller.poll().await.expect_err("fusiform is unreachable");
        assert!(matches!(error, PollError::Transport(_)));
        assert!(catalog()
            .expect("memory remains available")
            .model_for_serving("anthropic", "claude-sonnet-4-5")
            .is_some());
    }

    #[test]
    fn a_withdrawn_model_is_refused_by_a_fresh_episode_resolve() {
        let cache = Arc::new(CatalogCache::empty());
        cache
            .install_for_test(response(1), CatalogSource::Fusiform)
            .unwrap();
        broca_catalog::install_global_catalog_cache(cache);
        let result = broca_catalog::live::resolve_provider(
            "anthropic/claude-withdrawn",
            None,
            1024,
            &broca_catalog::live::AuthMode::Bearer("unused".into()),
            &broca_catalog::live::ResolveOptions::default(),
        );
        let error = match result {
            Ok(_) => panic!("withdrawn model unexpectedly resolved"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("withdrawn upstream"), "{error}");
        assert!(
            error.to_string().contains("anthropic/claude-withdrawn"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn resolution_does_not_wait_for_a_reachable_but_slow_route() {
        let route = Arc::new(FakeRoute::default());
        *route.delay.lock().unwrap() = Some(Duration::from_millis(250));
        route
            .responses
            .lock()
            .unwrap()
            .push_back(Ok(serde_json::to_value(response(1)).unwrap()));
        let cache = Arc::new(CatalogCache::empty());
        cache
            .install_for_test(response(1), CatalogSource::Fusiform)
            .unwrap();
        broca_catalog::install_global_catalog_cache(cache.clone());
        let poller = CatalogPoller::with_route(route.clone(), identity(), cache);
        let slow_poll = tokio::spawn({
            let poller = poller.clone();
            async move { poller.poll().await }
        });
        tokio::task::yield_now().await;

        let started = Instant::now();
        let model = catalog()
            .expect("memory catalog exists")
            .model_for_serving("anthropic", "claude-sonnet-4-5");
        let elapsed = started.elapsed();
        assert!(model.is_some());
        assert!(
            elapsed < Duration::from_millis(25),
            "memory resolution waited {elapsed:?} for the slow route"
        );
        slow_poll.await.unwrap().unwrap();
        assert_eq!(
            route.arguments.lock().unwrap().first(),
            Some(&serde_json::json!({
                "fact_prefixes": FUSIFORM_FACT_PREFIXES,
                "include_retired": true,
                "paged": true,
            }))
        );
    }
}
