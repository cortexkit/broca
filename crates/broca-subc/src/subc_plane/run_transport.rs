use super::*;
use broca_core::clock::SleepAwareInstant;
use broca_core::tool_plane::{CompatibleTool, FrozenProviderDeclarations, PlanManifest};
use broca_fetch_plan::admit::{decode_transport_catalog, ToolCatalog, OPTIONAL_TOOL_BUDGET};
use std::sync::LazyLock;

// A catalog read younger than this is not read again: at most one read attempt per minute per
// catalog request ([`Key`]), even during an outage. A route failure clears the throttle so a
// restarted provider can be read immediately. Past it, a run starts with the newest read and the
// provider is read beside it ([`SubcToolPlane::read_beside`]), so a responsive provider's change
// reaches the chat's next run; a provider started again since its last read is waited for. The time
// that the computer slept counts.
const TRANSPORT_CACHE_TTL: Duration = Duration::from_secs(60);

/// The most catalog requests whose answers are kept at once. Past it, the request no run has
/// asked about for longest is forgotten, so the cache holds what current sessions use rather
/// than every request ever made. A forgotten request is read again by its next run, as one past
/// the TTL is.
const TRANSPORT_CACHE_CAPACITY: usize = 256;

/// Everything a catalog read depends on: the provider, the request sent to it (the plan's
/// params and preset, as encoded on the wire), and the session and scope its route is bound
/// to. A provider may answer another session, scope or set of params with other definitions,
/// so an answer serves only runs that would send the same request on the same route.
#[derive(Clone, PartialEq, Eq, Hash)]
struct Key {
    provider: String,
    request: String,
    session: SessionKey,
    scope: ScopeKey,
    run: Option<String>,
    route: Option<RouteHandle>,
}
#[derive(Default)]
struct Entry {
    state: Mutex<State>,
    refresh: tokio::sync::Mutex<()>,
    routed: tokio::sync::OnceCell<FrozenProviderDeclarations>,
}
#[derive(Default)]
struct State {
    latest: Option<Arc<Snapshot>>,
    last_success: Option<SleepAwareInstant>,
    last_attempt: Option<SleepAwareInstant>,
    /// The start of the provider the last attempt found running.
    attempted: Option<Start>,
    /// What the session's latest run was given. A read beside that run replaces `latest`, never
    /// this, so everything the run takes comes from one read.
    given: Option<Arc<Snapshot>>,
}

impl State {
    fn attempt(&mut self, started: Option<Start>) {
        self.last_attempt = Some(SleepAwareInstant::now());
        self.attempted = started;
    }

    fn read(&mut self, snapshot: Snapshot, at: SleepAwareInstant) {
        self.latest = Some(Arc::new(snapshot));
        self.last_success = Some(at);
    }
}

/// One start of a provider's program: the daemon's incarnation and the number it gave the launch,
/// the pair a `route.open` pins a target by.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Start {
    incarnation: String,
    spawn: u64,
}

impl Start {
    /// The start `entry` runs under. `None` when that can't be told: the module isn't running (one
    /// being restarted is still listed with its last start), or nothing the daemon launched.
    fn of(entry: &CatalogEntry) -> Option<Self> {
        if !entry.is_running() {
            return None;
        }
        Some(Self {
            incarnation: entry.incarnation.clone()?,
            spawn: entry.spawn?,
        })
    }

    fn listed(listed: &crate::provider_catalog::ProviderCatalog, provider: &str) -> Option<Self> {
        Self::of(crate::provider_catalog::find_module(listed, provider)?)
    }
}
type Slot = Arc<Entry>;
struct Cached {
    slot: Slot,
    /// When a run last looked this request up; the least recent is forgotten first.
    used: Instant,
}
type Cache = Mutex<HashMap<Key, Cached>>;
static CACHE: LazyLock<Cache> = LazyLock::new(Cache::default);
static ROUTED_CACHE: LazyLock<Cache> = LazyLock::new(Cache::default);
static WARNINGS: LazyLock<Mutex<HashSet<(String, &'static str)>>> = LazyLock::new(Mutex::default);

/// How a run gets a provider's newest catalog.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Need {
    /// The last read or attempt is recent: the run takes what is known.
    Known,
    /// The run takes what is known, and the provider is read beside it, for the next run.
    Beside,
    /// The run waits for the provider's answer.
    Wait,
}

struct Snapshot {
    catalog: ToolCatalog,
    declarations: FrozenProviderDeclarations,
    /// The start of the provider that answered, when the daemon's list named one.
    started: Option<Start>,
}

/// Drop every cached catalog of `provider`. The cache is keyed by the provider id the plan froze,
/// while a dead route names the id the module is listed under now, so a renamed module's
/// entries are dropped under either id.
pub(super) fn invalidate(provider: &str) {
    CACHE
        .lock()
        .unwrap()
        .retain(|key, _| !broca_protocol::same_module(&key.provider, provider));
}

/// The cached slot for `key`, if any, marked as just used.
fn cached(key: &Key, cache: &Cache) -> Option<Slot> {
    let mut cache = cache.lock().unwrap();
    let cached = cache.get_mut(key)?;
    cached.used = Instant::now();
    Some(Arc::clone(&cached.slot))
}

/// The slot for `key`, made if missing, marked as just used. Making one past
/// [`TRANSPORT_CACHE_CAPACITY`] forgets the least recently used slots first. A slot some run
/// still holds (it is reading or refreshing it) is never forgotten, so a lookup in progress
/// keeps seeing the slot it found.
fn slot(key: Key, cache: &Cache) -> Slot {
    let mut cache = cache.lock().unwrap();
    let now = Instant::now();
    if let Some(cached) = cache.get_mut(&key) {
        cached.used = now;
        return Arc::clone(&cached.slot);
    }
    while cache.len() >= TRANSPORT_CACHE_CAPACITY {
        let coldest = cache
            .iter()
            .filter(|(_, cached)| Arc::strong_count(&cached.slot) == 1)
            .min_by_key(|(_, cached)| cached.used)
            .map(|(key, _)| key.clone());
        let Some(coldest) = coldest else {
            break;
        };
        cache.remove(&coldest);
    }
    let slot = Slot::default();
    cache.insert(
        key,
        Cached {
            slot: Arc::clone(&slot),
            used: now,
        },
    );
    slot
}

/// The `tool.catalog` request a run of the plan `plan` sends `provider`: the params of the
/// provider's plan item, and its preset.
fn catalog_request(
    plan: &serde_json::Value,
    dispatch: &ToolManifest,
    provider: &str,
) -> cortexkit_role_tool_provider::catalog::CatalogRequest {
    let item = plan["tool_items"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|item| item["provider"].as_str() == Some(provider));
    let params = item
        .and_then(|item| item["params"].as_object())
        .cloned()
        .unwrap_or_default();
    let mut request = cortexkit_role_tool_provider::catalog::CatalogRequest::new(params);
    if let Some(preset) = dispatch.provider_preset(provider) {
        request = request.with_preset(preset.to_owned());
    }
    request
}

fn cache_key(
    provider: &str,
    request: &cortexkit_role_tool_provider::catalog::CatalogRequest,
    bind: &BindIdentity,
    scope: Option<&SessionScope>,
) -> Option<Key> {
    Some(Key {
        provider: provider.to_owned(),
        request: serde_json::to_string(request).ok()?,
        session: SubcToolPlane::session_key(bind),
        scope: scope_key(scope),
        run: None,
        route: None,
    })
}

fn warn(provider: &str, cause: &'static str) {
    if WARNINGS
        .lock()
        .unwrap()
        .insert((provider.to_owned(), cause))
    {
        // A provider's error body may contain private data; log only the discovery cause.
        tracing::warn!(target: "tool_transport", provider, cause,
            "run transport discovery unavailable; retaining newest known declarations");
    }
}

fn transport_only(mut facts: FrozenProviderDeclarations) -> FrozenProviderDeclarations {
    facts.schema_pins = None;
    facts.routed_tools = None;
    facts
}

fn drifted_tool<'a>(
    manifest: &'a PlanManifest,
    provider: &str,
    old: &FrozenProviderDeclarations,
    current: &Snapshot,
) -> Option<&'a str> {
    manifest
        .tools
        .iter()
        .filter(|tool| tool.module.as_deref() == Some(provider))
        .find_map(|tool| {
            let Some(now) = current
                .catalog
                .tools
                .iter()
                .find(|now| now.name == tool.name)
            else {
                return Some(tool.name.as_str());
            };
            let raw = manifest.raw_routed_tool(provider, tool);
            let unchanged = match (
                old.schema_pins
                    .as_ref()
                    .and_then(|pins| pins.get(&tool.name))
                    .filter(|pin| !pin.schema_digest.is_empty()),
                current
                    .catalog
                    .schema_pins
                    .get(&tool.name)
                    .filter(|pin| !pin.schema_digest.is_empty()),
            ) {
                (Some(before), Some(after)) => before == after,
                _ => {
                    now.name == tool.name
                        && now.description == raw.description
                        && now.has_same_input_schema(raw)
                }
            };
            (!unchanged).then_some(tool.name.as_str())
        })
}

/// `manifest`'s versioned tools whose provider's newest catalog read serves the same major
/// under another definition ([`broca_core::tool_plane::ToolPlane::compatible_tools`]). Reads only
/// what [`SubcToolPlane::refresh_run_transport`] gave this run of `bind` under `scope` for the
/// request it sends each provider, never another session's or another request's answer.
pub(super) fn compatible_tools(
    bind: &BindIdentity,
    scope: Option<&SessionScope>,
    manifest: &PlanManifest,
) -> Vec<CompatibleTool> {
    let Ok(dispatch) =
        ToolManifest::from_shared_tools(Arc::clone(&manifest.tools)).with_plan_manifest(manifest)
    else {
        return Vec::new();
    };
    let Ok(plan) = serde_json::from_str::<serde_json::Value>(manifest.plan.as_json_text()) else {
        return Vec::new();
    };
    manifest
        .tools
        .iter()
        .filter_map(|tool| {
            let provider = tool.module.as_deref()?;
            let frozen = dispatch
                .provider_declarations(provider)?
                .schema_pins
                .as_ref()?
                .get(&tool.name)?;
            let major = frozen.major?;
            let request = catalog_request(&plan, &dispatch, provider);
            let slot = cached(&cache_key(provider, &request, bind, scope)?, &CACHE)?;
            let current = slot.state.lock().unwrap().given.clone()?;
            let pin = current.catalog.schema_pins.get(&tool.name)?;
            if pin.major != Some(major) {
                return None;
            }
            let now = current
                .catalog
                .tools
                .iter()
                .find(|now| now.name == tool.name)?;
            let raw = manifest.raw_routed_tool(provider, tool);
            let unchanged = now.description == raw.description
                && now.has_same_input_schema(raw)
                && pin.schema_digest == frozen.schema_digest;
            (!unchanged).then(|| CompatibleTool {
                provider: provider.to_owned(),
                tool: now.clone(),
                pin: pin.clone(),
            })
        })
        .collect()
}

/// Keeps what an admission that began at `read_at` read of each provider's catalog as that
/// provider's newest read, for the runs of the session `bind` admitted under `scope`. The run the
/// message starts then takes the plan as it was just read, rather than asking every provider the
/// same question again: a provider that needs seconds to answer held a new session's first message
/// up twice, and one that answers only once its own message is answered held it up to the
/// deadline both times.
///
/// Every definition kept here is the one `manifest` froze, so a run of that plan finds nothing
/// changed. It serves as long as any other read ([`TRANSPORT_CACHE_TTL`] from `read_at`); a run
/// that starts later, as one waiting in the queue may, reads the catalogs again. `listed` is the
/// daemon's list as the admission saw it before it asked the providers.
pub(crate) fn keep_admitted(
    bind: &BindIdentity,
    scope: Option<&SessionScope>,
    manifest: &PlanManifest,
    listed: Option<&crate::provider_catalog::ProviderCatalog>,
    read_at: SleepAwareInstant,
) {
    let Ok(dispatch) =
        ToolManifest::from_shared_tools(Arc::clone(&manifest.tools)).with_plan_manifest(manifest)
    else {
        return;
    };
    let Ok(plan) = serde_json::from_str::<serde_json::Value>(manifest.plan.as_json_text()) else {
        return;
    };
    for provider in tool_providers(manifest) {
        let request = catalog_request(&plan, &dispatch, provider);
        let Some(key) = cache_key(provider, &request, bind, scope) else {
            continue;
        };
        let declarations = dispatch
            .provider_declarations(provider)
            .cloned()
            .unwrap_or_default();
        let snapshot = Snapshot {
            catalog: ToolCatalog {
                tools: manifest
                    .tools
                    .iter()
                    .filter(|tool| tool.module.as_deref() == Some(provider))
                    .map(|tool| manifest.raw_routed_tool(provider, tool).clone())
                    .collect(),
                schema_pins: declarations.schema_pins.clone().unwrap_or_default(),
            },
            declarations,
            started: listed.and_then(|listed| Start::listed(listed, provider)),
        };
        let slot = slot(key, &CACHE);
        let mut state = slot.state.lock().unwrap();
        if state.last_success.is_none_or(|newest| newest <= read_at) {
            state.read(snapshot, read_at);
        }
    }
}

/// The providers of `manifest`'s tools.
fn tool_providers(manifest: &PlanManifest) -> BTreeSet<&str> {
    manifest
        .tools
        .iter()
        .filter_map(|tool| tool.module.as_deref())
        .collect()
}

/// What one provider is asked for a run, and where its answer is kept.
struct Asked<'a> {
    provider: &'a str,
    request: cortexkit_role_tool_provider::catalog::CatalogRequest,
    slot: Slot,
    session_identity: bool,
}

impl SubcToolPlane {
    pub(super) async fn refresh_run_transport(
        &self,
        bind: &BindIdentity,
        scope: Option<&SessionScope>,
        manifest: &PlanManifest,
        asked_by: Option<&str>,
    ) -> BTreeMap<String, FrozenProviderDeclarations> {
        let Ok(dispatch) = ToolManifest::from_shared_tools(Arc::clone(&manifest.tools))
            .with_plan_manifest(manifest)
        else {
            return BTreeMap::new();
        };
        let deadline =
            Instant::now() + OPTIONAL_TOOL_BUDGET.min(broca_fetch_plan::ADMISSION_DEADLINE);
        let Ok(plan) = serde_json::from_str::<serde_json::Value>(manifest.plan.as_json_text())
        else {
            return BTreeMap::new();
        };
        let asked: Vec<_> = tool_providers(manifest)
            .into_iter()
            .filter_map(|provider| {
                let request = catalog_request(&plan, &dispatch, provider);
                let slot = slot(cache_key(provider, &request, bind, scope)?, &CACHE);
                Some(Asked {
                    provider,
                    request,
                    slot,
                    session_identity: dispatch.uses_session_identity(provider),
                })
            })
            .collect();
        let listed = self.listed_for(&asked, deadline).await;
        let (mut wait, mut beside) = (Vec::new(), Vec::new());
        for asked in &asked {
            let mut need = asked.need(listed.as_deref());
            // The module that sent this run's message waits for the run's start, so it may be
            // unable to answer until then: waiting for it would only use up the time.
            if need == Need::Wait
                && asked_by
                    .is_some_and(|module| broca_protocol::same_module(module, asked.provider))
            {
                if asked.slot.state.lock().unwrap().latest.is_none() {
                    warn(asked.provider, "sender_never_read");
                }
                need = Need::Beside;
            }
            match need {
                Need::Known => {}
                Need::Beside => beside.push(asked),
                Need::Wait => wait.push(asked),
            }
        }
        let reader = CatalogReader::of(self, bind, scope);
        reader.read_beside(&beside, listed.clone());
        // The providers are asked at the same time, so the run waits for the slowest of them, and
        // one that never answers doesn't use up the others' time.
        join_all(
            wait.iter()
                .map(|asked| reader.read_now(asked, listed.as_deref(), deadline)),
        )
        .await;
        let mut overrides = BTreeMap::new();
        for Asked { provider, slot, .. } in &asked {
            let current = {
                let mut state = slot.state.lock().unwrap();
                let latest = state.latest.clone();
                state.given.clone_from(&latest);
                latest
            };
            let Some(current) = current else {
                continue;
            };
            let frozen = dispatch
                .provider_declarations(provider)
                .cloned()
                .unwrap_or_default();
            if let Some(tool) = drifted_tool(manifest, provider, &frozen, &current) {
                tracing::info!(target: "tool_transport", provider, tool,
                    "tool schema drift keeps provider transport declarations frozen for this run");
                continue;
            }
            let current = transport_only(current.declarations.clone());
            if current != transport_only(frozen) {
                overrides.insert((*provider).to_owned(), current);
            }
        }
        overrides
    }

    /// The daemon's list of modules, to tell whether each asked provider was started again since
    /// its last read. A connection that follows the list serves it from memory. One that doesn't
    /// reads it when a provider is due, and otherwise a recent read is taken as it is. `None` when
    /// it can't be read in time.
    async fn listed_for(
        &self,
        asked: &[Asked<'_>],
        deadline: Instant,
    ) -> Option<Arc<crate::provider_catalog::ProviderCatalog>> {
        let due = asked.iter().any(|asked| !asked.recent());
        if asked.is_empty() || !(due || self.conn.catalog_generation().is_some()) {
            return None;
        }
        let read = async {
            match self.conn.catalog_generation() {
                Some(_) => self.catalog_snapshot().await,
                None => self.refresh_catalog_snapshot().await,
            }
        };
        let began = Instant::now();
        let listed = tokio::time::timeout_at(deadline, read).await;
        let outcome = match &listed {
            Ok(Ok(_)) => "answered",
            Ok(Err(_)) => "failed",
            Err(_) => "unfinished",
        };
        broca_fetch_plan::provider_wait::observe(
            "subc",
            "catalog.list",
            "run_start",
            began.elapsed(),
            outcome,
        );
        listed.ok()?.ok()
    }
}

impl Asked<'_> {
    /// Whether the provider was read, or an attempt made, less than [`TRANSPORT_CACHE_TTL`] ago.
    fn recent(&self) -> bool {
        let state = self.slot.state.lock().unwrap();
        [state.last_success, state.last_attempt]
            .into_iter()
            .flatten()
            .any(|time| time.elapsed() < TRANSPORT_CACHE_TTL)
    }

    fn need(&self, listed: Option<&crate::provider_catalog::ProviderCatalog>) -> Need {
        let now = listed.and_then(|listed| Start::listed(listed, self.provider));
        let recent = self.recent();
        let state = self.slot.state.lock().unwrap();
        let read = state.latest.as_ref().and_then(|read| read.started.as_ref());
        let same = read.is_some() && read == now.as_ref();
        // A new program may have withdrawn what the old one promised.
        let another =
            read.is_some() && now.is_some() && !same && state.attempted.as_ref() != now.as_ref();
        match (recent, same) {
            (true, _) if !another => Need::Known,
            (false, true) => Need::Beside,
            _ => Need::Wait,
        }
    }
}

/// Reads providers' catalogs over routes of its own, for one session. It holds only what a read
/// needs of the plane, so a read can go on beside the run that wanted it.
#[derive(Clone)]
struct CatalogReader {
    conn: Arc<dyn ToolPlaneConnection>,
    closer: Arc<RouteCloser>,
    describer: Option<Arc<dyn ScopeDescriber>>,
    bind: BindIdentity,
    scope: Option<SessionScope>,
    /// The stamp the session's routes are held under at the run's epoch.
    held: Option<ScopeStamp>,
}

/// The sessions whose catalogs are being read beside a run: one such read each at a time.
static BESIDE: LazyLock<Mutex<HashSet<(SessionKey, ScopeKey)>>> = LazyLock::new(Mutex::default);

/// A session's turn to read beside its run, given back when dropped.
struct BesideTurn((SessionKey, ScopeKey));

impl BesideTurn {
    fn take(bind: &BindIdentity, scope: Option<&SessionScope>) -> Option<Self> {
        let session = (SubcToolPlane::session_key(bind), scope_key(scope));
        // The turn is made only once it is taken, and outside the lock: dropping one takes the
        // lock and gives the session's turn back.
        let taken = BESIDE.lock().unwrap().insert(session.clone());
        taken.then(|| Self(session))
    }
}

impl Drop for BesideTurn {
    fn drop(&mut self) {
        BESIDE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.0);
    }
}

impl CatalogReader {
    fn of(plane: &SubcToolPlane, bind: &BindIdentity, scope: Option<&SessionScope>) -> Self {
        Self {
            conn: Arc::clone(&plane.conn),
            closer: Arc::clone(&plane.closer),
            describer: plane.describer.lock().unwrap().clone(),
            held: scope.and_then(|scope| plane.held_stamp_at_run_epoch(bind, scope)),
            bind: bind.clone(),
            scope: scope.cloned(),
        }
    }

    /// Reads the catalogs of `asked` in a task of its own, for the session's next run. Nothing
    /// waits for it, and it changes only what is known, not what this run was given. A session
    /// whose last such read is still going on starts none.
    fn read_beside(
        &self,
        asked: &[&Asked<'_>],
        listed: Option<Arc<crate::provider_catalog::ProviderCatalog>>,
    ) {
        if asked.is_empty() {
            return;
        }
        let Some(turn) = BesideTurn::take(&self.bind, self.scope.as_ref()) else {
            return;
        };
        let reader = self.clone();
        let asked: Vec<_> = asked
            .iter()
            .map(|asked| {
                (
                    asked.provider.to_owned(),
                    asked.request.clone(),
                    Arc::clone(&asked.slot),
                    asked.session_identity,
                )
            })
            .collect();
        tokio::spawn(async move {
            let _turn = turn;
            let deadline = Instant::now() + OPTIONAL_TOOL_BUDGET;
            join_all(
                asked
                    .iter()
                    .map(|(provider, request, slot, session_identity)| {
                        let asked = Asked {
                            provider,
                            request: request.clone(),
                            slot: Arc::clone(slot),
                            session_identity: *session_identity,
                        };
                        let (reader, listed) = (&reader, listed.as_deref());
                        async move {
                            if let Err(cause) = reader.read(&asked, listed, deadline).await {
                                warn(provider, cause);
                            }
                        }
                    }),
            )
            .await;
        });
    }

    /// Reads the catalog of `asked` for a run that waits for it, until `deadline` at most.
    async fn read_now(
        &self,
        asked: &Asked<'_>,
        listed: Option<&crate::provider_catalog::ProviderCatalog>,
        deadline: Instant,
    ) {
        let began = Instant::now();
        let read = self.read(asked, listed, deadline).await;
        broca_fetch_plan::provider_wait::observe(
            asked.provider,
            broca_fetch_plan::CATALOG_OP,
            "run_start",
            began.elapsed(),
            match read {
                Ok(()) => "answered",
                Err("lookup_failed") => "failed",
                Err(_) => "unfinished",
            },
        );
        if let Err(cause) = read {
            warn(asked.provider, cause);
        }
    }

    /// One read of the catalog of `asked`, whose answer becomes the newest known one. Fails with
    /// how it failed.
    async fn read(
        &self,
        asked: &Asked<'_>,
        listed: Option<&crate::provider_catalog::ProviderCatalog>,
        deadline: Instant,
    ) -> Result<(), &'static str> {
        // Reads of the same request take turns, including those of concurrent session starts.
        let Ok(_turn) = tokio::time::timeout_at(deadline, asked.slot.refresh.lock()).await else {
            return Err("lookup_unfinished");
        };
        // A read that finished while this one waited for its turn answers it too.
        if asked.need(listed) == Need::Known {
            return Ok(());
        }
        asked
            .slot
            .state
            .lock()
            .unwrap()
            .attempt(listed.and_then(|listed| Start::listed(listed, asked.provider)));
        let read = self.read_transport(asked, listed.ok_or("lookup_failed")?);
        match tokio::time::timeout_at(deadline, read).await {
            Ok(Ok(snapshot)) => {
                let mut state = asked.slot.state.lock().unwrap();
                state.read(snapshot, SleepAwareInstant::now());
                Ok(())
            }
            Ok(Err(_)) => Err("lookup_failed"),
            Err(_) => Err("lookup_unfinished"),
        }
    }

    /// The selector a scoped read of `provider` opens under: the run's frozen epoch, or a later
    /// live epoch its owner re-synced the scope at ([`followed_scope_selector`]), compared against
    /// the stamp the session's routes hold at the run's epoch when they hold one.
    async fn selector(
        &self,
        scope: &SessionScope,
        provider: &str,
    ) -> Result<ScopeSelector, ToolPlaneError> {
        scope_reading::admitted_selector(self.conn.as_ref(), scope)
            .await
            .map_err(RouteEnsureError::into_plane)?;
        followed_scope_selector(
            self.describer.as_deref(),
            scope,
            self.held.as_ref(),
            &self.bind,
            provider,
        )
        .await
        .map(|followed| followed.selector)
        .map_err(|detail| ToolPlaneError::ScopeRefused {
            code: SCOPE_UNVERIFIABLE.into(),
            detail,
        })
    }

    async fn read_transport(
        &self,
        asked: &Asked<'_>,
        listed: &crate::provider_catalog::ProviderCatalog,
    ) -> Result<Snapshot, ToolPlaneError> {
        let provider = asked.provider;
        let entry = crate::provider_catalog::find_module(listed, provider).ok_or_else(|| {
            ToolPlaneError::Unavailable("provider absent from daemon catalog".into())
        })?;
        // A daemon without `scopes/v1` would drop the selector and bind the route unscoped,
        // so a scoped session's catalog is read only where the scope is attested.
        let selector = match &self.scope {
            Some(scope) => Some(self.selector(scope, provider).await?),
            None => None,
        };
        let route = self
            .conn
            .route_open_dispatch(
                provider,
                &self.bind,
                selector.as_ref(),
                RouteShape {
                    tool_provider_v1: true,
                    session_identity: asked.session_identity,
                    ..Default::default()
                },
                false,
                Some(Arc::clone(&listed.aft_harness)),
            )
            .await
            .map_err(conn_to_plane)?;
        // Even a timed-out catalog must release the route it opened.
        struct Close(Arc<RouteCloser>, RouteHandle);
        impl Drop for Close {
            fn drop(&mut self) {
                let (closer, route) = (Arc::clone(&self.0), self.1);
                tokio::spawn(async move {
                    closer.close(route).await;
                });
            }
        }
        let _close = Close(Arc::clone(&self.closer), route);
        read_transport_on_route(self.conn.as_ref(), provider, &asked.request, &route, entry).await
    }
}

impl SubcToolPlane {
    pub(super) async fn routed_transport(
        &self,
        ctx: &BatchCtx,
        provider: &str,
        request: &cortexkit_role_tool_provider::catalog::CatalogRequest,
        route: &RouteHandle,
    ) -> Result<FrozenProviderDeclarations, ToolPlaneError> {
        let mut key = cache_key(provider, request, &ctx.bind, ctx.scope.as_ref())
            .ok_or_else(|| ToolPlaneError::Unavailable("invalid routed catalog request".into()))?;
        key.run = Some(ctx.run_id.0.clone());
        // A replacement route may reach another provider incarnation with different promises.
        key.route = Some(*route);
        let entry = slot(key, &ROUTED_CACHE);
        entry
            .routed
            .get_or_try_init(|| async {
                tokio::time::timeout(OPTIONAL_TOOL_BUDGET, async {
                    let catalog = self.catalog_snapshot().await?;
                    let catalog =
                        if crate::provider_catalog::find_module(&catalog, provider).is_none() {
                            self.refresh_catalog_snapshot().await?
                        } else {
                            catalog
                        };
                    let listed = crate::provider_catalog::find_module(&catalog, provider)
                        .ok_or_else(|| {
                            ToolPlaneError::Unavailable(
                                "provider absent from daemon catalog".into(),
                            )
                        })?;
                    read_transport_on_route(self.conn.as_ref(), provider, request, route, listed)
                        .await
                        .map(|s| s.declarations)
                })
                .await
                .map_err(|_| {
                    ToolPlaneError::Unavailable(format!("{provider} transport discovery timed out"))
                })?
            })
            .await
            .cloned()
    }
}

/// Asks `provider`, which the daemon lists as `entry`, for its catalog over `route`.
async fn read_transport_on_route(
    conn: &dyn ToolPlaneConnection,
    provider: &str,
    request: &cortexkit_role_tool_provider::catalog::CatalogRequest,
    route: &RouteHandle,
    entry: &subc_control::CatalogEntry,
) -> Result<Snapshot, ToolPlaneError> {
    let keepalive = crate::provider_catalog::catalog_entry_provides(
        entry,
        cortexkit_role_tool_provider::CALL_KEEPALIVE_CAPABILITY,
    );
    let call_yield = crate::provider_catalog::catalog_entry_provides(
        entry,
        cortexkit_role_tool_provider::CALL_YIELD_V1,
    );
    let args = serde_json::to_value(request)
        .map_err(|error| ToolPlaneError::Unavailable(error.to_string()))?;
    let answer = conn
        .tool_call(
            route,
            broca_fetch_plan::CATALOG_OP,
            &args,
            None,
            OPTIONAL_TOOL_BUDGET,
            args.get("preset").and_then(serde_json::Value::as_str),
        )
        .await
        .map_err(conn_to_plane)?;
    let (catalog, declarations) = decode_transport_catalog(provider, answer, keepalive, call_yield)
        .map_err(|_| ToolPlaneError::Unavailable("invalid transport catalog".into()))?;
    Ok(Snapshot {
        catalog,
        declarations,
        started: Start::of(entry),
    })
}

#[cfg(test)]
mod cache_tests {
    use super::*;

    fn key(n: usize) -> Key {
        Key {
            provider: "transport-capacity".into(),
            request: n.to_string(),
            session: SubcToolPlane::session_key(&BindIdentity::new("/project", "test", "capacity")),
            scope: None,
            run: None,
            route: None,
        }
    }

    /// The cache keeps at most [`TRANSPORT_CACHE_CAPACITY`] requests. Past it, the least recently
    /// used request no run holds is forgotten, so memory follows the requests current runs make,
    /// not every request ever made; one looked up again, or held by a run, stays.
    #[tokio::test(start_paused = true)]
    async fn the_transport_cache_forgets_its_least_recently_used_request_past_its_capacity() {
        // Other tests can fill the shared cache and evict entries before these checks.
        let cache = Cache::default();
        let held = slot(key(0), &cache);
        for n in 1..TRANSPORT_CACHE_CAPACITY {
            tokio::time::advance(Duration::from_millis(1)).await;
            drop(slot(key(n), &cache));
        }
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(cached(&key(1), &cache).is_some());
        tokio::time::advance(Duration::from_millis(1)).await;
        drop(slot(key(TRANSPORT_CACHE_CAPACITY), &cache));
        let cache = cache.lock().unwrap();
        assert!(cache.len() <= TRANSPORT_CACHE_CAPACITY, "{}", cache.len());
        assert!(
            Arc::ptr_eq(&cache[&key(0)].slot, &held),
            "a slot a run holds is never forgotten"
        );
        assert!(
            cache.contains_key(&key(1)),
            "a request looked up again stays"
        );
        assert!(
            !cache.contains_key(&key(2)),
            "the least recently used request goes"
        );
        assert!(cache.contains_key(&key(TRANSPORT_CACHE_CAPACITY)));
    }
}
