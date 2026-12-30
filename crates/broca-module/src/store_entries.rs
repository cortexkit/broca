//! What the compaction provider and history readers read from a session kept in the session
//! store (`broca_session_store`): the `compaction-runner/v1` route's operations and
//! `session.history`.
//!
//! Reads use the session's actor when it is open, or a read-only view of the store.
//! Replies use the store's incarnation and history version and its message ids; they do not
//! include a subscribe cursor.
//!
//! The `compaction-runner/v1` route on a store session:
//! - `bind` admits only the session's frozen compaction provider: the provider named by the
//!   plan its latest run froze, else by its first run's plan, read back from the setup parts
//!   each run's start names ([`frozen_provider`]). The session must be on the current
//!   compaction contract (its first run froze a compaction plan version). Refusals use
//!   `compaction_not_permitted` with the applicable reasons. Admission is all `bind` does
//!   here: it doesn't push a Setup to the provider when it binds, because the session store
//!   holds no provider's per-session compaction state between runs. The next run sends its
//!   own Setup when it starts.
//! - `session.entries` serves the compaction entries `Session::entries` stores, projected by
//!   `broca_session_loop::entries::project`.
//! - `session.applied_view` serves the view the session's latest step applied and the provider
//!   that handed it over (`applied_by`), from the actor's restored state or an open-log replay.
//! - `session.apply_view` writes an accepted view, which only the session's writer may do.
//!   The store actor doesn't take one yet, so it is refused by name
//!   (`not_served_on_new_storage`).
//!
//! `session.history` on a store session (`crate::history::read`) takes its head facts from
//! [`history_head`] and its pages from `session.read` with display facts. The raw form
//! includes each message's sender. Message ids name the store's own ids, which only the store
//! resolves. The display form's output references find a named part and the compaction view
//! its writing request rendered under from facts recorded beside each message
//! (`crate::store_output_refs`).
//!
//! A read cleans tag notation out of a reply wherever the run that wrote it cleans:
//! [`attach_part_tags`] numbers each message, and marks it for cleaning, by the tag rules its
//! run froze.

use broca_core::compaction_v2::protocol::{
    read::{Cursor, Entry, Head, ReadPage, ReadRequest, Select},
    view::{AppliedView, AppliedViewRequest},
    wire::{not_permitted_reasons, Refusal},
};
use broca_core::compaction_v2::{session::Session as CompactionSession, state::State};
use broca_protocol::BindIdentity;
use broca_session_loop::parts::Parts;
use broca_session_store::backend::SessionBackend;
use broca_session_store::record::RunStart;
use broca_session_store::session::{Session, StoredEntry};
use serde_json::value::{to_raw_value, RawValue};

use crate::chat_border::{page_start, Served};
use crate::store_open::StoreRuntime;

/// The refusal code of an operation this build doesn't serve for a session kept in the new
/// storage. Permanent: retrying on this build can't succeed.
pub const NOT_SERVED_ON_NEW_STORAGE: &str = "not_served_on_new_storage";

fn internal(message: impl Into<String>) -> Refusal {
    Refusal::new("internal_error", message, None)
}

/// Whether the session is on the current compaction contract (`Operations::on_contract`): its
/// latest run started under a compaction plan version, as every run of a session created on it
/// does, and as every run does from the one that moved a session onto it. A session with no run
/// yet isn't.
pub fn on_contract<B: SessionBackend>(session: &Session<B>) -> bool {
    session.operations.on_contract()
}

/// The compaction provider in force: the one the plan of the session's latest run names, or,
/// when that run froze no plan, the one its first run's plan names. This is the ownership
/// rule, read here from the setup parts each run's start names. `None` for a session with no
/// run, or whose plan in force names no compaction item.
pub fn frozen_provider<B: SessionBackend>(
    parts: &dyn Parts,
    session: &Session<B>,
) -> Result<Option<String>, String> {
    Ok(frozen_compaction(parts, session)?.map(|item| item.0))
}

/// [`frozen_provider`] with the preset and the settings that plan gives it.
pub(crate) fn frozen_compaction<B: SessionBackend>(
    parts: &dyn Parts,
    session: &Session<B>,
) -> Result<Option<broca_core::compaction::CompactionItem>, String> {
    let manifest_of = |start: &RunStart, which: &str| {
        broca_session_loop::run::admission_of_start(start, parts)
            .map(|admission| admission.manifest)
            .map_err(|error| format!("the session's {which} run start: {error:?}"))
    };
    let latest = match session
        .operations
        .run
        .as_ref()
        .and_then(|run| run.start.as_ref())
    {
        Some(start) => manifest_of(start, "latest")?,
        None => None,
    };
    let manifest = match latest {
        Some(manifest) => Some(manifest),
        None => match session.operations.owner.first_start.as_ref() {
            Some(first) => manifest_of(first, "first")?,
            None => None,
        },
    };
    Ok(manifest
        .as_deref()
        .map(broca_core::compaction::item)
        .transpose()?
        .flatten())
}

/// Serves one `compaction-runner/v1` operation for the session `key`, kept in the session store.
/// `caller` is the daemon-attested module id of the route, never a body field. The session's actor
/// serves it when it holds the session open (see `store_reads`).
pub async fn compaction_runner(
    registry: &crate::registry::LineageRegistry,
    store: &StoreRuntime,
    key: &BindIdentity,
    caller: Option<String>,
    method: String,
    params: Box<RawValue>,
) -> Result<Box<RawValue>, Refusal> {
    use crate::store_reads::{StoreReadReply, StoreReadRequest};
    let request = StoreReadRequest::Compaction {
        key: key.clone(),
        caller,
        method,
        params,
    };
    match store.read(registry, key, request.clone()).await {
        Ok(Some(StoreReadReply::Compaction(answer))) => answer,
        Ok(Some(_)) => Err(internal(format!("{:?}", crate::store_reads::mismatched()))),
        // The session's creation never committed: the route's own refusal for it.
        Ok(None) => {
            let StoreReadRequest::Compaction {
                caller,
                method,
                params,
                ..
            } = request
            else {
                unreachable!("built above");
            };
            // No root holds the session, so it names no parts: any root's parts serve it.
            serve_compaction::<broca_session_store::backend::LocalBackend>(
                store.parts_for(
                    broca_records::session_storage::StorageClass::Ordinary,
                    store.new_sessions(),
                ),
                None,
                key,
                caller.as_deref(),
                &method,
                &params,
                // No root holds the session, so it has no entries to attribute.
                &EntryAttribution::Known(false),
                None,
            )
            .await
        }
        Err(error) => Err(internal(format!("{error:?}"))),
    }
}

/// What a `session.entries` read knows of whether the session's compaction provider declared
/// entry attribution (`compaction-entry-speaks-for/v1`), which decides whether the entries it
/// serves keep `speaks_for`.
#[derive(Clone)]
pub enum EntryAttribution {
    /// What the session's actor found in the provider's catalog entry at the latest Setup it
    /// sent, or learned since.
    Known(bool),
    /// No successful catalog read has established the declaration yet. Entries must wait.
    Unknown,
    /// Nothing is known here, as for a session no actor holds: the provider's catalog entry is
    /// read through this plane when the read is served. A provider can't withdraw the
    /// declaration without restarting, and a restarted provider is sent Setup again, so the
    /// catalog answers what the latest Setup found. Without a plane, nothing is declared.
    Catalog(Option<std::sync::Arc<dyn broca_core::CompactionPlane>>),
}

impl std::fmt::Debug for EntryAttribution {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Known(declared) => f.debug_tuple("Known").field(declared).finish(),
            Self::Unknown => f.write_str("Unknown"),
            Self::Catalog(plane) => f
                .debug_tuple("Catalog")
                .field(&plane.as_ref().map(|_| "plane"))
                .finish(),
        }
    }
}

impl EntryAttribution {
    /// Whether `provider` declared entry attribution.
    pub async fn declared(
        &self,
        provider: &str,
    ) -> broca_core::compaction_v2::runtime::AttributionDeclaration {
        use broca_core::compaction_v2::runtime::AttributionDeclaration;
        match self {
            Self::Known(declared) => AttributionDeclaration::known(*declared),
            Self::Unknown => AttributionDeclaration::Unknown,
            Self::Catalog(Some(plane)) => match plane.provider_capabilities(provider).await {
                broca_core::ProviderCapabilities::Declared(provides) => {
                    AttributionDeclaration::known(
                        broca_core::compaction_v2::protocol::provides_entry_speaks_for(&provides),
                    )
                }
                broca_core::ProviderCapabilities::NotInCatalog => {
                    AttributionDeclaration::NotDeclared
                }
                broca_core::ProviderCapabilities::Unknown => AttributionDeclaration::Unknown,
            },
            Self::Catalog(None) => AttributionDeclaration::NotDeclared,
        }
    }
}

/// [`compaction_runner`] over a loaded `session`, whose runs name their setup parts in `parts`.
/// `None` is a session whose creation never committed. `attribution` decides whether the
/// entries served keep `speaks_for`.
#[allow(clippy::too_many_arguments)]
pub async fn serve_compaction<B: SessionBackend>(
    parts: &dyn Parts,
    session: Option<&Session<B>>,
    key: &BindIdentity,
    caller: Option<&str>,
    method: &str,
    params: &RawValue,
    attribution: &EntryAttribution,
    token_counts: Option<&std::sync::Mutex<broca_core::compaction_v2::tokens::Counts>>,
) -> Result<Box<RawValue>, Refusal> {
    serve_compaction_with_actor(
        parts,
        None,
        session,
        key,
        caller,
        method,
        params,
        attribution,
        token_counts,
        None,
    )
    .await
}

/// An open actor can use its own compaction state and read bounded ordinal pages in batches.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn serve_compaction_with_actor<B: SessionBackend>(
    parts: &dyn Parts,
    store: Option<&StoreRuntime>,
    session: Option<&Session<B>>,
    key: &BindIdentity,
    caller: Option<&str>,
    method: &str,
    params: &RawValue,
    attribution: &EntryAttribution,
    token_counts: Option<&std::sync::Mutex<broca_core::compaction_v2::tokens::Counts>>,
    actor: Option<&CompactionSession>,
) -> Result<Box<RawValue>, Refusal> {
    if method == broca_wire::head_import::OP_HARNESS_MOVE_LIST_PAGE {
        return move_list::page(session, caller, params).await;
    }
    if method == "bind" && move_list::admit_bind(session, caller).await? {
        return to_raw_value(&serde_json::json!({})).map_err(|error| internal(error.to_string()));
    }
    let session = admit(parts, session, caller)?;
    match method {
        "bind" => to_raw_value(&serde_json::json!({})).map_err(|error| internal(error.to_string())),
        "session.entries" => {
            let request: ReadRequest = serde_json::from_str(params.get())
                .map_err(|error| Refusal::invalid_params("", error.to_string()))?;
            if matches!(request.select, Select::After { limit: Some(0), .. }) {
                return Err(Refusal::invalid_params(
                    "select.limit",
                    "compaction entries limit must be at least 1",
                ));
            }
            let mut full_request = request.clone();
            full_request.detail = broca_core::compaction_v2::protocol::read::Detail::Full;
            full_request.max_bytes = None;
            let local = std::sync::Mutex::new(broca_core::compaction_v2::tokens::Counts::default());
            let cache = token_counts.unwrap_or(&local);
            let admission = session
                .operations
                .run
                .as_ref()
                .and_then(|run| run.start.as_ref())
                .map(|start| broca_session_loop::run::admission_of_start(start, parts))
                .transpose()
                .map_err(|error| internal(format!("token count run configuration: {error:?}")))?;
            let finish = |page: ReadPage| match &admission {
                Some(admission) => {
                    let mut counts = cache.lock().unwrap_or_else(|error| error.into_inner());
                    counts.configure(
                        &broca_session_loop::compaction::frozen(admission),
                        admission.manifest.as_deref(),
                    );
                    counts.finish_page(page, &request)
                }
                None => page,
            };
            let sealed = match session.earlier().is_empty() {
                true => None,
                false => {
                    let max_bytes = request.max_bytes;
                    let page =
                        earlier::page(session, store, caller, &full_request, max_bytes, &finish);
                    Box::pin(page).await?
                }
            };
            let mut page = match (&request.select, request.max_bytes) {
                _ if sealed.is_some() => sealed.expect("just checked"),
                (Select::After { .. }, _) if actor.is_some() => {
                    page::after(session, &full_request, request.max_bytes.is_some(), finish)
                        .await
                        .map_err(internal)?
                }
                // With no count limit, only the byte cap bounds the page, and reading, projecting
                // and counting every entry after the start to keep the few that fit cost the whole
                // rest of the transcript per page. Read a growing prefix instead, until the page
                // stops short of what was read or nothing follows it. Paging stops at the first
                // entry that doesn't fit, and each entry is counted alone, so the page is the one
                // the whole rest would have made.
                (Select::After { limit: None, .. }, Some(_)) => {
                    let mut count = CAPPED_ENTRIES_FIRST;
                    loop {
                        let mut bounded = full_request.clone();
                        if let Select::After { limit, .. } = &mut bounded.select {
                            *limit = Some(count);
                        }
                        let read = entries_page(session, &bounded).await.map_err(internal)?;
                        let (read_len, exhausted) = (read.entries.len(), read.next_after.is_none());
                        let page = finish(read);
                        if exhausted || page.entries.len() < read_len {
                            break page;
                        }
                        count = count.saturating_mul(4);
                    }
                }
                _ => finish(
                    entries_page(session, &full_request)
                        .await
                        .map_err(internal)?,
                ),
            };
            if page.entries.iter().any(|entry| entry.numbers_unknown) {
                earlier::check_number_support(store, caller).await?;
            }
            // Admission let only the provider the plan in force names through, so the caller
            // is that provider.
            let declared = match caller {
                Some(provider) => attribution.declared(provider).await.value().ok_or_else(|| {
                    Refusal::new(
                        "projection_not_ready",
                        "compaction entry attribution is unknown because the provider catalog could not be read",
                        Some(serde_json::json!({"class": broca_protocol::ErrorClass::Transient.shared_class()})),
                    )
                })?,
                None => false,
            };
            broca_core::compaction_v2::entries::gate_speaks_for(&mut page.entries, declared);
            to_raw_value(&page).map_err(|error| internal(error.to_string()))
        }
        "session.applied_view" => {
            let _: AppliedViewRequest = serde_json::from_str(params.get())
                .map_err(|error| Refusal::invalid_params("", error.to_string()))?;
            if let Some(answer) = actor.and_then(|actor| applied_from_actor(actor, session)) {
                return answer;
            }
            let records = session
                .open_log_records()
                .await
                .map_err(|error| internal(format!("{error:?}")))?;
            let state = broca_session_loop::compaction::restore(&records, key, &session.operations)
                .map_err(internal)?;
            applied_answer(&state)
        }
        // Applied by the session's actor (`apply_view`): a caller that holds no actor, such as
        // the converter's check over a session built in memory, can't apply one.
        "session.apply_view" => Err(Refusal::new(
            NOT_SERVED_ON_NEW_STORAGE,
            "session.apply_view is applied by the session's actor",
            Some(serde_json::json!({ "method": method })),
        )),
        _ => Err(Refusal::unknown_method(method)),
    }
}

fn applied_from_actor<B: SessionBackend>(
    actor: &CompactionSession,
    session: &Session<B>,
) -> Option<Result<Box<RawValue>, Refusal>> {
    let durable = &session.operations.view_applied.as_ref()?.view;
    if !actor.is_initialized() {
        return None;
    }
    // The run can hold the state while awaiting a compactor that is making this very read.
    let state = actor.state.try_lock().ok()?;
    let applied = state.applied()?;
    (applied.version == durable.version && applied.checksum == durable.checksum.as_str())
        .then(|| applied_answer(&state))
}

fn applied_answer(state: &State) -> Result<Box<RawValue>, Refusal> {
    let answer = match state.applied_received() {
        Some(view) => {
            let mut answer = serde_json::json!({ "view": view });
            // The provider is absent for a view a run's step accepted.
            if let Some(module) = state.applied_by() {
                answer["applied_by"] = serde_json::json!(module);
            }
            answer
        }
        None => serde_json::json!({}),
    };
    to_raw_value(&answer).map_err(|error| internal(error.to_string()))
}

mod earlier;
pub(crate) use earlier::{entries_of, projected};
pub(crate) mod move_list;
mod page;

/// How many entries a byte-capped `session.entries` read with no count limit reads first; each
/// further read takes four times as many (see `serve_compaction`). Small in tests, so a short
/// session exercises the reads that follow the first.
const CAPPED_ENTRIES_FIRST: u64 = if cfg!(test) { 1 } else { 64 };

/// The route's admission, as every method of it is admitted: only the compaction provider the
/// plan in force names, on a session on the current compaction contract. The session, once
/// admitted.
fn admit<'s, B: SessionBackend>(
    parts: &dyn Parts,
    session: Option<&'s Session<B>>,
    caller: Option<&str>,
) -> Result<&'s Session<B>, Refusal> {
    // A session whose creation never committed holds no run, so it isn't on the contract.
    let Some(session) = session else {
        return Err(Refusal::compaction_not_permitted(
            not_permitted_reasons::SESSION_NOT_HELD,
        ));
    };
    let contract = on_contract(session);
    let provider = if contract {
        frozen_provider(parts, session).map_err(internal)?
    } else {
        None
    };
    broca_core::compaction_v2::authority::check_bind(contract, provider.as_deref(), caller)?;
    Ok(session)
}

/// `session.apply_view` on the route, for the session `key` kept in the session store: admitted
/// and read by the route, then applied by the session's actor, which records the view and
/// sets it in the compaction state it hands to every run (`StoreCommand::ApplyView`).
pub async fn apply_view(
    registry: &crate::registry::LineageRegistry,
    store: &StoreRuntime,
    key: &BindIdentity,
    caller: Option<String>,
    params: Box<RawValue>,
) -> Result<Box<RawValue>, Refusal> {
    #[derive(serde::Deserialize)]
    struct RawApply {
        view: Box<RawValue>,
    }
    // Admitted as the route admits every method, by the session's actor when one is open.
    compaction_runner(
        registry,
        store,
        key,
        caller.clone(),
        "bind".into(),
        RawValue::from_string("{}".into()).map_err(|error| internal(error.to_string()))?,
    )
    .await?;
    let request: RawApply = serde_json::from_str(params.get())
        .map_err(|error| Refusal::invalid_params("", error.to_string()))?;
    broca_core::compaction_v2::received::ReceivedView::parse(&request.view)
        .map_err(|error| Refusal::invalid_params("view", error.to_string()))?;
    let command = crate::store_import::StoreCommand::ApplyView(Box::new(
        crate::store_import::ApplyViewCommand {
            view: request.view,
            caller,
        },
    ));
    use crate::store_import::StoreOutcome;
    match registry.route_store_command(key, command).await {
        Ok(StoreOutcome::ViewApplied(answer)) => {
            RawValue::from_string(answer).map_err(|error| internal(error.to_string()))
        }
        Ok(StoreOutcome::Refused(refusal)) => {
            Err(Refusal::new(refusal.code, refusal.message, refusal.detail))
        }
        Ok(other) => Err(internal(format!(
            "session.apply_view was answered {other:?}"
        ))),
        Err(error) => Err(internal(error.to_string())),
    }
}

/// A stored message as the compaction entry `session.entries` serves.
pub(crate) fn project(stored: &StoredEntry) -> Result<Entry, String> {
    #[cfg(test)]
    PROJECTED.with(|projected| projected.set(projected.get() + 1));
    broca_session_loop::entries::project(stored)
}

#[cfg(test)]
thread_local! {
    /// How many entries this thread projected, so a test can count what a read cost.
    pub(crate) static PROJECTED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Every compaction entry of the session, oldest first: what a view is checked against.
pub async fn all_entries<B: SessionBackend>(session: &Session<B>) -> Result<Vec<Entry>, String> {
    #[cfg(test)]
    WHOLE_READS.with(|reads| reads.set(reads.get() + 1));
    entries_from(session, session.first_ordinal()).await
}

/// The compaction transcript from `from`, projecting the sealed part in bounded batches.
pub(crate) async fn entries_from<B: SessionBackend>(
    session: &Session<B>,
    mut from: u64,
) -> Result<Vec<Entry>, String> {
    #[cfg(test)]
    let (mut read_time, mut project_time) = (std::time::Duration::ZERO, std::time::Duration::ZERO);
    // Keep the finished projection for the check, not a second copy of the entire decoded
    // transcript alongside it. Each read still joins split tool turns before projection.
    const SEALED_BATCH: usize = 8192;
    let window = session.conversation.window_start();
    let mut entries = Vec::new();
    let mut projection_error = None;
    loop {
        let limit = if from < window {
            (window - from).min(SEALED_BATCH as u64) as usize
        } else {
            usize::MAX
        };
        #[cfg(test)]
        let started = std::time::Instant::now();
        let stored = crate::store_read::served_compaction_entries(session, from, limit)
            .await
            .map_err(|error| format!("{error:?}"))?;
        let stored = broca_session_loop::entries::join_split_turns(session, stored)
            .await
            .map_err(|error| format!("{error:?}"))?;
        #[cfg(test)]
        {
            read_time += started.elapsed();
        }
        let next = stored.last().map_or(window, |last| last.ordinal + 1);
        #[cfg(test)]
        let started = std::time::Instant::now();
        // As with a single read, a storage error takes precedence over a projection error.
        if projection_error.is_none() {
            for entry in stored {
                match project(&entry) {
                    Ok(entry) => entries.push(entry),
                    Err(error) => {
                        projection_error = Some(error);
                        break;
                    }
                }
            }
        }
        #[cfg(test)]
        {
            project_time += started.elapsed();
        }
        if from >= window {
            break;
        }
        from = next;
    }
    #[cfg(test)]
    if entries.len() > 300_000 {
        let structs = std::mem::size_of_val(entries.as_slice())
            + entries
                .iter()
                .map(|entry| std::mem::size_of_val(entry.parts.as_slice()))
                .sum::<usize>();
        eprintln!("full read/fold: {read_time:?}; projection: {project_time:?}; entry and part structs: {structs} bytes");
    }
    projection_error.map_or(Ok(entries), Err)
}

#[cfg(test)]
thread_local! {
    /// How many times [`all_entries`] ran on this thread, for tests pinning that a path reads
    /// only part of a long session.
    pub static WHOLE_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// A `session.entries` page over the whole transcript (`broca_core::compaction_v2::views::page`)
/// with the newest entry and the applied view as its head. An `after` read loads only the
/// entries from the ordinal it names, one past its limit so the page knows whether more
/// follow; a read by ids or tags looks at every entry.
pub async fn entries_page<B: SessionBackend>(
    session: &Session<B>,
    request: &ReadRequest,
) -> Result<ReadPage, String> {
    let _timing = broca_session_store::metrics::Phase::EntriesPage
        .start()
        .with_session(|| Some(session.address().0.clone()));
    let served = Served::of(session);
    // A read by ids or by part numbers reads only the entries it names, found by their ids or by
    // a search over the numbering, never the whole transcript. A compaction provider asks for a
    // few named entries this way when a session starts with it, and on a head with hundreds of
    // thousands of messages a whole-transcript read took tens of seconds.
    let stored = match &request.select {
        Select::After {
            after_ordinal,
            limit,
        } => {
            let from = page_start(after_ordinal.unwrap_or(0).saturating_add(1), served.first);
            let count = count_with_lookahead(*limit);
            crate::store_read::served_compaction_entries(session, from, count).await
        }
        Select::Mids { mids } => {
            crate::store_read::served_compaction_entries_by_mid(session, mids).await
        }
        Select::Tags { tags } => {
            crate::store_read::served_compaction_entries_by_tag(session, tags).await
        }
        // Paging matches no entry for any other selection, so none is read.
        _ => Ok(Vec::new()),
    }
    .map_err(|error| format!("{error:?}"))?;
    let stored = broca_session_loop::entries::join_split_turns(session, stored)
        .await
        .map_err(|error| format!("{error:?}"))?;
    let entries = stored.iter().map(project).collect::<Result<Vec<_>, _>>()?;
    let head = entries_head(session, served, entries.last()).await?;
    Ok(broca_core::compaction_v2::views::page(
        &entries, request, head,
    ))
}

fn count_with_lookahead(limit: Option<u64>) -> usize {
    limit.map_or(usize::MAX, |limit| {
        usize::try_from(limit)
            .unwrap_or(usize::MAX)
            .saturating_add(1)
    })
}

async fn entries_head<B: SessionBackend>(
    session: &Session<B>,
    served: Served,
    last: Option<&Entry>,
) -> Result<Head, String> {
    let newest = match last {
        Some(last) if last.ordinal >= served.newest => Some(cursor(last)),
        _ if served.last_ordinal().is_none() => None,
        _ => {
            let last = crate::store_read::served_compaction_entries(session, served.newest, 1)
                .await
                .map_err(|error| format!("{error:?}"))?;
            last.first().map(project).transpose()?.as_ref().map(cursor)
        }
    };
    let mut head = Head::new();
    head.newest = newest;
    head.applied_view = session
        .operations
        .view_applied
        .as_ref()
        .map(|applied| AppliedView::new(applied.view.version, &applied.view.checksum));
    Ok(head)
}

fn cursor(entry: &Entry) -> Cursor {
    Cursor::new(entry.ordinal, &entry.mid, &entry.digest)
}

/// What `session.history` reads about a session kept in the session store besides its pages:
/// head facts from `session.head` and the session store's message ids.
#[derive(Debug, Clone, PartialEq)]
pub struct HistoryHead {
    /// The identity a history cursor is bound to: the store's incarnation, or `unwritten` for a
    /// session whose creation never committed.
    pub incarnation: String,
    pub history_version: u64,
    /// The newest message's number in the chat; `None` for a session with no message.
    pub last_ordinal: Option<u64>,
    /// The number of the chat's first message, or of the session's when nothing says where the
    /// messages before it are.
    pub first_ordinal: u64,
    /// The number of the last message of each earlier part of the chat, oldest first. A page of
    /// `session.read` ends at each of them.
    pub borders: Vec<u64>,
    /// The ordinal (from 1) of the message the read names by id, when the session holds one by
    /// that id. Only the store resolves its own ids: they aren't positions.
    pub mid_ordinal: Option<u64>,
}

/// The [`HistoryHead`] of the session `key`, resolving `mid` when the read names a message.
pub async fn history_head(
    registry: &crate::registry::LineageRegistry,
    store: &StoreRuntime,
    key: &BindIdentity,
    mid: Option<&str>,
) -> Result<HistoryHead, crate::serve::ServeError> {
    use crate::store_reads::{StoreReadReply, StoreReadRequest};
    let request = StoreReadRequest::HistoryHead {
        mid: mid.map(str::to_owned),
    };
    match store.read(registry, key, request).await? {
        Some(StoreReadReply::HistoryHead(head)) => head,
        Some(_) => Err(crate::store_reads::mismatched()),
        // The session's creation never committed, so it holds nothing, as `session.read` serves
        // it.
        None => Ok(HistoryHead {
            incarnation: "unwritten".into(),
            history_version: 0,
            last_ordinal: None,
            first_ordinal: 1,
            borders: Vec::new(),
            mid_ordinal: None,
        }),
    }
}

/// The [`HistoryHead`] of a loaded `session`, resolving `mid` when the read names a message.
pub(crate) async fn history_head_of<B: SessionBackend>(
    session: &Session<B>,
    store: Option<&StoreRuntime>,
    mid: Option<&str>,
) -> Result<HistoryHead, crate::serve::ServeError> {
    let served = Served::of(session);
    let head = session.head();
    let failed = |error| crate::store_read::read_failed(&head.triple, None, error);
    let mut mid_ordinal = match mid {
        Some(mid) => crate::chat_border::message_by_id(session, mid)
            .await
            .map_err(failed)?,
        None => None,
    };
    if let (Some(mid), None) = (mid, mid_ordinal) {
        if let Some(earlier) = crate::chat_parts::Earlier::of(session, store).map_err(failed)? {
            mid_ordinal = crate::chat_parts::message_by_id(earlier, mid).await?;
        }
    }
    let borders: Vec<u64> = session
        .earlier()
        .iter()
        .map(|named| named.part.through.ordinal)
        .collect();
    Ok(HistoryHead {
        incarnation: broca_session_store::codec::hex(&head.incarnation.0),
        history_version: crate::store_exposure::display_history_version(
            head.history_version,
            crate::store_exposure::clean_imports(&session.operations),
        ),
        last_ordinal: served.last_ordinal().or(borders.last().copied()),
        first_ordinal: if borders.is_empty() { served.first } else { 1 },
        borders,
        mid_ordinal,
    })
}

/// Attaches to each message of a read page the part numbers from the computed tag rules each
/// run froze (`broca_core::tags::computed_rules` over its run config), read back from the
/// run's start and the setup parts it names, once per run on the page.
///
/// A message in `numbering` (by zero-based ordinal: the run that numbered it and the number
/// before its first part, `EntryFacts::runner_tag_base`) is numbered from that base under
/// its run's rules, so output references find the parts a request showed by the numbers it
/// showed them with. Every other model-written message is marked only for reply cleaning,
/// wherever its run cleans, so every exposure (`broca_protocol::tags::exposed_message`)
/// cleans tag notation out of the reply text exactly where that run cleans. A message no run
/// wrote (an import) is neither numbered nor cleaned.
pub(crate) async fn attach_part_tags<B: SessionBackend>(
    source: &crate::store_read::parked_page::PageSource<'_, B>,
    parts: &dyn Parts,
    messages: &mut [broca_core::SessionReadMessage],
    numbering: &std::collections::BTreeMap<u64, (String, u64)>,
) -> Result<(), String> {
    use broca_protocol::tags::{ComputedRules, ComputedTags, PartTags};
    let mut runs: std::collections::HashMap<String, Option<ComputedRules>> = Default::default();
    for message in messages {
        // A page's messages are numbered from 0 until the reply is built.
        let numbered = numbering.get(&message.ordinal);
        let run_id = match (numbered, &message.run) {
            (Some((run_id, _)), _) => run_id,
            (None, Some(run))
                if message.message.role == broca_protocol::content::Role::Assistant =>
            {
                &run.run_id
            }
            _ => continue,
        };
        if !runs.contains_key(run_id) {
            let rules = source.run_rules(parts, run_id).await?;
            runs.insert(run_id.clone(), rules);
        }
        let Some(rules) = runs[run_id] else {
            // A part's message comes with numbers computed from its facts, which can't tell that
            // its run is from before runs computed them.
            message.message.set_tags(None);
            continue;
        };
        if let Some((_, base)) = numbered {
            let mut high = *base;
            broca_protocol::tags::number_message(&mut message.message, rules, &mut high)
                .map_err(|_| format!("message {}'s part numbers overflow", message.ordinal))?;
        } else if rules.clean {
            message.message.set_tags(Some(std::sync::Arc::new(PartTags {
                parts: vec![None; message.message.content.len()],
                computed: Some(ComputedTags {
                    render: true,
                    clean: true,
                    base: 0,
                }),
            })));
        }
    }
    Ok(())
}
