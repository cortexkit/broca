//! What output references read from a session kept in the session store: where a part number sits,
//! and the compaction view under which the request for the model step that wrote a message was
//! rendered. Both are read from facts recorded when each message was placed
//! (`EntryFacts::runner_tag_base`, `EntryFacts::legacy_view_seq`), never by replaying the session,
//! so either read costs a bounded number of lookups whatever the session's length.

use std::sync::Arc;

use broca_core::compaction_provider::view::CompactionView;
use broca_core::compaction_v2::protocol::view::View;
use broca_records::record::StoredViewEdit;
use broca_session_loop::parts::Parts;
use broca_session_store::backend::SessionBackend;
use broca_session_store::codec::Id128;
use broca_session_store::idindex::IdKind;
use broca_session_store::record::{Record, View as StoredView, ViewRef};
use broca_session_store::session::{PageDirection, Session, SessionError, StoredEntry};

use crate::chat_parts::{closed_rows, Earlier, PartRows, Rows};
use crate::serve::ServeError;
use crate::store_open::StoreRuntime;
use crate::store_reads::{mismatched, StoreReadReply, StoreReadRequest};
use crate::{LineageKey, LineageRegistry};

/// The type name a first-protocol compaction view keeps as a ledger event on a session converted
/// from the old log format (`CompactionViewApplied` record).
const LEGACY_VIEW_EVENT: &str = "compaction_view_applied";

/// The computed part-number rules run `run_id` froze (`broca_core::tags::computed_rules` over
/// its run config), read back from the run's start and the setup parts it names. `None` for a
/// run that numbers nothing, or one the session holds no start for (an import).
pub async fn run_rules<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    run_id: &str,
) -> Result<Option<broca_protocol::tags::ComputedRules>, String> {
    use broca_session_loop::writer::Writer;
    run_rules_from(
        session.head().session_id,
        parts,
        run_id,
        Writer::run_start(session, run_id),
    )
    .await
}

pub(crate) async fn run_rules_from(
    session_id: broca_session_store::codec::Id128,
    parts: &dyn Parts,
    run_id: &str,
    start: impl std::future::Future<
        Output = Result<
            Option<broca_session_store::record::RunStart>,
            broca_session_store::session::SessionError,
        >,
    >,
) -> Result<Option<broca_protocol::tags::ComputedRules>, String> {
    Ok(run_facts_from(session_id, parts, run_id, start)
        .await?
        .rules)
}

/// Whether the messages run `run_id` stored were streamed with their blocks announced in stored
/// order (llm-runner's `block_order`), as the run's frozen render config's family says
/// ([`broca_provider::wire::FrozenRenderConfig::announces_block_order_in`]). A run the session
/// holds no start for (an import's seeded messages) announced nothing, and so does one whose start
/// or config can't be read: block order never fails a read. Read and kept with the run's
/// part-number rules, so a page costs one render config decode per run.
pub(crate) async fn run_block_order_from(
    session_id: broca_session_store::codec::Id128,
    parts: &dyn Parts,
    run_id: &str,
    start: impl std::future::Future<
        Output = Result<
            Option<broca_session_store::record::RunStart>,
            broca_session_store::session::SessionError,
        >,
    >,
) -> bool {
    run_facts_from(session_id, parts, run_id, start)
        .await
        .is_ok_and(|facts| facts.block_order)
}

/// [`run_block_order_from`] for a session the actor holds open.
pub async fn run_block_order<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    run_id: &str,
) -> bool {
    use broca_session_loop::writer::Writer;
    run_block_order_from(
        session.head().session_id,
        parts,
        run_id,
        Writer::run_start(session, run_id),
    )
    .await
}

async fn run_facts_from(
    session_id: broca_session_store::codec::Id128,
    parts: &dyn Parts,
    run_id: &str,
    start: impl std::future::Future<
        Output = Result<
            Option<broca_session_store::record::RunStart>,
            broca_session_store::session::SessionError,
        >,
    >,
) -> Result<RunFacts, String> {
    let key = (session_id, run_id.to_owned());
    if let Some(facts) = RUN_RULES.get(&key) {
        return facts.readable(run_id);
    }
    let facts = match start
        .await
        .map_err(|error| format!("run {run_id}'s start: {error:?}"))?
    {
        None => RunFacts::default(),
        Some(start) => facts_of_start(parts, &start),
    };
    RUN_RULES.put(key, facts);
    facts.readable(run_id)
}

/// The facts run `start` froze, decoded from its render config part. A config that can't be read
/// is noted as such, once, and kept so it is never decoded again: its run's messages read as
/// unordered, and a read of its rules fails as it always did.
fn facts_of_start(parts: &dyn Parts, start: &broca_session_store::record::RunStart) -> RunFacts {
    match broca_session_loop::run::run_frozen_facts(start, parts) {
        Ok(frozen) => RunFacts {
            rules: frozen.computed_rules(),
            block_order: broca_provider::wire::FrozenRenderConfig::announces_block_order_in(
                &frozen.frozen_render_config,
            ),
            unreadable: false,
        },
        Err(_) => {
            // The run id only: the config's own bytes may hold the conversation.
            tracing::warn!(
                target: "broca.block_order",
                run_id = %start.run_id,
                "a run's frozen config can't be read; its messages read as unordered",
            );
            RunFacts {
                unreadable: true,
                ..RunFacts::default()
            }
        }
    }
}

/// [`run_block_order_from`] for a projection that holds the run's start record: the control
/// projection, which gives a call's `tool_started` the order of its block. Kept with the same
/// per-run facts a page read keeps. A start whose config can't be read announced nothing.
pub(crate) fn run_block_order_of_start(
    session_id: broca_session_store::codec::Id128,
    parts: &dyn Parts,
    start: &broca_session_store::record::RunStart,
) -> bool {
    let key = (session_id, start.run_id.clone());
    if let Some(facts) = RUN_RULES.get(&key) {
        return facts.block_order;
    }
    let facts = facts_of_start(parts, start);
    RUN_RULES.put(key, facts);
    facts.block_order
}

/// What a page read keeps of one run's frozen config: its part-number rules and whether its
/// messages were announced block by block.
#[derive(Debug, Clone, Copy, Default)]
struct RunFacts {
    rules: Option<broca_protocol::tags::ComputedRules>,
    block_order: bool,
    /// The run's frozen config couldn't be read: it has no rules to give, and announced nothing.
    unreadable: bool,
}

impl RunFacts {
    /// These facts, or the error a read of an unreadable config's rules gets.
    fn readable(self, run_id: &str) -> Result<Self, String> {
        if self.unreadable {
            return Err(format!("run {run_id}'s config can't be read"));
        }
        Ok(self)
    }
}

/// The runs' rules [`run_rules`] read last, by session (its id, minted when it is created, so a
/// session deleted and created again under the same name is another) and run. A run's start freezes
/// its rules and nothing changes them, but reading them decodes the run's whole render config, and
/// a page read asks for the rules of every run on the page: apps reading long histories asked for
/// thousands of runs' rules again and again (23,392 render config decodes, 625 MB, in the ten
/// minutes after one restart). Holds at most [`RUN_RULES_KEPT`] runs, the oldest forgotten first.
static RUN_RULES: std::sync::LazyLock<Kept<RulesKey, RunFacts, RUN_RULES_KEPT>> =
    std::sync::LazyLock::new(Default::default);

const RUN_RULES_KEPT: usize = 16_384;

/// The plan manifest run `run_id` was admitted under: the one its start froze, which after a plan
/// refresh is the refreshed plan's, not the session's first. A run the session holds no start
/// for (an import's seeded messages) reads under the first run's manifest. `None` for a run
/// admitted without a plan.
pub(crate) async fn run_manifest<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    store: Option<&StoreRuntime>,
    run_id: &str,
) -> Result<Option<std::sync::Arc<broca_records::record::PlanManifest>>, ServeError> {
    use broca_session_loop::writer::Writer;
    let frozen = |start: &broca_session_store::record::RunStart, parts: &dyn Parts| {
        broca_session_loop::run::frozen_manifest(start, parts)
            .map_err(|error| failed(format!("run {run_id}'s plan manifest: {error:?}")))
    };
    let own = Writer::run_start(session, run_id)
        .await
        .map_err(|error| failed(format!("run {run_id}'s start: {error:?}")))?;
    if let Some(start) = own {
        return frozen(&start, parts);
    }
    let earlier = Earlier::of(session, store)
        .map_err(|error| failed(format!("run {run_id}'s start: {error:?}")))?;
    if let Some(earlier) = earlier {
        let found = crate::chat_parts::ask_parts!(earlier, rows => {
            let start = rows.run_start(run_id).await;
            start.map(|start| start.zip(earlier.setup(&rows)))
        })?;
        if let Some((start, parts)) = found {
            return frozen(&start, parts);
        }
    }
    match &session.operations.owner.first_start {
        Some(first) => frozen(first, parts),
        None => Ok(None),
    }
}

fn failed(error: String) -> ServeError {
    crate::store_reads::output_refs_failed(error)
}

type RulesKey = (broca_session_store::codec::Id128, String);

/// At most `N` values, the oldest forgotten first.
struct Kept<K, V, const N: usize>(std::sync::Mutex<KeptInner<K, V>>);

struct KeptInner<K, V> {
    values: std::collections::HashMap<K, V>,
    order: std::collections::VecDeque<K>,
}

impl<K, V, const N: usize> Default for Kept<K, V, N> {
    fn default() -> Self {
        Self(std::sync::Mutex::new(KeptInner {
            values: Default::default(),
            order: Default::default(),
        }))
    }
}

impl<K: Eq + std::hash::Hash + Clone, V: Clone, const N: usize> Kept<K, V, N> {
    fn lock(&self) -> std::sync::MutexGuard<'_, KeptInner<K, V>> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn get(&self, key: &K) -> Option<V> {
        self.lock().values.get(key).cloned()
    }

    fn put(&self, key: K, value: V) {
        let mut kept = self.lock();
        if kept.values.insert(key.clone(), value).is_none() {
            kept.order.push_back(key);
        }
        while kept.order.len() > N {
            if let Some(oldest) = kept.order.pop_front() {
                kept.values.remove(&oldest);
            }
        }
    }
}

/// [`tag_location`] in the stored session `key`. One that the store doesn't hold, or whose creation
/// never committed, holds no part.
pub(crate) async fn locate(
    registry: &LineageRegistry,
    key: &LineageKey,
    tag: u64,
) -> Result<broca_core::TagLocation, ServeError> {
    if let Some(store) = registry.store_holding(key)? {
        let request = StoreReadRequest::TagLocation(tag);
        match store.read(registry, key, request).await? {
            Some(StoreReadReply::TagLocation(location)) => return location,
            Some(_) => return Err(mismatched()),
            None => {}
        }
    }
    Ok(broca_core::TagLocation {
        found: None,
        indexed_through: u64::MAX,
    })
}

/// [`request_showed`] in the stored session `key`.
pub(crate) async fn showed(
    registry: &LineageRegistry,
    key: &LineageKey,
    reply: u64,
    tag: u64,
) -> Result<bool, ServeError> {
    let Some(store) = registry.store_holding(key)? else {
        return Ok(false);
    };
    let request = StoreReadRequest::RequestShowed { reply, tag };
    match store.read(registry, key, request).await? {
        Some(StoreReadReply::RequestShowed(showed)) => showed,
        Some(_) => Err(mismatched()),
        None => Ok(false),
    }
}

/// Where part number `tag` sits as the run that numbered it showed it: the message whose
/// numbered parts take it (`Session::tagged_entry`), numbered under its run's rules from its
/// recorded base, and the part that takes `tag`, as `(zero-based ordinal, block index)`. `found`
/// is `None` when no part takes the number. The store answers for every message it holds, so the
/// location says it covers them all (`indexed_through`), and a caller never scans the transcript
/// for a number the store doesn't hold. A number that a message of an earlier part of the chat
/// took is found there, and one of a message that an import brought where the request showed it.
pub(crate) async fn tag_location<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    store: Option<&StoreRuntime>,
    tag: u64,
) -> Result<broca_core::TagLocation, ServeError> {
    let finding = |error| failed(format!("finding part number {tag}: {error:?}"));
    let own = crate::chat_border::entry_by_shown_number(session, tag);
    let own = own.await.map_err(finding)?;
    let mut location = shown_by_run(own, tag, |run| async move {
        run_rules(session, parts, &run).await
    })
    .await
    .map_err(failed)?;
    if location.found.is_some() {
        return Ok(location);
    }
    if tag > session.tag_before() {
        if crate::store_entries::on_contract(session) && session.operations.imported_ids.is_some() {
            let newest = crate::chat_border::Served::of(session).newest;
            let found = closed_rows::shown_at(session, newest, tag).await;
            location.found = match found.map_err(finding)? {
                Some((ordinal, block)) if imported(session, ordinal).await.map_err(finding)? => {
                    Some((ordinal - 1, block))
                }
                _ => None,
            };
        }
        return Ok(location);
    }
    let Some(earlier) = Earlier::of(session, store).map_err(finding)? else {
        return Ok(location);
    };
    let Some(named) = earlier.numbering(tag) else {
        return Ok(location);
    };
    let rows = earlier.open(named).await?;
    let found = shown_in_part(&rows, earlier.setup(&rows), tag).await;
    location.found = found.map_err(|_| rows.refused())?;
    Ok(location)
}

/// Where a message of an earlier part showed `tag`, as [`tag_location`] says it.
async fn shown_in_part(
    rows: &PartRows,
    setup: Option<&dyn Parts>,
    tag: u64,
) -> Result<Option<(u64, usize)>, String> {
    if let Some(setup) = setup {
        let entry = rows
            .by_shown_number(tag)
            .await
            .map_err(|error| format!("{error:?}"))?;
        let rules = |run: String| async move {
            run_rules_from(rows.session_id(), setup, &run, rows.run_start(&run)).await
        };
        if let Some(found) = shown_by_run(entry, tag, rules).await?.found {
            return Ok(Some(found));
        }
    }
    // Not numbered by a run of this module: a row another one wrote, here or in its own part.
    let found = closed_rows::shown_at(rows, rows.served().newest, tag).await;
    let found = found.map_err(|error| format!("{error:?}"))?;
    Ok(found.map(|(ordinal, block)| (ordinal - 1, block)))
}

/// Whether no run of the session wrote message `ordinal`.
async fn imported<B: SessionBackend>(
    session: &Session<B>,
    ordinal: u64,
) -> Result<bool, SessionError> {
    let entries = Rows::entries(session, ordinal, PageDirection::Forward, 1).await?;
    let facts = entries.first().and_then(|entry| entry.state.facts.as_ref());
    Ok(facts.is_some_and(|facts| facts.run_id.is_none()))
}

/// Whether the request that wrote message `reply` (counting from 0) showed part number `tag`,
/// which an import brought into the same session: not when the view that the request was sent
/// under cut the part's message off, left the part out or wrote its text anew, and not when the
/// request showed no such numbers. A number from before the first message of the reply's own
/// session isn't checked: `session.output_refs` finds it in the chat's earlier parts, whatever the
/// session's requests show of those.
pub(crate) async fn request_showed<B: SessionBackend>(
    session: &Session<B>,
    store: Option<&StoreRuntime>,
    reply: u64,
    tag: u64,
) -> Result<bool, ServeError> {
    let reply = reply + 1;
    let reading = |error| failed(format!("the request of message {reply}: {error:?}"));
    if reply >= session.first_ordinal() {
        let showed = showed_in(session, session.head().session_id, reply, tag).await;
        return showed.map_err(reading);
    }
    let earlier = Earlier::of(session, store).map_err(reading)?;
    let Some((earlier, named)) =
        earlier.and_then(|earlier| Some((earlier, earlier.holding(reply)?)))
    else {
        return Ok(true);
    };
    let rows = earlier.open(named).await?;
    let showed = showed_in(&rows, rows.session_id(), reply, tag).await;
    showed.map_err(|_| rows.refused())
}

/// [`request_showed`] over the rows that hold the reply, message number `reply`.
pub(crate) async fn showed_in(
    rows: &impl Rows,
    session_id: Id128,
    reply: u64,
    tag: u64,
) -> Result<bool, SessionError> {
    let Some((at, _)) = rows.by_number(tag).await? else {
        return Ok(true);
    };
    let written = rows.entries(reply, PageDirection::Forward, 1).await?;
    let facts = written.first().and_then(|entry| entry.state.facts.as_ref());
    // The mark is on no row from before the current compaction contract, whose requests numbered
    // their parts in another way.
    let Some(facts) = facts.filter(|facts| facts.render_tags) else {
        return Ok(false);
    };
    let Some(run) = facts.run_id.as_deref() else {
        return Ok(false);
    };
    let run = rows.records_by_id(IdKind::RunId, run).await?;
    let start = run.iter().find_map(|(seq, record)| {
        let started = matches!(record, Record::RunStart(_));
        started.then_some(*seq)
    });
    let Some(start) = start else {
        return Ok(false);
    };
    let Some(under) = facts.generated_under.as_deref() else {
        return Ok(true);
    };
    let end = run.iter().find_map(|(seq, record)| {
        let ended = matches!(record, Record::RunEnd(_));
        ended.then_some(*seq)
    });
    let key = (session_id, under.checksum.clone());
    let view = match VIEWS.get(&key) {
        Some(view) => view,
        None => {
            let view = view_named(rows, start, end.unwrap_or(u64::MAX), under).await?;
            VIEWS.put(key, view.clone());
            view
        }
    };
    // What a view that can't be found showed can't be told, so the number names nothing.
    let Some(view) = view else {
        return Ok(false);
    };
    if let Some(through) = broca_core::compaction_v2::views::cut_through(&view) {
        // A cut through a message of an earlier part leaves out nothing of these rows.
        if let Some(last) = rows.by_mid(through).await? {
            if at <= last.ordinal {
                return Ok(false);
            }
        }
    }
    let stored = rows
        .compaction_entries(at, PageDirection::Forward, 1)
        .await?;
    let Some(stored) = stored.first() else {
        return Ok(false);
    };
    let entry = broca_session_loop::entries::project(stored).map_err(SessionError::Fold)?;
    Ok(broca_core::compaction_v2::shown::shows(&view, &entry, tag))
}

/// How many seqs before a run's start are read first for the view that one of its requests was
/// sent under. A view is accepted shortly before the run that uses it, or lies further back.
const VIEW_SEQS: u64 = 256;
/// The most seqs that are read at once on the way back.
const MOST_VIEW_SEQS: u64 = 8_192;

/// The view `named`, under which a request was sent whose run has the seqs `start` to `end`. The
/// store keeps a view as its difference to the one before it, and each seal writes the views in
/// force again in full. So the records are read back from the run until the view can be put
/// together, and only the views among them are held. `None` when the rows don't hold it.
async fn view_named(
    rows: &impl Rows,
    start: u64,
    end: u64,
    named: &ViewRef,
) -> Result<Option<Arc<View>>, SessionError> {
    let mut views: Vec<StoredView> = Vec::new();
    let mut span = VIEW_SEQS;
    let mut first = start.saturating_sub(span).max(1);
    let mut last = end;
    loop {
        let records = rows.records_between(first, last).await?;
        let found = records.into_iter().filter_map(|(_, record)| match record {
            Record::View(view) => Some(view),
            _ => None,
        });
        let older: Vec<StoredView> = found.collect();
        if !older.is_empty() {
            views.splice(..0, older);
            if let Some(view) = put_together(&views, named) {
                return Ok(Some(Arc::new(view)));
            }
        }
        if first == 1 {
            return Ok(None);
        }
        last = first - 1;
        span = span.saturating_mul(8).min(MOST_VIEW_SEQS);
        first = first.saturating_sub(span).max(1);
    }
}

/// The view `named` from `views`, which were accepted in this order, when they hold all that it
/// was made of.
fn put_together(views: &[StoredView], named: &ViewRef) -> Option<View> {
    use broca_core::compaction_v2::{fold::restore_view, state::State};
    let mut state = State::default();
    for view in views {
        let edits = serde_json::from_value::<Vec<StoredViewEdit>>(view.edits.parse()).ok()?;
        let restore = |state: &mut State| {
            restore_view(
                state,
                view.version,
                view.checksum.clone(),
                &edits,
                view.built_through.clone(),
                view.new_signed.clone(),
                None,
            )
        };
        // Refused when a seal wrote the view again, or when the one before it isn't among these.
        if restore(&mut state).is_err() {
            state = State::default();
            if restore(&mut state).is_err() {
                continue;
            }
        }
        if view.version == named.version && view.checksum == named.checksum {
            return state.latest().cloned();
        }
    }
    None
}

/// The views that [`view_named`] looked for last, by session and checksum. A page asks for the
/// view of each reply on it that names an imported output, and most were written under the same.
static VIEWS: std::sync::LazyLock<KeptViews> = std::sync::LazyLock::new(Default::default);

type KeptViews = Kept<(Id128, String), Option<Arc<View>>, 32>;

/// Where `entry`, which `tag` falls into, shows it, numbered under the rules that `rules` gives
/// for the run that wrote it.
async fn shown_by_run<F>(
    entry: Option<StoredEntry>,
    tag: u64,
    rules: impl FnOnce(String) -> F,
) -> Result<broca_core::TagLocation, String>
where
    F: std::future::Future<Output = Result<Option<broca_protocol::tags::ComputedRules>, String>>,
{
    let mut location = broca_core::TagLocation {
        found: None,
        indexed_through: u64::MAX,
    };
    let Some(entry) = entry else {
        return Ok(location);
    };
    let Some(facts) = entry.state.facts.as_ref() else {
        return Ok(location);
    };
    let (Some(run_id), Some(base)) = (facts.run_id.as_deref(), facts.runner_tag_base) else {
        return Ok(location);
    };
    let Some(rules) = rules(run_id.to_owned()).await? else {
        return Ok(location);
    };
    let mut message = broca_protocol::Message::clone(&entry.message);
    let mut high = base;
    broca_protocol::tags::number_message(&mut message, rules, &mut high)
        .map_err(|_| format!("message {}'s part numbers overflow", entry.ordinal))?;
    location.found = message.part_tags().and_then(|tags| {
        let index = tags.parts.iter().position(|number| *number == Some(tag))?;
        Some((entry.ordinal - 1, index))
    });
    Ok(location)
}

/// The first-protocol compaction view in force when the model step that wrote message
/// `ordinal` (counting from 0) sent its request: the view event the message's entry facts name
/// (`EntryFacts::legacy_view_seq`), read by its seq (`Session::ledger_record`). `None` when they
/// name none: no such view had applied, as on every session the run loop writes, which never
/// applies a first-protocol view.
pub(crate) async fn writing_view<B: SessionBackend>(
    session: &Session<B>,
    store: Option<&StoreRuntime>,
    ordinal: u64,
) -> Result<Option<CompactionView>, ServeError> {
    if ordinal + 1 < session.first_ordinal() {
        let earlier = Earlier::of(session, store)
            .map_err(|error| failed(format!("message {}: {error:?}", ordinal + 1)))?;
        if let Some((earlier, named)) =
            earlier.and_then(|earlier| Some((earlier, earlier.holding(ordinal + 1)?)))
        {
            let rows = earlier.open(named).await?;
            let view = view_written_under(&rows, ordinal).await;
            return view.map_err(|error| rows.refusal().unwrap_or_else(|| failed(error)));
        }
    }
    view_written_under(session, ordinal).await.map_err(failed)
}

/// [`writing_view`] over the rows that hold the message.
async fn view_written_under(
    rows: &impl Rows,
    ordinal: u64,
) -> Result<Option<CompactionView>, String> {
    let entries = rows
        .entries(ordinal + 1, PageDirection::Forward, 1)
        .await
        .map_err(|error| format!("message {}: {error:?}", ordinal + 1))?;
    let Some(seq) = entries
        .first()
        .filter(|entry| entry.ordinal == ordinal + 1)
        .and_then(|entry| entry.state.facts.as_ref())
        .and_then(|facts| facts.legacy_view_seq)
    else {
        return Ok(None);
    };
    let damaged = |what: &str| format!("the view event at seq {seq} {what}");
    let record = rows
        .record(seq)
        .await
        .map_err(|error| damaged(&format!("can't be read: {error:?}")))?
        .ok_or_else(|| damaged("is missing"))?;
    let Record::Event(event) = record else {
        return Err(damaged("is not an event"));
    };
    if event.name != LEGACY_VIEW_EVENT {
        return Err(damaged(&format!("is a {} event", event.name)));
    }
    // A record converted from the old log format holds the view as the JSON text the provider
    // returned.
    let view = match event.body.as_ref().and_then(|body| body.get("view")) {
        Some(serde_json::Value::String(text)) => serde_json::from_str(text),
        Some(value) => serde_json::from_value(value.clone()),
        None => return Err(damaged("holds no view")),
    };
    // A view that doesn't parse is read as none applied.
    Ok(view.ok())
}

#[cfg(test)]
mod view_tests;

#[cfg(test)]
pub(crate) mod block_order_tests {
    use super::*;

    pub(crate) fn start(run: &str) -> broca_session_store::record::RunStart {
        broca_session_store::record::RunStart {
            imported_ids: None,
            render_identity: None,
            message_marks: None,
            named_speaker: None,
            kept_notice: None,
            run_id: run.into(),
            model: serde_json::from_value(
                serde_json::json!({"provider_module_id": "p", "model_id": "m"}),
            )
            .unwrap(),
            // A render config part no store holds: the config can't be read.
            setup: vec![broca_session_store::record::PartRef {
                kind: broca_session_store::record::PartKind::RenderConfig,
                digest: broca_session_store::codec::Digest([7; 32]),
            }],
            renderer_version: 1,
            submission_id: None,
            send_id: None,
            request_identity_digest: None,
            ts_ms: Some(1),
            written_at_ms: Some(1),
            session_class: None,
            retention_secs: None,
            title: None,
            context_limit: None,
            service_tier: None,
            route_decision_id: None,
            compaction_plan_version: None,
            auth_selection: None,
            run_choices: None,
            origin: None,
            principal: None,
            scope: None,
            hooks: None,
            keep_warm: None,
            on_restart: None,
            seeded: None,
            refusal_schedule: None,
        }
    }

    fn session() -> broca_session_store::codec::Id128 {
        broca_session_store::codec::Id128(rand_id())
    }

    fn rand_id() -> [u8; 16] {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        nanos.to_le_bytes()
    }

    /// A run whose start the history doesn't hold (an import's seeded messages), or whose start
    /// can't be read, reads as unordered: its messages get no `part_orders`, and the read goes on.
    #[tokio::test]
    async fn a_run_without_a_readable_start_reads_as_unordered() {
        let parts = broca_session_loop::parts::MemoryParts::default();
        assert!(!run_block_order_from(session(), &parts, "seeded", async { Ok(None) }).await);
        assert!(
            !run_block_order_from(session(), &parts, "unread", async {
                Err(broca_session_store::session::SessionError::Fold(
                    "run start needs the open log".into(),
                ))
            })
            .await
        );
    }

    /// A run whose frozen config can't be decoded reads as unordered, and is kept so: the config
    /// is decoded once, and a read of its rules still fails.
    #[tokio::test]
    async fn an_unreadable_config_is_kept_as_unordered() {
        let parts = broca_session_loop::parts::MemoryParts::default();
        let id = session();
        let decodes = std::sync::atomic::AtomicUsize::new(0);
        for _ in 0..2 {
            let ordered = run_block_order_from(id, &parts, "broken", async {
                decodes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Ok(Some(start("broken")))
            })
            .await;
            assert!(!ordered);
        }
        assert_eq!(decodes.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert!(run_rules_from(id, &parts, "broken", async { Ok(None) })
            .await
            .is_err());
        assert!(!run_block_order_of_start(id, &parts, &start("broken")));
    }
}
