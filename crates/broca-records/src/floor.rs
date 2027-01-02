//! The feature floor: the storage formats in use under this machine's state root.
//!
//! A build that does not know one of those names cannot read data in that format, so placing it
//! would roll the machine back onto data it cannot read. `scripts/place-release.sh`
//! reads this file and refuses a staged build whose known-name table
//! (`ck-broca --known-features`) does not cover it; `scripts/feature-floor.sh` describes the
//! same format from the reading side.
//!
//! The session store raises the floor BEFORE it writes its first session in a state root: a
//! crash between the two then leaves a floor that names a format nothing uses yet, which only
//! makes placement stricter than it has to be. The other order could leave sessions on disk
//! that placement does not know about, and a rollback onto a build that cannot read them.
//!
//! Format: one feature name per line, sorted, ending with a newline. Blank lines and
//! surrounding whitespace are ignored when reading. The file only ever grows, and is replaced
//! by writing a temporary file in the same directory and renaming it over the old one, so a
//! reader never sees a half-written floor.
//!
//! `ck upgrade --undo` compares numbers, not names, so every raise also keeps `format-floor.json`
//! beside this file (see [`FORMAT_FLOOR_FILENAME`]).

use crate::fs_ops;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, RwLock};

/// The floor's file name, in broca's state root.
pub const FEATURE_FLOOR_FILENAME: &str = "feature-floor";

/// The session store's format (`broca-session-store`), whose sessions live under the state
/// root's [`crate::SESSION_STORAGE_DIR`] and its sibling class folders. The store raises the
/// floor with this name before it writes its first session in a state root, so placement then
/// refuses every build that predates the session store.
pub const SESSION_STORAGE_FEATURE: &str = "session-storage/v1";

/// Sessions with a frozen tool-routing plan, whose setup part is must-understand.
pub const TOOL_ROUTES_FEATURE: &str = "tool-routes/v1";

/// State roots that may contain any of the must-understand fields and record kinds covered by
/// the first session-store codec floor. The store raises it before it opens existing sessions,
/// creates a session, or installs a received session.
pub const RECORD_FIELDS_FEATURE_V1: &str = "record-fields/v1";

/// State roots that may hold a run whose frozen render config states `preserved_reasoning`.
/// The member changes the bytes that run renders, so a build that doesn't know it would
/// resume the run differently. The store raises it before it opens existing sessions,
/// creates a session, or installs a received session.
pub const RECORD_FIELDS_FEATURE_V2: &str = "record-fields/v2";

/// State roots that may hold the Claude refusal-fallback facts that change what a resumed run
/// sends: which thinking blocks a fallback model wrote, a refusal whose credited retry was still
/// pending, the refusal round's category and idle clock, and the frozen fallback mode and target
/// plan. A build that doesn't know them would route or render a resumed run differently. The
/// store adds this name to the state root's feature floor before it writes any of these facts,
/// as it does for the earlier names.
pub const RECORD_FIELDS_FEATURE_V3: &str = "record-fields/v3";

/// State roots that may hold `tool_waits` in a run's recorded `keep_warm` or in its plan.
/// An older build cannot inherit the recorded warming or read the plan for the next run.
pub const RECORD_FIELDS_FEATURE_V4: &str = "record-fields/v4";

/// State roots that may hold a mid-run plan application. A reader that missed the step of
/// the application would resume the run with the wrong tools or system text.
pub const RECORD_FIELDS_FEATURE_V5: &str = "record-fields/v5";

/// State roots that may hold a run paused at a spend limit. Older builds cannot read the
/// pause reason or the evidence needed to ask for permission to continue.
pub const RECORD_FIELDS_FEATURE_V6: &str = "record-fields/v6";

/// State roots that may hold runs frozen at `repetition_rules = 3`. Older builds cannot
/// reproduce the cycle guidance in those runs' model-facing prompts.
pub const RECORD_FIELDS_FEATURE_V7: &str = "record-fields/v7";

/// State roots that may hold a persistent-reasoning run: the frozen `persistent_reasoning`
/// member of its render config, the provider timing items its replies carry (a
/// `ProviderItem` content block), the deadline renewals and time reminders recorded before the
/// requests that carry them (`PersistentNote`), and a runner-owned sleep's wake time
/// (`ToolIntent.wake_at_ms`). A build that doesn't know them would resume such a run with
/// different requests, or wake a sleeping run as an unknown outcome.
pub const PERSISTENT_REASONING_FEATURE: &str = "record-fields/v8";

/// Stopped-step usage distinguishes estimated counters from provider reports. An older reader
/// cannot price those counters as if they were measured.
pub const STOPPED_STEP_USAGE_FEATURE: &str = "record-fields/v9";

/// A Chat run froze `arrival_order`. A build that drops the member on decode cannot reliably
/// resume the run with the same stored message order.
pub const CHAT_ARRIVAL_ORDER_FEATURE: &str = "record-fields/v10";

/// A run lowered its context window on an account move. A reader that drops the
/// refrozen window can prepare requests that no longer fit the account's window.
pub const ROUTED_CONTEXT_WINDOW_FEATURE: &str = "record-fields/v11";

/// A pending plan note or a run's applied plan records tool removals. A reader
/// that drops these facts can give the wrong refusal on resume.
pub const TOOL_REMOVALS_FEATURE: &str = "record-fields/v12";

/// A spend-limit pause records the routing admission request. Older readers cannot
/// recheck the pause with the saved request.
pub const ROUTING_ADMISSION_FEATURE: &str = "record-fields/v13";

/// A session can have a frozen owner and plan before its first run. Older readers cannot
/// tell who is allowed to send or which plan a send must use without a run start.
pub const SESSION_ADOPTED_FEATURE: &str = "record-fields/v14";

/// A session can freeze a queue or plan selection, record a render's logical service levels,
/// or record per-attempt tier evidence. An older reader can infer the wrong level from the
/// provider's wire bytes, or lose the selection before admission.
pub const LOGICAL_SERVICE_TIER_FEATURE: &str = "record-fields/v15";

/// Folders of stored sessions that may hold a run frozen with the trust id of the model list it
/// used (`RunConfig.trust_id`), or a queued send that ended undelivered in the same record as its
/// run's error (`Retraction.ended`). A reader that drops the id can continue a run whose list is no
/// longer trusted, and one that skips the end reports the send as retracted.
///
/// Three more files raise the name, in the state root's floor, before they first hold a trust id:
/// the saved model list, `system-one.db` (the prices a batch froze) and `grants.db` (those of a
/// call held for the person's consent). A reader that drops the id can use a list, or prices from
/// a list, that is no longer trusted.
pub const CATALOG_TRUST_FEATURE: &str = "record-fields/v16";

/// A session may be frozen for a move to another harness. Older readers cannot honor the
/// freeze, whether it is in the ledger or carried by a checkpoint.
pub const HARNESS_FREEZE_FEATURE: &str = "record-fields/v17";

/// A session frozen for a move to another harness may name the packages its messages were
/// exported in. An older reader can't decode the record, nor the freeze of a checkpoint that
/// carries them.
pub const HARNESS_EXPORT_FEATURE: &str = "record-fields/v18";

/// A session frozen for a move to another harness may hold a late result that its post-tool hooks
/// have already seen (`HarnessHeldResult.hooked`). A reader that drops the member would ask the
/// hooks a second time once the freeze is lifted.
pub const HOOKED_HELD_RESULT_FEATURE: &str = "record-fields/v19";

/// A session may have been asked to move a queued send into the running turn. An older reader
/// can't decode the record of the answer, nor the mark on a promoted send that a checkpoint
/// carries: it would hold the send back, and decide a repeated request a second time.
pub const SEND_PROMOTED_FEATURE: &str = "record-fields/v20";

/// A queued send may have waited for the credential vault to come back from a restart. An older
/// reader can't decode the record of that wait, nor the first refusal that a checkpoint keeps with
/// the send: it would let the send wait another five minutes, and could start it after its sender
/// was told that it no longer would.
pub const SEND_WAITING_FEATURE: &str = "record-fields/v21";

/// A session may hold a restore boundary (`RestoreBoundary`, ledger kind 117), which retires
/// pre-restore billing obligations and cache-send evidence without asserting payment. An older
/// build can't decode the record. The store raises the name in the state root and the session
/// head before a boundary is appended; no product writer emits one yet.
pub const RESTORE_BOUNDARY_FEATURE: &str = "record-fields/v22";

/// A session may have opened its first plan over imported messages. Older builds refuse an
/// opening after any run, including the seed that holds those messages.
pub const ADOPT_IMPORT_FEATURE: &str = "record-fields/v23";

/// A reply may freeze a different cleaning rule from the original one. An older reader would
/// show and resend different text, so the stored rule cannot be skipped.
pub const REPLY_CLEANING_FEATURE: &str = "record-fields/v38";

/// A session may contain a hold record (kind 118) or a checkpoint with hold state
/// (Operations field 40). An older reader cannot decode either.
pub const SESSION_HOLD_FEATURE: &str = "record-fields/v24";

/// Queued sends can opt in to an account wait and keep the latest wait in their checkpoint.
pub const ACCOUNT_WAIT_FEATURE: &str = "record-fields/v25";

/// A session may keep a queued send's admission question in the ledger and checkpoint.
pub const QUEUED_ADMISSION_FEATURE: &str = "record-fields/v26";

/// A queued send's spending-check wait, in `SendWaiting` and in the checkpoint's `Pending`.
pub const SPEND_CHECK_WAIT_FEATURE: &str = "record-fields/v27";

/// A pending message's saved routing choice and deadline while earlier charges are counted.
pub const SPEND_RETRY_FEATURE: &str = "record-fields/v28";

/// A run's inherited model choice and the timing of an accepted session model refresh.
pub const MODEL_CHOICE_FEATURE: &str = "record-fields/v29";

/// A session may record a send's refuse-spend-limit mode or a run's evidence of a prepaid refusal.
pub const PREPAID_REFUSAL_FEATURE: &str = "record-fields/v30";

/// A queued send that must start its own turn with a stored model and service-tier choice.
pub const SELECTED_TURN_FEATURE: &str = "record-fields/v32";

/// A session may keep a private spending question for a provider step.
pub const STEP_SPEND_QUESTION_FEATURE: &str = "record-fields/v36";
/// A session head can give reads and cursors a new incarnation after a history replacement
/// while keeping the stored incarnation that identifies sealed parts and past work.
/// A reader that drops the field can accept a cursor from the displaced history.
pub const REPLACED_HISTORY_FEATURE: &str = "record-fields/v33";
/// A session's opening record or a checkpoint can carry its verified opening agent ID.
/// An older reader cannot distinguish that history from an unnamed session.
pub const OPENING_AGENT_ID_FEATURE: &str = "record-fields/v34";

/// State roots that may hold an archive: a session made from another runner's messages. It can
/// start at a later message than the first, answer a call on the row that made it, and carry
/// display facts and part numbers of its own. An older reader would count its messages from 1
/// and misread the rest. The store adds this name to the state root's floor before it writes an
/// archive's first byte.
pub const SEALED_IMPORT_FEATURE: &str = "sealed-import/v1";

/// State roots that may hold an import with one of three marks that a build which knows only the
/// first version doesn't read:
/// - blocks of a reply that were never part of it, but thinking that its runner showed beside it.
///   Such a build would take them for the message's own.
/// - the list of the sends that a host wrote into one message. Such a build would show all of them
///   as the first sender's.
/// - the id under which a message was streamed before its host named it. Such a build refuses a mark
///   that it doesn't know.
///
/// The store adds this name, always together with [`SEALED_IMPORT_FEATURE`], before the first byte
/// of an import with such a message, so an archive without one stays readable for older builds.
pub const SEALED_IMPORT_FEATURE_V2: &str = "sealed-import/v2";

/// Marks logs and checkpoints that may contain a billing binding. It is not part of the floor
/// raised for every new session.
pub const BILLING_BINDING_FEATURE: &str = "record-fields/v31";

/// A session may record whether a spending-pause resume and its end were one append.
pub const SPEND_RESUME_FEATURE: &str = "record-fields/v37";

/// A session may hold a runner's answer-check reminder. An older reader cannot decode its
/// placement or distinguish it from a person's message.
pub const ANSWER_CHECK_FEATURE: &str = "record-fields/v35";

/// A turn may change models after its first request. Older readers cannot resume it
/// with the right settings or render the messages on either side of the change.
pub const MODEL_CHANGE_FEATURE: &str = "record-fields/v39";
/// A ledger or checkpoint can retain an in-run search for a different key.
pub const KEY_SEARCH_FEATURE: &str = "record-fields/v40";
/// A turn may be paused while the spending owner adds up earlier spending.
pub const SPENDING_UNSETTLED_FEATURE: &str = "record-fields/v41";

/// Feature names this build accepts from session logs, store cuts and session moves. A name
/// added here also goes to the end of [`FORMAT_FEATURES`].
pub const KNOWN_FEATURES: &[&str] = &[
    RECORD_FIELDS_FEATURE_V1,
    RECORD_FIELDS_FEATURE_V2,
    RECORD_FIELDS_FEATURE_V3,
    RECORD_FIELDS_FEATURE_V4,
    RECORD_FIELDS_FEATURE_V5,
    RECORD_FIELDS_FEATURE_V6,
    RECORD_FIELDS_FEATURE_V7,
    PERSISTENT_REASONING_FEATURE,
    STOPPED_STEP_USAGE_FEATURE,
    CHAT_ARRIVAL_ORDER_FEATURE,
    ROUTED_CONTEXT_WINDOW_FEATURE,
    TOOL_REMOVALS_FEATURE,
    ROUTING_ADMISSION_FEATURE,
    SESSION_ADOPTED_FEATURE,
    LOGICAL_SERVICE_TIER_FEATURE,
    CATALOG_TRUST_FEATURE,
    HARNESS_FREEZE_FEATURE,
    HARNESS_EXPORT_FEATURE,
    HOOKED_HELD_RESULT_FEATURE,
    SEND_PROMOTED_FEATURE,
    SEND_WAITING_FEATURE,
    REPLY_CLEANING_FEATURE,
    SEALED_IMPORT_FEATURE,
    SEALED_IMPORT_FEATURE_V2,
    SESSION_STORAGE_FEATURE,
    TOOL_ROUTES_FEATURE,
    RESTORE_BOUNDARY_FEATURE,
    ADOPT_IMPORT_FEATURE,
    SESSION_HOLD_FEATURE,
    ACCOUNT_WAIT_FEATURE,
    QUEUED_ADMISSION_FEATURE,
    SPEND_CHECK_WAIT_FEATURE,
    SPEND_RETRY_FEATURE,
    MODEL_CHOICE_FEATURE,
    PREPAID_REFUSAL_FEATURE,
    SELECTED_TURN_FEATURE,
    BILLING_BINDING_FEATURE,
    SPEND_RESUME_FEATURE,
    ANSWER_CHECK_FEATURE,
    STEP_SPEND_QUESTION_FEATURE,
    REPLACED_HISTORY_FEATURE,
    OPENING_AGENT_ID_FEATURE,
    MODEL_CHANGE_FEATURE,
    KEY_SEARCH_FEATURE,
    SPENDING_UNSETTLED_FEATURE,
];

/// State-root-only floor for usage facts that omit the charge basis group.
pub const USAGE_FACTS_FEATURE: &str = "usage-facts/v1";

/// A state root may have a send checkpoint that startup must load after a store replacement.
/// An older build could accept a repeated send as new, even when the exchange left no chats.
pub const RESTORE_SENDS_FEATURE: &str = "restore-sends/v1";

/// Everything `ck-broca --known-features` advertises for release placement, including
/// state-root-only formats that are not valid in a session. The first generation reads both
/// stamped and unstamped usage facts but still writes stamped ones. The next generation must
/// raise the state-root floor before writing unstamped facts, so rollback can reach the first
/// generation but cannot place a build that only reads stamped facts.
pub fn placement_features() -> impl Iterator<Item = &'static str> {
    KNOWN_FEATURES
        .iter()
        .copied()
        .chain([USAGE_FACTS_FEATURE, RESTORE_SENDS_FEATURE])
}

/// The file beside the feature floor that tells `ck` the same thing as one number:
/// `{"floors":{"sessions":N}}`. `ck upgrade --undo` refuses a release whose
/// `release-manifest.json` declares a lower `sessions` format than N.
pub const FORMAT_FLOOR_FILENAME: &str = "format-floor.json";

/// The name `release-manifest.json` and `format-floor.json` give the storage formats in
/// [`FORMAT_FEATURES`].
pub const SESSIONS_FORMAT_NAME: &str = "sessions";

/// Every name of [`placement_features`], in the order that gives each its number, starting at
/// one. Released programs and the floors on people's computers hold these numbers, so a new
/// name goes at the end and no name ever moves or leaves.
pub const FORMAT_FEATURES: &[&str] = &[
    RECORD_FIELDS_FEATURE_V1,
    RECORD_FIELDS_FEATURE_V2,
    RECORD_FIELDS_FEATURE_V3,
    RECORD_FIELDS_FEATURE_V4,
    RECORD_FIELDS_FEATURE_V5,
    RECORD_FIELDS_FEATURE_V6,
    RECORD_FIELDS_FEATURE_V7,
    PERSISTENT_REASONING_FEATURE,
    STOPPED_STEP_USAGE_FEATURE,
    CHAT_ARRIVAL_ORDER_FEATURE,
    ROUTED_CONTEXT_WINDOW_FEATURE,
    TOOL_REMOVALS_FEATURE,
    ROUTING_ADMISSION_FEATURE,
    SESSION_ADOPTED_FEATURE,
    LOGICAL_SERVICE_TIER_FEATURE,
    SESSION_STORAGE_FEATURE,
    TOOL_ROUTES_FEATURE,
    USAGE_FACTS_FEATURE,
    CATALOG_TRUST_FEATURE,
    SEALED_IMPORT_FEATURE,
    HARNESS_FREEZE_FEATURE,
    HARNESS_EXPORT_FEATURE,
    SEALED_IMPORT_FEATURE_V2,
    HOOKED_HELD_RESULT_FEATURE,
    SEND_PROMOTED_FEATURE,
    SEND_WAITING_FEATURE,
    RESTORE_BOUNDARY_FEATURE,
    ADOPT_IMPORT_FEATURE,
    REPLY_CLEANING_FEATURE,
    SESSION_HOLD_FEATURE,
    ACCOUNT_WAIT_FEATURE,
    QUEUED_ADMISSION_FEATURE,
    SPEND_CHECK_WAIT_FEATURE,
    SPEND_RETRY_FEATURE,
    MODEL_CHOICE_FEATURE,
    PREPAID_REFUSAL_FEATURE,
    SELECTED_TURN_FEATURE,
    BILLING_BINDING_FEATURE,
    SPEND_RESUME_FEATURE,
    ANSWER_CHECK_FEATURE,
    STEP_SPEND_QUESTION_FEATURE,
    REPLACED_HISTORY_FEATURE,
    OPENING_AGENT_ID_FEATURE,
    RESTORE_SENDS_FEATURE,
    MODEL_CHANGE_FEATURE,
    KEY_SEARCH_FEATURE,
    SPENDING_UNSETTLED_FEATURE,
];

/// The `sessions` format number this build reads, which `release-manifest.json` declares.
pub const SESSIONS_FORMAT: u64 = FORMAT_FEATURES.len() as u64;

/// The lowest `sessions` format number a program must read when the feature floor holds `names`:
/// the highest number among them. A name this build doesn't know adds nothing: the newer build
/// that raised it wrote its own number to `format-floor.json` first, and that is never lowered.
fn sessions_floor(names: &BTreeSet<String>) -> Option<u64> {
    let last = FORMAT_FEATURES
        .iter()
        .rposition(|name| names.contains(*name))?;
    Some(last as u64 + 1)
}

/// The prefix every record-fields floor name starts with, followed by `v` and its number.
const RECORD_FIELDS_PREFIX: &str = "record-fields/v";

/// Every record-fields floor name in [`KNOWN_FEATURES`], oldest first. This build reads sessions
/// written under each of them.
pub fn record_fields_features() -> Vec<&'static str> {
    let mut names: Vec<(u32, &'static str)> = KNOWN_FEATURES
        .iter()
        .filter_map(|name| {
            let number = name.strip_prefix(RECORD_FIELDS_PREFIX)?.parse().ok()?;
            Some((number, *name))
        })
        .collect();
    names.sort_unstable();
    names.into_iter().map(|(_, name)| name).collect()
}

/// The names that this build declares to other computers as readable in a session: every
/// record-fields floor, and both versions of an import of another runner's messages. A head can
/// also name [`TOOL_ROUTES_FEATURE`], which isn't declared.
pub fn session_formats_read() -> Vec<&'static str> {
    let mut names = record_fields_features();
    names.extend([SEALED_IMPORT_FEATURE, SEALED_IMPORT_FEATURE_V2]);
    names
}

/// The record-fields floor names this build raises before it opens existing sessions, creates a
/// session, or installs a received one, oldest first. A name joins [`KNOWN_FEATURES`] one
/// release before it joins this list: the build that first reads a format doesn't write it yet,
/// so a rollback onto that reader stays possible until a later build writes it.
pub const WRITTEN_RECORD_FIELDS_FEATURES: &[&str] = &[
    RECORD_FIELDS_FEATURE_V1,
    RECORD_FIELDS_FEATURE_V2,
    RECORD_FIELDS_FEATURE_V3,
    RECORD_FIELDS_FEATURE_V4,
    RECORD_FIELDS_FEATURE_V7,
    PERSISTENT_REASONING_FEATURE,
];

/// The newest record-fields floor name that this build raises whatever a session holds: the last
/// of [`WRITTEN_RECORD_FIELDS_FEATURES`]. It doesn't say what a session needs from its reader. A
/// session names newer formats in its head, one by one, as soon as it holds a record that needs
/// one, so another build can read this name and still not that session.
pub fn newest_record_fields_feature() -> &'static str {
    WRITTEN_RECORD_FIELDS_FEATURES
        .last()
        .copied()
        .expect("this build writes a record-fields format")
}

/// Serializes raises within this process, so two raises at once cannot each read the old floor
/// and have one rename drop the other's name.
static RAISE_LOCK: Mutex<()> = Mutex::new(());

// A floor only grows: deleting it or removing names while writers are alive is unsupported.
// Placement/rollback only reads it, so a successful durability proof remains valid for this
// process. Key by absolute path to keep distinct state roots (and relative working directories)
// separate without opening or canonicalizing a file on the session-open path.
static DURABLE_FLOORS: RwLock<BTreeMap<PathBuf, BTreeSet<String>>> = RwLock::new(BTreeMap::new());

fn memo_covers(path: &Path, names: &[&str]) -> bool {
    DURABLE_FLOORS
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(path)
        .is_some_and(|floor| names.iter().all(|name| floor.contains(*name)))
}

fn remember_durable_floor(path: PathBuf, floor: BTreeSet<String>) {
    DURABLE_FLOORS
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(path, floor);
}

/// The names in the floor at `path`. A missing file is an empty floor: no session has been
/// written here yet. A file that exists but cannot be read is an error, never an empty floor.
pub fn read_floor(path: &Path) -> std::io::Result<BTreeSet<String>> {
    match fs_ops::read_to_string(path) {
        Ok(text) => Ok(text
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(str::to_owned)
            .collect()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(BTreeSet::new()),
        Err(error) => Err(error),
    }
}

/// The contents of [`FORMAT_FLOOR_FILENAME`].
#[derive(Default, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct FormatFloor {
    /// Broca writes only `sessions`; a floor a newer build added is kept.
    floors: BTreeMap<String, NonZeroU64>,
}

/// The format floor at `path`. A missing file holds no floors. As with the feature floor, a file
/// that exists but can't be read is an error: replacing it could lower a floor.
fn read_format_floor(path: &Path) -> std::io::Result<FormatFloor> {
    match fs_ops::read_to_string(path) {
        Ok(text) => serde_json::from_str(&text).map_err(|error| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("{}: {error}", path.display()),
            )
        }),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(FormatFloor::default()),
        Err(error) => Err(error),
    }
}

/// A backup must list the required features and record a format number covering
/// every known name. `ck upgrade --undo` checks the number, not the names.
/// A restored directory may differ from the one this process remembers, so read both files.
pub fn covers_on_disk(path: &Path, features: &[&str]) -> std::io::Result<bool> {
    if features.is_empty() {
        return Ok(true);
    }
    let names = read_floor(path)?;
    let format = read_format_floor(&path.with_file_name(FORMAT_FLOOR_FILENAME))?;
    Ok(features
        .iter()
        .all(|name| FORMAT_FEATURES.contains(name) && names.contains(*name))
        && sessions_floor(&names).is_some_and(|required| {
            format
                .floors
                .get(SESSIONS_FORMAT_NAME)
                .is_some_and(|actual| actual.get() >= required)
        }))
}

/// Make sure the format floor at `path` is at least `number` for `sessions`. The caller holds
/// the feature floor's lock and syncs the directory afterwards.
fn raise_format_floor(path: &Path, number: NonZeroU64) -> std::io::Result<()> {
    #[cfg(any(test, feature = "test-io-trace"))]
    io_trace::observe(io_trace::Io::Read)?;
    let mut floor = read_format_floor(path)?;
    if floor
        .floors
        .get(SESSIONS_FORMAT_NAME)
        .is_some_and(|current| *current >= number)
    {
        return sync_existing(path);
    }
    floor.floors.insert(SESSIONS_FORMAT_NAME.to_owned(), number);
    let mut contents = serde_json::to_string(&floor)?;
    contents.push('\n');
    replace(path, &contents)
}

/// Make sure the floor at `path` lists every name in `names`, adding the missing ones, and that
/// `format-floor.json` beside it covers every name the floor then lists.
///
/// Names already proved durable by this process return without filesystem I/O. A cold call
/// syncs even already-covered floors; a changed one is written to a temporary file, synced,
/// renamed over the old one and directory-synced before the caller writes what needs it.
///
/// `format-floor.json` is replaced first. A crash between the two then leaves a number that is
/// too high for the names, which only makes `ck` stricter until the next raise; the other order
/// would leave a name that `ck` doesn't know about.
pub fn raise_floor(path: &Path, names: &[&str]) -> std::io::Result<()> {
    let memo_path = std::path::absolute(path)?;
    if memo_covers(&memo_path, names) {
        return Ok(());
    }
    let _guard = RAISE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    // Another caller may have completed the durable raise while we waited for the slow path.
    if memo_covers(&memo_path, names) {
        return Ok(());
    }
    let dir = path.parent().unwrap_or_else(|| Path::new("."));
    if !dir.as_os_str().is_empty() {
        #[cfg(any(test, feature = "test-io-trace"))]
        io_trace::observe(io_trace::Io::CreateDir)?;
        fs_ops::create_dir_all(dir)?;
    }
    // Lock a stable sibling, never the floor inode that rename replaces. Different
    // session leases do not serialize updates to this shared machine-wide file.
    let mut options = fs_ops::OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(any(test, feature = "test-io-trace"))]
    io_trace::observe(io_trace::Io::Open)?;
    let lock = options.open(lock_path(path))?;
    #[cfg(test)]
    process_tests::before_lock(&lock);
    #[cfg(any(test, feature = "test-io-trace"))]
    io_trace::observe(io_trace::Io::Lock)?;
    lock.lock()?;
    #[cfg(any(test, feature = "test-io-trace"))]
    io_trace::observe(io_trace::Io::Read)?;
    let mut floor = read_floor(path)?;
    #[cfg(test)]
    process_tests::after_read();
    let before = floor.len();
    floor.extend(names.iter().map(|name| (*name).to_owned()));
    if let Some(number) = sessions_floor(&floor).and_then(NonZeroU64::new) {
        raise_format_floor(&path.with_file_name(FORMAT_FLOOR_FILENAME), number)?;
    }
    if floor.len() == before {
        sync_existing(path)?;
    } else {
        let contents: String = floor.iter().map(|name| format!("{name}\n")).collect();
        replace(path, &contents)?;
    }
    #[cfg(any(test, feature = "test-io-trace"))]
    io_trace::observe(io_trace::Io::DirSync)?;
    crate::directory_sync::sync_dir(dir)?;
    remember_durable_floor(memo_path, floor);
    Ok(())
}

/// Sync a floor file that already covers what is asked of it, if there is one. A prior process
/// may have renamed this readable file without syncing its parent directory, so visibility now
/// does not prove it durable; the caller syncs the directory too.
fn sync_existing(path: &Path) -> std::io::Result<()> {
    if !fs_ops::try_exists(path)? {
        return Ok(());
    }
    // Sync through a writable handle: Windows `FlushFileBuffers` refuses a read-only one
    // with "Access is denied", while unix accepts either.
    #[cfg(any(test, feature = "test-io-trace"))]
    io_trace::observe(io_trace::Io::Open)?;
    let file = fs_ops::OpenOptions::ordinary().write(true).open(path)?;
    #[cfg(any(test, feature = "test-io-trace"))]
    io_trace::observe(io_trace::Io::FileSync)?;
    file.sync_all()
}

/// Write `contents` to a synced temporary file and rename it over `path`. The rename is durable
/// only once the caller has synced the directory.
fn replace(path: &Path, contents: &str) -> std::io::Result<()> {
    let temp = temp_path(path);
    let written = (|| {
        let mut options = fs_ops::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(any(test, feature = "test-io-trace"))]
        io_trace::observe(io_trace::Io::Open)?;
        let mut file = options.open(&temp)?;
        file.write_all(contents.as_bytes())?;
        #[cfg(any(test, feature = "test-io-trace"))]
        io_trace::observe(io_trace::Io::FileSync)?;
        file.sync_all()?;
        #[cfg(any(test, feature = "test-io-trace"))]
        io_trace::observe(io_trace::Io::Rename)?;
        fs_ops::rename(&temp, path)
    })();
    if written.is_err() {
        let _ = fs_ops::remove_file(&temp);
    }
    written
}

fn lock_path(path: &Path) -> PathBuf {
    let mut name = path
        .file_name()
        .unwrap_or_else(|| std::ffi::OsStr::new(FEATURE_FLOOR_FILENAME))
        .to_os_string();
    name.push(".lock");
    path.with_file_name(name)
}

fn temp_path(path: &Path) -> PathBuf {
    let name = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| FEATURE_FLOOR_FILENAME.to_owned());
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos())
        .unwrap_or(0);
    path.with_file_name(format!(".{name}.{}.{nanos}.tmp", std::process::id()))
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn scratch(tag: &str) -> PathBuf {
        let dir = broca_test_support::scratch_root().join(format!(
            "broca-floor-{tag}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[cfg(unix)]
    #[test]
    fn relative_floor_syncs_current_directory() {
        let path = PathBuf::from(format!(
            ".broca-floor-relative-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_file(&path);
        crate::directory_sync::with_failure(Path::new("."), || {
            assert!(raise_floor(&path, &["scope/v1"]).is_err());
            assert!(raise_floor(&path, &["scope/v1"]).is_err());
        });
        raise_floor(&path, &["scope/v1"]).unwrap();
        std::fs::remove_file(&path).unwrap();
        std::fs::remove_file(lock_path(&path)).unwrap();
    }

    /// A missing floor is empty; a raise writes the sorted names in the format the placement
    /// scripts read, leaves no temporary file behind, and only ever adds names.
    #[test]
    fn a_raise_writes_the_sorted_union_and_never_removes_a_name() {
        let dir = scratch("union").join("state");
        let floor = dir.join(FEATURE_FLOOR_FILENAME);
        assert!(read_floor(&floor).unwrap().is_empty());

        raise_floor(&floor, &["scope/v1"]).unwrap();
        assert_eq!(std::fs::read_to_string(&floor).unwrap(), "scope/v1\n");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&floor).unwrap().permissions().mode() & 0o777,
                0o600
            );
            assert_eq!(
                std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777,
                0o700
            );
        }

        std::fs::write(&floor, "  zz-later/v2 \n\nscope/v1\n").unwrap();
        raise_floor(&floor, &["plan-manifest/v1"]).unwrap();
        assert_eq!(
            std::fs::read_to_string(&floor).unwrap(),
            "plan-manifest/v1\nscope/v1\nzz-later/v2\n"
        );
        let mut entries: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        entries.sort();
        assert_eq!(
            entries,
            vec![
                std::ffi::OsString::from(FEATURE_FLOOR_FILENAME),
                std::ffi::OsString::from(format!("{FEATURE_FLOOR_FILENAME}.lock"))
            ]
        );
    }

    /// A floor that already covers the names is not rewritten at all.
    #[test]
    fn a_covered_floor_is_left_untouched() {
        let dir = scratch("covered");
        let floor = dir.join(FEATURE_FLOOR_FILENAME);
        std::fs::write(&floor, "scope/v1").unwrap();
        raise_floor(&floor, &["scope/v1"]).unwrap();
        assert_eq!(std::fs::read_to_string(&floor).unwrap(), "scope/v1");
    }

    /// A floor that exists but cannot be read is an error, never treated as empty: that would
    /// rewrite it without the names it held.
    #[test]
    fn an_unreadable_floor_is_an_error() {
        let dir = scratch("unreadable");
        let floor = dir.join(FEATURE_FLOOR_FILENAME);
        std::fs::create_dir(&floor).unwrap();
        assert!(read_floor(&floor).is_err());
        assert!(raise_floor(&floor, &["scope/v1"]).is_err());
    }
}

#[cfg(all(test, windows))]
mod windows_acl_tests {
    use super::*;
    use broca_owner_only::test_support::{
        assert_protected_private as assert_private, observe, BroadParent,
    };
    #[test]
    fn windows_floor_temporary_and_replacement_are_private() {
        let fixture = BroadParent::new("floor");
        let path = fixture
            .path
            .join("floor/nested")
            .join(FEATURE_FLOOR_FILENAME);
        let seen = std::rc::Rc::new(std::cell::Cell::new(0));
        let output = seen.clone();
        observe(
            move |path| {
                assert_private(path);
                output.set(output.get() + 1);
            },
            || {
                raise_floor(&path, &["first"]).unwrap();
                raise_floor(&path, &["second"]).unwrap();
                // A name with a number also replaces the format floor, once from nothing and
                // once over an existing file.
                raise_floor(&path, &[RECORD_FIELDS_FEATURE_V1]).unwrap();
                raise_floor(&path, &[RECORD_FIELDS_FEATURE_V2]).unwrap();
            },
        );
        assert_eq!(
            seen.get(),
            10,
            "stable lock and temporary publication opens must all be inspected"
        );
        assert_private(&path);
        let format = path.with_file_name(FORMAT_FLOOR_FILENAME);
        assert_private(&format);
        assert_eq!(
            std::fs::read_to_string(format).unwrap(),
            "{\"floors\":{\"sessions\":2}}\n"
        );
        assert_private(path.parent().unwrap());
        assert_private(&fixture.path.join("floor"));
    }
}

#[cfg(test)]
mod format_tests;
#[cfg(test)]
mod process_tests;

#[cfg(any(test, feature = "test-io-trace"))]
#[doc(hidden)]
pub mod io_trace;
