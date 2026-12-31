//! The session head: the one small, mutable object of a session.
//!
//! The head holds pointers, not state: which log is open, the session's identities, its wrapped
//! data key, the writer generation and next seq, and the roots of the session's directories. Its
//! size never grows with history. Every
//! change to a session commits by one compare-and-swap of the head, so the head is what decides
//! which log is the session's.
//!
//! The head is stored readable, so a reader can find the session's objects. An encrypted
//! session's head is authenticated with its data key: a head changed by anyone without the key
//! fails to open. A plain session's head carries the unkeyed check its units carry instead (see
//! `frame::FrameKey::seal_unit`), which catches damage but not a deliberate edit.
//!
//! The head's mode is its `cipher` field, absent for an encrypted head. Its catalog fields are
//! readable without a key, so the opener reads the mode first and then checks the head in that
//! mode only: a head failing its check in the mode it names is damage, never read in the other
//! mode.

use broca_records::floor::{
    REPLACED_HISTORY_FEATURE, SEALED_IMPORT_FEATURE, SEALED_IMPORT_FEATURE_V2,
};

use crate::codec::{ByteBuf, DecodeError, DecodeErrorKind, Id128, Message as _};
use crate::keys::{self, Cipher, DataKey, DeploymentKey, UnwrapError};

mod earlier;

pub use earlier::{EarlierPart, EarlierParts, SessionBeginning};

/// The head format this build writes and reads. A head of any other format refuses by name.
pub const HEAD_FORMAT: u32 = 1;

const HEAD_CONTEXT: &[u8] = b"broca-session-head-v1";
/// The bytes before the head's body: an encrypted head's nonce and tag, or a plain head's
/// [`PLAIN_PAD`] zero bytes and its check. Both modes keep one length, so the body is found
/// before the mode is known.
const TAG_LEN: usize = 24 + 16;
/// The zero bytes a plain head's prefix starts with, where an encrypted head has its nonce.
const PLAIN_PAD: usize = TAG_LEN - crate::frame::CHECK_LEN;

crate::message! {
    /// The (project root, harness, session) a session was created under. The head keeps it, so
    /// a load whose triple differs refuses, and a hash collision of addresses can never open
    /// another session's data.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct SessionTriple {
        1 req project_root: String,
        2 req harness: String,
        3 req session: String,
    }
}

crate::message! {
    /// The session's data key, wrapped under a deployment key.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct WrappedKey {
        /// The data key's id, which frames name.
        1 req id: u16,
        /// The id of the deployment key it is wrapped under.
        2 req deployment: u16,
        3 req wrapped: ByteBuf,
    }
}

crate::message! {
    /// The session's open log.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct OpenLog {
        /// The id of the change that created the log, which names it.
        1 req change: Id128,
        /// The length synced when the log was created. It counts toward the log's durable bound.
        2 req synced_len: u64,
    }
}

crate::message! {
    /// The last change the head committed, and the seq of its intent in the log it replaced.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct LastChange {
        1 req change: Id128,
        2 req intent_seq: u64,
    }
}

crate::message! {
    /// What a committed change stopped naming: the log it replaced, the directory pages it
    /// rewrote, and in an archive the id maps later imports replaced. They're deleted once
    /// `unreferenced_at_ms` is a grace period old, so a reader that read the head just before the
    /// commit can finish reading them first.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct PendingDeletion {
        1 req change: Id128,
        2 req unreferenced_at_ms: u64,
        3 rep logs: Id128,
        4 rep objects: String,
        /// An id-index list of retired runs (see `idindex::Retired`): their data pages and ref
        /// pages are deleted with the list, so the head doesn't carry every page's name.
        5 opt retired_index: String,
        /// A revert's list of the sealed segments and directory pages its branch stopped
        /// naming (an `idindex::Retired` object), deleted with the list.
        6 opt abandoned: String,
    }
}

crate::oneof! {
    /// Where the session stands. Creation and recovery states name unfinished operations;
    /// move states keep the session fenced until the named cut is aborted or released.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum Residence {
        1 Local(()),
        /// Creating the session crashed before its commit; the log it was creating is named.
        2 Creating(Id128),
        /// A recovery (see `session::recover`) began and hasn't committed; its change is named.
        /// Only a recovery opens the session in this state: it deletes what that change created
        /// and recovers again from the unchanged damaged log.
        3 Recovering(Id128),
        /// The move owns the session; readers may open it, but no writer may do so.
        /// Move writers only run after a second computer shares the deployment key, so readers
        /// ship before any move can write these variants; older readers refuse them closed.
        4 Moving(String),
        /// The session is held on another computer and refuses reads as well as writes.
        5 Moved(MoveResidence),
        /// No computer holds the session. Older readers must reject this variant rather than
        /// mistake the archive tombstone for a release to another computer.
        6 Archived(ArchiveResidence),
    }
}

crate::message! {
    /// The completed move that fences a retained source copy.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct MoveResidence {
        /// The receiving computer as the release named it for the move's own records (agent-data
        /// `holder`, a backup author id): it tells a repeated release from a changed one, and is
        /// never shown to a caller.
        1 req holder: String,
        2 req cut_id: String,
        /// The receiving computer's box id (agent-data `holderBox`), when the release named it:
        /// the computer a refused caller is told the session is held on.
        3 opt holder_box: String,
    }
}

crate::message! {
    /// The completed archive release that fences a retained source copy.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct ArchiveResidence {
        1 req archive: String,
        2 req cut_id: String,
    }
}

crate::message! {
    /// Where an imported archive starts in the original conversation.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct SessionStart {
        1 req first_ordinal: u64,
        /// The highest part number before the archive's first message, or zero if none.
        2 req tag_before: u64,
    }
}

/// The largest integer a JSON number carries exactly. Part numbers are served in JSON, so the
/// numbering must leave room for one above `tag_before`.
const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

impl SessionStart {
    /// The highest ordinal a session may hold. Reads name a range by an exclusive upper bound,
    /// so the ordinal after the last message must still fit in a `u64`.
    pub const MAX_ORDINAL: u64 = u64::MAX - 1;

    /// Refuses a start no session can have. Nothing comes before message 1, so a session that
    /// starts there has no earlier part number.
    pub(crate) fn check(&self) -> Result<(), DecodeError> {
        let refused = if self.first_ordinal == 0 {
            "first_ordinal is 0"
        } else if self.first_ordinal > Self::MAX_ORDINAL {
            "first_ordinal is above the highest ordinal"
        } else if self.tag_before >= MAX_SAFE_INTEGER {
            "tag_before leaves no part number above it"
        } else if self.first_ordinal == 1 && self.tag_before != 0 {
            "tag_before is set for a session that starts at message 1"
        } else {
            return Ok(());
        };
        Err(DecodeError::new(
            "SessionStart",
            DecodeErrorKind::BadValue(refused),
        ))
    }
}

crate::message! {
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Head {
        1 req format: u32,
        /// Random, minted when the session is created; it never changes.
        2 req session_id: Id128,
        3 req triple: SessionTriple,
        /// Random, minted at creation and again when backup repair replaces history.
        4 req incarnation: Id128,
        /// The served history floor; backup repair can raise it above the version in the log.
        5 req history_version: u64,
        6 req residence: Residence,
        /// The must-understand record kinds this session has ever written.
        7 rep features: String,
        8 rep keys: WrappedKey,
        /// The current writer's generation.
        9 req generation: Id128,
        /// The seq the next record takes, as of the last head update. A head update never
        /// moves it backwards.
        10 req next_seq: u64,
        11 opt open_log: OpenLog,
        12 opt last_change: LastChange,
        /// The roots of the transcript and ledger directories (see `directory`).
        13 opt transcript_dir: crate::directory::PageRef,
        14 opt ledger_dir: crate::directory::PageRef,
        /// Deletions waiting out the grace period (see `session::collect`). The module collects
        /// a session when its actor opens it, after each seal, and in a sweep of the sessions no
        /// actor holds, so this holds about the changes of the last grace period.
        15 rep pending: PendingDeletion,
        /// The id index's root object (see `idindex`). Absent until the first seal.
        16 opt id_index: String,
        /// Set by the cold step (see `session::cold`) and cleared when a writer opens the session
        /// again, so a catalog rebuilt from heads knows which sessions are cold.
        17 opt cold_since_ms: u64,
        /// The setting the session's first log was created with (see `Conversation::new`).
        /// Absent means false. A damaged checkpoint of that first log is rebuilt from it.
        18 opt appends_in_conversation: bool,
        /// The session's cipher mode, set when it was created and never changed. Absent means
        /// encrypted: only a plain head writes it, so an encrypted head's bytes are as before
        /// plain mode existed, and a build that doesn't know plain mode refuses a plain head.
        19 opt [must] cipher: Cipher,
        /// Present even for archives starting at ordinal 1, so older readers refuse them.
        20 opt [must] start: SessionStart,
        /// The sealed parts holding the chat's messages before `start`, when another session
        /// wrote them. Written with the start and never changed, so it needs no record of its own,
        /// and must-understand, so no reader takes the session's first message for the chat's.
        21 opt [must] earlier: EarlierParts,
        /// A repair discarded history that could have forbidden further spending.
        /// Stored outside that history so another cut cannot erase the restriction.
        22 opt [must] billing_uncertain: bool,
        /// The local served identity after a history replacement. Sealed parts and stored work
        /// still belong to `incarnation`.
        23 opt [must] history_identity: Id128,
    }
}

impl Head {
    /// The incarnation served to readers of this chat's history.
    pub fn served_incarnation(&self) -> Id128 {
        self.history_identity.unwrap_or(self.incarnation)
    }

    /// Names new account reports, not the session or its archived work. A restored copy can
    /// reuse a sequence. If repair later clears its replacement marker, the new physical
    /// incarnation keeps its reports distinct from the original session's reports too.
    pub fn account_history(&self) -> Id128 {
        self.replacement_history().unwrap_or(self.session_id)
    }

    /// Only replaced histories allocate new work in a separate namespace. A repair can
    /// clear the marker, but the recorded feature keeps the namespace distinct.
    pub fn replacement_history(&self) -> Option<Id128> {
        self.names(REPLACED_HISTORY_FEATURE)
            .then(|| self.served_incarnation())
    }

    /// The session's cipher mode, as its head names it.
    pub fn cipher(&self) -> Cipher {
        self.cipher.unwrap_or(Cipher::XChaCha20Poly1305)
    }

    /// The ordinal of the session's first message: 1 unless the head names another.
    pub(crate) fn first_ordinal(&self) -> u64 {
        self.start.map_or(1, |start| start.first_ordinal)
    }

    /// The highest part number before the session's first message, or 0.
    pub(crate) fn tag_before(&self) -> u64 {
        self.start.map_or(0, |start| start.tag_before)
    }

    /// Whether the rows an import writes into the session may carry `EntryFacts::imported_display`:
    /// only an archive's may, whose head has both the start and the feature.
    pub(crate) fn takes_imported_displays(&self) -> bool {
        self.start.is_some() && self.names(SEALED_IMPORT_FEATURE)
    }

    /// Whether the session says that it needs a reader that knows `feature`.
    pub fn names(&self, feature: &str) -> bool {
        self.features.iter().any(|name| name == feature)
    }

    /// Checks where the session begins and which history identity it serves. A writer checks
    /// these before writing the session's first head, and readers check them again.
    pub(crate) fn check_beginning(&self) -> Result<(), DecodeError> {
        if self.billing_uncertain.is_some()
            && (self.billing_uncertain != Some(true)
                || !self.names(broca_records::floor::BILLING_BINDING_FEATURE))
        {
            return Err(DecodeError::new(
                "Head.billing_uncertain",
                DecodeErrorKind::BadValue("invalid billing recovery marker"),
            ));
        }
        self.check_start()?;
        self.check_earlier()?;
        let Some(identity) = self.history_identity else {
            return Ok(());
        };
        let refused = if identity == Id128([0; 16]) {
            "history_identity is zero"
        } else if identity == self.incarnation {
            "history_identity equals incarnation"
        } else if !self.names(REPLACED_HISTORY_FEATURE) {
            "history_identity without the feature record-fields/v33"
        } else {
            return Ok(());
        };
        Err(DecodeError::new("Head", DecodeErrorKind::BadValue(refused)))
    }

    /// The start and the feature are written together, so a head with only one of them wasn't
    /// written by a session store. Opening it would count its messages from the wrong ordinal. The
    /// second version of the feature is only ever added to the first.
    fn check_start(&self) -> Result<(), DecodeError> {
        let refused = match (&self.start, self.names(SEALED_IMPORT_FEATURE)) {
            (_, false) if self.names(SEALED_IMPORT_FEATURE_V2) => {
                "the feature sealed-import/v2 without sealed-import/v1"
            }
            (None, false) => return Ok(()),
            (Some(start), true) => return start.check(),
            (Some(_), false) => "start without the feature sealed-import/v1",
            (None, true) => "the feature sealed-import/v1 without start",
        };
        Err(DecodeError::new("Head", DecodeErrorKind::BadValue(refused)))
    }
}

/// Why a stored head couldn't be opened.
#[derive(Debug)]
pub enum HeadError {
    Malformed,
    Decode(DecodeError),
    /// A head written by a newer format.
    Format(u32),
    /// A head needs a session feature this reader doesn't support.
    UnsupportedFeature(&'static str),
    /// The head names no data key wrapped under the deployment key given.
    NoKey,
    /// The head is encrypted and the deployment key hasn't loaded.
    NotLoaded,
    Unwrap(UnwrapError),
    /// The head fails its check in the mode it names: an encrypted head's tag doesn't match its
    /// data key, or a plain head's check doesn't match its bytes, or a head is shaped unlike
    /// any its mode writes. Damage, or a change by someone without the key.
    Authentication,
}

/// The stored form of `head`: the bytes that authenticate it in its mode, then its encoded body.
/// `key` must be in the mode the head names.
pub fn seal(head: &Head, key: &DataKey) -> Vec<u8> {
    debug_assert_eq!(
        head.cipher(),
        key.cipher(),
        "a head is sealed in its own mode"
    );
    let body = head.encode();
    let mut out = match key.cipher() {
        Cipher::XChaCha20Poly1305 => keys::authenticate(key, HEAD_CONTEXT, &body),
        Cipher::None => {
            let mut prefix = vec![0u8; PLAIN_PAD];
            prefix.extend_from_slice(&crate::frame::plain_check(HEAD_CONTEXT, &body));
            prefix
        }
    };
    out.extend_from_slice(&body);
    out
}

/// The cipher mode a stored head names, read without checking it. Only for choosing how to open
/// the session: [`open`] then checks the head in that mode, and refuses it when it fails.
pub fn stored_cipher(bytes: &[u8]) -> Result<Cipher, HeadError> {
    let body = bytes.get(TAG_LEN..).ok_or(HeadError::Malformed)?;
    Ok(Head::decode(body).map_err(HeadError::Decode)?.cipher())
}

/// The (project root, harness, session) a stored head was created under, read without checking
/// the head. Only for naming the session, as restore does to find who holds it; restore then
/// opens the head and checks it.
pub fn stored_triple(bytes: &[u8]) -> Result<SessionTriple, HeadError> {
    let body = bytes.get(TAG_LEN..).ok_or(HeadError::Malformed)?;
    Ok(Head::decode(body).map_err(HeadError::Decode)?.triple)
}

/// Checks the format and returns the claimed bind for a stopped restore's collision check.
/// This is not permission to serve a chat: only [`open`] authenticates the head, using the
/// deployment keys the running module receives from the vault.
pub fn preview_restore(bytes: &[u8]) -> Result<SessionTriple, HeadError> {
    preview_restore_keys(bytes, |_| {})
}

/// Also report the alternatives for opening an encrypted head. These numbers
/// are hints, not authority to fetch a key. Only the vault determines access.
pub fn preview_restore_keys(
    bytes: &[u8],
    report: impl FnOnce(Vec<u16>),
) -> Result<SessionTriple, HeadError> {
    let preview = preview_stopped(bytes)?;
    if preview.cipher == Cipher::XChaCha20Poly1305 {
        report(preview.deployment_ids);
    }
    Ok(preview.triple)
}

/// Fields a stopped restore can use to refuse a candidate or plan what it needs to open.
/// For an encrypted head these are unauthenticated claims, never proof that two chats match.
#[derive(Debug)]
pub struct StoppedHeadPreview {
    pub triple: SessionTriple,
    pub session_id: Id128,
    /// The physical incarnation, not the identity served to readers of the history.
    pub incarnation: Id128,
    pub history_identity: Option<Id128>,
    pub cipher: Cipher,
    pub is_local: bool,
    pub residence: Residence,
    /// The file name of the current log, if the head names one.
    pub open_log_id: Option<Id128>,
    /// Candidate deployment key IDs in the order listed by the head. Empty for a plain head.
    pub deployment_ids: Vec<u16>,
}

impl Head {
    /// The IDs that qualify new call keys after a history exchange.
    pub fn replaced_call_namespace(&self) -> Option<(Id128, Id128)> {
        self.history_identity
            .map(|_| (self.session_id, self.generation))
    }
}

/// Checks a head's format and features, then previews it without opening it.
/// A plain head must pass its unkeyed check. An encrypted head must list at least one wrapped data key.
/// Use [`open`] to authenticate an encrypted head before trusting its fields.
pub fn preview_stopped(bytes: &[u8]) -> Result<StoppedHeadPreview, HeadError> {
    let (tag, body) = bytes
        .split_at_checked(TAG_LEN)
        .ok_or(HeadError::Malformed)?;
    let head = Head::decode(body).map_err(HeadError::Decode)?;
    if head.format != HEAD_FORMAT {
        return Err(HeadError::Format(head.format));
    }
    if head
        .features
        .iter()
        .any(|name| !broca_records::floor::KNOWN_FEATURES.contains(&name.as_str()))
    {
        return Err(HeadError::UnsupportedFeature("session feature in backup"));
    }
    head.check_beginning().map_err(HeadError::Decode)?;
    let cipher = head.cipher();
    let valid = match cipher {
        Cipher::None => plain_head_checks(&head, tag, body),
        Cipher::XChaCha20Poly1305 => !head.keys.is_empty(),
    };
    if !valid {
        return Err(HeadError::Authentication);
    }
    Ok(StoppedHeadPreview {
        triple: head.triple,
        session_id: head.session_id,
        incarnation: head.incarnation,
        history_identity: head.history_identity,
        cipher,
        is_local: matches!(head.residence, Residence::Local(())),
        residence: head.residence,
        open_log_id: head.open_log.map(|log| log.change),
        deployment_ids: head.keys.iter().map(|key| key.deployment).collect(),
    })
}

/// The session id a stored head names, read without checking the head. Only for finding the expiry
/// marker of a deletion that a crash cut short, which is filed under it.
pub fn stored_session_id(bytes: &[u8]) -> Result<Id128, HeadError> {
    let body = bytes.get(TAG_LEN..).ok_or(HeadError::Malformed)?;
    Ok(Head::decode(body).map_err(HeadError::Decode)?.session_id)
}

/// The earlier parts a stored head lists, read without checking the head. Only for keeping those
/// parts: a head that turns out damaged may still need them once it is repaired.
pub fn stored_earlier(bytes: &[u8]) -> Result<Vec<EarlierPart>, HeadError> {
    let body = bytes.get(TAG_LEN..).ok_or(HeadError::Malformed)?;
    Ok(Head::decode(body)
        .map_err(HeadError::Decode)?
        .earlier()
        .to_vec())
}

/// The incarnation a stored head names, read without checking the head. Only for refusing
/// it, or for telling it from another session's.
pub fn stored_incarnation(bytes: &[u8]) -> Result<Id128, HeadError> {
    stored_history(bytes).map(|(incarnation, _)| incarnation)
}

/// The physical incarnation and optional replacement identity as stored. Only for locating a
/// fence while keys may still be loading; opening the session authenticates the head separately.
pub fn stored_history(bytes: &[u8]) -> Result<(Id128, Option<Id128>), HeadError> {
    let body = bytes.get(TAG_LEN..).ok_or(HeadError::Malformed)?;
    let head = Head::decode(body).map_err(HeadError::Decode)?;
    Ok((head.incarnation, head.history_identity))
}

/// What a stored head is waiting to delete (see [`PendingDeletion`]), read without checking the
/// head. Only for deciding whether a collection is due; the collection then opens the head and
/// checks it.
pub fn stored_pending(bytes: &[u8]) -> Result<Vec<PendingDeletion>, HeadError> {
    let body = bytes.get(TAG_LEN..).ok_or(HeadError::Malformed)?;
    Ok(Head::decode(body).map_err(HeadError::Decode)?.pending)
}

/// The unverified residence, used to prepare directories and retain old head versions. Serving
/// a session always authenticates the whole head with [`open`].
pub(crate) fn stored_residence(bytes: &[u8]) -> Result<Residence, HeadError> {
    let body = bytes.get(TAG_LEN..).ok_or(HeadError::Malformed)?;
    Ok(Head::decode(body).map_err(HeadError::Decode)?.residence)
}

/// Opens a stored head: decodes it, then checks it in the mode it names. An encrypted head's data
/// key is unwrapped under `deployment` and checks its tag; a plain head checks its unkeyed check
/// and needs no deployment key.
pub fn open(bytes: &[u8], deployment: &DeploymentKey) -> Result<(Head, DataKey), HeadError> {
    open_with_deployment_id(bytes, deployment).map(|(head, key, _)| (head, key))
}

/// Opens a later head of a session whose data key is already unwrapped. The data key never
/// changes, so a head that fails under it was not written by the session's writer. Which
/// deployment key wraps it now doesn't matter here.
pub(crate) fn open_with_data_key(bytes: &[u8], key: &DataKey) -> Result<Head, HeadError> {
    let (tag, body) = bytes
        .split_at_checked(TAG_LEN)
        .ok_or(HeadError::Malformed)?;
    let head = Head::decode(body).map_err(HeadError::Decode)?;
    if head.format != HEAD_FORMAT {
        return Err(HeadError::Format(head.format));
    }
    let authentic = head.cipher() == key.cipher()
        && match key.cipher() {
            Cipher::None => plain_head_checks(&head, tag, body),
            Cipher::XChaCha20Poly1305 => keys::verify(key, HEAD_CONTEXT, body, tag),
        };
    if !authentic {
        return Err(HeadError::Authentication);
    }
    head.check_beginning().map_err(HeadError::Decode)?;
    Ok(head)
}

/// Whether a plain head passes its unkeyed check. A plain session has no data key, so its head
/// wraps none.
fn plain_head_checks(head: &Head, tag: &[u8], body: &[u8]) -> bool {
    let (pad, check) = tag.split_at(PLAIN_PAD);
    pad.iter().all(|byte| *byte == 0)
        && check == crate::frame::plain_check(HEAD_CONTEXT, body)
        && head.keys.is_empty()
}

pub(crate) fn open_with_deployment_id(
    bytes: &[u8],
    deployment: &DeploymentKey,
) -> Result<(Head, DataKey, Option<u16>), HeadError> {
    if bytes.len() < TAG_LEN {
        return Err(HeadError::Malformed);
    }
    let (tag, body) = bytes.split_at(TAG_LEN);
    let head = Head::decode(body).map_err(HeadError::Decode)?;
    if head.format != HEAD_FORMAT {
        return Err(HeadError::Format(head.format));
    }
    let (key, deployment_id) = match head.cipher() {
        Cipher::None => {
            if !plain_head_checks(&head, tag, body) {
                return Err(HeadError::Authentication);
            }
            (DataKey::plain(), None)
        }
        Cipher::XChaCha20Poly1305 => {
            // Every encrypted head wraps its data key; one that wraps none was never written so.
            if head.keys.is_empty() {
                return Err(HeadError::Authentication);
            }
            if !deployment.has_loaded_keys() {
                return Err(HeadError::NotLoaded);
            }
            let wrapped = head
                .keys
                .iter()
                .filter(|key| deployment.has_key(key.deployment))
                .min_by_key(|key| key.deployment != deployment.id())
                .ok_or(HeadError::NoKey)?;
            let id = wrapped.deployment;
            let key = keys::unwrap_with_id(
                deployment,
                id,
                &head.session_id,
                wrapped.id,
                &wrapped.wrapped.0,
            )
            .map_err(HeadError::Unwrap)?;
            if !keys::verify(&key, HEAD_CONTEXT, body, tag) {
                return Err(HeadError::Authentication);
            }
            (key, Some(id))
        }
    };
    head.check_beginning().map_err(HeadError::Decode)?;
    Ok((head, key, deployment_id))
}

#[cfg(test)]
mod tests;
