//! A session's enrollment in the current compaction contract: what `session.entries` serves about
//! the messages placed before it.
//!
//! A session that ran outside the contract keeps every record it wrote. When a run moves it onto
//! the contract, that run decides once, for each earlier message, the part number before its first
//! numbered part (in the projection's numbering), its time, whether it is a global system message
//! the run's own system text takes the place of, and who delivered it where the records show a
//! module did. Those decisions are a session object, stored as an import's id map is: written
//! under the open log and made durable before the batch whose `CompactionEnrolled` names it, then
//! read once and kept while the session is open. The object is never deleted, as the import's
//! isn't: the operational fold names it for the session's life, and every checkpoint carries that.
//! A missing or unreadable object is damage, refused by name, never an empty overlay.
//!
//! The decisions overlay the entries the session serves to compaction ([`Session::compaction_entries`],
//! and the window's through [`EnrollmentOverlay::apply`]). The records and their own facts are
//! never rewritten, so `session.read` serves every earlier message as it did before.

use std::sync::Arc;

use super::{Session, SessionError, StoredEntry};
use crate::backend::{SessionAddr, SessionBackend};
use crate::codec::{hex, Message as _};
use crate::fold::operations::Enrollment;
use crate::frame::FrameKey;
use crate::record::{answer_check, EnrolledEntries, EnrolledEntry, EnrollmentOverlayRef};

/// A session's enrollment decisions, once read and checked, with the object they were read from.
/// The overlay is kept already checked, so a session that enrolled after many messages doesn't
/// walk every one of their ordinals again at each read.
pub(crate) type OverlayCache = std::sync::Mutex<Option<(EnrollmentOverlayRef, EnrollmentOverlay)>>;

/// What an enrolled session serves about the messages placed before it enrolled.
#[derive(Debug, Clone, PartialEq)]
pub struct EnrollmentOverlay {
    entries: Arc<EnrolledEntries>,
    /// The number of the session's first message, which the first entry is about.
    first: u64,
}

/// The overlay holds only its entries, which the session's memory report counts.
impl crate::held::HeldBytes for EnrollmentOverlay {
    fn heap_bytes(&self) -> usize {
        crate::held::HeldBytes::heap_bytes(&self.entries)
    }
}

#[cfg(test)]
thread_local! {
    /// How many entries' ordinals [`EnrollmentOverlay::new`] has checked on this thread.
    static ORDINALS_CHECKED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

impl EnrollmentOverlay {
    /// The overlay over `entries`, which must hold one entry per ordinal from `first`, the
    /// number of the session's first message, in order.
    pub fn new(entries: Arc<EnrolledEntries>, first: u64) -> Result<Self, String> {
        #[cfg(test)]
        ORDINALS_CHECKED.with(|checked| checked.set(checked.get() + entries.entries.len() as u64));
        for (at, entry) in entries.entries.iter().enumerate() {
            if entry.ordinal != first + at as u64 {
                return Err(format!(
                    "its entry at position {at} names ordinal {}",
                    entry.ordinal
                ));
            }
            answer_check::validate_plain_notice(entry.notice.as_ref())
                .map_err(|why| format!("ordinal {}: {why}", entry.ordinal))?;
        }
        Ok(Self { entries, first })
    }

    /// The newest message placed before the session enrolled.
    pub fn through_ordinal(&self) -> u64 {
        self.first - 1 + self.entries.entries.len() as u64
    }

    /// The decision about message `ordinal`, if it was placed before the session enrolled.
    pub fn entry(&self, ordinal: u64) -> Option<&EnrolledEntry> {
        let at = usize::try_from(ordinal.checked_sub(self.first)?).ok()?;
        self.entries.entries.get(at)
    }

    /// Whether message `ordinal` is a global system message the enrollment suppressed.
    pub fn suppressed(&self, ordinal: u64) -> bool {
        self.entry(ordinal).is_some_and(|entry| entry.suppressed)
    }

    /// `stored` as `session.entries` serves it on the contract: an earlier message takes the
    /// enrollment's part number base, time and notice in place of its own facts' (recorded off
    /// the contract, where nothing served them). The stored answer-check notice is kept because
    /// enrollment cannot replace its mark. A message placed since is unchanged.
    ///
    /// A suppressed global system message is still served, at its own ordinal and under its own
    /// id, but as a system message with no content, so its entry has no parts. The contract
    /// counts every message of a host that keeps its own log, so ordinals have no gaps; the
    /// run's system text took the message's place above the conversation, so its entry shows
    /// nothing, and a view's render plan renders an entry with no parts as nothing at all. With
    /// no parts and no notice, the entry's digest is the same at every read.
    pub fn apply(&self, mut stored: StoredEntry) -> StoredEntry {
        let Some(decided) = self.entry(stored.ordinal) else {
            return stored;
        };
        // The served facts are this read's own copy: the conversation's stay as recorded.
        if let Some(facts) = stored.state.facts.as_mut().map(std::sync::Arc::make_mut) {
            facts.tag_base = decided.tag_base;
            facts.written_at_ms = Some(decided.written_at_ms);
            if !facts.has_answer_check_notice() {
                facts.notice = decided.notice.clone().map(Into::into);
            }
            if decided.suppressed {
                // Nothing that could give the empty entry a notice origin, a speaker or usage.
                facts.sender = None;
                facts.marks = None;
                facts.usage = None;
                facts.generated_under = None;
            }
        }
        if decided.suppressed {
            std::sync::Arc::make_mut(&mut stored.message)
                .content
                .clear();
            stored.next = None;
            stored.state.delivered.clear();
            stored.state.turn = None;
        }
        stored
    }

    /// `entries` as `session.entries` serves them (see [`EnrollmentOverlay::apply`]); `overlay`
    /// is `None` for a session that never enrolled, which serves them as stored.
    pub fn serve(overlay: Option<&Self>, entries: Vec<StoredEntry>) -> Vec<StoredEntry> {
        match overlay {
            Some(overlay) => entries
                .into_iter()
                .map(|entry| overlay.apply(entry))
                .collect(),
            None => entries,
        }
    }
}

/// The name of the enrollment object `overlay` points at.
pub(crate) fn enrollment_name(overlay: &EnrollmentOverlayRef) -> String {
    format!(
        "{}/a/{}.{}-compaction-enrollment",
        hex(&overlay.log.0),
        &hex(&overlay.generation.0)[..16],
        overlay.seq,
    )
}

/// The decisions stored in the object `named` points at, about the messages from `first` on. One
/// that is missing or doesn't read is damage.
pub(super) async fn read_overlay<B: SessionBackend>(
    backend: &B,
    addr: &SessionAddr,
    key: &FrameKey,
    named: &EnrollmentOverlayRef,
    first: u64,
) -> Result<EnrollmentOverlay, SessionError> {
    let name = enrollment_name(named);
    let damaged = |reason: &str| SessionError::EnrollmentDamaged(format!("{name}: {reason}"));
    let sealed = backend
        .get_object(addr, &name)
        .await?
        .ok_or_else(|| damaged("missing"))?;
    let bytes = key
        .open_unit(name.as_bytes(), &sealed)
        .ok_or_else(|| damaged("doesn't open under the session key"))?;
    let entries = EnrolledEntries::decode(&bytes)
        .map_err(|error| damaged(&format!("doesn't decode: {error}")))?;
    EnrollmentOverlay::new(Arc::new(entries), first).map_err(|error| damaged(&error))
}

/// Refuses decisions that don't cover exactly the messages placed before the session enrolled.
pub(super) fn covers(
    overlay: &EnrollmentOverlay,
    enrolled: &Enrollment,
) -> Result<(), SessionError> {
    if overlay.through_ordinal() == enrolled.through_ordinal {
        return Ok(());
    }
    Err(SessionError::EnrollmentDamaged(format!(
        "{}: it holds {} entries, but the session enrolled after message {}",
        enrollment_name(&enrolled.overlay),
        overlay.through_ordinal(),
        enrolled.through_ordinal
    )))
}

impl<B: SessionBackend> Session<B> {
    /// The name of the enrollment object `overlay` points at.
    fn enrollment_name(&self, overlay: &EnrollmentOverlayRef) -> String {
        enrollment_name(overlay)
    }

    /// Stores an enrollment's decisions, `entries`, as a session object under the open log,
    /// durable before this returns, and names it for the batch about to be appended: the
    /// enrolling run's start batch, whose `CompactionEnrolled` record must name what this
    /// returns. A batch that never commits leaves an object nothing names.
    pub async fn put_enrollment(
        &mut self,
        entries: &EnrolledEntries,
    ) -> Result<EnrollmentOverlayRef, SessionError> {
        if self.poisoned {
            return Err(SessionError::Poisoned);
        }
        let entries = Arc::new(entries.clone());
        let checked = EnrollmentOverlay::new(entries.clone(), self.first_ordinal())
            .map_err(SessionError::EnrollmentDamaged)?;
        let overlay = EnrollmentOverlayRef {
            log: self.log,
            generation: self.head.generation,
            seq: self.next_seq(),
        };
        let name = self.enrollment_name(&overlay);
        let sealed = self
            .key
            .frame_key()
            .seal_unit(name.as_bytes(), &entries.encode());
        self.backend
            .put_object(&self.addr, &name, &sealed, self.version)
            .await?;
        self.backend
            .sync_objects(&self.addr, &self.log, self.version)
            .await?;
        *self.enrollment.lock().expect("enrollment cache") = Some((overlay.clone(), checked));
        Ok(overlay)
    }

    /// The decisions of the session's enrollment in the current compaction contract, or `None`
    /// for a session that never enrolled. Read once, then kept. An object the session names but
    /// can't read, or whose entries don't cover exactly the messages before the enrollment, is
    /// damage.
    pub async fn enrollment(&self) -> Result<Option<EnrollmentOverlay>, SessionError> {
        let Some(enrolled) = self.operations.enrolled.as_ref() else {
            return Ok(None);
        };
        let cached = self
            .enrollment
            .lock()
            .expect("enrollment cache")
            .as_ref()
            .filter(|(overlay, _)| *overlay == enrolled.overlay)
            .map(|(_, overlay)| overlay.clone());
        let overlay = match cached {
            Some(overlay) => overlay,
            None => {
                self.storage_read()?;
                let overlay = read_overlay(
                    &self.backend,
                    &self.addr,
                    &self.key.frame_key(),
                    &enrolled.overlay,
                    self.first_ordinal(),
                )
                .await?;
                *self.enrollment.lock().expect("enrollment cache") =
                    Some((enrolled.overlay.clone(), overlay.clone()));
                overlay
            }
        };
        covers(&overlay, enrolled)?;
        Ok(Some(overlay))
    }

    /// Up to `limit` entries from ordinal `from` on, as `session.entries` serves them: as
    /// [`Session::entries`] reads them, with what the session's enrollment in the current
    /// compaction contract decided about the messages placed before it (see
    /// [`EnrollmentOverlay::apply`]). Every message has an entry, a suppressed one included, so
    /// the ordinals have no gaps. Every reader that projects entries for compaction reads them
    /// here, so they all see the same entries; `session.read` reads [`Session::entries`].
    pub async fn compaction_entries(
        &self,
        from: u64,
        limit: usize,
    ) -> Result<Vec<StoredEntry>, SessionError> {
        let overlay = self.enrollment().await?;
        let entries = self.entries(from, limit).await?;
        Ok(EnrollmentOverlay::serve(overlay.as_ref(), entries))
    }

    /// The entries whose message ids `mids` lists, found by their ids
    /// ([`Session::entries_by_mid`]) and served as [`Session::compaction_entries`] serves them.
    pub async fn compaction_entries_by_mid(
        &self,
        mids: &[String],
    ) -> Result<Vec<StoredEntry>, SessionError> {
        let overlay = self.enrollment().await?;
        let entries = self.entries_by_mid(mids).await?;
        Ok(EnrollmentOverlay::serve(overlay.as_ref(), entries))
    }
}

#[cfg(test)]
mod tests;
