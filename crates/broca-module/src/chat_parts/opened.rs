//! The parts that are open for reading, shared by the reads of every chat.
//!
//! Opening a part costs a read of its head and of one block, and a person scrolling through old
//! messages asks for the same part again and again. So a part stays open for a while after its
//! last question. What is kept of it is small, but it isn't bounded by the part's length alone
//! (see [`OpenPart::contents`]), so only a few stay open and an unused one is closed by a timer,
//! not by the next question.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use broca_protocol::MediaRef;
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::LocalBackend;
use broca_session_store::head::EarlierPart;
use broca_session_store::session::{PartError, SealedPart, StoredEntry};
use tokio::time::Instant;

/// How many parts stay open. A page needs one, and a chat that is read across a border two.
pub(crate) const MAX_OPEN: usize = 8;

/// How long a part stays open after its last question.
pub(crate) const KEPT_OPEN: Duration = Duration::from_secs(5 * 60);

/// How many messages one step of a scan of a whole part holds.
const SCAN_ENTRIES: usize = 128;

/// Where a message holds a medium: the message's number, the content block, and the position in
/// a tool result's parts.
pub(super) type MediumPlace = (u64, usize, Option<usize>);

/// An open part, and what reads found in it that finding again would cost.
pub(crate) struct OpenPart {
    pub(crate) part: SealedPart<LocalBackend>,
    /// The root that holds the part, when this module's own store does. Another module's runs and
    /// their setup are nowhere in its files.
    pub(super) class: Option<StorageClass>,
    /// Where the media are that pages read from the part named. An app asks for a picture by its
    /// digest right after the page that shows it, and nothing in a part finds a digest without
    /// reading every message.
    seen: Mutex<HashMap<String, MediumPlace>>,
    contents: tokio::sync::OnceCell<Contents>,
    /// The medium read last. A large one is asked for in many ranges, one request each.
    medium: Mutex<Option<Medium>>,
}

/// A medium of a message.
#[derive(Clone)]
pub(crate) struct Medium {
    pub(crate) reference: MediaRef,
    /// `None` when the message was stored without them.
    pub(crate) bytes: Option<Arc<Vec<u8>>>,
}

/// What a scan of all messages of a part found.
#[derive(Default)]
pub(super) struct Contents {
    media: HashMap<String, MediumPlace>,
    /// The messages that made the calls with one key. A key is unique within the runner that gave
    /// it, so two runners of one chat could have given the same one.
    calls: HashMap<String, Vec<u64>>,
}

impl Contents {
    fn note(&mut self, entry: &StoredEntry) {
        note_media(&mut self.media, entry);
        for call in entry.state.turn.iter().flat_map(|turn| &turn.calls) {
            let made = self.calls.entry(call.call_key.clone()).or_default();
            if made.last() != Some(&entry.ordinal) {
                made.push(entry.ordinal);
            }
        }
    }

    /// The numbers of the messages that made a call with key `call_key`.
    pub(super) fn callers(&self, call_key: &str) -> &[u64] {
        self.calls.get(call_key).map_or(&[], Vec::as_slice)
    }
}

/// Adds the places of `entry`'s media, keeping the oldest for a digest several messages hold.
fn note_media(places: &mut HashMap<String, MediumPlace>, entry: &StoredEntry) {
    for (block, part, media) in broca_session_store::session::message_media(&entry.message) {
        let place = (
            entry.ordinal,
            block as usize,
            part.map(|part| part as usize),
        );
        let kept = places.entry(media.sha256.clone()).or_insert(place);
        *kept = (*kept).min(place);
    }
}

impl OpenPart {
    pub(crate) fn new(part: SealedPart<LocalBackend>, class: Option<StorageClass>) -> Self {
        Self {
            part,
            class,
            seen: Mutex::default(),
            contents: tokio::sync::OnceCell::new(),
            medium: Mutex::default(),
        }
    }

    /// Takes in the messages of a page read from the part.
    pub(super) fn saw(&self, entries: &[StoredEntry]) {
        let mut seen = locked(&self.seen);
        for entry in entries {
            note_media(&mut seen, entry);
        }
    }

    /// The medium with digest `sha256` that a message of the part holds. A digest that no page
    /// showed since the part was opened is searched for in all its messages.
    pub(super) async fn medium(&self, sha256: &str) -> Result<Option<Medium>, PartError> {
        let kept = locked(&self.medium).clone();
        if let Some(medium) = kept.filter(|kept| kept.reference.sha256 == sha256) {
            return Ok(Some(medium));
        }
        let seen = locked(&self.seen).get(sha256).copied();
        let place = match seen {
            Some(place) => place,
            None => match self.contents().await?.media.get(sha256) {
                Some(place) => *place,
                None => return Ok(None),
            },
        };
        let (ordinal, block, part) = place;
        let Some(found) = self.part.media(ordinal, block, part).await? else {
            return Ok(None);
        };
        let medium = Medium {
            reference: found.reference,
            bytes: found.bytes.map(Arc::new),
        };
        *locked(&self.medium) = Some(medium.clone());
        Ok(Some(medium))
    }

    /// What all messages of the part hold. **Reads the whole part**, once while it is open,
    /// however many questions wait for it.
    pub(super) async fn contents(&self) -> Result<&Contents, PartError> {
        self.contents
            .get_or_try_init(|| async {
                use broca_session_store::session::PageDirection::Forward;
                let mut contents = Contents::default();
                let part = self.part.reference();
                let mut from = part.first;
                while from <= part.through.ordinal {
                    let entries = self.part.entries(from, Forward, SCAN_ENTRIES).await?;
                    let last = entries.last().ok_or(PartError::Damaged)?;
                    from = last.ordinal + 1;
                    entries.iter().for_each(|entry| contents.note(entry));
                }
                Ok(contents)
            })
            .await
    }
}

/// The open parts, by what a session's head says of them.
#[derive(Default)]
pub(crate) struct Opened(Mutex<Inner>);

#[derive(Default)]
struct Inner {
    /// Few enough to look through.
    kept: Vec<Kept>,
    /// Whether a task waits for the next part to close.
    closing: bool,
    #[cfg(all(test, feature = "test-clock"))]
    opens: usize,
}

struct Kept {
    named: EarlierPart,
    cell: Arc<tokio::sync::OnceCell<Arc<OpenPart>>>,
    used: Instant,
}

impl Opened {
    /// The part `named`: the open one, or the one `open` opens, which then stays open. Questions
    /// that come at once share one opening. A part that didn't open isn't remembered, so the next
    /// question tries again.
    pub(crate) async fn get(
        self: &Arc<Self>,
        named: &EarlierPart,
        open: impl Future<Output = Result<OpenPart, PartError>>,
    ) -> Result<Arc<OpenPart>, PartError> {
        let cell = locked(&self.0).cell(named);
        let opened = cell
            .get_or_try_init(|| async {
                let part = open.await?;
                #[cfg(all(test, feature = "test-clock"))]
                {
                    locked(&self.0).opens += 1;
                }
                Ok(Arc::new(part))
            })
            .await
            .map(Arc::clone);
        let mut inner = locked(&self.0);
        match &opened {
            Ok(_) => self.close_later(&mut inner),
            Err(_) => inner
                .kept
                .retain(|kept| !Arc::ptr_eq(&kept.cell, &cell) || kept.cell.initialized()),
        }
        opened
    }

    /// The part `named`, if it is open. It isn't kept open any longer for that.
    pub(super) fn open_already(&self, named: &EarlierPart) -> Option<Arc<OpenPart>> {
        let inner = locked(&self.0);
        let kept = inner.kept.iter().find(|kept| kept.named == *named)?;
        kept.cell.get().cloned()
    }

    /// Starts the task that closes unused parts, unless it runs already.
    fn close_later(self: &Arc<Self>, inner: &mut Inner) {
        if inner.closing || inner.kept.is_empty() {
            return;
        }
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            inner.closing = true;
            runtime.spawn(close_unused(Arc::downgrade(self)));
        }
    }

    #[cfg(all(test, feature = "test-clock"))]
    pub(crate) fn opens(&self) -> usize {
        locked(&self.0).opens
    }

    /// Closes every part that no question holds.
    #[cfg(all(test, feature = "test-clock"))]
    pub(crate) fn forget(&self) {
        locked(&self.0).kept.clear();
    }

    #[cfg(all(test, feature = "test-clock"))]
    pub(crate) fn open_now(&self) -> Vec<EarlierPart> {
        let inner = locked(&self.0);
        inner.kept.iter().map(|kept| kept.named.clone()).collect()
    }
}

impl Inner {
    fn cell(&mut self, named: &EarlierPart) -> Arc<tokio::sync::OnceCell<Arc<OpenPart>>> {
        let used = Instant::now();
        if let Some(kept) = self.kept.iter_mut().find(|kept| kept.named == *named) {
            kept.used = used;
            return Arc::clone(&kept.cell);
        }
        while self.kept.len() >= MAX_OPEN {
            let oldest = (0..self.kept.len())
                .min_by_key(|at| self.kept[*at].used)
                .expect("more than none are kept");
            self.kept.remove(oldest);
        }
        let cell = Arc::default();
        self.kept.push(Kept {
            named: named.clone(),
            cell: Arc::clone(&cell),
            used,
        });
        cell
    }
}

/// Closes each part once it has been unused for [`KEPT_OPEN`], and ends with the last one.
async fn close_unused(opened: Weak<Opened>) {
    loop {
        let next = {
            let Some(opened) = opened.upgrade() else {
                return;
            };
            let mut inner = locked(&opened.0);
            let now = Instant::now();
            inner.kept.retain(|kept| kept.used + KEPT_OPEN > now);
            match inner.kept.iter().map(|kept| kept.used + KEPT_OPEN).min() {
                Some(next) => next,
                None => {
                    inner.closing = false;
                    return;
                }
            }
        };
        tokio::time::sleep_until(next).await;
    }
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}
