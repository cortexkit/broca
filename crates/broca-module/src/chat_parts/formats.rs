//! Which storage formats another runner has to know to go on with a chat.
//!
//! Each session's head names the formats of its files, and a reader refuses a part whose head has
//! a name that it doesn't know. So a chat's names are said before it moves: on `session.head`, and
//! again when the chat is frozen. Both answers come from [`ChatFormats`].

use broca_records::floor::{REPLY_CLEANING_FEATURE, SESSION_STORAGE_FEATURE};
use broca_session_store::backend::SessionBackend;
use broca_session_store::head::EarlierPart;
use broca_session_store::session::{PartError, Session};
use cortexkit_role_llm_runner::sealed::Formats;
use std::sync::Arc;

use super::OWN_STORE;
use crate::store_open::StoreRuntime;

/// A runner that names this keeps the text of an imported reply as the package has it. It isn't a
/// storage format: the rows of a package carry no rule for cleaning a reply, and a runner that
/// cleans them by the older one takes a section sign out that belongs to the text ("§ 433 BGB").
pub(crate) const KEEPS_REPLY_TEXT: &str = "reply-section-signs/v1";

/// What a chat's session says of the formats that the chat needs, without a look at its earlier
/// parts.
#[derive(Clone)]
#[cfg_attr(test, derive(Default))]
pub(crate) struct ChatFormats {
    /// The session's names once the chat was handed over (`Session::features_after_move`), and
    /// [`KEEPS_REPLY_TEXT`] when its package needs it.
    own: Arc<[String]>,
    /// The earlier parts, whose names are in their own heads.
    pub(crate) parts: Arc<[EarlierPart]>,
    /// The session's incarnation, for which the earlier parts never change.
    pub(crate) incarnation: [u8; 16],
}

impl ChatFormats {
    pub(crate) fn of<B: SessionBackend>(session: &Session<B>) -> Self {
        let mut own = session.features_after_move();
        // Only a session with a reply that the two rules clean differently has this format.
        if own.iter().any(|name| name == REPLY_CLEANING_FEATURE) {
            own.push(KEEPS_REPLY_TEXT.to_owned());
        }
        Self {
            own: own.into(),
            parts: session.earlier().into(),
            incarnation: session.head().incarnation.0,
        }
    }

    /// The names that a reader of the whole chat needs, for each store: `of_parts`, which
    /// [`of_parts`] gives for [`Self::parts`], and the session's own.
    pub(crate) fn with(&self, of_parts: &Formats) -> Formats {
        let mut formats = of_parts.clone();
        add(&mut formats, OWN_STORE, self.own.iter().cloned());
        formats
    }

    pub(crate) fn heap_bytes(&self) -> usize {
        use broca_session_store::held::HeldBytes as _;
        let own = self.own.iter();
        let own = own.map(|name| std::mem::size_of_val(name) + name.heap_bytes());
        let parts = self.parts.iter();
        let parts = parts.map(|part| std::mem::size_of_val(part) + part.heap_bytes());
        own.sum::<usize>() + parts.sum::<usize>()
    }
}

/// Adds `names` to the list of `store`, which stays sorted and without duplicates.
fn add(formats: &mut Formats, store: &str, names: impl IntoIterator<Item = String>) {
    let list = formats.entry(store.to_owned()).or_default();
    list.extend(names);
    list.sort_unstable();
    list.dedup();
}

/// The names in the heads of `parts`, for each of their stores. Fails when one head can't be read:
/// a list that lacks something would let a move start that can't end. Reads one head for each
/// part that isn't open, and nothing else of it.
pub(crate) async fn of_parts(
    store: &StoreRuntime,
    parts: &[EarlierPart],
) -> Result<Formats, PartError> {
    let mut formats = Formats::new();
    for named in parts {
        let names = match store.chat_parts.opened.open_already(named) {
            Some(open) => open.part.features(),
            None => super::stored_features(store, named).await?,
        };
        // A list can't be empty. A part whose session names no format has the format that every
        // session is stored in.
        let names = match names.is_empty() {
            true => vec![SESSION_STORAGE_FEATURE.to_owned()],
            false => names,
        };
        add(&mut formats, &named.store, names);
    }
    Ok(formats)
}
