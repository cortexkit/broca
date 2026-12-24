//! `sealed_formats`: which formats another runner has to know to go on with the chat.
//!
//! The session's own names are in the session. Those of the chat's earlier parts are in other
//! files, so they are handled as a cut in such a part is (see `cut_in_part`): the actor that holds
//! the session never reads them, and whoever serves the head does, once for as long as the head is
//! kept. While one of them can't be read, the head leaves the whole member out, and the next head
//! asks again.

use broca_session_store::backend::SessionBackend;
use broca_session_store::session::Session;
use cortexkit_role_llm_runner::sealed::Formats;

use super::{KeptHeads, StoreHead};
use crate::chat_parts::formats::{of_parts, ChatFormats};
use crate::store_open::StoreRuntime;

/// The formats a chat needs, as far as its head knows them.
#[derive(Clone)]
#[cfg_attr(test, derive(Default))]
pub(super) struct HeadFormats {
    chat: ChatFormats,
    /// Those of the earlier parts, once they were read.
    of_parts: Option<Formats>,
}

impl HeadFormats {
    pub(super) fn of<B: SessionBackend>(session: &Session<B>) -> Self {
        let chat = ChatFormats::of(session);
        let of_parts = chat.parts.is_empty().then(Formats::new);
        Self { chat, of_parts }
    }

    pub(super) fn heap_bytes(&self) -> usize {
        let of_parts = self.of_parts.as_ref();
        let of_parts = of_parts.map_or(0, broca_session_store::held::serde_heap_bytes);
        self.chat.heap_bytes() + of_parts
    }
}

impl StoreHead {
    /// Reads the heads of the chat's earlier parts, unless they were read before. Never called by
    /// an actor.
    pub(super) async fn read_formats(&mut self, store: &StoreRuntime, addr: &str) {
        let HeadFormats {
            chat,
            of_parts: known,
        } = &mut self.formats;
        if known.is_some() {
            return;
        }
        let cell = store.heads().formats_cell(addr, chat.incarnation);
        let read = Box::pin(cell.get_or_try_init(|| of_parts(store, &chat.parts)));
        match read.await {
            Ok(formats) => *known = Some(formats.clone()),
            Err(error) => tracing::warn!(
                session = addr,
                reason = error.reason(),
                "the formats of a chat's earlier parts can't be told"
            ),
        }
    }

    /// What the chat needs, or `None` while the formats of an earlier part aren't known. Reads
    /// nothing.
    pub(super) fn known_formats(&self, heads: &KeptHeads, addr: &str) -> Option<Formats> {
        let HeadFormats { chat, of_parts } = &self.formats;
        if let Some(of_parts) = of_parts {
            return Some(chat.with(of_parts));
        }
        let cell = heads.formats_cell(addr, chat.incarnation);
        cell.get().map(|of_parts| chat.with(of_parts))
    }
}
