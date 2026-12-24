//! The model's cut where it goes through the last message of the chat's earlier parts.
//!
//! The head is built from the session alone, often by the actor that holds it, which never waits
//! for a file of another session or module. So such a head only says where the cut's message is
//! ([`CutInPart`]). Whoever serves the head reads the message beside the actor, once for each
//! view, and fills it in. Until then, and while it can't be read, the head has no cut and starts
//! at the chat's first message, as one of a chat that no view has cut.

use broca_session_store::head::EarlierPart;
use cortexkit_role_llm_runner::read::HeadCut;

use super::{CutKey, KeptHeads, StoreHead};
use crate::store_open::StoreRuntime;

/// Where the message is that the model's cut goes through.
#[derive(Clone)]
pub(super) struct CutInPart {
    pub(super) key: CutKey,
    /// The part that ends with the message.
    pub(super) part: Box<EarlierPart>,
}

impl StoreHead {
    /// Fills in a cut that goes through a message of an earlier part, and reads that message unless
    /// it was read before. The next head asks again when it can't be read. Never called by an
    /// actor.
    pub(crate) async fn read_cut(&mut self, store: &StoreRuntime, addr: &str) {
        let Some(at) = &self.cut_in_part else {
            return;
        };
        let cell = store.heads().cut_cell(addr, at.key);
        let read = || async { message(store, &at.part).await.ok_or(()) };
        if let Ok(cut) = Box::pin(cell.get_or_try_init(read)).await {
            let cut = cut.clone();
            self.fill_cut(cut);
        }
    }

    /// Fills in the same cut if its message was read before. Reads nothing.
    pub(super) fn known_cut(&mut self, heads: &KeptHeads, addr: &str) {
        let Some(at) = &self.cut_in_part else {
            return;
        };
        if let Some(cut) = heads.cut_cell(addr, at.key).get().cloned() {
            self.fill_cut(cut);
        }
    }

    fn fill_cut(&mut self, cut: HeadCut) {
        if let Some(at) = self.cut_in_part.take() {
            self.reply.first_ordinal = Some(at.key.first);
            self.reply.cut = Some(cut);
        }
    }
}

/// The last message of `part` as a cut through it names it, or `None` when it can't be read.
async fn message(store: &StoreRuntime, part: &EarlierPart) -> Option<HeadCut> {
    // A refusal is in the log already.
    let rows = crate::chat_parts::open_rows(store, part).await.ok()?;
    let through = part.part.through.ordinal;
    let entries = crate::store_entries::entries_of(&rows, through, 1).await;
    let entry = entries.ok()?.pop()?;
    Some(HeadCut::new(entry.mid, entry.digest, entry.written_at))
}
