//! A copy of an open session for its readers, so that a read which needs stored history neither
//! waits in the writer's line nor folds the whole log again.

use super::{Session, SessionView};
use crate::backend::SessionBackend;

impl<B: SessionBackend> Session<B> {
    /// What this session holds now, for reading it through `backend`, which has to reach the same
    /// stored session. Later appends don't show in it. Message content is shared, so the copy
    /// costs little beside [`Session::view_at`], which reads and folds the open log.
    ///
    /// `None` when the session holds something that isn't durable yet, or its state isn't certain:
    /// then only a fresh [`Session::view`] says what a reader may see.
    ///
    /// Like every view, it reads sealed objects and the open log when it needs them. Once the
    /// writer replaces them, a read that hasn't got them yet fails; take the session's newer
    /// position then.
    pub fn copy_for_reading<C: SessionBackend>(&self, backend: C) -> Option<SessionView<C>> {
        if self.poisoned || self.payer_head_uncertain || self.unsynced() {
            return None;
        }
        // Every field is named, so that a new one can't be left out unnoticed.
        let Session {
            payer_generation: _,
            backend: _,
            addr,
            head,
            version,
            key,
            setup_read_keys: _,
            encoder,
            log,
            poisoned: _,
            payer_head_uncertain: _,
            viewed_log_len: _,
            conversation,
            operations,
            open_ids,
            window,
            // Each of these is read again when a read needs it, as by any view.
            imported: _,
            checked_import: _,
            goes_on,
            enrollment: _,
            sealed_entries: _,
            observer: _,
            append_waits: _,
            kept,
            request_history,
            media,
            memory_only: _,
            memory_refused: _,
            retired_tag_floor,
            interner: _,
            reply_fallbacks,
        } = self;
        Some(SessionView(Session {
            payer_generation: None,
            backend,
            addr: addr.clone(),
            head: head.clone(),
            version: *version,
            key: key.clone(),
            setup_read_keys: Default::default(),
            viewed_log_len: Some(encoder.offset()),
            encoder: encoder.clone(),
            log: *log,
            // No writer: every write checks this.
            poisoned: true,
            payer_head_uncertain: false,
            conversation: conversation.clone(),
            operations: operations.clone(),
            open_ids: open_ids.clone(),
            window: window.clone(),
            imported: Default::default(),
            checked_import: None,
            goes_on: *goes_on,
            enrollment: Default::default(),
            sealed_entries: Default::default(),
            observer: None,
            append_waits: Default::default(),
            kept: kept.clone(),
            request_history: request_history.clone(),
            media: media.for_reading(),
            memory_only: Default::default(),
            memory_refused: Default::default(),
            retired_tag_floor: *retired_tag_floor,
            interner: Default::default(),
            reply_fallbacks: reply_fallbacks.clone(),
        }))
    }
}
