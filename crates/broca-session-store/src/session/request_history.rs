//! Read-time facts about the last model send. Checkpoints do not carry them: a reader that
//! starts after the attempt must not mistake the current window or view for what it sent.

use std::num::NonZeroU64;

use crate::{
    fold::{
        conversation::{ChangeMark, Conversation},
        operations::Operations,
    },
    record::Record,
};

/// A view's record and the preceding view its edit references index into.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequestView {
    pub seq: NonZeroU64,
    pub previous: Option<NonZeroU64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequestHistory {
    pub attempt_seq: u64,
    pub window_start: u64,
    pub through: u64,
    pub history_version: u64,
    pub view_version: Option<u64>,
    pub view: Option<RequestView>,
}

#[derive(Default)]
pub(super) struct RequestHistoryIndex {
    latest: Option<RequestView>,
    applied: Option<RequestView>,
    applied_version: u64,
    pub(super) previous: Option<RequestHistory>,
    accepted_through: u64,
    accepted_changes: ChangeMark,
}

impl RequestHistoryIndex {
    pub(super) fn note(
        &mut self,
        seq: u64,
        record: &Record,
        conversation: &Conversation,
        operations: &Operations,
    ) {
        match record {
            Record::View(_) => {
                self.latest = NonZeroU64::new(seq).map(|seq| RequestView {
                    seq,
                    previous: self.latest.map(|view| view.seq),
                });
                self.accepted_through = if conversation.open_entry().is_some() {
                    u64::MAX
                } else {
                    conversation.placed
                };
                self.accepted_changes = conversation.changes.mark();
            }
            Record::ViewApplied(view) => {
                if self.applied_version != view.version {
                    self.applied = self.latest;
                    self.applied_version = view.version;
                }
            }
            Record::Attempt(attempt)
                if attempt.sent_at_ms.is_some()
                    && !attempt
                        .billing
                        .as_ref()
                        .is_some_and(|billing| billing.parse()["reservation"]["warm"] == true) =>
            {
                self.previous = Some(RequestHistory {
                    attempt_seq: seq,
                    window_start: conversation.window_start(),
                    through: conversation.placed,
                    history_version: operations.history_version,
                    view_version: operations
                        .view_applied
                        .as_ref()
                        .map(|view| view.view.version),
                    view: self.applied,
                });
            }
            _ => {}
        }
    }

    pub(super) fn latest(&self) -> Option<RequestView> {
        self.latest
    }

    pub(super) fn applied(&self) -> Option<RequestView> {
        self.applied
    }

    pub(super) fn accepted_on(&self, conversation: &Conversation) -> bool {
        self.latest.is_some()
            && self.accepted_through == conversation.placed
            && self.accepted_changes == conversation.changes.mark()
            && conversation.open_entry().is_none()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_request_history_index_has_fixed_inline_size() {
        let bytes = std::mem::size_of::<RequestHistoryIndex>();
        eprintln!("request history index: {bytes} bytes per session");
        assert!(bytes <= 128);
        assert!(!std::mem::needs_drop::<RequestHistoryIndex>());
    }
}
