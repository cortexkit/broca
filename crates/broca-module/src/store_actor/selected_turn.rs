//! Selected turns keep their queue position without being eligible to join another run.

use super::*;
use broca_records::floor::{PREPAID_REFUSAL_FEATURE, SELECTED_TURN_FEATURE};
use broca_session_loop::inert::{blocks_send, marked_send};
use broca_session_store::fold::operations::Pending;

pub(super) mod decision;
mod intake;
mod start;
#[cfg(test)]
mod tests;

pub(super) enum PendingOriginal {
    Legacy,
    Ordinary(Vec<(u64, Record)>),
    Held,
    Marked,
    Retry,
    Unreadable(PartReadError),
}

impl PendingOriginal {
    pub(super) fn allows_action(&self) -> bool {
        matches!(self, Self::Legacy | Self::Ordinary(_))
    }

    pub(super) fn transient(&self) -> bool {
        matches!(
            self,
            Self::Retry | Self::Unreadable(PartReadError::Transient(_))
        )
    }
}

pub(super) enum FirstToDrain {
    Empty,
    Ready(String, Option<Box<(u64, QueuedSend)>>),
    Held(String),
    Retry(String),
}

impl FirstToDrain {
    pub(super) fn submission(&self) -> Option<&str> {
        match self {
            Self::Ready(id, _) | Self::Held(id) | Self::Retry(id) => Some(id),
            Self::Empty => None,
        }
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(super) fn runs_selected_turns(&self) -> bool {
        crate::registry::selected_turn_enabled()
            || self
                .registry
                .as_ref()
                .is_some_and(|registry| registry.runs_selected_turns())
    }

    pub(super) fn reads_selected_turns(&self) -> bool {
        self.session
            .head()
            .features
            .iter()
            .any(|name| name == SELECTED_TURN_FEATURE)
    }

    pub(super) fn reads_refusal_mode(&self) -> bool {
        self.session
            .head()
            .features
            .iter()
            .any(|name| name == PREPAID_REFUSAL_FEATURE)
    }

    pub(super) fn checks_queued_originals(&self) -> bool {
        self.reads_selected_turns() || self.reads_refusal_mode()
    }

    pub(super) async fn current_queued_records(
        &self,
        submission_id: &str,
    ) -> Result<Vec<(u64, Record)>, PartReadError> {
        let mut records = self
            .session
            .find_id(IdKind::SubmissionId, submission_id)
            .await
            .map_err(|error| PartReadError::session(&error))?;
        let current = Record::current_queued_records(&records, submission_id).len();
        records.drain(..records.len() - current);
        Ok(records)
    }

    pub(super) async fn pending_original(&self, pending: &Pending) -> PendingOriginal {
        self.classify_original(pending, true).await
    }

    pub(super) async fn supersedable_original(&self, pending: &Pending) -> PendingOriginal {
        self.classify_original(pending, false).await
    }

    async fn classify_original(&self, pending: &Pending, block_mode: bool) -> PendingOriginal {
        if pending.selected_turn == Some(true) {
            return PendingOriginal::Held;
        }
        let selected = self.reads_selected_turns();
        let folded_mode = block_mode && marked_send(pending);
        if folded_mode && (!selected || broca_session_loop::inert::starts_a_run(pending)) {
            return PendingOriginal::Marked;
        }
        if !selected && !self.reads_refusal_mode() {
            return PendingOriginal::Legacy;
        }
        if self.queued_original_retry_suppressed(&pending.submission_id) {
            return if folded_mode {
                PendingOriginal::Marked
            } else {
                PendingOriginal::Retry
            };
        }
        let id = &pending.submission_id;
        match Box::pin(self.session.find_id(IdKind::SubmissionId, id)).await {
            Ok(mut records) => {
                let current = Record::current_queued_records(&records, id);
                let Some((_, send)) = current_send(current, pending.spend_retry.is_some()) else {
                    return if folded_mode {
                        PendingOriginal::Marked
                    } else if selected {
                        PendingOriginal::Held
                    } else {
                        PendingOriginal::Unreadable(super::queued::missing_queued_record(id))
                    };
                };
                if send.is_selected_turn() {
                    return PendingOriginal::Held;
                }
                if folded_mode || (block_mode && blocks_send(send.refuse_spend_limit)) {
                    return PendingOriginal::Marked;
                }
                if selected
                    || self
                        .session
                        .operations()
                        .exact_queued_records(&records, id)
                        .is_some()
                {
                    records.drain(..records.len() - current.len());
                    PendingOriginal::Ordinary(records)
                } else {
                    // This occurrence is ordinary; the original lookup keeps its legacy order.
                    PendingOriginal::Legacy
                }
            }
            Err(_) if folded_mode => PendingOriginal::Marked,
            Err(error) => match PartReadError::session(&error) {
                PartReadError::Transient(_) if selected => PendingOriginal::Retry,
                PartReadError::Damaged(_) if selected => PendingOriginal::Held,
                error => PendingOriginal::Unreadable(error),
            },
        }
    }
}

/// A guarded record takes precedence over ordinary duplicates. Selected-turn evidence comes
/// first so promotion can distinguish it from a spending-only hold. Otherwise a bound send
/// uses its first queued record and an unbound send its last one.
pub(super) fn current_send(records: &[(u64, Record)], bound: bool) -> Option<(u64, &QueuedSend)> {
    let mut ordinary = None;
    let mut marked = None;
    for (seq, record) in records {
        if let Record::QueuedSend(send) = record {
            if send.is_selected_turn() {
                return Some((*seq, send));
            }
            if send.refuse_spend_limit == Some(true) {
                marked.get_or_insert((*seq, send));
            }
            if !bound || ordinary.is_none() {
                ordinary = Some((*seq, send));
            }
        }
    }
    marked.or(ordinary)
}
