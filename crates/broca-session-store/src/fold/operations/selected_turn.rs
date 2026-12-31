use std::collections::HashSet;

use super::{FoldError, Operations};
use crate::codec::{DecodeError, DecodeErrorKind};
use crate::record::{PromoteOutcome, Record};

impl Record {
    /// Operations whose effect on a pending send is forbidden for selected turns.
    pub(crate) fn selected_turn_queue_target(&self) -> Option<&str> {
        match self {
            Self::QueuedSend(send) => Some(&send.submission_id),
            Self::DeliveryOrdered(order) => Some(&order.submission_id),
            Self::Delivery(delivery) => Some(&delivery.submission_id),
            Self::SendPromoted(promotion) if promotion.outcome == PromoteOutcome::Promoted => {
                promotion.submission_id.as_deref()
            }
            _ => None,
        }
    }

    pub(crate) fn selected_turn_queue_refusal(&self) -> FoldError {
        FoldError::SelectedTurnQueue(match self {
            Self::QueuedSend(_) => "a selected turn cannot share a pending submission id",
            Self::DeliveryOrdered(_) => "cannot order a pending selected turn for delivery",
            Self::Delivery(_) => "cannot deliver a pending selected turn into another run",
            Self::SendPromoted(_) => "cannot promote a pending selected turn",
            _ => unreachable!("a selected turn queue conflict must name the pending send"),
        })
    }
}

impl Operations {
    /// Only the queued occurrence being placed can give its run a selected-turn origin.
    pub fn is_pending_selected_turn(&self, submission_id: &str) -> bool {
        self.queue
            .iter()
            .any(|entry| entry.submission_id == submission_id && entry.selected_turn == Some(true))
    }

    pub(crate) fn validate_selected_turn_queue(&self) -> Result<(), DecodeError> {
        let invalid = |why| DecodeError::new("Operations.queue", DecodeErrorKind::BadValue(why));
        let mut marked = HashSet::new();
        for entry in self
            .queue
            .iter()
            .filter(|entry| entry.selected_turn.is_some())
        {
            entry.validate()?;
            if !marked.insert(entry.submission_id.as_str()) {
                return Err(invalid(
                    "a selected turn cannot share a pending submission id",
                ));
            }
        }
        if marked.is_empty() {
            return Ok(());
        }
        if self
            .ordered_next
            .as_deref()
            .is_some_and(|id| marked.contains(id))
        {
            return Err(invalid("cannot order a pending selected turn for delivery"));
        }
        if self.queue.iter().any(|entry| {
            entry.selected_turn.is_none() && marked.contains(entry.submission_id.as_str())
        }) {
            return Err(invalid(
                "a selected turn cannot share a pending submission id",
            ));
        }
        Ok(())
    }

    pub(crate) fn check_selected_turn_queue(&self, record: &Record) -> Result<(), FoldError> {
        let selected = match record {
            Record::QueuedSend(send) if send.has_selected_turn_evidence() => {
                send.validate().map_err(FoldError::InvalidSelectedTurn)?;
                if self.ordered_next.as_deref() == Some(&send.submission_id) {
                    return Err(FoldError::SelectedTurnQueue(
                        "a selected turn cannot have a delivery order",
                    ));
                }
                true
            }
            _ => false,
        };
        if let Some(id) = record.selected_turn_queue_target() {
            if self.queue.iter().any(|entry| {
                entry.submission_id == id && (selected || entry.selected_turn.is_some())
            }) {
                return Err(record.selected_turn_queue_refusal());
            }
        }
        Ok(())
    }
}
