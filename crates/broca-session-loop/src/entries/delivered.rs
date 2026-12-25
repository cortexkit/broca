//! Records which message each send that joins a running turn became, on the ledger record that
//! delivers it: a queued send's `Delivery`, and for a steer the `StepStart` that places it. The
//! send's receipt names that message (see `DeliveredMessage`).
//!
//! Every new delivery records its message here. A delivery recorded without it (by a build from
//! before deliveries recorded it, or an imported log) carries no `Delivery.message` and no steer
//! on its step's `StepStart.steers`, and its receipt names the run it joined. A receipt keeps the
//! form its record gave it.
//!
//! A message's id is known only once its batch is whole, so the batch is noted while it is built
//! and the ids are filled in at its end.

#[cfg(all(test, debug_assertions))]
#[path = "delivered_tests.rs"]
mod tests;

use broca_session_store::fold::conversation::Conversation;
use broca_session_store::fold::operations::Operations;
use broca_session_store::record::{DeliveredMessage, Placement, Record, SteerPlace};

/// What a batch places for the sends it delivers, so each delivery records the message it became.
pub(super) struct Delivering {
    /// The messages that came from a send, in the order they are placed.
    placed: Vec<PlacedSend>,
    /// For each delivery on a tool result, by its place in the batch: the ordinal of the message
    /// that holds the result, unless that message still waits for other results.
    rides: Vec<(usize, Option<u64>)>,
}

struct PlacedSend {
    ordinal: u64,
    /// The seq of the record that accepted the send into the run.
    accepted: Option<u64>,
    submission_id: Option<String>,
}

impl Delivering {
    pub(super) fn new() -> Self {
        Self {
            placed: Vec::new(),
            rides: Vec::new(),
        }
    }

    /// Notes that `record` placed the message `ordinal`.
    pub(super) fn message(&mut self, record: &Record, ordinal: u64) {
        let Record::Input(input) = record else {
            return;
        };
        if matches!(
            input.placement,
            Placement::Steer | Placement::Delivered | Placement::DeliveredTurnSystem
        ) {
            self.placed.push(PlacedSend {
                ordinal,
                accepted: input.receipt_seq,
                submission_id: input.submission_id.clone(),
            });
        }
    }

    /// Notes `record`, which goes in at `index`, if it delivers a send on a tool result.
    /// `counts` is the conversation with everything before it.
    pub(super) fn ride(&mut self, record: &Record, index: usize, counts: &Conversation) {
        if matches!(record, Record::Delivery(delivery) if delivery.tool_call_id.is_some()) {
            let stored = counts.open_tool_turn().is_none();
            self.rides.push((index, stored.then_some(counts.placed)));
        }
    }

    /// Fills the messages into the whole `batch`, using `operations` for the steers that wait.
    pub(super) fn fill(self, batch: &mut [Record], operations: &Operations) {
        // `restate_for_ride` has already written an `EntryFacts` for every stored ride's results
        // message into `batch` (even when an earlier batch placed it), and non-ride deliveries and
        // steers only name messages placed in `batch`, so `batch` alone suffices.
        let id_of = |batch: &[Record], ordinal: u64| {
            batch.iter().rev().find_map(|record| match record {
                Record::EntryFacts(facts) if facts.ordinal == ordinal => Some(facts.mid.clone()),
                _ => None,
            })
        };
        for (index, ordinal) in &self.rides {
            let mid = ordinal.and_then(|ordinal| id_of(batch, ordinal));
            let (before, from) = batch.split_at_mut(*index);
            let Some(Record::Delivery(delivery)) = from.first_mut() else {
                continue;
            };
            // The appended text goes in right before its delivery.
            let call_key = before.iter().rev().find_map(|record| match record {
                Record::ResultAppend(append)
                    if Some(&append.tool_call_id) == delivery.tool_call_id.as_ref()
                        && Some(&append.text) == delivery.appended_text.as_ref() =>
                {
                    append.ride.as_ref().map(|ride| ride.call_key.clone())
                }
                _ => None,
            });
            delivery.message = Some(DeliveredMessage { mid, call_key });
        }
        for index in 0..batch.len() {
            match &batch[index] {
                Record::Delivery(delivery) if delivery.tool_call_id.is_none() => {
                    let first = self.placed.iter().find(|placed| {
                        placed.submission_id.as_ref() == Some(&delivery.submission_id)
                    });
                    let mid = first.and_then(|placed| id_of(batch, placed.ordinal));
                    if let (Some(_), Record::Delivery(delivery)) = (&mid, &mut batch[index]) {
                        delivery.message = Some(DeliveredMessage {
                            mid,
                            call_key: None,
                        });
                    }
                }
                Record::StepStart(start) => {
                    let steers = operations
                        .run
                        .iter()
                        .filter(|run| run.run_id == start.run_id)
                        .flat_map(|run| &run.pending_steers)
                        .filter(|waiting| {
                            waiting.placement == Placement::Steer && !waiting.messages.is_empty()
                        })
                        .filter_map(|waiting| waiting.seq)
                        .map(|seq| {
                            let first = self
                                .placed
                                .iter()
                                .find(|placed| placed.accepted == Some(seq));
                            SteerPlace {
                                seq,
                                mid: first.and_then(|placed| id_of(batch, placed.ordinal)),
                            }
                        })
                        .collect();
                    if let Record::StepStart(start) = &mut batch[index] {
                        start.steers = steers;
                    }
                }
                _ => {}
            }
        }
    }
}
