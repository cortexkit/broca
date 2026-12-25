//! The receipt of a send that joined a running turn: `as: "step"`, with the stored message in
//! `ref` when its delivery recorded one.
//!
//! A step's `ref` has two forms, decided once by the record that delivered the send: the stored
//! message's `mid` when the delivery recorded its message (`Delivery.message`, or the steer's
//! `SteerPlace.mid` in `StepStart.steers`), and the id of the run it joined when the delivery
//! recorded no message. Neither is ever worked out anew, so the answer stays the same after a
//! restart, a seal, an undo that takes the message away, or an upgrade.

use broca_session_store::record::Delivery;
use cortexkit_role_llm_runner::send::{delivered_as, Delivered};

use super::*;

/// The receipt of a delivery that recorded no message, into the run `run_id`.
pub(super) fn names_the_run(run_id: &RunId) -> Delivered {
    Delivered::new(delivered_as::STEP).with_ref(run_id.0.clone())
}

impl<B: SessionBackend> SendLookup<'_, '_, B> {
    /// The receipt of the queued send minted from `run`, from the message its delivery recorded.
    /// `None` when it recorded none.
    ///
    /// For text that rode on a tool result it names the call as well. While the message holding
    /// that result isn't stored, it names only the call.
    pub(super) async fn message_receipt(
        &self,
        run: &RunId,
    ) -> Result<Option<Delivered>, StatusError> {
        let recorded = self.recorded_receipt(run).await?;
        Ok(recorded.map(|(receipt, _)| receipt))
    }

    /// [`Self::message_receipt`], with whether it stands whatever the session writes next: it
    /// doesn't while the message holding the result may yet be stored.
    pub(super) async fn recorded_receipt(
        &self,
        run: &RunId,
    ) -> Result<Option<(Delivered, bool)>, StatusError> {
        let submission = format!("sub-{}", run.0);
        let records = self.submission(run).await?.into_iter();
        let mut deliveries = records.filter_map(|(seq, record)| match record {
            Record::Delivery(delivery) if delivery.submission_id == submission => {
                Some((seq, delivery))
            }
            _ => None,
        });
        let Some((seq, delivery)) = deliveries.next() else {
            return Ok(None);
        };
        let Some(message) = delivery.message.clone() else {
            return Ok(None);
        };
        let mut delivered = Delivered::new(delivered_as::STEP);
        let (mid, stands) = match message.mid {
            Some(mid) => (Some(mid), true),
            None => self.results_since(seq, &delivery).await?,
        };
        if let Some(mid) = mid {
            delivered = delivered.with_ref(mid);
        }
        if let Some(key) = message.call_key {
            delivered = delivered.with_call_key(key);
        }
        Ok(Some((delivered, stands)))
    }

    /// The id of the message holding the result that `delivery`, recorded at `seq`, rode on, once
    /// that message is stored, and whether that answer stands. The start of the call's batch
    /// announced its id.
    async fn results_since(
        &self,
        seq: u64,
        delivery: &Delivery,
    ) -> Result<(Option<String>, bool), StatusError> {
        let Some(call) = &delivery.tool_call_id else {
            return Ok((None, true));
        };
        let step = self.step_through(seq).await?;
        let announced = step.iter().rev().find_map(|(_, record)| match record {
            Record::BatchStart(batch) if batch.planned.contains(call) => batch.mid.clone(),
            _ => None,
        });
        let Some(announced) = announced else {
            return Ok((None, true));
        };
        let end = self.source.next_seq();
        let mut first = seq + 1;
        while first < end {
            let last = first.saturating_add(STEP_SPAN).min(end - 1);
            for (_, record) in self.source.records_between(first, last, false).await? {
                match record {
                    Record::EntryFacts(facts) if facts.mid == announced => {
                        return Ok((Some(announced), true));
                    }
                    // A batch's results are stored before the model is asked again.
                    Record::StepStart(_) | Record::RunStart(_) => return Ok((None, true)),
                    _ => {}
                }
            }
            first = last + 1;
        }
        Ok((None, false))
    }

    /// Where the steer at `seq`, which joined `joined`, was delivered: the first model step after
    /// it that placed it, in the run it joined (`step`) or a later one (`turn`). `None` while no
    /// step has.
    ///
    /// A step that doesn't list the steer is one that recorded no messages. Its receipt was given
    /// at that step, so it names the run even if a later step lists the steer.
    pub(super) async fn steer_delivery(
        &self,
        seq: u64,
        joined: &RunId,
    ) -> Result<Option<Delivered>, StatusError> {
        let end = self.source.next_seq();
        let mut first = seq + 1;
        while first < end {
            let last = first.saturating_add(STEP_SPAN).min(end - 1);
            for (_, record) in self.source.records_between(first, last, false).await? {
                let Record::StepStart(step) = record else {
                    continue;
                };
                if step.run_id != joined.0 {
                    return Ok(Some(
                        Delivered::new(delivered_as::TURN).with_ref(step.run_id),
                    ));
                }
                match step.steers.into_iter().find(|steer| steer.seq == seq) {
                    None => return Ok(Some(names_the_run(joined))),
                    Some(place) => {
                        if let Some(mid) = place.mid {
                            return Ok(Some(Delivered::new(delivered_as::STEP).with_ref(mid)));
                        }
                    }
                }
            }
            first = last + 1;
        }
        Ok(None)
    }
}
