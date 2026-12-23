//! Finding the message that a send placed in a part, so that the same send isn't run twice when
//! its chat has gone on in another session.

use broca_protocol::caller::RunFinishReason;

use super::reader::Reader;
use super::{PageDirection, SentMessage};
use crate::backend::SessionBackend;
use crate::idindex::{self, IdKind};
use crate::imported_display::joined_sends;
use crate::record::Record;
use crate::session::{SessionError, StoredEntry};

/// How many messages after a record of the send are looked at. A run places its input right after
/// its start, and a steer or a queued send goes in at the next step, so its message comes after
/// at most the results of the calls that ran.
const PLACED_WITHIN: usize = 256;

impl<B: SessionBackend> Reader<'_, '_, B> {
    pub(super) async fn sent_message(
        &self,
        send_id: &str,
        client_message_id: &str,
    ) -> Result<Option<SentMessage>, SessionError> {
        let mut places = Vec::new();
        let mut submissions = Vec::new();
        self.place
            .visit_indexed(IdKind::SendId, send_id, |seq, kept, record| {
                if !kept || !idindex::names(record, IdKind::SendId, send_id) {
                    return Ok(());
                }
                match record {
                    Record::QueuedSend(queued) => submissions.push(queued.submission_id.clone()),
                    Record::RunStart(_) | Record::Steer(_) => places.push(seq),
                    _ => {}
                }
                Ok(())
            })
            .await?;
        for submission in submissions {
            self.place
                .visit_indexed(IdKind::SubmissionId, &submission, |seq, kept, record| {
                    let places_it = matches!(record, Record::RunStart(_) | Record::Delivery(_));
                    if kept
                        && places_it
                        && idindex::names(record, IdKind::SubmissionId, &submission)
                    {
                        places.push(seq);
                    }
                    Ok(())
                })
                .await?;
        }
        places.sort_unstable();
        places.dedup();
        for seq in places {
            if let Some(entry) = self.placed_after(seq, client_message_id).await? {
                let ended = self.end_of(&entry).await?;
                return Ok(Some(SentMessage { entry, ended }));
            }
        }
        Ok(None)
    }

    /// The first message with `client_message_id` that a record after `seq` placed.
    async fn placed_after(
        &self,
        seq: u64,
        client_message_id: &str,
    ) -> Result<Option<StoredEntry>, SessionError> {
        let before = self.range().block_before(seq).await?;
        let from = before.map_or(0, |block| block.first);
        let entries = self
            .entries(from, PageDirection::Forward, PLACED_WITHIN)
            .await?;
        Ok(entries.into_iter().find(|entry| {
            let facts = entry.state.facts.as_ref();
            // A message can hold several sends, and names only one of them itself.
            facts.is_some_and(|facts| {
                facts.client_message_id.as_deref() == Some(client_message_id)
                    || joined_sends(facts)
                        .iter()
                        .any(|send| send.client_message_id.as_deref() == Some(client_message_id))
            })
        }))
    }

    /// How the run that placed `entry` ended, if its end is sealed too.
    async fn end_of(&self, entry: &StoredEntry) -> Result<Option<RunFinishReason>, SessionError> {
        let facts = entry.state.facts.as_ref();
        let Some(run_id) = facts.and_then(|facts| facts.run_id.as_deref()) else {
            return Ok(None);
        };
        let mut ended = None;
        self.place
            .visit_indexed(IdKind::RunId, run_id, |_, kept, record| {
                if let Record::RunEnd(end) = record {
                    if kept && end.run_id == run_id {
                        ended = Some(end.reason);
                    }
                }
                Ok(())
            })
            .await?;
        Ok(ended)
    }
}
