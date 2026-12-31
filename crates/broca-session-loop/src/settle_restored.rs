use broca_protocol::error::ProviderError;
use broca_session_store::backend::SessionBackend;
use broca_session_store::record::{Record, RestoreBoundary, SendEnded};
use broca_session_store::session::Session;

use crate::run::{append_end, open_run_facts, restored_end};
use crate::{LoopError, Parts, Writer};

const ENDED_SEND_BATCH_SIZE: usize = 256;
const RESTORED_FROM_BACKUP: &str = "restored_from_backup";

/// Settles pending work from a restored chat without starting or resuming it.
///
/// The caller must hold an authenticated, isolated writer on a local writable chat. Check
/// placement and fences first: never pass a moved, released or archived session, a sealed part
/// opened only for validation, or a session whose move is being installed. This helper does not
/// check those preconditions.
///
/// If another runner was taking over this chat, keep this copy frozen until the
/// coordinator that started the transfer confirms which copy to use.
/// `parts` must supply the restored run's actual setup parts. `at_ms` is the time of restore.
/// After an append error, reopen before retrying: earlier batches may already be durable.
pub async fn settle_restored<B: SessionBackend>(
    session: &mut Session<B>,
    parts: &dyn Parts,
    at_ms: u64,
) -> Result<(), LoopError> {
    let operations = session.operations();
    // Read the setup that supplies the close-out's transcript metadata before changing even
    // the queue. An unreadable part must not leave the chat partly settled.
    let unfinished = match operations.run.as_ref().filter(|run| run.finished.is_none()) {
        Some(run) => {
            let facts = open_run_facts(session, parts).await?;
            let error: ProviderError = serde_json::from_value(serde_json::json!({
                "class": "permanent",
                "provider_code": RESTORED_FROM_BACKUP,
                "message": "This turn was in progress when the backup was made. Some actions may already have run.",
            }))
            .expect("the error of a restored turn decodes");
            let records = restored_end(session, parts, at_ms, error).await?;
            Some((run.run_id.clone(), facts, records))
        }
        None => None,
    };

    while !session.operations().queue.is_empty() {
        let records: Vec<_> = session
            .operations()
            .queue
            .iter()
            .take(ENDED_SEND_BATCH_SIZE)
            .map(|pending| {
                // It may have run after the backup was made, so its sender must not read that it
                // was withdrawn. The repair of a damaged log ends a waiting send the same way.
                Record::SendEnded(SendEnded {
                    submission_id: pending.submission_id.clone(),
                    reason: Some(serde_json::json!({
                        "code": "delivery_unknown",
                        "cause": RESTORED_FROM_BACKUP,
                    })),
                })
            })
            .collect();
        session.append(&records, true).await?;
    }

    if let Some((run_id, facts, records)) = unfinished {
        append_end(&mut facts.placed(session), &run_id, records).await?;
    }

    session
        .append(&[Record::RestoreBoundary(RestoreBoundary { at_ms })], true)
        .await?;
    Ok(())
}
