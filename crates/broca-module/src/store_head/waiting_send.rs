use super::{Session, SessionBackend, StoreHeadError};
use crate::store_send_waits::{recorded_order_can_join, ActiveWait, PendingWaits, WaitContext};
use broca_session_store::{idindex::IdKind, record::Record, session::SessionError};
use cortexkit_role_llm_runner::wait_for_account::WaitingSend;

pub(super) async fn project<B: SessionBackend>(
    session: &Session<B>,
) -> Result<Option<Box<WaitingSend>>, StoreHeadError> {
    let operations = session.operations.as_ref();
    let context = WaitContext::from(operations);
    if context.hold.is_some_and(|hold| hold.on) {
        return Ok(None);
    }

    for (index, pending) in operations.queue.iter().enumerate() {
        let Some(key) = pending.send_id.as_deref().filter(|key| !key.is_empty()) else {
            continue;
        };
        let facts = PendingWaits::from(pending);
        if facts.account_wait.is_none() {
            continue;
        }
        let id = pending.submission_id.as_str();
        let records = if context.needs_order(&facts) {
            Some(named(session, id).await?)
        } else {
            None
        };
        let joins = match &records {
            Some(records) => recorded_order_can_join(records, id).map_err(damaged)?,
            None => false,
        };
        let Some(wait @ ActiveWait::Account(account)) = context.active_wait(&facts, joins, None)
        else {
            continue;
        };
        if key == id {
            let records = match records {
                Some(records) => records,
                None => named(session, id).await?,
            };
            // A terminal record removes all entries with that submission id. Of the sends
            // queued since, match the entry's place among sends of the same interrupt priority.
            let rank = operations.queue.iter().take(index).filter(|earlier| {
                earlier.submission_id == id && earlier.interrupts() == pending.interrupts()
            });
            if !has_real_key(&records, pending.interrupts(), rank.count(), key)? {
                continue;
            }
        }
        // Keep the recorded next time in the projection. Serving the head filters it without
        // reconsidering which send is first, whether or not the projection came from cache.
        return Ok(Some(Box::new(WaitingSend::new(
            key,
            account.since_ms,
            wait.into_awaits(0),
        ))));
    }
    Ok(None)
}

async fn named<B: SessionBackend>(
    session: &Session<B>,
    id: &str,
) -> Result<Vec<(u64, Record)>, StoreHeadError> {
    session
        .find_id(IdKind::SubmissionId, id)
        .await
        .map_err(StoreHeadError::Session)
}

fn has_real_key(
    records: &[(u64, Record)],
    interrupt: bool,
    rank: usize,
    key: &str,
) -> Result<bool, StoreHeadError> {
    let replaced = records.iter().rposition(|(_, record)| {
        matches!(record, Record::RunStart(start) if start.submission_id.as_deref() == Some(key))
            || matches!(
                record,
                Record::Delivery(_) | Record::Retraction(_) | Record::SendEnded(_)
            )
    });
    let queued = records[replaced.map_or(0, |index| index + 1)..]
        .iter()
        .filter_map(|(_, record)| match record {
            Record::QueuedSend(send)
                if (send.delivery.as_deref() == Some("interrupt")) == interrupt =>
            {
                Some(send)
            }
            _ => None,
        })
        .nth(rank)
        .ok_or_else(|| damaged(format!("the queued send {key} has no queued record")))?;
    Ok(queued.send_id.as_deref() == Some(key) && queued.wait_for_account == Some(true))
}

fn damaged(error: String) -> StoreHeadError {
    StoreHeadError::Session(SessionError::Fold(error))
}

pub(super) fn refresh(reply: &mut broca_wire::HeadResponse, now_ms: u64) {
    if let Some(waiting) = &mut reply.waiting_send {
        waiting.awaits.next_ms = waiting.awaits.next_ms.filter(|&next| next > now_ms);
    }
}
