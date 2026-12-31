//! Finish an Undo using only the transaction's local evidence.

use broca_session_store::durable::sync_dir;

use super::super::candidate::prepare_return_exchange;
use super::super::evidence::kept_return::{self, KeptReturn};
use super::super::evidence::return_record::{ReturnExchange, ReturnPhase, ReturnRecord};
use super::super::evidence::SendCheckpointDirection;
use super::super::intent::verify_floors;
use super::super::paths::mount::Mount;
use super::super::undo::cleanup::remove_return_evidence;
use super::{
    draw_exchange_id, exchange, CheckResult, CheckedWriter, Evidence, Future, Path,
    PreparationKeys, ProjectionDirection, SendCheckpointPredecessor, StateRootLock, DAMAGED,
};

mod layout;

pub(super) async fn finish<K: Future<Output = std::io::Result<PreparationKeys>>>(
    lock: &StateRootLock,
    evidence: &Evidence<'_>,
    mut record: ReturnRecord,
    at_ms: u64,
    keys: impl FnOnce(super::super::KeyRequirements) -> K,
    project: impl AsyncFnOnce(
        &Path,
        CheckedWriter<'_>,
        ProjectionDirection,
        &mut dyn FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<()>,
) -> CheckResult<()> {
    Mount::for_cleanup(evidence.root(), true)?.check(&evidence.private_dir())?;
    match record.phase {
        ReturnPhase::Preparing => return Err(DAMAGED),
        ReturnPhase::Staged => record = commit(lock, evidence, &record, at_ms, keys).await?,
        ReturnPhase::Exchanging(_) | ReturnPhase::Complete { .. } => (),
    }
    if let ReturnPhase::Exchanging(exchange) = &record.phase {
        let exchanged_at_ms = install(evidence, &record, exchange, at_ms, project).await?;
        let complete = ReturnRecord {
            phase: ReturnPhase::Complete {
                seal: exchange.seal.clone(),
                settled: exchange.settled.clone(),
                floors: exchange.floors.clone(),
                exchanged_at_ms,
            },
            ..record.clone()
        };
        evidence.publish_return(Some(&record), &complete)?;
        record = complete;
    }
    finish_return(evidence, &record)
}

fn finish_return(evidence: &Evidence<'_>, record: &ReturnRecord) -> CheckResult<()> {
    let ReturnPhase::Complete {
        seal,
        settled,
        exchanged_at_ms,
        ..
    } = &record.phase
    else {
        return Err(DAMAGED);
    };
    let sentinel = evidence.check_return_sentinel()?;
    // The complete record must be durable before cleanup can remove its predecessors.
    sync_dir(&evidence.private_dir())?;
    let endpoints = layout::Endpoints::new(evidence, seal, settled.as_ref());
    endpoints.keep_original(evidence, record, settled.as_ref(), sentinel)?;
    let binding = &record.receipt.binding;
    kept_return::publish(
        evidence.root(),
        &KeptReturn {
            run: binding.run.clone(),
            plan_sha256: binding.plan_sha256.clone(),
            exchange: seal.exchange(),
            exchanged_at_ms: *exchanged_at_ms,
        },
        sentinel,
    )?;
    remove_return_evidence(evidence, record, sentinel)
}

async fn commit<K: Future<Output = std::io::Result<PreparationKeys>>>(
    lock: &StateRootLock,
    evidence: &Evidence<'_>,
    record: &ReturnRecord,
    at_ms: u64,
    keys: impl FnOnce(super::super::KeyRequirements) -> K,
) -> CheckResult<ReturnRecord> {
    let forward = &record.intent()?.send_checkpoint;
    let pointer = evidence.read_send_pointer()?;
    let id = draw_exchange_id(
        pointer
            .iter()
            .map(|pointer| {
                (
                    pointer.exchange(),
                    pointer.seal().and_then(|seal| seal.previous_id()),
                )
            })
            .chain(std::iter::once((forward.exchange(), forward.previous_id()))),
    )?;
    #[cfg(test)]
    super::super::transaction_tests::at("return exchange ID drawn")?;
    let prepared = prepare_return_exchange(lock, id, at_ms, keys, |_| Ok(()))
        .await?
        .ok_or(DAMAGED)?;
    // The full retention pass cannot shorten this pointer during preparation: the
    // startup exchange holds the state lock and the sweeper is not running yet.
    let previous = match pointer.as_ref() {
        Some(pointer) if pointer.seal().is_none() && pointer.exchange() == forward.exchange() => {
            evidence.reopen_send_predecessor(pointer)
        }
        _ => evidence.reopen_send_checkpoint(forward),
    }
    .map_err(|_| DAMAGED)?;
    let staged = prepared.stage_checkpoint(id, SendCheckpointPredecessor::Previous(&previous))?;
    evidence.check_return_pointer(staged.seal(), forward)?;
    staged.commit(evidence, record)
}

async fn install(
    evidence: &Evidence<'_>,
    record: &ReturnRecord,
    pending: &ReturnExchange,
    at_ms: u64,
    project: impl AsyncFnOnce(
        &Path,
        CheckedWriter<'_>,
        ProjectionDirection,
        &mut dyn FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<()>,
) -> CheckResult<u64> {
    let forward = &record.intent()?.send_checkpoint;
    let endpoints = layout::Endpoints::new(evidence, &pending.seal, pending.settled.as_ref());
    let check = || {
        evidence.check_exchanging_return(record)?;
        verify_floors(evidence, &pending.floors)
    };
    let check_checkpoint = || {
        evidence.check_exchange_checkpoint(
            &record.receipt.binding,
            &pending.seal,
            SendCheckpointDirection::Undo,
            Some(&record.live_digest),
            pending.settled.as_ref().map(|copy| copy.digest.as_str()),
        )
    };
    check()?;
    // A visible record rename may have stopped before its parent sync.
    sync_dir(&evidence.private_dir())?;
    check_checkpoint()?;
    evidence.check_return_pointer(&pending.seal, forward)?;
    exchange::invalidate_part_names(evidence.root())?;
    endpoints.install(evidence, record, pending.settled.as_ref(), check)?;
    exchange::reconcile_return(evidence, record, project).await?;
    #[cfg(test)]
    super::super::transaction_tests::at("return projections reconciled")?;
    check()?;
    endpoints.check_installed(evidence, record, pending.settled.as_ref())?;
    check_checkpoint()?;
    let exchanged_at_ms = evidence.publish_return_pointer(&pending.seal, forward, at_ms)?;
    evidence.clean_return_checkpoints(&pending.seal, forward)?;
    #[cfg(test)]
    super::super::transaction_tests::at("return checkpoints cleaned")?;
    Ok(exchanged_at_ms)
}
