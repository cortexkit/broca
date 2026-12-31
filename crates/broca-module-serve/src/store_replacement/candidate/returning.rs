use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::num::NonZeroU128;
use std::path::Path;

use broca_module::store_open::replacement::Prepared;
use broca_module::store_status::outgoing::Fingerprints;
use broca_session_store::backend::SessionAddr;

use super::super::evidence::return_record::{
    ReturnExchange, ReturnPhase, ReturnRecord, SettledCopy,
};
use super::super::evidence::{
    Evidence, ExchangeState, Receipt, SendCheckpointPredecessor, SendCheckpointSeal,
};
use super::super::intent::{floors, sync, verify_floors};
use super::super::{CheckError, CheckResult, KeyRequirements, StateRootLock};
use super::checkpoint::{Checkpoint, CheckpointDigests, CheckpointSide};
use super::{outgoing, HistoryExchange, PreparationKeys, BAD_INPUT, DAMAGED, STOPPED};

mod inventory;
mod settled;
mod sources;
mod workspace;

use inventory::Inventories;
use settled::Settled;
use sources::ReturnSources;
use workspace::Workspace;

#[cfg(test)]
tokio::task_local! {
    pub(in crate::store_replacement) static PAUSE_AFTER_PREPARE: std::sync::Arc<tokio::sync::Notify>;
}

/// A checked preparation tied to the original state-root lock, not authority to install it.
pub struct PreparedReturn<'lock> {
    checked: CheckedReturn<'lock>,
    batches: BTreeMap<SessionAddr, Fingerprints>,
    exchange: Option<NonZeroU128>,
}

impl<'lock> PreparedReturn<'lock> {
    pub fn receipt(&self) -> &Receipt {
        self.checked.sources.staged().receipt()
    }

    /// One batch per published outgoing chat, in address order, including empty batches.
    /// This covers the send ledger, not the transcript. A missing batch is never evidence
    /// that a chat had no sends.
    pub fn outgoing_batches(&self) -> &BTreeMap<SessionAddr, Fingerprints> {
        &self.batches
    }

    /// Stage a pending send checkpoint, not permission to exchange. Supply the authoritative
    /// predecessor explicitly. Use a new exchange identity for a changed attempt (for example,
    /// a rebuilt settled copy with a different digest); reuse cannot be detected if the previous
    /// attempt left only a temporary file.
    pub fn stage_checkpoint(
        self,
        exchange: NonZeroU128,
        predecessor: SendCheckpointPredecessor<'_>,
    ) -> CheckResult<StagedReturnCheckpoint<'lock>> {
        let Self {
            checked,
            batches,
            exchange: settled_for,
        } = self;
        if settled_for.is_some_and(|id| id != exchange) {
            return Err(DAMAGED);
        }
        let staged = checked.sources.staged();
        let seal = Checkpoint {
            side: CheckpointSide::Undo(checked.lock),
            binding: staged.binding(),
            outgoing: Some(&checked.inventories.outgoing),
        }
        .stage(batches, exchange, predecessor, || {
            checked.recheck()?;
            Ok(CheckpointDigests {
                outgoing: Some(staged.live().1.to_owned()),
                candidate: checked
                    .settled
                    .as_ref()
                    .map(|copy| copy.digest().to_owned()),
            })
        })?;
        Ok(StagedReturnCheckpoint { checked, seal })
    }

    /// Sorted outgoing addresses with a directory under `heads/` but no published head.
    pub fn headless_outgoing(&self) -> &[SessionAddr] {
        self.checked
            .inventories
            .outgoing
            .headless
            .as_deref()
            .unwrap_or(&[])
    }

    /// Path to the private durable class, present only when there was an original to return.
    /// Dropping this preparation relinquishes and normally removes its workspace.
    pub fn working_path(&self) -> Option<&Path> {
        self.checked.settled.as_ref().map(Settled::path)
    }

    pub fn prepared(&self) -> Option<&Prepared> {
        self.checked.settled.as_ref().map(Settled::prepared)
    }

    pub fn final_digest(&self) -> Option<&str> {
        self.checked.settled.as_ref().map(Settled::digest)
    }

    pub fn recheck(&self) -> CheckResult<()> {
        self.checked.recheck()
    }
}

/// A checked Undo and its pending checkpoint, held under the preparation's lock.
pub struct StagedReturnCheckpoint<'lock> {
    checked: CheckedReturn<'lock>,
    seal: SendCheckpointSeal,
}

impl StagedReturnCheckpoint<'_> {
    pub fn seal(&self) -> &SendCheckpointSeal {
        &self.seal
    }

    pub fn recheck(&self) -> CheckResult<()> {
        self.checked.recheck()
    }

    pub(in crate::store_replacement) fn commit(
        mut self,
        evidence: &Evidence<'_>,
        record: &ReturnRecord,
    ) -> CheckResult<ReturnRecord> {
        let forward = record.intent()?;
        let settled = self.checked.settled.as_ref();
        #[cfg(test)]
        super::super::transaction_tests::at("before return floors")?;
        let floors = floors::raise_for_return(
            evidence.root(),
            &forward.floors,
            settled.map(|copy| (copy.workspace(), &copy.prepared().required_features)),
        )?;
        #[cfg(test)]
        super::super::transaction_tests::at("return floors raised")?;
        let settled = settled
            .map(|copy| {
                sync::tree(copy.path(), &mut |_| Ok(()))?;
                sync::directory(copy.workspace())?;
                Ok::<_, CheckError>(SettledCopy {
                    folder: copy
                        .workspace()
                        .file_name()
                        .and_then(|name| name.to_str())
                        .ok_or(DAMAGED)?
                        .to_owned(),
                    digest: copy.digest().to_owned(),
                })
            })
            .transpose()?;
        sync::directory(&evidence.private_dir())?;
        sync::directory(evidence.root())?;
        #[cfg(test)]
        super::super::transaction_tests::at("return settled copy synced")?;
        self.recheck()?;
        verify_floors(evidence, &floors)?;
        let next = ReturnRecord {
            phase: ReturnPhase::Exchanging(ReturnExchange {
                seal: self.seal,
                settled,
                floors,
            }),
            ..record.clone()
        };
        // Publication can fail after the record rename. From that point the
        // record, rather than a preparation handle, owns the copy.
        if let Some(copy) = &mut self.checked.settled {
            copy.retain();
        }
        evidence.publish_return(Some(record), &next)?;
        Ok(next)
    }
}

struct CheckedReturn<'lock> {
    lock: &'lock StateRootLock,
    sources: ReturnSources<'lock>,
    inventories: Inventories,
    settled: Option<Settled>,
}

impl CheckedReturn<'_> {
    fn recheck(&self) -> CheckResult<()> {
        recheck_sources(self.lock, &self.sources, &self.inventories)?;
        if let Some(settled) = &self.settled {
            settled.recheck()?;
        }
        Ok(())
    }
}

/// Check local staged evidence without consulting the service. If no return is staged, neither
/// callback runs. The key callback must supply every known grant, even keys it could not load;
/// opening a head with one alternative does not establish that its setup is readable.
/// Report one unit per outgoing chat after the entire read. If there is an original, report
/// again after copying it and after settling the copy. No store handles remain open at a report;
/// no progress is reported inside a phase. A callback failure abandons the preparation.
pub async fn prepare_return_exchange<'lock, K>(
    lock: &'lock StateRootLock,
    exchange: NonZeroU128,
    at_ms: u64,
    keys: impl FnOnce(KeyRequirements) -> K,
    worked: impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<Option<PreparedReturn<'lock>>>
where
    K: Future<Output = io::Result<PreparationKeys>>,
{
    prepare(lock, Some(exchange), at_ms, keys, worked).await
}

/// Prepare without assigning an exchange ID for tests that exercise the send-checkpoint writer
/// independently of the history update.
#[cfg(test)]
pub async fn prepare_return<'lock, K>(
    lock: &'lock StateRootLock,
    at_ms: u64,
    keys: impl FnOnce(KeyRequirements) -> K,
    worked: impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<Option<PreparedReturn<'lock>>>
where
    K: Future<Output = io::Result<PreparationKeys>>,
{
    prepare(lock, None, at_ms, keys, worked).await
}

async fn prepare<'lock, K>(
    lock: &'lock StateRootLock,
    exchange: Option<NonZeroU128>,
    at_ms: u64,
    keys: impl FnOnce(KeyRequirements) -> K,
    mut worked: impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<Option<PreparedReturn<'lock>>>
where
    K: Future<Output = io::Result<PreparationKeys>>,
{
    let Some(sources) = ReturnSources::read(lock)? else {
        return Ok(None);
    };
    let (inventories, requirements) = Inventories::read(sources.staged())?;
    let keys = keys(requirements).await?;
    recheck_sources(lock, &sources, &inventories)?;
    inventories.check_keys(sources.staged(), &keys)?;
    let staged = sources.staged();
    let (ExchangeState::Complete(forward) | ExchangeState::Exchanging(forward)) =
        &staged.receipt().exchange
    else {
        return Err(DAMAGED);
    };
    let outgoing = outgoing::read(
        staged.live().0,
        &inventories.outgoing,
        &keys,
        |addr, residence| {
            crate::store_replacement::closed::same_closure(
                &forward.closed_at_place,
                &addr.0,
                residence,
            )
        },
    )
    .await?;
    let mut report = |units| {
        worked(units).map_err(|_| STOPPED)?;
        recheck_sources(lock, &sources, &inventories)
    };
    report(outgoing.batches.len() as u64)?;
    let settled = if let Some((_, digest)) = sources.staged().original() {
        let heads = inventories.original.as_ref().ok_or(DAMAGED)?;
        let mut copied = 0;
        let work = Workspace::copy(&sources, |n| count(&mut copied, n))?;
        report(copied)?;
        let mut settled = 0;
        let state_root = lock.path().parent().ok_or(DAMAGED)?;
        let history = exchange.map(|id| settled::ReturnHistory {
            exchange: HistoryExchange {
                id,
                leaving: &outgoing.versions,
            },
            state_root,
        });
        let output = Settled::build(work, digest, heads, &keys, at_ms, history, |n| {
            count(&mut settled, n)
        })
        .await?;
        report(settled)?;
        output.recheck()?;
        Some(output)
    } else {
        None
    };
    Ok(Some(PreparedReturn {
        checked: CheckedReturn {
            lock,
            sources,
            inventories,
            settled,
        },
        batches: outgoing.batches,
        exchange,
    }))
}

fn count(total: &mut u64, units: u64) -> CheckResult<()> {
    *total = total.checked_add(units).ok_or(STOPPED)?;
    Ok(())
}

fn local_damage(error: CheckError) -> CheckError {
    if error == BAD_INPUT {
        DAMAGED
    } else {
        error
    }
}

fn recheck_sources(
    lock: &StateRootLock,
    sources: &ReturnSources<'_>,
    inventories: &Inventories,
) -> CheckResult<()> {
    sources.recheck(lock)?;
    inventories.recheck(sources.staged())
}
