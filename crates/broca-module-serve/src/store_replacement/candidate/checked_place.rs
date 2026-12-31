use std::collections::BTreeMap;
use std::fs::Metadata;
use std::future::Future;
use std::io;
use std::num::NonZeroU128;
use std::path::{Path, PathBuf};

use broca_module::store_status::outgoing::Fingerprints;
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::SessionAddr;
use cortexkit_restore::folder::{FolderError, Handoff, Restored};

use super::super::checks::{checked_type, IncomingHeads};
use super::super::evidence::{SendCheckpointPredecessor, SendCheckpointSeal};
use super::super::paths;
use super::super::place::STAGE_DIR;
use super::checkpoint::{Checkpoint, CheckpointDigests, CheckpointSide};
use super::{
    check_original, check_placed, digest_tree, outgoing, verify_stage, Candidate, CandidateBuilder,
    CheckResult, Evidence, FileList, HistoryExchange, Journal, KeyRequirements, PreparationKeys,
    SourceDigests, StateRootLock, TreeKind, DAMAGED, STOPPED,
};

/// A checked Place candidate and the outgoing send batches read under its lock, not authority to
/// install the candidate.
pub struct PreparedPlace<'lock> {
    checked: CheckedCandidate<'lock>,
    batches: BTreeMap<SessionAddr, Fingerprints>,
    exchange: Option<NonZeroU128>,
}

impl<'lock> PreparedPlace<'lock> {
    pub fn candidate(&self) -> &Candidate {
        &self.checked.candidate
    }

    /// One batch per published outgoing chat, in address order, including empty batches.
    pub fn outgoing_batches(&self) -> &BTreeMap<SessionAddr, Fingerprints> {
        &self.batches
    }

    /// Sorted outgoing addresses with a directory under `heads/` but no published head.
    pub fn headless_outgoing(&self) -> &[SessionAddr] {
        self.checked
            .outgoing()
            .and_then(|heads| heads.headless.as_deref())
            .unwrap_or(&[])
    }

    pub fn recheck(&self) -> CheckResult<()> {
        self.checked.recheck().map(|_| ())
    }

    /// Stage a pending send checkpoint, not permission to exchange. Supply the authoritative
    /// predecessor explicitly. Use a new exchange identity for a changed attempt (for example,
    /// a rebuilt candidate with a different digest); reuse cannot be detected if the previous
    /// attempt left only a temporary file.
    pub fn stage_checkpoint(
        self,
        exchange: NonZeroU128,
        predecessor: SendCheckpointPredecessor<'_>,
    ) -> CheckResult<StagedPlaceCheckpoint<'lock>> {
        let Self {
            checked,
            batches,
            exchange: settled_for,
        } = self;
        if settled_for.is_some_and(|id| id != exchange) {
            return Err(DAMAGED);
        }
        let seal = Checkpoint {
            side: CheckpointSide::Place(checked.sources.evidence),
            binding: &checked.sources.journal.binding,
            outgoing: checked.outgoing(),
        }
        .stage(batches, exchange, predecessor, || {
            let digests = checked.recheck()?;
            Ok(CheckpointDigests {
                outgoing: digests.old_digest,
                candidate: Some(digests.candidate_digest),
            })
        })?;
        Ok(StagedPlaceCheckpoint { checked, seal })
    }
}

/// A checked Place candidate and its pending checkpoint, held under the preparation's lock.
pub struct StagedPlaceCheckpoint<'lock> {
    checked: CheckedCandidate<'lock>,
    seal: SendCheckpointSeal,
}

impl StagedPlaceCheckpoint<'_> {
    pub fn seal(&self) -> &SendCheckpointSeal {
        &self.seal
    }

    pub fn candidate(&self) -> &Candidate {
        &self.checked.candidate
    }

    pub fn recheck(&self) -> CheckResult<()> {
        self.checked.recheck().map(|_| ())
    }
}

struct CheckedCandidate<'lock> {
    sources: PlaceSources<'lock>,
    candidate: Candidate,
}

impl CheckedCandidate<'_> {
    fn outgoing(&self) -> Option<&IncomingHeads> {
        self.sources
            .original
            .as_ref()
            .map(|original| &original.heads)
    }

    fn recheck(&self) -> CheckResult<SourceDigests> {
        self.sources.recheck()?;
        self.candidate.check_sources(|_| Ok(()))
    }
}

/// Prepare the forward candidate and read the class it would displace. The key callback receives
/// the combined per-head alternatives once. The additional progress report follows the outgoing
/// ledger read, after every view has closed; no progress callback runs during the source rechecks.
pub async fn prepare_place_exchange<'lock, K>(
    lock: &'lock StateRootLock,
    evidence: &'lock Evidence<'lock>,
    journal: &'lock Journal,
    exchange: NonZeroU128,
    at_ms: u64,
    keys: impl FnOnce(KeyRequirements) -> K,
    worked: impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<PreparedPlace<'lock>>
where
    K: Future<Output = io::Result<PreparationKeys>>,
{
    prepare_place(lock, evidence, journal, Some(exchange), at_ms, keys, worked).await
}

/// Prepare without assigning an exchange ID for tests that exercise the send-checkpoint writer
/// independently of the history update.
#[cfg(test)]
pub async fn prepare_checked_place<'lock, K>(
    lock: &'lock StateRootLock,
    evidence: &'lock Evidence<'lock>,
    journal: &'lock Journal,
    at_ms: u64,
    keys: impl FnOnce(KeyRequirements) -> K,
    worked: impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<PreparedPlace<'lock>>
where
    K: Future<Output = io::Result<PreparationKeys>>,
{
    prepare_place(lock, evidence, journal, None, at_ms, keys, worked).await
}

async fn prepare_place<'lock, K>(
    lock: &'lock StateRootLock,
    evidence: &'lock Evidence<'lock>,
    journal: &'lock Journal,
    exchange: Option<NonZeroU128>,
    at_ms: u64,
    keys: impl FnOnce(KeyRequirements) -> K,
    mut worked: impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<PreparedPlace<'lock>>
where
    K: Future<Output = io::Result<PreparationKeys>>,
{
    let mut worked = |amount| worked(amount).map_err(|_| STOPPED);
    let mut requirements = KeyRequirements::new();
    let sources = PlaceSources::read(lock, evidence, journal, &mut requirements)?;
    let mut builder = match CandidateBuilder::begin(lock, evidence, journal, &mut worked) {
        Ok(builder) => builder,
        Err(error) => {
            sources.recheck()?;
            return Err(error);
        }
    };
    requirements.extend(builder.take_requirements()?);
    let keys = keys(requirements).await?;
    sources.recheck()?;
    let outgoing = if let Some(original) = &sources.original {
        outgoing::check_keys(&sources.live, &original.heads, &keys)?;
        outgoing::read(&sources.live, &original.heads, &keys, |_, _| true).await?
    } else {
        outgoing::OutgoingRead::default()
    };
    worked(outgoing.batches.len() as u64)?;
    sources.recheck()?;

    let history = exchange.map(|id| HistoryExchange {
        id,
        leaving: &outgoing.versions,
    });
    let result = builder.finish(keys, at_ms, history, &mut worked).await;
    sources.recheck()?;
    let candidate = result?;
    candidate.check_sources(|_| Ok(()))?;
    Ok(PreparedPlace {
        checked: CheckedCandidate { sources, candidate },
        batches: outgoing.batches,
        exchange,
    })
}

struct PlaceSources<'lock> {
    lock: &'lock StateRootLock,
    evidence: &'lock Evidence<'lock>,
    journal: &'lock Journal,
    placement: PlacementIdentities,
    live: PathBuf,
    original: Option<Original>,
}

impl<'lock> PlaceSources<'lock> {
    fn read(
        lock: &'lock StateRootLock,
        evidence: &'lock Evidence<'lock>,
        journal: &'lock Journal,
        requirements: &mut KeyRequirements,
    ) -> CheckResult<Self> {
        check_placed(lock, evidence, journal)?;
        let live = StorageClass::Durable.store_root(evidence.root());
        let present = journal.binding.original_present;
        check_original(&live, present)?;
        let live_id = if present {
            paths::require_same_volume(evidence.root(), &live)?;
            Some(paths::identity(&live)?)
        } else {
            None
        };
        // Verify without reporting so an identity cannot first be recorded after a callback.
        let stage = verify_stage(evidence, journal, |_| Ok(()))?;
        check_restored_handoff(evidence.root(), &stage.handoff)?;
        let placement = PlacementIdentities::read(lock, evidence, &stage.entry)?;
        let original = live_id.map(|id| Original::read(&live, id, requirements));
        check_original(&live, present)?;
        let original = original.transpose()?;
        if let Some(original) = &original {
            original.check_identity(&live)?;
        }
        Ok(Self {
            lock,
            evidence,
            journal,
            placement,
            live,
            original,
        })
    }

    fn recheck(&self) -> CheckResult<()> {
        check_original(&self.live, self.original.is_some())?;
        check_placed(self.lock, self.evidence, self.journal)?;
        let stage = verify_stage(self.evidence, self.journal, |_| Ok(())).map_err(|_| DAMAGED)?;
        check_restored_handoff(self.evidence.root(), &stage.handoff)?;
        if PlacementIdentities::read(self.lock, self.evidence, &stage.entry)? != self.placement {
            return Err(DAMAGED);
        }
        if let Some(original) = &self.original {
            original.recheck(&self.live)?;
        } else {
            check_original(&self.live, false)?;
        }
        Ok(())
    }
}

fn check_restored_handoff(root: &Path, staged: &Handoff) -> CheckResult<()> {
    let restored = Restored::take(root)
        .map_err(|error| match error {
            FolderError::Io { .. } => STOPPED,
            _ => DAMAGED,
        })?
        .ok_or(DAMAGED)?;
    // Compare the decoded handoffs, including extras, rather than marker formatting or timestamp.
    let fields = |handoff: &Handoff| serde_json::to_value(handoff).map_err(|_| DAMAGED);
    if fields(staged)? != fields(&restored.handoff)? {
        return Err(DAMAGED);
    }
    Ok(())
}

type Identity = (u64, u64);

#[derive(PartialEq, Eq)]
struct PlacementIdentities {
    root: Identity,
    lock: Identity,
    private: Identity,
    stage: Identity,
    entry: Identity,
}

impl PlacementIdentities {
    fn read(lock: &StateRootLock, evidence: &Evidence<'_>, entry: &Path) -> CheckResult<Self> {
        let root = paths::identity(evidence.root())?;
        if !checked_type(lock.path(), Metadata::is_file, DAMAGED)? {
            return Err(DAMAGED);
        }
        let private = evidence.private_dir();
        let stage = private.join(STAGE_DIR);
        let ids = Self {
            root,
            lock: paths::identity(lock.path())?,
            private: paths::identity(&private)?,
            stage: paths::identity(&stage)?,
            entry: paths::identity(entry)?,
        };
        if [ids.lock, ids.private, ids.stage, ids.entry]
            .iter()
            .any(|id| id.0 != root.0)
        {
            return Err(paths::UNSAFE_PATH);
        }
        Ok(ids)
    }
}

struct Original {
    id: Identity,
    files: FileList,
    heads: IncomingHeads,
}

impl Original {
    fn read(live: &Path, id: Identity, requirements: &mut KeyRequirements) -> CheckResult<Self> {
        let files = digest_tree(live, TreeKind::Class, |_| Ok(()))?.files;
        let heads = outgoing::inventory(live, requirements)?;
        Ok(Self { id, files, heads })
    }

    fn check_identity(&self, live: &Path) -> CheckResult<()> {
        let current = paths::identity(live);
        check_original(live, true)?;
        if current? != self.id {
            return Err(STOPPED);
        }
        Ok(())
    }

    fn recheck(&self, live: &Path) -> CheckResult<()> {
        self.check_identity(live)?;
        let current = Self::read(live, self.id, &mut KeyRequirements::new());
        self.check_identity(live)?;
        let current = current.map_err(|_| STOPPED)?;
        if current.files != self.files {
            return Err(STOPPED);
        }
        outgoing::recheck_inventory(&self.heads, &current.heads, STOPPED)
    }
}
