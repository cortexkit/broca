//! Commit a durable intent for the newly prepared candidate, without moving either class.

use std::path::Path;

use broca_records::session_storage::StorageClass;
use cortexkit_restore::answer::codes;

use super::candidate::Candidate;
use super::evidence::{
    digest_tree, validate_pair, Evidence, ExchangeIntent, ExchangeState, Journal, JournalPhase,
    Receipt, SendCheckpointSeal, TransactionBinding, TreeKind, UndoEvidence, UndoState,
};
use super::paths::{check_paths, real_dir, require_same_volume, UNSAFE_PATH};
use super::{CheckError, CheckResult};

pub(super) mod floors;
pub(super) mod sync;

#[cfg(test)]
mod tests;

pub use floors::{restore_floors, verify_floors};

const DAMAGED: CheckError = CheckError::Refused(codes::HERE_UNREADABLE);
const STOPPED: CheckError = CheckError::NotFinished;

/// A freshly committed intent whose candidate and old class passed the comparison
/// before any rename. It borrows the evidence and therefore the original held lock.
/// A resumed attempt must compare its actual layout instead of using this value.
pub struct ComparedIntent<'a, 'lock> {
    evidence: &'a Evidence<'lock>,
    journal: Box<Journal>,
}

impl<'a, 'lock> ComparedIntent<'a, 'lock> {
    /// Consume the comparison to enter exchange. The journal is in `Exchanging`.
    /// Exchange still owes the collision check, fresh Start confirmation and
    /// per-rename checks; this value is not a service confirmation.
    pub fn into_parts(self) -> (&'a Evidence<'lock>, Box<Journal>) {
        (self.evidence, self.journal)
    }
}

/// After a matching Start confirmation, sync both classes and verify the floors,
/// then make and compare the intent. The Start caller keeps the lock through exchange
/// and decides whether to write `restored-refused.json` on failure. This function never
/// renames a class.
pub fn record_intent<'a, 'lock>(
    evidence: &'a Evidence<'lock>,
    candidate: &Candidate,
    seal: &SendCheckpointSeal,
    mut worked: impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<ComparedIntent<'a, 'lock>> {
    let mut worked = |amount| worked(amount).map_err(|_| STOPPED);
    let mut journal = placed_journal(evidence)?;
    let mut receipt = placed_receipt(&checked_undo(evidence, &journal.binding)?, &journal)?;
    let ExchangeState::NotStarted { floors } = &receipt.exchange else {
        return Err(DAMAGED);
    };
    let mut required = candidate.prepared().required_features.clone();
    required.insert(broca_records::floor::RESTORE_SENDS_FEATURE.to_owned());
    let original_present = journal.binding.original_present;
    let live = StorageClass::Durable.store_root(evidence.root());
    let private = evidence.private_dir();
    if private.join(candidate.name()) != candidate.path()
        || !candidate.installed().iter().eq(journal
            .binding
            .addresses
            .iter()
            .filter(|addr| journal.binding.kept.binary_search(addr).is_err()))
    {
        return Err(DAMAGED);
    }
    require_same_volume(evidence.root(), &private)?;
    require_original(&live, original_present)?;
    if !real_dir(candidate.path())? {
        return Err(STOPPED);
    }
    require_same_volume(evidence.root(), candidate.path())?;
    sync::tree(candidate.path(), &mut worked)?;
    sync::directory(&private)?;
    require_original(&live, original_present)?;
    if original_present {
        require_same_volume(evidence.root(), &live)?;
        let synced = sync::tree(&live, &mut worked);
        require_original(&live, true)?;
        synced?;
    }
    // Sync the parent so an old class directory entry can't disappear or reappear after a crash.
    sync::directory(evidence.root())?;
    #[cfg(test)]
    super::transaction_tests::at("before place floors")?;
    let floors = floors::raise_and_read(evidence.root(), &required, floors.as_ref())?;
    #[cfg(test)]
    super::transaction_tests::at("place floors raised")?;

    let undo = checked_undo(evidence, &journal.binding)?;
    if placed_receipt(&undo, &journal)?.exchange != receipt.exchange {
        return Err(DAMAGED);
    }
    let digests = candidate.check_sources(&mut worked)?;
    require_original(&live, original_present)?;
    let intent = ExchangeIntent {
        candidate: candidate.name().to_owned(),
        candidate_digest: digests.candidate_digest,
        old_digest: digests.old_digest,
        closed_at_place: candidate.closed().to_vec(),
        moved_at_place: super::closed::marks(evidence.root(), |_| true)?,
        floors,
        send_checkpoint: seal.clone(),
    };
    // A crash between writes may leave the receipt ahead of the journal, never the reverse.
    if !evidence.sentinel()? {
        return Err(DAMAGED);
    }
    receipt.exchange = ExchangeState::Exchanging(intent.clone());
    undo.write_receipt(&receipt)?;
    #[cfg(test)]
    tests::observe(tests::Event::Receipt)?;
    journal.phase = JournalPhase::Exchanging(intent.clone());
    undo.write_journal(&journal)?;
    #[cfg(test)]
    tests::observe(tests::Event::Journal)?;

    let layout = undo.inspect()?;
    let committed = layout.receipt.ok_or(DAMAGED)?;
    validate_pair(&committed, Some(&journal))?;
    if layout.previous
        || committed.undo_state != UndoState::None
        || committed.exchange != receipt.exchange
    {
        return Err(DAMAGED);
    }
    evidence.check_private_folder()?;
    compare_class(
        candidate.path(),
        Some(&intent.candidate_digest),
        &mut worked,
    )?;
    compare_class(&live, intent.old_digest.as_deref(), &mut worked)?;
    let committed_journal = evidence.read_journal()?.ok_or(DAMAGED)?;
    if committed_journal.binding != journal.binding
        || committed_journal.original != journal.original
        || committed_journal.phase != journal.phase
    {
        return Err(DAMAGED);
    }
    Ok(ComparedIntent {
        evidence,
        journal: committed_journal,
    })
}

/// Before preparing on a confirmed Start with a placed journal, durably cancel any
/// receipt-only intent. No rename ran, so the candidate can be discarded once the
/// reset is committed. Check the kept floors also on a later Start after that reset.
pub fn reset_cancelled_intent(evidence: &Evidence<'_>) -> CheckResult<()> {
    let journal = placed_journal(evidence)?;
    let undo = checked_undo(evidence, &journal.binding)?;
    let mut receipt = placed_receipt(&undo, &journal)?;
    if let ExchangeState::Exchanging(intent) = &receipt.exchange {
        receipt.exchange = ExchangeState::NotStarted {
            floors: Some(intent.floors.clone()),
        };
        undo.write_receipt(&receipt)?;
        #[cfg(test)]
        tests::observe(tests::Event::Reset)?;
    }
    if let ExchangeState::NotStarted {
        floors: Some(floors),
    } = &receipt.exchange
    {
        restore_floors(evidence, floors)?;
    }
    Ok(())
}

/// Compare one class endpoint against an intent after checking its ancestors and
/// choosing the expected digest for its role in the exchange layout. `None`
/// requires absence, not an empty directory. Use this same pass on resume.
pub fn compare_class(
    path: &Path,
    expected: Option<&str>,
    mut worked: impl FnMut(u64) -> CheckResult<()>,
) -> CheckResult<()> {
    require_original(path, expected.is_some())?;
    if let Some(expected) = expected {
        let found = digest_tree(path, TreeKind::Class, |bytes| {
            worked(bytes).map_err(|_| STOPPED)
        });
        require_original(path, true)?;
        match found {
            Ok(found) if found.sha256 == expected => (),
            Err(STOPPED) => return Err(STOPPED),
            _ => return Err(DAMAGED),
        }
    }
    Ok(())
}

fn require_original(path: &Path, expected: bool) -> CheckResult<()> {
    if real_dir(path)? == expected {
        Ok(())
    } else {
        Err(DAMAGED)
    }
}

fn placed_journal(evidence: &Evidence<'_>) -> CheckResult<Box<Journal>> {
    // Reading the committed journal checks the original document against Placement's
    // digest and binds its undo member to the journal's undo path.
    let journal = evidence.read_journal()?.ok_or(DAMAGED)?;
    if journal.phase != JournalPhase::Placed || !evidence.sentinel()? {
        return Err(DAMAGED);
    }
    Ok(journal)
}

fn checked_undo<'a, 'lock>(
    evidence: &'a Evidence<'lock>,
    binding: &'a TransactionBinding,
) -> CheckResult<UndoEvidence<'a, 'lock>> {
    let resolved = check_paths(&binding.destination, &binding.undo, None)?;
    let undo = evidence.undo(&binding.undo)?;
    if resolved.destination != binding.resolved_destination
        || resolved.undo != binding.resolved_undo
        || undo.path() != binding.resolved_undo
    {
        return Err(UNSAFE_PATH);
    }
    Ok(undo)
}

fn placed_receipt(undo: &UndoEvidence<'_, '_>, journal: &Journal) -> CheckResult<Receipt> {
    let layout = undo.inspect()?;
    let receipt = layout.receipt.ok_or(DAMAGED)?;
    validate_pair(&receipt, Some(journal))?;
    if receipt.undo_state != UndoState::None || layout.previous {
        return Err(DAMAGED);
    }
    let markers = undo.inspect_markers()?;
    if !markers.restored || markers.refused {
        return Err(DAMAGED);
    }
    Ok(receipt)
}
