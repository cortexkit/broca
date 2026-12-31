use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};

use broca_records::part_names::is_address;
use broca_session_store::backend::SessionAddr;
use cortexkit_restore::folder::{Handoff, MAX_DOCUMENT_BYTES};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{CheckResult, Placement, SendCheckpointSeal, DAMAGED};

/// Immutable facts shared by the receipt and journal. Paths identify the evidence;
/// they are not permission to use a path without a matching service answer.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransactionBinding {
    pub run: String,
    pub plan_sha256: String,
    pub document_sha256: String,
    pub destination: PathBuf,
    pub resolved_destination: PathBuf,
    pub undo: PathBuf,
    pub resolved_undo: PathBuf,
    #[serde(with = "address_list")]
    pub addresses: Vec<SessionAddr>,
    #[serde(with = "address_list")]
    pub kept: Vec<SessionAddr>,
    #[serde(with = "address_list")]
    pub replaced: Vec<SessionAddr>,
    #[serde(with = "address_list")]
    pub reserved: Vec<SessionAddr>,
    pub original_present: bool,
}

impl TransactionBinding {
    pub(super) fn validate(&self) -> CheckResult<()> {
        if super::check_restore_run(&self.run).is_err()
            || !is_digest(&self.plan_sha256)
            || !is_digest(&self.document_sha256)
            || !self.destination.is_absolute()
            || !self.resolved_destination.is_absolute()
            || !self.undo.is_absolute()
            || !self.resolved_undo.is_absolute()
            || self.addresses.iter().any(|a| !is_address(&a.0))
            || self.addresses.windows(2).any(|pair| pair[0] >= pair[1])
            || [&self.kept, &self.replaced, &self.reserved]
                .into_iter()
                .any(|list| {
                    list.windows(2).any(|pair| pair[0] >= pair[1])
                        || list
                            .iter()
                            .any(|addr| self.addresses.binary_search(addr).is_err())
                })
            || self
                .kept
                .iter()
                .any(|addr| self.replaced.binary_search(addr).is_ok())
            || self.reserved.iter().any(|addr| {
                self.kept.binary_search(addr).is_ok() || self.replaced.binary_search(addr).is_ok()
            })
        {
            return Err(DAMAGED);
        }
        Ok(())
    }
}

mod address_list {
    use super::*;

    pub fn serialize<S: serde::Serializer>(
        addresses: &[SessionAddr],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(addresses.iter().map(|addr| &addr.0))
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<SessionAddr>, D::Error> {
        Ok(Vec::<String>::deserialize(deserializer)?
            .into_iter()
            .map(SessionAddr)
            .collect())
    }
}

pub(super) fn is_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Both floors, as verified on disk, including names and entries not needed by
/// the incoming chats. Each recorded format number is a minimum on resume.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecordedFloors {
    pub features: BTreeSet<String>,
    pub formats: BTreeMap<String, NonZeroU64>,
}

impl RecordedFloors {
    pub(super) fn covers(&self, recorded: &Self) -> bool {
        recorded.features.is_subset(&self.features)
            && recorded.formats.iter().all(|(name, number)| {
                self.formats
                    .get(name)
                    .is_some_and(|current| current >= number)
            })
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExchangeIntent {
    /// One child directory of the private transaction folder, not a path.
    pub candidate: String,
    pub candidate_digest: String,
    pub old_digest: Option<String>,
    pub closed_at_place: Vec<ClosedHead>,
    pub moved_at_place: Vec<MovedFile>,
    pub floors: RecordedFloors,
    pub send_checkpoint: SendCheckpointSeal,
}

impl ExchangeIntent {
    fn validate(&self, original_present: bool) -> CheckResult<()> {
        if cortexkit_restore::check_relative_path(&self.candidate).is_err()
            || self.candidate.contains('/')
            || !is_digest(&self.candidate_digest)
            || self.old_digest.is_some() != original_present
            || self.old_digest.as_deref().is_some_and(|d| !is_digest(d))
            || self
                .closed_at_place
                .windows(2)
                .any(|pair| pair[0].address >= pair[1].address)
            || self
                .closed_at_place
                .iter()
                .any(|entry| !is_address(&entry.address))
            || self
                .moved_at_place
                .windows(2)
                .any(|pair| pair[0].name >= pair[1].name)
            || self.moved_at_place.iter().any(|entry| {
                broca_records::move_fence::moved_name(&entry.name).is_none()
                    || !is_digest(&entry.sha256)
            })
        {
            return Err(DAMAGED);
        }
        self.send_checkpoint.validate()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClosedHead {
    pub address: String,
    pub residence: TerminalResidence,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum TerminalResidence {
    Moved {
        cut: String,
        holder: String,
        holder_box: Option<String>,
    },
    Archived {
        cut: String,
        archive: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MovedFile {
    pub name: String,
    pub sha256: String,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum JournalPhase {
    Placing,
    Placed,
    Exchanging(ExchangeIntent),
    Complete(ExchangeIntent),
}

/// The immutable start confirmation facts and the current journal phase.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Journal {
    pub binding: TransactionBinding,
    pub placement: Placement,
    pub original: Vec<u8>,
    pub phase: JournalPhase,
}

impl Journal {
    pub(super) fn validate(&self) -> CheckResult<()> {
        self.binding.validate()?;
        check_placement_binding(&self.placement, &self.binding)?;
        if self.original.len() > MAX_DOCUMENT_BYTES
            || format!("{:x}", Sha256::digest(&self.original)) != self.binding.document_sha256
        {
            return Err(DAMAGED);
        }
        let value = serde_json::from_slice(&self.original).map_err(|_| DAMAGED)?;
        let handoff = Handoff::from_value(value, "broca").map_err(|_| DAMAGED)?;
        if handoff.restore_run.as_deref() != Some(&self.binding.run)
            || handoff.undo.as_deref().map(Path::new) != Some(self.binding.undo.as_path())
        {
            return Err(DAMAGED);
        }
        match &self.phase {
            JournalPhase::Placing | JournalPhase::Placed => Ok(()),
            JournalPhase::Exchanging(intent) | JournalPhase::Complete(intent) => {
                intent.validate(self.binding.original_present)
            }
        }
    }
}

fn check_placement_binding(placement: &Placement, binding: &TransactionBinding) -> CheckResult<()> {
    // Placement is opaque to evidence; decode its serialized identity rather than
    // trusting the duplicate fields in the transaction binding.
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct PlacementWire {
        run: String,
        destination: PathBuf,
        plan_sha256: String,
        document_sha256: String,
    }

    let value = serde_json::to_value(placement).map_err(|_| DAMAGED)?;
    let placement: PlacementWire = serde_json::from_value(value).map_err(|_| DAMAGED)?;
    if placement.run != binding.run
        || placement.destination != binding.destination
        || placement.plan_sha256 != binding.plan_sha256
        || placement.document_sha256 != binding.document_sha256
    {
        return Err(DAMAGED);
    }
    Ok(())
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ExchangeState {
    /// Resetting an intent discards its candidate and digests but keeps the already
    /// verified reader feature names and minimum format numbers for the next start.
    NotStarted {
        floors: Option<RecordedFloors>,
    },
    Exchanging(ExchangeIntent),
    Complete(ExchangeIntent),
}

/// A receipt can match the journal's phase without being a valid update to the committed receipt.
pub(super) fn validate_exchange_transition(
    committed: &ExchangeState,
    next: &ExchangeState,
    journal: Option<&JournalPhase>,
) -> CheckResult<()> {
    use ExchangeState::*;
    if committed == next {
        return Ok(());
    }
    let valid = match (committed, next, journal) {
        (NotStarted { floors }, Exchanging(intent), Some(JournalPhase::Placed)) => floors
            .as_ref()
            .is_none_or(|recorded| intent.floors.covers(recorded)),
        (Exchanging(before), Complete(after), Some(JournalPhase::Exchanging(_))) => before == after,
        (Exchanging(intent), NotStarted { floors }, Some(JournalPhase::Placed)) => {
            floors.as_ref() == Some(&intent.floors)
        }
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(DAMAGED)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UndoDisposition {
    Leave,
    ReturnPrevious,
    TakeBackAndReturn,
    TakeBack,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UndoState {
    None,
    Undoing(UndoDisposition),
    Undone(UndoDisposition),
}

/// Kept in the service's undo folder after the journal is removed.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub binding: TransactionBinding,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_storage"
    )]
    pub storage: Option<serde_json::Value>,
    pub handoff_folder: PathBuf,
    pub exchange: ExchangeState,
    pub undo_state: UndoState,
}

fn present_storage<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<serde_json::Value>, D::Error> {
    serde_json::Value::deserialize(deserializer).map(Some)
}

impl Receipt {
    pub(super) fn validate(&self) -> CheckResult<()> {
        self.binding.validate()?;
        if !self.handoff_folder.is_absolute() {
            return Err(DAMAGED);
        }
        let original = self.binding.original_present;
        match &self.exchange {
            ExchangeState::NotStarted { .. } => (),
            ExchangeState::Exchanging(intent) | ExchangeState::Complete(intent) => {
                intent.validate(original)?;
            }
        }
        if let UndoState::Undoing(disposition) | UndoState::Undone(disposition) = self.undo_state {
            use UndoDisposition::*;
            let possible = match &self.exchange {
                ExchangeState::NotStarted { .. } => disposition == Leave,
                ExchangeState::Exchanging(_) if original => {
                    matches!(disposition, Leave | ReturnPrevious | TakeBackAndReturn)
                }
                ExchangeState::Exchanging(_) => matches!(disposition, Leave | TakeBack),
                ExchangeState::Complete(_) if original => disposition == TakeBackAndReturn,
                ExchangeState::Complete(_) => disposition == TakeBack,
            };
            if !possible {
                return Err(DAMAGED);
            }
        }
        Ok(())
    }
}

/// Validate the receipt-before-journal table for forward processing. Undo may
/// recover from a damaged journal, and acknowledged cleanup does not need this pair.
pub fn validate_pair(receipt: &Receipt, journal: Option<&Journal>) -> CheckResult<()> {
    receipt.validate()?;
    if let Some(journal) = journal {
        journal.validate()?;
        if receipt.binding != journal.binding {
            return Err(DAMAGED);
        }
    }
    use ExchangeState as R;
    use JournalPhase as J;
    let valid = match (&receipt.exchange, journal.map(|j| &j.phase)) {
        (R::NotStarted { .. }, None | Some(J::Placing | J::Placed))
        | (R::Exchanging(_), Some(J::Placed))
        | (R::Complete(_), None) => true,
        (R::Exchanging(a) | R::Complete(a), Some(J::Exchanging(b)))
        | (R::Complete(a), Some(J::Complete(b))) => a == b,
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(DAMAGED)
    }
}
