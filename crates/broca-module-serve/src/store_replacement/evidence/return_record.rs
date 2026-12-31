use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use super::files::{self, Record};
use super::model::is_digest;
use super::{
    io_stopped, CheckResult, Evidence, ExchangeIntent, ExchangeState, Journal, JournalPhase,
};
use super::{
    Receipt, RecordedFloors, SendCheckpointSeal, UndoDisposition, UndoState, DAMAGED, JOURNAL_NAME,
    PRIVATE_PREFIX, SENTINEL_NAME, SENTINEL_TEMP,
};

pub(in crate::store_replacement) const RETURN_NAME: &str = "return.json";
pub(in crate::store_replacement) const RETURN_TEMP: &str = "return.tmp";
pub(in crate::store_replacement) const RETURN_PREVIOUS: &str = "return-previous";
const RETURN_NAMES: [&str; 3] = [RETURN_NAME, RETURN_TEMP, RETURN_PREVIOUS];

/// A read-only exclusion check, including for callers that cannot take the root lock.
/// Leave missing paths and other scan errors to the caller's existing checks.
pub(in crate::store_replacement) fn refuse_pending_return(root: &Path) -> CheckResult<()> {
    let Ok(entries) = fs::read_dir(root) else {
        return Ok(());
    };
    for entry in entries.flatten() {
        if !entry
            .file_name()
            .as_encoded_bytes()
            .starts_with(PRIVATE_PREFIX.as_bytes())
        {
            continue;
        }
        let private = entry.path();
        #[cfg(test)]
        crate::store_replacement::transaction_tests::at("inspect return directory")?;
        if !matches!(fs::symlink_metadata(&private), Ok(meta) if files::is_real_dir(&meta)) {
            continue;
        }
        if RETURN_NAMES
            .iter()
            .any(|name| matches!(return_name_metadata(&private.join(name)), Ok(Some(_))))
        {
            return Err(DAMAGED);
        }
    }
    Ok(())
}

fn return_name_metadata(path: &Path) -> CheckResult<Option<fs::Metadata>> {
    #[cfg(test)]
    super::super::transaction_tests::probe_return_name(path)?;
    files::metadata(path)
}

fn regular_return_name(path: &Path) -> CheckResult<bool> {
    match return_name_metadata(path)? {
        Some(meta) if files::is_regular(&meta) => Ok(true),
        Some(_) => Err(DAMAGED),
        None => Ok(false),
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(in crate::store_replacement) enum ReturnPhase {
    Preparing,
    Staged,
    Exchanging(ReturnExchange),
    Complete {
        seal: SendCheckpointSeal,
        #[serde(deserialize_with = "required_option")]
        settled: Option<SettledCopy>,
        floors: RecordedFloors,
        exchanged_at_ms: u64,
    },
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::store_replacement) struct ReturnExchange {
    pub seal: SendCheckpointSeal,
    #[serde(deserialize_with = "required_option")]
    pub settled: Option<SettledCopy>,
    pub floors: RecordedFloors,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::store_replacement) struct SettledCopy {
    pub folder: String,
    pub digest: String,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::store_replacement) struct ReturnRecord {
    pub receipt: Receipt,
    pub live_digest: String,
    #[serde(deserialize_with = "required_option")]
    pub previous_digest: Option<String>,
    pub phase: ReturnPhase,
}

// A JSON null explicitly records verified absence. A missing member proves nothing.
fn required_option<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    Option::deserialize(d)
}

impl ReturnRecord {
    pub(in crate::store_replacement) fn intent(&self) -> CheckResult<&ExchangeIntent> {
        self.receipt.validate()?;
        let intent = match &self.receipt.exchange {
            ExchangeState::Exchanging(intent) | ExchangeState::Complete(intent) => intent,
            ExchangeState::NotStarted { .. } => return Err(DAMAGED),
        };
        if !is_digest(&self.live_digest)
            || !matches!(
                (self.receipt.undo_state, &self.previous_digest),
                (UndoState::Undoing(UndoDisposition::TakeBack), None)
                    | (
                        UndoState::Undoing(UndoDisposition::TakeBackAndReturn),
                        Some(_)
                    )
            )
            || self.previous_digest != intent.old_digest
        {
            return Err(DAMAGED);
        }
        check_candidate(&intent.candidate)?;
        match &self.phase {
            ReturnPhase::Preparing | ReturnPhase::Staged => (),
            ReturnPhase::Exchanging(exchange) => {
                self.check_exchange(
                    intent,
                    &exchange.seal,
                    exchange.settled.as_ref(),
                    &exchange.floors,
                )?;
            }
            ReturnPhase::Complete {
                seal,
                settled,
                floors,
                ..
            } => {
                self.check_exchange(intent, seal, settled.as_ref(), floors)?;
            }
        }
        Ok(intent)
    }

    fn check_exchange(
        &self,
        forward: &ExchangeIntent,
        seal: &SendCheckpointSeal,
        settled: Option<&SettledCopy>,
        floors: &RecordedFloors,
    ) -> CheckResult<()> {
        seal.validate()?;
        if !seal.follows_forward(&forward.send_checkpoint)?
            || forward.send_checkpoint.previous_id() == Some(seal.exchange())
            || !floors.covers(&forward.floors)
            || settled.is_some() != self.previous_digest.is_some()
            || settled.is_some_and(|copy| {
                !is_digest(&copy.digest)
                    || !copy.folder.strip_prefix("return-work-").is_some_and(|id| {
                        id.len() == 32 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
                    })
                    || copy.folder.eq_ignore_ascii_case(&forward.candidate)
            })
        {
            return Err(DAMAGED);
        }
        Ok(())
    }

    fn follows(&self, before: &Self) -> bool {
        if self.receipt != before.receipt
            || self.live_digest != before.live_digest
            || self.previous_digest != before.previous_digest
        {
            return false;
        }
        match (&before.phase, &self.phase) {
            (ReturnPhase::Preparing, ReturnPhase::Staged)
            | (ReturnPhase::Staged, ReturnPhase::Exchanging(_)) => true,
            (
                ReturnPhase::Exchanging(exchange),
                ReturnPhase::Complete {
                    seal,
                    settled,
                    floors,
                    ..
                },
            ) => {
                exchange.seal == *seal && exchange.settled == *settled && exchange.floors == *floors
            }
            _ => false,
        }
    }
}

pub(in crate::store_replacement) enum ReturnEvidence {
    Absent,
    LoneTemp,
    Present(Box<ReturnRecord>),
}

impl Evidence<'_> {
    /// Check the run's private folder without rescanning the root. A probe that
    /// fails for any reason other than a missing entry must stop the caller.
    pub(in crate::store_replacement) fn refuse_return_names(&self) -> CheckResult<()> {
        self.check_root()?;
        if !self.own_private_exists()? {
            return Ok(());
        }
        let private = self.private_dir();
        for name in RETURN_NAMES {
            if return_name_metadata(&private.join(name))?.is_some() {
                return Err(DAMAGED);
            }
        }
        Ok(())
    }

    pub(in crate::store_replacement) fn return_previous(&self) -> PathBuf {
        self.private_dir().join(RETURN_PREVIOUS)
    }

    pub(in crate::store_replacement) fn inspect_return(&self) -> CheckResult<ReturnEvidence> {
        self.check_private_folder()?;
        let private = self.private_dir();
        if self.own_private_exists()? {
            exact_name(&private)?;
        }
        let record = private.join(RETURN_NAME);
        if regular_return_name(&record)? {
            exact_name(&record)?;
        }
        let temporary = private.join(RETURN_TEMP);
        let has_temp = regular_return_name(&temporary)?;
        if has_temp {
            exact_name(&temporary)?;
        }
        let previous = self.return_previous();
        let has_previous = match return_name_metadata(&previous)? {
            Some(meta) if files::is_real_dir(&meta) => {
                exact_name(&previous)?;
                true
            }
            Some(_) => return Err(DAMAGED),
            None => false,
        };
        match files::read_record::<ReturnRecord>(&record)? {
            Record::Absent if has_previous => Err(DAMAGED),
            Record::Absent if has_temp => Ok(ReturnEvidence::LoneTemp),
            Record::Absent => Ok(ReturnEvidence::Absent),
            Record::Damaged => Err(DAMAGED),
            Record::Present(record) => {
                self.check_binding(&record.receipt.binding)?;
                record.intent()?;
                Ok(ReturnEvidence::Present(Box::new(record)))
            }
        }
    }

    pub(in crate::store_replacement) fn publish_return(
        &self,
        committed: Option<&ReturnRecord>,
        next: &ReturnRecord,
    ) -> CheckResult<()> {
        self.check_binding(&next.receipt.binding)?;
        next.intent()?;
        match (committed, self.inspect_return()?) {
            (None, ReturnEvidence::Absent | ReturnEvidence::LoneTemp)
                if next.phase == ReturnPhase::Preparing => {}
            (Some(expected), ReturnEvidence::Present(saved))
                if *saved == *expected && next.follows(expected) => {}
            _ => return Err(DAMAGED),
        }
        files::write_record(&self.private_dir(), RETURN_NAME, RETURN_TEMP, next)
    }

    pub(in crate::store_replacement) fn check_exchanging_return(
        &self,
        expected: &ReturnRecord,
    ) -> CheckResult<()> {
        if !matches!(expected.phase, ReturnPhase::Exchanging(_))
            || !self.check_return_sentinel()?
            || !matches!(self.inspect_return()?, ReturnEvidence::Present(saved) if *saved == *expected)
        {
            return Err(DAMAGED);
        }
        Ok(())
    }

    pub(in crate::store_replacement) fn check_return_sentinel(&self) -> CheckResult<bool> {
        let present = self.sentinel()?;
        if present {
            exact_name(&self.root().join(SENTINEL_NAME))?;
        }
        let temporary = self.private_dir().join(SENTINEL_TEMP);
        if files::regular(&temporary)? {
            exact_name(&temporary)?;
        }
        Ok(present)
    }

    /// The forward candidate's recorded name must not alias a file reserved for
    /// the return, even if the candidate is no longer on disk.
    pub(in crate::store_replacement) fn check_return_candidate_names(
        &self,
        receipt: &Receipt,
    ) -> CheckResult<()> {
        if let ExchangeState::Exchanging(intent) | ExchangeState::Complete(intent) =
            &receipt.exchange
        {
            check_candidate(&intent.candidate)?;
        }
        let path = self.private_dir().join(JOURNAL_NAME);
        if files::metadata(&path)?.is_some_and(|meta| files::is_regular(&meta)) {
            if let Record::Present(value) = files::read_json::<serde_json::Value>(&path)? {
                for name in ["exchanging", "complete"] {
                    if let Some(candidate) = value["data"]["phase"][name]["candidate"].as_str() {
                        check_candidate(candidate)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// A surviving backup-installation journal cannot authorize a return, and
    /// must not contradict it. Check it both before staging and when reading back.
    pub(in crate::store_replacement) fn check_return_journal(
        &self,
        receipt: &Receipt,
    ) -> CheckResult<()> {
        self.check_private_folder()?;
        self.check_binding(&receipt.binding)?;
        let intent = match &receipt.exchange {
            ExchangeState::NotStarted { .. } => return Err(DAMAGED),
            ExchangeState::Exchanging(intent) | ExchangeState::Complete(intent) => intent,
        };
        check_candidate(&intent.candidate)?;
        let path = self.private_dir().join(JOURNAL_NAME);
        match files::read_record::<Journal>(&path)? {
            Record::Absent => Ok(()),
            Record::Present(journal) => {
                exact_name(&path)?;
                journal.validate()?;
                if receipt.binding != journal.binding {
                    return Err(DAMAGED);
                }
                match &journal.phase {
                    JournalPhase::Exchanging(saved) | JournalPhase::Complete(saved) => {
                        check_candidate(&saved.candidate)?;
                    }
                    // Preparing a candidate does not prove that it went live.
                    JournalPhase::Placing | JournalPhase::Placed => return Err(DAMAGED),
                }
                super::validate_pair(receipt, Some(&journal))
            }
            Record::Damaged => {
                exact_name(&path)?;
                check_damaged_journal(&path, receipt, intent)
            }
        }
    }
}

fn check_damaged_journal(
    path: &Path,
    receipt: &Receipt,
    intent: &ExchangeIntent,
) -> CheckResult<()> {
    // A broken journal supplies no return facts. Still reject conflicts in
    // fields that can be read even when the versioned journal cannot decode.
    let Record::Present(value) = files::read_json::<serde_json::Value>(path)? else {
        return Ok(());
    };
    let data = &value["data"];
    check_readable_fields(&data["binding"], &receipt.binding)?;
    let phase = &data["phase"];
    if matches!(phase.as_str(), Some("placing" | "placed"))
        || (phase.get("complete").is_some()
            && matches!(receipt.exchange, ExchangeState::Exchanging(_)))
    {
        return Err(DAMAGED);
    }
    for name in ["exchanging", "complete"] {
        check_readable_fields(&phase[name], intent)?;
    }
    Ok(())
}

fn check_readable_fields(found: &serde_json::Value, expected: &impl Serialize) -> CheckResult<()> {
    if let Some(fields) = found.as_object() {
        let expected = serde_json::to_value(expected).map_err(|_| DAMAGED)?;
        for (name, value) in fields {
            if expected.get(name).is_some_and(|field| field != value) {
                return Err(DAMAGED);
            }
        }
    }
    Ok(())
}

pub(in crate::store_replacement) fn exact_name(path: &Path) -> CheckResult<()> {
    if fs::canonicalize(path).map_err(io_stopped)?.file_name() != path.file_name() {
        return Err(DAMAGED);
    }
    Ok(())
}

fn check_candidate(candidate: &str) -> CheckResult<()> {
    if RETURN_NAMES
        .iter()
        .any(|name| candidate.eq_ignore_ascii_case(name))
    {
        return Err(DAMAGED);
    }
    Ok(())
}
