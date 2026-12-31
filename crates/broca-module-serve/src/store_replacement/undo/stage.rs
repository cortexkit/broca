use std::path::Path;

use broca_session_store::durable::sync_dir;
use cortexkit_restore::answer::codes;

use super::super::evidence::return_record::{
    exact_name, ReturnEvidence, ReturnPhase, ReturnRecord,
};
use super::super::evidence::{digest_tree, Receipt, TreeKind, UndoEvidence};
use super::super::{intent, paths};
use super::layout::{self, Endpoints};
use super::preflight;
use super::{CheckError, CheckResult, Evidence, UndoDisposition, UndoState, DAMAGED};

pub(super) struct Stage<'a, 'lock> {
    evidence: &'a Evidence<'lock>,
    undo: &'a UndoEvidence<'a, 'lock>,
    endpoints: &'a Endpoints,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Original {
    Absent,
    Service,
    Local,
}

impl<'a, 'lock> Stage<'a, 'lock> {
    pub(super) fn new(
        evidence: &'a Evidence<'lock>,
        undo: &'a UndoEvidence<'a, 'lock>,
        endpoints: &'a Endpoints,
    ) -> Self {
        Self {
            evidence,
            undo,
            endpoints,
        }
    }

    pub(super) fn fresh(
        &self,
        receipt: &Receipt,
        disposition: UndoDisposition,
        worked: &mut impl FnMut(u64) -> CheckResult<()>,
        room: impl FnOnce(&Path, u64) -> CheckResult<()>,
    ) -> CheckResult<()> {
        let forward = layout::intent(receipt)?;
        let previous_digest = forward.old_digest.clone();
        let original = if previous_digest.is_some() {
            Original::Service
        } else {
            Original::Absent
        };
        self.check_layout(original)?;
        let live_digest = digest_tree(&self.endpoints.live, TreeKind::Class, &mut *worked)
            .map_err(|error| match error {
                CheckError::Refused(codes::FOLDER_UNREADABLE) => DAMAGED,
                other => other,
            })?
            .sha256;
        let mut record = ReturnRecord {
            receipt: receipt.clone(),
            live_digest,
            previous_digest,
            phase: ReturnPhase::Preparing,
        };
        record.receipt.undo_state = UndoState::Undoing(disposition);
        record.intent()?;
        intent::compare_class(
            &self.endpoints.previous,
            record.previous_digest.as_deref(),
            &mut *worked,
        )?;
        self.check_layout(original)?;
        self.check_forward(receipt, Some(receipt))?;
        self.evidence.check_return_sentinel()?;
        if matches!(self.evidence.inspect_return()?, ReturnEvidence::Present(_)) {
            return Err(DAMAGED);
        }
        preflight::check(
            self.evidence,
            &self.endpoints.live,
            (original == Original::Service).then_some(self.endpoints.previous.as_path()),
            forward,
            room,
        )?;
        self.evidence.ensure_private_dir()?;
        #[cfg(test)]
        super::super::transaction_tests::at("after return directory sync")?;
        self.evidence.publish_return(None, &record)?;
        self.finish_preparing(&record, Some(receipt), original, worked)
    }

    pub(super) fn replay(
        &self,
        record: &ReturnRecord,
        service: Option<&Receipt>,
        worked: &mut impl FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<()> {
        let original = match (
            record.previous_digest.is_some(),
            paths::real_dir(&self.endpoints.previous)?,
            paths::real_dir(&self.evidence.return_previous())?,
        ) {
            (false, false, false) => Original::Absent,
            (true, true, false) if record.phase == ReturnPhase::Preparing => Original::Service,
            (true, false, true) => Original::Local,
            _ => return Err(DAMAGED),
        };
        let mut unmarked = record.receipt.clone();
        unmarked.undo_state = UndoState::None;
        let before_handoff = record.phase == ReturnPhase::Preparing && original != Original::Local;
        match service {
            Some(saved) if *saved == record.receipt || (before_handoff && *saved == unmarked) => (),
            None if !before_handoff => (),
            _ => return Err(DAMAGED),
        }

        self.check_record(record, service, original)?;
        self.compare_classes(record, original, worked)?;
        self.check_record(record, service, original)?;
        // A visible rename or link can survive an interrupted publish without
        // its directory sync. These syncs also cover both ends of a moved original.
        resync(&self.evidence.private_dir())?;
        resync(self.evidence.root())?;
        if service.is_some() || original == Original::Local {
            resync(self.undo.path())?;
        }
        if record.phase == ReturnPhase::Staged {
            return before_answer();
        }
        self.finish_preparing(record, service, original, worked)
    }

    fn finish_preparing<'receipt>(
        &self,
        record: &'receipt ReturnRecord,
        mut service: Option<&'receipt Receipt>,
        mut original: Original,
        worked: &mut impl FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<()> {
        self.check_record(record, service, original)?;
        self.evidence.ensure_sentinel()?;
        if service.is_some_and(|receipt| receipt.undo_state == UndoState::None) {
            self.check_record(record, service, original)?;
            if !self.evidence.check_return_sentinel()? {
                return Err(DAMAGED);
            }
            self.undo.write_receipt(&record.receipt)?;
            service = Some(&record.receipt);
        }
        if original == Original::Service {
            intent::compare_class(
                &self.endpoints.previous,
                record.previous_digest.as_deref(),
                &mut *worked,
            )?;
            self.check_record(record, service, original)?;
            let destination = self.evidence.return_previous();
            #[cfg(test)]
            super::super::transaction_tests::return_sync(
                "before original handoff",
                &self.endpoints.previous,
            )?;
            // The rename helper can replace an existing destination.
            if paths::metadata(&destination)?.is_some() {
                return Err(DAMAGED);
            }
            broca_owner_only::rename(&self.endpoints.previous, &destination)?;
            #[cfg(test)]
            super::super::transaction_tests::at("after original handoff")?;
            layout::sync_parents(&self.evidence.private_dir(), self.undo.path())?;
            #[cfg(test)]
            super::super::transaction_tests::at("after original handoff sync")?;
            worked(1)?;
            original = Original::Local;
        }
        self.compare_classes(record, original, worked)?;
        self.check_record(record, service, original)?;
        let staged = ReturnRecord {
            phase: ReturnPhase::Staged,
            ..record.clone()
        };
        self.evidence.publish_return(Some(record), &staged)?;
        before_answer()
    }

    fn check_record(
        &self,
        record: &ReturnRecord,
        service: Option<&Receipt>,
        original: Original,
    ) -> CheckResult<()> {
        if !matches!(self.evidence.inspect_return()?, ReturnEvidence::Present(saved) if *saved == *record)
            || (!self.evidence.check_return_sentinel()?
                && !service.is_some_and(|receipt| receipt.undo_state == UndoState::None))
        {
            return Err(DAMAGED);
        }
        self.check_forward(&record.receipt, service)?;
        self.check_layout(original)
    }

    fn check_forward(&self, receipt: &Receipt, service: Option<&Receipt>) -> CheckResult<()> {
        self.undo.check_receipt(receipt)?;
        if self.undo.inspect()?.receipt.as_ref() != service {
            return Err(DAMAGED);
        }
        self.evidence
            .inspect_marker_files(Some(service.unwrap_or(receipt)))?;
        self.evidence.check_return_journal(receipt)?;
        let intent = layout::intent(receipt)?;
        if paths::metadata(&self.evidence.private_dir().join(&intent.candidate))?.is_some() {
            return Err(DAMAGED);
        }
        intent::verify_floors(self.evidence, &intent.floors)
    }

    fn compare_classes(
        &self,
        record: &ReturnRecord,
        original: Original,
        worked: &mut impl FnMut(u64) -> CheckResult<()>,
    ) -> CheckResult<()> {
        intent::compare_class(
            &self.endpoints.live,
            Some(&record.live_digest),
            &mut *worked,
        )?;
        let previous = match original {
            Original::Service => self.endpoints.previous.clone(),
            _ => self.evidence.return_previous(),
        };
        intent::compare_class(&previous, record.previous_digest.as_deref(), worked)
    }

    fn check_layout(&self, original: Original) -> CheckResult<()> {
        let private = self.evidence.private_dir();
        let root_id = paths::identity(self.evidence.root())?;
        let undo_id = paths::identity(self.undo.path())?;
        if root_id.0 != undo_id.0 {
            return Err(paths::UNSAFE_PATH);
        }
        if root_id == undo_id {
            return Err(DAMAGED);
        }
        let mut seen = vec![root_id, undo_id];
        for (path, expected) in [
            (private.as_path(), paths::real_dir(&private)?),
            (self.endpoints.live.as_path(), true),
            (
                self.endpoints.previous.as_path(),
                original == Original::Service,
            ),
            (
                self.evidence.return_previous().as_path(),
                original == Original::Local,
            ),
        ] {
            if paths::real_dir(path)? != expected {
                return Err(DAMAGED);
            }
            if expected {
                insert_distinct_dir(path, root_id.0, &mut seen)?;
            }
        }
        Ok(())
    }
}

fn resync(path: &Path) -> CheckResult<()> {
    #[cfg(test)]
    super::super::transaction_tests::return_sync("before return retry sync", path)?;
    sync_dir(path)?;
    #[cfg(test)]
    super::super::transaction_tests::return_sync("after return retry sync", path)?;
    Ok(())
}

fn before_answer() -> CheckResult<()> {
    #[cfg(test)]
    super::super::transaction_tests::at("before staged undo answer")?;
    Ok(())
}

fn insert_distinct_dir(path: &Path, volume: u64, seen: &mut Vec<(u64, u64)>) -> CheckResult<()> {
    exact_name(path)?;
    let id = paths::identity(path)?;
    if id.0 != volume {
        return Err(paths::UNSAFE_PATH);
    }
    if seen.contains(&id) {
        return Err(DAMAGED);
    }
    seen.push(id);
    Ok(())
}
