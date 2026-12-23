use super::{FoldError, Operations};
use crate::codec::DecodeError;
use crate::fold::Bound;
use crate::record::{
    validate_exported, validate_move_keys, HarnessExported, HarnessFrozen, HarnessPackage,
    HarnessThawed,
};

state! {
    /// The active source freeze, carried into a new log when its records are sealed.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct HarnessFreeze {
        // Private so every freeze written to a checkpoint has already passed the length checks.
        1 req move_id: String => { owner: "harness move", reset: "harness_thawed", bound: Bound::Fixed },
        2 req request_key: String => { owner: "harness move", reset: "harness_thawed", bound: Bound::Fixed },
        /// The packages exported under this freeze, oldest first. A reader that dropped one would
        /// export again where it should repeat its answer, and answer a package as gone.
        3 rep [must] exports: HarnessExport => {
            owner: "harness move",
            reset: "harness_thawed",
            bound: Bound::Config("the newest 32 exports of one freeze"),
        },
    } => validate_freeze
}

/// How many exports of one freeze are kept. A coordinator exports once, and again when a package
/// ran out or was made by another build, so an earlier one is never asked for any more.
const MAX_EXPORTS: usize = 32;

crate::message! {
    /// A package exported from the frozen session.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct HarnessExport {
        1 req package_id: String,
        2 req receipt: HarnessPackage,
        /// `Some(true)` once the package was released, so that its pages are gone.
        3 opt released: bool,
    }
}

fn validate_freeze(freeze: &HarnessFreeze) -> Result<(), DecodeError> {
    validate_move_keys(&freeze.move_id, &freeze.request_key)
}

impl HarnessFreeze {
    pub fn move_id(&self) -> &str {
        &self.move_id
    }

    pub fn request_key(&self) -> &str {
        &self.request_key
    }

    /// The export that `request_key` made.
    pub fn export_by_key(&self, request_key: &str) -> Option<&HarnessExport> {
        let mut exports = self.exports.iter();
        exports.find(|export| export.receipt.request_key == request_key)
    }

    /// The export that made the package `package_id`.
    pub fn export(&self, package_id: &str) -> Option<&HarnessExport> {
        self.exports
            .iter()
            .find(|export| export.package_id == package_id)
    }
}

impl Operations {
    /// Whether the latest run is going on. A resumed run is, although the pause it was stopped
    /// with is only cleared by its next step: it may first send the tool calls the stop kept back,
    /// which can take an hour. A freeze keeps a paused run where it is, so there the pause stands until a step follows:
    /// the process that recorded the resume may have ended before the run went on.
    pub fn run_goes_on(&self) -> bool {
        self.run_going
            && (self.harness_freeze.is_none()
                || self.run.as_ref().is_none_or(|run| run.paused.is_none()))
    }

    pub(super) fn fold_harness_frozen(&mut self, frozen: &HarnessFrozen) -> Result<(), FoldError> {
        if self.harness_freeze.is_some() {
            return Err(FoldError::HarnessAlreadyFrozen);
        }
        validate_move_keys(&frozen.move_id, &frozen.request_key)
            .map_err(FoldError::InvalidHarnessMove)?;
        self.harness_freeze = Some(Box::new(HarnessFreeze {
            move_id: frozen.move_id.clone(),
            request_key: frozen.request_key.clone(),
            exports: Vec::new(),
        }));
        Ok(())
    }

    /// Takes a package's receipt, or marks the package released. A thaw drops all of them with the
    /// freeze: what they were made from can change again.
    pub(super) fn fold_harness_exported(
        &mut self,
        exported: &HarnessExported,
    ) -> Result<(), FoldError> {
        let freeze = self
            .harness_freeze
            .as_mut()
            .ok_or(FoldError::HarnessNotFrozen)?;
        validate_exported(exported).map_err(FoldError::InvalidHarnessMove)?;
        let package_id = &exported.package_id;
        let Some(receipt) = &exported.receipt else {
            let mut exports = freeze.exports.iter_mut();
            // An export that isn't kept any more has no pages either.
            if let Some(export) = exports.find(|export| export.package_id == *package_id) {
                export.released = Some(true);
            }
            return Ok(());
        };
        if freeze.export(package_id).is_some()
            || freeze.export_by_key(&receipt.request_key).is_some()
        {
            return Err(FoldError::HarnessExportRepeated);
        }
        freeze.exports.push(HarnessExport {
            package_id: package_id.clone(),
            receipt: receipt.clone(),
            released: None,
        });
        if freeze.exports.len() > MAX_EXPORTS {
            freeze.exports.remove(0);
        }
        Ok(())
    }

    pub(super) fn fold_harness_thawed(&mut self, thawed: &HarnessThawed) -> Result<(), FoldError> {
        let freeze = self
            .harness_freeze
            .as_ref()
            .ok_or(FoldError::HarnessNotFrozen)?;
        if thawed.move_id != freeze.move_id {
            return Err(FoldError::HarnessThawMoveMismatch);
        }
        if thawed.request_key == freeze.request_key {
            return Err(FoldError::HarnessThawReusedFreezeKey);
        }
        validate_move_keys(&thawed.move_id, &thawed.request_key)
            .map_err(FoldError::InvalidHarnessMove)?;
        self.harness_freeze = None;
        Ok(())
    }
}
