use super::{FoldError, Operations};
use crate::codec::DecodeError;
use crate::fold::Bound;
use crate::record::{validate_move_keys, HarnessFrozen, HarnessThawed};

state! {
    /// The active source freeze, carried into a new log when its records are sealed.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct HarnessFreeze {
        // Private so every freeze written to a checkpoint has already passed the length checks.
        1 req move_id: String => { owner: "harness move", reset: "harness_thawed", bound: Bound::Fixed },
        2 req request_key: String => { owner: "harness move", reset: "harness_thawed", bound: Bound::Fixed },
    } => validate_freeze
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
        self.harness_freeze = Some(HarnessFreeze {
            move_id: frozen.move_id.clone(),
            request_key: frozen.request_key.clone(),
        });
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
