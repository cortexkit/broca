use super::super::super::checks::IncomingHeads;
use super::super::super::evidence::StagedReturn;
use super::super::super::{CheckResult, KeyRequirements};
use super::super::{outgoing, PreparationKeys, DAMAGED};

pub(super) struct Inventories {
    pub(super) outgoing: IncomingHeads,
    pub(super) original: Option<IncomingHeads>,
}

impl Inventories {
    pub(super) fn read(staged: &StagedReturn<'_>) -> CheckResult<(Self, KeyRequirements)> {
        let mut keys = KeyRequirements::default();
        let outgoing = outgoing::undo_inventory(staged.live().0, &mut keys)?;
        let original = staged
            .original()
            .map(|(path, _)| outgoing::inventory(path, &mut keys))
            .transpose()?;
        if original.as_ref().is_some_and(|class| {
            class.published.iter().any(|chat| {
                outgoing
                    .published
                    .binary_search_by(|other| other.addr.cmp(&chat.addr))
                    .is_err()
                    && outgoing
                        .marked_without_head
                        .binary_search(&chat.addr)
                        .is_err()
            })
        }) {
            // Returning an original chat without its outgoing head could revive a chat whose
            // later sends we can no longer account for.
            return Err(DAMAGED);
        }
        Ok((Self { outgoing, original }, keys))
    }

    pub(super) fn recheck(&self, staged: &StagedReturn<'_>) -> CheckResult<()> {
        let (current, _) = Self::read(staged)?;
        outgoing::recheck_inventory(&self.outgoing, &current.outgoing, DAMAGED)?;
        match (&self.original, &current.original) {
            (Some(expected), Some(current)) => {
                outgoing::recheck_inventory(expected, current, DAMAGED)
            }
            (None, None) => Ok(()),
            _ => Err(DAMAGED),
        }
    }

    pub(super) fn check_keys(
        &self,
        staged: &StagedReturn<'_>,
        keys: &PreparationKeys,
    ) -> CheckResult<()> {
        outgoing::check_keys(staged.live().0, &self.outgoing, keys)?;
        if let Some(((path, _), class)) = staged.original().zip(self.original.as_ref()) {
            outgoing::check_keys(path, class, keys)?;
        }
        Ok(())
    }
}
