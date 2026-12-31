use std::collections::BTreeMap;
use std::num::NonZeroU128;

use broca_module::store_status::outgoing::Fingerprints;
use broca_session_store::backend::SessionAddr;

use super::super::checks::IncomingHeads;
use super::super::evidence::{
    Evidence, OutgoingSendInventory, SendCheckpointDirection, SendCheckpointExchange,
    SendCheckpointPredecessor, SendCheckpointSeal, TransactionBinding,
};
use super::{CheckResult, StateRootLock};

pub(super) struct CheckpointDigests {
    pub(super) outgoing: Option<String>,
    pub(super) candidate: Option<String>,
}

pub(super) enum CheckpointSide<'a> {
    Place(&'a Evidence<'a>),
    Undo(&'a StateRootLock),
}

pub(super) struct Checkpoint<'a> {
    pub(super) side: CheckpointSide<'a>,
    pub(super) binding: &'a TransactionBinding,
    pub(super) outgoing: Option<&'a IncomingHeads>,
}

impl Checkpoint<'_> {
    pub(super) fn stage(
        self,
        batches: BTreeMap<SessionAddr, Fingerprints>,
        exchange: NonZeroU128,
        predecessor: SendCheckpointPredecessor<'_>,
        check_sources: impl Fn() -> CheckResult<CheckpointDigests>,
    ) -> CheckResult<SendCheckpointSeal> {
        let digests = check_sources()?;
        let undo_evidence;
        let (evidence, direction) = match self.side {
            CheckpointSide::Place(evidence) => (evidence, SendCheckpointDirection::Place),
            CheckpointSide::Undo(lock) => {
                undo_evidence = Evidence::new(lock, &self.binding.run)?;
                (&undo_evidence, SendCheckpointDirection::Undo)
            }
        };
        let mut published: Vec<_> = self
            .outgoing
            .into_iter()
            .flat_map(|heads| &heads.published)
            .map(|chat| chat.addr.clone())
            .collect();
        let mut marked: Vec<_> = self
            .outgoing
            .into_iter()
            .flat_map(|heads| &heads.published)
            .filter(|chat| chat.key_absent)
            .map(|chat| chat.addr.clone())
            .collect();
        if let Some(outgoing) = self.outgoing {
            published.extend_from_slice(&outgoing.marked_without_head);
            published.sort_unstable();
            marked.extend_from_slice(&outgoing.marked_without_head);
        }
        let input = SendCheckpointExchange {
            binding: self.binding,
            direction,
            outgoing_digest: digests.outgoing.as_deref(),
            candidate_digest: digests.candidate.as_deref(),
            exchange,
            predecessor,
        };
        let inventory = OutgoingSendInventory {
            published: &published,
            marked: &marked,
            headless: self
                .outgoing
                .and_then(|heads| heads.headless.as_deref())
                .unwrap_or(&[]),
            batches,
        };
        let seal = evidence.stage_send_checkpoint(&input, inventory)?;
        #[cfg(test)]
        super::super::transaction_tests::at(
            super::super::transaction_tests::AFTER_SEND_CHECKPOINT_PUBLICATION,
        )?;
        check_sources()?;
        evidence.recheck_send_checkpoint_binding(&seal, &input, &published)?;
        evidence.reopen_send_checkpoint(&seal)?;
        Ok(seal)
    }
}
