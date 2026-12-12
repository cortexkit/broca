//! Reader prerequisites belong to publications, not to content-addressed blobs.

use super::*;
use broca_records::floor::{
    RECORD_FIELDS_FEATURE_V5, RECORD_FIELDS_FEATURE_V6, RECORD_FIELDS_FEATURE_V7,
    TOOL_ROUTES_FEATURE,
};

pub(super) fn record_has_mid_run_apply(record: &Record) -> bool {
    matches!(record, Record::RefreshApplied(applied) if applied.at_step.is_some())
}

pub(super) fn record_has_spend_limit(record: &Record) -> bool {
    matches!(record, Record::Pause(pause) if pause.spend_limit.is_some())
}

pub(super) fn record_has_routes(record: &Record) -> bool {
    let parts = match record {
        Record::RunStart(start) => &start.setup,
        Record::SetupStub(stub) => &stub.parts,
        Record::SessionRefresh(refresh) => &refresh.setup,
        Record::QueuedSend(queued) => {
            if queued.receipt.as_ref().is_some_and(receipt_has_routes) {
                return true;
            }
            &queued.setup
        }
        _ => return false,
    };
    parts
        .iter()
        .any(|part| part.kind == crate::record::PartKind::RoutedPlan)
}

fn receipt_has_routes(receipt: &broca_protocol::json::Json) -> bool {
    // Ordinary receipts have no plan manifest. Unicode escapes can spell the same key.
    if !receipt.text().contains("\"manifest\"") && !receipt.text().contains("\\u") {
        return false;
    }
    let receipt = receipt.parse();
    receipt["manifest"]["parts"]
        .as_array()
        .is_some_and(|parts| parts.iter().any(|part| part["kind"] == "RoutedPlan"))
}

pub(super) fn state_has_routes(state: &Operations) -> bool {
    if state.setup.as_ref().is_some_and(|setup| {
        setup
            .parts
            .iter()
            .any(|part| part.kind == crate::record::PartKind::RoutedPlan)
    }) {
        return true;
    }
    let Some(plan) = &state.plan else {
        return false;
    };
    [
        plan.current.as_ref(),
        plan.prefix.as_ref(),
        plan.accepted.as_ref(),
        plan.pending.as_ref().map(|p| &p.manifest),
    ]
    .into_iter()
    .flatten()
    .any(|manifest| {
        manifest
            .parts
            .iter()
            .any(|part| part.kind == crate::record::PartKind::RoutedPlan)
    })
}

fn mark_required(head: &mut Head, required: &str) {
    if !head.features.iter().any(|feature| feature == required) {
        head.features.push(required.to_owned());
        head.features.sort_unstable();
    }
}

impl<B: SessionBackend> Session<B> {
    /// Fence a run start whose frozen render config enables cycle guidance. Keep the floor
    /// in the session's authenticated head as well, so it travels with the session on a move.
    pub async fn require_cycle_guidance(&mut self) -> Result<(), SessionError> {
        self.require_record_feature(RECORD_FIELDS_FEATURE_V7).await
    }

    pub(super) async fn require_record_feature(
        &mut self,
        required: &str,
    ) -> Result<(), SessionError> {
        self.backend.require_features(&[required])?;
        if self.head.features.iter().any(|feature| feature == required) {
            return Ok(());
        }
        // The same feature travels in the authenticated head of an agent-data export. Publish
        // it before the first record that needs it, keeping the current log and its offsets.
        let mut head = self.head.clone();
        mark_required(&mut head, required);
        self.version = self
            .backend
            .write_head(
                &self.addr,
                &head::seal(&head, &self.key),
                Some(self.version),
                self.version + 1,
            )
            .await?;
        self.head = head;
        Ok(())
    }

    pub(super) fn fence_checkpoint(&mut self, state: &Operations) -> Result<(), SessionError> {
        if state_has_routes(state)
            || self
                .head
                .features
                .iter()
                .any(|feature| feature == TOOL_ROUTES_FEATURE)
        {
            self.backend.require_features(&[TOOL_ROUTES_FEATURE])?;
            mark_required(&mut self.head, TOOL_ROUTES_FEATURE);
        }
        for required in [
            RECORD_FIELDS_FEATURE_V5,
            RECORD_FIELDS_FEATURE_V6,
            RECORD_FIELDS_FEATURE_V7,
        ] {
            if self.head.features.iter().any(|feature| feature == required) {
                self.backend.require_features(&[required])?;
            }
        }
        Ok(())
    }
}
