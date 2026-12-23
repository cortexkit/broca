//! Reader prerequisites belong to publications, not to content-addressed blobs.

use super::*;
use broca_records::floor::{
    CATALOG_TRUST_FEATURE, CHAT_ARRIVAL_ORDER_FEATURE, HARNESS_EXPORT_FEATURE,
    LOGICAL_SERVICE_TIER_FEATURE, PERSISTENT_REASONING_FEATURE, RECORD_FIELDS_FEATURE_V5,
    RECORD_FIELDS_FEATURE_V6, RECORD_FIELDS_FEATURE_V7, ROUTED_CONTEXT_WINDOW_FEATURE,
    ROUTING_ADMISSION_FEATURE, SEALED_IMPORT_FEATURE, STOPPED_STEP_USAGE_FEATURE,
    TOOL_REMOVALS_FEATURE, TOOL_ROUTES_FEATURE,
};

pub(super) fn reject_imported_displays<'a>(
    records: impl IntoIterator<Item = &'a Record>,
) -> Result<(), SessionError> {
    let carries = |record: &Record| matches!(record, Record::EntryFacts(facts) if facts.imported_display.is_some());
    if records.into_iter().any(carries) {
        return Err(SessionError::UnsupportedImportedDisplay);
    }
    Ok(())
}

pub(super) fn record_has_mid_run_apply(record: &Record) -> bool {
    matches!(record, Record::RefreshApplied(applied) if applied.at_step.is_some())
}

pub(super) fn record_has_spend_limit(record: &Record) -> bool {
    matches!(record, Record::Pause(pause) if pause.spend_limit.is_some())
}

pub(super) fn record_has_routing_admission(record: &Record) -> bool {
    matches!(record, Record::Pause(pause) if pause.routing_admission.is_some())
}

pub(super) fn record_has_refrozen_window(record: &Record) -> bool {
    matches!(record, Record::ConfigRefrozen(config) if config.context_limit.is_some())
}

pub(super) fn record_has_stopped_step_usage(record: &Record) -> bool {
    match record {
        Record::StepEnd(step) => step.stopped.is_some() || !step.estimated.is_empty(),
        Record::Attempt(attempt) => {
            attempt.stopped_usage.is_some()
                || attempt.stopped_after_start.is_some()
                || !attempt.estimated.is_empty()
        }
        _ => false,
    }
}

/// Whether `record` holds a persistent-reasoning shape an older reader can't read: a note, a
/// runner-owned sleep's intent, or a provider item in a message.
pub(super) fn record_has_persistent_reasoning(record: &Record) -> bool {
    let holds_item = |message: &broca_protocol::content::Message| {
        message.content.iter().any(|block| {
            matches!(
                block,
                broca_protocol::content::ContentBlock::ProviderItem { .. }
            )
        })
    };
    match record {
        Record::PersistentNote(_) => true,
        Record::ToolIntent(intent) => intent.wake_at_ms.is_some(),
        Record::Assistant(assistant) => holds_item(&assistant.message),
        Record::Input(input) => holds_item(&input.message),
        _ => false,
    }
}

/// Whether `record` holds what only a build that knows model list trust can read: a run frozen
/// with its list's trust id, or a queued send that ended undelivered.
pub(super) fn record_has_catalog_trust(record: &Record) -> bool {
    match record {
        Record::RunStart(start) => start_has_trust_id(start),
        Record::Retraction(retraction) => retraction.ended.is_some(),
        _ => false,
    }
}

fn start_has_trust_id(start: &crate::record::RunStart) -> bool {
    start
        .run_choices
        .as_ref()
        .is_some_and(|choices| !choices["config"]["trust_id"].is_null())
}

fn state_has_catalog_trust(state: &Operations) -> bool {
    state.undelivered.is_some()
        || state
            .run
            .as_ref()
            .and_then(|run| run.start.as_ref())
            .is_some_and(start_has_trust_id)
}

pub(super) fn record_has_routes(record: &Record) -> bool {
    let parts = match record {
        Record::RunStart(start) => &start.setup,
        Record::SetupStub(stub) => &stub.parts,
        Record::SessionRefresh(refresh) => &refresh.setup,
        Record::SessionAdopted(adopted) => match &adopted.opening {
            Some(opening) => &opening.setup,
            None => return false,
        },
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

pub(super) fn record_names_a_package(record: &Record) -> bool {
    matches!(record, Record::HarnessExported(_))
}

impl<B: SessionBackend> Session<B> {
    pub(super) async fn fence_routing_admission_records(
        &mut self,
        records: &[Record],
    ) -> Result<(), SessionError> {
        let mut required = false;
        for record in records {
            if let Record::Pause(pause) = record {
                if pause.routing_admission.is_some() {
                    pause
                        .validate_admission_boundary()
                        .map_err(SessionError::InvalidRoutingAdmission)?;
                    required = true;
                }
            }
        }
        if required {
            self.require_record_feature(ROUTING_ADMISSION_FEATURE)
                .await?;
        }
        Ok(())
    }

    pub(super) async fn fence_tool_removal_records(
        &mut self,
        records: &[Record],
    ) -> Result<(), SessionError> {
        let mut required = false;
        for record in records {
            record
                .validate_tool_removal_facts()
                .map_err(SessionError::InvalidToolRemovalFacts)?;
            required |= match record {
                Record::PlanNotes(notes) => !notes.moved_tools.is_empty(),
                Record::RefreshApplied(applied) => !applied.removals.is_empty(),
                _ => false,
            };
        }
        if required {
            self.require_record_feature(TOOL_REMOVALS_FEATURE).await?;
        }
        Ok(())
    }

    /// Fence a run start whose frozen render config enables cycle guidance. Keep the floor
    /// in the session's authenticated head as well, so it travels with the session on a move.
    pub async fn require_cycle_guidance(&mut self) -> Result<(), SessionError> {
        self.require_record_feature(RECORD_FIELDS_FEATURE_V7).await
    }

    /// Fence a run start whose frozen render config holds a persistent-reasoning mode, the same
    /// way: the floor in the state root, and in the session's authenticated head.
    pub async fn require_persistent_reasoning(&mut self) -> Result<(), SessionError> {
        self.require_record_feature(PERSISTENT_REASONING_FEATURE)
            .await
    }

    /// Fence a marked Chat run before persisting its render config.
    pub async fn require_chat_arrival_order(&mut self) -> Result<(), SessionError> {
        self.require_record_feature(CHAT_ARRIVAL_ORDER_FEATURE)
            .await
    }

    /// Call before publishing a frozen service level, including a queued or saved plan choice.
    /// The feature is durable both in the state root and in the head that travels on a move.
    pub async fn require_logical_service_tier(&mut self) -> Result<(), SessionError> {
        self.require_record_feature(LOGICAL_SERVICE_TIER_FEATURE)
            .await
    }

    /// Fence the first saved held result before it can reach the ledger.
    #[doc(hidden)]
    pub async fn require_saved_held_result(&mut self) -> Result<(), SessionError> {
        self.require_record_feature(broca_records::floor::HARNESS_FREEZE_FEATURE)
            .await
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
        let mut removals_required = false;
        if let Some(run) = &state.run {
            crate::record::validate_removals(&run.removals, "Run.removals")
                .map_err(SessionError::InvalidToolRemovalFacts)?;
            removals_required |= !run.removals.is_empty();
        }
        if let Some(plan) = &state.plan {
            for delivery in &plan.notes {
                crate::record::validate_plan_notes(delivery)
                    .map_err(SessionError::InvalidToolRemovalFacts)?;
                removals_required |= !delivery.moved_tools.is_empty();
            }
        }
        if removals_required
            || self
                .head
                .features
                .iter()
                .any(|feature| feature == TOOL_REMOVALS_FEATURE)
        {
            self.backend.require_features(&[TOOL_REMOVALS_FEATURE])?;
            mark_required(&mut self.head, TOOL_REMOVALS_FEATURE);
        }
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
        if state_has_catalog_trust(state)
            || self
                .head
                .features
                .iter()
                .any(|feature| feature == CATALOG_TRUST_FEATURE)
        {
            self.backend.require_features(&[CATALOG_TRUST_FEATURE])?;
            mark_required(&mut self.head, CATALOG_TRUST_FEATURE);
        }
        for required in [
            RECORD_FIELDS_FEATURE_V5,
            RECORD_FIELDS_FEATURE_V6,
            RECORD_FIELDS_FEATURE_V7,
            PERSISTENT_REASONING_FEATURE,
            STOPPED_STEP_USAGE_FEATURE,
            ROUTED_CONTEXT_WINDOW_FEATURE,
            CHAT_ARRIVAL_ORDER_FEATURE,
            ROUTING_ADMISSION_FEATURE,
            LOGICAL_SERVICE_TIER_FEATURE,
            SEALED_IMPORT_FEATURE,
            HARNESS_EXPORT_FEATURE,
        ] {
            if self.head.features.iter().any(|feature| feature == required) {
                self.backend.require_features(&[required])?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::{LocalBackend, MemoryBackend};
    use crate::codec::hex;
    use crate::head::SessionTriple;
    use crate::keys::{Cipher, DeploymentKey};
    use broca_records::floor::{read_floor, FEATURE_FLOOR_FILENAME};

    /// A session's files can stand in another state root than the one that named its formats, as
    /// after a restore by hand. The root names each of them again before the session is written
    /// anew there: without that, an older build could be started over the root.
    ///
    /// `sealed-import/v1` is missing here because a head may name it only when the session begins
    /// after another one's messages. `the_feature_is_on_the_state_root_and_raised_again_by_a_seal`
    /// checks it with such a session.
    #[test]
    fn a_seal_names_every_format_of_the_session_in_its_state_root_again() {
        futures::executor::block_on(async {
            for name in [
                RECORD_FIELDS_FEATURE_V5,
                RECORD_FIELDS_FEATURE_V6,
                RECORD_FIELDS_FEATURE_V7,
                PERSISTENT_REASONING_FEATURE,
                STOPPED_STEP_USAGE_FEATURE,
                ROUTED_CONTEXT_WINDOW_FEATURE,
                CHAT_ARRIVAL_ORDER_FEATURE,
                TOOL_REMOVALS_FEATURE,
                TOOL_ROUTES_FEATURE,
                ROUTING_ADMISSION_FEATURE,
                LOGICAL_SERVICE_TIER_FEATURE,
                HARNESS_EXPORT_FEATURE,
            ] {
                let folder = format!("formats-{}", hex(&crate::keys::random_id().0));
                let folder = broca_test_support::scratch_root().join(folder);
                let (first, second) = (folder.join("first"), folder.join("second"));
                std::fs::create_dir_all(&second).unwrap();
                let addr = SessionAddr("5e55105e55105e55".into());
                let triple = SessionTriple {
                    project_root: "/synthetic".into(),
                    harness: "floor".into(),
                    session: "s1".into(),
                };
                let deployment = DeploymentKey::new(1, &[7; 32]).creating(Cipher::None);
                let store = LocalBackend::new(&first);
                let mut session =
                    Session::create(&store, addr.clone(), triple.clone(), &deployment, false)
                        .await
                        .unwrap();
                session.require_record_feature(name).await.unwrap();
                session.close().await.unwrap();

                let store = LocalBackend::for_state_root(&first, &second);
                let mut session = Session::load(&store, addr, &triple, &deployment)
                    .await
                    .unwrap();
                let floor = || read_floor(&second.join(FEATURE_FLOOR_FILENAME)).unwrap();
                assert!(floor().is_empty(), "{name}");
                session.seal(None, 100).await.unwrap();
                assert!(floor().contains(name), "{name}: {:?}", floor());
                session.close().await.unwrap();
                std::fs::remove_dir_all(&folder).unwrap();
            }
        });
    }

    /// The first persistent-reasoning record raises the session's floor before it is written,
    /// so a build that can't read it refuses the session; an ordinary record raises nothing.
    #[test]
    fn a_persistent_reasoning_record_raises_the_floor_before_it_is_written() {
        futures::executor::block_on(async {
            let backend = MemoryBackend::default();
            let deployment = DeploymentKey::new(1, &[7; 32]).creating(Cipher::None);
            let mut session = Session::create(
                &backend,
                SessionAddr("5e55105e55105e55".into()),
                SessionTriple {
                    project_root: "/synthetic".into(),
                    harness: "floor".into(),
                    session: "s1".into(),
                },
                &deployment,
                false,
            )
            .await
            .unwrap();
            let has_v8 = |session: &Session<&MemoryBackend>| {
                session
                    .head()
                    .features
                    .iter()
                    .any(|feature| feature == PERSISTENT_REASONING_FEATURE)
            };
            session
                .append(
                    &[Record::Marker(crate::record::Marker {
                        view_version: 1,
                        first_kept_mid: "m".into(),
                        first_kept_ordinal: 0,
                        checkpoint: 0,
                        harness: None,
                        session: None,
                    })],
                    true,
                )
                .await
                .unwrap();
            assert!(!has_v8(&session));
            session
                .append(
                    &[Record::PersistentNote(crate::record::PersistentNote {
                        run_id: "r".into(),
                        anchor: 0,
                        kind: crate::record::PersistentNoteKind::ApiRenewal,
                        text: None,
                        at_ms: 1,
                    })],
                    true,
                )
                .await
                .unwrap();
            assert!(has_v8(&session));
        });
    }
}
