//! The store actor's part in handing a frozen chat over: it records which packages were exported
//! and which were released. It makes none of them; a package is read from the session as stored.

use broca_session_store::backend::SessionBackend;
use broca_session_store::record::{HarnessExported, Record};

use super::StoreActor;
use crate::store_import::{RecordExportCommand, StoreOutcome};

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Records an export, unless one with its request key is recorded already: two requests with
    /// one key can both have made a package, and only the first counts.
    ///
    /// The second value says whether the actor has to go away. A failed write leaves a session
    /// in memory that no longer matches its log, and the next open loads it again.
    pub(super) async fn record_export(
        &mut self,
        command: RecordExportCommand,
    ) -> (StoreOutcome, bool) {
        let RecordExportCommand {
            move_id,
            package_id,
            receipt,
        } = command;
        let operations = &self.session.operations;
        let freeze = operations.harness_freeze.as_ref();
        let Some(freeze) = freeze.filter(|freeze| freeze.move_id() == move_id) else {
            return (StoreOutcome::NotFrozen, false);
        };
        if let Some(export) = freeze.export_by_key(&receipt.request_key) {
            return (StoreOutcome::Exported(Box::new(export.clone())), false);
        }
        if crate::store_open::left::unfinished(operations).is_some() {
            return (StoreOutcome::NotFrozen, false);
        }
        let exported = HarnessExported {
            package_id: package_id.clone(),
            receipt: Some(receipt),
        };
        if let Err(message) = self.write_export(exported).await {
            return (StoreOutcome::Transient(message), true);
        }
        let freeze = self.session.operations.harness_freeze.as_ref();
        let export = freeze.and_then(|freeze| freeze.export(&package_id));
        let export = export.expect("the export was just recorded").clone();
        (StoreOutcome::Exported(Box::new(export)), false)
    }

    pub(super) async fn release_package(&mut self, package_id: String) -> (StoreOutcome, bool) {
        let freeze = self.session.operations.harness_freeze.as_ref();
        let export = freeze.and_then(|freeze| freeze.export(&package_id));
        if export.is_none_or(|export| export.released == Some(true)) {
            return (StoreOutcome::PackageReleased, false);
        }
        let released = HarnessExported {
            package_id,
            receipt: None,
        };
        match self.write_export(released).await {
            Ok(()) => (StoreOutcome::PackageReleased, false),
            Err(message) => (StoreOutcome::Transient(message), true),
        }
    }

    async fn write_export(&mut self, exported: HarnessExported) -> Result<(), String> {
        let written = self.append_own(Record::HarnessExported(exported)).await;
        written.map_err(|error| {
            super::warn_refusal(&self.key, None, "record an exported package", error);
            "the session couldn't be written; try again".into()
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use broca_session_loop::parts::MemoryParts;
    use broca_session_store::backend::{MemoryBackend, SessionAddr};
    use broca_session_store::record::{HarnessFrozen, HarnessPackage, QueuedSend, Retraction};
    use broca_session_store::session::Session;
    use serde_json::json;

    use super::*;
    use crate::store_actor::tests::{bind, deployment, executor, triple, ADDR};

    #[tokio::test]
    async fn selected_turn_keeps_a_frozen_chat_busy_and_refuses_harness_export() {
        let backend: &'static MemoryBackend = Box::leak(Box::default());
        let mut session = Session::create(
            backend,
            SessionAddr(ADDR.into()),
            triple(),
            &deployment(),
            false,
        )
        .await
        .unwrap();
        session
            .append(
                &[
                    Record::QueuedSend(QueuedSend {
                        submission_id: "synthetic-submission".into(),
                        send_id: Some("synthetic-send".into()),
                        input: Vec::new(),
                        setup: Vec::new(),
                        ts_ms: None,
                        receipt: None,
                        request: Some(
                            json!({
                                "model": {"provider_module_id": "synthetic", "model_id": "fixture"},
                                "service_tier_level": null,
                            })
                            .into(),
                        ),
                        delivery: Some("selected_turn".into()),
                        written_at_ms: None,
                        media: Vec::new(),
                        message_marks: None,
                        named_speaker: None,
                        kept_notice: None,
                        wait_for_account: None,
                        replaces_send_id: Some("previous-send".into()),
                        refuse_spend_limit: None,
                    }),
                    Record::HarnessFrozen(HarnessFrozen {
                        move_id: "move-one".into(),
                        request_key: "freeze-one".into(),
                    }),
                ],
                true,
            )
            .await
            .unwrap();
        let mut actor = StoreActor::new(
            bind(),
            session,
            Arc::new(executor(Vec::new(), None)),
            Box::new(MemoryParts::default()),
        );
        let command = || RecordExportCommand {
            move_id: "move-one".into(),
            package_id: "0123456789abcdef.synthetic".into(),
            receipt: HarnessPackage {
                request_key: "export-one".into(),
                reader: "other-runner".into(),
                through_mid: "m1".into(),
                after: 0,
                bytes: 1,
                sha256: "0a".repeat(32),
                entries: 1,
                media: 0,
                media_bytes: 0,
                created_at_ms: 1,
                sealed: Some(true),
            },
        };
        let operations = &actor.session.operations;
        assert!(operations.run.is_none());
        assert_eq!(operations.queue[0].selected_turn, Some(true));
        assert_eq!(
            crate::store_open::left::unfinished(operations),
            Some("send_queued")
        );
        let before = actor.session.open_log_records().await.unwrap();
        let (outcome, close) = actor.record_export(command()).await;
        assert!(!close);
        assert!(matches!(outcome, StoreOutcome::NotFrozen), "{outcome:?}");
        assert_eq!(actor.session.open_log_records().await.unwrap(), before);

        actor
            .session
            .append(
                &[Record::Retraction(Retraction {
                    submission_id: "synthetic-submission".into(),
                    failure: None,
                    ended: None,
                })],
                true,
            )
            .await
            .unwrap();
        let (outcome, close) = actor.record_export(command()).await;
        assert!(!close);
        assert!(matches!(outcome, StoreOutcome::Exported(_)), "{outcome:?}");
    }
}
