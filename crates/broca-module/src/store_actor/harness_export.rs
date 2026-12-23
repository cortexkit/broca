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
