use std::collections::BTreeMap;
use std::num::NonZeroU128;
use std::path::Path;

use broca_records::floor::{self, FEATURE_FLOOR_FILENAME, REPLACED_HISTORY_FEATURE};
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{LocalBackend, SessionAddr, SessionBackend};
use broca_session_store::keys::DeploymentKey;
use broca_session_store::{codec::Id128, head};

use crate::store_status::outgoing::{replacement_history, HistoryOrigin};

use super::{classify_head_error, PrepareError, Prepared};

/// History information sealed into a detached replacement before its files are hashed.
#[derive(Clone, Copy)]
pub struct HistoryExchange<'a> {
    pub id: NonZeroU128,
    /// Versions read from the verified heads in the class being displaced.
    pub leaving: &'a BTreeMap<SessionAddr, u64>,
}

impl Prepared {
    /// Renew the heads after settlement, without changing their physical incarnations or logs.
    /// On any failure the caller must discard the detached copy, including all partial writes.
    pub async fn renew_histories<E>(
        &mut self,
        working_root: &Path,
        deployment: &DeploymentKey,
        exchange: HistoryExchange<'_>,
        mut worked: impl FnMut(&SessionAddr, Id128, Option<Id128>, Id128) -> Result<(), E>,
    ) -> Result<(), PrepareError> {
        if self.chats.is_empty() {
            return Ok(());
        }
        floor::raise_floor(
            &working_root.join(FEATURE_FLOOR_FILENAME),
            &[REPLACED_HISTORY_FEATURE],
        )?;
        let class = StorageClass::Durable.store_root(working_root);
        for (addr, chat) in &mut self.chats {
            let backend = LocalBackend::for_state_root(&class, working_root);
            let (bytes, version) = backend
                .read_stored_head(addr)?
                .ok_or(PrepareError::UnrestorableChat)?;
            let (mut head, key) = head::open(&bytes, deployment).map_err(classify_head_error)?;
            if head.triple != chat.triple || head.session_id != chat.session_id {
                return Err(PrepareError::UnrestorableChat);
            }
            let previous = head.history_identity;
            let installed =
                replacement_history(exchange.id, &head.triple, HistoryOrigin::Installed);
            head.history_identity = Some(installed);
            head.history_version = head
                .history_version
                .max(exchange.leaving.get(addr).copied().unwrap_or(0))
                .checked_add(1)
                .ok_or(PrepareError::UnrestorableChat)?;
            if !head
                .features
                .iter()
                .any(|name| name == REPLACED_HISTORY_FEATURE)
            {
                head.features.push(REPLACED_HISTORY_FEATURE.to_owned());
                head.features.sort_unstable();
            }
            let next = version
                .checked_add(1)
                .ok_or(PrepareError::UnrestorableChat)?;
            backend
                .write_head(addr, &head::seal(&head, &key), Some(version), next)
                .await?;
            chat.features = head.features;
            drop(backend);
            worked(addr, head.incarnation, previous, installed)
                .map_err(|_| PrepareError::InterruptedProgress)?;
        }
        self.required_features
            .insert(REPLACED_HISTORY_FEATURE.to_owned());
        Ok(())
    }
}
