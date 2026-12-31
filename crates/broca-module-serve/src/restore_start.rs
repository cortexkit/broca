//! Only the service that registered this process can authorize the restore.

use std::{cell::Cell, io, path::Path, sync::Arc, time::Duration};

use broca_module::store_status::outgoing::Snapshot;
use broca_module_serve::{
    state_root_lock::StateRootLock,
    store_key::restore::{self, AccessError},
    store_replacement::{
        candidate::PreparationKeys, evidence::load_send_checkpoint, exchange::project_chats, start,
        CheckError, KeyRequirements,
    },
    ServeIoError,
};
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::LocalBackend;

use super::{connect_to_daemon, Gated, VAULT_READY_TIMEOUT};

pub(super) async fn complete(
    lock: &StateRootLock,
    gated: &Gated,
    connection_file: &Path,
) -> Result<Option<Snapshot>, ServeIoError> {
    let access = Cell::new(None);
    let keys = async |required: KeyRequirements| {
        load(&required, gated, connection_file)
            .await
            .map_err(|reason| {
                access.set(Some(reason));
                io::ErrorKind::PermissionDenied.into()
            })
    };
    start::start(
        lock,
        &gated.connection,
        Duration::from_secs(10),
        broca_module_serve::bus_events::now_ms(),
        keys,
        project_chats,
        // The startup progress writer already reports completed work to the service.
        &mut |_| Ok(()),
    )
    .await
    .map_err(|error| {
        ServeIoError(match (access.take(), error) {
            (Some(AccessError::Coverage { numbers: 1 }), _) => {
                "Chat restore needs permission to read one storage key.".into()
            }
            (Some(AccessError::Coverage { numbers }), _) => {
                format!("Chat restore needs permission to read {numbers} storage keys.")
            }
            (Some(AccessError::Locked), _) => {
                "Chat restore is waiting for Credential Vault to open.".into()
            }
            (Some(AccessError::Listing | AccessError::Read), _) => {
                "Credential Vault did not confirm access to the restored chats.".into()
            }
            (_, CheckError::Refused(code)) => format!("Chat restore refused: {code}."),
            (_, CheckError::NotFinished) => {
                "Chat restore did not finish. The saved files are still needed.".into()
            }
        })
    })?;
    // Keep the verified startup snapshot for this process. A sweep replaces the list on disk
    // with an exchange ID only; a subsequent start loads it and stops refusing those sends.
    let snapshot = load_send_checkpoint(lock)
        .map_err(|_| ServeIoError("Chat restore could not verify the saved sends.".into()))?;
    let root = lock.path().parent().expect("state root lock has a parent");
    let backend = LocalBackend::new(StorageClass::Durable.store_root(root));
    let marked = backend.session_folders().and_then(|sessions| {
        sessions.iter().try_fold(0usize, |n, addr| {
            Ok::<_, broca_session_store::backend::BackendError>(
                n + usize::from(backend.restore_key_absent(addr)?),
            )
        })
    });
    if let Ok(chats @ 1..) = marked {
        tracing::info!(target: "lifecycle", chats, "chats restored without a storage key stay closed");
    }
    Ok(snapshot)
}

async fn load(
    required: &KeyRequirements,
    gated: &Gated,
    connection_file: &Path,
) -> Result<PreparationKeys, AccessError> {
    if required.is_empty() {
        return Ok(restore::plain());
    }
    let module = gated
        .consumer_routes
        .vault_module
        .as_deref()
        .ok_or(AccessError::Listing)?;
    let deadline = tokio::time::Instant::now() + VAULT_READY_TIMEOUT;
    let connection = connect_to_daemon(connection_file, "restore key lookup")
        .await
        .map_err(|_| AccessError::Listing)?;
    let bind = broca_protocol::BindIdentity::new("/", "broca", "vault");
    let source =
        broca_subc::VaultClient::new(Arc::new(connection), module, &bind, VAULT_READY_TIMEOUT);
    restore::snapshot(&source, required, deadline).await
}
