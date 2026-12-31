//! The first start after placement runs before the normal listing watch.

use super::{granted_keys, read_key, DeploymentKey, DeploymentKeySource, KeyUnavailable};
use crate::store_replacement::{
    candidate::{KeyStatus, PreparationKeys},
    KeyRequirements,
};
use futures::{stream, StreamExt};
use std::collections::BTreeSet;
use std::sync::Arc;

/// A scoped listing says what this connection can read, not what the backup contains.
/// A missing permission must not be reported as a lost key or an empty backup.
#[derive(Debug, PartialEq, Eq)]
pub enum AccessError {
    Listing,
    Coverage { numbers: usize },
    Read,
    Locked,
}

/// Plain chat heads do not need a vault. The store still verifies the mode and
/// contents of every head and every setup part before installing any chat.
pub fn plain() -> PreparationKeys {
    PreparationKeys {
        deployment: Arc::new(DeploymentKey::unloaded(None)),
        status: KeyStatus::NotSettled,
    }
}

pub async fn snapshot(
    source: &dyn DeploymentKeySource,
    required: &KeyRequirements,
) -> Result<PreparationKeys, AccessError> {
    if required.is_empty() {
        return Ok(plain());
    }
    let listing = source.list().await.map_err(|error| match error {
        broca_subc::VaultError::VaultLocked => AccessError::Locked,
        _ => AccessError::Listing,
    })?;
    let granted = granted_keys(&listing);
    let missing: BTreeSet<_> = required
        .iter()
        .filter(|ids| ids.iter().all(|id| !granted.contains(id)))
        .flatten()
        .copied()
        .collect();
    if !missing.is_empty() {
        return Err(AccessError::Coverage {
            numbers: missing.len(),
        });
    }

    // Setup can live under a different grant from the chat head. Read all
    // visible store keys, never an id supplied only by the backup.
    let deployment = Arc::new(DeploymentKey::unloaded(None));
    deployment.set_granted(granted.clone());
    let mut reads = stream::iter(granted)
        .map(|id| read_key(source, id))
        .buffer_unordered(4);
    let mut locked = false;
    while let Some(answer) = reads.next().await {
        match answer {
            Ok(key) => {
                deployment.install(key);
            }
            Err(KeyUnavailable::Locked) => locked = true,
            Err(_) => (),
        }
    }
    if required
        .iter()
        .any(|ids| ids.iter().all(|id| !deployment.has_key(*id)))
    {
        return Err(if locked {
            AccessError::Locked
        } else {
            AccessError::Read
        });
    }
    let status = if deployment.has_pending_keys() {
        KeyStatus::NotSettled
    } else {
        KeyStatus::Settled
    };
    Ok(PreparationKeys { deployment, status })
}

#[cfg(test)]
mod tests;
