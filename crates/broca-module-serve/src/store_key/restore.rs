//! The first start after placement runs before the normal listing watch.

use super::{
    credential_id, granted_keys, read_key, DeploymentKey, DeploymentKeySource, KeyUnavailable,
};
use crate::store_replacement::{
    candidate::{KeyStatus, PreparationKeys},
    KeyRequirements,
};
use broca_subc::{vault::OwnRecordState, VaultError};
use futures::{stream, StreamExt};
use std::collections::BTreeSet;
use std::sync::Arc;
use tokio::time::{timeout_at, Instant};

/// A scoped listing says what this connection can read, not what the backup contains.
/// A missing permission must not be reported as a lost key or an empty backup.
#[derive(Debug, PartialEq, Eq)]
pub enum AccessError {
    Listing,
    Coverage { numbers: usize },
    Read,
    Locked,
}

/// Key numbers proved not to exist. An unlisted key is unknown without separate evidence.
#[derive(Default)]
pub struct ConfirmedAbsent(BTreeSet<u16>);

impl ConfirmedAbsent {
    pub(crate) fn covers(&self, alternatives: &[u16]) -> bool {
        !alternatives.is_empty() && alternatives.iter().all(|id| self.0.contains(id))
    }

    #[cfg(test)]
    pub(crate) fn for_test(ids: impl IntoIterator<Item = u16>) -> Self {
        Self(ids.into_iter().collect())
    }
}

async fn confirmed_absent(
    source: &dyn DeploymentKeySource,
    uncovered: &BTreeSet<u16>,
    deadline: Instant,
) -> Result<ConfirmedAbsent, AccessError> {
    let mut absent = ConfirmedAbsent::default();
    // Neither a scoped miss nor a failed capability lookup attests record absence.
    if uncovered.is_empty()
        || !timeout_at(deadline, source.supports_own_record_state())
            .await
            .unwrap_or(false)
    {
        return Ok(absent);
    }
    let probes = stream::iter(uncovered.iter().copied())
        .map(|id| async move { (id, source.own_record_state(&credential_id(id)).await) })
        .buffer_unordered(4);
    tokio::pin!(probes);
    while let Some((id, state)) = timeout_at(deadline, probes.next())
        .await
        .map_err(|_| AccessError::Listing)?
    {
        match state {
            Ok(OwnRecordState::Absent) => {
                absent.0.insert(id);
            }
            Err(VaultError::VaultLocked) => return Err(AccessError::Locked),
            Err(VaultError::Transport(_) | VaultError::Unavailable { .. }) => {
                return Err(AccessError::Listing);
            }
            _ => (),
        }
    }
    Ok(absent)
}

/// Plain chat heads do not need a vault. The store still verifies the mode and
/// contents of every head and every setup part before installing any chat.
pub fn plain() -> PreparationKeys {
    PreparationKeys {
        deployment: Arc::new(DeploymentKey::unloaded(None)),
        status: KeyStatus::NotSettled,
        absent: ConfirmedAbsent::default(),
    }
}

pub async fn snapshot(
    source: &dyn DeploymentKeySource,
    required: &KeyRequirements,
    deadline: Instant,
) -> Result<PreparationKeys, AccessError> {
    if required.is_empty() {
        return Ok(plain());
    }
    let listing = source.list().await.map_err(|error| match error {
        VaultError::VaultLocked => AccessError::Locked,
        _ => AccessError::Listing,
    })?;
    let granted = granted_keys(&listing);
    let uncovered: BTreeSet<_> = required
        .iter()
        .filter(|ids| ids.iter().all(|id| !granted.contains(id)))
        .flatten()
        .copied()
        .collect();
    let mut absent = confirmed_absent(source, &uncovered, deadline).await?;
    // A row we just saw is not absent, even if a subsequent probe disagrees.
    absent.0.retain(|&id| {
        let name = credential_id(id);
        !listing.credentials.iter().any(|row| row.id == name)
    });
    // A head with alternate slots must be opened if any slot might still have a key.
    let needs_key = || required.iter().filter(|ids| !absent.covers(ids));
    let missing: BTreeSet<_> = needs_key()
        .filter(|ids| ids.iter().all(|id| !granted.contains(id)))
        .flatten()
        .filter(|id| !absent.0.contains(id))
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
    let mut unreachable = false;
    while let Some(answer) = reads.next().await {
        match answer {
            Ok(key) => {
                deployment.install(key);
            }
            Err(KeyUnavailable::Locked) => locked = true,
            Err(KeyUnavailable::Unreachable) => unreachable = true,
            Err(_) => (),
        }
    }
    if !absent.0.is_empty() {
        // If the vault stops answering during the snapshot, do not install unreadable chats,
        // even when no readable chat needed the particular grant that failed.
        if locked {
            return Err(AccessError::Locked);
        }
        if unreachable {
            return Err(AccessError::Listing);
        }
    }
    if needs_key().any(|ids| ids.iter().all(|id| !deployment.has_key(*id))) {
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
    Ok(PreparationKeys {
        deployment,
        status,
        absent,
    })
}

#[cfg(test)]
mod tests;
