use super::*;
use crate::store_key::credential_id;
use broca_subc::{vault::ScopedList, VaultError, VaultGet, VaultToken};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;

#[derive(Default)]
struct Vault {
    visible: Vec<u16>,
    locked: bool,
    unavailable: Option<u16>,
    unreachable: Option<u16>,
    reads: Mutex<Vec<String>>,
    announced: bool,
    states: BTreeMap<u16, Result<OwnRecordState, VaultError>>,
    probes: Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl DeploymentKeySource for Vault {
    async fn supports_own_record_state(&self) -> bool {
        self.announced
    }

    async fn own_record_state(&self, id: &str) -> Result<OwnRecordState, VaultError> {
        self.probes.lock().unwrap().push(id.into());
        self.states
            .iter()
            .find_map(|(&num, answer)| (id == credential_id(num)).then(|| answer.clone()))
            .unwrap_or(Err(VaultError::NotFound))
    }

    async fn list(&self) -> Result<ScopedList, VaultError> {
        if self.locked {
            return Err(VaultError::VaultLocked);
        }
        let mut rows = vec![
            json!({"id":credential_id(9),"categories":[],"type":"opaque","serves":[],"state":"active","record_version":1,"operations":["list"]}),
        ];
        for id in &self.visible {
            rows.push(json!({"id":credential_id(*id),"categories":["llm-runner"],"type":"opaque","serves":[],"state":"active","record_version":1,"operations":["read"]}));
        }
        Ok(serde_json::from_value(json!({"credentials":rows,"grants":1,"grant_tuples":[{"selector_kind":"category","selector":"llm-runner","operation":"read"}],"view":"test"})).unwrap())
    }

    async fn read(&self, id: &str) -> VaultGet {
        self.reads.lock().unwrap().push(id.into());
        assert!(self.visible.iter().any(|num| id == credential_id(*num)));
        if self.unavailable.is_some_and(|num| id == credential_id(num)) {
            return VaultGet::replied(Err(VaultError::NotFound));
        }
        if self.unreachable.is_some_and(|num| id == credential_id(num)) {
            return VaultGet::replied(Err(VaultError::Unavailable {
                code: "store_error".into(),
            }));
        }
        VaultGet::replied(Ok(VaultToken {
            token: "08".repeat(32),
            expires_at_ms: None,
            record_version: 1,
            project_id: None,
            account_id: None,
            resolved_credential_id: None,
            hosts: None,
            gateway: None,
        }))
    }
}

async fn snapshot(source: &Vault, needs: &KeyRequirements) -> Result<PreparationKeys, AccessError> {
    super::snapshot(source, needs, Instant::now() + Duration::from_secs(5)).await
}

#[tokio::test]
async fn empty_and_short_listings_do_not_authorize_an_encrypted_backup() {
    let needs = KeyRequirements::from([vec![9], vec![12]]);
    for (visible, numbers) in [(vec![], 2), (vec![12], 1), (vec![3, 4], 2)] {
        let vault = Vault {
            visible,
            ..Vault::default()
        };
        assert_eq!(
            snapshot(&vault, &needs).await.err(),
            Some(AccessError::Coverage { numbers })
        );
        assert!(vault.reads.lock().unwrap().is_empty());
        assert!(vault.probes.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn locked_and_revoked_are_not_evidence_of_a_missing_key() {
    let locked = Vault {
        locked: true,
        ..Vault::default()
    };
    let needs = KeyRequirements::from([vec![12]]);
    assert_eq!(
        snapshot(&locked, &needs).await.err(),
        Some(AccessError::Locked)
    );
    assert!(snapshot(&locked, &KeyRequirements::new()).await.is_ok());
    let changed = Vault {
        visible: vec![12],
        unavailable: Some(12),
        ..Vault::default()
    };
    assert_eq!(
        snapshot(&changed, &needs).await.err(),
        Some(AccessError::Read)
    );
}

#[tokio::test]
async fn one_key_per_head_is_enough_but_other_setup_grants_are_loaded_too() {
    let vault = Vault {
        visible: vec![12, 14],
        ..Vault::default()
    };
    let keys = snapshot(&vault, &KeyRequirements::from([vec![12, 13]]))
        .await
        .unwrap();
    assert!(keys.deployment.has_key(12) && keys.deployment.has_key(14));
    assert!(!keys.deployment.has_key(13));
    assert!(keys.status == KeyStatus::Settled);
    let changed = Vault {
        visible: vec![12, 14],
        unavailable: Some(14),
        ..Vault::default()
    };
    let keys = snapshot(&changed, &KeyRequirements::from([vec![12]]))
        .await
        .unwrap();
    assert!(keys.status == KeyStatus::NotSettled && keys.deployment.has_pending_keys());
}

#[tokio::test]
async fn only_proven_absence_excuses_a_head_without_any_granted_key() {
    for (visible, needs) in [
        (vec![12], KeyRequirements::from([vec![12], vec![30, 31]])),
        (vec![], KeyRequirements::from([vec![30, 31]])),
    ] {
        let vault = Vault {
            visible: visible.clone(),
            announced: true,
            states: [
                (30, Ok(OwnRecordState::Absent)),
                (31, Ok(OwnRecordState::Absent)),
            ]
            .into(),
            ..Vault::default()
        };
        let keys = snapshot(&vault, &needs).await.unwrap();
        assert_eq!(keys.deployment.has_key(12), !visible.is_empty());
        assert!(!keys.deployment.has_key(30) && !keys.deployment.has_key(31));
        assert!(keys.absent.covers(&[30, 31]));
        let probes: BTreeSet<_> = vault.probes.lock().unwrap().iter().cloned().collect();
        assert_eq!(probes, [credential_id(30), credential_id(31)].into());
        assert_eq!(
            *vault.reads.lock().unwrap(),
            visible.into_iter().map(credential_id).collect::<Vec<_>>()
        );
    }
}

#[tokio::test]
async fn absence_proof_cannot_excuse_an_unknown_alternate_or_a_listed_record() {
    let vault = Vault {
        announced: true,
        states: [
            (9, Ok(OwnRecordState::Absent)),
            (30, Ok(OwnRecordState::Absent)),
        ]
        .into(),
        ..Vault::default()
    };
    for needs in [
        KeyRequirements::from([vec![30, 31]]),
        KeyRequirements::from([vec![9]]),
    ] {
        assert_eq!(
            snapshot(&vault, &needs).await.err(),
            Some(AccessError::Coverage { numbers: 1 })
        );
    }
    assert!(vault.reads.lock().unwrap().is_empty());
}

#[tokio::test]
async fn only_absent_vault_state_can_excuse_a_missing_key() {
    for (state, expected) in [
        (
            Ok(OwnRecordState::Available),
            AccessError::Coverage { numbers: 1 },
        ),
        (
            Ok(OwnRecordState::NoPermission),
            AccessError::Coverage { numbers: 1 },
        ),
        (
            Ok(OwnRecordState::Retired),
            AccessError::Coverage { numbers: 1 },
        ),
        (
            Ok(OwnRecordState::Unreadable),
            AccessError::Coverage { numbers: 1 },
        ),
        (
            Err(VaultError::NotFound),
            AccessError::Coverage { numbers: 1 },
        ),
        (Err(VaultError::VaultLocked), AccessError::Locked),
        (
            Err(VaultError::Transport("offline".into())),
            AccessError::Listing,
        ),
    ] {
        let vault = Vault {
            announced: true,
            states: [(30, state)].into(),
            ..Vault::default()
        };
        let needs = KeyRequirements::from([vec![30]]);
        assert_eq!(snapshot(&vault, &needs).await.err(), Some(expected));
        assert_eq!(*vault.probes.lock().unwrap(), [credential_id(30)]);
        assert!(vault.reads.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn locked_vault_proves_nothing_until_it_opens() {
    let mut vault = Vault {
        locked: true,
        visible: vec![12],
        announced: true,
        states: [(30, Ok(OwnRecordState::Absent))].into(),
        ..Vault::default()
    };
    let needs = KeyRequirements::from([vec![12], vec![30]]);
    assert_eq!(
        snapshot(&vault, &needs).await.err(),
        Some(AccessError::Locked)
    );
    assert!(vault.probes.lock().unwrap().is_empty());
    assert!(vault.reads.lock().unwrap().is_empty());

    vault.locked = false;
    let keys = snapshot(&vault, &needs).await.unwrap();
    assert!(keys.absent.covers(&[30]));
    assert!(keys.deployment.has_key(12));
}

#[tokio::test]
async fn a_vault_read_failure_blocks_restore_even_with_confirmed_absence() {
    let vault = Vault {
        visible: vec![12, 13],
        unreachable: Some(13),
        announced: true,
        states: [(30, Ok(OwnRecordState::Absent))].into(),
        ..Vault::default()
    };
    let needs = KeyRequirements::from([vec![12], vec![30]]);
    assert_eq!(
        snapshot(&vault, &needs).await.err(),
        Some(AccessError::Listing)
    );
}
