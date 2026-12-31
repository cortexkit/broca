use super::*;
use crate::store_key::credential_id;
use broca_subc::{vault::ScopedList, VaultError, VaultGet, VaultToken};
use serde_json::json;
use std::sync::Mutex;

#[derive(Default)]
struct Vault {
    visible: Vec<u16>,
    locked: bool,
    unavailable: Option<u16>,
    reads: Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl DeploymentKeySource for Vault {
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
