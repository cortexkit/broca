//! Synthetic vault sign-ins for tests of the model tools' per-token sign-in rule. Nothing here
//! opens a vault or carries a real secret.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use broca_core::ChargeBasis;

use super::credential::{
    addressed_vault_id, ChargeBasisLookup, CredentialError, CredentialSource, ProviderSecret,
};
use super::{ClassifierProvider, ProviderReply};

/// A vault sign-in read by its credential id. With `addressing`, the id is a broca key the
/// listing resolves to a vault row, exactly as a fixed provider's vault credential resolves
/// it; `resolved` is the id the vault answers the read with, when it names one.
pub(crate) struct SignIn {
    pub(crate) credential_id: String,
    pub(crate) addressing: Option<crate::VaultAddressing>,
    pub(crate) resolved: Option<String>,
    /// The provider account the vault returns with the token.
    pub(crate) account: Option<String>,
}

impl SignIn {
    pub(crate) fn row(vault_id: &str) -> Arc<Self> {
        Arc::new(Self {
            credential_id: vault_id.into(),
            addressing: None,
            resolved: None,
            account: None,
        })
    }
}

#[async_trait]
impl CredentialSource for SignIn {
    fn credential_id(&self) -> Option<String> {
        Some(self.credential_id.clone())
    }

    async fn bearer(&self) -> Result<Option<String>, CredentialError> {
        Ok(self.secret().await?.map(|secret| secret.token))
    }

    async fn secret(&self) -> Result<Option<ProviderSecret>, CredentialError> {
        let vault_id = addressed_vault_id(&self.credential_id, self.addressing.as_ref())?;
        Ok(Some(ProviderSecret {
            token: "synthetic-token-not-a-secret".into(),
            account_id: self.account.clone(),
            auth_selection: Some(self.resolved.clone().unwrap_or(vault_id)),
            hosts: Default::default(),
        }))
    }

    fn vault_id(&self) -> Result<Option<String>, CredentialError> {
        addressed_vault_id(&self.credential_id, self.addressing.as_ref()).map(Some)
    }
}

/// A stand-in provider behind a real secret boundary: each call first reads its credential's
/// secret, as the production adapters do, and sends nothing when the read is refused.
pub(crate) struct SignedIn {
    pub(crate) inner: Arc<dyn ClassifierProvider>,
    pub(crate) source: Arc<dyn CredentialSource>,
}

impl SignedIn {
    pub(crate) fn new(
        inner: Arc<dyn ClassifierProvider>,
        source: Arc<dyn CredentialSource>,
    ) -> Arc<Self> {
        Arc::new(Self { inner, source })
    }
}

#[async_trait]
impl ClassifierProvider for SignedIn {
    fn egress_host(&self) -> String {
        self.inner.egress_host()
    }

    fn credential_id(&self) -> Option<String> {
        self.source.credential_id()
    }

    fn credential(&self) -> Option<Arc<dyn CredentialSource>> {
        Some(self.source.clone())
    }

    fn with_credential(
        &self,
        source: Arc<dyn CredentialSource>,
    ) -> Option<Arc<dyn ClassifierProvider>> {
        Some(Self::new(self.inner.clone(), source))
    }

    async fn call(&self, body: String) -> ProviderReply {
        if let Err(error) = self.source.secret().await {
            return error.into();
        }
        self.inner.call(body).await
    }
}

/// A billing answer per vault id that a test can change while calls are in flight, or schedule
/// to change after an id has been looked up a given number of times.
#[derive(Clone, Default)]
pub(crate) struct Billing(Arc<Mutex<Answers>>);

#[derive(Default)]
struct Answers {
    current: HashMap<String, ChargeBasis>,
    lookups: HashMap<String, usize>,
    scheduled: HashMap<String, (usize, Option<ChargeBasis>)>,
}

impl Billing {
    /// Every id in `metered` billed per token.
    pub(crate) fn metered(metered: &[&str]) -> Self {
        let billing = Self::default();
        for id in metered {
            billing.set(id, ChargeBasis::MeteredApi);
        }
        billing
    }

    pub(crate) fn set(&self, vault_id: &str, basis: ChargeBasis) {
        self.0
            .lock()
            .unwrap()
            .current
            .insert(vault_id.into(), basis);
    }

    /// The vault gives no answer for `vault_id` any more.
    pub(crate) fn forget(&self, vault_id: &str) {
        self.0.lock().unwrap().current.remove(vault_id);
    }

    /// Once `vault_id` has been looked up `after` times, it answers `basis` (`None`: no answer).
    pub(crate) fn change_after(&self, vault_id: &str, after: usize, basis: Option<ChargeBasis>) {
        self.0
            .lock()
            .unwrap()
            .scheduled
            .insert(vault_id.into(), (after, basis));
    }

    /// How many times `vault_id` has been looked up.
    pub(crate) fn lookups(&self, vault_id: &str) -> usize {
        self.0
            .lock()
            .unwrap()
            .lookups
            .get(vault_id)
            .copied()
            .unwrap_or(0)
    }

    pub(crate) fn lookup(&self) -> ChargeBasisLookup {
        let answers = self.0.clone();
        Arc::new(move |vault_id| {
            let mut answers = answers.lock().unwrap();
            let seen = answers.lookups.entry(vault_id.into()).or_default();
            *seen += 1;
            let seen = *seen;
            if let Some((after, basis)) = answers.scheduled.get(vault_id).copied() {
                if seen > after {
                    return basis;
                }
            }
            answers.current.get(vault_id).copied()
        })
    }
}
