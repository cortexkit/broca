//! Where a System One provider's credential comes from: the bearer token, and for a provider
//! that addresses an account in its URL (Cloudflare Workers AI), the account id the vault
//! returns with it. The token is never logged, printed or put into a reply; the account
//! identity is retained only as the usage export's credential attribution.

use std::sync::Arc;

use async_trait::async_trait;

/// A resolved credential: the bearer token and the provider account it belongs to.
///
/// Both are secrets as far as broca's output goes, so `Debug` redacts them. Do not derive it.
#[derive(Clone)]
pub struct ProviderSecret {
    pub token: String,
    /// The provider-side account the vault returned with the token; `None` when it returned
    /// none.
    pub account_id: Option<String>,
    /// The vault's resolved pin, when returned; never a bearer secret.
    pub auth_selection: Option<String>,
    /// The hosts the vault listed with the token; a request carrying it goes only to one.
    pub hosts: broca_provider::credential_hosts::CredentialHosts,
}

impl ProviderSecret {
    /// The refusal message when `endpoint` is not a host this credential's record lists.
    pub fn refuse_endpoint(&self, endpoint: &str) -> Option<String> {
        self.hosts
            .check_url(endpoint)
            .err()
            .map(|error| error.message)
    }
}

impl std::fmt::Debug for ProviderSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProviderSecret")
            .field("token", &"<redacted>")
            .field(
                "account_id",
                &self.account_id.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

/// Why a credential couldn't be read. Either way nothing was sent to the provider.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CredentialError {
    /// The vault refused it: a new sign-in is needed, the record isn't there or isn't granted
    /// to broca, or it can't be used. Asking again won't help.
    Refused(String),
    /// It couldn't be read right now: the vault's listing hasn't loaded yet, or the vault
    /// couldn't be reached, was locked, or failed a refresh it may manage later.
    Unavailable(String),
    /// A model tool may not send with it: its sign-in is not one the vault currently lists as
    /// billed per token. Nothing is wrong with the credential itself, and other callers may
    /// still use it.
    Unbillable(String),
}

impl From<String> for CredentialError {
    fn from(message: String) -> Self {
        Self::Refused(message)
    }
}

impl From<CredentialError> for super::ProviderReply {
    fn from(error: CredentialError) -> Self {
        match error {
            CredentialError::Refused(message) => Self::Credential(message),
            CredentialError::Unavailable(message) => Self::CredentialUnavailable(message),
            CredentialError::Unbillable(message) => Self::Unbillable(message),
        }
    }
}

/// Where a provider's credential comes from.
#[async_trait]
pub trait CredentialSource: Send + Sync {
    /// The credential's id (never its secret), for `auth_failed`'s detail.
    fn credential_id(&self) -> Option<String>;
    /// The bearer token, `None` to send no `authorization` header.
    async fn bearer(&self) -> Result<Option<String>, CredentialError>;
    /// The token with the account it belongs to; `None` when there is no credential at all.
    /// A source that knows no account (a plain API key) needs only [`Self::bearer`].
    async fn secret(&self) -> Result<Option<ProviderSecret>, CredentialError> {
        Ok(self.bearer().await?.map(|token| ProviderSecret {
            token,
            account_id: None,
            auth_selection: self.credential_id(),
            hosts: Default::default(),
        }))
    }
    /// The id of the vault row this source reads, resolved exactly as [`Self::secret`]
    /// resolves it. `None` for a source that reads no vault.
    fn vault_id(&self) -> Result<Option<String>, CredentialError> {
        Ok(None)
    }
}

/// How the vault bills each of its sign-ins, by exact vault id. `None` when the vault gives no
/// current answer for that id.
pub type ChargeBasisLookup = Arc<dyn Fn(&str) -> Option<broca_core::ChargeBasis> + Send + Sync>;

/// Whether `billing` says the sign-in with vault id `vault_id` is billed per token. Without a
/// lookup, or without a current answer for the id, it is not.
pub(crate) fn billed_per_token(billing: Option<&ChargeBasisLookup>, vault_id: &str) -> bool {
    billing.is_some_and(|billing| billing(vault_id) == Some(broca_core::ChargeBasis::MeteredApi))
}

/// The credential a model tool's adapter sends with. Each secret read checks the vault id the
/// token was actually issued for, so a sign-in that stopped being billed per token after the
/// call was admitted (during a consent wait, or between retries) is refused before anything
/// is sent.
pub(crate) struct ToolBilledCredential {
    pub(crate) inner: Arc<dyn CredentialSource>,
    pub(crate) billing: Option<ChargeBasisLookup>,
}

#[async_trait]
impl CredentialSource for ToolBilledCredential {
    fn credential_id(&self) -> Option<String> {
        self.inner.credential_id()
    }

    async fn bearer(&self) -> Result<Option<String>, CredentialError> {
        Ok(self.secret().await?.map(|secret| secret.token))
    }

    async fn secret(&self) -> Result<Option<ProviderSecret>, CredentialError> {
        // A source that presents no credential at all sends no sign-in to bill.
        let Some(secret) = self.inner.secret().await? else {
            return Ok(None);
        };
        let Some(vault_id) = self.inner.vault_id()? else {
            return Err(CredentialError::Unbillable(format!(
                "the credential {} is not a vault sign-in whose billing can be checked",
                self.inner.credential_id().unwrap_or_default()
            )));
        };
        // The vault's resolved id names the row the token was issued for; the addressed id
        // stands in only when the vault returned none.
        let sent = secret.auth_selection.as_deref().unwrap_or(&vault_id);
        if billed_per_token(self.billing.as_ref(), sent) {
            Ok(Some(secret))
        } else {
            Err(CredentialError::Unbillable(format!(
                "the sign-in {sent} is not billed per token"
            )))
        }
    }

    fn vault_id(&self) -> Result<Option<String>, CredentialError> {
        self.inner.vault_id()
    }
}

/// No credential: the requests carry no `authorization` header. Only for a rig whose stand-in
/// provider takes none (broca's mock provider path, where no vault is opened).
pub struct NoCredential;

#[async_trait]
impl CredentialSource for NoCredential {
    fn credential_id(&self) -> Option<String> {
        None
    }

    async fn bearer(&self) -> Result<Option<String>, CredentialError> {
        Ok(None)
    }
}

/// A credential read from the vault by grant, the way a session's run reads its own.
pub struct VaultCredential {
    pub client: Arc<broca_subc::VaultClient>,
    /// The credential's canonical id (for example `apikey:typesafe`), reported in
    /// `auth_failed`'s detail.
    pub credential_id: String,
    /// Fixed sources resolve a broca key from rows; routed sources already name a vault id.
    pub addressing: Option<crate::VaultAddressing>,
}

/// The shortest life a token may have left when it is handed out, so one provider attempt
/// never starts with a token about to expire.
const VAULT_MIN_TTL_MS: i64 = 60_000;

#[async_trait]
impl CredentialSource for VaultCredential {
    fn credential_id(&self) -> Option<String> {
        Some(self.credential_id.clone())
    }

    async fn bearer(&self) -> Result<Option<String>, CredentialError> {
        Ok(self.secret().await?.map(|secret| secret.token))
    }

    async fn secret(&self) -> Result<Option<ProviderSecret>, CredentialError> {
        let vault_id = addressed_vault_id(&self.credential_id, self.addressing.as_ref())?;
        self.client
            .get_scoped(&vault_id, Some(VAULT_MIN_TTL_MS))
            .await
            .result
            .map(|token| {
                Some(ProviderSecret {
                    token: token.token,
                    account_id: token.account_id,
                    auth_selection: token
                        .resolved_credential_id
                        .or_else(|| Some(vault_id.clone())),
                    hosts: broca_provider::credential_hosts::CredentialHosts::from_record(
                        token.hosts.as_deref(),
                    ),
                })
            })
            .map_err(read_error)
    }

    fn vault_id(&self) -> Result<Option<String>, CredentialError> {
        addressed_vault_id(&self.credential_id, self.addressing.as_ref()).map(Some)
    }
}

/// The vault row a credential reads. A fixed source names a broca key (for example
/// `apikey:typesafe`) that `addressing` resolves through the listed rows; a source without
/// addressing already names the vault id.
pub(crate) fn addressed_vault_id(
    credential_id: &str,
    addressing: Option<&crate::VaultAddressing>,
) -> Result<String, CredentialError> {
    let Some(addressing) = addressing else {
        return Ok(credential_id.to_owned());
    };
    let key = crate::CredentialId::parse(credential_id)
        .ok_or_else(|| format!("invalid credential key {credential_id}"))?;
    Ok(addressing
        .vault_id_for(&key)
        .map_err(|error| match error {
            broca_core::RunError::CredentialsUnavailable => {
                CredentialError::Unavailable(error.to_string())
            }
            broca_core::RunError::CredentialAmbiguous { candidate_ids, .. } => {
                CredentialError::Refused(format!(
                    "several {} API keys fit ({}) and this model can use only one. Save the one to \
                     use under the id '{credential_id}', or turn off the others with `ck auth \
                     logout --id <key>`. Then try again.",
                    provider_label(&key.provider),
                    candidate_ids.join(", ")
                ))
            }
            other => CredentialError::Refused(other.to_string()),
        })?
        .ok_or_else(|| {
            format!(
                "there is no active {} API key that Model Runner may use. Add one with `ck auth \
                 login`, then try again.",
                provider_label(&key.provider)
            )
        })?)
}

/// What a person calls the provider of a fixed source, which always reads an API key.
fn provider_label(provider: &str) -> &str {
    match provider {
        "openai" => "OpenAI",
        "typesafe" => "TypeSafe",
        "cloudflare-workers-ai" => "Cloudflare Workers AI",
        other => other,
    }
}

/// A failed vault read as System One answers it: a vault that couldn't answer now
/// (unreachable, locked, a sign-in kept by a computer that is away, a refresh that failed
/// transiently) is unavailable; every other answer
/// means this credential can't be used as it is.
fn read_error(error: broca_subc::VaultError) -> CredentialError {
    let message = error.to_string();
    match error {
        broca_subc::VaultError::RefreshFailed
        | broca_subc::VaultError::VaultLocked
        | broca_subc::VaultError::Unavailable { .. }
        | broca_subc::VaultError::Transport(_) => CredentialError::Unavailable(message),
        _ => CredentialError::Refused(message),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_subc::VaultError;

    #[test]
    fn an_unavailable_credential_answers_as_unavailable_and_a_refused_one_as_refused() {
        use super::super::ProviderReply;
        assert!(matches!(
            ProviderReply::from(CredentialError::Unavailable("down".into())),
            ProviderReply::CredentialUnavailable(_)
        ));
        assert!(matches!(
            ProviderReply::from(CredentialError::Refused("revoked".into())),
            ProviderReply::Credential(_)
        ));
    }

    #[test]
    fn only_a_vault_that_cannot_answer_now_is_unavailable() {
        for error in [
            VaultError::RefreshFailed,
            VaultError::VaultLocked,
            VaultError::Unavailable {
                code: "home_unreachable".into(),
            },
            VaultError::Transport("reset".into()),
        ] {
            assert!(matches!(read_error(error), CredentialError::Unavailable(_)));
        }
        for error in [
            VaultError::NeedsReauth,
            VaultError::NotFound,
            VaultError::Corrupt,
        ] {
            assert!(matches!(read_error(error), CredentialError::Refused(_)));
        }
    }
}
