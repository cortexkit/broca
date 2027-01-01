use super::{AuthMethod, ErrorClass, ModelAttempt, ProviderError, ServedOn};
use super::{GOOGLE_TOS_VIOLATION, OAUTH_NOT_ALLOWED_FOR_ORGANIZATION};

pub(super) fn account_for_report(
    selection: &broca_records::record::AuthSelection,
) -> Option<String> {
    selection.account_ref.clone().or_else(|| {
        let decision = selection.account_decision.as_ref()?;
        let key = selection.credential_id.as_str();
        (selection.auth_method.as_deref() == Some("apikey")
            && decision.routed_ref.as_deref()
                == Some(cortexkit_role_llm_runner::step_events::account_ref(key, key).as_str()))
        .then(|| key.to_owned())
    })
}

pub(super) struct Terminal {
    status: Option<u16>,
    class: ErrorClass,
    method: Option<AuthMethod>,
    pub(super) code: Option<String>,
    pub(super) credential_id: Option<String>,
    error_credential: Option<String>,
    error_account: Option<String>,
}

impl Terminal {
    pub(super) fn new(
        error: &ProviderError,
        method: Option<&str>,
        credential: Option<&str>,
    ) -> Self {
        Self {
            status: error.status,
            class: error.class,
            method: method.and_then(AuthMethod::from_token),
            code: error.provider_code.clone(),
            credential_id: credential
                .or(error.credential_id.as_deref())
                .map(str::to_owned),
            error_credential: error.credential_id.clone(),
            error_account: error.account_ref.clone(),
        }
    }

    pub(super) fn refuses(&self, proof: Option<Proof>, routed: Option<&ServedOn>) -> bool {
        if payment(self.status, self.code.as_deref()) {
            self.code.as_deref() == Some("billing_exhausted")
                && proof.is_some_and(|proof| proof.matches(self, routed))
        } else {
            non_payment(self.code.as_deref(), self.class, self.status, self.method)
        }
    }
}

pub(super) struct Proof {
    status: u16,
    selection: ServedOn,
    account: Option<String>,
}

impl Proof {
    pub(super) fn from_durable_attempt(
        attempt: &ModelAttempt,
        selection: Option<&ServedOn>,
    ) -> Option<Self> {
        Some(Self {
            status: attempt.prepaid_rejection()?.status(),
            selection: selection?.clone(),
            account: attempt.served_account_ref.clone(),
        })
    }

    fn matches(self, terminal: &Terminal, routed: Option<&ServedOn>) -> bool {
        let credential = self.selection.credential_id.as_str();
        if credential.is_empty()
            || terminal.status != Some(self.status)
            || terminal.method != Some(AuthMethod::ApiKey)
            || terminal.credential_id.as_deref() != Some(credential)
            || terminal
                .error_credential
                .as_deref()
                .is_some_and(|id| id != credential)
            || routed.is_some_and(|grant| grant.credential_id != credential)
        {
            return false;
        }
        // A grant can use the credential id in place of a vendor account id.
        let mut accounts = [
            self.account.as_deref(),
            self.selection.account.as_deref(),
            terminal.error_account.as_deref(),
            routed.and_then(|grant| grant.account.as_deref()),
        ]
        .into_iter()
        .flatten()
        .filter(|account| *account != credential);
        accounts
            .next()
            .is_none_or(|first| accounts.all(|account| account == first))
    }
}

pub(super) fn payment(status: Option<u16>, code: Option<&str>) -> bool {
    status == Some(402)
        || matches!(
            code,
            Some("billing_exhausted" | "credit_insufficient" | "insufficient_quota")
        )
}

pub(super) fn stored_refusal(error: &ProviderError, method: AuthMethod) -> bool {
    let code = error.provider_code.as_deref();
    match code {
        Some("credit_insufficient") => false,
        Some("billing_exhausted" | "credential_refused") => true,
        _ => non_payment(code, error.class, error.status, Some(method)),
    }
}

fn non_payment(
    code: Option<&str>,
    class: ErrorClass,
    status: Option<u16>,
    method: Option<AuthMethod>,
) -> bool {
    matches!(
        code,
        Some(
            "account_not_entitled"
                | "usage_not_included"
                | OAUTH_NOT_ALLOWED_FOR_ORGANIZATION
                | GOOGLE_TOS_VIOLATION
        )
    ) || (method.is_some_and(|method| !method.is_subscription())
        && class == ErrorClass::Auth
        && matches!(status, Some(401 | 403)))
}
