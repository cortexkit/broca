use broca_provider::workers_ai;

use super::{AuthMode, ResolutionError, WireFamilyId};

pub(super) fn refuse_unresolved_base_url(
    provider: &str,
    base_url: Option<&str>,
    family: WireFamilyId,
    auth: &AuthMode,
    account_id: Option<&str>,
) -> Result<(), ResolutionError> {
    let unresolved = if matches!(auth, AuthMode::Secret(_))
        && account_id.is_some_and(workers_ai::is_account_id)
    {
        direct_url_placeholder(provider, family, base_url)
    } else {
        base_url.and_then(broca_provider::wire::unresolved_url_placeholder)
    };
    if let Some(placeholder) = unresolved {
        return Err(ResolutionError::ProviderUrlUnresolved(
            broca_core::run::ProviderUrlUnresolved {
                provider: provider.to_owned(),
                placeholder: placeholder.to_owned(),
            },
        ));
    }
    Ok(())
}

/// Route discovery has no credential yet. It admits the same account path that resolution
/// can fill once the vault serves a credential, and refuses all other unresolved markers.
pub fn direct_url_placeholder<'a>(
    provider: &str,
    family: WireFamilyId,
    base_url: Option<&'a str>,
) -> Option<&'a str> {
    if provider == workers_ai::PROVIDER_ID && family == WireFamilyId::OpenAiChat {
        base_url.and_then(workers_ai::unresolved_url_placeholder)
    } else {
        base_url.and_then(broca_provider::wire::unresolved_url_placeholder)
    }
}
