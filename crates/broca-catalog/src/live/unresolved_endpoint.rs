use super::ResolutionError;

pub(super) fn refuse_unresolved_base_url(
    provider: &str,
    base_url: Option<&str>,
) -> Result<(), ResolutionError> {
    if let Some(placeholder) = base_url.and_then(broca_provider::wire::unresolved_url_placeholder) {
        return Err(ResolutionError::ProviderUrlUnresolved(
            broca_core::run::ProviderUrlUnresolved {
                provider: provider.to_owned(),
                placeholder: placeholder.to_owned(),
            },
        ));
    }
    Ok(())
}
