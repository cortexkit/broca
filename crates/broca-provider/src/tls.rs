//! Shared TLS setup for provider connections.

/// Select AWS-LC for rustls clients, preferring hybrid X25519MLKEM768 key exchange.
///
/// The first installation wins. Calling this again is safe, so entry points and
/// client constructors can both use it without depending on startup order.
pub fn install_crypto_provider() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

#[cfg(test)]
mod tests {
    #[test]
    fn process_provider_prefers_hybrid_and_retains_x25519() {
        super::install_crypto_provider();
        let provider = rustls::crypto::CryptoProvider::get_default().unwrap();
        let groups = &provider.kx_groups;
        assert_eq!(groups[0].name(), rustls::NamedGroup::X25519MLKEM768);
        assert!(groups
            .iter()
            .any(|group| group.name() == rustls::NamedGroup::X25519));
    }
}
