//! Shared TLS setup for provider connections.

use std::sync::{Arc, OnceLock};

use rustls::ClientConfig;

/// Select AWS-LC for rustls clients, preferring hybrid X25519MLKEM768 key exchange.
///
/// The first installation wins. Calling this again is safe, so entry points and
/// client constructors can both use it without depending on startup order.
pub fn install_crypto_provider() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

/// The AWS-LC crypto provider, the same one that [`install_crypto_provider`] installs. TLS settings
/// take it from here and not from the process default, which someone else may have set to a
/// provider without hybrid key exchange or with other signature schemes.
pub(crate) fn crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

/// The certificate check and protocol defaults shared by every TLS connection this
/// process makes to providers. Built once per process: clones share the `Arc` verifier
/// and rustls's in-memory session resumption store, so reconnects can resume sessions
/// instead of doing a full handshake each time.
fn shared_config() -> Arc<ClientConfig> {
    static CONFIG: OnceLock<Arc<ClientConfig>> = OnceLock::new();
    CONFIG
        .get_or_init(|| {
            let config = cortexkit_tls::client_config(crypto_provider())
                .expect("the aws-lc-rs default provider supports rustls's default TLS versions");
            Arc::new(config)
        })
        .clone()
}

/// The rustls settings for provider HTTPS clients, built from [`shared_config`].
///
/// ALPN offers `http/1.1` only: reqwest is built without its `http2` feature, so
/// offering `h2` would make a server negotiate a protocol hyper cannot speak.
pub fn http_client_config() -> ClientConfig {
    static HTTP: OnceLock<ClientConfig> = OnceLock::new();
    HTTP.get_or_init(|| {
        let mut config = shared_config().as_ref().clone();
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        config
    })
    .clone()
}

/// The rustls settings for provider WebSocket connections, sharing the process-wide
/// session store and certificate check. ALPN stays empty, as tokio-tungstenite's own
/// default settings leave it: a WebSocket upgrade speaks HTTP/1.1.
pub fn websocket_client_config() -> Arc<ClientConfig> {
    shared_config()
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

    #[test]
    fn client_configs_keep_their_protocols() {
        let http = super::http_client_config();
        assert_eq!(http.alpn_protocols, vec![b"http/1.1".to_vec()]);
        assert!(http.enable_sni);
        assert!(!http.enable_early_data);
        assert_eq!(
            http.crypto_provider().kx_groups[0].name(),
            rustls::NamedGroup::X25519MLKEM768
        );

        let websocket = super::websocket_client_config();
        assert!(websocket.alpn_protocols.is_empty());
        assert!(websocket.enable_sni);
        assert!(!websocket.enable_early_data);
        assert_eq!(
            websocket.crypto_provider().kx_groups[0].name(),
            rustls::NamedGroup::X25519MLKEM768
        );
    }
}
