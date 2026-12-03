// This test runs alone so no other test can install a process-wide TLS crypto provider.
#[test]
fn provider_http_client_builds_before_main_installs_tls() {
    assert!(rustls::crypto::CryptoProvider::get_default().is_none());
    let _client = broca_provider::build_provider_http_client();
}
