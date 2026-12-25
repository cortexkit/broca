use super::super::certificate::Refusal;
use super::*;
use base64::Engine as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use std::error::Error;
use std::io::{Read, Write};

/// A certificate for `localhost` signed by its own key, valid until 2126, and that key. Both exist
/// only for these tests: nothing trusts them.
const CERTIFICATE: &str = "MIIBRjCB7aADAgECAgkAiWDG+1nHVnowCgYIKoZIzj0EAwIwFDESMBAGA1UEAwwJbG9jYWxob3N0MCAXDTI2MTIyNDA0NTUzMVoYDzIxMjYxMTMwMDQ1NTMxWjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggqhkjOPQMBBwNCAATMXVEHieot+XWuLtyLqlcZkg7LYtaHxyKpVnKZMRZsNqTLGD9R5Vt8CwgxyrPXMtq/qDJCM/5EezSDNPstRqEdoyYwJDAUBgNVHREEDTALgglsb2NhbGhvc3QwDAYDVR0TAQH/BAIwADAKBggqhkjOPQQDAgNIADBFAiAvUDM6OQADRh3EP2KtvqxoVwNDoUkDWJMdy811+sDFRQIhAN71ooHTG5juJAZvVbl4uyXzzOTORPuqOtzvYTaD84l9";
const KEY: &str = "MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQg+1P4UqK3r0leJ1y9MjP1DMN0vEJ8zYDV+gnwX/lz+XuhRANCAATMXVEHieot+XWuLtyLqlcZkg7LYtaHxyKpVnKZMRZsNqTLGD9R5Vt8CwgxyrPXMtq/qDJCM/5EezSDNPstRqEd";

const UNKNOWN_ISSUER: &str = "comes from an issuer that this computer doesn't trust, usually an antivirus program or a company proxy in between.";

/// Serves TLS with [`CERTIFICATE`] on its own thread for as long as the tests run, and answers
/// whatever gets through the handshake with an empty 200. Returns its address.
pub(in crate::transport) fn untrusted_server() -> String {
    untrusted_server_dropping(None)
}

/// [`untrusted_server`] that closes its `dropped`th connection, counted from zero, before the
/// handshake: a connection that fails without any certificate.
fn untrusted_server_dropping(dropped: Option<usize>) -> String {
    crate::tls::install_crypto_provider();
    let der = |text| {
        base64::engine::general_purpose::STANDARD
            .decode(text)
            .unwrap()
    };
    let config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(der(CERTIFICATE))],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(der(KEY))),
        )
        .unwrap();
    let config = Arc::new(config);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for (nth, stream) in listener.incoming().enumerate() {
            let Ok(mut stream) = stream else { return };
            if dropped == Some(nth) {
                continue;
            }
            let mut tls = rustls::ServerConnection::new(Arc::clone(&config)).unwrap();
            let mut tls = rustls::Stream::new(&mut tls, &mut stream);
            // A client that refuses the certificate ends the handshake, so nothing is answered.
            if tls.read(&mut [0; 1024]).is_ok() {
                let _ = tls.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n");
            }
        }
    });
    format!("https://localhost:{port}")
}

async fn step(provider: &LiveProvider<RetryTestFamily>) -> (ProviderError, usize) {
    let events = collect_step_events(provider, CancellationToken::new(), None).await;
    for attempt in attempt_records(&events) {
        assert_eq!(attempt.outcome, AttemptOutcome::ConnectFailed);
    }
    (
        terminal_error(&events).clone(),
        attempt_records(&events).len(),
    )
}

fn provider_at(url: &str, family: WireFamilyId) -> LiveProvider<RetryTestFamily> {
    let mut provider = retry_test_provider_at(url.to_owned());
    Arc::make_mut(&mut provider.frozen).family_id = family;
    provider
}

/// An antivirus program answers in the provider's place from the first connection on, which the
/// error explains to the person ([`UNKNOWN_ISSUER`]). The step waits two minutes, in case a login page is
/// in the way, and ends with that explanation. The next step isn't held up at all.
#[tokio::test]
async fn an_untrusted_certificate_ends_the_step_after_two_minutes_and_the_next_at_once() {
    let url = untrusted_server();
    for family in [WireFamilyId::OpenAiChat, CODEX_FAMILIES[0]] {
        let mut provider = provider_at(&url, family);
        let waits = use_virtual_retry_waits(&mut provider);
        provider.retry_clock.virtual_wait_overhead = Some(Duration::ZERO);
        let (error, attempts) = step(&provider).await;
        assert_eq!(error.class, ErrorClass::Permanent, "{family:?}: {error:?}");
        assert_eq!(error.provider_code.as_deref(), Some("tls_untrusted"));
        assert!(error.message.ends_with(UNKNOWN_ISSUER), "{error:?}");
        assert!(attempts > 1);
        assert_eq!(
            waits.lock().unwrap().iter().sum::<Duration>(),
            Duration::from_secs(120)
        );

        waits.lock().unwrap().clear();
        let (error, attempts) = step(&provider).await;
        assert_eq!(error.class, ErrorClass::Permanent);
        assert!(error.message.ends_with(UNKNOWN_ISSUER), "{error:?}");
        assert_eq!(attempts, 1);
        assert!(waits.lock().unwrap().is_empty());
    }
}

/// The provider answered earlier, then a hotel's login page takes its place: that is an outage,
/// and the step waits as long as for any other.
#[tokio::test]
async fn a_host_that_answered_before_waits_out_an_outage() {
    let url = untrusted_server();
    let mut provider = provider_at(&url, WireFamilyId::OpenAiChat);
    provider.client.refusals.answered(&url);
    let waits = use_virtual_retry_waits(&mut provider);
    provider.retry_clock.virtual_wait_overhead = Some(Duration::ZERO);
    let (error, _) = step(&provider).await;
    assert_eq!(
        waits.lock().unwrap().iter().sum::<Duration>(),
        Duration::from_secs(1800)
    );
    assert_eq!(error.provider_code.as_deref(), Some("tls_untrusted"));
}

/// The computer has no network at first and then meets the login page: the two minutes count from
/// the first refused certificate, not from the start of the outage.
#[tokio::test]
async fn the_two_minutes_count_from_the_first_refused_certificate() {
    let url = untrusted_server();
    let mut provider = provider_at(&url, WireFamilyId::OpenAiChat);
    let waits = use_virtual_retry_waits(&mut provider);
    provider.retry_clock.virtual_wait_overhead = Some(Duration::ZERO);
    provider.client.fail_connects.store(6, Ordering::SeqCst);
    step(&provider).await;
    let waits = waits.lock().unwrap();
    assert_eq!(
        waits[6..].iter().sum::<Duration>(),
        Duration::from_secs(120)
    );
}

/// The login page's connection fails once without showing a certificate, then its certificate is
/// refused again: the two minutes start afresh after the other failure.
#[tokio::test]
async fn another_failure_starts_the_two_minutes_afresh() {
    let url = untrusted_server_dropping(Some(3));
    let mut provider = provider_at(&url, WireFamilyId::OpenAiChat);
    let waits = use_virtual_retry_waits(&mut provider);
    provider.retry_clock.virtual_wait_overhead = Some(Duration::ZERO);
    let (error, _) = step(&provider).await;
    assert_eq!(error.provider_code.as_deref(), Some("tls_untrusted"));
    let waits = waits.lock().unwrap();
    // Three refused certificates, the closed connection, then only refused certificates.
    assert_eq!(
        waits[4..].iter().sum::<Duration>(),
        Duration::from_secs(120),
        "{waits:?}"
    );
}

/// The HTTP/1.1 client that takes over for one attempt and the shared client know the same
/// hosts, whichever of them learned about one.
#[test]
fn the_http1_client_shares_what_is_known_of_a_host() {
    let shared = build_provider_http_client();
    let escape = shared.http1_escape();
    let url = "https://api.example.com/v1";
    escape.refusals.answered(url);
    assert_eq!(shared.refusals.window(url, &Refusal::Certificate), None);
    shared.refusals.gave_up(url, Refusal::Certificate);
    assert_eq!(
        escape.refusals.window(url, &Refusal::Certificate),
        Some(Duration::ZERO)
    );
}

/// A provider's socket and its HTTPS requests are the same host, with the port written out or
/// not. Another port is another host.
#[test]
fn a_socket_and_https_are_the_same_host() {
    let known = super::super::certificate::HostRefusals::default();
    known.answered("wss://chatgpt.com/backend-api/codex/responses");
    assert_eq!(
        known.window("https://chatgpt.com/other", &Refusal::Certificate),
        None
    );
    assert_eq!(
        known.window("https://chatgpt.com:443/other", &Refusal::Certificate),
        None
    );
    assert_eq!(
        known.window("https://chatgpt.com:8443/other", &Refusal::Certificate),
        Some(Duration::from_secs(120))
    );
}

/// What a certificate is refused for decides the code and the text, wherever in the chain of errors the check's
/// own error stands.
#[test]
fn each_refusal_names_its_reason() {
    use rustls::CertificateError;
    let text = |refused: CertificateError| {
        let wrapped = std::io::Error::other(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            rustls::Error::InvalidCertificate(refused),
        ));
        let wrapped: &(dyn Error + 'static) = &wrapped;
        let error = super::super::certificate::refused(wrapped, "anthropic").unwrap();
        let reason = error
            .message
            .strip_prefix(
                "Model Runner can't connect to anthropic: the security certificate it was shown ",
            )
            .unwrap()
            .to_owned();
        (error.provider_code.unwrap(), reason)
    };
    for (refused, code, reason) in [
        (
            CertificateError::UnknownIssuer,
            "tls_untrusted",
            "comes from an issuer that this computer doesn't trust, usually an antivirus program or a company proxy in between.",
        ),
        (
            CertificateError::BadSignature,
            "tls_untrusted",
            "comes from an issuer that this computer doesn't trust, usually an antivirus program or a company proxy in between.",
        ),
        (
            CertificateError::Expired,
            "tls_expired",
            "has expired, or this computer's clock is wrong.",
        ),
        (
            CertificateError::NotValidYet,
            "tls_expired",
            "isn't valid yet, or this computer's clock is wrong.",
        ),
        (
            CertificateError::NotValidForName,
            "tls_wrong_host",
            "was issued for another address.",
        ),
    ] {
        assert_eq!(text(refused), (code.to_owned(), reason.to_owned()));
    }
    let other = std::io::Error::from(std::io::ErrorKind::ConnectionRefused);
    assert!(super::super::certificate::refused(&other, "anthropic").is_none());
}
