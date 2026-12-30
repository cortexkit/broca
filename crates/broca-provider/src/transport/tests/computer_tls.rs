//! Live TLS checks of the provider HTTP and WebSocket settings against local servers.
//!
//! `SSL_CERT_FILE` decides what `rustls-native-certs` loads as the computer's list, and
//! `cortexkit_tls` reads that list once per process and remembers `used_computer_list` for
//! the whole process. Every scenario therefore runs in its own child process with its own
//! `SSL_CERT_FILE` (a test root PEM, an unrelated root PEM, or a nonexistent path — never
//! unset, so the real operating system's certificate store is never read or modified).

use super::super::responses_websocket;
use super::computer_tls_certs as certs;
use super::*;
use base64::Engine as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::{HandshakeKind, NamedGroup};
use std::fs::File;
use std::io::{Read, Write};
use std::net::Shutdown;
use std::process::{Command, Stdio};
use std::sync::Mutex;

const CHILD_CASE_ENV: &str = "BROCA_PROVIDER_COMPUTER_TLS_CASE";
const CHILD_TEST_NAME: &str = "transport::tests::computer_tls::computer_tls_child";

#[derive(Clone, Copy)]
enum ServeMode {
    Http,
    WebSocket,
}

#[derive(Debug)]
struct Observed {
    handshake_kind: Option<HandshakeKind>,
    alpn: Option<Vec<u8>>,
    group: Option<NamedGroup>,
    server_name: Option<String>,
    request_head: String,
}

struct TlsServer {
    port: u16,
    observed: Arc<Mutex<Vec<Observed>>>,
}

pub(super) fn server_config(
    cert_b64: &str,
    key_b64: &str,
    alpn: Vec<Vec<u8>>,
    tls12_only: bool,
) -> Arc<rustls::ServerConfig> {
    crate::tls::install_crypto_provider();
    let decode = |text: &str| {
        base64::engine::general_purpose::STANDARD
            .decode(text)
            .expect("test certificate base64")
    };
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = rustls::ServerConfig::builder_with_provider(provider);
    let builder = if tls12_only {
        builder
            .with_protocol_versions(&[&rustls::version::TLS12])
            .expect("TLS 1.2 is supported by aws-lc-rs")
    } else {
        builder
            .with_safe_default_protocol_versions()
            .expect("default TLS versions are supported by aws-lc-rs")
    };
    let mut config = builder
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(decode(cert_b64))],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(decode(key_b64))),
        )
        .expect("test server certificate and key match");
    config.alpn_protocols = alpn;
    Arc::new(config)
}

pub(super) fn read_head<S: Read>(stream: &mut S) -> Option<String> {
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while head.len() < 16 * 1024 {
        match stream.read(&mut byte) {
            Ok(1) => {
                head.push(byte[0]);
                if head.ends_with(b"\r\n\r\n") {
                    return Some(String::from_utf8_lossy(&head).into_owned());
                }
            }
            _ => return None,
        }
    }
    None
}

fn serve_connection(
    mut tcp: std::net::TcpStream,
    config: Arc<rustls::ServerConfig>,
    mode: ServeMode,
    observed: &Mutex<Vec<Observed>>,
) {
    let _ = tcp.set_read_timeout(Some(Duration::from_secs(10)));
    let _ = tcp.set_write_timeout(Some(Duration::from_secs(10)));
    let Ok(mut tls) = rustls::ServerConnection::new(config) else {
        return;
    };
    while tls.is_handshaking() {
        if tls.complete_io(&mut tcp).is_err() {
            return;
        }
    }
    // Flush TLS 1.3 session tickets before answering so a client that reconnects after
    // the answer already holds them in its session store.
    while tls.wants_write() {
        if tls.write_tls(&mut tcp).is_err() {
            return;
        }
    }
    let handshake_kind = tls.handshake_kind();
    let alpn = tls.alpn_protocol().map(<[u8]>::to_vec);
    let group = tls
        .negotiated_key_exchange_group()
        .map(|group| group.name());
    let server_name = tls.server_name().map(str::to_owned);

    let mut stream = rustls::Stream::new(&mut tls, &mut tcp);
    let Some(request_head) = read_head(&mut stream) else {
        return;
    };
    let answer = match mode {
        ServeMode::Http => {
            b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok".to_vec()
        }
        ServeMode::WebSocket => match websocket_answer(&request_head) {
            Some(answer) => answer,
            None => return,
        },
    };
    // Noted before the answer: the client may close as soon as it has what it needs, and then
    // every later write here can fail.
    observed.lock().unwrap().push(Observed {
        handshake_kind,
        alpn,
        group,
        server_name,
        request_head,
    });
    let _ = stream.write_all(&answer);
    let _ = stream.flush();
    tls.send_close_notify();
    // What a closed connection doesn't take stays wanted, so an error has to end this.
    while tls.wants_write() && tls.write_tls(&mut tcp).is_ok() {}
    let _ = tcp.shutdown(Shutdown::Both);
}

/// The accepted upgrade for a request with this head, and one text frame after it.
fn websocket_answer(head: &str) -> Option<Vec<u8>> {
    let key = head.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("sec-websocket-key")
            .then(|| value.trim().to_owned())
    })?;
    let accept = tungstenite::handshake::derive_accept_key(key.as_bytes());
    let mut answer = format!(
        "HTTP/1.1 101 Switching Protocols\r\nupgrade: websocket\r\nconnection: Upgrade\r\nsec-websocket-accept: {accept}\r\n\r\n"
    )
    .into_bytes();
    // One unmasked server text frame ("tls-ok") goes over the upgraded socket too.
    answer.extend([0x81, 6, b't', b'l', b's', b'-', b'o', b'k']);
    Some(answer)
}

fn start_tls_server(
    cert_b64: &str,
    key_b64: &str,
    alpn: Vec<Vec<u8>>,
    mode: ServeMode,
    tls12_only: bool,
) -> TlsServer {
    let config = server_config(cert_b64, key_b64, alpn, tls12_only);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind local TLS listener");
    let port = listener.local_addr().expect("listener address").port();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let thread_observed = Arc::clone(&observed);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(tcp) = stream else { break };
            let config = Arc::clone(&config);
            let observed = Arc::clone(&thread_observed);
            std::thread::spawn(move || serve_connection(tcp, config, mode, &observed));
        }
    });
    TlsServer { port, observed }
}

fn plain_http_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind plain HTTP listener");
    let port = listener.local_addr().expect("listener address").port();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut tcp) = stream else { break };
            let _ = tcp.set_read_timeout(Some(Duration::from_secs(5)));
            if read_head(&mut tcp).is_some() {
                let _ = tcp.write_all(
                    b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok",
                );
            }
        }
    });
    port
}

impl TlsServer {
    fn url(&self) -> String {
        format!("https://localhost:{}", self.port)
    }

    fn expect_observations(&self, count: usize) -> Vec<Observed> {
        broca_test_support::wait_until_sync(
            &format!("{count} server TLS connections to complete"),
            || {
                let observed = self.observed.lock().unwrap();
                if observed.len() >= count {
                    Ok(())
                } else {
                    Err(format!("observed {} connections so far", observed.len()))
                }
            },
        );
        self.observed.lock().unwrap().drain(..).collect()
    }
}

fn socket_request(url: &str) -> PreparedHttpRequest {
    crate::wire::HttpRequest {
        method: crate::wire::HttpMethod::Post,
        url: url.to_owned(),
        headers: vec![("content-type".into(), "application/json".into())],
        body: br#"{"model":"m","input":[]}"#.to_vec(),
    }
    .into()
}

async fn http_get_error(client: &reqwest::Client, url: &str) -> reqwest::Error {
    let error = client
        .get(url)
        .send()
        .await
        .expect_err("certificate refusal must fail the request");
    assert!(error.is_connect(), "expected connect error, got {error:?}");
    error
}

fn refused_code(error: &(dyn std::error::Error + 'static), code: &str) {
    let refused =
        super::super::certificate::refused(error, "test-provider").expect("certificate refusal");
    assert_eq!(refused.provider_code.as_deref(), Some(code), "{refused:?}");
    if code == "tls_untrusted" {
        assert!(
            refused
                .message
                .contains("an issuer that this computer doesn't trust"),
            "{}",
            refused.message
        );
    }
}

async fn expect_http_status_ok(client: &reqwest::Client, url: &str) {
    let response = client
        .get(url)
        .send()
        .await
        .expect("expected request to succeed");
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    assert_eq!(response.text().await.expect("read response body"), "ok");
}

async fn run_child_case(case: &str) {
    match case {
        "http_accepted" => {
            // Server offers h2 and http/1.1; client must pick http/1.1 on every provider pool.
            let server = start_tls_server(
                certs::VALID_CERT,
                certs::VALID_KEY,
                vec![b"h2".to_vec(), b"http/1.1".to_vec()],
                ServeMode::Http,
                false,
            );
            let pools = build_provider_http_client();
            let escape = pools.http1_escape();
            assert!(!cortexkit_tls::used_computer_list());
            expect_http_status_ok(&pools.for_host(false), &server.url()).await;
            expect_http_status_ok(&pools.for_host(true), &server.url()).await;
            expect_http_status_ok(&pools.without_response_decoding(), &server.url()).await;
            expect_http_status_ok(&escape.for_host(false), &server.url()).await;
            assert!(cortexkit_tls::used_computer_list());
            let observed = server.expect_observations(4);
            for entry in &observed {
                assert_eq!(entry.alpn.as_deref(), Some(&b"http/1.1"[..]), "{entry:?}");
                assert_eq!(entry.server_name.as_deref(), Some("localhost"));
                assert_eq!(entry.group, Some(NamedGroup::X25519MLKEM768));
                assert!(
                    entry.request_head.starts_with("GET / HTTP/1.1\r\n"),
                    "{}",
                    entry.request_head
                );
            }

            // TLS 1.2 stays enabled beside TLS 1.3.
            let tls12 = start_tls_server(
                certs::VALID_CERT,
                certs::VALID_KEY,
                vec![b"http/1.1".to_vec()],
                ServeMode::Http,
                true,
            );
            expect_http_status_ok(&pools.for_host(false), &tls12.url()).await;
            assert_eq!(tls12.expect_observations(1).len(), 1);
        }
        "http_refused_untrusted" => {
            let server = start_tls_server(
                certs::VALID_CERT,
                certs::VALID_KEY,
                vec![b"http/1.1".to_vec()],
                ServeMode::Http,
                false,
            );
            let pools = build_provider_http_client();
            let error = http_get_error(&pools.for_host(false), &server.url()).await;
            refused_code(&error, "tls_untrusted");
            let escape = pools.http1_escape();
            let error = http_get_error(&escape.for_host(false), &server.url()).await;
            refused_code(&error, "tls_untrusted");
            assert!(!cortexkit_tls::used_computer_list());
        }
        "http_refused_expired_wrong_host" => {
            let expired = start_tls_server(
                certs::EXPIRED_CERT,
                certs::EXPIRED_KEY,
                vec![b"http/1.1".to_vec()],
                ServeMode::Http,
                false,
            );
            let pools = build_provider_http_client();
            let error = http_get_error(&pools.for_host(false), &expired.url()).await;
            refused_code(&error, "tls_expired");

            let wrong_host = start_tls_server(
                certs::WRONG_HOST_CERT,
                certs::WRONG_HOST_KEY,
                vec![b"http/1.1".to_vec()],
                ServeMode::Http,
                false,
            );
            let error = http_get_error(&pools.for_host(false), &wrong_host.url()).await;
            refused_code(&error, "tls_wrong_host");
            assert!(!cortexkit_tls::used_computer_list());
        }
        "websocket_accepted" => {
            let server = start_tls_server(
                certs::VALID_CERT,
                certs::VALID_KEY,
                vec![b"h2".to_vec(), b"http/1.1".to_vec()],
                ServeMode::WebSocket,
                false,
            );
            assert!(!cortexkit_tls::used_computer_list());
            responses_websocket::connect_for_tls_test(&socket_request(&server.url()))
                .await
                .expect("WebSocket accepts certificate on the computer list");
            assert!(cortexkit_tls::used_computer_list());
            let observed = server.expect_observations(1);
            assert_eq!(observed[0].alpn, None, "WebSocket sends no ALPN");
            assert_eq!(observed[0].server_name.as_deref(), Some("localhost"));
            assert_eq!(observed[0].group, Some(NamedGroup::X25519MLKEM768));
        }
        "websocket_refused_untrusted" => {
            let server = start_tls_server(
                certs::VALID_CERT,
                certs::VALID_KEY,
                vec![b"http/1.1".to_vec()],
                ServeMode::WebSocket,
                false,
            );
            let error = responses_websocket::connect_for_tls_test(&socket_request(&server.url()))
                .await
                .expect_err("WebSocket must refuse unknown issuer");
            refused_code(&error, "tls_untrusted");
            assert!(!cortexkit_tls::used_computer_list());
        }
        "websocket_refused_expired_wrong_host" => {
            let expired = start_tls_server(
                certs::EXPIRED_CERT,
                certs::EXPIRED_KEY,
                vec![b"http/1.1".to_vec()],
                ServeMode::WebSocket,
                false,
            );
            let error = responses_websocket::connect_for_tls_test(&socket_request(&expired.url()))
                .await
                .expect_err("WebSocket must refuse expired certificate");
            refused_code(&error, "tls_expired");

            let wrong_host = start_tls_server(
                certs::WRONG_HOST_CERT,
                certs::WRONG_HOST_KEY,
                vec![b"http/1.1".to_vec()],
                ServeMode::WebSocket,
                false,
            );
            let error =
                responses_websocket::connect_for_tls_test(&socket_request(&wrong_host.url()))
                    .await
                    .expect_err("WebSocket must refuse certificate for another host");
            refused_code(&error, "tls_wrong_host");
            assert!(!cortexkit_tls::used_computer_list());
        }
        "used_computer_list_flag" => {
            assert!(!cortexkit_tls::used_computer_list());
            let pools = build_provider_http_client();
            let _ = crate::tls::websocket_client_config();
            assert!(!cortexkit_tls::used_computer_list());

            // Ordinary plain HTTP request to a local server makes no certificate check.
            let plain = format!("http://127.0.0.1:{}", plain_http_port());
            expect_http_status_ok(&pools.for_host(false), &plain).await;
            assert!(!cortexkit_tls::used_computer_list());

            // A refusal never counts as using the computer's list: this leaf's CA is on
            // neither the built-in list nor this child's `SSL_CERT_FILE` list.
            let unknown = start_tls_server(
                certs::OTHER_CA_LEAF_CERT,
                certs::OTHER_CA_LEAF_KEY,
                vec![b"http/1.1".to_vec()],
                ServeMode::Http,
                false,
            );
            let error = http_get_error(&pools.for_host(false), &unknown.url()).await;
            refused_code(&error, "tls_untrusted");
            assert!(!cortexkit_tls::used_computer_list());

            // Positive control: when the computer's list does accept a certificate, the
            // flag flips in this very process, so the `false` checks above can fail.
            let trusted = start_tls_server(
                certs::VALID_CERT,
                certs::VALID_KEY,
                vec![b"http/1.1".to_vec()],
                ServeMode::Http,
                false,
            );
            expect_http_status_ok(&pools.for_host(false), &trusted.url()).await;
            assert!(cortexkit_tls::used_computer_list());
        }
        "unreadable_computer_list" => {
            // `SSL_CERT_FILE` in this child names a file that does not exist: the crate
            // logs one warning and keeps checking with the built-in list alone.
            let pools = build_provider_http_client();
            let server = start_tls_server(
                certs::VALID_CERT,
                certs::VALID_KEY,
                vec![b"http/1.1".to_vec()],
                ServeMode::Http,
                false,
            );
            let error = http_get_error(&pools.for_host(false), &server.url()).await;
            refused_code(&error, "tls_untrusted");
            assert!(!cortexkit_tls::used_computer_list());
        }
        "session_resumption" => {
            // TLS 1.2 resumption completes within the handshake, so no ticket read is needed.
            let http = start_tls_server(
                certs::VALID_CERT,
                certs::VALID_KEY,
                vec![b"http/1.1".to_vec()],
                ServeMode::Http,
                true,
            );
            let first_pool = build_provider_http_client();
            let second_pool = build_provider_http_client();
            expect_http_status_ok(&first_pool.for_host(false), &http.url()).await;
            expect_http_status_ok(&second_pool.for_host(false), &http.url()).await;
            let observed = http.expect_observations(2);
            assert_eq!(observed[0].handshake_kind, Some(HandshakeKind::Full));
            assert_eq!(observed[1].handshake_kind, Some(HandshakeKind::Resumed));

            let ws = start_tls_server(
                certs::VALID_CERT,
                certs::VALID_KEY,
                Vec::new(),
                ServeMode::WebSocket,
                true,
            );
            responses_websocket::connect_for_tls_test(&socket_request(&ws.url()))
                .await
                .expect("first WebSocket TLS handshake");
            responses_websocket::connect_for_tls_test(&socket_request(&ws.url()))
                .await
                .expect("second WebSocket TLS handshake");
            let observed = ws.expect_observations(2);
            assert_eq!(observed[0].handshake_kind, Some(HandshakeKind::Full));
            assert_eq!(observed[1].handshake_kind, Some(HandshakeKind::Resumed));
        }
        other => panic!("unknown computer TLS child case {other}"),
    }
}

/// Re-executes this test binary with one scenario and an explicit `SSL_CERT_FILE`.
fn run_in_child(case: &str, ssl_cert_file_contents: Option<&str>, nonexistent_file: bool) {
    let scratch = broca_test_support::scratch_root();
    let unique = format!(
        "{case}-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    );
    let cert_path = scratch.join(format!("{unique}-roots.pem"));
    if nonexistent_file {
        assert!(!cert_path.exists());
    } else {
        std::fs::write(
            &cert_path,
            ssl_cert_file_contents.expect("PEM contents when file should exist"),
        )
        .expect("write test root PEM");
    }
    run_child(
        CHILD_TEST_NAME,
        &[
            (CHILD_CASE_ENV, std::ffi::OsStr::new(case)),
            ("SSL_CERT_FILE", cert_path.as_os_str()),
        ],
    );
    if !nonexistent_file {
        let _ = std::fs::remove_file(&cert_path);
    }
}

/// Runs the test `name` of this binary in a process of its own that has `variables` and none of
/// this one's proxy settings. The variables' values name the case in a failure.
pub(in crate::transport) fn run_child(name: &str, variables: &[(&str, &std::ffi::OsStr)]) {
    let scratch = broca_test_support::scratch_root();
    let case = variables[0].1.to_string_lossy();
    let started = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    let unique = format!("{case}-{}", started.as_nanos());
    let stdout_path = scratch.join(format!("{unique}.stdout"));
    let stderr_path = scratch.join(format!("{unique}.stderr"));
    let stdout_file = File::create(&stdout_path).expect("create child stdout file");
    let stderr_file = File::create(&stderr_path).expect("create child stderr file");

    let mut command = Command::new(std::env::current_exe().expect("current test binary"));
    for proxy in ["http_proxy", "https_proxy", "all_proxy", "no_proxy"] {
        command
            .env_remove(proxy)
            .env_remove(proxy.to_ascii_uppercase());
    }
    command
        .arg("--exact")
        .arg(name)
        .arg("--nocapture")
        .arg("--test-threads=1")
        .env_remove("SSL_CERT_DIR")
        .envs(variables.iter().copied())
        .stdout(Stdio::from(stdout_file))
        .stderr(Stdio::from(stderr_file));
    let mut child = command.spawn().expect("spawn the test's child process");
    let deadline = std::time::Instant::now() + broca_test_support::EVENT_HANG_GUARD;
    let mut timed_out = true;
    while std::time::Instant::now() < deadline {
        if child.try_wait().expect("poll child exit").is_some() {
            timed_out = false;
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    if timed_out {
        let _ = child.kill();
    }
    let status = child.wait().expect("wait for child exit");
    let stdout = std::fs::read_to_string(&stdout_path).unwrap_or_default();
    let stderr = std::fs::read_to_string(&stderr_path).unwrap_or_default();
    let _ = std::fs::remove_file(&stdout_path);
    let _ = std::fs::remove_file(&stderr_path);
    assert!(
        !timed_out && status.success() && stdout.contains("1 passed"),
        "child case {case} failed (timed_out={timed_out}, status={status})\nstdout:\n{stdout}\nstderr:\n{stderr}"
    );
}

/// Child runner spawned by the tests below. In a normal `cargo test` or nextest run it
/// returns at once without touching any certificate list: it runs a scenario only when a
/// parent test supplies both this environment variable and `SSL_CERT_FILE`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn computer_tls_child() {
    let Ok(case) = std::env::var(CHILD_CASE_ENV) else {
        return;
    };
    assert!(
        std::env::var_os("SSL_CERT_FILE").is_some(),
        "child case must pin SSL_CERT_FILE explicitly"
    );
    broca_test_support::event_timeout(
        &format!("computer TLS child case {case}"),
        run_child_case(&case),
        || format!("child case {case} did not finish"),
    )
    .await
    .unwrap_or_else(|_| panic!("timed out in child case {case}"));
}

#[test]
fn http_accepts_certificate_from_computer_list_and_negotiates_http1_1_and_pq() {
    run_in_child("http_accepted", Some(certs::COMPUTER_CA_PEM), false);
}

#[test]
fn http_refuses_unknown_issuer_as_tls_untrusted_without_computer_authority() {
    run_in_child("http_refused_untrusted", Some(certs::OTHER_CA_PEM), false);
}

#[test]
fn http_refuses_expired_and_wrong_host_even_when_authority_on_computer_list() {
    run_in_child(
        "http_refused_expired_wrong_host",
        Some(certs::COMPUTER_CA_PEM),
        false,
    );
}

#[test]
fn websocket_accepts_certificate_from_computer_list() {
    run_in_child("websocket_accepted", Some(certs::COMPUTER_CA_PEM), false);
}

#[test]
fn websocket_refuses_unknown_issuer_as_tls_untrusted_without_computer_authority() {
    run_in_child(
        "websocket_refused_untrusted",
        Some(certs::OTHER_CA_PEM),
        false,
    );
}

#[test]
fn websocket_refuses_expired_and_wrong_host_even_when_authority_on_computer_list() {
    run_in_child(
        "websocket_refused_expired_wrong_host",
        Some(certs::COMPUTER_CA_PEM),
        false,
    );
}

#[test]
fn used_computer_list_stays_false_until_computer_list_accepts_a_certificate() {
    run_in_child(
        "used_computer_list_flag",
        Some(certs::COMPUTER_CA_PEM),
        false,
    );
}

#[test]
fn unreadable_computer_list_leaves_only_built_in_roots_and_tls_untrusted() {
    run_in_child("unreadable_computer_list", None, true);
}

#[test]
fn tls_session_resumption_is_shared_across_http_pools_and_websocket_connects() {
    run_in_child("session_resumption", Some(certs::COMPUTER_CA_PEM), false);
}
