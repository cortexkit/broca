//! Steps on a computer that has a proxy. The proxy is a small one of our own, and each test runs
//! in a process of its own that sets the proxy variables itself, so neither the settings of the
//! computer that runs the tests nor a real proxy ever counts. The host names lead nowhere: a
//! connection that went around the proxy would fail.

use super::super::certificate::{HostRefusals, Refusal};
use super::super::network::{Dial, Network};
use super::computer_tls::{read_head, run_child, server_config};
use super::computer_tls_certs as certs;
use super::*;
use crate::proxy::tests::OWN_VARIABLES;
use std::ffi::OsStr;
use std::io::{Read, Write};
use tokio::net::TcpStream;

/// Name and password of the proxy, which must stand in no text.
const NAME: &str = "person-at-work";
const PASSWORD: &str = "pass-of-the-proxy";

/// What the proxy does with a request.
#[derive(Clone, Copy, Debug)]
pub(in crate::transport) enum Answer {
    /// Connects to the server behind it, whatever name was asked for.
    Forward,
    /// The status line and headers of a refusal.
    Refuse(&'static str),
    Close,
    /// Keeps the connection and says nothing.
    Silence,
}

pub(in crate::transport) const FORBIDDEN: Answer = Answer::Refuse("403 Forbidden\r\n");
const SIGN_IN: Answer =
    Answer::Refuse("407 Proxy Authentication Required\r\nProxy-Authenticate: Basic\r\n");

pub(in crate::transport) struct TestProxy {
    pub(in crate::transport) port: u16,
    /// The head of every request it got.
    heads: Arc<Mutex<Vec<String>>>,
}

impl TestProxy {
    /// `answer` decides by the request's method. `server` is the port behind the proxy.
    pub(in crate::transport) async fn start(
        server: u16,
        answer: impl Fn(&str) -> Answer + Send + Sync + 'static,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let heads = Arc::new(Mutex::new(Vec::new()));
        let (seen, answer) = (Arc::clone(&heads), Arc::new(answer));
        tokio::spawn(async move {
            while let Ok((mut client, _)) = listener.accept().await {
                let (seen, answer) = (Arc::clone(&seen), Arc::clone(&answer));
                tokio::spawn(async move {
                    let mut head = Vec::new();
                    while !head.ends_with(b"\r\n\r\n") {
                        let Ok(byte) = client.read_u8().await else {
                            return;
                        };
                        head.push(byte);
                    }
                    let text = String::from_utf8(head.clone()).unwrap();
                    let method = text.split(' ').next().unwrap().to_owned();
                    seen.lock().unwrap().push(text);
                    match answer(&method) {
                        Answer::Forward => {
                            let mut server =
                                TcpStream::connect(("127.0.0.1", server)).await.unwrap();
                            if method == "CONNECT" {
                                let opened = b"HTTP/1.1 200 OK\r\n\r\n";
                                client.write_all(opened).await.unwrap();
                            } else {
                                server.write_all(&head).await.unwrap();
                            }
                            let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
                        }
                        Answer::Refuse(status) => {
                            let answer = format!("HTTP/1.1 {status}Content-Length: 0\r\n\r\n");
                            let _ = client.write_all(answer.as_bytes()).await;
                        }
                        Answer::Close => {}
                        Answer::Silence => std::future::pending().await,
                    }
                });
            }
        });
        Self { port, heads }
    }

    pub(in crate::transport) fn heads(&self) -> Vec<String> {
        self.heads.lock().unwrap().clone()
    }

    /// The first line of every request it got.
    pub(in crate::transport) fn requests(&self) -> Vec<String> {
        let line = |head: String| head.lines().next().unwrap().to_owned();
        self.heads().into_iter().map(line).collect()
    }
}

/// Makes the proxy at this port the one for every connection of this process. Both kinds are set,
/// so that nothing is left for the computer's own settings.
pub(in crate::transport) fn set_proxy(port: u16) {
    assert!(std::env::var_os(OWN_VARIABLES).is_some());
    for variable in ["HTTPS_PROXY", "HTTP_PROXY"] {
        std::env::set_var(
            variable,
            format!("http://{NAME}:{PASSWORD}@127.0.0.1:{port}"),
        );
    }
}

/// The settings of a TLS server that is `provider.example` for a child process of
/// [`run_child_that_trusts_the_provider`].
pub(in crate::transport) fn tls_config() -> Arc<rustls::ServerConfig> {
    server_config(
        certs::PROXIED_CERT,
        certs::PROXIED_KEY,
        vec![b"http/1.1".to_vec()],
        false,
    )
}

/// An HTTPS server for `provider.example` that answers every request with "success" and counts
/// its connections.
fn https_server() -> (u16, Arc<AtomicUsize>) {
    let config = tls_config();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let connections = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&connections);
    std::thread::spawn(move || {
        for tcp in listener.incoming() {
            count.fetch_add(1, Ordering::SeqCst);
            let mut tls = rustls::ServerConnection::new(Arc::clone(&config)).unwrap();
            let mut tcp = tcp.unwrap();
            let mut stream = rustls::Stream::new(&mut tls, &mut tcp);
            let Some(head) = read_head(&mut stream) else {
                continue;
            };
            let length = head
                .to_ascii_lowercase()
                .lines()
                .find_map(|line| line.strip_prefix("content-length: ")?.parse().ok());
            stream
                .read_exact(&mut vec![0; length.unwrap_or(0)])
                .unwrap();
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 7\r\nConnection: close\r\n\r\nsuccess",
                )
                .unwrap();
            tls.send_close_notify();
            let _ = tls.complete_io(&mut tcp);
        }
    });
    (port, connections)
}

const PROVIDER: &str = "https://provider.example";

async fn step_with(provider: &LiveProvider<RetryTestFamily>) -> Vec<NormalizedEvent> {
    collect_step_events(provider, CancellationToken::new(), None).await
}

async fn assert_step_succeeds(provider: &LiveProvider<RetryTestFamily>) {
    let events = step_with(provider).await;
    assert!(terminal_error_if_any(&events).is_none(), "{events:?}");
    assert_eq!(attempt_records(&events).len(), 1);
}

/// Every pool a request to a provider can take, the ones of the decision models and of the read
/// of ChatGPT's models among them.
async fn every_pool_takes_the_proxy() {
    let (server, connections) = https_server();
    let proxy = TestProxy::start(server, |_| Answer::Forward).await;
    set_proxy(proxy.port);
    let shared = build_provider_http_client();
    let single = super::super::build_single_attempt_http_client();
    let mut pools = 0;
    for client in [&shared, &shared.http1_escape(), &single] {
        for pool in [
            client.for_host(false),
            client.for_host(true),
            client.for_model_host(false, true),
            client.for_model_host(true, true),
            client.without_response_decoding(),
        ] {
            let answer = pool.get(PROVIDER).send().await.unwrap();
            assert_eq!(answer.text().await.unwrap(), "success");
            pools += 1;
        }
    }
    let connect = "CONNECT provider.example:443 HTTP/1.1";
    assert_eq!(proxy.requests(), vec![connect; pools]);
    assert_eq!(connections.load(Ordering::SeqCst), pools);
    // The proxy got the name and password that stand in the variable.
    let sign_in = {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.encode(format!("{NAME}:{PASSWORD}"))
    };
    for head in proxy.heads() {
        let expected = format!(
            "proxy-authorization: basic {}",
            sign_in.to_ascii_lowercase()
        );
        assert!(head.to_ascii_lowercase().contains(&expected), "{head}");
    }
}

async fn the_gzip_fixture_uses_only_its_local_server() {
    let proxy = TestProxy::start(0, |_| FORBIDDEN).await;
    set_proxy(proxy.port);
    let local = ScriptedServer::start(vec![success(), success()]).await;
    let address: std::net::SocketAddr = local.url.strip_prefix("http://").unwrap().parse().unwrap();
    let url = format!("http://api.anthropic.com:{}", address.port());
    assert!(crate::proxy::for_url(&reqwest::Url::parse(&url).unwrap()).is_some());

    let client = ProviderHttpClient::resolving_anthropic_api_to(address, true);
    for pool in [
        client.for_host(true),
        client.http1_escape().for_model_host(true, true),
    ] {
        let reply = pool.post(&url).body("fixture").send().await.unwrap();
        assert!(
            proxy.requests().is_empty(),
            "the mock request reached the proxy"
        );
        assert_eq!(reply.status(), 200);
    }
    assert_eq!(local.request_bodies().len(), 2);
}

async fn a_step_takes_the_proxy_and_a_private_address_does_not() {
    let (server, connections) = https_server();
    let proxy = TestProxy::start(server, |_| Answer::Forward).await;
    set_proxy(proxy.port);
    assert_step_succeeds(&retry_test_provider_at(PROVIDER.into())).await;
    assert_eq!(proxy.requests(), ["CONNECT provider.example:443 HTTP/1.1"]);
    assert_eq!(connections.load(Ordering::SeqCst), 1);

    let local = ScriptedServer::start(vec![success()]).await;
    assert_step_succeeds(&retry_test_provider_at(local.url.clone())).await;
    assert_eq!(local.request_bodies().len(), 1);
    assert_eq!(proxy.requests().len(), 1, "a private address goes direct");
}

fn success() -> ScriptResponse {
    ScriptResponse::Http {
        status: 200,
        headers: Vec::new(),
        body: b"success",
    }
}

/// The settings change between two steps of one client: the next connection takes the new proxy,
/// and one that goes direct after that takes none.
async fn a_change_of_the_settings_counts_for_the_next_connection() {
    let (server, connections) = https_server();
    let before = TestProxy::start(server, |_| Answer::Forward).await;
    let after = TestProxy::start(server, |_| Answer::Forward).await;
    let provider = retry_test_provider_at(PROVIDER.into());
    set_proxy(before.port);
    assert_step_succeeds(&provider).await;
    assert_eq!((before.heads().len(), after.heads().len()), (1, 0));
    set_proxy(after.port);
    assert_step_succeeds(&provider).await;
    assert_eq!((before.heads().len(), after.heads().len()), (1, 1));
    assert_eq!(connections.load(Ordering::SeqCst), 2);
}

/// [`failing_step`] whose connections are refused by a port where nobody listens. Windows tries such
/// a connection again for about two seconds, and a step of thirty minutes makes more than thirty.
/// So only the first one and those of the last minute are real; the test refuses the others.
async fn step_refused_by_nobody(provider: &mut LiveProvider<RetryTestFamily>) -> Ended {
    let refused_here = Arc::clone(&provider.client.fail_connects);
    failing_step_with(provider, move |attempt, waited| {
        // No wait is longer than a minute, so the step's last attempt is in its last minute.
        let real = attempt == 0 || waited >= THIRTY_MINUTES - Duration::from_secs(60);
        refused_here.store(usize::from(!real), Ordering::SeqCst);
    })
    .await
}

/// Everything a step said and logged, checked for the proxy's name and password.
struct Ended {
    error: ProviderError,
    attempts: usize,
    waited: Duration,
}

/// Calls `run` before each attempt of a step, with the attempt's number from zero and how long the
/// step has waited until then: the transport asks for a token that is valid now each time.
struct BeforeEachAttempt<F> {
    attempt: AtomicUsize,
    waits: Arc<Mutex<Vec<Duration>>>,
    run: F,
}

impl<F: Fn(usize, Duration) + Send + Sync> crate::transport::CredentialRefresher
    for BeforeEachAttempt<F>
{
    fn refresh_rejected(
        &self,
        _: u16,
    ) -> crate::credential_refresh::RefreshFuture<'_, crate::credential_refresh::RefreshedCredential>
    {
        unreachable!("no request reaches the provider")
    }

    fn refresh_expiring(
        &self,
    ) -> crate::credential_refresh::ExpiringRefreshFuture<
        '_,
        crate::credential_refresh::RefreshedCredential,
    > {
        let waited = self.waits.lock().unwrap().iter().sum();
        (self.run)(self.attempt.fetch_add(1, Ordering::SeqCst), waited);
        Box::pin(async { crate::credential_refresh::ExpiringRefresh::Unavailable })
    }
}

/// Runs one step that can't connect, on virtual time for its waits.
async fn failing_step(provider: &mut LiveProvider<RetryTestFamily>) -> Ended {
    failing_step_with(provider, |_, _| ()).await
}

/// [`failing_step`] that calls `before` as [`BeforeEachAttempt`] says.
async fn failing_step_with(
    provider: &mut LiveProvider<RetryTestFamily>,
    before: impl Fn(usize, Duration) + Send + Sync + 'static,
) -> Ended {
    let waits = use_virtual_retry_waits(provider);
    provider.refresher = Some(Arc::new(BeforeEachAttempt {
        attempt: AtomicUsize::new(0),
        waits: Arc::clone(&waits),
        run: before,
    }));
    provider.retry_clock.virtual_wait_overhead = Some(Duration::ZERO);
    // This process runs nothing else, so every line of it is this step's.
    let logs = broca_test_support::LogCapture::observe(|_| true);
    let events = step_with(provider).await;
    let lines = logs.events();
    assert!(!lines.is_empty());
    let texts = format!("{events:?} {lines:?}");
    for secret in [NAME, PASSWORD] {
        assert!(!texts.contains(secret), "{texts}");
    }
    let attempts = attempt_records(&events);
    for attempt in &attempts {
        assert_eq!(attempt.outcome, AttemptOutcome::ConnectFailed);
    }
    let waited = waits.lock().unwrap().iter().sum();
    Ended {
        error: terminal_error(&events).clone(),
        attempts: attempts.len(),
        waited,
    }
}

const TWO_MINUTES: Duration = Duration::from_secs(120);
const THIRTY_MINUTES: Duration = Duration::from_secs(1800);

const CHECK: &str = "Check the proxy in this computer's network settings or in HTTPS_PROXY, or ask whoever runs the network.";

fn assert_error(ended: &Ended, class: ErrorClass, code: &str, port: u16, rest: &str) {
    assert_eq!(ended.error.class, class, "{:?}", ended.error);
    assert_eq!(ended.error.provider_code.as_deref(), Some(code));
    assert_eq!(
        ended.error.message,
        format!("The proxy 127.0.0.1:{port} that is set on this computer {rest}")
    );
}

async fn a_proxy_that_does_not_answer_is_an_outage() {
    // Every attempt meets this one, so it also shows that naming the proxy costs no time.
    let closes = TestProxy::start(0, |_| Answer::Close).await;
    set_proxy(closes.port);
    let ended = failing_step(&mut retry_test_provider_at(PROVIDER.into())).await;
    assert_unreachable(&ended, closes.port);
    assert_eq!(closes.heads().len(), ended.attempts);

    // The second one is asked without a tunnel: its only connection is the one to the proxy.
    let nobody = ClosedPort::new();
    set_proxy(nobody.port());
    for provider in [PROVIDER, "http://provider.example"] {
        let mut provider = retry_test_provider_at(provider.into());
        let ended = step_refused_by_nobody(&mut provider).await;
        assert_unreachable(&ended, nobody.port());
    }
}

/// The step ended after thirty minutes and names the proxy at `port`.
fn assert_unreachable(ended: &Ended, port: u16) {
    let rest = format!("doesn't answer. {CHECK}");
    assert_error(
        ended,
        ErrorClass::Transient,
        "proxy_unreachable",
        port,
        &rest,
    );
    assert_eq!(ended.waited, THIRTY_MINUTES);
    assert!(ended.attempts > super::super::MAX_ATTEMPTS);
}

/// On a paused clock, which jumps ahead whenever nothing runs. It must not do so before an attempt
/// has reached the proxy, or that attempt ends for another reason. A blocking task holds it still
/// until then; afterwards it jumps to the end of the connection's 30 seconds.
async fn a_silent_proxy_is_named_too() {
    let (reached, until_reached) = std::sync::mpsc::channel();
    let until_reached = Arc::new(Mutex::new(until_reached));
    let proxy = TestProxy::start(0, move |_| {
        reached.send(()).unwrap();
        Answer::Silence
    })
    .await;
    set_proxy(proxy.port);
    tokio::time::pause();
    let mut provider = retry_test_provider_at(PROVIDER.into());
    let ended = failing_step_with(&mut provider, move |_, _| {
        let until_reached = Arc::clone(&until_reached);
        tokio::task::spawn_blocking(move || until_reached.lock().unwrap().recv());
    })
    .await;
    let rest = format!("didn't open the connection in time. {CHECK}");
    let port = proxy.port;
    assert_error(
        &ended,
        ErrorClass::Transient,
        "proxy_unreachable",
        port,
        &rest,
    );
    assert!(ended.attempts > 1);
}

const WANTS_SIGN_IN: &str = "wants a sign-in (407). Set a name and password in HTTPS_PROXY, or ask whoever runs the network.";
const REFUSES: &str = "refuses connections to provider.example, or can't reach it itself. Ask whoever runs the network to allow it, or change the proxy in this computer's network settings or in HTTPS_PROXY.";

async fn a_refusal_of_the_proxy_ends_the_step_after_two_minutes_and_the_next_at_once() {
    for (answer, code, rest) in [
        (FORBIDDEN, "proxy_refused", REFUSES),
        (SIGN_IN, "proxy_wants_sign_in", WANTS_SIGN_IN),
    ] {
        let proxy = TestProxy::start(0, move |_| answer).await;
        set_proxy(proxy.port);
        let mut provider = retry_test_provider_at(PROVIDER.into());
        let ended = failing_step(&mut provider).await;
        assert_error(&ended, ErrorClass::Permanent, code, proxy.port, rest);
        assert_eq!(ended.waited, TWO_MINUTES);
        assert!(ended.attempts > 1);

        let ended = failing_step(&mut provider).await;
        assert_error(&ended, ErrorClass::Permanent, code, proxy.port, rest);
        assert_eq!((ended.attempts, ended.waited), (1, Duration::ZERO));

        // Another proxy is another cause.
        let other = TestProxy::start(0, move |_| answer).await;
        set_proxy(other.port);
        let ended = failing_step(&mut provider).await;
        assert_error(&ended, ErrorClass::Permanent, code, other.port, rest);
        assert_eq!(ended.waited, TWO_MINUTES);

        // A proxy may refuse a host that answered before because the line behind it is down. A
        // sign-in that it wants is never an outage.
        provider.client.refusals.answered(PROVIDER);
        let ended = failing_step(&mut provider).await;
        assert_error(&ended, ErrorClass::Permanent, code, other.port, rest);
        let expected = if code == "proxy_refused" {
            THIRTY_MINUTES
        } else {
            TWO_MINUTES
        };
        assert_eq!(ended.waited, expected, "{code}");
    }
}

/// What refuses the connection changes while a step waits: the same proxy wants something else, or
/// another proxy is set that says the same. That is a new cause, so its two minutes start afresh.
async fn a_new_cause_within_a_step_starts_the_two_minutes_afresh() {
    const BEFORE: usize = 3;
    for (first, then, other_proxy, code, rest) in [
        (
            FORBIDDEN,
            SIGN_IN,
            false,
            "proxy_wants_sign_in",
            WANTS_SIGN_IN,
        ),
        (SIGN_IN, FORBIDDEN, false, "proxy_refused", REFUSES),
        (FORBIDDEN, FORBIDDEN, true, "proxy_refused", REFUSES),
        (SIGN_IN, SIGN_IN, true, "proxy_wants_sign_in", WANTS_SIGN_IN),
    ] {
        let other = TestProxy::start(0, move |_| then).await;
        let asked = AtomicUsize::new(0);
        let proxy = TestProxy::start(0, move |_| {
            if asked.fetch_add(1, Ordering::SeqCst) < BEFORE {
                first
            } else {
                then
            }
        })
        .await;
        set_proxy(proxy.port);
        let mut provider = retry_test_provider_at(PROVIDER.into());
        let next = other.port;
        let ended = failing_step_with(&mut provider, move |attempt, _| {
            if other_proxy && attempt == BEFORE {
                set_proxy(next);
            }
        })
        .await;
        let port = if other_proxy { other.port } else { proxy.port };
        assert_error(&ended, ErrorClass::Permanent, code, port, rest);
        if other_proxy {
            assert_eq!(proxy.heads().len(), BEFORE);
        }
        // One wait follows each refusal, so these are the ones after the new cause.
        let waits = provider.retry_clock.virtual_waits.as_ref().unwrap();
        let waits = waits.lock().unwrap();
        assert!(waits[..BEFORE].iter().sum::<Duration>() > Duration::ZERO);
        assert_eq!(
            waits[BEFORE..].iter().sum::<Duration>(),
            TWO_MINUTES,
            "{code}, another proxy: {other_proxy}: {waits:?}"
        );
    }
}

/// Reaches only the host that every installation knows, and keeps what it was asked.
struct OnlyTheCommonHost(Arc<Mutex<Vec<String>>>);

#[async_trait::async_trait]
impl Dial for OnlyTheCommonHost {
    async fn connects(&self, host: &str, port: u16) -> bool {
        self.0.lock().unwrap().push(format!("{host}:{port}"));
        host == "models.cortexkit.io"
    }
}

/// A laptop at home that still has the company's proxy set: it has a network, so the step ends
/// after thirty minutes, and the error names the proxy.
async fn a_proxy_of_another_network_is_named_after_thirty_minutes() {
    let closes = TestProxy::start(0, |_| Answer::Close).await;
    let port = closes.port;
    set_proxy(port);
    let mut provider = retry_test_provider_at(PROVIDER.into());
    let asked = Arc::new(Mutex::new(Vec::new()));
    // The proxy that is asked is the one the variables name.
    let mut network = Network::default();
    network.set_dial(OnlyTheCommonHost(Arc::clone(&asked)));
    provider.client.network = Arc::new(network);
    let waits = use_virtual_retry_waits(&mut provider);
    provider.retry_clock.virtual_wait_overhead = Some(Duration::ZERO);
    let mut step = broca_core::Provider::step_with_shutdown_seal(
        &provider,
        StepId(1),
        Arc::new(CallOptions::new(Vec::new())),
        CancellationToken::new(),
        None,
        broca_core::ShutdownSeal::default().waiting_out_outages(),
    )
    .await;
    let mut events = Vec::new();
    while let Some(event) = step.recv().await {
        events.push(event);
    }
    let ended = Ended {
        error: terminal_error(&events).clone(),
        attempts: attempt_records(&events).len(),
        waited: waits.lock().unwrap().iter().sum(),
    };
    let rest = format!("doesn't answer. {CHECK}");
    assert_error(
        &ended,
        ErrorClass::Transient,
        "proxy_unreachable",
        port,
        &rest,
    );
    assert_eq!(ended.waited, THIRTY_MINUTES);
    let mut asked = asked.lock().unwrap().clone();
    asked.sort();
    asked.dedup();
    assert_eq!(
        asked,
        [
            format!("127.0.0.1:{port}"),
            "models.cortexkit.io:443".into()
        ]
    );
}

/// A setting that can't be used is no reason to connect directly.
async fn a_proxy_of_an_unknown_kind_is_an_error() {
    for (setting, proxy) in [
        ("socks4://127.0.0.1:1080", "The proxy 127.0.0.1:1080 that"),
        ("http://127.0.0.1:port", "The proxy that"),
    ] {
        for variable in ["HTTPS_PROXY", "HTTP_PROXY"] {
            std::env::set_var(variable, setting);
        }
        let mut provider = retry_test_provider_at(PROVIDER.into());
        let ended = failing_step(&mut provider).await;
        assert_eq!(
            ended.error.provider_code.as_deref(),
            Some("proxy_unreachable")
        );
        assert_eq!(
            ended.error.message,
            format!("{proxy} is set on this computer can't be used: only HTTP, HTTPS and SOCKS5 proxies with a valid address work. {CHECK}")
        );
    }
}

/// Sets a proxy whose address has a typing error that makes it no address at all, which reqwest
/// can't read.
pub(in crate::transport) fn set_mistyped_proxy() {
    for variable in ["HTTPS_PROXY", "HTTP_PROXY"] {
        let setting = format!("http://{NAME}:{PASSWORD}@203.0.113.999:8080");
        std::env::set_var(variable, setting);
    }
}

/// What a step says that ended because of [`set_mistyped_proxy`].
pub(in crate::transport) fn assert_mistyped(error: &ProviderError) {
    assert_eq!(error.class, ErrorClass::Transient, "{error:?}");
    assert_eq!(error.provider_code.as_deref(), Some("proxy_unreachable"));
    assert_eq!(
        error.message,
        format!("The proxy that is set on this computer can't be used: only HTTP, HTTPS and SOCKS5 proxies with a valid address work. {CHECK}")
    );
}

/// A client that reaches `provider.example` directly at this port, if nothing keeps it from that.
pub(in crate::transport) fn client_that_could_go_direct(
    port: u16,
) -> super::super::ProviderHttpClient {
    let direct = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    super::super::ProviderHttpClient::build(
        move || super::super::provider_client_builder().resolve("provider.example", direct),
        super::super::request_gzip::RequestGzipPolicy::isolated(false),
    )
}

/// A direct connection would work here, and it must not be made.
async fn a_mistyped_address_leads_nowhere() {
    let (server, connections) = https_server();
    let client = client_that_could_go_direct(server);
    let url = format!("{PROVIDER}:{server}");
    set_mistyped_proxy();
    for anthropic in [false, true] {
        for journaled in [false, true] {
            let pool = client.for_model_host(anthropic, journaled);
            let error = pool.get(&url).send().await.unwrap_err();
            assert!(error.is_connect(), "{error:?}");
        }
    }
    let mut provider = retry_test_provider_at(url);
    provider.client = client;
    assert_mistyped(&failing_step(&mut provider).await.error);
    assert_eq!(
        connections.load(Ordering::SeqCst),
        0,
        "went around the proxy"
    );

    // Without the proxy the same client does reach the server.
    std::env::set_var("NO_PROXY", "provider.example");
    provider.refresher = None;
    assert_step_succeeds(&provider).await;
    assert_eq!(connections.load(Ordering::SeqCst), 1);
}

/// The scenario that a parent test below names; without one there is nothing to do.
#[tokio::test]
async fn proxy_child() {
    let Some(case) = std::env::var_os(OWN_VARIABLES) else {
        return;
    };
    match case.to_str().unwrap() {
        "pools" => every_pool_takes_the_proxy().await,
        "gzip" => the_gzip_fixture_uses_only_its_local_server().await,
        "step" => a_step_takes_the_proxy_and_a_private_address_does_not().await,
        "change" => a_change_of_the_settings_counts_for_the_next_connection().await,
        "unreachable" => a_proxy_that_does_not_answer_is_an_outage().await,
        "silent" => a_silent_proxy_is_named_too().await,
        "refusals" => {
            a_refusal_of_the_proxy_ends_the_step_after_two_minutes_and_the_next_at_once().await
        }
        "new_cause" => a_new_cause_within_a_step_starts_the_two_minutes_afresh().await,
        "another_network" => a_proxy_of_another_network_is_named_after_thirty_minutes().await,
        "unusable" => a_proxy_of_an_unknown_kind_is_an_error().await,
        "mistyped" => a_mistyped_address_leads_nowhere().await,
        other => panic!("unknown case {other}"),
    }
}

/// Runs the test `child` for `case` in a process of its own whose proxy is still unset and which
/// trusts the certificate of `provider.example`.
pub(in crate::transport) fn run_child_that_trusts_the_provider(child: &str, case: &str) {
    let authority = broca_test_support::scratch_root().join(format!("proxy-{case}.pem"));
    std::fs::write(&authority, certs::PROXIED_CA_PEM).unwrap();
    run_child(
        child,
        &[
            (OWN_VARIABLES, OsStr::new(case)),
            ("SSL_CERT_FILE", authority.as_os_str()),
        ],
    );
}

fn run(case: &str) {
    run_child_that_trusts_the_provider("transport::tests::proxy::proxy_child", case);
}

#[test]
fn every_connection_pool_takes_the_computers_proxy() {
    run("pools");
}

#[test]
fn the_gzip_client_stays_local_with_a_proxy_configured() {
    run("gzip");
}

#[test]
fn a_step_goes_through_the_proxy_and_a_private_address_directly() {
    run("step");
}

#[test]
fn a_changed_proxy_counts_without_a_restart() {
    run("change");
}

#[test]
fn a_proxy_that_cannot_be_reached_is_named_after_thirty_minutes() {
    run("unreachable");
}

#[test]
fn a_proxy_that_never_answers_is_named() {
    run("silent");
}

#[test]
fn a_proxy_that_refuses_or_wants_a_sign_in_ends_the_step_for_good() {
    run("refusals");
}

#[test]
fn another_proxy_or_refusal_starts_the_two_minutes_afresh() {
    run("new_cause");
}

#[test]
fn the_companys_proxy_is_named_in_another_network() {
    run("another_network");
}

#[test]
fn a_proxy_setting_that_cannot_be_used_is_an_error() {
    run("unusable");
}

#[test]
fn a_mistyped_proxy_address_never_leads_around_the_proxy() {
    run("mistyped");
}

/// Which refusals are the same cause, and what each kind makes of a host that answered before.
#[test]
fn a_refusal_counts_as_given_up_only_for_the_same_cause() {
    let url = "https://provider.example/v1";
    let refused = |proxy: &str| Refusal::ProxyRefused(proxy.into());
    let sign_in = Refusal::ProxyWantsSignIn("a".into());
    let hosts = HostRefusals::default();
    hosts.gave_up(url, refused("a"));
    assert_eq!(hosts.window(url, &refused("a")), Some(Duration::ZERO));
    for other in [refused("b"), sign_in.clone(), Refusal::Certificate] {
        assert_eq!(hosts.window(url, &other), Some(TWO_MINUTES), "{other:?}");
    }
    hosts.answered(url);
    assert_eq!(hosts.window(url, &refused("a")), None);
    assert_eq!(hosts.window(url, &Refusal::Certificate), None);
    assert_eq!(hosts.window(url, &sign_in), Some(TWO_MINUTES));
}
