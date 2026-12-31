// ChatGPT's socket and warm on a computer that has a proxy. As in `transport/tests/proxy.rs`, each
// test runs in a process of its own that sets the proxy variables itself, and the host's name leads
// nowhere, so only the proxy can lead to the mock.

use super::super::tests::proxy::{
    assert_mistyped, client_that_could_go_direct, run_child_that_trusts_the_provider,
    set_mistyped_proxy, set_proxy, tls_config, Answer, TestProxy, FORBIDDEN,
};
use super::*;
use crate::proxy::tests::OWN_VARIABLES;

const CHATGPT: &str = "https://provider.example";
const TUNNEL: &str = "CONNECT provider.example:443 HTTP/1.1";

/// Puts TLS in front of the mock, with the certificate of `provider.example`. Returns the port.
async fn encrypted(mock: &Mock) -> u16 {
    let mock = mock.url.strip_prefix("http://").unwrap().to_owned();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let acceptor = tokio_rustls::TlsAcceptor::from(tls_config());
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let (mock, acceptor) = (mock.clone(), acceptor.clone());
            tokio::spawn(async move {
                let mut client = acceptor.accept(client).await.unwrap();
                let mut server = tokio::net::TcpStream::connect(mock).await.unwrap();
                let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
            });
        }
    });
    port
}

fn behind_the_proxy(mock: &Mock) -> LiveProvider<OpenAiResponsesChatgpt> {
    let mut provider = codex_provider(mock);
    Arc::make_mut(&mut provider.frozen).base_url = Some(CHATGPT.into());
    // Where the credential may be sent, as its vault record would say it.
    let hosts = crate::credential_hosts::CredentialHosts::from_record(Some(&[
        "provider.example".to_owned()
    ]));
    provider.with_credential_hosts(hosts)
}

fn assert_one_complete_attempt(events: &[NormalizedEvent]) {
    let attempts = attempts(events);
    assert_eq!(attempts.len(), 1, "{attempts:?}");
    assert_eq!(attempts[0].outcome, AttemptOutcome::Complete);
}

async fn the_socket_takes_the_proxy() {
    let mock = Mock::start(vec![text_events(), text_events()], false, false).await;
    let proxy = TestProxy::start(encrypted(&mock).await, |_| Answer::Forward).await;
    set_proxy(proxy.port);
    assert_one_complete_attempt(&step(&behind_the_proxy(&mock), 1, &opts()).await);
    assert_eq!(proxy.requests(), [TUNNEL]);
    {
        let seen = mock.observed.lock().unwrap();
        assert_eq!((seen.handshakes, seen.requests.len()), (1, 1));
        assert!(seen.http_bodies.is_empty());
    }

    // A server on this computer is reached directly.
    assert_one_complete_attempt(&step(&codex_provider(&mock), 1, &opts()).await);
    assert_eq!(mock.observed.lock().unwrap().handshakes, 2);
    assert_eq!(proxy.requests().len(), 1);
}

/// The proxy opens no tunnel for the socket but one for the HTTPS request after it.
async fn a_refused_socket_goes_on_over_https_once() {
    let mock = Mock::start(vec![text_events()], false, false).await;
    let proxy = TestProxy::start(encrypted(&mock).await, {
        let asked = AtomicBool::new(false);
        move |_| match asked.swap(true, Ordering::SeqCst) {
            false => FORBIDDEN,
            true => Answer::Forward,
        }
    })
    .await;
    set_proxy(proxy.port);
    assert_one_complete_attempt(&step(&behind_the_proxy(&mock), 1, &opts()).await);
    assert_eq!(proxy.requests(), [TUNNEL; 2]);
    let seen = mock.observed.lock().unwrap();
    assert_eq!((seen.handshakes, seen.http_bodies.len()), (0, 1));
}

/// The proxy's address has a typing error, so no socket opens and no HTTPS request goes out after it.
async fn a_mistyped_address_opens_no_socket() {
    use cortexkit_tls::proxy::{ProxyError, ProxyErrorCode};
    let mock = Mock::start(vec![text_events()], false, false).await;
    let port = encrypted(&mock).await;
    set_mistyped_proxy();
    let request: PreparedHttpRequest = crate::wire::HttpRequest {
        method: crate::wire::HttpMethod::Post,
        url: format!("{CHATGPT}:{port}"),
        headers: Vec::new(),
        body: Vec::new(),
    }
    .into();
    let connected = responses_websocket::connect_for_tls_test(&request).await;
    let Err(tungstenite::Error::Io(error)) = connected else {
        panic!("the socket opened, or failed in another way");
    };
    // A direct connection that failed would say `ConnectionFailed`.
    let refused = error.get_ref().unwrap().downcast_ref::<ProxyError>();
    assert_eq!(refused.unwrap().code(), ProxyErrorCode::Unsupported);

    let mut provider = behind_the_proxy(&mock);
    Arc::make_mut(&mut provider.frozen).base_url = Some(request.url.clone());
    provider.client = client_that_could_go_direct(port);
    provider.retry_clock.virtual_waits = Some(Default::default());
    provider.retry_clock.virtual_wait_overhead = Some(Duration::ZERO);
    let events = step(&provider, 1, &opts()).await;
    assert_mistyped(terminal_error(&events));
    let seen = mock.observed.lock().unwrap();
    assert_eq!((seen.handshakes, seen.http_bodies.len()), (0, 0));
}

/// A socket is lost before an answer or in the middle of one. Only the default request waits for
/// the network; an opted-out request still gets its ordinary stream retry.
async fn a_lost_socket_retries(opt_out: bool) {
    use super::super::network::{no_proxy, Network};
    use super::super::tests::offline_wait::{
        awaits, chat, lost_connection::Away, NoNetworkWait, Step,
    };
    use broca_core::provider::BeforeAttempt;
    for answered in [Vec::new(), text_events()[..1].to_vec()] {
        let mock = Mock::start(vec![answered, text_events()], true, false).await;
        let proxy = TestProxy::start(encrypted(&mock).await, |_| Answer::Forward).await;
        set_proxy(proxy.port);
        let mut provider = behind_the_proxy(&mock);
        let outage = Duration::from_secs(31 * 60);
        let network = Away::lasting(outage);
        let dials = network.asked.clone();
        provider.client.network = Arc::new(Network::new(network, no_proxy()));
        let before_attempt = opt_out.then(|| Arc::new(NoNetworkWait) as Arc<dyn BeforeAttempt>);
        let started = Instant::now();
        let step = Step::start_with_gate(
            &provider,
            "r1",
            opts(),
            chat(),
            Default::default(),
            before_attempt,
        )
        .await;
        let events = step.ended().await;
        assert!(events.iter().any(|event| matches!(
            event,
            NormalizedEvent::Control(ProviderControl::Finished {
                retries_used: 1,
                ..
            })
        )));
        let attempts: Vec<_> = attempts(&events)
            .into_iter()
            .map(|attempt| {
                assert!(attempt.sent_at_ms.is_some());
                assert!(attempt.websocket_request.is_some());
                (attempt.outcome.as_str(), attempt.transport.as_deref())
            })
            .collect();
        assert_eq!(
            attempts,
            [
                ("chunk_error", Some("websocket")),
                ("complete", Some("websocket"))
            ]
        );
        let awaits = awaits(&events);
        if opt_out {
            assert!(awaits.iter().all(|wait| wait["reason"] != "no_network"));
            assert_eq!(dials.load(Ordering::SeqCst), 0);
        } else {
            assert!(started.elapsed() >= outage);
            assert_eq!(awaits.len(), 1, "{awaits:?}");
            assert_eq!(awaits[0]["reason"], "no_network");
            assert!(dials.load(Ordering::SeqCst) > 0);
        }
        assert_eq!(proxy.requests(), [TUNNEL; 2]);
        let seen = mock.observed.lock().unwrap();
        assert_eq!((seen.handshakes, seen.requests.len()), (2, 2));
        assert!(seen.http_bodies.is_empty());
    }
}

async fn a_warm_takes_the_proxy() {
    let mock = Mock::start(vec![text_events()], false, false).await;
    let proxy = TestProxy::start(encrypted(&mock).await, |_| Answer::Forward).await;
    set_proxy(proxy.port);
    let provider = behind_the_proxy(&mock);
    let base = provider.render_request(&opts());
    provider.warm(&base).await.expect("the warm is answered");
    assert_eq!(proxy.requests(), [TUNNEL]);
    assert_eq!(mock.observed.lock().unwrap().http_bodies.len(), 1);

    // One that can't be sent says what the proxy did.
    let refusing = TestProxy::start(0, |_| FORBIDDEN).await;
    set_proxy(refusing.port);
    let Err(broca_core::WarmFailure::Provider(error)) = provider.warm(&base).await else {
        panic!("the proxy refuses the warm");
    };
    let expected = format!(
        "warm request failed: The proxy 127.0.0.1:{} that is set on this computer refuses connections to provider.example",
        refusing.port
    );
    assert!(error.message.starts_with(&expected), "{error:?}");
}

/// The scenario that a parent test below names; without one there is nothing to do.
#[tokio::test]
async fn proxy_child() {
    let Some(case) = std::env::var_os(OWN_VARIABLES) else {
        return;
    };
    match case.to_str().unwrap() {
        "socket" => the_socket_takes_the_proxy().await,
        "refused_socket" => a_refused_socket_goes_on_over_https_once().await,
        "mistyped_socket" => a_mistyped_address_opens_no_socket().await,
        "lost_socket" => a_lost_socket_retries(false).await,
        "lost_socket_opt_out" => a_lost_socket_retries(true).await,
        "warm" => a_warm_takes_the_proxy().await,
        other => panic!("unknown case {other}"),
    }
}

fn run(case: &str) {
    run_child_that_trusts_the_provider(
        "transport::websocket_tests::through_a_proxy::proxy_child",
        case,
    );
}

#[test]
fn the_socket_goes_through_the_proxy_and_a_local_one_directly() {
    run("socket");
}

#[test]
fn a_socket_the_proxy_refuses_goes_on_over_https_in_the_same_step() {
    run("refused_socket");
}

#[test]
fn a_mistyped_proxy_address_opens_no_socket_and_sends_nothing() {
    run("mistyped_socket");
}

#[test]
fn a_socket_lost_without_a_network_is_opened_again_when_the_network_is_back() {
    run("lost_socket");
}

#[test]
fn a_socket_cut_with_network_wait_disabled_still_tries_the_ordinary_retry() {
    run("lost_socket_opt_out");
}

#[test]
fn a_warm_goes_through_the_proxy() {
    run("warm");
}
