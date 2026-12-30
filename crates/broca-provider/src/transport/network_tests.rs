//! Whether there is a network, asked of a scripted dialler. The one real connection here goes
//! to a listener on this computer.

use super::*;
use std::sync::Mutex;

/// Answers every connection alike, without opening one.
pub(in crate::transport) struct Always(pub(in crate::transport) bool);

#[async_trait]
impl Dial for Always {
    async fn connects(&self, _: &str, _: u16) -> bool {
        self.0
    }
}

/// Reaches the hosts it names, taking a second each, and keeps what it was asked.
#[derive(Clone, Default)]
struct Reaches {
    hosts: Arc<Mutex<Vec<&'static str>>>,
    asked: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl Dial for Reaches {
    async fn connects(&self, host: &str, port: u16) -> bool {
        self.asked.lock().unwrap().push(format!("{host}:{port}"));
        tokio::time::sleep(Duration::from_secs(1)).await;
        self.hosts.lock().unwrap().contains(&host)
    }
}

impl Reaches {
    fn asked(&self) -> Vec<String> {
        let mut asked = std::mem::take(&mut *self.asked.lock().unwrap());
        asked.sort();
        asked
    }
}

const PROVIDER: &str = "https://provider.example/v1/messages";
const OWN: &str = "provider.example:443";
const COMMON: &str = "models.cortexkit.io:443";

fn network(dial: &Reaches) -> Network {
    Network::new(dial.clone(), no_proxy())
}

#[tokio::test(start_paused = true)]
async fn either_host_is_enough() {
    for (reached, there) in [
        (vec![], false),
        (vec!["provider.example"], true),
        (vec!["models.cortexkit.io"], true),
    ] {
        let dial = Reaches::default();
        dial.hosts.lock().unwrap().extend(reached);
        let network = network(&dial);
        assert_eq!(network.is_there(PROVIDER, Instant::now()).await, there);
        assert_eq!(dial.asked(), [COMMON, OWN]);
    }
}

/// Many chats wait at once: one asks, and its answer stands for ten seconds. A "no" for one
/// provider's host says nothing about another's.
#[tokio::test(start_paused = true)]
async fn one_asks_for_all_and_the_answer_stands_for_ten_seconds() {
    let dial = Reaches::default();
    let network = network(&dial);
    let failed_at = Instant::now();
    let answers = futures::future::join_all((0..20).map(|_| network.is_there(PROVIDER, failed_at)));
    assert!(answers.await.iter().all(|there| !there));
    assert_eq!(dial.asked(), [COMMON, OWN]);
    assert_eq!(
        failed_at.elapsed(),
        Duration::from_secs(1),
        "both hosts are asked at once"
    );
    let other = "https://other.example:8443/v1";
    assert!(!network.is_there(other, failed_at).await);
    assert_eq!(dial.asked(), ["other.example:8443"]);
    tokio::time::sleep(Duration::from_secs(9)).await;
    dial.hosts.lock().unwrap().push("provider.example");
    assert!(network.is_there(PROVIDER, failed_at).await);
    assert_eq!(dial.asked(), [COMMON, OWN], "the no had run out");
    dial.hosts.lock().unwrap().clear();
    assert!(network.is_there(other, failed_at).await, "a yes is for all");
    assert!(dial.asked().is_empty());
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert!(!network.is_there(PROVIDER, failed_at).await);
}

#[tokio::test(start_paused = true)]
async fn a_provider_that_answered_after_the_failure_proves_the_network() {
    let dial = Reaches::default();
    let mut client = build_provider_http_client();
    client.network = Arc::new(network(&dial));
    client.answered("https://other.example/");
    tokio::time::sleep(Duration::from_secs(1)).await;
    let failed_at = Instant::now();
    assert!(!client.network.is_there(PROVIDER, failed_at).await);
    dial.asked();
    client.clone().answered("https://other.example/");
    assert!(client.network.is_there(PROVIDER, failed_at).await);
    assert!(
        client
            .http1_escape()
            .network
            .is_there(PROVIDER, failed_at)
            .await
    );
    assert!(dial.asked().is_empty());
}

/// A laptop that slept may be in another place. What was reached before says nothing any more, and
/// neither does what wasn't.
#[tokio::test(start_paused = true)]
async fn an_answer_from_before_a_sleep_is_asked_for_again() {
    let dial = Reaches::default();
    let mut client = build_provider_http_client();
    client.network = Arc::new(network(&dial));
    let failed_at = Instant::now();
    dial.hosts.lock().unwrap().push("provider.example");
    assert!(client.network.is_there(PROVIDER, failed_at).await);
    client.answered(PROVIDER);
    dial.asked();

    dial.hosts.lock().unwrap().clear();
    broca_core::clock::pretend_sleep(Duration::from_secs(8 * 60 * 60));
    assert!(!client.network.is_there(PROVIDER, failed_at).await);
    assert_eq!(dial.asked(), [COMMON, OWN]);

    dial.hosts.lock().unwrap().push("provider.example");
    broca_core::clock::pretend_sleep(Duration::from_secs(60));
    assert!(client.network.is_there(PROVIDER, failed_at).await);
}

/// Where a proxy is set, the proxy is asked instead of the provider, which couldn't be reached
/// directly anyway. The common host is asked directly all the same: it answers a laptop whose
/// proxy is in another network.
#[tokio::test(start_paused = true)]
async fn the_proxy_is_asked_in_the_providers_place() {
    for (reached, there) in [
        (vec![], false),
        (vec!["proxy.example"], true),
        (vec!["models.cortexkit.io"], true),
    ] {
        let dial = Reaches::default();
        dial.hosts.lock().unwrap().extend(reached);
        let network = Network::new(dial.clone(), behind_a_proxy());
        assert_eq!(network.is_there(PROVIDER, Instant::now()).await, there);
        assert_eq!(dial.asked(), [COMMON, "proxy.example:3128"]);
        // A host that is left out of the proxy is asked itself.
        let dial = Reaches::default();
        let network = Network::new(dial.clone(), behind_a_proxy());
        let direct = "https://direct.example/v1";
        assert!(!network.is_there(direct, Instant::now()).await);
        assert_eq!(dial.asked(), ["direct.example:443", COMMON]);
    }
}

/// `proxy.example` for every host but `direct.example`.
fn behind_a_proxy() -> ProxyOf {
    Box::new(|url| {
        (url.host_str() != Some("direct.example")).then(|| ("proxy.example".to_owned(), 3128))
    })
}

/// A model server at home that isn't running is no outage.
#[test]
fn a_local_request_is_never_asked_for() {
    let direct = Network::new(Always(false), no_proxy());
    assert!(direct.can_tell(PROVIDER));
    for local in [
        "http://localhost:11434/v1",
        "http://model.localhost/v1",
        "http://127.0.0.1:8080",
        "http://[::1]:8080",
        "http://192.168.1.20:8080",
        "http://10.0.0.2",
        "http://169.254.7.7",
        "http://[fe80::1]:8080",
        "http://[fd00::1]",
        "http://[::ffff:192.168.1.2]",
    ] {
        assert!(!direct.can_tell(local), "{local}");
    }
    assert!(direct.can_tell("https://localhost.example"));
    assert!(direct.can_tell("https://192.0.2.1"));
}

/// A send in the queue has no request of its own to ask for. It asks as a request to the common
/// host would, and so asks the proxy too where one is set.
#[tokio::test(start_paused = true)]
async fn without_a_request_only_the_common_host_is_asked() {
    let dial = Reaches::default();
    let mut client = build_provider_http_client();
    client.network = Arc::new(network(&dial));
    let check = client.network_check();
    assert!(!check.is_there(Instant::now()).await);
    assert_eq!(dial.asked(), [COMMON]);
    client.answered("https://other.example/");
    tokio::time::sleep(Duration::from_secs(11)).await;
    assert!(!check.is_there(Instant::now()).await);
    dial.hosts.lock().unwrap().push("models.cortexkit.io");
    tokio::time::sleep(Duration::from_secs(11)).await;
    assert!(check.is_there(Instant::now()).await);
    let dial = Reaches::default();
    client.network = Arc::new(Network::new(dial.clone(), behind_a_proxy()));
    assert!(!client.network_check().is_there(Instant::now()).await);
    assert_eq!(dial.asked(), [COMMON, "proxy.example:3128"]);
}

/// The real dialler, against a listener here: it opens a connection, sends nothing and closes.
/// A name that can't be looked up is a no.
#[tokio::test]
async fn the_dialler_sends_no_bytes() {
    use tokio::io::AsyncReadExt;
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let port = listener.local_addr().unwrap().port();
    assert!(Tcp.connects("127.0.0.1", port).await);
    let (mut socket, _) = listener.accept().await.unwrap();
    let mut received = Vec::new();
    socket.read_to_end(&mut received).await.unwrap();
    assert!(received.is_empty(), "{received:?}");
    let closed = crate::transport::tests::ClosedPort::new();
    assert!(!Tcp.connects("127.0.0.1", closed.port()).await);
    assert!(!Tcp.connects("not\0a name", port).await);
}

impl Network {
    /// Asks with `dial`, about the proxy that is set for this process.
    pub(in crate::transport) fn set_dial(&mut self, dial: impl Dial + 'static) {
        self.dial = Box::new(dial);
    }
}
