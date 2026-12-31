//! Whether this computer has a network at all.
//!
//! A request that can't connect, or whose connection is lost, is tried again for a limited time or
//! a limited number of times, because its provider may be gone for good. While nothing else can be
//! reached either, the provider isn't to blame and those limits don't run. This file only answers
//! the question; `network_retry` waits.
//!
//! The question is asked with plain TCP connections that carry no bytes, to the request's own
//! host, or to the proxy that it goes through, and to one host every installation talks to anyway,
//! so that no new destination shows up in a person's firewall. The second one is direct also where
//! a proxy is set: without a byte nothing goes around it, and a laptop that left the company's
//! network has a network although the proxy is gone.

use super::*;
use broca_core::clock::SleepAwareInstant;
use futures::stream::FuturesUnordered;
use std::collections::HashMap;
use tokio::net::TcpStream;

/// How often a step without a network asks again.
pub(super) const ASK_AGAIN: Duration = Duration::from_secs(15);
/// How long an answer stands, so that many waiting chats don't each connect.
const ANSWER_STANDS: Duration = Duration::from_secs(10);
/// How long a connection may take, the lookup of the host's name included.
const CONNECT_LIMIT: Duration = Duration::from_secs(3);
/// Every installation asks this host for the model list.
const COMMON_HOST: (&str, u16) = ("models.cortexkit.io", 443);

/// Opens a connection to a host and closes it again.
#[async_trait]
pub(super) trait Dial: Send + Sync {
    /// Whether the connection opened. A name that has no address is a plain no.
    async fn connects(&self, host: &str, port: u16) -> bool;
}

struct Tcp;

#[async_trait]
impl Dial for Tcp {
    async fn connects(&self, host: &str, port: u16) -> bool {
        let connect = async {
            // The lookup runs on Tokio's blocking pool, never on a runtime thread.
            let Ok(addresses) = tokio::net::lookup_host((host, port)).await else {
                return false;
            };
            // All at once: with a broken IPv6 route, trying it first would use up the time.
            let mut dials: FuturesUnordered<_> = addresses.map(TcpStream::connect).collect();
            while let Some(connected) = dials.next().await {
                if connected.is_ok() {
                    return true;
                }
            }
            false
        };
        tokio::time::timeout(CONNECT_LIMIT, connect)
            .await
            .unwrap_or(false)
    }
}

/// Says which proxy, by host and port, a connection to a URL takes.
pub(super) type ProxyOf = Box<dyn Fn(&reqwest::Url) -> Option<(String, u16)> + Send + Sync>;

/// The answer for a computer without a proxy.
#[cfg(any(test, feature = "test-clock", feature = "test-harness"))]
pub(super) fn no_proxy() -> ProxyOf {
    Box::new(|_| None)
}

#[derive(Default)]
struct Answers {
    /// When a host was last reached. That there is a network is true for every request.
    reached: Option<SleepAwareInstant>,
    /// When a host was last found out of reach. That says nothing about the other hosts.
    out_of_reach: HashMap<(String, u16), SleepAwareInstant>,
}

/// The answer, shared by every request of the process.
pub(super) struct Network {
    dial: Box<dyn Dial>,
    proxy_of: ProxyOf,
    /// When a provider last answered a request, which needs a connection to it. The second clock
    /// tells whether the computer has slept since: it may be in another place by now.
    provider_answered: std::sync::Mutex<Option<(Instant, SleepAwareInstant)>>,
    /// Locked while asking, so only one asks at a time and the others read its answer.
    answers: tokio::sync::Mutex<Answers>,
}

impl std::fmt::Debug for Network {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Network").finish_non_exhaustive()
    }
}

impl Default for Network {
    fn default() -> Self {
        // Unit tests of the transport never connect to a real host: a test that wants another
        // answer brings its own.
        #[cfg(test)]
        let dial = tests::Always(true);
        #[cfg(not(test))]
        let dial = Tcp;
        Self::new(
            dial,
            Box::new(|url| {
                let proxy = crate::proxy::for_url(url)?;
                let address = proxy.address();
                Some((address.host().to_owned(), address.port()))
            }),
        )
    }
}

impl Network {
    pub(super) fn new(dial: impl Dial + 'static, proxy_of: ProxyOf) -> Self {
        Self {
            dial: Box::new(dial),
            proxy_of,
            provider_answered: std::sync::Mutex::default(),
            answers: tokio::sync::Mutex::default(),
        }
    }

    /// Whether the question says anything about a request to `url`. A model server on this
    /// computer or in the local network that doesn't run is no outage.
    pub(super) fn can_tell(&self, url: &str) -> bool {
        reqwest::Url::parse(url).is_ok_and(|url| !is_local(&url))
    }

    /// Whether there is a network, for a request to `url` that couldn't connect or lost its
    /// connection at `failed_at`.
    pub(super) async fn is_there(&self, url: &str, failed_at: Instant) -> bool {
        if self.provider_answered_since(failed_at) {
            return true;
        }
        let mut answers = self.answers.lock().await;
        // Another request may have been answered while this one waited for its turn.
        if self.provider_answered_since(failed_at)
            || answers
                .reached
                .is_some_and(|at| at.elapsed() < ANSWER_STANDS)
        {
            return true;
        }
        answers
            .out_of_reach
            .retain(|_, at| at.elapsed() < ANSWER_STANDS);
        // The host the request connects to first, which is the proxy where one is set.
        let first = reqwest::Url::parse(url).ok().and_then(|url| {
            (self.proxy_of)(&url).or_else(|| {
                let host = url.host_str()?.trim_matches(['[', ']']).to_owned();
                Some((host, url.port_or_known_default()?))
            })
        });
        let common = (COMMON_HOST.0.to_owned(), COMMON_HOST.1);
        let mut hosts: Vec<_> = first.into_iter().chain([common]).collect();
        hosts.dedup();
        hosts.retain(|host| !answers.out_of_reach.contains_key(host));
        let mut dials: FuturesUnordered<_> = hosts
            .into_iter()
            .map(
                |(host, port)| async move { (self.dial.connects(&host, port).await, (host, port)) },
            )
            .collect();
        while let Some((connected, host)) = dials.next().await {
            if connected {
                answers.reached = Some(SleepAwareInstant::now());
                return true;
            }
            answers.out_of_reach.insert(host, SleepAwareInstant::now());
        }
        false
    }

    fn provider_answered_since(&self, at: Instant) -> bool {
        let answered = self.provider_answered.lock();
        answered
            .unwrap_or_else(|poison| poison.into_inner())
            .is_some_and(|(answered, awake)| answered > at && awake.slept().is_zero())
    }
}

/// The question of a caller that has no request URL to check, as a send that waits in the queue.
#[async_trait]
impl broca_core::network::NetworkCheck for Network {
    async fn is_there(&self, failed_at: Instant) -> bool {
        // As for a request to the common host, so that a proxy is asked where one is set.
        let url = format!("https://{}/", COMMON_HOST.0);
        Network::is_there(self, &url, failed_at).await
    }
}

impl ProviderHttpClient {
    /// Shares what `other` learned about each host and about the network.
    pub(super) fn knowing_what(mut self, other: &Self) -> Self {
        self.refusals = Arc::clone(&other.refusals);
        self.network = Arc::clone(&other.network);
        self
    }

    /// Whether this computer has a network, as this client's requests ask it.
    pub fn network_check(&self) -> Arc<dyn broca_core::network::NetworkCheck> {
        Arc::clone(&self.network) as Arc<dyn broca_core::network::NetworkCheck>
    }

    /// The host of `url` answered a request.
    pub(super) fn answered(&self, url: &str) {
        self.refusals.answered(url);
        *self
            .network
            .provider_answered
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) =
            Some((Instant::now(), SleepAwareInstant::now()));
    }
}

/// Whether the URL names this computer or an address in the local network.
fn is_local(url: &reqwest::Url) -> bool {
    use url::Host;
    let v4 = |ip: std::net::Ipv4Addr| ip.is_loopback() || ip.is_private() || ip.is_link_local();
    match url.host() {
        Some(Host::Domain(name)) => {
            let name = name.trim_end_matches('.');
            name == "localhost" || name.ends_with(".localhost")
        }
        Some(Host::Ipv4(ip)) => v4(ip),
        Some(Host::Ipv6(ip)) => match ip.to_ipv4_mapped() {
            Some(ip) => v4(ip),
            None => ip.is_loopback() || ip.is_unique_local() || ip.is_unicast_link_local(),
        },
        None => false,
    }
}

#[cfg(any(test, feature = "test-clock", feature = "test-harness"))]
#[path = "scripted_network.rs"]
mod scripted;

#[cfg(test)]
#[path = "network_tests.rs"]
pub(super) mod tests;
