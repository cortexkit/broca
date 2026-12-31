//! An isolated network for local provider tests, with an optional simulated outage.
//! Nothing here looks up a real name or connects to a real host.

use super::*;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use std::net::SocketAddr;

struct Outage {
    over: Arc<AtomicBool>,
    /// Where every name leads once the outage is over.
    server: SocketAddr,
}

#[async_trait]
impl Dial for Outage {
    async fn connects(&self, _: &str, _: u16) -> bool {
        self.over.load(Ordering::SeqCst)
    }
}

impl Resolve for Outage {
    fn resolve(&self, name: Name) -> Resolving {
        let address = self.over.load(Ordering::SeqCst).then_some(self.server);
        Box::pin(async move {
            match address {
                Some(address) => Ok(Box::new(std::iter::once(address)) as Addrs),
                None => Err(format!("no address for {}", name.as_str()).into()),
            }
        })
    }
}

impl ProviderHttpClient {
    /// Keep the first-party host in the URL but send every request to the loopback fixture.
    /// Overriding one DNS name alone would still let a proxy receive the request and a
    /// failed connection trigger real network probes in tests outside this crate.
    #[cfg(any(test, feature = "test-harness"))]
    pub fn resolving_anthropic_api_to(address: SocketAddr, gzip_enabled: bool) -> Self {
        assert!(address.ip().is_loopback());
        Self::scripted(
            Arc::new(AtomicBool::new(true)),
            address,
            request_gzip::RequestGzipPolicy::isolated(gzip_enabled),
        )
    }

    /// A client without a network until `over` is set. From then on every name leads to
    /// `server`, on the port the URL names.
    #[cfg(feature = "test-clock")]
    pub fn in_an_outage(over: Arc<AtomicBool>, server: SocketAddr) -> Self {
        Self::scripted(over, server, request_gzip::RequestGzipPolicy::from_env())
    }

    fn scripted(
        over: Arc<AtomicBool>,
        server: SocketAddr,
        gzip: request_gzip::RequestGzipPolicy,
    ) -> Self {
        let outage = |over| Outage { over, server };
        let names = Arc::new(outage(Arc::clone(&over)));
        let client = move || {
            provider_client_builder()
                .no_proxy()
                .dns_resolver(Arc::clone(&names))
        };
        let mut client = Self::build(client, gzip);
        client.network = Arc::new(Network::new(outage(over), no_proxy()));
        client
    }
}

#[cfg(feature = "test-clock")]
impl<F: WireFamily + 'static> LiveProvider<F> {
    /// Sends this provider's requests with `client`.
    pub fn sending_with(mut self, client: ProviderHttpClient) -> Self {
        self.client = client;
        self
    }
}
