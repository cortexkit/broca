//! For other crates' tests: a computer whose network is away until the test says it is back.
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
    /// A client without a network until `over` is set. From then on every name leads to
    /// `server`, on the port the URL names.
    pub fn in_an_outage(over: Arc<AtomicBool>, server: SocketAddr) -> Self {
        let outage = |over| Outage { over, server };
        let names = Arc::new(outage(Arc::clone(&over)));
        let client = move || {
            provider_client_builder()
                .no_proxy()
                .dns_resolver(Arc::clone(&names))
        };
        let mut client = Self::build(client, request_gzip::RequestGzipPolicy::from_env());
        client.network = Arc::new(Network::new(outage(over), Matcher::builder().build()));
        client
    }
}

impl<F: WireFamily + 'static> LiveProvider<F> {
    /// Sends this provider's requests with `client`.
    pub fn sending_with(mut self, client: ProviderHttpClient) -> Self {
        self.client = client;
        self
    }
}
