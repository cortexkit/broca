//! Report the negotiated TLS group without sending an HTTP request.

use std::io;
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::time::Duration;

use rustls::{pki_types::ServerName, ClientConfig, ClientConnection, NamedGroup, RootCertStore};

const HOSTS: &[&str] = &[
    "api.anthropic.com",
    "api.openai.com",
    "chatgpt.com",
    "generativelanguage.googleapis.com",
    "cloudcode-pa.googleapis.com",
    "api.x.ai",
    "api.kimi.com",
    "openrouter.ai",
    "opencode.ai",
];
const TIMEOUT: Duration = Duration::from_secs(10);

fn main() {
    broca_provider::tls::install_crypto_provider();
    let mut hosts: Vec<_> = std::env::args().skip(1).collect();
    if hosts.is_empty() {
        hosts.extend(HOSTS.iter().map(|host| (*host).to_owned()));
    }

    let roots = RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let config = Arc::new(
        ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    );
    for host in hosts {
        match negotiated_group(&host, Arc::clone(&config)) {
            Ok(group) => println!("{host}: {group:?}"),
            Err(error) => println!("{host}: {error}"),
        }
    }
}

fn negotiated_group(
    host: &str,
    config: Arc<ClientConfig>,
) -> Result<NamedGroup, Box<dyn std::error::Error>> {
    let server_name = ServerName::try_from(host.to_owned())?;
    let mut tls = ClientConnection::new(config, server_name)?;
    let mut tcp = connect(host)?;
    tcp.set_read_timeout(Some(TIMEOUT))?;
    tcp.set_write_timeout(Some(TIMEOUT))?;
    while tls.is_handshaking() {
        tls.complete_io(&mut tcp)?;
    }
    tls.negotiated_key_exchange_group()
        .map(|group| group.name())
        .ok_or_else(|| io::Error::other("no key-exchange group was negotiated").into())
}

fn connect(host: &str) -> io::Result<TcpStream> {
    let mut last_error = io::Error::other("host resolved to no addresses");
    for address in (host, 443).to_socket_addrs()? {
        match TcpStream::connect_timeout(&address, TIMEOUT) {
            Ok(stream) => return Ok(stream),
            Err(error) => last_error = error,
        }
    }
    Err(last_error)
}
