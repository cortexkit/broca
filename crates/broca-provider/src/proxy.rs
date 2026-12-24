//! The proxy that is set on this computer, for every connection to a provider.
//!
//! In a company network a program often reaches the internet only through a proxy that stands in
//! the computer's network settings or in variables such as `HTTPS_PROXY`. `cortexkit_tls::proxy`
//! reads both and leaves out this computer and private addresses; nothing else here looks at them.
//! A proxy that fails is an error, never a reason to connect directly: that would lead around what
//! the network's owner has set.

use cortexkit_tls::proxy::{Proxy, ProxyAddress, ProxyKind};
use cortexkit_tls::Fault;
use reqwest::Url;

/// The proxy that a new connection to `url`'s host has to take, `None` for a direct one.
pub(crate) fn for_url(url: &Url) -> Option<Proxy> {
    // The settings of the computer that runs the tests must not decide their result. Tests of the
    // proxy run in a process of their own, whose variables they set themselves.
    #[cfg(test)]
    std::env::var_os(tests::OWN_VARIABLES)?;
    cortexkit_tls::proxy::for_target(url.scheme(), url.host_str()?, url.port_or_known_default()?)
}

/// For reqwest, which asks again for each new connection: a change of the settings counts without
/// a restart. It also turns off reqwest's own reading of the variables.
pub(crate) fn for_http_clients() -> reqwest::Proxy {
    reqwest::Proxy::custom(|url| for_url(url).map(|proxy| proxy.url()))
}

/// A connection that failed because of the proxy, not of the provider.
pub(crate) struct Failure {
    /// `proxy_unreachable`, `proxy_refused` or `proxy_wants_sign_in`.
    pub(crate) code: &'static str,
    /// For the person: which proxy, what it did and what to do about it. Never holds a name or a
    /// password.
    pub(crate) message: String,
}

/// Whether the proxy made `error`. `None` for a failure of the provider or of a direct connection.
pub(crate) fn failure(error: &reqwest::Error) -> Option<Failure> {
    if !error.is_connect() {
        return None;
    }
    let url = error.url()?;
    let known = cortexkit_tls::fault(error);
    let of_the_proxy = matches!(
        known,
        Fault::ProxyUnreachable | Fault::ProxyRefused | Fault::ProxyWantsSignIn
    );
    let proxy = for_url(url);
    // reqwest ends a connection that takes too long with an error of its own, which names nobody.
    let too_late = known == Fault::Other && error.is_timeout();
    // An `http://` request has no connection but the one to the proxy.
    let only_the_proxy = url.scheme() == "http";
    let fault = match &proxy {
        _ if of_the_proxy => known,
        Some(_) if too_late || only_the_proxy => Fault::ProxyUnreachable,
        _ => return None,
    };
    let address = proxy.as_ref().map(Proxy::address);
    Some(Failure {
        code: fault.as_str(),
        message: sentence(fault, too_late, address, url.host_str().unwrap_or_default()),
    })
}

/// What went wrong with a request that got no answer, for a message: the proxy's part in it, or
/// else reqwest's own text.
pub(crate) fn describe(error: &reqwest::Error) -> String {
    failure(error).map_or_else(|| error.to_string(), |failure| failure.message)
}

/// Why a connection to a provider couldn't be made, for a caller that must not show reqwest's own
/// text. Names the proxy when it was the proxy's fault.
pub fn why_unconnected(error: &reqwest::Error) -> String {
    failure(error).map_or_else(
        || "the connection failed".to_owned(),
        |failure| failure.message,
    )
}

const CHANGE_IT: &str =
    "Check the proxy in this computer's network settings or in HTTPS_PROXY, or ask whoever runs the network.";

/// `address` is `None` when the setting was taken away after the connection had failed.
fn sentence(
    fault: Fault,
    too_late: bool,
    address: Option<&ProxyAddress>,
    provider: &str,
) -> String {
    let proxy = match address {
        Some(address) if !address.host().is_empty() => {
            let (host, port) = (address.host(), address.port());
            if host.contains(':') {
                format!("The proxy [{host}]:{port} that is set on this computer")
            } else {
                format!("The proxy {host}:{port} that is set on this computer")
            }
        }
        _ => "The proxy that is set on this computer".to_owned(),
    };
    let kind = address.map(ProxyAddress::kind);
    match fault {
        Fault::ProxyWantsSignIn => {
            // Only an HTTP proxy asks for a sign-in with this status.
            let status = match kind {
                Some(ProxyKind::Http | ProxyKind::Https) => " (407)",
                _ => "",
            };
            format!(
                "{proxy} wants a sign-in{status}. Set a name and password in HTTPS_PROXY, or ask whoever runs the network."
            )
        }
        Fault::ProxyRefused => format!(
            "{proxy} refuses connections to {provider}, or can't reach it itself. Ask whoever runs the network to allow it, or change the proxy in this computer's network settings or in HTTPS_PROXY."
        ),
        _ => {
            let what = match kind {
                Some(ProxyKind::Unsupported) => {
                    "can't be used: only HTTP, HTTPS and SOCKS5 proxies with a valid address work"
                }
                // Also true when the proxy answered and the connection behind it hung.
                _ if too_late => "didn't open the connection in time",
                Some(ProxyKind::Https) => {
                    "doesn't answer, or its own security certificate isn't trusted here"
                }
                _ => "doesn't answer",
            };
            format!("{proxy} {what}. {CHANGE_IT}")
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    /// Set in the processes of tests that choose the proxy variables themselves.
    pub(crate) const OWN_VARIABLES: &str = "BROCA_PROVIDER_PROXY_TEST";
}
