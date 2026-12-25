//! Provider connections that something in between refuses: this computer doesn't trust the
//! certificate it is shown, or its proxy says no.
//!
//! Two things put another certificate in the provider's place. An antivirus program or a company
//! proxy does it for good, and no waiting helps. The login page of a hotel or a train does it
//! until the person has signed in there, which is an outage like any other. The certificate itself
//! doesn't tell them apart: both can carry the provider's name or their own, signed by an issuer
//! this computer doesn't trust. What was seen of the same host in this process does, mostly: a host
//! that answered before is taken to be behind an outage; one that never did gets
//! [`UNKNOWN_HOST_WINDOW`], and once that has passed without an answer, a later step isn't held up
//! at all.
//!
//! A proxy that refuses the connection is treated alike. Many proxies answer so while the
//! company's own internet line is down, and otherwise it's a rule of the network. A proxy that
//! wants a sign-in is never an outage, so it gets the short time also when the host answered
//! before.

use super::*;
use cortexkit_tls::Fault;
use rustls::CertificateError;
use std::collections::HashMap;

/// The `provider_code`s of a connection that ended on the certificate check: not trusted by the
/// built-in list or this computer's own list (or damaged), outside its dates, or for another address.
pub(super) const UNTRUSTED: &str = "tls_untrusted";
pub(super) const EXPIRED: &str = "tls_expired";
pub(super) const WRONG_HOST: &str = "tls_wrong_host";
/// How long a step waits for a host that has never answered in this process.
pub(super) const UNKNOWN_HOST_WINDOW: Duration = Duration::from_secs(2 * 60);

/// Who refused a connection, and so whether two refusals have the same cause.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Refusal {
    /// This computer, because of the certificate it was shown.
    Certificate,
    /// The proxy. The text is the sentence for the person: it names the proxy, so another proxy
    /// is another cause.
    ProxyRefused(String),
    ProxyWantsSignIn(String),
}

impl Refusal {
    /// The refusal that `error` tells of, `None` for every other failure.
    pub(super) fn of(error: &ProviderError) -> Option<Self> {
        let code = error.provider_code.as_deref()?;
        if matches!(code, UNTRUSTED | EXPIRED | WRONG_HOST) {
            Some(Self::Certificate)
        } else if code == Fault::ProxyRefused.as_str() {
            Some(Self::ProxyRefused(error.message.clone()))
        } else if code == Fault::ProxyWantsSignIn.as_str() {
            Some(Self::ProxyWantsSignIn(error.message.clone()))
        } else {
            None
        }
    }
}

/// What this process last saw of a host.
#[derive(Debug, PartialEq)]
enum Seen {
    Answered,
    GaveUp(Refusal),
}

/// What this process saw of each host: that it answered, or that a step gave up on it, and for
/// which refusal.
#[derive(Debug, Default)]
pub(super) struct HostRefusals(std::sync::Mutex<HashMap<String, Seen>>);

impl HostRefusals {
    /// The host answered, over a connection that nothing refused.
    pub(super) fn answered(&self, url: &str) {
        self.note(url, Seen::Answered);
    }

    pub(super) fn gave_up(&self, url: &str, refusal: Refusal) {
        self.note(url, Seen::GaveUp(refusal));
    }

    fn note(&self, url: &str, seen: Seen) {
        let Some(host) = host(url) else { return };
        let mut hosts = self.0.lock().unwrap_or_else(|poison| poison.into_inner());
        if hosts.get(&host) != Some(&seen) {
            hosts.insert(host, seen);
        }
    }

    /// How long a step may wait for the host after this refusal, `None` when no shorter limit
    /// than an outage's own applies.
    pub(super) fn window(&self, url: &str, refusal: &Refusal) -> Option<Duration> {
        let hosts = self.0.lock().unwrap_or_else(|poison| poison.into_inner());
        match host(url).and_then(|host| hosts.get(&host)) {
            Some(Seen::GaveUp(cause)) if cause == refusal => Some(Duration::ZERO),
            Some(Seen::Answered) if !matches!(refusal, Refusal::ProxyWantsSignIn(_)) => None,
            _ => Some(UNKNOWN_HOST_WINDOW),
        }
    }
}

fn host(url: &str) -> Option<String> {
    let url = reqwest::Url::parse(url).ok()?;
    let host = url.host_str()?;
    Some(format!("{host}:{}", url.port_or_known_default()?))
}

/// The error of a connection that `error` says ended on the certificate check, transient while the
/// step may still wait for it; `None` for every other failure. `provider` names the provider to
/// the person.
pub(super) fn refused(
    error: &(dyn std::error::Error + 'static),
    provider: &str,
) -> Option<ProviderError> {
    let certificate = certificate_error(error)?;
    let (code, reason) = match certificate {
        CertificateError::Expired | CertificateError::ExpiredContext { .. } => {
            (EXPIRED, "has expired, or this computer's clock is wrong")
        }
        CertificateError::NotValidYet | CertificateError::NotValidYetContext { .. } => {
            (EXPIRED, "isn't valid yet, or this computer's clock is wrong")
        }
        CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. } => {
            (WRONG_HOST, "was issued for another address")
        }
        // An unknown issuer gets here only once the computer's own list doesn't know it either.
        // Also true of a company's own model server, whose certificate the company signed.
        _ => (
            UNTRUSTED,
            "comes from an issuer that this computer doesn't trust, usually an antivirus program or a company proxy in between",
        ),
    };
    let mut refused = transport_error(&format!(
        "Model Runner can't connect to {provider}: the security certificate it was shown {reason}."
    ));
    refused.provider_code = Some(code.into());
    Some(refused)
}

/// The certificate check's own error under `error`. An I/O error names the error it wraps only
/// through `get_ref`: its `source` skips it.
fn certificate_error<'a>(
    error: &'a (dyn std::error::Error + 'static),
) -> Option<&'a CertificateError> {
    let mut next = Some(error);
    while let Some(error) = next {
        if let Some(rustls::Error::InvalidCertificate(certificate)) = error.downcast_ref() {
            return Some(certificate);
        }
        next = match error
            .downcast_ref::<std::io::Error>()
            .and_then(std::io::Error::get_ref)
        {
            Some(wrapped) => Some(wrapped),
            None => error.source(),
        };
    }
    None
}
