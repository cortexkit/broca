//! Provider connections that fail because this computer doesn't trust the certificate it is shown.
//!
//! Two things put another certificate in the provider's place. An antivirus program or a company
//! proxy does it for good, and no waiting helps. The login page of a hotel or a train does it
//! until the person has signed in there, which is an outage like any other. The certificate itself
//! doesn't tell them apart: both can carry the provider's name or their own, signed by an issuer
//! this computer doesn't trust. What was seen of the same host in this process does, mostly: a host
//! that answered before is taken to be behind an outage; one that never did gets
//! [`UNKNOWN_HOST_WINDOW`], and once that has passed without an answer, a later step isn't held up
//! at all.

use super::*;
use rustls::CertificateError;
use std::collections::HashMap;

/// The `provider_code`s of a connection that ended on the certificate check: not trusted by the
/// built-in list or this computer's own list (or damaged), outside its dates, or for another address.
pub(super) const UNTRUSTED: &str = "tls_untrusted";
pub(super) const EXPIRED: &str = "tls_expired";
pub(super) const WRONG_HOST: &str = "tls_wrong_host";
/// How long a step waits for a host that has never answered in this process.
pub(super) const UNKNOWN_HOST_WINDOW: Duration = Duration::from_secs(2 * 60);

/// What this process saw of each host: `true` once it answered, `false` once a step gave up on
/// its certificate.
#[derive(Debug, Default)]
pub(super) struct HostCertificates(std::sync::Mutex<HashMap<String, bool>>);

impl HostCertificates {
    /// The host answered over a connection whose certificate held.
    pub(super) fn answered(&self, url: &str) {
        self.note(url, true);
    }

    pub(super) fn gave_up(&self, url: &str) {
        self.note(url, false);
    }

    fn note(&self, url: &str, answered: bool) {
        let Some(host) = host(url) else { return };
        let mut hosts = self.0.lock().unwrap_or_else(|poison| poison.into_inner());
        if hosts.get(&host) != Some(&answered) {
            hosts.insert(host, answered);
        }
    }

    /// How long a step may wait for the host after its certificate was refused, `None` when no
    /// longer limit than an outage's own applies.
    pub(super) fn window(&self, url: &str) -> Option<Duration> {
        let hosts = self.0.lock().unwrap_or_else(|poison| poison.into_inner());
        match host(url).and_then(|host| hosts.get(&host).copied()) {
            Some(true) => None,
            Some(false) => Some(Duration::ZERO),
            None => Some(UNKNOWN_HOST_WINDOW),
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
        // UnknownIssuer arrives here only after both lists refused it. Other certificate
        // errors (such as BadSignature) also map to untrusted.
        _ => (
            UNTRUSTED,
            "isn't trusted on this computer by either the built-in list or this computer's own list, usually because of an antivirus program or a company proxy in between",
        ),
    };
    let mut refused = transport_error(&format!(
        "Model Runner can't connect to {provider}: the security certificate it was shown {reason}."
    ));
    refused.provider_code = Some(code.into());
    Some(refused)
}

pub(super) fn is_refused(error: &ProviderError) -> bool {
    matches!(
        error.provider_code.as_deref(),
        Some(UNTRUSTED | EXPIRED | WRONG_HOST)
    )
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
