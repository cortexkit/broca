//! Only a local fixture can receive the conformance attempt key.

pub(super) const ATTEMPT_HEADER: &str = "x-broca-test-billing-attempt";

pub(super) fn is_loopback(url: &str) -> bool {
    reqwest::Url::parse(url).is_ok_and(|url| {
        url.host_str()
            .and_then(|host| {
                host.trim_matches(['[', ']'])
                    .parse::<std::net::IpAddr>()
                    .ok()
            })
            .is_some_and(|ip| ip.is_loopback())
    })
}

#[test]
fn billing_observation_accepts_only_numeric_loopback_hosts() {
    for (url, expected) in [
        ("http://127.0.0.1:8000/v1", true),
        ("http://[::1]:8000/v1", true),
        ("https://127.0.0.1.example.org/", false),
        ("https://127.0.0.1@example.org/", false),
        ("http://192.168.10.10/", false),
        ("http://localhost/", false),
    ] {
        assert_eq!(is_loopback(url), expected, "{url}");
    }
}
