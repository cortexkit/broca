//! Credential-bound account paths shared by Workers AI chat and decision calls.

pub const PROVIDER_ID: &str = "cloudflare-workers-ai";
pub const ACCOUNT_ID_PLACEHOLDER: &str = "${CLOUDFLARE_ACCOUNT_ID}";

/// Cloudflare uses 32 hex digits. Also allow other plain ids for compatible endpoints, but
/// never accept a value that could change the URL's path structure.
pub fn is_account_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

/// Find the first marker Workers AI cannot fill. Only a complete account path segment is
/// supported, so substitution cannot change the credential's checked egress host.
pub fn unresolved_url_placeholder(url: &str) -> Option<&str> {
    let first = crate::wire::unresolved_url_placeholder(url)?;
    let Some((_, authority_and_path)) = url.split_once("://") else {
        return Some(first);
    };
    let before_query = authority_and_path
        .split(['?', '#'])
        .next()
        .unwrap_or_default();
    let Some((_, path)) = before_query.split_once('/') else {
        return Some(first);
    };
    let path_end = url.len() - authority_and_path.len() + before_query.len();
    let path_start = path_end - path.len() - 1;

    let mut rest = url;
    while let Some(marker) = crate::wire::unresolved_url_placeholder(rest) {
        let start = url.len() - rest.len() + rest.find("${").unwrap();
        let end = start + marker.len();
        if marker != ACCOUNT_ID_PLACEHOLDER
            || start < path_start + "/accounts/".len()
            || !url[..start].ends_with("/accounts/")
            || end > path_end
            || (end < path_end && url.as_bytes()[end] != b'/')
        {
            return Some(marker);
        }
        rest = &url[end..];
    }
    None
}

#[cfg(test)]
mod tests {
    use super::{unresolved_url_placeholder, ACCOUNT_ID_PLACEHOLDER};

    #[test]
    fn workers_ai_account_template_is_only_a_path_segment() {
        assert_eq!(
            unresolved_url_placeholder(
                "https://example.test/accounts/${CLOUDFLARE_ACCOUNT_ID}/ai/v1"
            ),
            None
        );
        assert_eq!(
            unresolved_url_placeholder(
                "https://example.test/accounts/${CLOUDFLARE_ACCOUNT_ID}/${GATEWAY_ID}/ai/v1"
            ),
            Some("${GATEWAY_ID}")
        );
        for url in [
            "https://${CLOUDFLARE_ACCOUNT_ID}.example.test/ai/v1",
            "https://example.test/ai/v1?x=/accounts/${CLOUDFLARE_ACCOUNT_ID}",
            "https://example.test/accounts/${CLOUDFLARE_ACCOUNT_ID}-suffix/ai/v1",
        ] {
            assert_eq!(
                unresolved_url_placeholder(url),
                Some(ACCOUNT_ID_PLACEHOLDER)
            );
        }
    }
}
