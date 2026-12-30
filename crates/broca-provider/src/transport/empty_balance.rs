//! Providers whose HTTP 402 always means that the account's prepaid balance is empty, although
//! the body doesn't say so in a code.

use broca_protocol::error::{ErrorClass, ProviderError, BILLING_EXHAUSTED};

/// The API hosts whose documentation gives 402 this one meaning, and what their body says:
///
/// - DeepSeek: "Insufficient Balance", "You have run out of balance"
///   (https://api-docs.deepseek.com/quick_start/error_codes). Its body reads
///   `{"error":{"message":"Insufficient Balance","type":"unknown_error","code":"invalid_request_error"}}`,
///   and the code is the one it also gives a malformed request.
/// - Inception: "billing inactive or quota exceeded"
///   (https://docs.inceptionlabs.ai/resources/error-codes), with the generic `account_error` body
///   "Account is inactive"
///   (https://docs.inceptionlabs.ai/api-reference/chat/create-a-chat-completion). Its 100M free
///   tokens are given once (https://docs.inceptionlabs.ai/resources/faq) and don't refill.
const HOSTS: [&str; 2] = ["api.deepseek.com", "api.inceptionlabs.ai"];

/// Reads such a 402 as `billing_exhausted`, so routing holds the empty credential back and the
/// person is told that the credit is used up. It is permanent with no reset: the balance stays
/// empty until somebody tops it up. The status on the exact host decides, never the wording, and
/// the provider's message is kept. Every other host's 402 keeps its own meaning: OpenRouter's, for
/// one, can be about a single request that is too large for the credit left.
pub(super) fn empty_balance(request_url: &str, status: u16, error: ProviderError) -> ProviderError {
    let documented = || {
        reqwest::Url::parse(request_url)
            .is_ok_and(|url| url.host_str().is_some_and(|host| HOSTS.contains(&host)))
    };
    if status != 402 || !documented() {
        return error;
    }
    ProviderError {
        refusal: None,
        class: ErrorClass::Permanent,
        provider_code: Some(BILLING_EXHAUSTED.to_string()),
        resets_at_ms: None,
        resets_at_source: None,
        limit_window: None,
        account_ref: None,
        credential_id: None,
        affordable_max_tokens: None,
        account_continue: None,
        ..error
    }
}
