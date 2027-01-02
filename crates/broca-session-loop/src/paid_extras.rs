use broca_core::AuthSelection;
use broca_protocol::Usage;
use serde_json::Value;

const CHECKS_PAID_EXTRAS: bool = true;

#[cfg(all(debug_assertions, feature = "test-hooks"))]
tokio::task_local! {
    pub static CHECK_IN_TEST: ();
}

pub fn enabled() -> bool {
    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    if CHECK_IN_TEST.try_with(|_| ()).is_ok()
        || std::env::var_os("BROCA_TEST_HOOKS_CHECK_PAID_EXTRAS_V1").as_deref()
            == Some("1".as_ref())
    {
        return true;
    }
    CHECKS_PAID_EXTRAS
}

pub fn marked(selection: &AuthSelection) -> bool {
    enabled()
        && selection
            .account_decision
            .as_ref()
            .is_some_and(|choice| choice.paid_credits.is_some())
}

pub(crate) fn changed(old: Option<&AuthSelection>, new: &AuthSelection) -> bool {
    old.is_some_and(marked) != marked(new)
}

/// A quote can have two plausible token distributions. Both must be priced from one list,
/// even if a refresh replaces the list while the quote is being made.
pub struct CreditRequest<'a> {
    pub provider: &'a str,
    pub model: &'a str,
    pub auth_method: Option<&'a str>,
    pub level: Option<&'a str>,
    pub at_ms: u64,
    pub usage: Usage,
    pub alternative: Option<Usage>,
}

impl<'a> CreditRequest<'a> {
    pub fn new(
        provider: &'a str,
        model: &'a str,
        auth_method: Option<&'a str>,
        render: &'a Value,
        at_ms: u64,
        usage: Usage,
    ) -> Self {
        Self {
            provider,
            model,
            auth_method,
            level: crate::spend_limit::accelerated_tier(render),
            at_ms,
            usage,
            alternative: None,
        }
    }

    /// An unseen prompt can bill new input or a cache write. With no cache marker (or reported
    /// write lifetime), the request cannot use an explicit write rate.
    pub fn unseen(mut self, render: &Value, last: Option<Usage>) -> Self {
        let usage = self.usage;
        let Some(prompt) = usage.input_tokens.and_then(|fresh| {
            fresh
                .checked_add(usage.cached_input_tokens.unwrap_or(0))?
                .checked_add(usage.cache_write_tokens.unwrap_or(0))
        }) else {
            self.usage.input_tokens = None;
            return self;
        };
        self.usage = Usage {
            input_tokens: Some(prompt),
            output_tokens: usage.output_tokens,
            reasoning_tokens: usage.reasoning_tokens,
            ..Usage::default()
        };
        let lifetime = last
            .and_then(|last| {
                if last.cache_write_1h_tokens.unwrap_or(0) > 0 {
                    Some(true)
                } else {
                    (last.cache_write_5m_tokens.unwrap_or(0) > 0).then_some(false)
                }
            })
            .or_else(|| {
                let frozen = serde_json::from_value(render.clone()).ok()?;
                broca_provider::cache_warm::marker_ttl_ms(&frozen).map(|ttl| ttl >= 3_600_000)
            });
        self.alternative = lifetime.map(|hour| Usage {
            input_tokens: Some(0),
            cache_write_tokens: Some(prompt),
            cache_write_5m_tokens: Some(if hour { 0 } else { prompt }),
            cache_write_1h_tokens: Some(if hour { prompt } else { 0 }),
            ..self.usage
        });
        self
    }
}
