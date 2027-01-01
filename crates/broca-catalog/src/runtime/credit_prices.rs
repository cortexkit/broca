use std::collections::{BTreeMap, BTreeSet};

use broca_protocol::Usage;
use fusiform_protocol::CreditBillingWire;

use super::{CatalogSnapshot, LoadedCatalog, PackedCatalogResponse};
use crate::credit::{CreditPrices, CreditQuote, CreditQuoteInput, CreditTokenCount};

/// The typed credit timeline from a successful `plan.prices` reply.
#[doc(hidden)]
pub struct CreditPriceInput {
    trust_id: String,
    entries: Vec<CreditBillingWire>,
}

impl CreditPriceInput {
    /// Decode just the `credit_billing` member, not the unrelated subscription prices.
    pub fn from_credit_billing(trust_id: String, credit_billing: &str) -> Option<Self> {
        if trust_id.is_empty() {
            return None;
        }
        let entries: Vec<_> = serde_json::from_str(credit_billing).ok()?;
        (!entries.is_empty()).then_some(Self { trust_id, entries })
    }

    pub(super) fn for_catalog(
        self,
        response: &PackedCatalogResponse,
        loaded: &LoadedCatalog,
    ) -> Option<SnapshotCreditPrices> {
        if response.trust_id.as_deref() != Some(self.trust_id.as_str()) {
            return None;
        }
        let providers: BTreeSet<_> = self
            .entries
            .iter()
            .map(|entry| entry.provider_id.as_str())
            .collect();
        let excluded: BTreeSet<_> = loaded
            .excluded_rows
            .iter()
            .map(|row| row.model.as_str())
            .collect();
        let mut rows = BTreeMap::<_, BTreeMap<_, _>>::new();
        for (identity, facts) in &response.models {
            let Some((provider, model)) = identity.split_once('/') else {
                continue;
            };
            // Batch rows admit present, usable ordinary models, but can include a prior row
            // kept when reassembly fails. Prices must come from this pass alone.
            if providers.contains(provider)
                && loaded.catalog.batch_rows.contains_key(identity)
                && !excluded.contains(identity.as_str())
            {
                rows.entry(provider.to_owned())
                    .or_default()
                    .insert(model.to_owned(), CreditPrices::from_facts(&facts.read()));
            }
        }
        Some(SnapshotCreditPrices {
            entries: self.entries,
            rows,
        })
    }
}

#[derive(Debug)]
pub(super) struct SnapshotCreditPrices {
    entries: Vec<CreditBillingWire>,
    rows: BTreeMap<String, BTreeMap<String, CreditPrices>>,
}

impl CatalogSnapshot {
    /// Price a spending check from the runner's token estimate, not the sign-in's API rates.
    /// A cache-only request must say it has zero fresh input and zero output. A missing
    /// total could hide a charge, so it leaves the whole request unpriced.
    pub fn credit_estimate(
        &self,
        provider_id: &str,
        model_id: &str,
        auth_method: &str,
        level: Option<&str>,
        at_ms: i64,
        usage: Usage,
    ) -> Option<CreditQuote> {
        let fresh = usage.input_tokens?;
        let read = usage.cached_input_tokens.unwrap_or(0);
        let writes = usage.cache_write_tokens.unwrap_or(0);
        let reasoning = usage.reasoning_tokens.unwrap_or(0);
        let visible = usage.output_tokens?.checked_sub(reasoning)?;
        // The lifetime counts replace the total. Never bill a partial split at a
        // cheaper generic rate or assume that the remainder has a particular lifetime.
        let (ordinary, five, hour) =
            match (usage.cache_write_5m_tokens, usage.cache_write_1h_tokens) {
                (None, None) => (writes, 0, 0),
                (Some(five), Some(hour))
                    if five.checked_add(hour)? == usage.cache_write_tokens? =>
                {
                    (0, five, hour)
                }
                _ => return None,
            };
        let line = |class, lifetime, count| CreditTokenCount {
            class,
            lifetime,
            count,
        };
        self.credit_quote(
            model_id,
            CreditQuoteInput {
                provider_id,
                auth_method,
                at_ms,
                level,
                prompt_tokens: fresh.checked_add(read)?.checked_add(writes)?,
            },
            &[
                line("rate.input", None, fresh),
                line("rate.cache_read", None, read),
                line("rate.cache_write", None, ordinary),
                line("rate.cache_write", Some("5m"), five),
                line("rate.cache_write", Some("1h"), hour),
                line("rate.output", None, visible),
                line("rate.reasoning", None, reasoning),
            ],
        )
    }

    /// Quote the ordinary list prices for a request using the credit rule at its own instant.
    /// Returns `None` if this snapshot cannot price the request.
    pub fn credit_quote(
        &self,
        model_id: &str,
        input: CreditQuoteInput<'_>,
        counts: &[CreditTokenCount<'_>],
    ) -> Option<CreditQuote> {
        let prices = self.0.credit_prices.as_ref()?;
        let row = prices.rows.get(input.provider_id)?.get(model_id)?;
        row.quote(&prices.entries, input, counts)
    }
}

#[cfg(test)]
mod tests;
