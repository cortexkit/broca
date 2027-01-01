//! List-price quotes for measured token usage on a bought-credit sign-in.
//!
//! A quote does not say whether credit was used or how much the user paid for it.

use std::collections::BTreeMap;

use fusiform_protocol::credit_billing::CreditUsage;
use fusiform_protocol::money::{Floor, Increment, MinimumQuantity, RateValue, UnitProvenance};
use fusiform_protocol::CreditBillingWire;
use serde::Deserialize;
use serde_json::Value;

/// Token rates from one ordinary, unfiltered `catalog.get` model row.
#[derive(Debug, Clone)]
pub struct CreditPrices {
    rates: BTreeMap<String, Rate>,
}

#[derive(Debug, Clone)]
enum Rate {
    UsdPerMillion { units: u64, exponent: u8 },
    StatedZero,
    BilledAs(String),
    Unavailable,
}

/// The sign-in, timing and applied settings of the request being quoted.
#[derive(Debug, Clone, Copy)]
pub struct CreditQuoteInput<'a> {
    pub provider_id: &'a str,
    pub auth_method: &'a str,
    pub at_ms: i64,
    /// All input tokens, including tokens read from or written to cache.
    pub prompt_tokens: u64,
    /// The applied service level; `None` means standard.
    pub level: Option<&'a str>,
}

/// The measured count in a disjoint token class (and cache-write lifetime, if known).
#[derive(Debug, Clone, Copy)]
pub struct CreditTokenCount<'a> {
    /// `rate.input`, `rate.output`, `rate.reasoning`, `rate.cache_read`, or `rate.cache_write`.
    pub class: &'a str,
    pub lifetime: Option<&'a str>,
    pub count: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CreditQuote {
    pub total_nanos: u64,
    /// The selected credit pricing relies on an unstated vendor rule.
    pub is_estimate: bool,
}

impl CreditPrices {
    /// Store the token-rate keys and their typed values, not the original JSON.
    /// Do not pass sign-in-specific facts: they can replace the ordinary list rates.
    pub fn from_facts(facts: &BTreeMap<String, Value>) -> Self {
        let rates = facts
            .iter()
            .filter(|(key, _)| {
                key.strip_prefix("rate.")
                    .and_then(|suffix| suffix.split('.').next())
                    .is_some_and(|class| {
                        matches!(
                            class,
                            "input" | "output" | "reasoning" | "cache_read" | "cache_write"
                        )
                    })
            })
            // Even an unavailable price can mark a band the selector has to honor.
            .map(|(key, value)| (key.clone(), Rate::decode(value)))
            .collect();
        Self { rates }
    }

    /// Price complete, nonoverlapping measurements, one entry per class and lifetime.
    /// If reasoning is already in the output count, don't submit it as another line.
    /// Returns `None` when the rule, measurements, selected prices or total are unusable.
    pub fn quote(
        &self,
        entries: &[CreditBillingWire],
        input: CreditQuoteInput<'_>,
        counts: &[CreditTokenCount<'_>],
    ) -> Option<CreditQuote> {
        // A provider can report zero tokens, or report no usage at all.
        if counts.is_empty() {
            return None;
        }
        let rule = CreditBillingWire::in_force(
            entries,
            input.provider_id,
            input.auth_method,
            input.at_ms,
        )?;
        let mut quote = CreditQuote {
            total_nanos: 0,
            is_estimate: false,
        };
        let mut measured_prompt = 0u64;
        for &CreditTokenCount {
            class,
            lifetime,
            count,
        } in counts
        {
            if count == 0 {
                continue;
            }
            match class {
                "rate.input" | "rate.cache_read" | "rate.cache_write" => {
                    measured_prompt = measured_prompt.checked_add(count)?;
                }
                "rate.output" | "rate.reasoning" => {}
                _ => return None,
            }
            if lifetime.is_some() && class != "rate.cache_write" {
                return None;
            }
            let billed_class = self.resolve_row_class(class)?;
            let selected = rule.rate_key(
                CreditUsage {
                    class: billed_class,
                    lifetime: lifetime.filter(|_| billed_class == class),
                    level: input.level,
                    prompt_tokens: input.prompt_tokens,
                },
                self.rates.keys().map(String::as_str),
            );
            let nanos = self.rates.get(&selected.key)?.nanos(count)?;
            quote.total_nanos = quote.total_nanos.checked_add(nanos)?;
            quote.is_estimate |= selected.is_estimate;
        }
        (measured_prompt == input.prompt_tokens).then_some(quote)
    }

    fn resolve_row_class<'a>(&'a self, mut class: &'a str) -> Option<&'a str> {
        // A chain with more links than rate keys must contain a cycle.
        for _ in 0..=self.rates.len() {
            match self.rates.get(class) {
                Some(Rate::BilledAs(key)) => class = key,
                _ => return Some(class),
            }
        }
        None
    }
}

impl Rate {
    fn decode(value: &Value) -> Self {
        match RateValue::deserialize(value) {
            Ok(RateValue::Priced {
                amount,
                per: None,
                inherited_from: None,
                floor: Floor::None | Floor::Unknown,
                increment: Increment::None | Increment::Unknown,
                minimum_quantity: MinimumQuantity::None | MinimumQuantity::Unknown,
            }) if amount.currency.as_str() == "USD"
                && amount.units > 0
                && amount.unit_provenance != UnitProvenance::Unknown =>
            {
                Self::UsdPerMillion {
                    units: amount.units.unsigned_abs(),
                    exponent: amount.exponent,
                }
            }
            // StatedZero drops amount fields on decode. A contradictory amount
            // must not turn a paid request into a zero-cost reservation.
            Ok(RateValue::StatedZero {
                inherited_from: None,
            }) if crate::runtime::spend_rates::usd_rate(Some(value)) == Some(0.0) => {
                Self::StatedZero
            }
            Ok(RateValue::BilledAs { key }) => Self::BilledAs(key),
            _ => Self::Unavailable,
        }
    }

    fn nanos(&self, count: u64) -> Option<u64> {
        match *self {
            Self::UsdPerMillion { units, exponent } => {
                let product = u128::from(units).checked_mul(u128::from(count))?;
                // Dollars per million to nanos per token introduces a factor of 10^3.
                let line = if exponent < 3 {
                    product.checked_mul(10u128.checked_pow(u32::from(3 - exponent))?)?
                } else {
                    // A denominator larger than u128 also exceeds the product;
                    // a positive line still rounds up to one nanodollar.
                    10u128.checked_pow(u32::from(exponent - 3)).map_or_else(
                        || u128::from(product != 0),
                        |denominator| product.div_ceil(denominator),
                    )
                };
                u64::try_from(line).ok()
            }
            Self::StatedZero => Some(0),
            Self::BilledAs(_) | Self::Unavailable => None,
        }
    }
}
