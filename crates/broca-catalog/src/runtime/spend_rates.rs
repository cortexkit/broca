use super::{warm_rate, BTreeMap, BTreeSet, CostSchedule, CostTier, Value};

pub(super) const RATE_ROLES: [&str; 4] = [
    "rate.input",
    "rate.output",
    "rate.cache_read",
    "rate.cache_write",
];

pub(super) type ModeCosts = BTreeMap<String, ModeCost>;

#[derive(Clone)]
pub(super) struct ModeCost {
    input: f64,
    output: f64,
    cache_read: Option<f64>,
    cache_write: Option<f64>,
    combined: Vec<CostTier>,
}

pub(super) fn mode_costs(facts: &BTreeMap<String, Value>, priced_modes: &[String]) -> ModeCosts {
    priced_modes
        .iter()
        .filter(|mode| matches!(mode.as_str(), "fast" | "priority" | "ultrafast"))
        .filter_map(|mode| Some((mode.clone(), ModeCost::read(facts, mode)?)))
        .collect()
}

fn usd_rate(value: Option<&Value>) -> Option<f64> {
    // The catalog can state a zero without an amount or currency, but an explicit currency must be USD.
    if value?
        .get("currency")
        .is_some_and(|currency| currency.as_str() != Some("USD"))
    {
        return None;
    }
    warm_rate(value)
}

impl ModeCost {
    fn read(facts: &BTreeMap<String, Value>, mode: &str) -> Option<Self> {
        let [input, output, cache_read, cache_write] =
            RATE_ROLES.map(|role| usd_rate(facts.get(&format!("{role}.mode.{mode}"))));
        let (input, output) = (input?, output?);
        let thresholds: BTreeSet<_> = facts
            .keys()
            .filter_map(|key| {
                let selector = RATE_ROLES.iter().find_map(|role| key.strip_prefix(*role))?;
                let threshold = if let Some(after) = selector.strip_prefix(".above_context.") {
                    after.strip_suffix(&format!(".mode.{mode}"))?
                } else {
                    selector.strip_prefix(&format!(".mode.{mode}.above_context."))?
                };
                threshold.parse::<u64>().ok()?.checked_add(1)
            })
            .collect();
        let combined = thresholds
            .into_iter()
            .filter_map(|min_context| {
                let n = min_context - 1;
                let rates @ [input, output, cache_read, cache_write] = RATE_ROLES.map(|role| {
                    usd_rate(facts.get(&format!("{role}.above_context.{n}.mode.{mode}"))).or_else(
                        || usd_rate(facts.get(&format!("{role}.mode.{mode}.above_context.{n}"))),
                    )
                });
                rates.iter().any(Option::is_some).then_some(CostTier {
                    min_context,
                    input,
                    output,
                    cache_read,
                    cache_write,
                })
            })
            .collect();
        Some(Self {
            input,
            output,
            cache_read,
            cache_write,
            combined,
        })
    }

    pub(super) fn resolve(&self, bands: &[CostTier], context: u64) -> CostSchedule {
        let price = |base: f64, role: fn(&CostTier) -> Option<f64>| {
            let latest = |tiers: &[CostTier]| {
                tiers
                    .iter()
                    .rev()
                    .filter(|tier| tier.min_context <= context)
                    .find_map(|tier| Some((tier.min_context, role(tier)?)))
            };
            let band = latest(bands);
            let combined = latest(&self.combined);
            // A combined rate at the latest threshold is exact. A later base-only band can
            // raise the budget for this role but cannot drop it below the last combined rate.
            if let Some((_, rate)) =
                combined.filter(|(at, _)| band.is_none_or(|(band_at, _)| *at >= band_at))
            {
                rate
            } else {
                base.max(band.map_or(0.0, |(_, rate)| rate))
                    .max(combined.map_or(0.0, |(_, rate)| rate))
            }
        };
        let input = price(self.input, |tier| tier.input);
        CostSchedule {
            input: Some(input),
            output: Some(price(self.output, |tier| tier.output)),
            cache_read: Some(price(self.cache_read.unwrap_or(input), |tier| {
                tier.cache_read
            })),
            cache_write: Some(price(self.cache_write.unwrap_or(input), |tier| {
                tier.cache_write
            })),
            ..CostSchedule::default()
        }
    }
}
