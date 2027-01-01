use super::{warm_rate, BTreeMap, BTreeSet, CostSchedule, CostTier, Value};

pub(super) const RATE_ROLES: [&str; 4] = [
    "rate.input",
    "rate.output",
    "rate.cache_read",
    "rate.cache_write",
];

pub(super) type ModeCosts = BTreeMap<String, ModeCost>;

#[derive(Clone, Debug)]
pub(super) struct ModeCost {
    input: f64,
    output: f64,
    cache_read: Option<f64>,
    cache_write: Option<f64>,
    combined: Vec<CostTier>,
    reasoning: ReasoningPrices,
}

pub(super) fn mode_costs(facts: &BTreeMap<String, Value>, priced_modes: &[String]) -> ModeCosts {
    priced_modes
        .iter()
        .filter_map(|mode| Some((mode.clone(), ModeCost::read(facts, mode)?)))
        .collect()
}

pub(crate) fn usd_rate(value: Option<&Value>) -> Option<f64> {
    // The catalog can state a zero without an amount or currency, but an explicit currency must be USD.
    if value?
        .get("currency")
        .is_some_and(|currency| currency.as_str() != Some("USD"))
    {
        return None;
    }
    warm_rate(value)
}

/// A separate reasoning count is priced only by a quote or an explicit link to
/// output. Keep its thresholds out of the other roles' cache and context bands.
#[derive(Clone, Debug, Default)]
pub(super) struct ReasoningPrices {
    base: Option<f64>,
    bands: Box<[(u64, Option<f64>)]>,
}

impl ReasoningPrices {
    pub(super) fn at(&self, context: u64) -> Option<f64> {
        self.bands
            .iter()
            .rev()
            .find(|(above, _)| context > *above)
            .map_or(self.base, |(_, price)| *price)
    }

    pub(super) fn read(facts: &BTreeMap<String, Value>, mode: Option<&str>) -> Self {
        const REASONING: &str = "rate.reasoning";
        const OUTPUT: &str = "rate.output";
        let linked = |value: &Value| value["state"] == "billed_as" && value["key"] == OUTPUT;
        let base_link = facts.get(REASONING).is_some_and(linked);
        let at = |role: &str, above: Option<u64>| match (above, mode) {
            (None, None) => facts.get(role),
            (None, Some(m)) => facts.get(&format!("{role}.mode.{m}")),
            (Some(n), None) => facts.get(&format!("{role}.above_context.{n}")),
            (Some(n), Some(m)) => facts
                .get(&format!("{role}.above_context.{n}.mode.{m}"))
                .or_else(|| facts.get(&format!("{role}.mode.{m}.above_context.{n}"))),
        };
        let price = |reasoning_band, output_band| match at(REASONING, reasoning_band) {
            // An explicit refusal beats the base link. Without a joint quote
            // neither a mode-only nor a context-only amount may substitute.
            Some(value) if !linked(value) => usd_rate(Some(value)),
            None if !base_link => None,
            _ => usd_rate(at(OUTPUT, output_band)),
        };
        let mut changes = BTreeMap::<u64, (bool, bool)>::new();
        for key in facts.keys() {
            let (suffix, reasoning) = if let Some(s) = key.strip_prefix(REASONING) {
                (s, true)
            } else if let Some(s) = key.strip_prefix(OUTPUT) {
                (s, false)
            } else {
                continue;
            };
            let Some(n) = threshold(suffix, mode) else {
                continue;
            };
            let change = changes.entry(n).or_default();
            change.0 |= reasoning;
            change.1 |= !reasoning;
        }
        let (mut reasoning, mut output) = (None, None);
        let bands = changes
            .into_iter()
            .map(|(n, (r, o))| {
                if r {
                    reasoning = Some(n);
                }
                if o {
                    output = Some(n);
                }
                (n, price(reasoning, output))
            })
            .collect();
        Self {
            base: price(None, None),
            bands,
        }
    }
}

fn threshold(suffix: &str, mode: Option<&str>) -> Option<u64> {
    if let Some(tail) = suffix.strip_prefix(".above_context.") {
        return match tail.split_once(".mode.") {
            Some((n, m)) if Some(m) == mode => n.parse().ok(),
            Some(_) => None,
            None => tail.parse().ok(),
        };
    }
    let (m, n) = suffix
        .strip_prefix(".mode.")?
        .split_once(".above_context.")?;
    (Some(m) == mode).then(|| n.parse().ok())?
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
            reasoning: ReasoningPrices::read(facts, Some(mode)),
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
            reasoning: self.reasoning.at(context),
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
