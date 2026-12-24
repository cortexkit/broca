//! ChatGPT's `persistent_cost_budget`: cost units a persistent run may spend, which its models
//! endpoint can serve in place of a deadline. The member, the words and the arithmetic are those
//! of Codex `rust-v0.180.0` (`codex-rs/protocol/src/openai_models.rs`,
//! `codex-rs/core/src/session/time_reminder.rs`, `codex-rs/core/src/context/rollout_budget.rs`,
//! Apache-2.0).
//!
//! The model never gets a message about the budget itself. Each current-time reminder carries a
//! second text part with the balance that is left. When the budget is renewed, the next reminder
//! just shows the full balance again.
//!
//! No run is admitted with such a budget yet. A resumed run has to go on from the balance it had,
//! so what a run has spent since its budget last started must be stored first.

use serde::Deserialize;
use serde_json::{json, Number, Value};

/// The budget and its prices, all in the units that the model's own instructions speak of.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct CostBudget {
    pub initial_budget: Number,
    pub cost_per_second: Number,
    /// The price of an input token that the provider didn't read from its cache.
    pub cost_per_prefill_token: Number,
    /// The price of an output token, reasoning included.
    pub cost_per_decode_token: Number,
    /// Start a full budget on the first request at least this many seconds after the budget
    /// started or was last renewed. Absent or zero never renews it.
    #[serde(default)]
    pub refresh_interval_seconds: Option<u32>,
}

/// What a run has used since its budget started or was last renewed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CostSpending {
    pub elapsed_ms: u64,
    /// Uncached input tokens. Codex doesn't count those of a run's first request.
    pub prefill_tokens: u64,
    /// Output tokens, the first request's included.
    pub decode_tokens: u64,
}

impl CostBudget {
    /// The renewal interval, when the budget renews at all.
    pub fn refresh_interval_seconds(&self) -> Option<u32> {
        self.refresh_interval_seconds.filter(|seconds| *seconds > 0)
    }

    /// The units left after `spent`, never below zero. `None` when a number of the budget is too
    /// large to calculate with.
    pub fn remaining(&self, spent: CostSpending) -> Option<f64> {
        let cost = spent.elapsed_ms as f64 / 1000.0 * self.cost_per_second.as_f64()?
            + spent.prefill_tokens as f64 * self.cost_per_prefill_token.as_f64()?
            + spent.decode_tokens as f64 * self.cost_per_decode_token.as_f64()?;
        Some((self.initial_budget.as_f64()? - cost).max(0.0))
    }
}

/// The text part that tells the model its balance.
pub fn budget_reminder_text(remaining_units: f64) -> String {
    let body = if remaining_units > 0.0 && remaining_units < 0.001 {
        "Less than 0.001 cost units remaining in budget.".to_owned()
    } else {
        format!("{remaining_units:.3} cost units remaining in budget.")
    };
    format!("<budget_reminder>{body}</budget_reminder>")
}

/// The developer message that reminds the model of the time `at_ms` and of its balance: one
/// message with two text parts, as Codex sends it.
pub fn time_and_budget_reminder(at_ms: u64, remaining_units: f64) -> Value {
    let part = |text: String| json!({"type": "input_text", "text": text});
    json!({
        "type": "message",
        "role": "developer",
        "content": [
            part(super::time_reminder_text(at_ms)),
            part(budget_reminder_text(remaining_units)),
        ],
    })
}

/// The cost budget that the models endpoint's answer `models` serves for the model `slug`
/// (`model_messages.persistent_cost_budget`), or `None` when it serves none. `Err` says what
/// doesn't read, without quoting it.
pub fn served_cost_budget(models: &Value, slug: &str) -> Result<Option<CostBudget>, String> {
    super::served_model(models, slug)?
        .get("model_messages")
        .and_then(|messages| messages.get("persistent_cost_budget"))
        .filter(|budget| !budget.is_null())
        .map(CostBudget::deserialize)
        .transpose()
        .map_err(|_| format!("{slug}'s persistent_cost_budget is not a valid cost budget"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A budget as the models endpoint serves it, with the numbers that Codex tests with.
    fn budget() -> Value {
        json!({
            "initial_budget": 100_000,
            "cost_per_second": 0.5,
            "cost_per_prefill_token": 0.1,
            "cost_per_decode_token": 0.2,
            "refresh_interval_seconds": 43_200,
        })
    }

    fn served(budget: Value) -> Result<Option<CostBudget>, String> {
        let models = json!({"models": [
            {"slug": "gpt-6.3-astra", "model_messages": {"persistent_cost_budget": budget}},
            {"slug": "gpt-other"},
        ]});
        assert_eq!(served_cost_budget(&models, "gpt-other"), Ok(None));
        assert!(served_cost_budget(&models, "gpt-missing").is_err());
        served_cost_budget(&models, "gpt-6.3-astra")
    }

    /// The balance counts time, uncached input and output, stops at zero, and is told to the
    /// model in Codex's words. The expected texts are Codex's, not made by this code.
    #[test]
    fn the_balance_and_its_words_are_codexs() {
        let budget = served(budget()).unwrap().unwrap();
        assert_eq!(budget.refresh_interval_seconds(), Some(43_200));
        for (elapsed_ms, prefill_tokens, decode_tokens, words) in [
            (0, 0, 0, "100000.000"),
            // The first request's 1,000 input tokens are free; its 10 output tokens are not.
            (60_000, 0, 10, "99968.000"),
            (120_000, 75, 60, "99920.500"),
        ] {
            let left = budget
                .remaining(CostSpending {
                    elapsed_ms,
                    prefill_tokens,
                    decode_tokens,
                })
                .unwrap();
            assert_eq!(
                budget_reminder_text(left),
                format!(
                    "<budget_reminder>{words} cost units remaining in budget.</budget_reminder>"
                )
            );
        }
        let overspent = CostSpending {
            decode_tokens: 1_000_000,
            ..CostSpending::default()
        };
        assert_eq!(budget.remaining(overspent), Some(0.0));
        for (left, words) in [
            (0.0, "0.000 cost units remaining in budget."),
            (0.0004, "Less than 0.001 cost units remaining in budget."),
            (0.001, "0.001 cost units remaining in budget."),
        ] {
            assert_eq!(
                budget_reminder_text(left),
                format!("<budget_reminder>{words}</budget_reminder>")
            );
        }
        // 2026-06-17 17:35:15 UTC
        assert_eq!(
            time_and_budget_reminder(1_781_717_715_000, 99_968.0),
            json!({"type": "message", "role": "developer", "content": [
                {"type": "input_text", "text": "<current_time_reminder>It is 2026-06-17 17:35:15 UTC.</current_time_reminder>"},
                {"type": "input_text", "text": "<budget_reminder>99968.000 cost units remaining in budget.</budget_reminder>"},
            ]})
        );
    }

    #[test]
    fn a_cost_budget_is_read_or_refused_whole() {
        assert_eq!(served(Value::Null), Ok(None));
        for seconds in [Value::Null, json!(0)] {
            let mut fixed = budget();
            fixed["refresh_interval_seconds"] = seconds;
            let read = served(fixed).unwrap().unwrap();
            assert_eq!(read.refresh_interval_seconds(), None);
        }
        let mut without = budget();
        without.as_object_mut().unwrap().remove("cost_per_second");
        let mut wrong = budget();
        wrong["cost_per_second"] = json!("SENTINEL-7f3a");
        for unreadable in [without, wrong, json!([])] {
            let refusal = served(unreadable).unwrap_err();
            assert!(refusal.contains("persistent_cost_budget"), "{refusal}");
            assert!(!refusal.contains("SENTINEL"), "{refusal}");
        }
    }
}
