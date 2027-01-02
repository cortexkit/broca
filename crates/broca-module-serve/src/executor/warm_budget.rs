//! A cache refresh can run long after the turn's spending reservation has closed. Its cost
//! belongs to that turn, but its permission and reservation are for this one refresh only.

use std::sync::Arc;

use super::extra_spend::{self, Blocked};
use broca_catalog::live::WireFamilyId;
use broca_module::{WarmError, WarmJob};
use broca_protocol::{spend_budget::MAX_NANOS, Usage};
use broca_session_loop::paid_extras::{self, CreditRequest};
use broca_session_loop::spend_limit::{accelerated_tier, BudgetOwner, Reservation};

/// Quote one refresh of the measured prefix. Responses also allows 16 output tokens. Rates are
/// dollars per million tokens, the tracker takes nanodollars. A missing input count, an unknown
/// tariff, or an estimate rounded to zero must not turn this into a zero-cost hold lookup.
fn estimate(
    owner: &dyn BudgetOwner,
    job: &WarmJob,
    family: WireFamilyId,
    at_ms: u64,
) -> Option<u64> {
    let tokens = job.prefix_tokens.filter(|count| *count > 0)?;
    let config = &job.config;
    let provider = config.billed_provider();
    let (render, model) = if job.base.uses_refusal_fallback() {
        let fallback = config.frozen_render_config.get("refusal_fallback")?;
        (
            fallback.get("frozen")?,
            fallback.get("model")?.get("model_id")?.as_str()?,
        )
    } else {
        (&config.frozen_render_config, config.model.model_id.as_str())
    };
    if let Some(selection) = config
        .auth_selection
        .as_ref()
        .filter(|selection| paid_extras::marked(selection))
    {
        let output = match family {
            WireFamilyId::AnthropicMessages => 0,
            WireFamilyId::OpenAiResponses | WireFamilyId::OpenAiResponsesChatgpt => 16,
            _ => return None,
        };
        let usage = Usage {
            input_tokens: Some(0),
            cached_input_tokens: Some(tokens),
            output_tokens: Some(output),
            ..Usage::default()
        };
        let mut request = CreditRequest::new(
            provider,
            model,
            selection.auth_method.as_deref(),
            render,
            at_ms,
            usage,
        );
        if output != 0 {
            // A prompt cache key is only a hint, so the refresh may pay for a cache miss.
            request.alternative = Some(Usage {
                input_tokens: Some(tokens),
                cached_input_tokens: None,
                ..usage
            });
        }
        return owner.credit_price(request);
    }
    let prices = if accelerated_tier(render).is_some() {
        owner.accelerated_rates(provider, model, render, tokens)?
    } else {
        owner.rates(provider, model)?
    };
    quote(&prices, tokens, family)
}

fn quote(
    prices: &broca_provider::spec::CostSchedule,
    tokens: u64,
    family: WireFamilyId,
) -> Option<u64> {
    let tier = prices
        .tiers
        .iter()
        .filter(|tier| tokens >= tier.min_context)
        .max_by_key(|tier| tier.min_context);
    let read = tier.map_or(prices.cache_read, |tier| tier.cache_read)?;
    let (input, output) = match family {
        WireFamilyId::AnthropicMessages => (read, 0.0),
        WireFamilyId::OpenAiResponses | WireFamilyId::OpenAiResponsesChatgpt => {
            // A prompt cache key is only a hint. Before asking we don't know how much of this
            // input will be cached, so reserve enough for a miss as well as a hit.
            let fresh = tier.map_or(prices.input, |tier| tier.input)?;
            if !fresh.is_finite() || fresh < 0.0 {
                return None;
            }
            (
                fresh.max(read),
                tier.map_or(prices.output, |tier| tier.output)? * 16.0,
            )
        }
        _ => return None,
    };
    let nanos = (tokens as f64 * input + output) * 1_000.0;
    (read >= 0.0 && output >= 0.0 && nanos.is_finite() && nanos > 0.0)
        .then(|| (nanos.ceil() as u64).min(MAX_NANOS))
}

pub(super) async fn reserve(
    owner: Option<&Arc<dyn BudgetOwner>>,
    job: &WarmJob,
    family: WireFamilyId,
    resolution: &super::AuthResolution,
    at_ms: u64,
) -> Result<Option<Reservation>, WarmError> {
    let credits = job
        .config
        .auth_selection
        .as_ref()
        .is_some_and(paid_extras::marked);
    let Some(owner) = owner else {
        return Ok(None);
    };
    let Some(selection) = resolution.selection.as_ref() else {
        return if credits {
            Err(WarmError::Unavailable(
                "no resolved account for this refresh".into(),
            ))
        } else {
            Ok(None)
        };
    };
    if !credits && !owner.needs_check(selection) {
        return Ok(None);
    }
    let id = broca_core::attempt_id::mint_attempt_id()
        .map_err(|error| WarmError::Unavailable(format!("warm spending request: {error}")))?;
    let credential = selection
        .resolved_credential_id
        .as_deref()
        .ok_or_else(|| WarmError::Unavailable("no resolved account for this refresh".into()))?;
    extra_spend::reserve(
        owner,
        &job.session,
        job.scope.as_ref(),
        format!("warm-{}", id.as_str()),
        credential,
        (estimate(owner.as_ref(), job, family, at_ms), credits),
        true,
    )
    .await
    .map(Some)
    .map_err(|reason| match reason {
        Blocked::Limit => WarmError::Unsupported("spend_limit_reached".into()),
        Blocked::Unavailable => WarmError::Unavailable("spending check unavailable".into()),
        Blocked::Check(error) => WarmError::SpendingCheckSkipped(error.message),
    })
}

pub(super) fn mark_sent(reservation: Option<&Reservation>) {
    if let Some(reservation) = reservation {
        reservation.mark_model_sent();
    }
}

#[test]
fn a_responses_refresh_budgets_for_a_miss_and_its_output() {
    let mut prices = broca_provider::spec::CostSchedule {
        input: Some(2.0),
        cache_read: Some(0.5),
        output: Some(3.0),
        ..Default::default()
    };
    for family in [
        WireFamilyId::OpenAiResponses,
        WireFamilyId::OpenAiResponsesChatgpt,
    ] {
        assert_eq!(quote(&prices, 100, family), Some(248_000));
    }
    prices.input = None;
    assert_eq!(quote(&prices, 100, WireFamilyId::OpenAiResponses), None);
    assert_eq!(
        quote(&prices, 100, WireFamilyId::AnthropicMessages),
        Some(50_000)
    );
}
