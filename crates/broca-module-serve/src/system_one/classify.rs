//! One `classify.run` call: validation, the batch hold, each item's provider call, and the
//! reply. The rules are `classifier/v1`'s `CONTRACT.md` and `cortexkit-model-batch`'s
//! `RULES.md`; the section numbers below are RULES'.

// An item's error is the role's own `ItemError`, returned once per provider call and stored or
// answered as it is; boxing it would buy nothing on a path that makes a network call each time.
#![allow(clippy::result_large_err)]

use std::sync::Arc;

use broca_catalog::ModelBatchRow;
use broca_store::system_one::{BatchClaim, Claimed, Outcome, StoredOutcome};
use broca_store::SystemOneStore;
use cortexkit_model_batch::{
    absent::{add_reported, input_cost_nanos},
    estimate::{
        cost_nanos, crosses_ceiling, estimate_item, nanos_to_usd, usd_to_nanos, Estimate,
        ItemCostInput, Rounding, Tokens,
    },
};
use cortexkit_role_classifier::{
    errors::{self, ItemError, Refusal},
    identity::BatchIdentity,
    provider::{item_code_for_status, workers_ai_item_code},
    reply::Usage,
    request::{
        check_catalog_row, check_request_bytes, parse_request, CatalogRow, ClassifyRequest,
        DECISION_KIND, SERVING_KINDS,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};

use super::{
    internal_refusal, ListedRow, ModelPin, ProviderReply, ReportedErrorUsage, SystemOne,
    ToolAdmission,
};
use crate::llm_tools::spend::{ItemSpend, MarkedItemError, Spend};

/// A bound on the tokens TypeSafe adds to each request around the state and questions (its
/// prompt template). TypeSafe documents none; the bound only has to be at least the real
/// figure, since it serves the spend ceiling, never the reported cost.
const OVERHEAD_TOKENS: u64 = 512;

/// No pinned model takes images yet; a bound is still required by the estimate.
const IMAGE_TOKENS_EACH: u64 = 4_096;

pub(crate) fn is_classifier_row(row: &ModelBatchRow) -> bool {
    row.kind
        .as_deref()
        .is_some_and(|kind| SERVING_KINDS.contains(&kind))
}

/// Keep the catalog's stated kind intact so the contract owns serving-kind admission and
/// a refusal can name the kind the catalog actually supplied.
pub(super) fn catalog_row(row: Option<&ModelBatchRow>) -> CatalogRow<'_> {
    match row {
        None => CatalogRow::Absent,
        Some(row) => match row.kind.as_deref() {
            None => CatalogRow::Kindless,
            Some(kind) => CatalogRow::Kind(kind),
        },
    }
}

/// The catalog price and charge basis used for a provider attempt.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Serialize)]
pub(super) struct FrozenRow {
    #[serde(default)]
    pub(super) input_rate_nanos: Option<i64>,
    #[serde(default)]
    pub(super) output_rate_nanos: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) charge_basis: Option<broca_core::ChargeBasis>,
}

#[derive(Default, Deserialize, Serialize)]
pub(super) struct StoredPrices {
    #[serde(flatten)]
    pub(super) current: FrozenRow,
    #[serde(
        default,
        skip_serializing_if = "super::list_admission::Earlier::is_empty"
    )]
    pub(super) earlier: super::list_admission::Earlier<FrozenRow>,
}

impl StoredPrices {
    pub(super) fn cost(
        &self,
        tokens: impl IntoIterator<Item = (u64, (Option<u64>, Option<u64>))>,
    ) -> Option<u64> {
        self.earlier
            .groups(self.current, tokens)
            .into_iter()
            .try_fold(0u64, |sum, (rate, tokens)| {
                sum.checked_add(batch_cost(&rate, &tokens)?)
            })
    }
}

impl FrozenRow {
    fn priced(&self) -> bool {
        self.input_rate_nanos.is_some() || self.output_rate_nanos.is_some()
    }
}

/// The parts of the request forwarded to the provider as the caller wrote them: the questions
/// and each item's state, as their exact text. Decoding through `Value` would respell numbers.
#[derive(Deserialize)]
pub(super) struct RawParams<'a> {
    #[serde(borrow)]
    pub(super) questions: &'a RawValue,
    #[serde(borrow)]
    pub(super) items: Vec<RawItem<'a>>,
}

#[derive(Deserialize)]
pub(super) struct RawItem<'a> {
    #[serde(borrow)]
    pub(super) state: &'a RawValue,
    /// Forwarded as written to a provider that takes images; validation already bounded them
    /// by the model's `images.max`, which is absent for a text-only model.
    #[serde(borrow, default)]
    pub(super) images: Option<&'a RawValue>,
}

/// The provider's reply, with its answers kept as the exact text it sent (RULES §12).
#[derive(Deserialize)]
struct ProviderAnswer<'a> {
    #[serde(borrow)]
    answers: &'a RawValue,
    #[serde(default)]
    usage: Option<Usage>,
    /// The version that answered, which the provider may name even when it differs from the
    /// one sent.
    #[serde(default)]
    model: Option<String>,
}

/// The model a reply names when it differs from the one broca sent. Such a reply is still
/// answered and stored: the row stays pinned, and the difference is only logged.
pub(super) fn answered_by_another_model<'a>(
    sent: &str,
    answered: Option<&'a str>,
) -> Option<&'a str> {
    answered.filter(|answered| *answered != sent)
}

/// One item of the reply.
#[derive(Serialize)]
struct ReplyItem<'a> {
    index: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    answers: Option<&'a RawValue>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<&'a MarkedItemError>,
    #[serde(skip_serializing_if = "Option::is_none")]
    usage: Option<Usage>,
}

#[derive(Serialize)]
struct Reply<'a> {
    batch_id: &'a str,
    model: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    decision_id: Option<&'a str>,
    items: Vec<ReplyItem<'a>>,
    usage: Usage,
    #[serde(skip_serializing_if = "Option::is_none")]
    cost_usd: Option<serde_json::Number>,
}

/// Where an item stands as the call goes.
pub(super) enum Slot {
    /// A stored outcome: from an earlier call, or recorded by this one.
    Stored(StoredOutcome),
    /// Not answered and not stored: a code that stopped the call, or one never stored. A
    /// model-tool call keeps the error's spend mark with it.
    Unsent(MarkedItemError),
}

/// This call's hold on a batch: the in-process claim, and the store's `running` row once it
/// is written. A call that ends normally (a reply or a refusal) gives it up through
/// [`Hold::release`], which waits for the store write. Dropping it is the fallback for a call
/// that panics or whose future is dropped: it removes the in-process claim and starts the
/// store release in the background, since nothing is left to wait for it. Either way a
/// failed store release is logged and the row stays held until the next start releases it.
pub(super) struct Hold<'a> {
    pub(super) service: &'a Arc<SystemOne>,
    pub(super) batch_id: String,
    pub(super) stored: bool,
    pub(super) local: bool,
}

/// End this process's store hold on a batch. A failure is only logged: the call is answered
/// anyway, and the next start releases every hold a previous process left.
fn release_stored(store: &SystemOneStore, role: &str, batch_id: &str, owner: &str) {
    if let Err(error) = store.release(role, batch_id, owner) {
        tracing::warn!(target: "system_one", %error, batch_id,
            "could not release a batch hold; the next start releases it");
    }
}

impl Hold<'_> {
    /// Release the store's row and wait for it, then the in-process claim (by dropping the
    /// hold). The reply leaves only after this, so once the release succeeds a caller that
    /// re-sends the same batch the moment it is answered finds the batch free, not
    /// `batch_in_progress`.
    pub(super) async fn release(mut self) {
        if self.stored {
            // Cleared first so the drop below does not start a second release. If this future
            // is dropped mid-wait, the blocking task still runs to completion.
            self.stored = false;
            let store = Arc::clone(self.service.store());
            let (role, batch_id, owner) = (
                self.service.role.clone(),
                self.batch_id.clone(),
                self.service.owner.clone(),
            );
            let released = tokio::task::spawn_blocking(move || {
                release_stored(&store, &role, &batch_id, &owner)
            })
            .await;
            if let Err(error) = released {
                tracing::warn!(target: "system_one", %error, batch_id = %self.batch_id,
                    "could not release a batch hold; the next start releases it");
            }
        }
    }
}

impl Drop for Hold<'_> {
    fn drop(&mut self) {
        if self.stored {
            let store = Arc::clone(self.service.store());
            let (role, batch_id, owner) = (
                self.service.role.clone(),
                self.batch_id.clone(),
                self.service.owner.clone(),
            );
            #[cfg(test)]
            let gate = self
                .service
                .fallback_release_gate
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .take();
            #[cfg(test)]
            let after_release = self
                .service
                .after_fallback_release
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .take();
            let release = move || {
                #[cfg(test)]
                if let Some(gate) = gate {
                    // Returns once the test drops the sending side.
                    let _ = gate.recv();
                }
                release_stored(&store, &role, &batch_id, &owner);
                #[cfg(test)]
                if let Some(after_release) = after_release {
                    after_release(store);
                }
            };
            match tokio::runtime::Handle::try_current() {
                Ok(runtime) => drop(runtime.spawn_blocking(release)),
                Err(_) => release(),
            }
        }
        if self.local {
            self.service
                .claims
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&self.batch_id);
        }
    }
}

pub(super) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, broca_store::system_one::SystemOneStoreError> + Send + 'static,
) -> Result<T, Refusal> {
    match tokio::task::spawn_blocking(work).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => {
            tracing::error!(target: "system_one", %error, "the batch store refused a write");
            Err(internal_refusal(
                "the batch store is unavailable; re-send the batch",
            ))
        }
        Err(error) => {
            tracing::error!(target: "system_one", %error, "a batch store task failed");
            Err(internal_refusal(
                "the batch store is unavailable; re-send the batch",
            ))
        }
    }
}

pub(super) fn sha256_hex(text: &str) -> String {
    Sha256::digest(text.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

pub(super) fn item_error_json(error: &ItemError) -> String {
    serde_json::to_string(error).expect("an item error encodes")
}

/// An item error as it is stored: with its spend mark for a model-tool call, so a replay
/// answers the same mark, and exactly as before for a `classifier/v1` call (`spend` is `None`).
pub(super) fn stored_error_json(error: &ItemError, spend: Option<ItemSpend>) -> String {
    match spend {
        None => item_error_json(error),
        Some(_) => serde_json::to_string(&MarkedItemError::new(error.clone(), spend))
            .expect("an item error encodes"),
    }
}

/// One item's estimate, at `rate` (zero for an unpriced input).
pub(super) fn estimate(
    request: &ClassifyRequest,
    index: usize,
    rate: i64,
) -> Result<Estimate, Refusal> {
    let item = &request.items[index];
    let state = Tokens::bound_of_json(&item.state)
        .map_err(|e| Refusal::invalid_params(format!("items[{index}].state"), e.0))?;
    let schema = Tokens::bound_of_json(&request.questions)
        .map_err(|e| Refusal::invalid_params("questions", e.0))?;
    let images = item.images.as_ref().map_or(0, |images| images.len() as u64);
    let input =
        ItemCostInput::new(state, schema, IMAGE_TOKENS_EACH, OVERHEAD_TOKENS).with_images(images);
    // An overflow is an estimate past any ceiling, never a wrapped small one.
    Ok(estimate_item(&input, rate).unwrap_or(Estimate::new(1, u64::MAX, u64::MAX)))
}

/// What answering an item cost, for the batch's recorded spend: the reported input at the
/// frozen rate, or the item's estimate when the provider did not report it, plus reported
/// output where output is priced.
pub(super) fn spend_of(frozen: &FrozenRow, usage: Option<&Usage>, estimate: &Estimate) -> u64 {
    let input = match (frozen.input_rate_nanos, usage.and_then(|u| u.input_tokens)) {
        (Some(rate), Some(tokens)) => cost_nanos(tokens, rate).unwrap_or(u64::MAX),
        (Some(_), None) => estimate.cost_nanos,
        (None, _) => 0,
    };
    let output = match (
        frozen.output_rate_nanos,
        usage.and_then(|u| u.output_tokens),
    ) {
        (Some(rate), Some(tokens)) if rate > 0 => cost_nanos(tokens, rate).unwrap_or(u64::MAX),
        _ => 0,
    };
    input.saturating_add(output)
}

/// The batch's cumulative cost over every answered item: absent when the model is unpriced,
/// or when an answered item did not report the tokens a priced direction bills (RULES §10).
pub(super) fn batch_cost(
    frozen: &FrozenRow,
    answered: &[(Option<u64>, Option<u64>)],
) -> Option<u64> {
    if !frozen.priced() {
        return None;
    }
    let mut total = 0u64;
    if let Some(rate) = frozen.input_rate_nanos {
        total = total.checked_add(
            input_cost_nanos(answered.iter().map(|(input, _)| *input), Some(rate)).ok()??,
        )?;
    }
    if let Some(rate) = frozen.output_rate_nanos.filter(|rate| *rate > 0) {
        total = total.checked_add(
            input_cost_nanos(answered.iter().map(|(_, output)| *output), Some(rate)).ok()??,
        )?;
    }
    Some(total)
}

/// The refusal a batch-level code met on the call's first provider call becomes (RULES §14).
pub(super) fn first_call_refusal(
    error: &ItemError,
    model: &str,
    provider: &dyn super::ClassifierProvider,
) -> Refusal {
    match error.code.as_str() {
        errors::AUTH_FAILED => {
            let mut refusal = Refusal::auth_failed();
            refusal.message = error.message.clone();
            refusal.detail.class = error.class.clone();
            if let Some(credential) = provider.credential_id() {
                refusal.detail.credential = Some(credential);
            }
            refusal
        }
        errors::MODEL_UNAVAILABLE => Refusal::model_unavailable(model),
        errors::ACCOUNT_LIMIT_EXHAUSTED => Refusal::account_limit_exhausted(),
        _ => Refusal::account_not_entitled(),
    }
}

/// Map one attempt's reply to the item's answer text and usage, or its error (RULES §15,
/// TypeSafe's errors by status).
pub(super) fn map_reply(
    reply: ProviderReply,
    pin: &ModelPin,
) -> Result<(String, Option<Usage>), ItemError> {
    match reply {
        ProviderReply::ClassifiedError { error, .. } => Err(error),
        ProviderReply::AttributedAnswer { body, .. } => {
            map_reply(ProviderReply::Answered(body), pin)
        }
        ProviderReply::Answered(body) => {
            let decoded: ProviderAnswer<'_> = serde_json::from_slice(&body).map_err(|e| {
                ItemError::for_code(
                    errors::PROVIDER_ERROR,
                    format!("the provider's reply did not decode: {e}"),
                )
            })?;
            if let Some(answered) =
                answered_by_another_model(&pin.provider_model, decoded.model.as_deref())
            {
                tracing::warn!(target: "system_one", catalog_id = %pin.catalog_id,
                    sent = %pin.provider_model, answered = %answered,
                    "the provider answered with a different model than the one sent");
            }
            if !decoded.answers.get().trim_start().starts_with('{') {
                return Err(ItemError::for_code(
                    errors::PROVIDER_ERROR,
                    "the provider's reply carried no answers object",
                ));
            }
            let usage = decoded.usage.filter(|usage| !usage.is_empty());
            Ok((decoded.answers.get().to_owned(), usage))
        }
        ProviderReply::Status {
            status,
            retry_after_ms,
        } => {
            let code = item_code_for_status(status).unwrap_or(errors::PROVIDER_ERROR);
            let mut error =
                ItemError::for_code(code, format!("the provider answered HTTP {status}"));
            if let (errors::RATE_LIMITED, Some(wait)) = (code, retry_after_ms) {
                error = error.with_retry_after_ms(wait);
            }
            Err(error)
        }
        ProviderReply::WorkersAiError {
            status,
            code,
            retry_after_ms,
            ..
        } => {
            let item_code = workers_ai_item_code(status, code).unwrap_or(errors::PROVIDER_ERROR);
            // The code goes into the message whether or not the table lists it, so a caller can
            // read a code the table does not map.
            let message = match code {
                Some(code) => format!("Workers AI answered HTTP {status} with error code {code}"),
                None => format!("Workers AI answered HTTP {status}"),
            };
            let mut error = ItemError::for_code(item_code, message);
            if let (errors::RATE_LIMITED, Some(wait)) = (item_code, retry_after_ms) {
                error = error.with_retry_after_ms(wait);
            }
            Err(error)
        }
        ProviderReply::Transport(message) | ProviderReply::Unconnected(message) => {
            Err(ItemError::for_code(
                errors::PROVIDER_ERROR,
                format!("the provider could not be reached: {message}"),
            ))
        }
        ProviderReply::Credential(message) => Err(ItemError::for_code(
            errors::AUTH_FAILED,
            format!("the provider credential could not be read: {message}"),
        )),
        // A local outage, not a sign-in problem: as a routed call answers the same failure.
        ProviderReply::CredentialUnavailable(message) => Err(ItemError::for_code(
            errors::PROVIDER_ERROR,
            format!("credential read unavailable: {message}"),
        )),
        ProviderReply::Withheld(message) => {
            Err(ItemError::for_code(errors::PROVIDER_ERROR, message))
        }
        // Only a model tool's gated credential answers this, and the tool turns it into a
        // refusal before anything is stored.
        ProviderReply::Unbillable(message) => Err(unbillable_error(&message)),
    }
}

/// The refusal code for a model tool call whose model or sign-in is not billed per token.
pub(crate) const COST_UNPRICEABLE: &str = cortexkit_llm_tools::errors::COST_UNPRICEABLE;

/// The item error a model tool's credential gate becomes: the sign-in the adapter was about to
/// send with is not billed per token, so nothing was sent.
pub(super) fn unbillable_error(message: &str) -> ItemError {
    ItemError::for_code(
        COST_UNPRICEABLE,
        format!("the model tool requires a sign-in billed per token: {message}"),
    )
}

/// The refusal for a model tool whose sign-in can't be used now, before anything is sent. A
/// vault that can't answer yet gets a retryable `provider_error`; a missing or an ineligible
/// sign-in gets `cost_unpriceable`.
pub(crate) fn sign_in_refusal(reason: super::ToolSignIn) -> Refusal {
    match reason {
        super::ToolSignIn::Missing(reason) => Refusal::new(COST_UNPRICEABLE, reason),
        super::ToolSignIn::Ineligible(reason) => unbillable_refusal(&reason),
        super::ToolSignIn::Unavailable(reason) => cortexkit_llm_tools::errors::refusal(
            errors::PROVIDER_ERROR,
            super::ToolSignIn::retry_message(&reason),
        )
        .expect("the contract classifies provider_error"),
    }
}

/// The refusal for a model tool whose sign-in is not billed per token, before anything is sent.
pub(crate) fn unbillable_refusal(reason: &str) -> Refusal {
    Refusal::new(
        COST_UNPRICEABLE,
        format!("the model tool requires a sign-in billed per token: {reason}"),
    )
}

/// What an attempt that failed may have cost, under the model tools' refusal-spend rule.
/// An error the provider answered with a status or code it does not bill (authentication, a
/// missing model, a rate limit, an item it rejected, the account's limits, an overload) and a
/// failure before anything was sent (no credential, no connection) spent nothing. An overload
/// (503, or Anthropic's 529) means the provider turned the request away without running it, so
/// it neither counts against the batch's ceiling nor stops a retry (the classifier role's
/// contract charges a batch only for what a provider ran). Every other failure may have
/// reached a billed model: another `provider_error` status (408, 500, 502, 504), a timeout, a
/// connection lost mid-request, or a 200 whose answer can't be used. [`error_spend`] replaces
/// that with the measured cost when the provider reported usage.
pub(super) fn reply_spend(reply: &ProviderReply) -> ItemSpend {
    let code = match reply {
        ProviderReply::Status {
            status: 503 | 529, ..
        }
        | ProviderReply::WorkersAiError { status: 503, .. } => return ItemSpend::Nothing,
        ProviderReply::ClassifiedError { may_have_spent, .. } => {
            return if *may_have_spent {
                ItemSpend::Unknown
            } else {
                ItemSpend::Nothing
            };
        }
        ProviderReply::Credential(_)
        | ProviderReply::CredentialUnavailable(_)
        | ProviderReply::Unbillable(_)
        | ProviderReply::Withheld(_)
        | ProviderReply::Unconnected(_) => return ItemSpend::Nothing,
        ProviderReply::Answered(_)
        | ProviderReply::AttributedAnswer { .. }
        | ProviderReply::Transport(_) => return ItemSpend::Unknown,
        ProviderReply::Status { status, .. } => item_code_for_status(*status),
        ProviderReply::WorkersAiError { status, code, .. } => workers_ai_item_code(*status, *code),
    };
    match code.unwrap_or(errors::PROVIDER_ERROR) {
        errors::PROVIDER_ERROR => ItemSpend::Unknown,
        _ => ItemSpend::Nothing,
    }
}

/// An unbilled refusal can be retried if it names a wait short enough to sit out inside the
/// call. A Workers AI 429 for the daily allocation (3036) is not a rate limit: waiting inside
/// this call cannot clear it.
pub(super) fn retry_wait(
    reply: &ProviderReply,
    service: &SystemOne,
) -> Option<std::time::Duration> {
    // A second attempt must not spend another call's ceiling or conceal a charge the
    // first attempt may already have incurred.
    if reply_spend(reply) != ItemSpend::Nothing {
        return None;
    }
    let wait = match reply {
        ProviderReply::ClassifiedError { error, .. }
            if error.class == errors::ErrorClass::Transient =>
        {
            error.retry_after_ms?
        }
        ProviderReply::Status {
            status: 429 | 503 | 529,
            retry_after_ms: Some(wait),
        } => *wait,
        ProviderReply::WorkersAiError {
            status: status @ (429 | 503),
            code,
            retry_after_ms: Some(wait),
            ..
        } if workers_ai_item_code(*status, *code) == Some(errors::RATE_LIMITED) => *wait,
        _ => return None,
    };
    Some(std::time::Duration::from_millis(wait))
        .filter(|wait| *wait <= service.config.max_retry_wait)
}

/// One item's provider call, retried only after a proven-unbilled failure the provider
/// marked retryable. Only the terminal attempt can have spent anything.
async fn call_provider(
    service: &SystemOne,
    pin: &ModelPin,
    body: String,
    frozen: &FrozenRow,
) -> Result<PaidAnswer, FailedAnswer> {
    let slot = service.model_slot(&pin.catalog_id);
    let mut attempt = 0;
    loop {
        attempt += 1;
        let reply = {
            let _permit = slot.acquire().await;
            pin.provider.call(body.clone()).await
        };
        let code = match &reply {
            ProviderReply::ClassifiedError {
                error,
                provider_code,
                ..
            } => Some(provider_code.clone().unwrap_or_else(|| error.code.clone())),
            ProviderReply::Answered(_) | ProviderReply::AttributedAnswer { .. } => None,
            ProviderReply::Status { status, .. } => Some(status.to_string()),
            ProviderReply::WorkersAiError { status, code, .. } => {
                Some(code.map_or_else(|| status.to_string(), |code| code.to_string()))
            }
            ProviderReply::Transport(_) | ProviderReply::Unconnected(_) => {
                Some("transport_error".into())
            }
            ProviderReply::Credential(_) => Some("auth_failed".into()),
            ProviderReply::CredentialUnavailable(_) => Some("credential_unavailable".into()),
            // Nothing reached the provider, so its health shows no error.
            ProviderReply::Unbillable(_) | ProviderReply::Withheld(_) => None,
        };
        if let Some(code) = code {
            service
                .metrics
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .last_provider_error
                .insert(
                    pin.catalog_id.split('/').next().unwrap_or_default().into(),
                    code,
                );
        }
        match retry_wait(&reply, service) {
            Some(wait) if attempt < service.config.max_attempts => {
                tokio::time::sleep(wait).await;
            }
            _ => {
                let (spend, reported) = error_spend(&reply, pin, frozen);
                return paid_answer(reply, pin).map_err(|error| FailedAnswer {
                    error,
                    spend,
                    reported,
                    credential_refusal_proof: None,
                });
            }
        }
    }
}

pub(super) struct FailedAnswer {
    pub(super) error: ItemError,
    pub(super) spend: ItemSpend,
    pub(super) reported: Option<Box<ReportedErrorUsage>>,
    pub(super) credential_refusal_proof: Option<super::CredentialRefusalProof>,
}

/// What `reply` cost if its answer can't be used, and the usage the provider reported for it.
/// The usage is read apart from the answer, so an unusable one keeps its measured cost.
pub(super) fn error_spend(
    reply: &ProviderReply,
    pin: &ModelPin,
    frozen: &FrozenRow,
) -> (ItemSpend, Option<Box<ReportedErrorUsage>>) {
    let reported = match reply {
        ProviderReply::ClassifiedError { reported, .. }
        | ProviderReply::WorkersAiError { reported, .. } => reported.clone(),
        ProviderReply::AttributedAnswer {
            body,
            auth_selection,
            account_ref,
        } => ReportedErrorUsage::read(body, auth_selection.clone(), account_ref.clone()),
        ProviderReply::Answered(body) => {
            ReportedErrorUsage::read(body, pin.provider.credential_id(), None)
        }
        _ => None,
    };
    let spend = reported
        .as_ref()
        .and_then(|r| batch_cost(frozen, &[(r.usage.input_tokens, r.usage.output_tokens)]))
        .map_or_else(|| reply_spend(reply), ItemSpend::Measured);
    (spend, reported)
}

pub(super) fn budget_debit(spend: ItemSpend, ceiling: Option<u64>) -> u64 {
    match spend {
        ItemSpend::Nothing => 0,
        ItemSpend::Unknown => super::unknown_spend_debit(ceiling),
        ItemSpend::Measured(nanos) => nanos,
    }
}

pub(super) fn fact_context(
    service: &SystemOne,
    model: &str,
    auth_selection: Option<String>,
    account_ref: Option<String>,
    spend_nanos: u64,
) -> Option<broca_store::system_one::FactContext> {
    let export = service.export.as_ref()?;
    let (provider, model) = super::catalog_key_parts(model)?;
    Some(broca_store::system_one::FactContext {
        source_instance_id: export.source_instance_id().into(),
        provider: provider.into(),
        model: model.into(),
        auth_selection,
        account_ref,
        spend_nanos,
    })
}

pub(super) struct PaidAnswer {
    pub(super) answers: String,
    pub(super) usage: Option<Usage>,
    pub(super) auth_selection: Option<String>,
    pub(super) account_ref: Option<String>,
}

pub(super) fn paid_answer(reply: ProviderReply, pin: &ModelPin) -> Result<PaidAnswer, ItemError> {
    let (auth_selection, account_ref) = match &reply {
        ProviderReply::AttributedAnswer {
            auth_selection,
            account_ref,
            ..
        } => (auth_selection.clone(), account_ref.clone()),
        _ => (pin.provider.credential_id(), None),
    };
    map_reply(reply, pin).map(|(answers, usage)| PaidAnswer {
        answers,
        usage,
        auth_selection,
        account_ref,
    })
}

/// Serve one `classify.run` from inside this process.
#[cfg(test)]
pub(crate) async fn run(
    service: &Arc<SystemOne>,
    params: &str,
    scope: &broca_store::system_one::BatchScope,
    admitted_at_ms: Option<i64>,
) -> Result<Box<RawValue>, Refusal> {
    run_inner(
        service,
        params,
        scope,
        admitted_at_ms,
        None,
        None,
        None,
        &mut false,
    )
    .await
}

pub(super) fn admit_tool(
    service: &SystemOne,
    params: &str,
    stored: Option<&broca_store::system_one::StoredBatch>,
) -> Result<ToolAdmission, Refusal> {
    let request = cortexkit_role_classifier::request::parse_request_for(
        params,
        &cortexkit_role_classifier::describe::RoleDescribe::new(
            cortexkit_role_classifier::describe::Limits::new(
                service.config.max_items,
                service.config.max_request_bytes,
            ),
            vec![],
        ),
    )?;
    let (frozen, trust_id) = if let Some(stored) = stored {
        let frozen = serde_json::from_str::<FrozenRow>(&stored.frozen_row)
            .map_err(|_| internal_refusal("the stored tool price does not decode"))?;
        (frozen, stored.trust_id.clone())
    } else {
        check_request_bytes(
            params.len(),
            &cortexkit_role_classifier::describe::Limits::new(
                service.config.max_items,
                service.config.max_request_bytes,
            ),
        )?;
        let listed = service
            .catalog
            .listed(request.model.as_deref().unwrap_or_default());
        check_catalog_row(
            request.model.as_deref().unwrap_or_default(),
            catalog_row(listed.as_ref().map(|listed| &listed.row)),
        )?;
        let ListedRow { row, trust_id } = listed.expect("catalog admission checked presence");
        let pin = service
            .pin(request.model.as_deref().unwrap_or_default())
            .ok_or_else(|| {
                Refusal::model_unavailable(request.model.as_deref().unwrap_or_default())
            })?;
        service.check_images_request(&request, &service.model_entry(pin, &row))?;
        // Recorded as billed per token, the only basis this admission accepts, so a later
        // re-send of the stored batch (and an older broca reading it) finds the bytes it always
        // wrote. Whether the sign-in really is billed per token is the vault's answer, checked
        // below for the credential the call would send with.
        let frozen = FrozenRow {
            input_rate_nanos: row.input_rate_nanos,
            output_rate_nanos: row.output_rate_nanos,
            charge_basis: Some(broca_core::ChargeBasis::MeteredApi),
        };
        (frozen, trust_id)
    };
    // A stored batch keeps the basis it was admitted with; one recorded with any other basis
    // is still refused.
    if frozen.charge_basis != Some(broca_core::ChargeBasis::MeteredApi)
        || frozen.input_rate_nanos.is_none_or(|rate| rate < 0)
        || frozen.output_rate_nanos.is_some_and(|rate| rate > 0)
    {
        return Err(Refusal::new(
            "cost_unpriceable",
            "the model requires a per-token input price and no positive output price",
        ));
    }
    // A per-token price is not enough: the sign-in the call would send with must be billed per
    // token too. A stored batch reaching here has no final outcome, so it would send again.
    let model = request.model.as_deref().unwrap_or_default();
    let pin = service
        .pin(model)
        .ok_or_else(|| Refusal::model_unavailable(model))?;
    service
        .tool_provider(&pin.provider)
        .map_err(sign_in_refusal)?;
    Ok(ToolAdmission {
        frozen_row: serde_json::to_string(&frozen).expect("admitted pricing encodes"),
        trust_id,
    })
}

pub(super) fn replay_tool(
    params: &str,
    stored: &broca_store::system_one::StoredBatch,
) -> Result<Box<RawValue>, Refusal> {
    let mut request = parse_request(params)?;
    if request.model.is_none() {
        request.model = Some(stored.model.clone());
    }
    let frozen: FrozenRow = serde_json::from_str(&stored.frozen_row)
        .map_err(|_| internal_refusal("the stored tool price does not decode"))?;
    reply(
        &request,
        &frozen,
        stored
            .outcomes
            .iter()
            .cloned()
            .map(|outcome| Some(Slot::Stored(outcome)))
            .collect(),
        true,
    )
}

/// The tool supplies its argument digest and a read-only replay snapshot. Classifier callers
/// retain their identity digest and live-catalog admission, including their original bytes.
/// `dispatched` turns true before this call starts its first provider attempt (before it even
/// waits for a provider slot), so a refusal returned while it is still false provably spent
/// nothing. `admitted_at_ms`, when given, is when the call was first admitted: a new batch's
/// retention runs from it instead of from now. `project_id` is the one the daemon stamped on the
/// caller's route.
#[allow(clippy::too_many_arguments)]
pub(super) async fn run_inner(
    service: &Arc<SystemOne>,
    params: &str,
    scope: &broca_store::system_one::BatchScope,
    admitted_at_ms: Option<i64>,
    tool: Option<(&str, &ToolAdmission)>,
    images: Option<&super::images::PreparedImages>,
    project_id: Option<&str>,
    dispatched: &mut bool,
) -> Result<Box<RawValue>, Refusal> {
    let flush = Arc::clone(service);
    tokio::task::spawn_blocking(move || flush.flush_facts())
        .await
        .map_err(|_| internal_refusal("usage export recovery task failed"))?
        .map_err(|_| internal_refusal("usage export is unavailable; re-send the batch"))?;
    let limits = cortexkit_role_classifier::describe::Limits::new(
        service.config.max_items,
        service.config.max_request_bytes,
    );
    // §8: everything is checked before anything is written or sent.
    check_request_bytes(params.len(), &limits)?;
    let request = cortexkit_role_classifier::request::parse_request_for(
        params,
        &cortexkit_role_classifier::describe::RoleDescribe::new(limits, vec![]),
    )?;
    let raw: RawParams<'_> = serde_json::from_str(params)
        .map_err(|e| Refusal::invalid_params("params", e.to_string()))?;
    let snapshot = if service.send_list.is_some() {
        service
            .stored_batch(&request.batch_id)
            .await
            .map_err(|_| internal_refusal("batch replay is unavailable"))?
            .filter(|row| {
                row.scope.as_ref() == Some(scope)
                    && (service.clock)().saturating_sub(row.admitted_at_ms)
                        < broca_store::system_one::RETENTION_MS
            })
    } else {
        None
    };
    let replay = snapshot.as_ref().is_some_and(|row| {
        row.outcomes
            .iter()
            .filter(|item| super::routed::retained(item))
            .count()
            == request.items.len()
    });
    let current = match service.send_list.as_ref().filter(|_| !replay) {
        Some(list) => Some(super::list_admission::current(list).await),
        None => None,
    };
    let blocked = current.as_ref().is_some_and(Result::is_err);
    let replacement = current
        .as_ref()
        .and_then(|current| current.as_ref().ok())
        .is_some_and(|id| {
            snapshot
                .as_ref()
                .map(|row| &row.trust_id)
                .or_else(|| tool.map(|(_, admission)| &admission.trust_id))
                != Some(id)
        });
    let listed = if replay || blocked {
        Some(ListedRow {
            row: broca_catalog::ModelBatchRow {
                model_name: None,
                provider_name: None,
                kind: Some(DECISION_KIND.into()),
                context_tokens: None,
                attachment: true,
                input_rate_nanos: None,
                output_rate_nanos: None,
            },
            trust_id: snapshot.as_ref().and_then(|row| row.trust_id.clone()),
        })
    } else if let Some((_, admission)) = tool.filter(|_| !replacement) {
        let frozen: FrozenRow = serde_json::from_str(&admission.frozen_row)
            .map_err(|_| internal_refusal("the stored tool price does not decode"))?;
        Some(ListedRow {
            row: broca_catalog::ModelBatchRow {
                model_name: None,
                provider_name: None,
                kind: Some(DECISION_KIND.into()),
                context_tokens: None,
                attachment: false,
                input_rate_nanos: frozen.input_rate_nanos,
                output_rate_nanos: frozen.output_rate_nanos,
            },
            trust_id: admission.trust_id.clone(),
        })
    } else {
        service
            .catalog
            .listed(request.model.as_deref().unwrap_or_default())
    };
    check_catalog_row(
        request.model.as_deref().unwrap_or_default(),
        catalog_row(listed.as_ref().map(|listed| &listed.row)),
    )?;
    let listed = listed.expect("check_catalog_row refuses an absent row");
    if let Some(Ok(id)) = &current {
        if replacement && listed.trust_id != *id {
            return Err(super::list_admission::unavailable_refusal());
        }
    }
    // A classifier row broca has no route to: the catalog knows it, broca cannot serve it.
    let pin = service
        .pin(request.model.as_deref().unwrap_or_default())
        .ok_or_else(|| Refusal::model_unavailable(request.model.as_deref().unwrap_or_default()))?
        .clone();
    // Every usage fact names the provider id and the model id apart. A routed key that does
    // not split into both could not be attributed, so it is refused here, before anything is
    // written or sent, rather than answered and billed without a fact.
    if super::catalog_key_parts(request.model.as_deref().unwrap_or_default()).is_none() {
        return Err(Refusal::model_unavailable(
            request.model.as_deref().unwrap_or_default(),
        ));
    }
    let entry = service.model_entry(&pin, &listed.row);
    if (tool.is_none() || replacement) && !blocked && !replay {
        if service.send_list.is_some() {
            let mut unanswered = request.clone();
            if let Some(snapshot) = &snapshot {
                for item in snapshot
                    .outcomes
                    .iter()
                    .filter(|item| super::routed::retained(item))
                {
                    if let Some(request) = unanswered.items.get_mut(item.index as usize) {
                        request.images = None;
                    }
                }
            }
            super::routed::check_model_request(
                service,
                &unanswered,
                &entry,
                images.unwrap_or(&super::images::PreparedImages::default()),
            )?;
        } else {
            service.check_images_request(&request, &entry)?;
        }
    }
    for (i, item) in request.items.iter().enumerate() {
        if let Some(j) = item
            .images
            .iter()
            .flatten()
            .position(|image| image.reference().is_some())
        {
            if images.is_none_or(|prepared| prepared.0.len() != request.items.len()) {
                return Err(cortexkit_model_batch::image::ResolveFailure::Unavailable
                    .refusal(format!("items[{i}].images[{j}]")));
            }
        }
    }

    let identity =
        BatchIdentity::of(&request).map_err(|e| Refusal::invalid_params("items", e.0))?;
    let identity_json = serde_json::to_string(&identity).expect("an identity encodes");
    let digest = tool.map_or_else(
        || sha256_hex(&identity_json),
        |(digest, _)| digest.to_owned(),
    );
    // A ceiling too large for the arithmetic is no ceiling at all in practice.
    let sent_ceiling = request
        .max_cost_usd
        .as_ref()
        .map(|usd| usd_to_nanos(usd, Rounding::Down).unwrap_or(u64::MAX));

    // §3, in process: a second call for a batch this process holds is refused at once.
    {
        let mut claims = service.claims.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(recorded) = claims.get(&request.batch_id) {
            if recorded != scope {
                return Err(Refusal::new(
                    "batch_scope_mismatch",
                    "batch_id is running under a different scope",
                ));
            }
            return Err(Refusal::batch_in_progress(
                super::BATCH_IN_PROGRESS_RETRY_AFTER_MS,
            ));
        }
        claims.insert(request.batch_id.clone(), scope.clone());
    }
    let mut hold = Hold {
        service,
        batch_id: request.batch_id.clone(),
        stored: false,
        local: true,
    };
    let mut spend_hold = None;
    // Everything after the in-process claim runs in `serve_claimed`, so that every way the
    // call can end normally once the store row may exist (a reply, a scope or reuse refusal,
    // a failed outcome or usage-export write, a failed outbox flush) passes through the
    // awaited release below before `run` returns.
    let answer = serve_claimed(
        service,
        scope,
        &mut hold,
        &request,
        &raw,
        &listed,
        &pin,
        &identity,
        &identity_json,
        &digest,
        sent_ceiling,
        admitted_at_ms,
        tool.map(|(_, admission)| admission.frozen_row.as_str()),
        replacement,
        blocked,
        images,
        project_id,
        &mut spend_hold,
        dispatched,
    )
    .await;
    if let Some(spend_hold) = spend_hold {
        spend_hold.release().await;
    }
    hold.release().await;
    answer
}

/// The part of one `classify.run` that runs while this call holds the batch: the store claim,
/// each item's provider call and outcome write, and the reply. `run_inner` releases `hold` and
/// `spend_hold` after it, whatever it returns.
// The arguments are the request as `run_inner` already checked it; a struct for one call site
// would only rename them.
#[allow(clippy::too_many_arguments)]
async fn serve_claimed(
    service: &Arc<SystemOne>,
    scope: &broca_store::system_one::BatchScope,
    hold: &mut Hold<'_>,
    request: &ClassifyRequest,
    raw: &RawParams<'_>,
    listed: &ListedRow,
    pin: &ModelPin,
    identity: &BatchIdentity,
    identity_json: &str,
    digest: &str,
    sent_ceiling: Option<u64>,
    admitted_at_ms: Option<i64>,
    tool_frozen: Option<&str>,
    replacement: bool,
    blocked: bool,
    prepared: Option<&super::images::PreparedImages>,
    project_id: Option<&str>,
    spend_hold: &mut Option<super::budget::SpendHold>,
    dispatched: &mut bool,
) -> Result<Box<RawValue>, Refusal> {
    let is_tool = tool_frozen.is_some();
    // Only a model-tool call marks its item errors with their spend; `classifier/v1` replies
    // stay as they were.
    let mark = |spend: ItemSpend| is_tool.then_some(spend);
    let live_frozen = if let Some(frozen) = tool_frozen.filter(|_| !replacement) {
        serde_json::from_str(frozen)
            .map_err(|_| internal_refusal("the admitted tool price does not decode"))?
    } else {
        FrozenRow {
            input_rate_nanos: listed.row.input_rate_nanos,
            output_rate_nanos: listed.row.output_rate_nanos,
            charge_basis: is_tool.then_some(broca_core::ChargeBasis::MeteredApi),
        }
    };
    let now = (service.clock)();
    let claimed = {
        let store = Arc::clone(service.store());
        let (role, batch_id, model, owner) = (
            service.role.clone(),
            request.batch_id.clone(),
            request.model.clone().unwrap_or_default(),
            service.owner.clone(),
        );
        let (identity_json, digest) = (identity_json.to_owned(), digest.to_owned());
        let frozen = serde_json::to_string(&live_frozen).expect("frozen facts encode");
        let trust_id = listed.trust_id.clone();
        let scope = scope.clone();
        blocking(move || {
            store.claim_admitted_at(
                &BatchClaim {
                    role: &role,
                    batch_id: &batch_id,
                    model: &model,
                    identity: &identity_json,
                    body_digest: &digest,
                    frozen_row: &frozen,
                    trust_id: trust_id.as_deref(),
                    scope: &scope,
                    ceiling_nanos: sent_ceiling,
                    owner: &owner,
                    now_ms: now,
                },
                admitted_at_ms.unwrap_or(now),
            )
        })
        .await?
    };
    let (fresh, mut prices, mut trust_id, ceiling, mut spent, stored) = match claimed {
        Claimed::Expired => return Err(super::routed::unavailable_refusal(
            "batch content has expired; routing cleanup must finish before this id can be reused",
        )),
        Claimed::ScopeMismatch => {
            return Err(Refusal::new(
                "batch_scope_mismatch",
                "batch_id belongs to a different scope; a retry cannot change its attribution",
            ))
        }
        // §2: a different body under a recorded id names the first part that differs.
        Claimed::Reuse { recorded_identity } => {
            let recorded: BatchIdentity = serde_json::from_str(&recorded_identity)
                .map_err(|_| internal_refusal("a recorded batch identity does not decode"))?;
            let field = recorded
                .first_difference(identity)
                .unwrap_or_else(|| "items".to_owned());
            return Err(Refusal::batch_id_reuse(field));
        }
        Claimed::InProgress => {
            return Err(Refusal::batch_in_progress(
                super::BATCH_IN_PROGRESS_RETRY_AFTER_MS,
            ))
        }
        Claimed::Fresh => (
            true,
            StoredPrices {
                current: live_frozen,
                ..Default::default()
            },
            listed.trust_id.clone(),
            sent_ceiling,
            0u64,
            Vec::new(),
        ),
        Claimed::Resumed(record) => {
            hold.stored = true;
            (
                false,
                serde_json::from_str::<StoredPrices>(&record.frozen_row).unwrap_or_default(),
                record.trust_id,
                record.ceiling_nanos,
                record.spent_nanos,
                record.outcomes,
            )
        }
    };
    hold.stored = true;

    // §4: what each item needs. A stored answer and a stored permanent error are served as
    // stored; a stored transient error and an item with nothing stored get a provider call.
    let mut slots: Vec<Option<Slot>> = (0..request.items.len()).map(|_| None).collect();
    for outcome in stored {
        let index = outcome.index as usize;
        if index >= slots.len() {
            continue;
        }
        let keep = match &outcome.outcome {
            Outcome::Answered(_) => true,
            Outcome::Failed(text) => serde_json::from_str::<ItemError>(text)
                .map_or(true, |error| !error.is_retried_on_resend()),
        };
        if keep {
            slots[index] = Some(Slot::Stored(outcome));
        }
    }
    if blocked {
        for slot in slots.iter_mut().filter(|slot| slot.is_none()) {
            *slot = Some(Slot::Unsent(MarkedItemError::new(
                ItemError::for_code(errors::PROVIDER_ERROR, super::list_admission::UNAVAILABLE),
                mark(ItemSpend::Nothing),
            )));
        }
        if fresh {
            discard_fresh(service, &request.batch_id).await;
            hold.stored = false;
        }
        return reply_with_prices(request, &prices, slots, is_tool, None);
    }
    let replace =
        !fresh && replacement && trust_id != listed.trust_id && slots.iter().any(Option::is_none);
    if replace {
        prices.earlier.replace(
            prices.current,
            live_frozen,
            slots.iter().filter_map(|slot| match slot {
                Some(Slot::Stored(item)) if matches!(item.outcome, Outcome::Answered(_)) => {
                    Some(item.index)
                }
                _ => None,
            }),
        );
        prices.current = live_frozen;
        trust_id = listed.trust_id.clone();
    }
    let frozen = prices.current;
    let rate = frozen.input_rate_nanos.unwrap_or(0);
    let estimates = (0..request.items.len())
        .map(|index| estimate(request, index, rate))
        .collect::<Result<Vec<_>, _>>()?;

    // CONTRACT §6.9: an estimate of what this call would send above the ceiling is refused
    // before any dispatch. Spend already recorded is checked item by item below, so a re-send
    // whose earlier spend crossed the ceiling still gets each item's own `cost_exceeded`.
    if let Some(ceiling) = ceiling {
        let wanted = slots
            .iter()
            .zip(&estimates)
            .filter(|(slot, _)| slot.is_none())
            .fold(if replace { spent } else { 0 }, |total, (_, estimate)| {
                total.saturating_add(estimate.cost_nanos)
            });
        if wanted > ceiling {
            if fresh {
                discard_fresh(service, &request.batch_id).await;
                hold.stored = false;
            }
            return Err(Refusal::cost_exceeded(
                nanos_to_usd(wanted),
                nanos_to_usd(ceiling),
            ));
        }
    }

    let questions = raw.questions.get();
    // A model tool sends only with a sign-in billed per token. The check runs once the batch
    // is held and only when an item still needs a provider call, so a stored outcome is never
    // refused for a sign-in it no longer needs; the gated credential checks each attempt again.
    let mut provider = if is_tool && slots.iter().any(Option::is_none) {
        if replacement
            && (frozen.input_rate_nanos.is_none_or(|rate| rate < 0)
                || frozen.output_rate_nanos.is_some_and(|rate| rate > 0))
        {
            return Err(Refusal::new(
                "cost_unpriceable",
                "the model requires a per-token input price and no positive output price",
            ));
        }
        match service.tool_provider(&pin.provider) {
            Ok(provider) => provider,
            Err(reason) => {
                if fresh {
                    discard_fresh(service, &request.batch_id).await;
                    hold.stored = false;
                }
                return Err(Spend::Nothing.mark(sign_in_refusal(reason)));
            }
        }
    } else {
        pin.provider.clone()
    };
    let costs: Vec<u64> = slots
        .iter()
        .zip(&estimates)
        .filter(|(slot, estimate)| {
            slot.is_none() && !ceiling.is_some_and(|limit| crosses_ceiling(spent, estimate, limit))
        })
        .map(|(_, estimate)| estimate.cost_nanos)
        .collect();
    let free = frozen.input_rate_nanos == Some(0) && frozen.output_rate_nanos == Some(0);
    if !costs.is_empty() && !free {
        let spending = super::budget::Spending {
            scope,
            project_id,
            credential: provider.credential(),
            estimate_nanos: super::budget::estimate(
                frozen.input_rate_nanos,
                costs,
                ceiling.map(|limit| limit.saturating_sub(spent)),
            ),
        };
        match service.authorize_spending(spending).await {
            Ok(authorized) => {
                *spend_hold = authorized.hold;
                if let Some(credential) = authorized.credential {
                    provider = provider.with_credential(credential).ok_or_else(|| {
                        internal_refusal("the adapter cannot bind a checked credential")
                    })?;
                }
            }
            Err(refusal) => {
                if fresh {
                    discard_fresh(service, &request.batch_id).await;
                    hold.stored = false;
                }
                return Err(refusal);
            }
        }
    }
    if replace {
        service
            .relist(
                &request.batch_id,
                request.model.as_deref().unwrap_or_default(),
                serde_json::to_string(&prices).expect("the classifier prices encode"),
                trust_id.clone(),
            )
            .await?;
    }
    // The prices this batch keeps came from the list with this id, so its requests are judged by it.
    let pin = &ModelPin {
        provider: service.checked_provider(provider, trust_id.as_deref())?,
        ..pin.clone()
    };
    let mut first_provider_call = true;
    // Outcomes found before the call's first provider call wait for it: if that call is
    // refused at admission, the refusal writes nothing (§14).
    let mut pending: Vec<StoredOutcome> = Vec::new();
    let mut stop: Option<ItemError> = None;
    for index in 0..request.items.len() {
        if slots[index].is_some() {
            continue;
        }
        if let Some(stopped) = &stop {
            let mut error = ItemError::for_code(
                &stopped.code,
                format!(
                    "not sent: an earlier item of this call ended {}",
                    stopped.code
                ),
            );
            error.retry_after_ms = stopped.retry_after_ms;
            slots[index] = Some(Slot::Unsent(MarkedItemError::new(
                error,
                mark(ItemSpend::Nothing),
            )));
            continue;
        }
        // §5: recorded spend plus this item's estimate, before its provider call.
        if let Some(limit) = ceiling {
            if crosses_ceiling(spent, &estimates[index], limit) {
                let error = ItemError::for_code(
                    errors::COST_EXCEEDED,
                    format!(
                        "answering this item could cross the batch ceiling of {} USD",
                        nanos_to_usd(limit)
                    ),
                );
                let outcome = StoredOutcome {
                    index: index as u64,
                    outcome: Outcome::Failed(stored_error_json(&error, mark(ItemSpend::Nothing))),
                    input_tokens: None,
                    output_tokens: None,
                };
                if first_provider_call {
                    pending.push(outcome.clone());
                } else {
                    record(service, &request.batch_id, &outcome, 0).await?;
                }
                slots[index] = Some(Slot::Stored(outcome));
                continue;
            }
        }
        let replacement = prepared
            .and_then(|images| images.0.get(index))
            .and_then(Option::as_deref);
        let images = replacement
            .map(|images| format!(",\"images\":{images}"))
            .unwrap_or_else(|| {
                raw.items[index]
                    .images
                    .filter(|images| images.get().trim() != "null")
                    .map_or(String::new(), |images| {
                        format!(",\"images\":{}", images.get())
                    })
            });
        let body = format!(
            "{{\"model\":{},\"state\":{},\"questions\":{questions}{images}}}",
            serde_json::to_string(&pin.provider_model).expect("a string encodes"),
            raw.items[index].state.get(),
        );
        *dispatched = true;
        if let Some(hold) = spend_hold.as_ref() {
            hold.mark_model_sent();
        }
        let answer = call_provider(service, pin, body, &frozen).await;
        if let Err(FailedAnswer { error, .. }) = &answer {
            if is_tool && error.code == COST_UNPRICEABLE {
                // The credential gate refused the sign-in before this attempt was sent. Nothing
                // was spent only if no earlier item of this call reached the provider; otherwise
                // the refusal is left unmarked and states its spend as unknown.
                let refusal = Refusal::new(COST_UNPRICEABLE, error.message.clone());
                if !first_provider_call {
                    return Err(refusal);
                }
                if fresh {
                    discard_fresh(service, &request.batch_id).await;
                    hold.stored = false;
                }
                return Err(Spend::Nothing.mark(refusal));
            }
        }
        if first_provider_call {
            first_provider_call = false;
            if let Err(FailedAnswer { error, spend, .. }) = &answer {
                if errors::is_batch_level(&error.code) {
                    // §14: a batch-level code on the call's first provider call is an
                    // admission refusal. A batch this call created is removed; a recorded one
                    // keeps what it had, its tightened ceiling included.
                    if fresh {
                        discard_fresh(service, &request.batch_id).await;
                        hold.stored = false;
                    }
                    let refusal = first_call_refusal(
                        error,
                        request.model.as_deref().unwrap_or_default(),
                        pin.provider.as_ref(),
                    );
                    return Err(if is_tool {
                        Spend::from(*spend).mark(refusal)
                    } else {
                        refusal
                    });
                }
            }
            for outcome in std::mem::take(&mut pending) {
                record(service, &request.batch_id, &outcome, 0).await?;
            }
        }
        match answer {
            Ok(PaidAnswer {
                answers,
                usage,
                auth_selection,
                account_ref,
            }) => {
                if is_tool {
                    tool_answer_cut().await;
                }
                let cost = spend_of(&frozen, usage.as_ref(), &estimates[index]);
                let (input_tokens, output_tokens) = (
                    usage.and_then(|u| u.input_tokens),
                    usage.and_then(|u| u.output_tokens),
                );
                let measured = batch_cost(&frozen, &[(input_tokens, output_tokens)]);
                let debit = measured.unwrap_or_else(|| super::unknown_spend_debit(ceiling));
                let result = if is_tool && measured.is_none() {
                    let refusal = crate::llm_tools::unmeasured_cost_refusal();
                    Outcome::Failed(item_error_json(&ItemError::new(
                        refusal.code,
                        refusal.detail.class,
                        refusal.message,
                    )))
                } else {
                    Outcome::Answered(answers)
                };
                let outcome = StoredOutcome {
                    index: index as u64,
                    outcome: result,
                    input_tokens,
                    output_tokens,
                };
                let fact =
                    fact_context(service, &pin.catalog_id, auth_selection, account_ref, cost);
                record_paid(service, &request.batch_id, &outcome, debit, fact).await?;
                spent = spent.saturating_add(debit);
                slots[index] = Some(Slot::Stored(outcome));
            }
            Err(FailedAnswer {
                error,
                spend,
                reported,
                ..
            }) => {
                if error.is_stored() {
                    let usage = reported.as_ref().map(|r| r.usage);
                    let outcome = StoredOutcome {
                        index: index as u64,
                        outcome: Outcome::Failed(stored_error_json(&error, mark(spend))),
                        input_tokens: usage.and_then(|u| u.input_tokens),
                        output_tokens: usage.and_then(|u| u.output_tokens),
                    };
                    let debit = budget_debit(spend, ceiling);
                    // An item has one usage fact, which can't be changed. A tool call's outcome is
                    // final; for a batch item that can be sent again, the final attempt writes it.
                    let fact = reported
                        .filter(|_| is_tool || !error.is_retried_on_resend())
                        .and_then(|r| {
                            fact_context(
                                service,
                                &pin.catalog_id,
                                r.auth_selection,
                                r.account_ref,
                                spend_of(&frozen, Some(&r.usage), &estimates[index]),
                            )
                        });
                    record_paid(service, &request.batch_id, &outcome, debit, fact).await?;
                    spent = spent.saturating_add(debit);
                    slots[index] = Some(Slot::Stored(outcome));
                } else {
                    slots[index] = Some(Slot::Unsent(MarkedItemError::new(
                        error.clone(),
                        mark(spend),
                    )));
                }
                if error.stops_the_call() {
                    stop = Some(error);
                }
            }
        }
    }
    for outcome in pending {
        record(service, &request.batch_id, &outcome, 0).await?;
    }
    reply_with_prices(request, &prices, slots, is_tool, None)
}

/// The debug test hook can stop after a provider answer, before the atomic outcome/fact write.
/// The create-once marker prevents the restarted process from stopping at the same cut.
async fn tool_answer_cut() {
    #[cfg(debug_assertions)]
    if std::env::var_os("BROCA_PROVIDER_BASE_URL").is_some() {
        if let Some(path) = std::env::var_os("BROCA_TEST_SYSTEM_ONE_ANSWER_GATE") {
            use std::io::Write;
            let path = std::path::PathBuf::from(path);
            if let Ok(mut marker) = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)
            {
                let _ = writeln!(marker, "{}", std::process::id());
                while !path.with_extension("release").exists() {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            }
        }
    }
}

async fn record(
    service: &Arc<SystemOne>,
    batch_id: &str,
    outcome: &StoredOutcome,
    spend_nanos: u64,
) -> Result<(), Refusal> {
    record_paid(service, batch_id, outcome, spend_nanos, None).await
}

pub(super) async fn record_paid(
    service: &Arc<SystemOne>,
    batch_id: &str,
    outcome: &StoredOutcome,
    spend_nanos: u64,
    fact: Option<broca_store::system_one::FactContext>,
) -> Result<(), Refusal> {
    record_paid_routed(service, batch_id, outcome, spend_nanos, fact, None).await
}

pub(super) async fn record_paid_routed(
    service: &Arc<SystemOne>,
    batch_id: &str,
    outcome: &StoredOutcome,
    spend_nanos: u64,
    fact: Option<broca_store::system_one::FactContext>,
    runs: Option<String>,
) -> Result<(), Refusal> {
    let store = Arc::clone(service.store());
    let (role, batch_id, owner) = (
        service.role.clone(),
        batch_id.to_owned(),
        service.owner.clone(),
    );
    let outcome_for_metrics = outcome.clone();
    let outcome = outcome.clone();
    let now = (service.clock)();
    let held = blocking(move || {
        store.record_paid_routed(
            &role,
            &batch_id,
            &owner,
            &outcome,
            &broca_store::system_one::PaidRecord {
                spend_nanos,
                now_ms: now,
                fact: fact.as_ref(),
            },
            runs.as_deref(),
        )
    })
    .await?;
    if held {
        service.publish_facts().await?;
        let mut metrics = service.metrics.lock().unwrap_or_else(|p| p.into_inner());
        match &outcome_for_metrics.outcome {
            Outcome::Answered(_) => metrics.items_answered += 1,
            Outcome::Failed(_) => metrics.items_failed += 1,
        }
        Ok(())
    } else {
        Err(internal_refusal(
            "this call lost its hold on the batch; re-send the batch",
        ))
    }
}

async fn discard_fresh(service: &Arc<SystemOne>, batch_id: &str) {
    let store = Arc::clone(service.store());
    let (role, batch_id, owner) = (
        service.role.clone(),
        batch_id.to_owned(),
        service.owner.clone(),
    );
    if let Err(refusal) = blocking(move || store.discard_fresh(&role, &batch_id, &owner)).await {
        tracing::warn!(
            target: "system_one",
            error_message = %refusal.message,
            "could not remove a refused batch's record",
        )
    }
}

/// The batch reply. `tool` keeps each item error's spend mark for a model-tool call; a
/// `classifier/v1` reply carries none.
pub(super) fn reply(
    request: &ClassifyRequest,
    frozen: &FrozenRow,
    slots: Vec<Option<Slot>>,
    tool: bool,
) -> Result<Box<RawValue>, Refusal> {
    reply_decision(request, frozen, slots, tool, None)
}

pub(super) fn reply_decision(
    request: &ClassifyRequest,
    frozen: &FrozenRow,
    slots: Vec<Option<Slot>>,
    tool: bool,
    decision_id: Option<&str>,
) -> Result<Box<RawValue>, Refusal> {
    reply_with_prices(
        request,
        &StoredPrices {
            current: *frozen,
            ..Default::default()
        },
        slots,
        tool,
        decision_id,
    )
}

pub(super) fn reply_with_prices(
    request: &ClassifyRequest,
    prices: &StoredPrices,
    slots: Vec<Option<Slot>>,
    tool: bool,
    decision_id: Option<&str>,
) -> Result<Box<RawValue>, Refusal> {
    let mut answers_raw: Vec<Option<Box<RawValue>>> = Vec::with_capacity(slots.len());
    let mut errors_parsed: Vec<Option<MarkedItemError>> = Vec::with_capacity(slots.len());
    let mut usages: Vec<Option<Usage>> = Vec::with_capacity(slots.len());
    let mut answered_tokens = Vec::new();
    let mut total = Usage::default();
    for slot in &slots {
        let (answer, error, usage) = match slot {
            Some(Slot::Stored(outcome)) => {
                let mut usage = Usage::new();
                usage.input_tokens = outcome.input_tokens;
                usage.output_tokens = outcome.output_tokens;
                let usage = (!usage.is_empty()).then_some(usage);
                match &outcome.outcome {
                    Outcome::Answered(text) => {
                        let raw = RawValue::from_string(text.clone()).map_err(|_| {
                            internal_refusal("a stored answer is not JSON; re-send the batch")
                        })?;
                        answered_tokens
                            .push((outcome.index, (outcome.input_tokens, outcome.output_tokens)));
                        if let Some(usage) = usage {
                            total.input_tokens =
                                add_reported(total.input_tokens, usage.input_tokens);
                            total.output_tokens =
                                add_reported(total.output_tokens, usage.output_tokens);
                        }
                        (Some(raw), None, usage)
                    }
                    Outcome::Failed(text) => {
                        let error: MarkedItemError = serde_json::from_str(text)
                            .map_err(|_| internal_refusal("a stored item error does not decode"))?;
                        (None, Some(error), None)
                    }
                }
            }
            Some(Slot::Unsent(error)) => (None, Some(error.clone()), None),
            // Never sent, so it spent nothing.
            None => (
                None,
                Some(MarkedItemError::new(
                    ItemError::for_code(errors::PROVIDER_ERROR, "the item was not reached"),
                    tool.then_some(ItemSpend::Nothing),
                )),
                None,
            ),
        };
        let error = if tool {
            error
        } else {
            error.map(MarkedItemError::unmarked)
        };
        answers_raw.push(answer);
        errors_parsed.push(error);
        usages.push(usage);
    }
    let items = (0..slots.len())
        .map(|index| ReplyItem {
            index: index as u64,
            answers: answers_raw[index].as_deref(),
            error: errors_parsed[index].as_ref(),
            usage: usages[index],
        })
        .collect();
    let reply = Reply {
        batch_id: &request.batch_id,
        model: request.model.as_deref().unwrap_or_default(),
        decision_id,
        items,
        usage: total,
        cost_usd: prices.cost(answered_tokens).map(nanos_to_usd),
    };
    serde_json::value::to_raw_value(&reply).map_err(|e| internal_refusal(&e.to_string()))
}
