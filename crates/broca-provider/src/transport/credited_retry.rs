//! The credited retry of a refused Claude step. When the refused prefix was cache-warm,
//! Anthropic's refusal carries a fallback credit, and a retry of the exact refused request on a
//! fallback target that spends it is billed its prompt as a cache read. So the retry is not a new
//! render: it is the body the step was refused on, kept here, with only the changes Anthropic
//! allows (see `families::anthropic_messages::credited_retry_body`).
//!
//! The credit is a secret. It is in the retry's body and nowhere else: never kept here, never in
//! the kept body (only a step's own render is kept, not a retry's). A request dump holds the body
//! built with a mask in the credit's place, and every control event the retry's send produces
//! (an error echoing the request, say) has the credit replaced by the mask before anyone reads it.

use super::*;

/// The last body a client-mode episode rendered, with its step: what a credited retry re-sends.
/// One slot, because only the step under way can be retried.
pub(super) type KeptRequests = Arc<std::sync::Mutex<Option<(StepId, Bytes)>>>;

/// A step's runtime inputs: cancellation, deadline, shutdown seal, progress slot, first attempt
/// ordinal and attempt hook.
pub(super) type Runtime = (
    CancellationToken,
    Option<Instant>,
    Option<ShutdownSeal>,
    Option<broca_core::provider::LiveStepProgress>,
    u32,
    Option<Arc<dyn broca_core::run::AttemptHook>>,
);

/// A credited retry's body, sent in place of a render; when it carries a credit, the same body
/// built with [`MASKED_CREDIT`] in the credit's place, for a request dump; and the credit, which
/// the retry's control events are cleaned of.
pub(super) struct Prepared {
    pub(super) body: Vec<u8>,
    pub(super) masked: Option<Vec<u8>>,
    pub(super) secret: Option<String>,
}

/// A credited retry ready to send: the body, the target's catalog handle, and the target's frozen
/// config, which addresses the request and normalizes its response.
pub(super) struct Retry {
    pub(super) frozen: Arc<FrozenRenderConfig>,
    pub(super) model: ModelHandle,
    pub(super) prepared: Prepared,
}

const FIVE_MINUTES_MS: u64 = 5 * 60 * 1000;

/// The items of `value` when it is an array, else none.
fn items(value: Option<&Value>) -> std::slice::Iter<'_, Value> {
    value
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default()
        .iter()
}

/// The longest lifetime a cache marker of the Anthropic request `body` names; `None` when it
/// places none. Only the places Anthropic reads a `cache_control` marker count: the request's
/// own, each system block, each tool, each message content block, and each block inside a tool
/// result. A member of that name anywhere else (inside a tool call's input, say) is data.
pub(super) fn longest_cache_ttl_ms(body: &Value) -> Option<u64> {
    let ttl = |holder: &Value| {
        holder
            .get("cache_control")
            .map(|marker| match marker.get("ttl").and_then(Value::as_str) {
                Some("1h") => 60 * 60 * 1000,
                _ => FIVE_MINUTES_MS,
            })
    };
    let blocks = items(body.get("messages"))
        .flat_map(|message| items(message.get("content")))
        .flat_map(|block| {
            let inner = (block.get("type").and_then(Value::as_str) == Some("tool_result"))
                .then(|| items(block.get("content")))
                .into_iter()
                .flatten();
            std::iter::once(block).chain(inner)
        });
    std::iter::once(body)
        .chain(items(body.get("system")))
        .chain(items(body.get("tools")))
        .chain(blocks)
        .filter_map(ttl)
        .max()
}

/// What a request dump writes in place of a credit.
pub(super) const MASKED_CREDIT: &str = "<fallback credit>";

impl Prepared {
    /// The body as a request dump may hold it: built with [`MASKED_CREDIT`] as the credit, so
    /// no form of the credit (raw or JSON-escaped) is in it.
    pub(super) fn masked(&self) -> Bytes {
        Bytes::from(self.masked.clone().unwrap_or_else(|| self.body.clone()))
    }
}

/// How many layers of JSON escaping [`redact_text`] replaces form by form. Text holding the
/// credit under more layers than this is withheld whole instead.
const ESCAPE_DEPTH: usize = 8;

/// What a string that still held the credit after every known form was replaced becomes.
const WITHHELD: &str = "<the text held a fallback credit and is withheld>";

/// `text` with every form of `secret` it could hold replaced by [`MASKED_CREDIT`]: as sent, and
/// under each layer of JSON escaping an echoed request body (or an error quoting one) adds. If
/// the credit can still be read from what is left (under deeper escaping, or with escapes this
/// can't foresee), the whole text is withheld. `None` when `text` never held it.
fn redact_text(text: &str, secret: &str) -> Option<String> {
    if secret.is_empty() {
        return None;
    }
    let mut redacted = std::borrow::Cow::Borrowed(text);
    let mut form = secret.to_owned();
    for _ in 0..=ESCAPE_DEPTH {
        if redacted.contains(form.as_str()) {
            redacted = std::borrow::Cow::Owned(redacted.replace(form.as_str(), MASKED_CREDIT));
        }
        let escaped = serde_json::to_string(&form).expect("a string serializes");
        let escaped = escaped[1..escaped.len() - 1].to_owned();
        if escaped == form {
            break;
        }
        form = escaped;
    }
    // JSON escaping only adds backslashes in front of the credit's own characters (quotes and
    // backslashes; other characters a token doesn't hold), so with every backslash taken out of
    // both, any depth of escaping reads as the credit itself.
    let unslashed = |text: &str| text.replace('\\', "");
    let bare = unslashed(secret);
    if !bare.is_empty() && unslashed(&redacted).contains(bare.as_str()) {
        return Some(WITHHELD.to_owned());
    }
    matches!(redacted, std::borrow::Cow::Owned(_)).then(|| redacted.into_owned())
}

/// The longest error text a retry's rejection keeps (see [`typed_error_text`]): short enough
/// that the transport never truncates it, so no part of the credit can be left at a cut.
const TYPED_ERROR_MAX: usize = 400;

/// What a retry's error message becomes when it repeats any part of the credit.
const ECHOED_MESSAGE: &str = "the provider's message repeated the request and was withheld";

/// How long a run of the credit's characters a kept message may not hold.
const CREDIT_RUN: usize = 16;

/// Whether `message` holds `credit`, or any [`CREDIT_RUN`] characters of it in a row.
fn repeats_credit(message: &str, credit: &str) -> bool {
    let chars: Vec<char> = credit.chars().collect();
    if chars.len() <= CREDIT_RUN {
        return !credit.is_empty() && message.contains(credit);
    }
    chars
        .windows(CREDIT_RUN)
        .any(|run| message.contains(run.iter().collect::<String>().as_str()))
}

/// A fallback retry's error response reduced to the fields Anthropic types: the error's type and
/// its message, decoded from the body's JSON, and nothing else the response held (an echo of the
/// request, say, which holds the credit). A body that isn't JSON keeps no text. A type that isn't
/// a plain identifier becomes `unknown_error`. A decoded message that repeats the retry's
/// `credit`, or any run of it (see [`repeats_credit`]), is replaced by [`ECHOED_MESSAGE`], and one
/// that would make the text longer than [`TYPED_ERROR_MAX`] is withheld rather than cut. Working
/// on the decoded message means no escaping in the response can hide the credit.
pub(super) fn typed_error_text(text: &str, credit: Option<&str>) -> String {
    let parsed: Option<serde_json::Value> = serde_json::from_str(text).ok();
    let error = parsed.as_ref().and_then(|value| value.get("error"));
    let kind = error
        .and_then(|error| error.get("type"))
        .and_then(serde_json::Value::as_str)
        .filter(|kind| {
            !kind.is_empty()
                && kind.len() <= 64
                && kind
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte == b'_')
        })
        .unwrap_or("unknown_error");
    let typed = |message: &str| {
        serde_json::json!({"type": "error", "error": {"type": kind, "message": message}})
            .to_string()
    };
    let message = error
        .and_then(|error| error.get("message"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("");
    let message = match credit {
        Some(credit) if repeats_credit(message, credit) => ECHOED_MESSAGE,
        _ => message,
    };
    let kept = typed(message);
    if kept.len() <= TYPED_ERROR_MAX {
        kept
    } else {
        typed("<the provider's error message was too long to keep>")
    }
}

fn redact_value(value: &mut serde_json::Value, secret: &str) -> bool {
    match value {
        serde_json::Value::String(text) => match redact_text(text, secret) {
            Some(redacted) => {
                *text = redacted;
                true
            }
            None => false,
        },
        // Every item is visited, so none is left holding the credit.
        serde_json::Value::Array(items) => {
            let mut changed = false;
            for item in items {
                changed |= redact_value(item, secret);
            }
            changed
        }
        serde_json::Value::Object(members) => {
            let mut changed = false;
            for item in members.values_mut() {
                changed |= redact_value(item, secret);
            }
            // A member's name is text too.
            if members.keys().any(|key| redact_text(key, secret).is_some()) {
                let cleaned = std::mem::take(members)
                    .into_iter()
                    .map(|(key, item)| (redact_text(&key, secret).unwrap_or(key), item))
                    .collect();
                *members = cleaned;
                changed = true;
            }
            changed
        }
        _ => false,
    }
}

/// `event` with `secret` replaced by [`MASKED_CREDIT`] wherever a string in it holds it. Only
/// control events are looked at: the model's own stream can't know the credit.
pub(super) fn redact_event(event: NormalizedEvent, secret: &str) -> NormalizedEvent {
    let NormalizedEvent::Control(control) = &event else {
        return event;
    };
    let Ok(mut value) = serde_json::to_value(control) else {
        return event;
    };
    if !redact_value(&mut value, secret) {
        return event;
    }
    match serde_json::from_value(value) {
        Ok(control) => NormalizedEvent::Control(control),
        // A control event that no longer decodes once cleaned is replaced by an error that says
        // so, rather than passed on holding the credit.
        Err(_) => NormalizedEvent::Control(ProviderControl::Error {
            error: ProviderError {
                provider_details: None,
                cause: None,
                provider_subcode: None,
                refusal: None,
                class: ErrorClass::Permanent,
                message: "a fallback retry's provider event held its credit and was dropped".into(),
                status: None,
                retry_after_secs: None,
                provider_code: None,
                resets_at_ms: None,
                resets_at_source: None,
                limit_window: None,
                account_ref: None,
                credential_id: None,
                affordable_max_tokens: None,
                account_continue: None,
                media_failure: None,
            },
            retries_used: 0,
        }),
    }
}

/// `events` with every control event cleaned of `secret` (see [`redact_event`]).
pub(super) fn redacted(
    mut events: mpsc::Receiver<NormalizedEvent>,
    secret: String,
) -> mpsc::Receiver<NormalizedEvent> {
    let (tx, rx) = mpsc::channel(64);
    tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            if tx.send(redact_event(event, &secret)).await.is_err() {
                break;
            }
        }
    });
    rx
}

impl<F: WireFamily + 'static> LiveProvider<F> {
    /// The fallback's catalog handle and render config when the route sends steps there: the
    /// plan target the run chose, else the single fallback the episode froze.
    pub(super) fn routed_fallback(&self) -> Option<(ModelHandle, Arc<FrozenRenderConfig>)> {
        if self.route.load(Ordering::Acquire) != ROUTE_FALLBACK {
            return None;
        }
        self.target.read().unwrap().clone().or_else(|| {
            let model = &self.frozen.refusal_fallback.as_ref()?.model;
            Some((model.clone(), Arc::clone(self.fallback.as_ref()?)))
        })
    }

    /// The base config the next step is rendered with, before its own output cap is applied.
    pub(super) fn route_frozen(&self) -> Arc<FrozenRenderConfig> {
        self.render_route().1
    }

    fn render_route(&self) -> (Option<ModelHandle>, Arc<FrozenRenderConfig>) {
        let Some((model, fallback)) = self.routed_fallback() else {
            return (None, self.effective_frozen());
        };
        if !self.grammar_downgraded.load(Ordering::Acquire) {
            return (Some(model), fallback);
        }
        // Admission freezes structured output identically for the source and fallback.
        let mut frozen = (*fallback).clone();
        if let Some(so) = &mut frozen.structured_output {
            so.downgrade_grammar();
        }
        (Some(model), Arc::new(frozen))
    }

    /// Keep the catalog handle with the config selected for this send. The wire model id can
    /// differ, and a later step can choose a different route.
    pub(super) fn step_render(
        &self,
        opts: &CallOptions,
        retry: Option<&Retry>,
    ) -> (Option<ModelHandle>, Arc<FrozenRenderConfig>) {
        if let Some(retry) = retry {
            return (Some(retry.model.clone()), Arc::clone(&retry.frozen));
        }
        let (model, frozen) = self.render_route();
        (model, step_frozen(frozen, opts))
    }

    /// Where this episode keeps each step's rendered body: only a client-mode Claude episode
    /// retries a refused step in the same request, so only it keeps one.
    pub(super) fn keeps_refused_requests(&self) -> Option<KeptRequests> {
        (self.frozen.refusal_fallback_mode
            == Some(broca_core::refusal_fallback::RefusalFallbackMode::Client)
            && self.frozen.refusal_fallback_plan.is_some())
        .then(|| Arc::clone(&self.refused_requests))
    }

    /// The episode's client-mode plan, as the run loop reads it.
    pub(super) fn client_plan(&self) -> Option<broca_core::refusal_fallback::ClientPlan> {
        if self.frozen.refusal_fallback_mode
            != Some(broca_core::refusal_fallback::RefusalFallbackMode::Client)
        {
            return None;
        }
        let plan = self.frozen.refusal_fallback_plan.as_deref()?;
        Some(broca_core::refusal_fallback::ClientPlan {
            routes: plan
                .routes
                .iter()
                .map(|route| (route.category.clone(), route.targets.clone()))
                .collect(),
            targets: plan
                .targets
                .iter()
                .map(|target| broca_core::refusal_fallback::ClientTarget {
                    model: target.model.clone(),
                    context_limit: target.context_limit,
                })
                .collect(),
        })
    }

    /// Sends fallback-routed steps to plan target `model`, or back to the single frozen
    /// fallback with `None` (or a model the plan doesn't hold).
    pub(super) fn choose_target(&self, model: Option<&str>) {
        let target = model
            .zip(self.frozen.refusal_fallback_plan.as_deref())
            .and_then(|(model, plan)| plan.target(model))
            .map(|target| (target.model.clone(), Arc::new(target.frozen.clone())));
        *self.target.write().unwrap() = target;
    }

    /// The cache lifetime the kept request (the last a client-mode episode rendered) asked for:
    /// the longest of its cache markers' `ttl`s, five minutes for a marker without one, and five
    /// minutes when it placed no marker. `None` when no request is kept.
    pub(super) fn kept_cache_ttl_ms(&self) -> Option<u64> {
        let kept = self.refused_requests.lock().unwrap();
        let (_, body) = kept.as_ref()?;
        let body: Value = serde_json::from_slice(body).ok()?;
        Some(longest_cache_ttl_ms(&body).unwrap_or(FIVE_MINUTES_MS))
    }

    /// Whether [`Self::prepare_credited_retry`] would build `retry`'s request.
    pub(super) fn credited_retry_sendable(
        &self,
        step_id: StepId,
        retry: &broca_core::provider::CreditedRetry,
    ) -> bool {
        self.prepare_credited_retry(step_id, retry.clone())
            .is_some()
    }

    /// Starts the credited retry of step `step_id` (see `Provider::credited_retry`), its events
    /// cleaned of the credit it carries.
    pub(super) fn start_credited_retry(
        &self,
        step_id: StepId,
        opts: Arc<CallOptions>,
        retry: broca_core::provider::CreditedRetry,
        runtime: broca_core::provider::StepRuntime,
    ) -> Option<mpsc::Receiver<NormalizedEvent>> {
        let retry = self.prepare_credited_retry(step_id, retry)?;
        let secret = retry.prepared.secret.clone();
        let runtime = (
            runtime.cancel,
            runtime.deadline,
            runtime.seal,
            runtime.progress,
            runtime.first_attempt,
            runtime.attempt_hook,
        );
        let events = self.start_step_with(step_id, opts, runtime, Some(retry));
        Some(match secret {
            Some(secret) => redacted(events, secret),
            None => events,
        })
    }

    /// The retry of step `step_id`'s kept request on `retry`'s target, or `None` when no
    /// request of that step is kept, the target is not in the episode's plan, or the request
    /// can't be sent there (see `credited_retry_body`).
    pub(super) fn prepare_credited_retry(
        &self,
        step_id: StepId,
        retry: broca_core::provider::CreditedRetry,
    ) -> Option<Retry> {
        let base = match &*self.refused_requests.lock().unwrap() {
            Some((kept, body)) if *kept == step_id => body.clone(),
            _ => return None,
        };
        let target = self
            .frozen
            .refusal_fallback_plan
            .as_deref()?
            .target(&retry.model)?;
        if target.frozen.family_id != crate::spec::WireFamilyId::AnthropicMessages {
            return None;
        }
        let credit = retry.credit.as_ref().map(|credit| credit.expose());
        let prefill = retry
            .prefill
            .as_deref()
            .map(crate::families::anthropic_messages::prefill_blocks);
        let build = |credit: Option<&str>| {
            crate::families::anthropic_messages::credited_retry_body(
                &self.frozen,
                &base,
                crate::families::anthropic_messages::RetryTarget {
                    model: &target.frozen.wire_model_id,
                    max_output_tokens: target.frozen.max_output_tokens,
                    context_limit: target.context_limit,
                    input_tokens: retry.input_tokens,
                },
                credit,
                prefill.as_deref(),
                retry.folded,
            )
        };
        let body = build(credit).ok()?;
        // The dump's copy is the same body built with the mask as its credit, never the sent
        // body searched for the credit afterwards, which would miss an escaped form.
        let masked = match credit {
            Some(_) => Some(build(Some(MASKED_CREDIT)).ok()?),
            None => None,
        };
        Some(Retry {
            frozen: Arc::new(target.frozen.clone()),
            model: target.model.clone(),
            prepared: Prepared {
                body,
                masked,
                secret: credit.map(str::to_owned),
            },
        })
    }
}

/// A fallback retry's rejection text, reduced to its typed error when the request is a retry
/// (`send_once`); any other request's text is returned as it came.
pub(super) fn reduce_rejection(request: &super::PreparedHttpRequest, text: String) -> String {
    if !request.send_once {
        return text;
    }
    typed_error_text(
        &text,
        request
            .credit
            .as_ref()
            .map(broca_protocol::provider::FallbackCredit::expose),
    )
}

#[cfg(test)]
mod redaction_tests {
    use super::*;

    /// A credit under any number of JSON escaping layers is cleaned from text: form by form up
    /// to a depth, and beyond it by withholding the whole text.
    #[test]
    fn a_credit_under_any_escaping_depth_is_cleaned() {
        let secret = "fct_\"odd\\credit";
        let mut form = secret.to_owned();
        for depth in 0..12 {
            let text = format!("echo: {form} end");
            let cleaned = redact_text(&text, secret).expect("the text held the credit");
            assert!(
                !cleaned.replace('\\', "").contains("fct_\"oddcredit"),
                "depth {depth}: {cleaned}"
            );
            let escaped = serde_json::to_string(&form).unwrap();
            form = escaped[1..escaped.len() - 1].to_owned();
        }
        assert_eq!(redact_text("nothing here", secret), None);
    }

    /// A retry's rejection keeps only its typed error, short enough never to be cut.
    #[test]
    fn a_rejection_keeps_only_its_typed_error() {
        let echo = serde_json::json!({
            "request": {"fallback_credit_token": "secret"},
            "type": "error",
            "error": {"type": "invalid_request_error", "message": "bad", "detail": "secret"},
        });
        let typed: serde_json::Value =
            serde_json::from_str(&typed_error_text(&echo.to_string(), Some("secret"))).unwrap();
        assert_eq!(
            typed,
            serde_json::json!({"type": "error", "error": {"type": "invalid_request_error", "message": "bad"}})
        );
        let long = serde_json::json!({"error": {"type": "x", "message": "m".repeat(1000)}});
        assert!(typed_error_text(&long.to_string(), None).len() <= TYPED_ERROR_MAX);
    }
}
