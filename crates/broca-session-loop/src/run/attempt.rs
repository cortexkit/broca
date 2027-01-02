//! The record a model attempt leaves: the provider's evidence, typed where billing and the
//! session's folded state read it.

use std::sync::Arc;

use broca_core::cache_warm::{RequestContentDigests, SentRequestFacts};
use broca_core::provider::Provider;
use broca_protocol::{json::Json, ModelAttempt, RunId, StepId};
use broca_records::{record::AuthSelection, PaidCreditDetails, PaidCredits};
use broca_session_store::codec::Digest;
use broca_session_store::record::{Attempt, Record};
use serde_json::{Map, Value};

use crate::writer::Writer;
use crate::{parts::Parts, responses_reasoning::ResponsesReasoningRemovals};

use super::{event_id, Admission, FailedAccountLimitAttempt, LoopError, Seams};

pub(super) mod prepaid;
mod service_tier;
pub(super) use service_tier::TierContext;

/// Records one attempt's evidence, around the hooks broca-core's run loop calls: keep-warm
/// learns its send time and rate-limit headers, its input transformations are reported, and the
/// provider adds its cache evidence before the record is written and learns which record holds
/// it after. A failed attempt is durable at once (it may have been billed and no step's end will
/// follow it); a completed one rides the step's end. Returns the attempt, with its record's seq,
/// when the provider refused it for the account's limit.
#[allow(clippy::too_many_arguments)]
pub(super) async fn record_attempt<W: Writer, P: Provider, T>(
    writer: &mut W,
    history_parts: Option<&dyn Parts>,
    seams: &Seams<'_, P, T>,
    run_id: &str,
    step_id: u64,
    mut attempt: ModelAttempt,
    context: &AttemptContext,
    selection: Option<&broca_records::record::AuthSelection>,
    mut responses_removals: Option<&mut ResponsesReasoningRemovals>,
    prepaid_fallback: Option<bool>,
) -> Result<Option<Box<FailedAccountLimitAttempt>>, LoopError> {
    if let Some(warm) = &seams.keep_warm {
        warm.note_attempt(&attempt);
    }
    broca_core::input_transformations::report_input_transformations_filtered(
        &seams.bind,
        &RunId(run_id.into()),
        StepId(step_id),
        &attempt,
        |entry| {
            responses_removals
                .as_deref_mut()
                .is_none_or(|removals| removals.observe_live(step_id, entry))
        },
    );
    seams.provider.annotate_cache_evidence(&mut attempt);
    note_accepted_by_key(seams.provider, &attempt, selection);
    let durable = attempt.outcome != broca_protocol::AttemptOutcome::Complete;
    let prepaid_refusal = prepaid_fallback.and_then(|has_configured_fallback| {
        if !seams
            .account_continue
            .is_some_and(|accounts| accounts.paid_key_enabled())
        {
            return None;
        }
        prepaid::refusal(
            writer.operations().run.as_ref()?,
            &prepaid::DispatchFacts {
                run_id,
                step_id: StepId(step_id),
                cancelled: seams.cancel.is_cancelled(),
                has_configured_fallback,
            },
            context,
            selection,
            &attempt,
        )
    });
    let marked = prepaid_refusal.is_some();
    // The seq the record took, which a writer shared with the session actor knows only once it
    // is appended.
    let evidence = attempt.stopped_usage.take();
    let mut record = attempt_record(run_id, step_id, attempt.clone(), context)?;
    if let Record::Attempt(attempt) = &mut record {
        attempt.prepaid_refusal = prepaid_refusal;
    }
    if evidence.is_some() {
        Box::pin(super::stopped_usage::attach(
            writer,
            &mut record,
            evidence,
            attempt.cache_evidence.as_deref(),
        ))
        .await?;
    }
    stage_request(writer, &record, &context.request.sent);
    let seq = writer.append(&[record], durable).await?;
    if let Some(parts) = history_parts.filter(|_| attempt.sent_at_ms.is_some()) {
        remember_history(writer, parts, run_id, seq, &attempt.request_body_sha256);
    }
    seams
        .provider
        .cache_attempt_recorded(Some(event_id(writer, seq)));
    if let Some(reports) = &seams.account_reports {
        let event_id = event_id(writer, seq);
        if marked {
            reports.prepaid_attempt_recorded(&event_id, seq, &attempt, selection);
        } else {
            reports.attempt_recorded_on(&event_id, seq, &attempt, selection);
        }
    }
    Ok(attempt
        .account_observation
        .limit
        .is_some()
        .then(|| Box::new(FailedAccountLimitAttempt { seq, attempt })))
}

/// The provider remembers when an account last accepted a request, by the account that the
/// attempt names. An API key names none, so its accepted request is noted under the credential.
fn note_accepted_by_key<P: Provider>(
    provider: &P,
    attempt: &ModelAttempt,
    selection: Option<&broca_records::record::AuthSelection>,
) {
    let accepted = attempt.served_account_ref.is_none()
        && attempt
            .http_status
            .is_some_and(|status| (200..300).contains(&status));
    if let Some((sent, selection)) = attempt.sent_at_ms.filter(|_| accepted).zip(selection) {
        provider.seed_accepted_send(
            &selection.credential_id,
            broca_core::provider::AcceptedSendEvidence::At(sent),
        );
    }
}

fn remember_history(writer: &impl Writer, parts: &dyn Parts, run_id: &str, seq: u64, digest: &str) {
    let Some(shapes) = writer
        .request_shapes()
        .filter(|shapes| shapes.get(digest).is_some())
    else {
        return;
    };
    let Some(run) = writer
        .operations()
        .run
        .as_ref()
        .filter(|run| run.run_id == run_id)
    else {
        return;
    };
    if let Ok(config) = crate::recorded_request::run_config_for_attempt(run, parts) {
        // Replay rejects old Anthropic thinking settings that no longer render the same way.
        if !broca_core::provider_errors::legacy_anthropic_echo(&config.frozen_render_config) {
            shapes.remember_history(digest, seq, &config.frozen_render_config);
        }
    }
}

/// One HTTP attempt's record, from the provider's evidence. Billing and the session's folded
/// state read the typed fields; every other field the provider measured is kept as diagnostics
/// telemetry under the name it has on the provider's evidence. The routing estimate and the
/// provider's statement belong in billing details, not in telemetry.
/// `context` holds what every attempt of the step shares ([`AttemptContext`]).
pub(super) fn attempt_record(
    run_id: &str,
    step_id: u64,
    attempt: ModelAttempt,
    context: &AttemptContext,
) -> Result<Record, LoopError> {
    let AttemptContext {
        requested_ttl_ms,
        account_limit_pause,
        request,
        routed_model,
        sent_on_primary,
        service_tier,
        paid_credits,
    } = context;
    let disposition = account_limit_pause
        .then(|| {
            attempt
                .account_observation
                .limit
                .as_ref()
                .map(|limit| limit.disposition)
        })
        .flatten();
    let invalid = |what: &str| LoopError::Parts(format!("attempt evidence: {what}"));
    let mut value = serde_json::to_value(&attempt).map_err(|e| invalid(&e.to_string()))?;
    let fields = value
        .as_object_mut()
        .ok_or_else(|| invalid("not an object"))?;
    let mut take = |key: &str| fields.remove(key);
    let digest = |value: Option<Value>, key: &str| -> Result<Digest, LoopError> {
        let text = value.as_ref().and_then(Value::as_str).unwrap_or_default();
        hex_digest(text).ok_or_else(|| invalid(&format!("{key} is not a SHA-256 hex digest")))
    };
    let outcome = take("outcome")
        .and_then(|value| value.as_str().map(str::to_owned))
        .ok_or_else(|| invalid("outcome"))?;
    take("attempt");
    take("request_body_len");
    take("response_body_len");
    take("http_status");
    take("ts_ms");
    take("sent_at_ms");
    take("first_content_at_ms");
    take("last_content_at_ms");
    take("transport");
    take("served_account_ref");
    let reached =
        broca_core::cache_warm::attempt_reached_the_cache(attempt.http_status, &attempt.outcome);
    let request_body_sha256 = digest(take("request_body_sha256"), "request_body_sha256")?;
    let response_body_sha256 = digest(take("response_body_sha256"), "response_body_sha256")?;
    let mut billing = credit_billing(PaidCreditDetails {
        paid_credits: *paid_credits,
        provider_paid_credits: attempt
            .tier_observation
            .as_deref()
            .and_then(|observation| observation.provider_paid_credits),
    });
    service_tier::record(
        &attempt,
        service_tier.as_ref(),
        disposition,
        fields,
        &mut billing,
    )
    .map_err(|error| invalid(&error.to_string()))?;
    // Kept beside the provider's evidence; billing reads it (see `crate::billing`).
    if let Some(model) = routed_model {
        fields.insert(
            ROUTED_MODEL.into(),
            serde_json::to_value(model).map_err(|e| invalid(&e.to_string()))?,
        );
    } else if *sent_on_primary && attempt.sent_at_ms.is_some() {
        fields.insert("sent_on_primary".into(), Value::Bool(true));
    }
    if let Some(mut facts) = request
        .model_change
        .filter(|_| attempt.sent_at_ms.is_some())
    {
        if !request.removed_reasoning.is_empty()
            || attempt
                .input_transformations
                .as_ref()
                .is_some_and(|reports| !reports.is_empty())
        {
            facts.signed_reasoning = None;
            facts.turn_reasoning = None;
        }
        fields.insert(
            "request_facts".into(),
            serde_json::to_value(facts).map_err(|error| invalid(&error.to_string()))?,
        );
    }
    let telemetry = (!fields.is_empty()).then(|| Value::Object(std::mem::take(fields)));
    Ok(Record::Attempt(Box::new(Attempt {
        run_id: run_id.into(),
        step_id,
        attempt: attempt.attempt,
        attempt_id: Some(
            broca_core::attempt_id::mint_attempt_id()
                .map_err(|e| invalid(&format!("attempt identity: {e}")))?
                .as_str()
                .to_owned(),
        ),
        outcome,
        http_status: attempt.http_status.map(u32::from),
        request_body_len: attempt.request_body_len,
        request_body_sha256,
        response_body_len: attempt.response_body_len,
        response_body_sha256,
        ts_ms: attempt.ts_ms,
        sent_at_ms: attempt.sent_at_ms,
        first_content_at_ms: attempt.content_progress.first_content_at_ms,
        last_content_at_ms: attempt.content_progress.last_content_at_ms,
        transport: attempt.transport.clone(),
        served_account_ref: attempt.served_account_ref.clone(),
        billing: billing_json(billing),
        telemetry: telemetry.map(Into::into),
        reached_cache: reached.then_some(true),
        requested_cache_ttl_ms: requested_ttl_ms.filter(|_| reached),
        tools_digest: Some(request.sent.content.tools.clone()),
        system_digest: Some(request.sent.content.system.clone()),
        signed_floor: request.signed_floor.clone(),
        removed_reasoning: request.removed_reasoning.clone(),
        stopped_usage: None,
        estimated: Vec::new(),
        stopped_after_start: None,
        prepaid_refusal: None,
    })))
}

pub(super) fn selection_paid_credits(selection: Option<&AuthSelection>) -> Option<PaidCredits> {
    selection?.account_decision.as_ref()?.paid_credits
}

pub(super) fn credit_billing(credits: PaidCreditDetails) -> Map<String, Value> {
    let mut billing = Map::new();
    if let Some(estimate) = credits.paid_credits {
        billing.insert("paid_credits".into(), Value::Bool(estimate.into()));
    }
    if let Some(statement) = credits.provider_paid_credits {
        billing.insert("provider_paid_credits".into(), Value::Bool(statement));
    }
    billing
}

pub(super) fn billing_json(billing: Map<String, Value>) -> Option<Json> {
    (!billing.is_empty()).then(|| Value::Object(billing).into())
}

/// Stage the facts before appending, since the live observer runs during the append.
pub(super) fn stage_request(
    writer: &impl Writer,
    record: &Record,
    request: &Arc<SentRequestFacts>,
) {
    let Record::Attempt(attempt) = record else {
        return;
    };
    if let (Some(_), Some(id), Some(pending)) = (
        attempt.sent_at_ms,
        attempt.attempt_id.as_deref(),
        writer.attempt_requests(),
    ) {
        pending.stage(id, request);
    }
}

/// The record of the attempt a graceful stop cut, from the record its transport handed over
/// (outcome `sealed_in_flight`). The request diagnostics in the handover are for the live hint
/// only, so the record still omits the tool and system digests and signed floor. The seal's caller
/// attaches the reported or estimated usage before appending this record.
pub(super) fn cut_attempt_record(
    run_id: &str,
    cut: broca_core::SealedAttempt,
    has_configured_fallback: bool,
    admission: &Admission,
) -> Result<Record, LoopError> {
    let context = AttemptContext {
        sent_on_primary: cut.routed_model.is_none() && has_configured_fallback,
        service_tier: TierContext::of(admission, cut.routed_model.as_ref()),
        paid_credits: selection_paid_credits(admission.auth_selection.as_ref()),
        routed_model: cut.routed_model,
        ..AttemptContext::default()
    };
    let mut record = attempt_record(run_id, cut.step_id.0, cut.attempt, &context)?;
    if let Record::Attempt(cut) = &mut record {
        cut.tools_digest = None;
        cut.system_digest = None;
        cut.signed_floor = None;
        cut.removed_reasoning = Vec::new();
    }
    Ok(record)
}

/// The ordinal the next try of the run's step `step_id` takes: one past the highest its records
/// hold, so a step sent again (on another account or model, in another form, or after a restart)
/// never repeats an ordinal. The latest record isn't always the highest: earlier versions started
/// over at the same ordinal when they sent a step again in another form or to a fallback model.
pub(super) fn next_attempt(records: &[(u64, Record)], run_id: &str, step_id: u64) -> u32 {
    records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::Attempt(attempt) if attempt.run_id == run_id && attempt.step_id == step_id => {
                Some(attempt.attempt.saturating_add(1))
            }
            _ => None,
        })
        .max()
        .unwrap_or(0)
}

/// The telemetry member naming the fallback target an attempt went to.
pub(crate) const ROUTED_MODEL: &str = "routed_model";

/// What every attempt of one step records alike.
#[derive(Debug, Clone, Default)]
pub(super) struct AttemptContext {
    /// The cache lifetime the run's requests ask for, recorded on an attempt that reached the
    /// cache.
    pub requested_ttl_ms: Option<u64>,
    /// The run's frozen consent to a timed same-account pause: with it, an attempt the provider
    /// refused for the account's limit records that limit's disposition, as
    /// `account_limit_pause::attempt_record` does.
    pub account_limit_pause: bool,
    /// What the step's request offered.
    pub request: RequestFacts,
    /// The fallback target the request went to instead of the run's own model, when recorded
    /// for billing.
    pub routed_model: Option<broca_protocol::request::ModelHandle>,
    /// A source send when a fallback was configured. An older record with neither marker
    /// cannot prove which model handled the request.
    pub sent_on_primary: bool,
    /// The logical tier in the actual render selected for this provider call, if any.
    pub service_tier: Option<TierContext>,
    /// The estimate frozen for the choice this request uses.
    pub paid_credits: Option<PaidCredits>,
}

/// What a step's request offers its provider, for the step events that compare requests: its
/// tool list and system text as content digests, and the entry the session's signed floor goes
/// through. A digest covers content only; the step event folds in the provider, model and render
/// config that turned it into bytes (`step_events::store` in broca-module).
#[derive(Debug, Clone, Default)]
pub(super) struct RequestFacts {
    pub sent: Arc<SentRequestFacts>,
    pub signed_floor: Option<String>,
    /// The fallback reasoning the request left out (see `crate::refusal::return_path`).
    pub removed_reasoning: Vec<broca_session_store::record::RemovedReasoning>,
    pub model_change: Option<broca_core::model_change::ModelRequestFacts>,
}

impl RequestFacts {
    /// The facts of `opts`, with the session's signed floor at `signed_floor` (an entry id). The
    /// system text is the system messages leading the prompt; a turn-scoped system message
    /// further on is conversation, not system text. Neither digest covers cache markers, which
    /// live on messages beside their content.
    pub(super) fn of(
        opts: &broca_protocol::request::CallOptions,
        signed_floor: Option<String>,
        warm_source: Option<&Admission>,
    ) -> Self {
        Self {
            sent: Arc::new(SentRequestFacts {
                content: RequestContentDigests::of(opts),
                view_version: opts.applied_view_version,
                warm_source: warm_source.map(|source| {
                    Box::new(broca_core::cache_warm::WarmSource {
                        auth_selection: source.auth_selection.clone(),
                        render_config: Arc::clone(&source.render_config),
                        renderer_version: source.renderer_version,
                    })
                }),
            }),
            signed_floor,
            removed_reasoning: Vec::new(),
            model_change: None,
        }
    }
}

/// The digest a 64-character hex string spells, or `None`.
fn hex_digest(text: &str) -> Option<Digest> {
    if text.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (index, pair) in text.as_bytes().chunks(2).enumerate() {
        out[index] = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
    }
    Some(Digest(out))
}

#[cfg(test)]
mod numbering_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use broca_protocol::InputTransformation;
    use serde_json::json;

    /// The system digest covers the system messages leading the prompt and nothing after them;
    /// a cache marker or a later turn-scoped system message leaves it unchanged. The tool digest
    /// follows the tool list.
    #[test]
    fn request_facts_digest_the_leading_system_text_and_the_tool_list() {
        use broca_protocol::content::{ContentBlock, Message, Role};
        let text = |role, text: &str| Message {
            turn_system: false,
            tool_addition: None,
            cache_prefix_blocks: None,
            origin: None,
            ordinal: None,
            tags: Default::default(),
            role,
            content: vec![ContentBlock::Text { text: text.into() }],
        };
        let base = broca_protocol::request::CallOptions::new(vec![
            text(Role::System, "be brief"),
            text(Role::User, "hello"),
        ]);
        let facts = RequestFacts::of(&base, Some("m-1".into()), None);
        assert_eq!(facts.signed_floor.as_deref(), Some("m-1"));
        assert_eq!(facts.sent.content.system.len(), 64);
        let mut later = base.clone();
        later.prompt[0].cache_prefix_blocks = Some(1);
        let mut reminder = text(Role::System, "a reminder");
        reminder.turn_system = true;
        later.prompt.push(reminder);
        later.prompt.push(text(Role::User, "more"));
        let same = RequestFacts::of(&later, None, None);
        assert_eq!(same.sent.content, facts.sent.content);
        let mut other = base.clone();
        other.prompt[0] = text(Role::System, "be thorough");
        assert_ne!(
            RequestFacts::of(&other, None, None).sent.content.system,
            facts.sent.content.system
        );
        let mut tooled = base;
        tooled.tools = std::sync::Arc::new(vec![serde_json::from_value(json!({
            "name": "read", "description": "reads a file", "input_schema": {"type": "object"},
        }))
        .unwrap()]);
        assert_ne!(
            RequestFacts::of(&tooled, None, None).sent.content.tools,
            facts.sent.content.tools
        );
    }

    pub(super) fn model_attempt(
        report: Option<Vec<InputTransformation>>,
        unmeasured: bool,
    ) -> ModelAttempt {
        ModelAttempt {
            content_progress: Default::default(),
            attempt: 1,
            request_body_len: 1,
            request_body_sha256: "aa".repeat(32),
            http_status: Some(200),
            content_type: None,
            response_body_len: 0,
            response_body_sha256: "bb".repeat(32),
            response_body_cap: None,
            outcome: broca_protocol::provider::AttemptOutcome::Complete,
            ts_ms: 10,
            sent_at_ms: None,
            transport: None,
            websocket_request: None,
            cache_evidence: None,
            websocket_close_code: None,
            input_transformations: report,
            input_transformations_unmeasured: unmeasured,
            credential_refresh: None,
            served_account_ref: None,
            stopped_usage: None,
            tier_observation: None,
            account_observation: Default::default(),
        }
    }

    /// What the attempt's evidence for the usage export reads back from the record.
    fn read_back(attempt: ModelAttempt) -> Option<Vec<InputTransformation>> {
        let record = attempt_record("run", 1, attempt, &AttemptContext::default()).unwrap();
        let evidence = crate::billing::attempt_evidence(&[(5, record)], "run");
        assert_eq!(evidence.len(), 1);
        evidence.into_iter().next().unwrap().input_transformations
    }

    /// A provider's input-transformation report survives the attempt's record and reaches the
    /// usage export's evidence verbatim; a request that didn't ask for the report reads as no
    /// report even if one were present, and a missing report stays missing.
    #[test]
    fn the_input_transformation_report_survives_the_attempt_record() {
        let removed = InputTransformation {
            kind: Some("reasoning".into()),
            path: None,
            id: Some("rs_1".into()),
            action: Some("removed".into()),
            reason: Some("prefix_mismatch".into()),
        };
        assert_eq!(
            read_back(model_attempt(Some(vec![removed.clone()]), false)),
            Some(vec![removed.clone()])
        );
        assert_eq!(
            read_back(model_attempt(Some(Vec::new()), false)),
            Some(Vec::new())
        );
        assert_eq!(read_back(model_attempt(Some(vec![removed]), true)), None);
        assert_eq!(read_back(model_attempt(None, false)), None);
    }
}
