//! One usage export fact per model attempt: each provider request a run sent, with the usage
//! the provider reported for it, beside the run's segment facts.
//!
//! A segment fact sums one (model, credential) slice of a run, so its reader can't tell which
//! requests the sum came from: whether one request's prompt crossed a long-prompt price
//! threshold, which service tier served it, or whether a request with no usage was refused or cut
//! off. An attempt fact answers those for one request.
//!
//! The usage comes from the segment builder itself ([`super::compute_run_billing`]): each share
//! of a step's usage that a segment counted goes to the attempt that answered the step, so a
//! segment's attempts sum to the segment by construction. A step's attempts are its tries in
//! record order. The shares recorded at the step's refusal or end belong to the last attempt
//! recorded before that record and after the step's previous shares; the step's earlier
//! attempts failed and were tried again, and carry no usage. Several shares from one record
//! (one request a provider handed on to another model) belong to one attempt.
//!
//! When the run's attempts and shares don't line up that way (a run recorded before attempts
//! were, or a share with no attempt before it), the run gets no attempt facts and its segments
//! stay unmarked, so it prices from its segments as before. Warms are never attempts: each warm
//! keeps its own fact, unmarked.

use std::collections::HashMap;

use broca_protocol::{BindIdentity, RunId, Usage};
use broca_records::record::{AttemptServiceTierEvidence, RunConfig};
use broca_records::PaidCreditDetails;
use cortexkit_role_llm_runner::service_tier::{check_applied, TierProblem};

use super::input::{BillingEvent, BillingRecord};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{
    admission_id_at_start, append_len_prefixed, compute_segments_matching, usage_policy_version,
    ModelShare, OpenRun, SpendSegment,
};

/// What the session recorded about one model attempt, as the attempt fact needs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptEvidence {
    /// The seq of the attempt's record in the session, in the same numbering as the records
    /// handed to [`compute_attempt_facts`].
    pub seq: u64,
    pub step_id: u64,
    /// The try within the step, from 1.
    pub attempt: u32,
    pub attempt_id: Option<String>,
    pub outcome: String,
    pub http_status: Option<u32>,
    pub response_bytes: u64,
    /// Whether any of the answer's content arrived.
    pub content_received: bool,
    pub sent_at_ms: Option<u64>,
    /// When the attempt's record was written.
    pub recorded_at_ms: u64,
    /// The account the provider reported serving the request, when it reported one.
    pub served_account_ref: Option<String>,
    /// The provider's report of how it changed the request's input before the model ran, as the
    /// attempt's record keeps it; `None` when there was no report, or the request didn't ask for
    /// one.
    pub input_transformations: Option<Vec<broca_protocol::InputTransformation>>,
    /// The fallback target a `client`-mode refusal fallback sent the attempt's request to, as its
    /// record names it; `None` for a request to the run's own model, and on records written
    /// before attempts named it.
    pub routed_model: Option<broca_protocol::request::ModelHandle>,
    pub estimated: Vec<String>,
    /// Attempt-owned usage, which may have a provider-reported partial lifetime breakdown.
    pub stopped_usage: Option<Usage>,
    /// Logical tiers and independent provider observations owned by this attempt, if recorded.
    pub service_tiers: Option<AttemptServiceTierEvidence>,
    /// Both credit facts come from this attempt's record, never the run's selection at export.
    pub credit_details: PaidCreditDetails,
}

/// Producer-side check before sending. Standard may be explicit in a frozen request, even
/// though the shared usage validator represents an applied Standard level by omission.
pub fn check_frozen_attempt_service_tier(applied: Option<&str>) -> Result<(), TierProblem> {
    check_applied(applied.filter(|level| *level != "standard"))
}

/// One model's share of an attempt's usage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptUsage {
    pub provider: String,
    pub model: String,
    pub usage: Usage,
    /// The service tier the provider reported for this share; absent when it reported none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub served_service_tier: Option<String>,
    /// The segment fact that counted this share too, which a reader records without pricing it.
    pub segment_fact_id: String,
}

super::fact_wire::usage_fact! {
/// The usage export fact for one model attempt.
#[serde(tag = "kind", rename = "model_attempt")]
pub struct AttemptFact (legacy_overrides = false) {
    pub fact_id: String,
    pub run_id: RunId,
    /// The id that the run's spending hold was placed under, when that isn't `run_id`, as on
    /// the run's segments ([`SpendSegment::admission_id`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_run_id: Option<String>,
    /// The daemon-stamped flow that made the request; absent on agent-run and unscoped facts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flow_id: Option<String>,
    #[serde(with = "super::fact_session")]
    pub session: BindIdentity,
    pub step_id: u64,
    pub attempt: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt_id: Option<String>,
    /// The stored assistant entry this attempt served, if the step committed its reply.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_mid: Option<String>,
    /// How the attempt ended, as recorded (`complete`, `http_error`, `chunk_error`, ...); kept
    /// open.
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u32>,
    /// The model the request was sent to: the run's model, or for a step its model refused, the
    /// refusal-fallback model the step was sent to next. Who answered is in `usage_by_model`.
    pub provider: String,
    pub model: String,
    /// The usage the provider reported for this request, by the model each part counts under.
    /// Absent when it reported none (a retried try, a request that got no answer, a reply cut
    /// off before its usage), which is unknown usage, never zero.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage_by_model: Option<Vec<AttemptUsage>>,
    /// Names counters estimated by the runner, rather than reported by the provider.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimated: Option<Vec<String>>,
    /// Always `true`: broca's usage counts reasoning tokens inside `output_tokens`, whatever the
    /// vendor reported.
    pub reasoning_included_in_output: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage_policy_version: Option<u32>,
    /// The wire-inferred level on a legacy run, not the original logical request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_service_tier: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_tier_requested: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_tier_applied: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_tier_served: Option<String>,
    /// The speed the provider reported serving the request at, when it reported one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub served_speed: Option<String>,
    pub content_received: bool,
    pub response_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_selection: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_credential_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub served_account_ref: Option<String>,
    /// The choice used by this attempt, not the last choice of its run or sign-in.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "present")]
    pub paid_credits: Option<super::PaidCredits>,
    /// The provider's statement about this attempt takes precedence over the routing estimate.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "present")]
    pub provider_paid_credits: Option<bool>,
    charge_basis_group,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sent_at_ms: Option<u64>,
    pub recorded_at_ms: u64,
    /// The provider's report of how it changed this request's input before the model ran,
    /// verbatim and in input order: for OpenAI, each reasoning item it removed (`type`
    /// `reasoning`, its `id`, `action` `removed`, and a `reason` such as `prefix_mismatch`); for
    /// Anthropic, each signed thinking block it dropped (`type` `thinking_dropped`, its `path`,
    /// and a `reason`). Removed reasoning means the model reasoned again, at the cost of more
    /// output tokens. An empty list is a report of no change. Absent when the provider sent no
    /// report or the request didn't ask for one, which is unknown, never "no change".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_transformations: Option<Vec<broca_protocol::InputTransformation>>,
}
}

/// A run's export facts with its attempts: its segments, and one fact per attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunAttemptFacts {
    /// The run's segments, every one but a warm's marked [`SpendSegment::usage_in_attempts`]
    /// when `attempts` is not empty; otherwise only a segment that sent no request is marked.
    pub segments: Vec<SpendSegment>,
    /// Empty when the run's attempts and shares don't line up (see the module doc).
    pub attempts: Vec<AttemptFact>,
    /// The first step whose usage could not be attributed to an attempt.
    pub orphan_step: Option<u64>,
}

/// The export facts of `run_id`: its segments, as [`super::compute_segments_for_run`] builds
/// them, and a fact per attempt in `attempts`, the run's attempt records in seq order.
pub fn compute_attempt_facts(
    records: &[BillingRecord],
    run_id: &RunId,
    attempts: &[AttemptEvidence],
    source_instance_id: &str,
) -> RunAttemptFacts {
    let attempt_seqs: Vec<u64> = attempts.iter().map(|attempt| attempt.seq).collect();
    let billing = compute_segments_matching(
        records,
        Some(run_id),
        source_instance_id,
        Some(&attempt_seqs),
    );
    let owners = match share_owners(attempts, &billing.shares) {
        Ok(owners) => owners,
        Err(step_id) => {
            return RunAttemptFacts {
                segments: billing.segments,
                attempts: Vec::new(),
                orphan_step: Some(step_id),
            }
        }
    };
    let context = RunContext::read(records, run_id, attempts);
    let Some(session) = context.session.clone() else {
        return RunAttemptFacts {
            segments: billing.segments,
            attempts: Vec::new(),
            orphan_step: None,
        };
    };
    let mut owned: Vec<Vec<&ModelShare>> = vec![Vec::new(); attempts.len()];
    for (owner, share) in owners {
        owned[owner].push(share);
    }
    let mut facts = Vec::with_capacity(attempts.len());
    for (attempt, shares) in attempts.iter().zip(&owned) {
        let Some(config) = context.config_at(attempt.seq) else {
            // An attempt before the run's first start belongs to no run here.
            return RunAttemptFacts {
                segments: billing.segments,
                attempts: Vec::new(),
                orphan_step: None,
            };
        };
        facts.push(attempt_fact(
            source_instance_id,
            run_id,
            &session,
            &context,
            config,
            attempt,
            shares,
        ));
    }
    let mut segments = billing.segments;
    if !facts.is_empty() {
        for segment in segments.iter_mut().filter(|segment| !segment.warm) {
            segment.usage_in_attempts = true;
        }
    }
    RunAttemptFacts {
        segments,
        attempts: facts,
        orphan_step: None,
    }
}

/// A durable run's attempt attribution, advanced once per billing record. The step's shares
/// stay pending until its end, but tier evidence is owned by each attempt.
pub struct StepAttemptBilling {
    open: OpenRun,
    context: RunContext,
    attempts: Vec<AttemptEvidence>,
    eligible: bool,
}

impl StepAttemptBilling {
    pub fn new(start: &BillingRecord, source_instance_id: &str) -> Option<Self> {
        let BillingEvent::RunStarted {
            run_id,
            queued_placement_id,
            session,
            config,
            ts_ms,
            scope,
        } = &start.event
        else {
            return None;
        };
        let admission_id = admission_id_at_start(queued_placement_id.as_deref(), config, run_id);
        let mut context = RunContext::default();
        context.observe(start, &[]);
        Some(Self {
            open: OpenRun::new(
                source_instance_id,
                run_id.clone(),
                session.clone(),
                (**config).clone(),
                *ts_ms,
                scope.clone(),
                admission_id.map(str::to_owned),
            ),
            context,
            attempts: Vec::new(),
            eligible: true,
        })
    }

    pub fn attempt(&mut self, evidence: AttemptEvidence) {
        if self.eligible {
            self.attempts.push(evidence);
        }
    }

    /// Apply a billing record; only a completed step yields facts. During replay, apply the same
    /// ownership check without returning facts for steps that already ended before the open.
    pub fn apply(&mut self, record: &BillingRecord, publish: bool) -> Vec<AttemptFact> {
        if !self.eligible {
            return Vec::new();
        }
        self.context.observe(record, &self.attempts);
        match &record.event {
            BillingEvent::ConfigRefrozen {
                renderer_version,
                ts_ms,
                frozen_render_config,
            } => {
                self.open.close_segment(false);
                self.open.config.renderer_version = *renderer_version;
                self.open
                    .config
                    .frozen_render_config
                    .clone_from(frozen_render_config);
                self.open.freeze_ts_ms = *ts_ms;
                self.open.segment_open = true;
            }
            BillingEvent::AuthRefrozen {
                auth_selection,
                ts_ms,
                replacement_admission_id,
            } => {
                self.open.close_segment(false);
                self.open.config.auth_selection = Some(auth_selection.clone());
                if replacement_admission_id.is_some() {
                    self.open.admission_id.clone_from(replacement_admission_id);
                }
                self.open.freeze_ts_ms = *ts_ms;
                self.open.segment_open = true;
            }
            BillingEvent::ModelSettings {
                config,
                admission_id,
                ts_ms,
            } => {
                self.open.apply_model_settings(config, admission_id, *ts_ms);
            }
            BillingEvent::StepRefused { ts_ms, .. } => {
                self.open
                    .record_usage(record.seq, &record.event, *ts_ms, 0, None);
            }
            BillingEvent::StoppedAttempt { ts_ms, .. } => {
                self.open
                    .record_usage(record.seq, &record.event, Some(*ts_ms), 0, None);
            }
            BillingEvent::StepFinished {
                written_at_ms,
                retries_used,
                service_tier_used,
                ..
            } => {
                self.open.record_usage(
                    record.seq,
                    &record.event,
                    *written_at_ms,
                    *retries_used,
                    service_tier_used.as_deref(),
                );
                return self.finish_step(publish);
            }
            _ => {}
        }
        Vec::new()
    }

    fn finish_step(&mut self, publish: bool) -> Vec<AttemptFact> {
        let attempts = std::mem::take(&mut self.attempts);
        let mut shares = std::mem::take(&mut self.open.shares);
        for share in &mut shares {
            share.usage = share.usage.with_complete_cache_write_lifetimes();
        }
        let Ok(owners) = share_owners(&attempts, &shares) else {
            self.eligible = false;
            return Vec::new();
        };
        if !publish {
            return Vec::new();
        }
        let mut owned = vec![Vec::new(); attempts.len()];
        for (index, share) in owners {
            owned[index].push(share);
        }
        attempts
            .iter()
            .zip(&owned)
            .filter_map(|(attempt, shares)| {
                Some(attempt_fact(
                    &self.open.source_instance_id,
                    &self.open.run_id,
                    &self.open.session,
                    &self.context,
                    self.context.config_at(attempt.seq)?,
                    attempt,
                    shares,
                ))
            })
            .collect()
    }
}

/// Which attempt each share belongs to, as indexes into `attempts`; an error when a share has no
/// attempt to go to.
fn share_owners<'s>(
    attempts: &[AttemptEvidence],
    shares: &'s [ModelShare],
) -> Result<Vec<(usize, &'s ModelShare)>, u64> {
    // Each step's attempts, in seq order, so a share looks only at its own step's.
    let mut by_step: HashMap<u64, Vec<usize>> = HashMap::new();
    for (index, attempt) in attempts.iter().enumerate() {
        by_step.entry(attempt.step_id).or_default().push(index);
    }
    // The seq of each step's last share record, before which its next shares' attempt can't be.
    let mut claimed: HashMap<u64, u64> = HashMap::new();
    // The attempt that owns the shares of the record at each seq.
    let mut owner_at: HashMap<u64, usize> = HashMap::new();
    let mut owners = Vec::with_capacity(shares.len());
    for share in shares {
        let after = claimed.get(&share.step_id).copied();
        if after == Some(share.seq) {
            // Another model's share of the same request.
            owners.push((*owner_at.get(&share.seq).ok_or(share.step_id)?, share));
            continue;
        }
        let owner = by_step.get(&share.step_id).and_then(|indexes| {
            indexes.iter().rev().copied().find(|&index| {
                let attempt = &attempts[index];
                attempt.seq <= share.seq && after.is_none_or(|after| attempt.seq > after)
            })
        });
        // A share with no usage and no attempt of its own (the end of a step whose refusals'
        // records already billed every send) belongs to no attempt.
        let Some(owner) = owner else {
            if share.usage == broca_protocol::Usage::default() {
                continue;
            }
            return Err(share.step_id);
        };
        // Nor does a share with no usage for another model than its attempt went to: the end of
        // a step that stands on its refusal after a fallback retry failed, where the refusal's
        // record billed the refused send and the failed retry billed nothing.
        if share.usage == broca_protocol::Usage::default()
            && attempts[owner].routed_model.as_ref().is_some_and(|routed| {
                routed.model_id != share.model || routed.provider_module_id != share.provider
            })
        {
            continue;
        }
        claimed.insert(share.step_id, share.seq);
        owner_at.insert(share.seq, owner);
        owners.push((owner, share));
    }
    Ok(owners)
}

/// What the run's records say about each attempt's request: the run's effective config over its
/// seqs, the model each refused step was sent to next, and each step's served speed.
#[derive(Default)]
struct RunContext {
    configs: broca_records::settings_timeline::SettingsTimeline<BillingSettings>,
    placement_changes_seen: bool,
    session: Option<BindIdentity>,
    scope: Option<broca_protocol::SessionScope>,
    /// The seq of each refused step's refusal.
    refused_at: HashMap<u64, u64>,
    /// The refusal-fallback model each routed step went to.
    routed: HashMap<u64, broca_protocol::request::ModelHandle>,
    speed: HashMap<u64, String>,
    /// The stored entry id keyed by the sequence of the attempt whose reply it holds.
    reply_mids: HashMap<u64, String>,
}

#[derive(Clone)]
struct BillingSettings {
    config: RunConfig,
    admission_id: Option<String>,
}

impl RunContext {
    fn read(records: &[BillingRecord], run_id: &RunId, attempts: &[AttemptEvidence]) -> Self {
        let mut context = RunContext::default();
        let mut own = false;
        for framed in records {
            if let BillingEvent::RunStarted {
                run_id: started, ..
            } = &framed.event
            {
                own = started == run_id;
            }
            if own {
                context.observe(framed, attempts);
            }
        }
        context
    }

    fn observe(&mut self, framed: &BillingRecord, attempts: &[AttemptEvidence]) {
        match &framed.event {
            BillingEvent::RunStarted {
                run_id,
                queued_placement_id,
                session,
                config,
                scope,
                ..
            } => {
                self.configs.push(
                    framed.seq,
                    BillingSettings {
                        config: (**config).clone(),
                        admission_id: admission_id_at_start(
                            queued_placement_id.as_deref(),
                            config,
                            run_id,
                        )
                        .map(str::to_owned),
                    },
                );
                self.session = Some(session.clone());
                self.scope = scope.clone();
            }
            BillingEvent::ConfigRefrozen {
                renderer_version,
                frozen_render_config,
                ..
            } => {
                if let Some(mut settings) = self.configs.latest().cloned() {
                    settings.config.renderer_version = *renderer_version;
                    settings.config.frozen_render_config = frozen_render_config.clone();
                    self.configs.push(framed.seq, settings);
                }
            }
            BillingEvent::AuthRefrozen {
                auth_selection,
                replacement_admission_id,
                ..
            } => {
                self.placement_changes_seen |= replacement_admission_id.is_some();
                if let Some(mut settings) = self.configs.latest().cloned() {
                    settings.config.auth_selection = Some(auth_selection.clone());
                    if replacement_admission_id.is_some() {
                        settings.admission_id.clone_from(replacement_admission_id);
                    }
                    self.configs.push(framed.seq, settings);
                }
            }
            BillingEvent::ModelSettings {
                config,
                admission_id,
                ..
            } => {
                self.placement_changes_seen = true;
                self.configs.push(
                    framed.seq,
                    BillingSettings {
                        config: (**config).clone(),
                        admission_id: admission_id.clone(),
                    },
                );
            }
            BillingEvent::StepRefused { step_id, .. } => {
                self.refused_at.insert(step_id.0, framed.seq);
            }
            BillingEvent::StepFinished {
                step_id,
                reply_mid,
                speed_used,
                fallback,
                ..
            } => {
                if let Some(route) = &fallback.route {
                    self.routed.insert(step_id.0, route.model.clone());
                }
                if let Some(speed) = speed_used {
                    self.speed.insert(step_id.0, speed.clone());
                }
                if let Some(mid) = reply_mid {
                    // Billing ownership and reply ownership can differ: a failed fallback can
                    // leave the original refusal as the stored reply, even though its usage
                    // was charged at the refusal's own record. Use the committed route and
                    // a reply-producing outcome, not the last billed attempt.
                    let route = fallback.route.as_ref().map(|route| &route.model);
                    let before_end = attempts.partition_point(|attempt| attempt.seq < framed.seq);
                    if let Some(served) = attempts[..before_end]
                        .iter()
                        .rev()
                        .take_while(|attempt| attempt.step_id == step_id.0)
                        .find(|attempt| {
                            attempt.routed_model.as_ref() == route
                                && matches!(
                                    attempt.outcome.as_str(),
                                    "complete" | "tool_args_trailing_garbage"
                                )
                        })
                    {
                        self.reply_mids.insert(served.seq, mid.clone());
                    }
                }
            }
            _ => {}
        }
    }

    /// The run's config in effect when the record at `seq` was written.
    fn config_at(&self, seq: u64) -> Option<&BillingSettings> {
        self.configs.at(seq.checked_sub(1)?)
    }
}

// The run's identity, what its records say, and the attempt's own evidence; grouping them would
// only rename the same values.
#[allow(clippy::too_many_arguments)]
fn attempt_fact(
    source_instance_id: &str,
    run_id: &RunId,
    session: &BindIdentity,
    context: &RunContext,
    settings: &BillingSettings,
    attempt: &AttemptEvidence,
    shares: &[&ModelShare],
) -> AttemptFact {
    let config = &settings.config;
    let service_tiers = attempt.service_tiers.as_ref();
    let legacy_tier = service_tiers.is_none()
        && broca_protocol::frozen_applied_service_tier(&config.frozen_render_config).is_none();
    let selection = config.auth_selection.as_ref();
    let credential_id = selection.map(|selection| selection.credential_id.clone());
    let routed = context
        .refused_at
        .get(&attempt.step_id)
        .filter(|refused| attempt.seq > **refused)
        .and_then(|_| context.routed.get(&attempt.step_id));
    // The target an attempt's own record names wins: a step can try several.
    let (provider, model) = match attempt.routed_model.as_ref().or(routed) {
        Some(model) => (model.provider_module_id.to_string(), model.model_id.clone()),
        None => (
            config.billed_provider().to_owned(),
            config.model.model_id.clone(),
        ),
    };
    let usage_by_model = (!shares.is_empty()).then(|| {
        shares
            .iter()
            .map(|share| AttemptUsage {
                provider: share.provider.clone(),
                model: share.model.clone(),
                usage: attempt.stopped_usage.unwrap_or(share.usage),
                served_service_tier: if legacy_tier {
                    share.served_service_tier.clone()
                } else {
                    service_tiers.and_then(|evidence| evidence.raw_reported.clone())
                },
                segment_fact_id: share.segment_fact_id.clone(),
            })
            .collect()
    });
    AttemptFact {
        fact_id: attempt_fact_id(source_instance_id, session, run_id, attempt.seq),
        run_id: run_id.clone(),
        // Converted legacy histories can have several starts with one id. Their
        // exports have always named the last start's placement. A model change or explicit
        // admission replacement instead makes the placement part of the attempt's position.
        admission_id: if context.placement_changes_seen {
            settings.admission_id.clone()
        } else {
            context
                .configs
                .latest()
                .and_then(|entry| entry.admission_id.clone())
        },
        agent_id: context
            .scope
            .as_ref()
            .and_then(|scope| scope.agent_id.clone()),
        agent_run_id: context
            .scope
            .as_ref()
            .and_then(|scope| scope.run_id.clone()),
        flow_id: context
            .scope
            .as_ref()
            .and_then(|scope| scope.flow_id.clone()),
        session: session.clone(),
        step_id: attempt.step_id,
        attempt: attempt.attempt,
        attempt_id: attempt.attempt_id.clone(),
        reply_mid: context.reply_mids.get(&attempt.seq).cloned(),
        outcome: attempt.outcome.clone(),
        http_status: attempt.http_status,
        provider,
        model,
        usage_by_model,
        estimated: (!attempt.estimated.is_empty()).then(|| attempt.estimated.clone()),
        reasoning_included_in_output: true,
        usage_policy_version: usage_policy_version(&config.frozen_render_config),
        requested_service_tier: legacy_tier
            .then(|| broca_protocol::frozen_service_tier(&config.frozen_render_config).to_owned()),
        service_tier_requested: service_tiers.and_then(|evidence| evidence.tiers.requested.clone()),
        service_tier_applied: service_tiers
            .and_then(|evidence| evidence.tiers.applied.as_deref())
            .filter(|level| *level != "standard")
            .map(str::to_owned),
        service_tier_served: service_tiers.and_then(|evidence| evidence.tiers.served.clone()),
        served_speed: if legacy_tier {
            context.speed.get(&attempt.step_id).cloned()
        } else {
            service_tiers.and_then(|evidence| evidence.speed.clone())
        },
        content_received: attempt.content_received,
        response_bytes: attempt.response_bytes,
        auth_selection: credential_id,
        resolved_credential_id: selection
            .and_then(|selection| selection.resolved_credential_id.clone()),
        account_ref: selection.and_then(|selection| selection.account_ref.clone()),
        served_account_ref: attempt.served_account_ref.clone(),
        paid_credits: attempt.credit_details.paid_credits,
        provider_paid_credits: attempt.credit_details.provider_paid_credits,
        // The spending tracker values new usage, so new facts carry no charge basis.
        charge_basis: None,
        charge_basis_mapping_version: None,
        charge_basis_overrides: None,
        sent_at_ms: attempt.sent_at_ms,
        recorded_at_ms: attempt.recorded_at_ms,
        input_transformations: attempt.input_transformations.clone(),
    }
}

/// The id of an attempt's fact, over the attempt record's seq. The encoding adds a tag no other
/// fact id has, so it can never equal a segment's or a warm's, whatever the numbers.
pub fn attempt_fact_id(
    source_instance_id: &str,
    session: &BindIdentity,
    run_id: &RunId,
    seq: u64,
) -> String {
    let mut input = Vec::new();
    for value in [
        source_instance_id.to_string(),
        session.project_root.to_string_lossy().into_owned(),
        session.harness.clone(),
        session.session.clone(),
        run_id.0.clone(),
        "model_attempt".to_string(),
    ] {
        append_len_prefixed(&mut input, value.as_bytes());
    }
    input.extend_from_slice(&seq.to_le_bytes());
    let digest = Sha256::digest(input);
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests;
