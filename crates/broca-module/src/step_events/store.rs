//! A small metadata projection of session-store writes. No replay or transcript copy is needed.

use super::*;
use broca_protocol::{BindIdentity, FinishReason, Usage};
use broca_session_store::{
    record::{ModelStepUsage, Record, RunStart},
    session::Appended,
};
use std::collections::{BTreeMap, BTreeSet};

struct Run {
    model: broca_protocol::ModelHandle,
    /// The catalog provider the run borrowed rows from (`RunConfig::served_provider`), which
    /// its steps are reported as.
    served_provider: Option<String>,
    work_class: Option<String>,
    context_limit: Option<u64>,
    route_decision_id: Option<String>,
    frozen_render_config: serde_json::Value,
    keep_warm: Option<broca_protocol::request::KeepWarm>,
    /// The reference to the account routing admitted the run on, as its latest auth selection
    /// names it (`routed_ref`); `None` when routing didn't choose the run's account.
    account_ref: Option<String>,
}

/// A request digest the run loop recorded (`Attempt::tools_digest`, `system_digest`: content
/// only), joined with what turns that content into provider bytes. [`rendered_with`] joins the
/// part of the run's render config that writes tools and system text when the attempt is seen,
/// and [`served_by`] the provider and model that served it once the step's end names them. So two
/// steps' digests are equal only when the provider received the same bytes, cache markers and a
/// Claude subscription's billing line aside (llm-runner's `tools_digest` and `system_digest`).
fn joined(parts: &[&str]) -> String {
    use sha2::{Digest as _, Sha256};
    let mut hash = Sha256::new();
    hash.update(b"broca.step-request.v1");
    for part in parts {
        hash.update([0]);
        hash.update(part.as_bytes());
    }
    hash.finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn rendered_with(content: &str, render_config: &serde_json::Value) -> String {
    let shape = broca_provider::render_identity::prefix_shape(render_config);
    joined(&[content, &shape.to_string()])
}

fn served_by(rendered: &str, provider: &str, model: &str) -> String {
    joined(&[rendered, provider, model])
}

impl WarmRequestFacts {
    pub(crate) fn new(
        view_version: u64,
        content: Option<&broca_core::cache_warm::RequestContentDigests>,
        config: &broca_records::record::RunConfig,
    ) -> Self {
        let provider = config
            .served_provider
            .as_deref()
            .unwrap_or(config.model.provider_module_id.as_str());
        let digest = |content: &str| {
            let rendered = rendered_with(content, &config.frozen_render_config);
            served_by(&rendered, provider, &config.model.model_id)
        };
        Self {
            tools_digest: content.map(|content| digest(&content.tools)),
            system_digest: content.map(|content| digest(&content.system)),
            view_version: Some(view_version),
        }
    }
}

/// The routing reference an auth selection carries (`AccountDecision::routed_ref`).
fn routed_ref(selection: Option<&serde_json::Value>) -> Option<String> {
    selection?
        .get("account_decision")?
        .get("routed_ref")?
        .as_str()
        .map(str::to_owned)
}

impl Run {
    /// The provider the run's steps are reported as: the borrowed catalog provider, else its
    /// model's.
    fn billed_provider(&self) -> &str {
        self.served_provider
            .as_deref()
            .unwrap_or(self.model.provider_module_id.as_str())
    }
}

fn apply_serving(
    event: &mut StepFinished,
    by_model: &[ModelStepUsage],
    served_model: Option<&str>,
) {
    if let [serving] = by_model {
        event.provider.clone_from(&serving.provider);
        event.model.clone_from(&serving.model);
    } else if by_model.is_empty() {
        if let Some(model) = served_model {
            event.model = model.to_owned();
        }
    }
}

fn apply_step_end(event: &mut StepFinished, end: &broca_session_store::record::StepEnd) {
    let fallback = end.fallback.as_ref().map(broca_protocol::json::Json::parse);
    let served_model = fallback
        .as_ref()
        .and_then(|v| v.get("served_model"))
        .and_then(|v| v.as_str());
    apply_serving(event, &end.by_model, served_model);
}

/// What a completed step measured, from its stored end.
fn step_measured(end: &broca_session_store::record::StepEnd) -> Measured {
    let usage = if end.by_model.is_empty() {
        end.total_usage.or(end.usage)
    } else {
        Some(
            end.by_model
                .iter()
                .fold(Usage::default(), |sum, model| sum + model.usage),
        )
    };
    let fallback = end.fallback.as_ref().map(broca_protocol::json::Json::parse);
    measured(
        usage,
        end.finish_reason,
        fallback.as_ref().and_then(|v| v.get("usage_iterations")),
    )
}

fn measured(
    usage: Option<Usage>,
    finish_reason: Option<FinishReason>,
    iterations: Option<&serde_json::Value>,
) -> Measured {
    let mut measured = Measured {
        usage,
        finish_reason,
        // Usage is canonical: recorded reasoning is a subset of output, not extra output.
        reasoning_included_in_output: usage.and_then(|usage| usage.reasoning_tokens.map(|_| true)),
        ..Default::default()
    };
    if let Some(iterations) = iterations.and_then(serde_json::Value::as_array) {
        for iteration in iterations {
            // Only model-tagged measurements have attribution.
            if iteration
                .get("model")
                .and_then(|v| v.as_str())
                .is_none_or(str::is_empty)
            {
                continue;
            }
            let split = |name| {
                iteration
                    .get("cache_creation")
                    .and_then(|v| v.get(name))
                    .and_then(|v| v.as_u64())
            };
            measured.cache_write_5m_tokens = broca_protocol::usage::sum_reported(
                measured.cache_write_5m_tokens,
                split("ephemeral_5m_input_tokens"),
            );
            measured.cache_write_1h_tokens = broca_protocol::usage::sum_reported(
                measured.cache_write_1h_tokens,
                split("ephemeral_1h_input_tokens"),
            );
        }
    }
    measured
}

struct CompletedAttempt {
    event: StepFinished,
    refusal: Option<Measured>,
}

pub(crate) struct Observer {
    bind: BindIdentity,
    incarnation: String,
    first_live_seq: u64,
    runs: BTreeMap<String, Run>,
    settings: Option<broca_session_store::fold::operations::RecordedSettings>,
    completed: BTreeMap<(String, u64), Vec<CompletedAttempt>>,
    unsynced: Vec<StepFinished>,
    emitted: BTreeSet<String>,
    tx: tokio::sync::mpsc::Sender<StepFinished>,
    dropped: Arc<AtomicU64>,
    parts: broca_session_loop::parts::SharedParts,
    warm_stops: super::WarmStops,
    warm_requests: WarmRequests,
    message_ids: broca_session_loop::entries::MessageIds,
    attempt_requests: broca_session_loop::writer::AttemptRequests,
    /// The compaction view each assistant message a step placed was written under, by message
    /// id, until its step's end reports it: the view the step's request carried (0 for none).
    views: BTreeMap<String, u64>,
}

impl Observer {
    pub(super) fn new(
        bind: BindIdentity,
        incarnation: [u8; 16],
        first_live_seq: u64,
        tx: tokio::sync::mpsc::Sender<StepFinished>,
        dropped: Arc<AtomicU64>,
        parts: broca_session_loop::parts::SharedParts,
        warm_stops: super::WarmStops,
    ) -> Self {
        Self {
            bind,
            incarnation: incarnation.iter().map(|b| format!("{b:02x}")).collect(),
            first_live_seq,
            runs: BTreeMap::new(),
            settings: None,
            completed: BTreeMap::new(),
            unsynced: Vec::new(),
            emitted: BTreeSet::new(),
            tx,
            dropped,
            parts,
            warm_stops,
            warm_requests: Default::default(),
            message_ids: Default::default(),
            attempt_requests: Default::default(),
            views: BTreeMap::new(),
        }
    }

    pub(crate) fn with_message_ids(mut self, ids: broca_session_loop::entries::MessageIds) -> Self {
        self.message_ids = ids;
        self
    }

    pub(crate) fn with_attempt_requests(
        mut self,
        requests: broca_session_loop::writer::AttemptRequests,
    ) -> Self {
        self.attempt_requests = requests;
        self
    }

    pub(crate) fn with_warm_requests(mut self, requests: WarmRequests) -> Self {
        self.warm_requests = requests;
        self
    }

    pub(crate) fn run_start(&mut self, start: &RunStart) {
        self.runs.insert(
            start.run_id.clone(),
            Run {
                model: start.model.clone(),
                served_provider: start
                    .run_choices
                    .as_ref()
                    .and_then(|v| v.get("config"))
                    .and_then(|v| v.get("served_provider"))
                    .and_then(|v| v.as_str())
                    .map(str::to_owned),
                context_limit: start.context_limit,
                route_decision_id: start.route_decision_id.clone(),
                frozen_render_config: broca_session_loop::run::run_frozen_facts(start, &self.parts)
                    .map(|facts| facts.frozen_render_config)
                    .unwrap_or_default(),
                keep_warm: match &start.keep_warm {
                    Some(setting) => serde_json::from_value(setting.clone()).ok(),
                    None => Some(Default::default()),
                },
                work_class: start
                    .run_choices
                    .as_ref()
                    .and_then(|v| v.get("config"))
                    .and_then(|v| v.get("work_class"))
                    .and_then(|v| v.as_str())
                    .map(str::to_owned),
                account_ref: routed_ref(start.auth_selection.as_ref()),
            },
        );
    }

    /// Seeds the run a session opens with: its start, and the render config and auth selection
    /// it was refrozen with since (`Run::refrozen_render`, `Run::refrozen_auth`).
    pub(crate) fn seed_run(
        &mut self,
        start: &RunStart,
        refrozen: Option<&serde_json::Value>,
        refrozen_auth: Option<&serde_json::Value>,
    ) {
        self.run_start(start);
        if let Some(refrozen) = refrozen {
            if let Some(config) = refrozen.get("render_config") {
                self.refrozen(
                    &start.run_id,
                    config,
                    refrozen
                        .get("context_limit")
                        .and_then(|value| value.as_u64()),
                );
            }
        }
        if let (Some(selection), Some(run)) = (refrozen_auth, self.runs.get_mut(&start.run_id)) {
            run.account_ref = routed_ref(Some(selection));
        }
    }

    pub(crate) fn seed_settings(
        &mut self,
        seq: u64,
        run: &broca_session_store::fold::operations::Run,
    ) {
        self.settings = broca_session_store::fold::operations::RecordedSettings::from_run(seq, run);
    }

    fn refrozen(&mut self, run_id: &str, config: &serde_json::Value, context_limit: Option<u64>) {
        if let Some(run) = self.runs.get_mut(run_id) {
            run.frozen_render_config.clone_from(config);
            run.context_limit = context_limit.or(run.context_limit);
        }
    }

    fn cache(&self, event: &StepFinished) -> Option<cortexkit_role_llm_runner::cache::Report> {
        let run = self.runs.get(&event.run_id)?;
        let stops = self.warm_stops.lock().ok();
        // A fallback on another provider did not necessarily use this run's frozen route.
        let frozen = if event.provider == run.billed_provider() {
            &run.frozen_render_config
        } else {
            &serde_json::Value::Null
        };
        super::cache_report(
            frozen,
            &event.provider,
            stops.as_ref().and(run.keep_warm.as_ref()),
            stops
                .as_ref()
                .and_then(|stops| stops.get(&event.run_id))
                .map(String::as_str),
        )
    }

    pub(crate) fn appended(
        &mut self,
        appended: Appended<'_>,
        position: broca_session_store::session::AppendPosition,
    ) {
        match appended {
            Appended::Records {
                first,
                records,
                durable,
            } => {
                for (offset, record) in records.iter().enumerate() {
                    let seq = first + offset as u64;
                    // A seal may copy old records into its new log. They are not new attempts.
                    if seq >= self.first_live_seq {
                        self.record(seq, record);
                    }
                }
                if durable {
                    self.synced(position);
                }
            }
            Appended::Synced => self.synced(position),
            Appended::Replaced => {
                self.message_ids.clear();
                self.views.clear();
                self.unsynced.clear();
                self.completed.clear();
                self.settings = None;
            }
        }
    }

    fn record(&mut self, seq: u64, record: &Record) {
        use broca_session_store::fold::operations::RecordedSettings;
        let changed = self
            .settings
            .as_mut()
            .is_some_and(|settings| settings.observe(seq, record));
        match record {
            Record::RunStart(start) => {
                self.settings = Some(RecordedSettings::new(seq, start));
                self.run_start(start);
            }
            Record::ModelChange(_) if changed => {
                if let Some(settings) = self
                    .settings
                    .as_ref()
                    .and_then(|settings| settings.at(seq))
                    .cloned()
                {
                    self.seed_run(
                        &settings.start,
                        settings.refrozen_render.as_ref(),
                        settings.refrozen_auth.as_ref(),
                    );
                }
            }
            Record::ConfigRefrozen(refrozen) => {
                self.refrozen(
                    &refrozen.run_id,
                    &refrozen.render_config,
                    refrozen.context_limit,
                );
            }
            // The run moved to another account; its later requests name that one.
            Record::AuthRefrozen(refrozen) => {
                if let Some(run) = self.runs.get_mut(&refrozen.run_id) {
                    run.account_ref = routed_ref(Some(&refrozen.auth_selection));
                }
            }
            Record::EntryFacts(facts) if facts.native => {
                let version = facts
                    .generated_under
                    .as_ref()
                    .map_or(0, |view| view.version);
                // Assistant entry facts can follow StepEnd in the same append, while the
                // completed event is still waiting for the durability barrier.
                if let Some(event) = self
                    .unsynced
                    .iter_mut()
                    .rev()
                    .find(|event| event.message_id.as_deref() == Some(facts.mid.as_str()))
                {
                    event.view_version.get_or_insert(version);
                } else {
                    self.views.insert(facts.mid.clone(), version);
                }
            }
            Record::Attempt(attempt) => {
                let Some(id) = &attempt.attempt_id else {
                    return;
                };
                if self.emitted.contains(id) {
                    return;
                }
                let Some(run) = self.runs.get(&attempt.run_id) else {
                    return;
                };
                let Some(started_at_ms) = attempt.sent_at_ms else {
                    // The event schema requires a start time; a completion time is not one.
                    self.dropped.fetch_add(1, Ordering::Relaxed);
                    return;
                };
                let status = match attempt.outcome.as_str() {
                    "complete" => "completed",
                    // run::record_attempt syncs tool_args_trailing_garbage before message
                    // placement. Preserve its failed hint: it is published before its message
                    // exists, so no message_id can be reported at this publication point.
                    "tool_args_trailing_garbage" => "failed",
                    "cancelled" => "cancelled",
                    "unknown" | "sealed_in_flight" => "interrupted",
                    _ => "failed",
                };
                let position = StepRef::new(
                    "broca",
                    broca_core::agent_session_ref(&self.bind),
                    &self.incarnation,
                    seq,
                );
                let Some(mut event) = (Facts {
                    position,
                    run_id: &attempt.run_id,
                    step_id: attempt.step_id,
                    attempt: attempt.attempt,
                    status,
                    harness: &self.bind.harness,
                    session: &self.bind.session,
                    provider: run.billed_provider(),
                    model: &run.model.model_id,
                    started_at_ms,
                    finished_at_ms: attempt.ts_ms,
                    attempt_id: id,
                })
                .build() else {
                    return;
                };
                // request_body_len is canonical, not the physical (possibly compressed) body
                // length.
                event.work_class.clone_from(&run.work_class);
                event.context_limit = run.context_limit;
                event.route_decision_id.clone_from(&run.route_decision_id);
                event.account_ref.clone_from(&run.account_ref);
                event.warm_up = Some(false);
                event.signed_floor.clone_from(&attempt.signed_floor);
                // Joined with the step's provider and model when the event is sent (`synced`).
                let rendered = |content: &str| rendered_with(content, &run.frozen_render_config);
                if let Some(request) = self.attempt_requests.take(id) {
                    event.tools_digest = Some(rendered(request.content.tools.as_str()));
                    event.system_digest = Some(rendered(request.content.system.as_str()));
                    event.view_version = Some(request.view_version);
                } else {
                    event.tools_digest = attempt.tools_digest.as_deref().map(rendered);
                    event.system_digest = attempt.system_digest.as_deref().map(rendered);
                }
                event.cache = self.cache(&event);
                (
                    event.sent_to_last_content_ms,
                    event.first_to_last_content_ms,
                ) = broca_core::replay::content_timing_intervals(
                    attempt.sent_at_ms,
                    attempt.first_content_at_ms,
                    attempt.last_content_at_ms,
                );
                if status == "completed" {
                    // The attempt's refusal or the step's end supplies its usage.
                    self.completed
                        .entry((attempt.run_id.clone(), attempt.step_id))
                        .or_default()
                        .push(CompletedAttempt {
                            event,
                            refusal: None,
                        });
                } else {
                    if let Some(usage) = attempt.stopped_usage {
                        event.input_tokens = usage.input_tokens;
                        event.cached_input_tokens = usage.cached_input_tokens;
                        event.cache_write_tokens = usage.cache_write_tokens;
                        event.cache_write_5m_tokens = usage.cache_write_5m_tokens;
                        event.cache_write_1h_tokens = usage.cache_write_1h_tokens;
                        event.output_tokens = usage.output_tokens;
                        event.reasoning_tokens = usage.reasoning_tokens;
                        let estimated_output =
                            attempt.estimated.iter().any(|name| name == "output_tokens");
                        let estimated_reasoning = attempt
                            .estimated
                            .iter()
                            .any(|name| name == "reasoning_tokens");
                        // Mixed reported and estimated counters can cover different content.
                        if usage.output_tokens.is_some() && estimated_output == estimated_reasoning
                        {
                            event.reasoning_included_in_output =
                                usage.reasoning_tokens.map(|_| true);
                        }
                        event.estimated =
                            (!attempt.estimated.is_empty()).then(|| attempt.estimated.clone());
                        if let Some(model) = attempt
                            .telemetry
                            .as_ref()
                            .and_then(broca_session_loop::billing::routed_model)
                        {
                            event.provider = model.provider_module_id.to_string();
                            event.model = model.model_id;
                        }
                    }
                    self.unsynced.push(event);
                }
            }
            Record::StepRefused(refused) => {
                // This settles the send that was refused, not the later send that answers.
                if let Some(attempt) = self
                    .completed
                    .get_mut(&(refused.run_id.clone(), refused.step_id))
                    .and_then(|attempts| attempts.last_mut())
                    .filter(|attempt| attempt.refusal.is_none())
                {
                    apply_serving(
                        &mut attempt.event,
                        &refused.by_model,
                        refused.served_model.as_deref(),
                    );
                    attempt.refusal = Some(measured(
                        Some(refused.usage),
                        Some(FinishReason::ContentFilter),
                        refused.usage_iterations.as_ref(),
                    ));
                }
            }
            Record::StepEnd(end) if end.stopped != Some(true) => {
                let message_id = self.message_ids.take(&end.run_id, end.step_id);
                if let Some(events) = self.completed.remove(&(end.run_id.clone(), end.step_id)) {
                    let last = events.len().saturating_sub(1);
                    for (index, CompletedAttempt { mut event, refusal }) in
                        events.into_iter().enumerate()
                    {
                        // Only the final completed attempt supplied the reply placed by this step.
                        if index == last {
                            event.message_id.clone_from(&message_id);
                            let entry_view =
                                message_id.as_ref().and_then(|mid| self.views.remove(mid));
                            event.view_version = event.view_version.or(entry_view);
                            if event.message_id.is_none() {
                                tracing::warn!(target: "broca.step_events",
                                    session_addr = %broca_core::session_addr(&self.bind),
                                    session_ref = %event.session_ref, run_id = %end.run_id,
                                    step_id = end.step_id,
                                    "completed step has no assistant entry id; publishing without message_id");
                            }
                        }
                        let measurement = refusal.or_else(|| {
                            // No shipping transport completes two attempts in one step without a refusal.
                            (index == last).then(|| {
                                apply_step_end(&mut event, end);
                                step_measured(end)
                            })
                        });
                        event.cache = self.cache(&event);
                        self.unsynced.push(match measurement {
                            Some(measurement) => finish(event, &measurement),
                            None => event,
                        });
                    }
                }
            }
            Record::Warmed(warmed) => {
                let Some(id) = &warmed.attempt_id else {
                    return;
                };
                let Some(facts) = warmed
                    .billing
                    .as_ref()
                    .map(broca_protocol::json::Json::parse)
                else {
                    return;
                };
                let Some(finished_at_ms) = facts.get("finished_at_ms").and_then(|v| v.as_u64())
                else {
                    return;
                };
                let Some(run) = self.runs.get(&warmed.run_id) else {
                    return;
                };
                let position = StepRef::new(
                    "broca",
                    broca_core::agent_session_ref(&self.bind),
                    &self.incarnation,
                    seq,
                );
                let Some(mut event) = (Facts {
                    position,
                    run_id: &warmed.run_id,
                    step_id: warmed.step_id,
                    attempt: 0,
                    status: "completed",
                    harness: &self.bind.harness,
                    session: &self.bind.session,
                    provider: run.billed_provider(),
                    model: &run.model.model_id,
                    started_at_ms: warmed.sent_at_ms,
                    finished_at_ms,
                    attempt_id: id,
                })
                .build() else {
                    return;
                };
                event.request_body_bytes = facts.get("request_body_bytes").and_then(|v| v.as_u64());
                event.work_class.clone_from(&run.work_class);
                event.context_limit = run.context_limit;
                event.route_decision_id.clone_from(&run.route_decision_id);
                event.account_ref.clone_from(&run.account_ref);
                event.warm_up = Some(true);
                if let Some((_, request)) = self
                    .warm_requests
                    .lock()
                    .ok()
                    .and_then(|mut pending| pending.take_if(|(attempt, _)| attempt == id))
                {
                    event.tools_digest = request.tools_digest;
                    event.system_digest = request.system_digest;
                    event.view_version = request.view_version;
                }
                event.cache = self.cache(&event);
                let measured = Measured {
                    usage: Some(warmed.usage),
                    reasoning_included_in_output: warmed.usage.reasoning_tokens.map(|_| true),
                    ..Default::default()
                };
                self.unsynced.push(finish(event, &measured));
            }
            Record::RunEnd(end) => {
                self.message_ids.forget_run(&end.run_id);
                // A message left unreported belongs to a step that never ended.
                self.views.clear();
                let keys: Vec<_> = self
                    .completed
                    .keys()
                    .filter(|(run, _)| run == &end.run_id)
                    .cloned()
                    .collect();
                for key in keys {
                    for CompletedAttempt { mut event, refusal } in
                        self.completed.remove(&key).unwrap_or_default()
                    {
                        self.unsynced.push(match refusal {
                            Some(measurement) => finish(event, &measurement),
                            None => {
                                // The attempt has no durable refusal or step end to supply usage.
                                event.terminal_status = "interrupted".into();
                                event
                            }
                        });
                    }
                }
            }
            _ => {}
        }
    }

    fn synced(&mut self, position: broca_session_store::session::AppendPosition) {
        for mut event in self.unsynced.drain(..) {
            // A warm's digests were already joined with the route that sent it, not the route
            // of the step whose wait it counts under.
            if event.warm_up != Some(true) {
                for digest in [&mut event.tools_digest, &mut event.system_digest] {
                    if let Some(rendered) = digest.as_deref() {
                        *digest = Some(served_by(rendered, &event.provider, &event.model));
                    }
                }
            }
            let Some(id) = event.attempt_id.as_ref() else {
                continue;
            };
            if !self.emitted.insert(id.clone()) {
                continue;
            }
            tracing::debug!(target: "step-events.evidence",
                storage = "store", session_ref = %event.session_ref,
                log_incarnation = %event.log_incarnation, step_seq = event.seq,
                attempt_id = %id,
                log_id = %position.log.0.iter().map(|byte| format!("{byte:02x}")).collect::<String>(),
                record_end = position.written_through, synced_through = position.synced_through,
                "step event durable handoff");
            if event.check().is_err() || self.tx.try_send(event).is_err() {
                self.dropped.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_session_store::record::{Attempt, ModelStepUsage, StepEnd};
    use serde_json::json;

    #[test]
    fn recovered_run_uses_the_folded_cache_and_window_not_the_original_setup() {
        use broca_provider::{
            spec::WireFamilyId,
            wire::{CacheClass, CachePolicy, CacheTtl, MarkerSyntax},
        };
        use broca_session_loop::parts::{MemoryParts, Parts, SharedParts};
        use broca_session_store::{
            fold::operations::Operations,
            record::{ConfigRefrozen, PartKind},
        };
        let original = json!({"family_id": WireFamilyId::AnthropicMessages, "cache": CachePolicy {
            version: 1,
            class: CacheClass::Markers {
                syntax: MarkerSyntax::AnthropicCacheControl, ttl: CacheTtl::FiveMinutes,
                max_breakpoints: 4, lookback_blocks: 20, tail: None, omit_ttl: false,
            },
        }});
        let mut parts = MemoryParts::default();
        let setup = vec![parts.put(PartKind::RenderConfig, &original).unwrap()];
        let mut start = run_start(
            broca_protocol::ModelHandle::new("anthropic", "synthetic"),
            setup,
            json!({}),
            Some(json!("auto")),
        );
        start.context_limit = Some(872_000);
        let mut operations = Operations::default();
        operations
            .apply(&Record::RunStart(Box::new(start)))
            .unwrap();
        let mut refrozen = original;
        refrozen["cache"]["ttl"] = json!("1h");
        operations
            .apply(&Record::ConfigRefrozen(ConfigRefrozen {
                run_id: "run".into(),
                ts_ms: None,
                renderer_version: 1,
                render_config: refrozen,
                context_limit: Some(500_000),
            }))
            .unwrap();
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let mut observer = Observer::new(
            BindIdentity::new("/synthetic", "host", "session"),
            [1; 16],
            1,
            tx,
            Arc::new(AtomicU64::new(0)),
            SharedParts::new(Box::new(parts)),
            Default::default(),
        );
        let run = operations.run.as_ref().unwrap();
        let start = run.start.as_ref().unwrap();
        let event = StepFinished::new(
            StepRef::new("broca", "synthetic", "incarnation", 1),
            "run",
            "1",
            std::num::NonZeroU64::new(1).unwrap(),
            "completed",
            "host",
            "session",
            "anthropic",
            "synthetic",
            100,
            200,
        );
        observer.seed_run(start, None, None);
        assert_eq!(observer.cache(&event).unwrap().ttl_ms, Some(300_000));
        assert_eq!(observer.runs["run"].context_limit, Some(872_000));
        observer.seed_run(start, run.refrozen_render.as_ref(), None);
        assert_eq!(observer.runs["run"].context_limit, Some(500_000));
        assert_eq!(
            serde_json::to_value(observer.cache(&event)).unwrap(),
            json!({"ttl_ms":3_600_000,"warming":{"on":true}})
        );
    }

    #[test]
    fn stored_model_shares_and_iteration_ttls_are_used_without_guesses() {
        let mut end = StepEnd {
            run_id: "run".into(),
            step_id: 1,
            usage: None,
            finish_reason: Some(broca_protocol::FinishReason::Stop),
            retries_used: 0,
            service_tier_used: None,
            speed_used: None,
            call_count: 0,
            hooks: None,
            budget_finalize: None,
            total_usage: None,
            stop_met: None,
            limiting_stop_met: None,
            estimated: Vec::new(),
            stopped: None,
            fallback: Some(json!({"usage_iterations":[
                {"model":"served", "cache_creation":{"ephemeral_5m_input_tokens":0, "ephemeral_1h_input_tokens":12}},
                {"model":"served", "cache_creation":{"ephemeral_1h_input_tokens":8}}
            ]}).into()),
            by_model: vec![ModelStepUsage {
                provider: "serving-provider".into(),
                model: "served".into(),
                variant: None,
                usage: serde_json::from_value(
                    json!({"input_tokens":100, "cache_write_tokens":20, "output_tokens":20, "reasoning_tokens":7}),
                )
                .unwrap(),
            }],
        };
        let mut event = Facts {
            position: StepRef::new("broca", "session_ref", "incarnation", 1),
            run_id: "run",
            step_id: 1,
            attempt: 0,
            status: "completed",
            harness: "harness",
            session: "session",
            provider: "requested-provider",
            model: "requested",
            started_at_ms: 100,
            finished_at_ms: 200,
            attempt_id: "0123456789abcdef0123456789abcdef",
        }
        .build()
        .unwrap();
        apply_step_end(&mut event, &end);
        let event = finish(event, &step_measured(&end));
        assert_eq!(event.provider, "serving-provider");
        assert_eq!(event.model, "served");
        assert_eq!(event.input_tokens, Some(100));
        assert_eq!(event.reasoning_included_in_output, Some(true));
        assert_eq!(event.cache_write_5m_tokens, Some(0));
        assert_eq!(event.cache_write_1h_tokens, Some(20));
        assert_eq!(event.provider_request_id, None);
        end.fallback = None;
        let absent = step_measured(&end);
        assert_eq!(absent.cache_write_5m_tokens, None);
        assert_eq!(absent.cache_write_1h_tokens, None);
    }

    fn vectors() -> serde_json::Value {
        serde_json::from_str(cortexkit_role_llm_runner::vectors::file("step-events.json").unwrap())
            .unwrap()
    }

    /// A run start as the run loop writes it. `config` adds members to the run's frozen choices
    /// (the observer reads `served_provider` and `work_class` there).
    fn run_start(
        model: broca_protocol::ModelHandle,
        setup: Vec<broca_session_store::record::PartRef>,
        config: serde_json::Value,
        keep_warm: Option<serde_json::Value>,
    ) -> RunStart {
        let mut choices = json!({"config": {
            "tools": [], "tool_choice": broca_protocol::ToolChoice::Auto,
            "generation": broca_protocol::GenerationConfig::default(),
            "response_format": broca_protocol::request::ResponseFormat::default(),
            "context_epoch": 0,
        }});
        choices["config"]
            .as_object_mut()
            .unwrap()
            .extend(config.as_object().cloned().unwrap_or_default());
        RunStart {
            run_id: "run".into(),
            model,
            setup,
            renderer_version: 1,
            submission_id: None,
            send_id: None,
            request_identity_digest: None,
            ts_ms: None,
            written_at_ms: None,
            session_class: None,
            retention_secs: None,
            title: None,
            context_limit: None,
            service_tier: None,
            route_decision_id: None,
            compaction_plan_version: None,
            auth_selection: None,
            run_choices: Some(choices),
            origin: None,
            principal: None,
            scope: None,
            hooks: None,
            keep_warm,
            on_restart: None,
            seeded: None,
            refusal_schedule: None,
            imported_ids: None,
            render_identity: None,
            model_follow: None,
            refuse_spend_limit: None,
            message_marks: None,
            named_speaker: None,
            kept_notice: None,
        }
    }

    /// One HTTP attempt of step 7, as the run loop records it.
    fn attempt(attempt: u32, outcome: &str, sent_at_ms: Option<u64>, ts_ms: u64) -> Box<Attempt> {
        Box::new(Attempt {
            run_id: "run".into(),
            step_id: 7,
            attempt,
            attempt_id: Some("0123456789abcdef0123456789abcdef".into()),
            outcome: outcome.into(),
            http_status: Some(200),
            request_body_len: 4096,
            request_body_sha256: broca_session_store::codec::Digest([0; 32]),
            response_body_len: 100,
            response_body_sha256: broca_session_store::codec::Digest([0; 32]),
            ts_ms,
            sent_at_ms,
            first_content_at_ms: None,
            last_content_at_ms: None,
            transport: None,
            served_account_ref: None,
            billing: None,
            telemetry: None,
            reached_cache: None,
            requested_cache_ttl_ms: None,
            tools_digest: None,
            system_digest: None,
            signed_floor: None,
            removed_reasoning: Vec::new(),
            stopped_usage: None,
            estimated: Vec::new(),
            stopped_after_start: None,
            prepaid_refusal: None,
        })
    }

    /// The step event of each attempt carries the facts that explain a cache rewrite: the
    /// routed account's reference (following an account move), whether it was a warm-up, the
    /// view its request carried, its request digests joined with the route that rendered them,
    /// and the signed floor.
    #[test]
    fn step_events_carry_the_rewrite_facts_of_their_request() {
        use broca_session_store::record::{AuthRefrozen, ViewRef};
        let routed = |account: &str| {
            json!({"credential_id": "credential-a", "account_decision": {
                "path": "routed",
                "routed_ref": cortexkit_role_llm_runner::step_events::account_ref(account, "credential-a"),
            }})
        };
        let mut start = run_start(handle("provider_a", "model_a"), Vec::new(), json!({}), None);
        start.auth_selection = Some(routed("account-a"));
        let facts = |mid: &str, view: Option<u64>| {
            let Record::EntryFacts(facts) = crate::store_media::tests::facts(3, mid.into()) else {
                unreachable!()
            };
            let mut facts = (*facts).clone();
            facts.native = true;
            facts.generated_under = view.map(|version| {
                ViewRef {
                    version,
                    checksum: "synthetic".into(),
                }
                .into()
            });
            Record::EntryFacts(Arc::new(facts))
        };
        let with_request = |mut attempt: Box<Attempt>, tools: &str| {
            attempt.tools_digest = Some(tools.into());
            attempt.system_digest = Some("system-content".into());
            attempt.signed_floor = Some("m-floor".into());
            attempt
        };
        let mut second = with_request(attempt(1, "complete", Some(30), 40), "tools-content");
        second.step_id = 8;
        second.attempt_id = Some("fedcba9876543210fedcba9876543210".into());
        let mut rig = Rig::new(Default::default(), &[]);
        rig.observer.message_ids.note(vec![
            broca_session_loop::entries::PlacedMessage {
                run_id: "run".into(),
                step_id: 7,
                mid: "m-7".into(),
            },
            broca_session_loop::entries::PlacedMessage {
                run_id: "run".into(),
                step_id: 8,
                mid: "m-8".into(),
            },
        ]);
        let sent = rig.sent(&[
            Record::RunStart(Box::new(start)),
            Record::Attempt(with_request(
                attempt(1, "complete", Some(10), 20),
                "tools-content",
            )),
            Record::StepEnd(step_end(None, None)),
            facts("m-7", Some(3)),
            Record::AuthRefrozen(AuthRefrozen {
                replaces: None,
                run_id: "run".into(),
                ts_ms: None,
                auth_selection: routed("account-b"),
            }),
            Record::Attempt(second),
            Record::StepEnd(StepEnd {
                step_id: 8,
                ..step_end(None, None)
            }),
            facts("m-8", None),
        ]);
        let [first, second] = sent.as_slice() else {
            panic!("one event per completed step: {sent:?}");
        };
        let account_refs: Vec<_> = vectors()["account_refs"].as_array().unwrap().clone();
        assert_eq!(
            first.account_ref.as_deref(),
            account_refs[0]["account_ref"].as_str(),
            "the contract's known answer for account-a/credential-a"
        );
        assert_eq!(
            second.account_ref.as_deref(),
            Some(
                cortexkit_role_llm_runner::step_events::account_ref("account-b", "credential-a")
                    .as_str()
            ),
            "a moved run's later steps name the account it moved to"
        );
        assert_eq!((first.warm_up, second.warm_up), (Some(false), Some(false)));
        assert_eq!(
            (first.view_version, second.view_version),
            (Some(3), Some(0))
        );
        assert_eq!(first.signed_floor.as_deref(), Some("m-floor"));
        // The same content on the same route digests alike; the digest is never the content's.
        assert_eq!(first.tools_digest, second.tools_digest);
        assert_eq!(first.system_digest, second.system_digest);
        assert_ne!(first.tools_digest, first.system_digest);
        assert_ne!(first.tools_digest.as_deref(), Some("tools-content"));
        for (step, event) in [(7, first), (8, second)] {
            event.check().unwrap();
            // Reader samples, serialized as the publisher serializes a step event.
            if let Some(dir) = std::env::var_os("BROCA_STEP_EVENT_SAMPLES_DIR") {
                let dir = std::path::PathBuf::from(dir);
                std::fs::create_dir_all(&dir).unwrap();
                let body = serde_json::to_vec(event).unwrap();
                std::fs::write(dir.join(format!("rewrite-facts-step-{step}.json")), body).unwrap();
            }
        }
    }

    /// A digest names the route that turned its content into bytes: the same content served
    /// by another model, or rendered under another config, digests differently.
    #[test]
    fn a_request_digest_differs_by_model_and_render_config() {
        let rendered = rendered_with("tools-content", &json!({"a": 1}));
        assert_ne!(rendered, rendered_with("tools-content", &json!({"a": 2})));
        // A new run of the session sends the same tools and system text.
        let run = |id: &str, effort: &str| {
            let config = json!({
                "a": 1, "reasoning_effort": effort,
                "claude_code_persona": {"version": "2.1.0", "prompt_id": id},
            });
            rendered_with("tools-content", &config)
        };
        assert_eq!(run("prompt-1", "high"), run("prompt-2", "low"));
        assert_ne!(
            served_by(&rendered, "provider_a", "model_a"),
            served_by(&rendered, "provider_a", "model_b")
        );
        assert_eq!(
            served_by(&rendered, "provider_a", "model_a"),
            served_by(&rendered, "provider_a", "model_a")
        );
    }

    /// The end of step 7, with `usage` and its per-iteration cache lifetimes in `fallback`.
    fn step_end(usage: Option<serde_json::Value>, fallback: Option<serde_json::Value>) -> StepEnd {
        StepEnd {
            run_id: "run".into(),
            step_id: 7,
            usage: usage.map(|usage| serde_json::from_value(usage).unwrap()),
            finish_reason: Some(broca_protocol::FinishReason::Stop),
            retries_used: 0,
            service_tier_used: None,
            speed_used: None,
            call_count: 0,
            hooks: None,
            budget_finalize: None,
            total_usage: None,
            stop_met: None,
            limiting_stop_met: None,
            estimated: Vec::new(),
            stopped: None,
            fallback: fallback.map(Into::into),
            by_model: Vec::new(),
        }
    }

    /// A session's append observer with its publisher queue, as a session open wires it.
    struct Rig {
        observer: Observer,
        rx: tokio::sync::mpsc::Receiver<StepFinished>,
        dropped: Arc<AtomicU64>,
    }

    impl Rig {
        fn new(parts: broca_session_loop::parts::MemoryParts, stops: &[(&str, &str)]) -> Self {
            let (tx, rx) = tokio::sync::mpsc::channel(16);
            let dropped = Arc::new(AtomicU64::new(0));
            let warm_stops = Arc::new(std::sync::Mutex::new(
                stops
                    .iter()
                    .map(|(run, stop)| (run.to_string(), stop.to_string()))
                    .collect(),
            ));
            let observer = Observer::new(
                BindIdentity::new("/synthetic", "host_a", "session_a"),
                [0x11; 16],
                1,
                tx,
                dropped.clone(),
                broca_session_loop::parts::SharedParts::new(Box::new(parts)),
                warm_stops,
            );
            Self {
                observer,
                rx,
                dropped,
            }
        }

        /// The events sent for `records`, appended from seq 1 in one durable append.
        fn sent(&mut self, records: &[Record]) -> Vec<StepFinished> {
            self.observer.appended(
                Appended::Records {
                    first: 1,
                    records,
                    durable: true,
                },
                broca_session_store::session::AppendPosition {
                    log: broca_session_store::codec::Id128([0; 16]),
                    written_through: 0,
                    synced_through: 0,
                    attempt_position: Default::default(),
                },
            );
            std::iter::from_fn(|| self.rx.try_recv().ok()).collect()
        }
    }

    fn handle(provider: &str, model: &str) -> broca_protocol::ModelHandle {
        broca_protocol::ModelHandle::new(provider, model)
    }

    #[test]
    fn attempt_and_refresh_step_event_bytes_ignore_credit_facts() {
        use broca_session_store::{codec::Digest, record::Warmed};

        let project = |marked| {
            let mut start = run_start(handle("provider_a", "a"), Vec::new(), json!({}), None);
            let routed_ref = cortexkit_role_llm_runner::step_events::account_ref("account", "key");
            let mut auth = json!({"credential_id":"key","account_decision":{
                "path":"routed", "routed_ref":routed_ref,
            }});
            let mut attempt = attempt(0, "complete", Some(10), 20);
            let mut warm_billing = json!({"finished_at_ms": 40, "request_body_bytes": 300});
            if marked {
                let credits = json!({"paid_credits":true, "provider_paid_credits":false});
                auth["account_decision"]["paid_credits"] = credits["paid_credits"].clone();
                attempt.billing = Some(credits.clone().into());
                warm_billing
                    .as_object_mut()
                    .unwrap()
                    .extend(credits.as_object().unwrap().clone());
            }
            start.auth_selection = Some(auth);
            let mut rig = Rig::new(Default::default(), &[]);
            let sent = rig.sent(&[
                Record::RunStart(Box::new(start)),
                Record::Attempt(attempt),
                Record::StepEnd(step_end(Some(json!({"input_tokens": 9})), None)),
                Record::Warmed(Warmed {
                    run_id: "run".into(),
                    step_id: 7,
                    trigger: Some("idle".into()),
                    request_body_sha256: Digest([0; 32]),
                    warm_body_sha256: Digest([1; 32]),
                    usage: broca_protocol::Usage {
                        input_tokens: Some(11),
                        ..Default::default()
                    },
                    served_account_ref: None,
                    sent_at_ms: 30,
                    ttl_ms: None,
                    expires_at_ms: None,
                    attempt_id: Some("fedcba9876543210fedcba9876543210".into()),
                    billing: Some(warm_billing.into()),
                    ratelimit_headers: None,
                    reached_cache: Some(true),
                    requested_cache_ttl_ms: None,
                }),
            ]);
            let [step, warm] = sent.as_slice() else {
                panic!("expected one attempt and one refresh event, got {sent:?}");
            };
            assert_eq!(step.input_tokens, Some(9));
            assert_eq!(warm.input_tokens, Some(11));
            assert_eq!(warm.request_body_bytes, Some(300));
            assert_eq!(warm.warm_up, Some(true));
            [step, warm].map(|event| serde_json::to_vec(event).unwrap())
        };
        assert_eq!(project(true), project(false));
    }

    #[test]
    fn a_stored_step_matches_the_contract_step_event_vectors() {
        for full in [false, true] {
            let vector = &vectors()[if full { "full" } else { "minimal" }];
            let started = vector["started_at_ms"].as_u64().unwrap();
            let finished = vector["finished_at_ms"].as_u64().unwrap();
            let mut start = run_start(
                handle("provider_a", "model_a"),
                Vec::new(),
                if full {
                    json!({"work_class": "future_work_class"})
                } else {
                    json!({})
                },
                None,
            );
            if full {
                start.context_limit = Some(200_000);
            }
            let end = if full {
                step_end(
                    Some(
                        json!({"input_tokens":100, "cached_input_tokens":50, "cache_write_tokens":30, "output_tokens":20, "reasoning_tokens":7}),
                    ),
                    Some(
                        json!({"usage_iterations":[{"model":"model_a", "cache_creation":{"ephemeral_5m_input_tokens":10, "ephemeral_1h_input_tokens":20}}]}),
                    ),
                )
            } else {
                StepEnd {
                    finish_reason: None,
                    ..step_end(None, None)
                }
            };
            let mut rig = Rig::new(Default::default(), &[]);
            let sent = rig.sent(&[
                Record::RunStart(Box::new(start)),
                Record::Attempt(attempt(
                    if full { 1 } else { 0 },
                    "complete",
                    Some(started),
                    finished,
                )),
                Record::StepEnd(end),
            ]);
            let [event] = sent.as_slice() else {
                panic!("one event per completed step: {sent:?}");
            };
            let mut expected = vector.clone();
            // The vectors use invented host identities; broca names itself as the runner, the
            // session by its agent reference, and the step by its attempt record's position and
            // numeric id, and always joins on the attempt's durable random identity.
            expected["runner"] = json!("broca");
            expected["run_id"] = json!("run");
            expected["session_ref"] = json!(broca_core::agent_session_ref(&BindIdentity::new(
                "/synthetic",
                "host_a",
                "session_a"
            )));
            expected["log_incarnation"] = json!("11".repeat(16));
            expected["seq"] = json!(2);
            expected["step_id"] = json!("7");
            expected["attempt_id"] = json!("0123456789abcdef0123456789abcdef");
            expected["terminal_status"] = json!("completed");
            // broca knows a step it ran isn't a warm-up, and says so.
            expected["warm_up"] = json!(false);
            if full {
                // The stored step has no assistant entry in this test, and new storage records
                // neither the provider's request id nor a physical body length.
                let expected = expected.as_object_mut().unwrap();
                expected.remove("harness_step_ref");
                expected.remove("provider_request_id");
                expected.remove("request_body_bytes");
                expected["finish_reason"] = json!("stop");
            }
            let actual = serde_json::to_value(event).unwrap();
            assert_eq!(actual, expected);
            for member in vectors()["refused_members"].as_array().unwrap() {
                for name in member.as_object().unwrap().keys() {
                    assert!(actual.get(name).is_none(), "content member {name} escaped");
                }
            }
            let decoded = cortexkit_role_llm_runner::step_events::decode_step_finished(
                "ck.account_a.live.broca.step.finished.v1",
                &serde_json::to_vec(event).unwrap(),
            )
            .unwrap();
            assert_eq!(&decoded, event);
        }
    }

    #[test]
    fn synthetic_step_cache_samples() {
        use broca_provider::{
            spec::WireFamilyId,
            wire::{CacheClass, CachePolicy, CacheTtl, MarkerSyntax},
        };
        use broca_session_loop::parts::{MemoryParts, Parts};
        use broca_session_store::record::PartKind;
        let dir = std::env::var_os("BROCA_STEP_CACHE_SAMPLES_DIR").map(std::path::PathBuf::from);
        if let Some(dir) = &dir {
            std::fs::create_dir_all(dir).unwrap();
        }
        for (name, provider, model) in [
            ("anthropic-5m-off", "anthropic", "claude-synthetic"),
            ("anthropic-1h-off", "anthropic", "claude-synthetic"),
            ("chatgpt-implicit-off", "openai-chatgpt", "gpt-synthetic"),
            ("anthropic-5m-auto-on", "anthropic", "claude-synthetic"),
            ("anthropic-5m-auto-stopped", "anthropic", "claude-synthetic"),
        ] {
            let chatgpt = provider == "openai-chatgpt";
            let ttl = if name.contains("1h") {
                CacheTtl::OneHour
            } else {
                CacheTtl::FiveMinutes
            };
            let policy = CachePolicy {
                version: 1,
                class: CacheClass::Markers {
                    syntax: MarkerSyntax::AnthropicCacheControl,
                    ttl,
                    max_breakpoints: 4,
                    lookback_blocks: 20,
                    tail: None,
                    omit_ttl: ttl == CacheTtl::FiveMinutes,
                },
            };
            let family = if chatgpt {
                WireFamilyId::OpenAiResponsesChatgpt
            } else {
                WireFamilyId::AnthropicMessages
            };
            let frozen = json!({"family_id":family, "cache":if chatgpt { serde_json::Value::Null } else { serde_json::to_value(policy).unwrap() }});
            let mut parts = MemoryParts::default();
            let setup = vec![parts.put(PartKind::RenderConfig, &frozen).unwrap()];
            let stopped = name.ends_with("stopped");
            let mut rig = Rig::new(parts, if stopped { &[("run", "budget")] } else { &[] });
            let sent = rig.sent(&[
                Record::RunStart(Box::new(run_start(
                    handle(provider, model),
                    setup,
                    json!({}),
                    Some(json!(if name.contains("auto") { "auto" } else { "off" })),
                ))),
                Record::Attempt(attempt(1, "complete", Some(1_790_000_000_000), 1_790_000_001_000)),
                Record::StepEnd(step_end(
                    Some(json!({"input_tokens":100, "cached_input_tokens":50, "cache_write_tokens":30, "output_tokens":20})),
                    None,
                )),
            ]);
            let [event] = sent.as_slice() else {
                panic!("{name}: one event per completed step: {sent:?}");
            };
            let value = serde_json::to_value(event).unwrap();
            if chatgpt {
                assert_eq!(value["cache"]["implicit"], true, "{name}");
                assert!(value["cache"].get("ttl_ms").is_none(), "{name}");
            } else {
                assert_eq!(
                    value["cache"]["ttl_ms"],
                    if ttl == CacheTtl::OneHour {
                        3_600_000
                    } else {
                        300_000
                    },
                    "{name}"
                );
            }
            assert_eq!(
                value["cache"]["warming"]["on"],
                name.contains("auto") && !stopped,
                "{name}"
            );
            assert_eq!(
                value["cache"]["warming"].get("stop_reason"),
                stopped.then_some(&json!("cost-cap")),
                "{name}"
            );
            if let Some(dir) = &dir {
                let body = serde_json::to_vec_pretty(event).unwrap();
                std::fs::write(dir.join(format!("{name}.json")), body).unwrap();
            }
        }
    }

    #[test]
    fn multi_model_cache_write_split_requires_every_model_and_exact_total() {
        let first = json!({"model":"a", "cache_creation":{"ephemeral_5m_input_tokens":10, "ephemeral_1h_input_tokens":20}});
        for (second_writes, second_split, total, expected) in [
            (7, json!({}), 37, None),
            (
                7,
                json!({"ephemeral_5m_input_tokens":3, "ephemeral_1h_input_tokens":4}),
                37,
                Some((13, 24)),
            ),
            (
                8,
                json!({"ephemeral_5m_input_tokens":3, "ephemeral_1h_input_tokens":4}),
                38,
                None,
            ),
            (7, json!({"ephemeral_5m_input_tokens":3}), 37, None),
        ] {
            let mut end = step_end(
                None,
                Some(
                    json!({"usage_iterations":[first, {"model":"b", "cache_creation":second_split}]}),
                ),
            );
            end.by_model = [("a", 30), ("b", second_writes)]
                .into_iter()
                .map(|(model, writes)| ModelStepUsage {
                    provider: "provider_a".into(),
                    model: model.into(),
                    variant: None,
                    usage: serde_json::from_value(json!({"cache_write_tokens": writes})).unwrap(),
                })
                .collect();
            let mut rig = Rig::new(Default::default(), &[]);
            let sent = rig.sent(&[
                Record::RunStart(Box::new(run_start(
                    handle("provider_a", "a"),
                    Vec::new(),
                    json!({}),
                    None,
                ))),
                Record::Attempt(attempt(0, "complete", Some(100), 200)),
                Record::StepEnd(end),
            ]);
            let [event] = sent.as_slice() else {
                panic!("one event per completed step: {sent:?}");
            };
            assert_eq!(event.cache_write_tokens, Some(total));
            assert_eq!(
                event.cache_write_5m_tokens.zip(event.cache_write_1h_tokens),
                expected
            );
            if expected.is_none() {
                let body = serde_json::to_value(event).unwrap();
                assert!(body.get("cache_write_5m_tokens").is_none());
                assert!(body.get("cache_write_1h_tokens").is_none());
            }
        }
    }

    #[test]
    fn recorded_content_intervals_and_decision_are_optional_and_checked() {
        let sent = |first: Option<u64>, last: Option<u64>, decision: Option<&str>| {
            let mut start = run_start(handle("provider_a", "model_a"), Vec::new(), json!({}), None);
            start.route_decision_id = decision.map(str::to_owned);
            let mut timed = attempt(0, "complete", Some(1_000), 1_100);
            timed.first_content_at_ms = first;
            timed.last_content_at_ms = last;
            let mut rig = Rig::new(Default::default(), &[]);
            let sent = rig.sent(&[
                Record::RunStart(Box::new(start)),
                Record::Attempt(timed),
                Record::StepEnd(step_end(None, None)),
            ]);
            let [event] = sent.as_slice() else {
                panic!("one event per completed step: {sent:?}");
            };
            serde_json::to_value(event).unwrap()
        };
        let value = sent(Some(1_020), Some(1_080), Some("frozen-caller"));
        assert_eq!(value["route_decision_id"], "frozen-caller");
        assert_eq!(value["sent_to_last_content_ms"], 80);
        assert_eq!(value["first_to_last_content_ms"], 60);
        // Unrecorded content times, and times that cannot be true (content before the send),
        // leave the intervals out rather than reporting a negative or invented span.
        for (first, last) in [(None, None), (Some(990), Some(1_080))] {
            let absent = sent(first, last, None);
            for key in [
                "route_decision_id",
                "sent_to_last_content_ms",
                "first_to_last_content_ms",
            ] {
                assert!(absent.get(key).is_none(), "{key} for {first:?}..{last:?}");
            }
        }
    }

    #[test]
    fn interrupted_attempts_have_no_invented_usage_or_new_position() {
        // A completed attempt whose step never ended: the run ended first.
        let mut rig = Rig::new(Default::default(), &[]);
        let sent = rig.sent(&[
            Record::RunStart(Box::new(run_start(
                handle("provider_a", "model_a"),
                Vec::new(),
                json!({}),
                None,
            ))),
            Record::Attempt(attempt(0, "complete", Some(100), 200)),
            Record::RunEnd(broca_session_store::record::RunEnd {
                run_id: "run".into(),
                reason: broca_protocol::caller::RunFinishReason::Interrupted,
                usage: serde_json::from_value(json!({"input_tokens": 100})).ok(),
                ts_ms: Some(300),
                retries_used: 0,
                interrupt_reason: None,
                error: None,
            }),
        ]);
        let [event] = sent.as_slice() else {
            panic!("one event for the attempt: {sent:?}");
        };
        assert_eq!(event.terminal_status, "interrupted");
        assert_eq!(event.seq, 2);
        assert_eq!(
            event.attempt_id.as_deref(),
            Some("0123456789abcdef0123456789abcdef")
        );
        assert_eq!(event.input_tokens, None);
        assert_eq!(event.finished_at_ms, 200);
        // An attempt a crash sealed in flight carries no usage either.
        let mut rig = Rig::new(Default::default(), &[]);
        let sent = rig.sent(&[
            Record::RunStart(Box::new(run_start(
                handle("provider_a", "model_a"),
                Vec::new(),
                json!({}),
                None,
            ))),
            Record::Attempt(attempt(0, "sealed_in_flight", Some(100), 200)),
            Record::StepEnd(step_end(Some(json!({"input_tokens": 100})), None)),
        ]);
        let [event] = sent.as_slice() else {
            panic!("one event for the attempt: {sent:?}");
        };
        assert_eq!(event.terminal_status, "interrupted");
        assert_eq!(event.input_tokens, None);
    }

    #[test]
    fn stopped_step_event_projects_usage_and_estimates_for_feed_readers() {
        let mut rig = Rig::new(Default::default(), &[]);
        let mut cut = attempt(0, "sealed_in_flight", Some(100), 200);
        cut.stopped_usage = Some(broca_protocol::Usage {
            input_tokens: Some(31),
            output_tokens: Some(8),
            ..Default::default()
        });
        cut.estimated = vec!["output_tokens".into()];
        cut.stopped_after_start = Some(true);
        let events = rig.sent(&[
            Record::RunStart(Box::new(run_start(
                handle("provider_a", "model_a"),
                Vec::new(),
                json!({}),
                None,
            ))),
            Record::Attempt(cut),
        ]);
        let [event] = events.as_slice() else {
            panic!("expected one event: {events:?}");
        };
        event.check().unwrap();
        let body = serde_json::to_value(event).unwrap();
        assert_eq!(body["terminal_status"], "interrupted");
        assert_eq!(body["input_tokens"], 31);
        assert_eq!(body["output_tokens"], 8);
        assert_eq!(body["estimated"], json!(["output_tokens"]));
        assert!(body.get("message_id").is_none());
        let decoded: StepFinished = serde_json::from_value(body).unwrap();
        assert_eq!(
            cortexkit_usage_steps::live_row_estimated(decoded.estimated.as_deref().unwrap()),
            ["output"]
        );
    }

    #[test]
    fn missing_identity_or_send_time_drops_the_hint_instead_of_inventing_facts() {
        let start = || {
            Record::RunStart(Box::new(run_start(
                handle("provider_a", "model_a"),
                Vec::new(),
                json!({}),
                None,
            )))
        };
        let mut anonymous = attempt(0, "failed", Some(100), 200);
        anonymous.attempt_id = None;
        let mut rig = Rig::new(Default::default(), &[]);
        assert!(rig.sent(&[start(), Record::Attempt(anonymous)]).is_empty());
        assert_eq!(rig.dropped.load(Ordering::Relaxed), 0);
        // The event needs a start time, and an attempt's completion time is not one.
        let mut rig = Rig::new(Default::default(), &[]);
        assert!(rig
            .sent(&[start(), Record::Attempt(attempt(0, "failed", None, 200))])
            .is_empty());
        assert_eq!(rig.dropped.load(Ordering::Relaxed), 1);
    }
}
