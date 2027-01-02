//! A run's spend facts, for a session kept in the session store.
//!
//! The usage export holds the facts computed by
//! [`broca_core::billing::compute_segments_for_run`], and its readers read nothing else. That
//! builder handles segments, refreezes, refusal-fallback routing and warms billed under the run
//! whose request they re-sent. This code builds its input records
//! ([`broca_core::billing::BillingRecord`]) from the session's records and decides which are
//! handed over; the usage export writer hands them to the builder.
//!
//! For one run, the builder reads:
//! - the run's start;
//! - from there until the next run's start, the run's steps (each with its assistant message,
//!   which holds the step's usage and time), refused steps, refreezes, pauses and end, and the
//!   warms naming it;
//! - after that, only the warms naming it: a warm can follow its run's end, even another run's
//!   start, and is billed under the run whose request it re-sent;
//! - when the run never ended, the next run's start, because that start closes the run's last
//!   segment differently from the end of the records.
//!
//! No record before the run's first start changes its facts. The builder tracks every run's
//! config so that a warm is billed under the run it names, but a warm naming an earlier run
//! yields that run's facts, never this one's.
//!
//! The builder's records carry the store's seqs. The builder reads a seq only as a warm fact's
//! segment ordinal and in its fact id, and a store seq never repeats within a session, so warm
//! fact ids stay unique.

use broca_core::billing::attempt::AttemptEvidence;
use broca_core::billing::{BillingEvent, BillingRecord};
use broca_protocol::{BindIdentity, RunId, StepId};
use broca_records::PaidCreditDetails;
use broca_session_store::backend::SessionBackend;
use broca_session_store::fold::operations::{Operations, RecordedSettings};
use broca_session_store::idindex::IdKind;
use broca_session_store::record::{Assistant, Record, RunStart};
use broca_session_store::session::{Session, SessionError};
use serde_json::{Map, Value};

use crate::parts::{PartReadError, Parts};

mod repaired;

/// The builder's input records for `run_id`, built from `records`: the session's records in seq
/// order, transcript and ledger records alike, from the run's first start or earlier. `session` is the session's
/// identity, which the builder names each fact's session with.
pub fn billing_records(
    records: &[(u64, Record)],
    run_id: &str,
    session: &BindIdentity,
    parts: &dyn Parts,
) -> Result<Vec<BillingRecord>, String> {
    let first = records
        .iter()
        .position(|(_, record)| matches!(record, Record::RunStart(start) if start.run_id == run_id))
        .ok_or_else(|| format!("the session holds no start of the run {run_id}"))?;
    let records = repaired::with_step_ends(&records[first..], run_id);
    let mut input = BillingInput {
        repaired: repaired::end(&records, run_id).is_some(),
        ..BillingInput::default()
    };
    let mut records = records.iter().peekable();
    std::iter::from_fn(|| {
        let (seq, record) = records.next()?;
        let next = records.peek().map(|(seq, record)| (*seq, record));
        Some(input.read(*seq, record, next, run_id, session, parts))
    })
    .filter_map(Result::transpose)
    .collect()
}

/// Decodes the same ordered billing records for a full replay or an append observer.
#[derive(Default)]
pub struct BillingInput {
    own: bool,
    ended: bool,
    assistant: Option<Assistant>,
    accounted_cut: Option<u64>,
    settings: Option<RecordedSettings>,
    /// Whether a step of the run ended, so that its end has to know what the run used.
    stepped: bool,
    /// Whether the run's log was repaired, which can have lost any of its records.
    repaired: bool,
}

impl BillingInput {
    pub fn read(
        &mut self,
        seq: u64,
        record: &Record,
        next: Option<(u64, &Record)>,
        run_id: &str,
        session: &BindIdentity,
        parts: &dyn Parts,
    ) -> Result<Option<BillingRecord>, String> {
        let changed = self
            .settings
            .as_mut()
            .is_some_and(|timeline| timeline.observe(seq, record));
        let event = match record {
            Record::RunStart(start) if start.run_id == run_id => {
                self.own = true;
                self.ended = false;
                self.stepped = false;
                self.assistant = None;
                self.accounted_cut = None;
                self.settings = Some(RecordedSettings::new(seq, start));
                Some(run_started(start, session, parts)?)
            }
            Record::RunStart(start) => {
                let closes = self.own && !self.ended;
                self.own = false;
                self.settings = None;
                if closes {
                    Some(run_started(start, session, parts)?)
                } else {
                    None
                }
            }
            Record::Warmed(warmed) if warmed.run_id == run_id => {
                let mut billing = members(warmed.billing.as_ref())?;
                Some(BillingEvent::Warmed {
                    run_id: RunId(warmed.run_id.clone()),
                    source_payer: billing
                        .remove("source_payer")
                        .map(|payer| decode(payer, "a refresh's original payer"))
                        .transpose()?,
                    admission_id: billing
                        .remove("admission_id")
                        .map(|id| decode(id, "a warm's spending request id"))
                        .transpose()?,
                    step_id: StepId(warmed.step_id),
                    usage: warmed.usage,
                    sent_at_ms: warmed.sent_at_ms,
                    envelope: billing
                        .remove("envelope")
                        .map(|envelope| decode(envelope, "a warm's billing envelope"))
                        .transpose()?,
                    credit_details: PaidCreditDetails::from_billing(warmed.billing.as_ref()),
                    trigger: warmed.trigger.clone(),
                })
            }
            _ if !self.own => None,
            Record::Assistant(message) => {
                self.assistant = Some(message.clone());
                None
            }
            Record::StepEnd(end) if end.stopped == Some(true) => None,
            Record::Attempt(attempt) if attempt.run_id == run_id => {
                if attempt.outcome == "tool_args_trailing_garbage"
                    && (attempt.stopped_after_start == Some(true)
                        || attempt.stopped_usage.is_some())
                {
                    self.accounted_cut = Some(attempt.step_id);
                }
                attempt
                    .stopped_usage
                    .map(|usage| BillingEvent::StoppedAttempt {
                        step_id: StepId(attempt.step_id),
                        ts_ms: attempt.ts_ms,
                        usage,
                        routed_model: attempt.telemetry.as_ref().and_then(routed_model),
                    })
            }
            Record::StepEnd(end) => {
                self.stepped = true;
                let usage_owned_by_attempt =
                    self.accounted_cut.take() == Some(end.step_id) && end.usage.is_none();
                let message = self.assistant.take().filter(|message| {
                    message.run_id == end.run_id && message.step_id == end.step_id
                });
                if message.is_none() && !self.repaired {
                    return Err(format!(
                        "the step {} of the run {run_id} ended without its assistant message",
                        end.step_id
                    ));
                }
                // A repair can drop the message and keep the step's end, which has its usage too.
                let usage = match &message {
                    Some(message) => message.usage,
                    None => end.usage,
                };
                // Usage without a counter says that it is unknown.
                let usage = usage.or(self.repaired.then(Default::default));
                Some(BillingEvent::StepFinished {
                    step_id: StepId(end.step_id),
                    // The writer puts the matching assistant's facts directly after StepEnd,
                    // in the same append. Older logs may have no entry facts at this boundary.
                    reply_mid: match next {
                        Some((at, Record::EntryFacts(facts)))
                            if at == seq + 1
                                && facts.native
                                && facts.run_id.as_deref() == Some(run_id) =>
                        {
                            Some(facts.mid.clone())
                        }
                        _ => None,
                    },
                    written_at_ms: message.and_then(|message| message.written_at_ms),
                    usage: usage.ok_or_else(|| {
                        format!(
                            "the step {} of the run {run_id} records no usage",
                            end.step_id
                        )
                    })?,
                    usage_owned_by_attempt,
                    credit_details: Default::default(),
                    retries_used: end.retries_used,
                    service_tier_used: end.service_tier_used.clone(),
                    speed_used: end.speed_used.clone(),
                    fallback: Box::new(decode(
                        Value::Object(members(end.fallback.as_ref())?),
                        "a step's fallback",
                    )?),
                })
            }
            Record::StepRefused(refused) => Some(BillingEvent::StepRefused {
                step_id: StepId(refused.step_id),
                ts_ms: refused.ts_ms,
                usage: refused.usage,
                served_model: refused.served_model.clone(),
                usage_iterations: refused
                    .usage_iterations
                    .clone()
                    .map(|iterations| decode(iterations, "a refused step's usage iterations"))
                    .transpose()?,
            }),
            Record::ConfigRefrozen(refrozen) => Some(BillingEvent::ConfigRefrozen {
                renderer_version: refrozen.renderer_version,
                ts_ms: refrozen.ts_ms,
                frozen_render_config: refrozen.render_config.clone(),
            }),
            Record::AuthRefrozen(refrozen) => {
                let auth_selection: broca_records::record::AuthSelection = decode(
                    refrozen.auth_selection.clone(),
                    "a refreeze's auth selection",
                )?;
                let replacement_admission_id = refrozen.replaces.as_ref().and_then(|_| {
                    auth_selection
                        .account_decision
                        .as_ref()?
                        .admission_id
                        .clone()
                });
                Some(BillingEvent::AuthRefrozen {
                    ts_ms: refrozen.ts_ms,
                    auth_selection,
                    replacement_admission_id,
                })
            }
            Record::ModelChange(change) if changed => {
                let entry = self
                    .settings
                    .as_ref()
                    .and_then(|timeline| timeline.at(seq))
                    .expect("an applied transition recorded its settings");
                let config = crate::run::run_config_at(entry, parts)
                    .map_err(|error| format!("the run's model settings: {error:?}"))?;
                let admission_id = match &entry.model_placement {
                    Some(placement) => placement.admission_id().map(str::to_owned),
                    None => broca_core::billing::admission_id_at_start(
                        entry
                            .start
                            .queued_placement_id()
                            .map_err(|e| e.to_string())?,
                        &config,
                        &RunId(entry.start.run_id.clone()),
                    )
                    .map(str::to_owned),
                };
                Some(BillingEvent::ModelSettings {
                    config: Box::new(config),
                    admission_id,
                    ts_ms: change.at_ms,
                })
            }
            Record::Pause(pause) => Some(BillingEvent::RunPaused { ts_ms: pause.ts_ms }),
            // An older repair could end an earlier run again while this one was the latest. That
            // end says nothing about this run.
            Record::RunEnd(end) if end.run_id == run_id => {
                self.ended = true;
                // A run that ended a step and whose end recorded no usage can't be billed: its
                // facts would claim a total nobody measured. The end a repair writes names none on
                // purpose, and the attempt facts say what is unknown. A run that ended before any
                // step did, as after a no on its spending card, has no total to name.
                if end.usage.is_none() && self.stepped && !end.by_repair() {
                    return Err(format!("the end of the run {run_id} records no usage"));
                }
                Some(BillingEvent::RunFinished {
                    reason: end.reason,
                    ts_ms: end.ts_ms,
                    retries_used: end.retries_used,
                })
            }
            _ => None,
        };
        Ok(event.map(|event| BillingRecord { seq, event }))
    }
}

/// The builder's record of `start`: the run's config as the serve executor reads it from the
/// start and the setup parts it names, under the session's identity.
fn run_started(
    start: &RunStart,
    session: &BindIdentity,
    parts: &dyn Parts,
) -> Result<BillingEvent, String> {
    let queued_placement_id = start
        .queued_placement_id()
        .map_err(|error| error.to_string())?;
    let (config, _) = crate::run::run_config_members(
        start,
        crate::run::SetupParts::All,
        |part| crate::parts::value(parts, part),
        || "a carried payload is not an object".to_string(),
    )?;
    let config = Box::new(decode(Value::Object(config), "a run's config")?);
    let scope = start
        .scope
        .clone()
        .map(|scope| decode(scope, "a run's scope"))
        .transpose()?;
    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    crate::billing_evidence::usage_scope(&start.run_id, scope.as_ref());
    Ok(BillingEvent::RunStarted {
        run_id: RunId(start.run_id.clone()),
        queued_placement_id: queued_placement_id.map(str::to_owned),
        session: session.clone(),
        config,
        ts_ms: start.ts_ms,
        scope,
    })
}

/// The members of a payload a record holds as JSON text; none when it holds none.
fn members(payload: Option<&broca_protocol::json::Json>) -> Result<Map<String, Value>, String> {
    match payload.map(broca_protocol::json::Json::parse) {
        None => Ok(Map::new()),
        Some(Value::Object(object)) => Ok(object),
        Some(_) => Err("a carried payload is not an object".into()),
    }
}

/// `value` read as `T`, naming `what` it is when it doesn't read.
fn decode<T: serde::de::DeserializeOwned>(value: Value, what: &str) -> Result<T, String> {
    serde_json::from_value(value).map_err(|error| format!("{what} doesn't read: {error}"))
}

/// The session's records the builder may read for `run_id`: every record of both streams from
/// the run's first start on, sealed or in the open log. The id index finds the start. The error
/// says whether a later read can succeed.
pub async fn session_records<B: SessionBackend>(
    session: &Session<B>,
    run_id: &str,
) -> Result<Vec<(u64, Record)>, PartReadError> {
    let unread = |what: &str, error: SessionError| {
        let text = |error: String| format!("the run's records could not be {what}: {error}");
        match PartReadError::session(&error) {
            PartReadError::Damaged(error) => PartReadError::Damaged(text(error)),
            PartReadError::Transient(error) => PartReadError::Transient(text(error)),
        }
    };
    let named = session
        .find_id(IdKind::RunId, run_id)
        .await
        .map_err(|error| unread("found", error))?;
    let start = named
        .iter()
        .find(|(_, record)| matches!(record, Record::RunStart(_)))
        .map(|(seq, _)| *seq)
        .ok_or_else(|| {
            PartReadError::Damaged(format!("the session holds no start of the run {run_id}"))
        })?;
    session
        .records_from(start)
        .await
        .map_err(|error| unread("read", error))
}

/// The runs whose bill may miss a cache warm that `records`, a session's, hold: the warm was
/// recorded since the last billing or restore boundary, and its own run's bill was settled before.
/// `Billed` marks exported warms; `RestoreBoundary` retires older warms without exporting them.
/// A run that `operations` says has no settled bill yet isn't listed: its bill will hold its warms.
pub fn late_warmed_runs(
    records: &[(u64, Record)],
    operations: &Operations,
) -> std::collections::BTreeSet<String> {
    let cutoff = records
        .iter()
        .filter(|(_, record)| matches!(record, Record::Billed(_) | Record::RestoreBoundary(_)))
        .map(|(seq, _)| *seq)
        .max();
    let unsettled = |run_id: &String| {
        let latest = operations.run.as_ref();
        operations.billing_owed.contains(run_id)
            || latest.is_some_and(|run| run.finished.is_none() && run.run_id == *run_id)
    };
    records
        .iter()
        .filter(|(seq, _)| cutoff.is_none_or(|cutoff| *seq > cutoff))
        .filter_map(|(_, record)| match record {
            Record::Warmed(warm) if !unsettled(&warm.run_id) => Some(warm.run_id.clone()),
            _ => None,
        })
        .collect()
}

/// Records for `run_id`, read from `session` and rebuilt.
pub async fn run_records<B: SessionBackend>(
    session: &Session<B>,
    run_id: &str,
    bind: &BindIdentity,
    parts: &dyn Parts,
) -> Result<Vec<BillingRecord>, String> {
    let records = session_records(session, run_id).await?;
    billing_records(&records, run_id, bind, parts)
}

/// What the usage export needs to bill `run_id`: the builder's input records and the run's model
/// attempts in seq order, each with its usage fact
/// ([`broca_core::billing::attempt`]).
pub async fn run_billing_inputs<B: SessionBackend>(
    session: &Session<B>,
    run_id: &str,
    bind: &BindIdentity,
    parts: &dyn Parts,
) -> Result<(Vec<BillingRecord>, Vec<AttemptEvidence>), String> {
    let records = session_records(session, run_id).await?;
    let attempts = attempt_evidence(&records, run_id);
    Ok((billing_records(&records, run_id, bind, parts)?, attempts))
}

/// The attempt records of `run_id` among `records`, as the attempt facts read them. Of a run a
/// repair ended or took records from, also the requests whose record is lost, with their usage
/// unknown.
pub fn attempt_evidence(records: &[(u64, Record)], run_id: &str) -> Vec<AttemptEvidence> {
    let mut attempts = records
        .iter()
        .filter_map(|(seq, record)| attempt_at(*seq, record, run_id))
        .collect();
    repaired::add_lost_attempts(records, run_id, &mut attempts);
    attempts
}

pub fn attempt_at(seq: u64, record: &Record, run_id: &str) -> Option<AttemptEvidence> {
    match record {
        Record::Attempt(attempt) if attempt.run_id == run_id => Some(AttemptEvidence {
            credit_details: PaidCreditDetails::from_billing(attempt.billing.as_ref()),
            service_tiers: broca_records::record::AttemptServiceTierEvidence::from_record(
                attempt.telemetry.as_ref(),
                attempt.billing.as_ref(),
            ),
            seq,
            step_id: attempt.step_id,
            attempt: attempt.attempt,
            attempt_id: attempt.attempt_id.clone(),
            outcome: attempt.outcome.clone(),
            http_status: attempt.http_status,
            response_bytes: attempt.response_body_len,
            content_received: attempt.first_content_at_ms.is_some(),
            sent_at_ms: attempt.sent_at_ms,
            recorded_at_ms: attempt.ts_ms,
            served_account_ref: attempt.served_account_ref.clone(),
            input_transformations: attempt
                .telemetry
                .as_ref()
                .and_then(reported_input_transformations),
            routed_model: attempt.telemetry.as_ref().and_then(routed_model),
            estimated: attempt.estimated.clone(),
            stopped_usage: attempt.stopped_usage,
        }),
        _ => None,
    }
}

/// The fallback target an attempt record's telemetry names, when the request went to one.
pub fn routed_model(
    telemetry: &broca_protocol::json::Json,
) -> Option<broca_protocol::request::ModelHandle> {
    serde_json::from_value(telemetry.parse().get("routed_model")?.clone()).ok()
}

/// The provider's input-transformation report an attempt record's telemetry keeps, under the
/// names the provider's evidence gives them: `None` when the record has none, or when the
/// request didn't ask for one (`input_transformations_unmeasured`), which is unknown rather
/// than "no change".
pub(crate) fn reported_input_transformations(
    telemetry: &broca_protocol::json::Json,
) -> Option<Vec<broca_protocol::InputTransformation>> {
    #[derive(serde::Deserialize)]
    struct Report {
        #[serde(default)]
        input_transformations: Option<Vec<broca_protocol::InputTransformation>>,
        #[serde(default)]
        input_transformations_unmeasured: bool,
    }
    let report: Report = serde_json::from_str(telemetry.text()).ok()?;
    report
        .input_transformations
        .filter(|_| !report.input_transformations_unmeasured)
}

#[cfg(test)]
mod tests;
