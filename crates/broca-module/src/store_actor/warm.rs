//! `session.warm` on a session in the session store: re-send the session's next model request
//! shaped to generate nothing, keeping the provider's cached prefix alive.
//!
//! Every refusal is decided from what the actor holds before anything is sent, in this order: a
//! session frozen for a harness move, a lineage named, a running or paused run, no model step
//! yet, an exhausted account, a cache the session's frozen config can't warm, and a cache whose
//! estimated lifetime is spent. The cache's clock is the session's own: the operations fold's
//! last request that reached the cache (`last_cache_send`), a warm included.
//!
//! The request warmed is the latest run's most recent real request, rebuilt from the session's
//! records (`recorded_warm::recorded_request`) with the digest its attempt recorded: its prefix
//! is the prefix that request cached. The executor renders it with the provider it builds and
//! sends it only when the bytes have that digest, else nothing is sent. A latest run with no
//! recorded attempt is refused `warm_prefix_unavailable`.

use std::sync::Arc;

use broca_core::billing::input::WarmPayer;
use broca_records::{PaidCreditDetails, PaidCredits};
use broca_session_loop::writer::Writer as _;
use broca_session_store::record::{Record, Warmed};
use tokio::sync::oneshot;

use super::{unserved, StoreActor};
use crate::actor::WarmOutcome;
use crate::executor::{WarmBase, WarmError, WarmJob};

/// When an idle refresh that had no spending answer is tried again. Each try rebuilds the request
/// and may ask for the account's quota, and at most 30 seconds are left before the cache expires.
const SKIPPED_WARM_RETRY_MS: u64 = 5_000;

/// A refresh is billed to its run but must not consume the run's own spending reservation.
fn billing(
    reservation: Option<&broca_session_loop::spend_limit::Reservation>,
    credits: PaidCreditDetails,
    source_payer: Option<&WarmPayer>,
) -> Option<broca_protocol::json::Json> {
    let mut details = serde_json::Map::new();
    if let Some(reservation) = reservation {
        details.insert(
            "admission_id".into(),
            serde_json::json!(reservation.request_id),
        );
    }
    insert_billing_details(&mut details, credits, source_payer);
    (!details.is_empty()).then(|| serde_json::Value::Object(details).into())
}

/// A `Warmed` record without `source_payer` bills the run's current account.
/// Store the payer of the original request only when that account would be wrong.
pub(super) fn source_payer(
    source: &broca_records::record::RunConfig,
    current: &broca_records::record::RunConfig,
) -> Option<Box<WarmPayer>> {
    if source.auth_selection == current.auth_selection {
        return None;
    }
    let payer = WarmPayer::from_selection(source.auth_selection.as_ref());
    (payer != WarmPayer::from_selection(current.auth_selection.as_ref())).then(|| Box::new(payer))
}

/// A refresh may repeat an older request. If the run has a caller's routing decision, it cannot
/// use an account that Routing replaced. Re-authentication alone does not change the account.
pub(super) fn keeps_granted_warm_account(
    source: &broca_records::record::RunConfig,
    current: &broca_records::record::RunConfig,
) -> bool {
    current.route_decision_id.is_none()
        || source.route_decision_id == current.route_decision_id
            && source
                .auth_selection
                .as_ref()
                .zip(current.auth_selection.as_ref())
                .is_some_and(|(source, current)| {
                    source.resolved_credential_id == current.resolved_credential_id
                        && source.account_ref == current.account_ref
                })
}

pub(super) fn insert_billing_details(
    details: &mut serde_json::Map<String, serde_json::Value>,
    credits: PaidCreditDetails,
    source_payer: Option<&WarmPayer>,
) {
    if let Some(payer) = source_payer {
        details.insert("source_payer".into(), serde_json::json!(payer));
    }
    if let Some(estimate) = credits.paid_credits {
        details.insert(
            "paid_credits".into(),
            serde_json::Value::Bool(estimate.into()),
        );
    }
    if let Some(statement) = credits.provider_paid_credits {
        details.insert(
            "provider_paid_credits".into(),
            serde_json::Value::Bool(statement),
        );
    }
}

/// A warm whose request the executor is sending: what records it, and its caller.
pub(super) struct PendingStoreWarm {
    pub(super) idle_auto: bool,
    pub(super) held: bool,
    /// A new run started while the warm was on its way. Its end is recorded and billed like any
    /// other, and says nothing about whether the new run's cache may be warmed.
    pub(super) overtaken: bool,
    _permit: crate::keep_warm::WarmPermit,
    reply: oneshot::Sender<WarmOutcome>,
    run_id: String,
    step_id: u64,
    request_body_sha256: String,
    ttl_ms: u64,
    /// The cache lifetime the session's requests ask for, which the warm's record keeps.
    requested_ttl_ms: Option<u64>,
    paid_credits: Option<PaidCredits>,
    source_payer: Option<Box<WarmPayer>>,
    request_facts: crate::step_events::WarmRequestFacts,
    pub(super) task: tokio::task::JoinHandle<crate::executor::WarmResult>,
}

/// What a warm's completion needs, decided before it is sent.
struct Prepared {
    source_payer: Option<Box<WarmPayer>>,
    run_id: String,
    step_id: u64,
    request_body_sha256: String,
    ttl_ms: u64,
    requested_ttl_ms: Option<u64>,
    job: WarmJob,
}

impl<B: broca_session_store::backend::SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// `session.warm`: refuse it here, or start sending it on its own task, whose end comes back
    /// through [`StoreActor::finish_warm`]. A refusal sends and writes nothing.
    pub(super) async fn warm(
        &mut self,
        lineage_id: Option<String>,
        reply: oneshot::Sender<WarmOutcome>,
        idle_auto: bool,
    ) {
        if let Some(refusal) = self.payer_warm_refusal() {
            let _ = reply.send(refusal);
            return;
        }
        if self.current_terminal_quarantined() || self.current_pending_terminal() {
            let _ = reply.send(WarmOutcome::Error(
                crate::spend_card::terminal::REFUSAL.to_owned(),
            ));
            return;
        }
        if !idle_auto && self.blocks_latest_warm() {
            let _ = reply.send(WarmOutcome::Error(unserved("session.warm")));
            return;
        }
        // At most one warm per session at a time, as today: a second would only repeat the
        // first's effect and cost.
        if self.warm.is_some() {
            let _ = reply.send(WarmOutcome::Refused(broca_wire::WarmRefusal::new(
                broca_wire::WarmRefusalDetail::WarmInFlight,
            )));
            return;
        }
        if idle_auto {
            if let Err(reason) = self.idle_warm_due().await {
                if let Some(registry) = &self.registry {
                    registry.stop_idle_warm(&self.key, &reason);
                }
                let _ = reply.send(WarmOutcome::Error(reason));
                return;
            }
        } else if self.harness_frozen() {
            // A warm costs money and writes into the ledger, and both are over for a frozen chat.
            let _ = reply.send(WarmOutcome::Error(
                "session_moving: the session is frozen for a harness move".into(),
            ));
            return;
        }
        let prepared = match self.prepare_warm(lineage_id, idle_auto).await {
            Ok(prepared) => prepared,
            Err(outcome) => {
                let retired_echo = matches!(outcome.as_ref(), WarmOutcome::Refused(broca_wire::WarmRefusal {
                    detail: broca_wire::WarmRefusalDetail::WarmUnsupported { reason }, ..
                }) if reason == broca_core::provider_errors::LEGACY_ANTHROPIC_ECHO);
                if idle_auto {
                    // The stop line names only the outcome; what refused the warm is here.
                    if let (WarmOutcome::Refused(refusal), false) = (outcome.as_ref(), retired_echo)
                    {
                        tracing::info!(
                            session = %broca_core::session_addr(&self.key),
                            code = %refusal.code,
                            refusal_message = %refusal.message,
                            "idle cache warm refused",
                        )
                    }
                    if let Some(registry) = &self.registry {
                        let reason = if retired_echo {
                            broca_core::provider_errors::LEGACY_ANTHROPIC_ECHO
                        } else {
                            "warm_refused"
                        };
                        registry.stop_idle_warm(&self.key, reason);
                    }
                } else if retired_echo {
                    tracing::info!(target: "cache_warm", session = %broca_core::session_addr(&self.key), reason = broca_core::provider_errors::LEGACY_ANTHROPIC_ECHO, "cache warm skipped");
                }
                let _ = reply.send(*outcome);
                return;
            }
        };
        // A timer can come due inside the window but be handled after it closes.
        if idle_auto && self.idle_warm_outside_hours() {
            let reason = broca_core::keep_warm::STOP_OUTSIDE_HOURS;
            if let Some(registry) = &self.registry {
                registry.stop_idle_warm(&self.key, reason);
            }
            let _ = reply.send(WarmOutcome::Error(reason.into()));
            return;
        }
        let Some(permit) = self.warm_slot.acquire() else {
            let _ = reply.send(WarmOutcome::Refused(broca_wire::WarmRefusal::new(
                broca_wire::WarmRefusalDetail::WarmInFlight,
            )));
            return;
        };
        let held = idle_auto
            && self
                .paused()
                .is_some_and(|(_, reason)| reason == broca_protocol::PauseReason::ToolHeld);
        let executor = Arc::clone(&self.executor);
        let job = prepared.job;
        let paid_credits = job.paid_credits();
        let request_facts = if idle_auto {
            job.request_facts()
        } else {
            Default::default()
        };
        let task = tokio::spawn(async move {
            // A panicking executor still ends the warm, so the session can be warmed again.
            futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(executor.warm(job)))
                .await
                .unwrap_or_else(|_| {
                    Err(WarmError::Unavailable(
                        "the warm task panicked before it had a result".into(),
                    ))
                })
        });
        self.warm = Some(PendingStoreWarm {
            idle_auto,
            held,
            overtaken: false,
            _permit: permit,
            reply,
            run_id: prepared.run_id,
            step_id: prepared.step_id,
            request_body_sha256: prepared.request_body_sha256,
            ttl_ms: prepared.ttl_ms,
            requested_ttl_ms: prepared.requested_ttl_ms,
            paid_credits,
            source_payer: prepared.source_payer,
            request_facts,
            task,
        });
    }

    /// Decides every refusal, in order, and builds the request to warm. Nothing is sent or
    /// written here.
    async fn prepare_warm(
        &mut self,
        lineage_id: Option<String>,
        idle_auto: bool,
    ) -> Result<Prepared, Box<WarmOutcome>> {
        use broca_wire::WarmRefusalDetail as Refusal;
        let refuse = |detail| {
            Err(Box::new(WarmOutcome::Refused(
                broca_wire::WarmRefusal::new(detail),
            )))
        };
        let unavailable = |reason: String| warm_rebuild_failure(reason.into());
        let now_ms = (self.now_ms)();
        // Lineage ids belonged to the old log format, so a session in the session store has
        // none: a warm naming one names a history this session isn't.
        if let Some(requested) = lineage_id {
            return refuse(Refusal::LineageChanged { requested });
        }
        // A running run's in-flight request could be warmed only with the exact bytes its
        // transport sent, which a run doesn't hand the actor yet.
        if self.run.is_some() {
            return Err(Box::new(WarmOutcome::Error(unserved(
                "a warm while a run is running",
            ))));
        }
        if let Some((run_id, reason)) = self.paused() {
            if !idle_auto || reason != broca_protocol::PauseReason::ToolHeld {
                return refuse(Refusal::RunPaused {
                    run_id: run_id.0,
                    reason: reason.into(),
                });
            }
        }
        let operations = self.session.operations();
        let Some(run) = operations.run.as_ref() else {
            return refuse(Refusal::NoStepYet);
        };
        if operations.last_send_run.is_none() {
            if run.step_attempt.is_none() {
                return refuse(Refusal::NoStepYet);
            }
            if !idle_auto {
                // A restore keeps the run's attempt for history, not for sending it again.
                let records = self.idle_warm_records().await.map_err(unavailable)?;
                if matches!(records.last(), Some((_, Record::RestoreBoundary(_)))) {
                    return refuse(Refusal::NoStepYet);
                }
            }
        }
        if let Some(resets_at_ms) = account_wall(run, now_ms) {
            return refuse(Refusal::AccountWalled { resets_at_ms });
        }
        let Some(start) = run.start.as_ref() else {
            return refuse(Refusal::NoStepYet);
        };
        let error = |error: broca_session_loop::run::LoopError| {
            Box::new(WarmOutcome::Error(format!(
                "the session's latest run start: {error:?}"
            )))
        };
        let config = run_config(run, start, &self.parts).map_err(error)?;
        let scope = start
            .scope
            .clone()
            .map(serde_json::from_value)
            .transpose()
            .map_err(|_| Box::new(WarmOutcome::Error("the run's scope is unreadable".into())))?;
        let prefix_tokens = run
            .last_step_usage
            .and_then(broca_core::cache_warm::prefix_tokens);
        let rebuild = || Box::pin(self.recorded_warm_classified());
        // After a change of account, the old account may still own the cached prefix.
        // In particular, never borrow another account's exemption from expiry.
        let early_request = if run.refrozen_auth.is_some()
            || run.refrozen_render.is_some()
            || broca_core::provider_errors::legacy_anthropic_echo(&config.frozen_render_config)
        {
            Some(rebuild().await.map_err(warm_rebuild_failure)?)
        } else {
            None
        };
        let source_config = early_request
            .as_ref()
            .map_or(&config, |request| &request.config);

        // What the session's frozen config allows, before its clock is read.
        let declaration = self
            .registry
            .as_ref()
            .and_then(|registry| registry.cache_declaration(source_config));
        let (ttl_ms, requested_ttl_ms) = match &declaration {
            None => {
                return refuse(Refusal::WarmUnsupported {
                    reason: "this runner cannot read the session's cache policy".into(),
                })
            }
            Some(crate::cache::CacheDeclaration {
                warm: Err(reason), ..
            }) => {
                return refuse(Refusal::WarmUnsupported {
                    reason: reason.clone(),
                })
            }
            Some(declaration) => (declaration.ttl_ms, declaration.requested_ttl_ms),
        };
        let reading =
            operations
                .last_cache_send
                .as_ref()
                .map(|send| broca_core::CacheClockReading {
                    last_sent_at_ms: send.sent_at_ms,
                    ttl_ms,
                    prefix_tokens: None,
                });
        // As today: an expired prefix would be written again in full, which a subscription's
        // free writes allow and a metered request doesn't.
        let subscription = source_config
            .auth_selection
            .as_ref()
            .is_some_and(|auth| auth.credential_id.split(':').next() == Some("chatgpt"));
        if !subscription {
            if let Err(reason) = broca_core::cache_warm::check_warm_expiry(reading, now_ms) {
                return refuse(Refusal::CacheExpired {
                    expires_at_ms: reading.and_then(|reading| reading.expires_at_ms()),
                    reason,
                });
            }
        }

        // The session's most recent real request, rebuilt from its records with the digest its
        // attempt recorded: the executor sends it only if it renders to those bytes. A session
        // with no recorded attempt for its latest run has nothing to re-send.
        let request = match early_request {
            Some(request) => request,
            None => rebuild().await.map_err(warm_rebuild_failure)?,
        };
        if !keeps_granted_warm_account(&request.config, &config) {
            return refuse(Refusal::WarmUnsupported {
                reason: "the cached request's grant was replaced".into(),
            });
        }
        if idle_auto {
            let records = self.idle_warm_records().await.map_err(unavailable)?;
            let headers = records
                .iter()
                .find_map(|(_, record)| match record {
                    Record::Warmed(warm) => warm.ratelimit_headers.clone(),
                    Record::Attempt(attempt) => (attempt
                        .telemetry
                        .as_ref()
                        .map(broca_protocol::json::Json::parse)
                        .and_then(|t| {
                            t.get("account_observation")?
                                .get("ratelimit_headers")
                                .cloned()
                        }))
                    .map(Into::into),
                    _ => None,
                })
                .and_then(|value| serde_json::from_value(value.parse()).ok())
                .unwrap_or_default();
            if let Err(reason) = self.executor.warm_quota(&request.config, &headers).await {
                return refuse(Refusal::WarmUnsupported { reason });
            }
            // A quota query may outlast the prefix it was meant to protect.
            self.idle_warm_due_for(Some(&request.config))
                .await
                .map_err(unavailable)?;
        }
        let mut media = Some(self.run_media().await);
        let renderer = super::recorded_warm::media(&mut media).map_err(unavailable)?;
        Ok(Prepared {
            source_payer: source_payer(&request.config, &config),
            run_id: request.run_id.0.clone(),
            step_id: request.step_id.0,
            request_body_sha256: request.request_body_sha256.clone(),
            ttl_ms: ttl_ms.unwrap_or_default(),
            requested_ttl_ms,
            job: WarmJob {
                session: self.key.clone(),
                scope,
                prefix_tokens,
                config: request.config.clone(),
                base: WarmBase::RecordedMedia {
                    request: Box::new(request),
                    renderer,
                },
                attempt_hook: None,
            },
        })
    }

    /// Before the actor closes, a warm still being sent is awaited and recorded like any other:
    /// it may already have reached the provider, and once the actor is gone nothing would record
    /// or bill it, while it could still be sending after the session's lease was released.
    pub(super) async fn finish_pending_warm(&mut self) {
        enum Next {
            Warmed(Result<crate::executor::WarmResult, tokio::task::JoinError>),
            MediaBuilt(Result<super::MediaHistory, tokio::task::JoinError>),
        }
        while let Some(pending) = self.warm.as_mut() {
            // A warm of a recorded request waits for the session's media, which only this actor
            // delivers, so a media build in progress is still taken while the warm is awaited.
            let next = tokio::select! {
                result = &mut pending.task => Next::Warmed(result),
                built = super::media_built(&mut self.media_build) => Next::MediaBuilt(built),
            };
            match next {
                Next::Warmed(result) => self.finish_warm(result).await,
                Next::MediaBuilt(built) => self.media_built(built).await,
            }
        }
    }

    /// Ends the session's idle warming for `reason`, how its warm ended, unless a newer run had
    /// `overtaken` it: whether that run's cache may be warmed is decided from its own warms.
    fn stop_warming_after(&self, overtaken: bool, reason: &str) {
        if let Some(registry) = self.registry.as_ref().filter(|_| !overtaken) {
            registry.stop_idle_warm(&self.key, reason);
        }
    }

    /// The warm's task ended: record a warm the provider answered, durable before its caller
    /// hears of it, and answer the caller. The record moves the session's cache clock: the
    /// operations fold dates the cache from it.
    pub(super) async fn finish_warm(
        &mut self,
        result: Result<crate::executor::WarmResult, tokio::task::JoinError>,
    ) {
        let Some(pending) = self.warm.take() else {
            return;
        };
        let result = result.unwrap_or_else(|error| {
            Err(WarmError::Unavailable(format!(
                "the warm task ended without a result: {error}"
            )))
        });
        let (sent, reservation) = match result {
            Ok(sent) => sent,
            Err(error) => {
                if pending.idle_auto && matches!(error, WarmError::SpendingCheckSkipped(_)) {
                    if let Some(registry) = self.registry.as_ref().filter(|_| !pending.overtaken) {
                        let now = (self.now_ms)();
                        registry.arm_idle_warm(&self.key, now + SKIPPED_WARM_RETRY_MS, now);
                    }
                } else if pending.idle_auto {
                    let reason = match error {
                        WarmError::Withheld(_) => crate::registry::WARM_WITHHELD,
                        _ => "warm_failed",
                    };
                    self.stop_warming_after(pending.overtaken, reason);
                }
                let _ = pending.reply.send(crate::actor::warm_error_outcome(
                    error,
                    pending.request_body_sha256,
                ));
                return;
            }
        };
        let credit_details = PaidCreditDetails {
            paid_credits: pending.paid_credits,
            provider_paid_credits: sent.provider_paid_credits,
        };
        let expires_at_ms = sent.sent_at_ms.saturating_add(pending.ttl_ms);
        if pending.idle_auto {
            let record = match super::keep_warm::warmed(
                &broca_protocol::RunId(pending.run_id.clone()),
                pending.step_id,
                "keep_warm",
                &pending.request_body_sha256,
                &sent,
                pending.ttl_ms,
                pending.requested_ttl_ms,
            ) {
                Ok(record) => Record::Warmed(record),
                Err(error) => {
                    let _ = pending.reply.send(WarmOutcome::Error(error));
                    return;
                }
            };
            let (durable, written) = oneshot::channel();
            self.record_kept_warm(super::keep_warm::WarmRecord {
                record,
                reservation,
                credit_details,
                source_payer: pending.source_payer,
                finished_at_ms: (self.now_ms)(),
                request_body_bytes: sent.request_body_bytes,
                request_facts: pending.request_facts,
                durable,
            })
            .await;
            if let Err(error) = written
                .await
                .unwrap_or_else(|_| Err("warm writer closed".into()))
            {
                self.stop_warming_after(pending.overtaken, "record_failed");
                let _ = pending.reply.send(WarmOutcome::Error(error));
                return;
            }
            // A held run still owes its final bill, including all its warms.
            if let Some(billing) = self.billing.as_ref().filter(|_| !pending.held) {
                if let Err(error) = billing
                    .insert(&self.session, &self.key, &self.parts, &pending.run_id)
                    .await
                {
                    self.late_warms_owed = true;
                    self.stop_warming_after(pending.overtaken, "billing_failed");
                    let _ = pending.reply.send(WarmOutcome::Error(error.to_string()));
                    return;
                }
            }
            self.arm_idle_warm().await;
            let _ = pending
                .reply
                .send(WarmOutcome::Warmed(broca_wire::WarmReply {
                    request_body_sha256: pending.request_body_sha256,
                    warm_body_sha256: sent.warm_body_sha256,
                    cache_read_tokens: sent.usage.cached_input_tokens,
                    cache_write_tokens: sent.usage.cache_write_tokens,
                    input_tokens: sent.usage.input_tokens,
                    ttl_ms: pending.ttl_ms,
                    expires_at_ms,
                    expiry_basis: broca_wire::EXPIRY_BASIS_ESTIMATED.into(),
                }));
            return;
        }
        let run_id = pending.run_id.clone();
        let digest =
            |hex: &str| sha256_digest(hex).ok_or_else(|| format!("{hex} is not a SHA-256 digest"));
        let headers: std::collections::BTreeMap<String, String> =
            sent.ratelimit_headers.iter().cloned().collect();
        let record = match (
            digest(&pending.request_body_sha256),
            digest(&sent.warm_body_sha256),
        ) {
            (Ok(request_body_sha256), Ok(warm_body_sha256)) => Record::Warmed(Warmed {
                run_id: run_id.clone(),
                step_id: pending.step_id,
                trigger: None,
                request_body_sha256,
                warm_body_sha256,
                usage: sent.usage,
                served_account_ref: sent.served_account_ref.clone(),
                sent_at_ms: sent.sent_at_ms,
                ttl_ms: Some(pending.ttl_ms),
                expires_at_ms: Some(expires_at_ms),
                attempt_id: None,
                billing: billing(
                    reservation.as_ref(),
                    credit_details,
                    pending.source_payer.as_deref(),
                ),
                ratelimit_headers: ((!headers.is_empty())
                    .then(|| serde_json::to_value(&headers).expect("headers serialize")))
                .map(Into::into),
                // A warm answered without a billing envelope reached the cache
                // (`warm_reached_the_cache`).
                reached_cache: Some(true),
                requested_cache_ttl_ms: pending.requested_ttl_ms,
            }),
            (Err(error), _) | (_, Err(error)) => {
                let _ = pending.reply.send(WarmOutcome::Error(error));
                return;
            }
        };
        if let Err(error) = broca_session_loop::writer::Writer::append(
            &mut self.durable(),
            std::slice::from_ref(&record),
            true,
        )
        .await
        {
            // The provider answered (and may have charged) the warm, but without its record the
            // session's cache clock and spend don't show it, so the caller isn't told it warmed.
            tracing::warn!(
                target: "cache",
                session = %self.key.session,
                error = ?error,
                "a warm was sent but not recorded",
            );
            let _ = pending.reply.send(WarmOutcome::Error(format!(
                "the warm was sent, but its record could not be written: {error:?}"
            )));
            return;
        }
        // Every warm is exported as its own spend fact. A warm of a run that hasn't ended is
        // billed with that run when it ends; any other run was billed already, so its facts are
        // inserted again, which adds only the warm's. A failed insert is recovered before the next
        // run is recorded billed, or when the session next opens (`bill_recorded_idle_warms`).
        let run_unfinished = self
            .session
            .operations()
            .run
            .as_ref()
            .is_some_and(|run| run.run_id == run_id && run.finished.is_none());
        if let (Some(billing), false) = (&self.billing, run_unfinished) {
            if let Err(error) = billing
                .insert(&self.session, &self.key, &self.parts, &run_id)
                .await
            {
                self.late_warms_owed = true;
                tracing::warn!(
                    target: "cache_warm",
                    session = %broca_core::session_addr(&self.key),
                    %error,
                    "a recorded warm's spend fact was not exported; the next open exports it",
                );
            }
        }
        let _ = pending
            .reply
            .send(WarmOutcome::Warmed(broca_wire::WarmReply {
                request_body_sha256: pending.request_body_sha256,
                warm_body_sha256: sent.warm_body_sha256,
                cache_read_tokens: sent.usage.cached_input_tokens,
                cache_write_tokens: sent.usage.cache_write_tokens,
                input_tokens: sent.usage.input_tokens,
                ttl_ms: pending.ttl_ms,
                expires_at_ms,
                expiry_basis: broca_wire::EXPIRY_BASIS_ESTIMATED.into(),
            }));
    }
}

/// The config `run` runs under: the one its start `start` froze, with the refreezes it recorded
/// since then applied.
pub(crate) fn run_config(
    run: &broca_session_store::fold::operations::Run,
    start: &broca_session_store::record::RunStart,
    parts: &dyn broca_session_loop::parts::Parts,
) -> Result<broca_records::record::RunConfig, broca_session_loop::run::LoopError> {
    let mut config = broca_session_loop::run::run_config_of_start(start, parts)?;
    // A refreeze before the run's first provider call renders and bills under what it froze.
    if let Some(refrozen) = &run.refrozen_render {
        config.frozen_render_config = refrozen["render_config"].clone();
        if let Some(version) = refrozen["renderer_version"].as_u64() {
            config.renderer_version = version as u32;
        }
    }
    if let Some(selection) = &run.refrozen_auth {
        config.auth_selection = serde_json::from_value(selection.clone()).ok();
    }
    Ok(config)
}

/// When the latest run ended or paused on an exhausted provider account whose reset is still in
/// the future, return that reset time. A later run starts with no error. A warm that reached
/// the cache also clears it, but no warm is sent while it stands, so only a reset that has
/// passed lifts it.
fn account_wall(run: &broca_session_store::fold::operations::Run, now_ms: u64) -> Option<u64> {
    let error: broca_protocol::ProviderError =
        serde_json::from_value(run.end_error.clone()?).ok()?;
    if !error.is_account_limit_exhausted() {
        return None;
    }
    error
        .resets_at_ms
        .filter(|resets_at_ms| *resets_at_ms > now_ms)
}

/// The digest a lowercase hex SHA-256 spells.
pub(super) fn sha256_digest(hex: &str) -> Option<broca_session_store::codec::Digest> {
    if hex.len() != 64 {
        return None;
    }
    let mut bytes = [0; 32];
    for (at, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(hex.get(at * 2..at * 2 + 2)?, 16).ok()?;
    }
    Some(broca_session_store::codec::Digest(bytes))
}

fn warm_rebuild_failure(
    error: broca_session_loop::recorded_request::RebuildError,
) -> Box<WarmOutcome> {
    use broca_session_loop::recorded_request::RebuildError;
    use broca_wire::WarmRefusalDetail as Refusal;
    let refusal = match error {
        RebuildError::RetiredEcho => Refusal::WarmUnsupported {
            reason: broca_core::provider_errors::LEGACY_ANTHROPIC_ECHO.into(),
        },
        RebuildError::Unavailable(reason) => Refusal::WarmPrefixUnavailable {
            request_body_sha256: None,
            reason,
        },
    };
    Box::new(WarmOutcome::Refused(broca_wire::WarmRefusal::new(refusal)))
}
