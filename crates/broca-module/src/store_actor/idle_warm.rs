//! Warming a session's prompt cache between turns and while a run is parked on held calls.
//! The latest run's frozen policy caps warming since the last real request.

use broca_core::keep_warm_wait::WarmTiming;
use broca_protocol::request::KeepWarm;
use broca_session_loop::writer::Writer as _;
use broca_session_store::record::{Record, RunStart};

fn frozen_keep_warm(start: &RunStart) -> KeepWarm {
    start
        .keep_warm
        .clone()
        .and_then(|keep_warm| serde_json::from_value(keep_warm).ok())
        .unwrap_or_default()
}

impl<B: broca_session_store::backend::SessionBackend + Send + Sync + 'static> super::StoreActor<B> {
    /// Newest first, through the last model attempt or restore. Billing does not reset warm caps.
    pub(super) async fn idle_warm_records(&self) -> Result<Vec<(u64, Record)>, String> {
        self.session
            .ledger_tail_until(|record| {
                matches!(record, Record::Attempt(_) | Record::RestoreBoundary(_))
            })
            .await
            .map_err(|error| format!("warm_history: {error:?}"))
    }

    /// Exports what the cache warms cost that were recorded after their runs were billed, since a
    /// failed insert or a crash can have left them out: those since the session last recorded a run
    /// billed, automatic and manual alike. Notes whether any is still owed.
    pub(super) async fn bill_recorded_idle_warms(&mut self) {
        let Some(billing) = &self.billing else { return };
        let records = self
            .session
            .ledger_tail_until(|record| matches!(record, Record::Billed(_)))
            .await;
        let exported = match records {
            Ok(records) => {
                billing
                    .insert_late_warms(&self.session, &self.key, &self.parts, &records)
                    .await
            }
            Err(error) => {
                tracing::warn!(target: "cache_warm", session = %broca_core::session_addr(&self.key), ?error, "could not recover warm spend facts");
                false
            }
        };
        self.late_warms_owed = !exported;
    }

    pub(super) async fn idle_warm_due(&self) -> Result<u64, String> {
        self.idle_warm_due_for(None).await
    }

    /// Scheduling need not rebuild the request. The final check before dispatch
    /// uses the request already rebuilt for the account that owns the prefix.
    pub(super) async fn idle_warm_due_for(
        &self,
        source: Option<&broca_records::record::RunConfig>,
    ) -> Result<u64, String> {
        if self.current_terminal_quarantined() || self.current_pending_terminal() {
            return Err(crate::spend_card::terminal::REFUSAL.to_owned());
        }
        if self.run.is_some() || self.stopping || self.close_when_idle {
            return Err("run_active_or_closing".into());
        }
        let operations = self.session.operations();
        if self.blocks_latest_warm() {
            return Err(super::unserved("session.warm"));
        }
        if operations.harness_freeze.is_some() {
            return Err(crate::registry::HARNESS_FROZEN.into());
        }
        // Its owner ended a released session: nothing keeps its cache.
        if operations.released_at_ms.is_some() {
            return Err("released".into());
        }
        let run = operations.run.as_ref().ok_or("no_run")?;
        let start = run.start.as_ref().ok_or("no_run_start")?;
        let held = run.paused == Some(broca_protocol::PauseReason::ToolHeld)
            && matches!(
                run.resolution(),
                broca_session_store::fold::operations::Resolution::ProviderHeld(waiting) if !waiting.is_empty()
            );
        if !held
            && (run.finished.is_none()
                || self
                    .one_shot_runs
                    .contains(&broca_protocol::RunId(run.run_id.clone())))
        {
            return Err("unfinished_or_one_shot".into());
        }
        let keep_warm = frozen_keep_warm(start);
        if !keep_warm.warms() {
            return Err("keep_warm_off".into());
        }
        if !held && !keep_warm.warms_when_idle() {
            return Err(broca_core::keep_warm::STOP_RUN_ENDED.into());
        }
        let current;
        let config = if let Some(source) = source {
            source
        } else {
            current =
                super::warm::run_config(run, start, &self.parts).map_err(|e| format!("{e:?}"))?;
            &current
        };
        let declaration = self
            .registry
            .as_ref()
            .and_then(|r| r.cache_declaration(config))
            .ok_or("cache_policy_unavailable")?;
        declaration.warm?;
        let ttl_ms = declaration
            .ttl_ms
            .filter(|ttl| *ttl > 0)
            .ok_or("cache_ttl_unavailable")?;
        let send = operations.last_cache_send.as_ref().ok_or("no_cache_send")?;
        broca_core::cache_warm::check_warm_expiry(
            Some(broca_core::CacheClockReading {
                last_sent_at_ms: send.sent_at_ms,
                ttl_ms: Some(ttl_ms),
                prefix_tokens: None,
            }),
            (self.now_ms)(),
        )
        .map_err(|_| "cache_expired")?;
        let costs = if matches!(keep_warm, KeepWarm::Auto | KeepWarm::ToolWaits) {
            let prefix = run
                .last_step_usage
                .and_then(broca_core::cache_warm::prefix_tokens)
                .ok_or("prefix_tokens_unavailable")?;
            Some(self.executor.warm_costs(config, prefix, ttl_ms)?)
        } else {
            None
        };
        // Sealed history matters too: actor eviction and log rotation must not reset the caps.
        let records = self.idle_warm_records().await?;
        let (mut spent, mut warms) = (0.0, 0_u32);
        for (_, record) in &records {
            match record {
                Record::Attempt(_) | Record::RestoreBoundary(_) => break,
                // A warm this run overtook refreshed the earlier run's request.
                Record::Warmed(warm) if warm.run_id == run.run_id => {
                    if warm.usage.cached_input_tokens == Some(0) {
                        return Err("no_cache_read".into());
                    }
                    warms = warms.saturating_add(1);
                    spent += match costs {
                        Some(_) if super::keep_warm::responses(config) => {
                            self.executor.responses_warm_cost(config, warm.usage)?
                        }
                        Some(costs) => costs.warm,
                        None => 0.0,
                    };
                }
                _ => {}
            }
        }
        let due = WarmTiming::for_ttl(ttl_ms, self.executor.warm_after_send_ms(config))
            .next_due_ms(send.sent_at_ms);
        let costs = costs.ok_or_else(|| "not priced".to_owned());
        broca_core::keep_warm::allows_warm(&keep_warm, costs, spent, warms, due)
            .map_err(|(reason, _)| reason.to_owned())?;
        Ok(due)
    }

    pub(super) fn idle_warm_outside_hours(&self) -> bool {
        let keep_warm = self
            .session
            .operations()
            .run
            .as_ref()
            .and_then(|run| run.start.as_ref())
            .map(frozen_keep_warm);
        matches!(keep_warm, Some(KeepWarm::Hours(hours)) if !hours.contains((self.now_ms)()))
    }

    pub(super) async fn arm_idle_warm(&self) {
        if self.payer_locked() || self.linked_payer() {
            if let Some(registry) = &self.registry {
                registry.stop_idle_warm(&self.key, "linked session");
            }
            return;
        }
        if self.current_terminal_quarantined() || self.current_pending_terminal() {
            return;
        }
        let Some(registry) = &self.registry else {
            return;
        };
        match self.idle_warm_due().await {
            Ok(due) => registry.arm_idle_warm(&self.key, due, (self.now_ms)()),
            Err(reason) => registry.stop_idle_warm(&self.key, &reason),
        }
    }
}
