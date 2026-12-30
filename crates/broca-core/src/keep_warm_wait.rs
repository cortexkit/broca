//! Refresh a provider's cached prompt while tools are outstanding. The tool wait owns both
//! the timer and the provider future; when the tools finish, a warm already in flight finishes
//! and records before the wait returns, and no further warm is sent.

use crate::clock::{epoch_millis, sleep_until, SleepAwareInstant};
use broca_protocol::RunId;
use broca_records::record::RunConfig;
use std::{future::Future, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy)]
pub struct WarmTiming {
    pub ttl_ms: u64,
    pub lead_ms: u64,
    pub after_send_ms: Option<u64>,
}

impl WarmTiming {
    /// Warming between turns and warming while a run waits for tools share the lead time
    /// and send interval.
    pub fn for_ttl(ttl_ms: u64, after_send_ms: Option<u64>) -> Self {
        Self {
            ttl_ms,
            lead_ms: 30_000.min(ttl_ms / 2),
            after_send_ms,
        }
    }

    pub fn next_due_ms(self, sent_at_ms: u64) -> u64 {
        sent_at_ms.saturating_add(
            self.after_send_ms
                .unwrap_or_else(|| self.ttl_ms.saturating_sub(self.lead_ms)),
        )
    }
}

pub enum WarmTick {
    Sent,
    SentWithCost {
        cost: f64,
    },
    ResponsesSent {
        usage: broca_protocol::Usage,
        cost: f64,
    },
    Skipped,
    Stop {
        reason: String,
        detail: Option<String>,
    },
    StopWithCost {
        reason: String,
        detail: Option<String>,
        cost: f64,
    },
}

/// The returned future owns the provider request. A wait whose tools finish, or whose run is
/// cancelled, while it runs awaits it to its end rather than dropping it: a request the provider
/// accepted is billed, so its record must still be written. Once a warm reports usage, queue
/// `CacheWarmed` with that warm and usage in the session store before any further await.
///
/// `C` is what the driver reads a run's frozen request from: the run loop hands it the run's
/// `RunConfig`; another run loop may hand it its own frozen admission.
#[async_trait::async_trait]
pub trait KeepWarmDriver<C: ?Sized + Sync = RunConfig>: Send + Sync {
    fn timing(&self, config: &C) -> Result<WarmTiming, String>;
    /// The cache lifetime requests under `config` ask the provider for, when they ask for one
    /// it honours. Unlike `timing`'s lifetime, which may be broca's own estimate for scheduling
    /// warms, this one can prove the cache expired. `None` when the request names none.
    fn requested_ttl_ms(&self, _config: &C) -> Option<u64> {
        None
    }
    fn last_sent_at_ms(&self) -> Option<u64>;
    fn note_attempt(&self, _attempt: &broca_protocol::ModelAttempt) {}
    /// Observe a warming stop for live reports, independently of durable usage accounting.
    fn note_stop(&self, _run_id: &RunId, _reason: &str) {}
    /// The seal a run's model calls note each request on as their transport starts sending it,
    /// for a run loop that gives its calls no seal of its own: a warm re-sends those bytes, and
    /// their send and usage date the cache. `None` when the loop's own seal already does.
    fn step_seal(&self) -> Option<crate::ShutdownSeal> {
        None
    }
    fn costs(&self, config: &C) -> Result<crate::keep_warm::WarmCosts, String>;
    /// Price a durable warm exactly as the live driver did. Responses drivers must
    /// override this with usage pricing, not the fixed output-token quote.
    fn recorded_cost(&self, config: &C, _usage: &broca_protocol::Usage) -> Result<f64, String> {
        self.costs(config).map(|costs| costs.warm)
    }
    /// Price measured usage of a failed sent attempt, never the successful-refresh estimate.
    fn failed_cost(
        &self,
        _config: &C,
        _reservation: &broca_records::record::AttemptReservation,
        _envelope: &broca_records::record::AttemptEnvelope,
        _ttl_ms: Option<u64>,
    ) -> Result<f64, String> {
        Err("reported warm usage pricing unavailable".into())
    }
    async fn warm(&self, config: &C, run_id: &RunId) -> WarmTick;
}

pub struct WarmWait<'a, C: ?Sized + Sync = RunConfig> {
    pub driver: &'a Arc<dyn KeepWarmDriver<C>>,
    pub config: &'a C,
    pub run_id: &'a RunId,
    pub cancel: Option<&'a CancellationToken>,
    /// Records whether this run already logged that prompt-cache warming is unsupported,
    /// so later tool waits do not repeat the same permanent refusal.
    pub unsupported_logged: &'a std::sync::atomic::AtomicBool,
    /// A missed refresh disables automatic warming across all tool waits in this run.
    pub warm_missed: &'a std::sync::atomic::AtomicBool,
    /// The run's warming mode, which decides when it stops (`crate::keep_warm::allows_warm`).
    pub keep_warm: &'a broca_protocol::request::KeepWarm,
    /// Warms this wait's batch already sent before a restart, which count toward `always` and
    /// `hours`'s cap as its spend counts toward `auto`'s.
    pub warms_before: u32,
}

impl<C: ?Sized + Sync> WarmWait<'_, C> {
    fn log_unsupported(&self) -> bool {
        !self
            .unsupported_logged
            .swap(true, std::sync::atomic::Ordering::Relaxed)
    }
}

fn now_ms() -> u64 {
    epoch_millis().unwrap_or_default()
}

/// When a warm that is `delay` away is due. The provider's cache ages while the computer sleeps,
/// so the wait for it counts the sleep.
fn due_after(delay: Duration) -> SleepAwareInstant {
    SleepAwareInstant::now() + delay
}

/// Whether the cache has run out by the time of day. A warm sent now would pay for writing the
/// whole prefix again. The computer may have slept during this wait or before it began.
fn cache_expired<C: ?Sized + Sync>(driver: &dyn KeepWarmDriver<C>, timing: WarmTiming) -> bool {
    driver
        .last_sent_at_ms()
        .is_some_and(|sent| sent.saturating_add(timing.ttl_ms) <= now_ms())
}

fn delay<C: ?Sized + Sync>(driver: &dyn KeepWarmDriver<C>, timing: WarmTiming) -> Option<Duration> {
    let sent = driver.last_sent_at_ms()?;
    Some(Duration::from_millis(
        timing.next_due_ms(sent).saturating_sub(now_ms()),
    ))
}

pub async fn wait_tools_with_spend<F: Future, C: ?Sized + Sync>(
    tools: F,
    warm: Option<WarmWait<'_, C>>,
    initial_spend: f64,
) -> F::Output {
    let Some(warm) = warm else {
        return tools.await;
    };
    if warm.warm_missed.load(std::sync::atomic::Ordering::Relaxed) {
        return tools.await;
    }
    let timing = match warm.driver.timing(warm.config) {
        Ok(timing) => timing,
        Err(reason) => {
            warm.driver.note_stop(warm.run_id, "unsupported");
            if warm.log_unsupported() {
                tracing::info!(target: "cache_warm", stop = "unsupported", detail = %reason, "keep_warm stopped");
            }
            return tools.await;
        }
    };
    if timing.ttl_ms == 0
        || timing.after_send_ms == Some(0)
        || (timing.after_send_ms.is_none() && timing.lead_ms >= timing.ttl_ms)
    {
        warm.driver.note_stop(warm.run_id, "unsupported");
        if warm.log_unsupported() {
            tracing::info!(target: "cache_warm", stop = "unsupported", "keep_warm has no positive scheduling interval");
        }
        return tools.await;
    }
    let Some(initial) = delay(warm.driver.as_ref(), timing) else {
        warm.driver.note_stop(warm.run_id, "unsupported");
        if warm.log_unsupported() {
            tracing::info!(target: "cache_warm", stop = "unsupported", "keep_warm has no cache clock");
        }
        return tools.await;
    };
    tokio::pin!(tools);
    let mut next = Some(due_after(initial));
    let mut tick: Option<std::pin::Pin<Box<dyn Future<Output = WarmTick> + Send + '_>>> = None;
    let mut spent = initial_spend;
    let mut warms = warm.warms_before;
    let mut tick_cost = 0.0;
    let mut stopped = false;
    loop {
        tokio::select! {
            biased;
            result = &mut tools => {
                // A warm already in flight finishes first. Its request may already have reached
                // the provider, which bills it whether or not broca reads the answer; only a warm
                // that finishes writes the record that counts it in the usage export and toward
                // the run's warm cap after a restart. This holds the run's next request back by
                // at most that one warm.
                if let Some(in_flight) = tick.take() {
                    in_flight.await;
                }
                // The wait's ordinary ends, once per tool batch: debug, so they don't bury the stops
                // that mean warming couldn't do its job (unsupported, missed, capped).
                if !stopped {
                    let reason = if warm.cancel.is_some_and(CancellationToken::is_cancelled) { "cancelled" } else { "tools_done" };
                    log_keep_warm_debug_stop(reason);
                }
                return result;
            }
            _ = async { match warm.cancel { Some(cancel) => cancel.cancelled().await, None => std::future::pending().await } }, if !stopped => {
                // A warm in flight is left to finish and record (see the tools' end above); no
                // other is sent.
                next = None;
                stopped = true;
                log_keep_warm_debug_stop("cancelled");
            }
            outcome = async { match tick.as_mut() { Some(future) => future.await, None => std::future::pending().await } } => {
                tick = None;
                match outcome {
                    WarmTick::Sent => {
                        warms += 1;
                        spent += tick_cost;
                        next = delay(warm.driver.as_ref(), timing).map(due_after);
                    }
                    WarmTick::SentWithCost { cost } => {
                        warms += 1;
                        spent += cost;
                        next = delay(warm.driver.as_ref(), timing).map(due_after);
                    }
                    WarmTick::ResponsesSent { usage, cost } => {
                        warms += 1;
                        spent += cost;
                        let missed = usage.cached_input_tokens.zip(usage.input_tokens).map(|(cached, fresh)| (cached, cached.saturating_add(fresh)));
                        if let Some((cached, total)) = missed.filter(|(cached, total)| *cached < total.saturating_sub(*cached)) {
                            warm.warm_missed.store(true, std::sync::atomic::Ordering::Relaxed);
                            warm.driver.note_stop(warm.run_id, "warm_missed");
                            stopped = true;
                            next = None;
                            log_keep_warm_missed_stop(cached, total, &warm.run_id.0, spent);
                        } else {
                            next = delay(warm.driver.as_ref(), timing).map(due_after);
                        }
                    }
                    WarmTick::Skipped => {
                        next = Some(due_after(Duration::from_millis((timing.lead_ms / 10).clamp(1, 1000))));
                    }
                    WarmTick::Stop { reason, detail } => {
                        warm.driver.note_stop(warm.run_id, &reason);
                        stopped = true;
                        next = None;
                        if reason != "unsupported" || warm.log_unsupported() {
                            log_keep_warm_stop_detail(&reason, &detail);
                        }
                    }
                    WarmTick::StopWithCost { reason, detail, cost } => {
                        warm.driver.note_stop(warm.run_id, &reason);
                        spent += cost;
                        stopped = true;
                        next = None;
                        if reason != "unsupported" || warm.log_unsupported() {
                            log_keep_warm_stop_detail_spent(&reason, &detail, spent);
                        }
                    }
                }
            }
            _ = async { match next { Some(due) => sleep_until(due).await, None => std::future::pending().await } }, if tick.is_none() && !stopped => {
                next = None;
                if cache_expired(warm.driver.as_ref(), timing) {
                    warm.driver.note_stop(warm.run_id, "unsupported");
                    stopped = true;
                    log_keep_warm_stop_detail("unsupported", &Some("cache_expired".into()));
                    continue;
                }
                let costs = warm.driver.costs(warm.config);
                match crate::keep_warm::allows_warm(warm.keep_warm, costs.clone(), spent, warms, now_ms()) {
                    Ok(()) => {
                         // Every mode keeps its spend, even when it isn't gated on price.
                        tick_cost = costs.map_or(0.0, |costs| costs.warm);
                        tick = Some(warm.driver.warm(warm.config, warm.run_id));
                    }
                    Err((reason, detail)) => {
                        warm.driver.note_stop(warm.run_id, reason);
                        stopped = true;
                        log_keep_warm_quota_stop(reason, &detail, warms);
                    }
                }
            }
        }
    }
}

fn log_keep_warm_debug_stop(stop: &str) {
    tracing::debug!(target: "cache_warm", stop = stop, "keep_warm stopped");
}

fn log_keep_warm_missed_stop(cached: u64, total: u64, run_id: &str, spent: f64) {
    tracing::info!(
        target: "cache_warm",
        stop = "warm_missed",
        cached_input_tokens = cached,
        total_input_tokens = total,
        run_id = %run_id,
        spent,
        "keep_warm stopped"
    );
}

fn log_keep_warm_stop_detail(reason: &str, detail: &Option<String>) {
    tracing::info!(target: "cache_warm", stop = %reason, detail = ?detail, "keep_warm stopped");
}

fn log_keep_warm_stop_detail_spent(reason: &str, detail: &Option<String>, spent: f64) {
    tracing::info!(target: "cache_warm", stop = %reason, detail = ?detail, spent, "keep_warm stopped");
}

fn log_keep_warm_quota_stop(reason: &str, detail: &str, warms: u32) {
    tracing::info!(target: "cache_warm", stop = reason, detail = %detail, warms, "keep_warm stopped");
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    };

    struct ChargedDriver {
        costs_called: AtomicUsize,
        warms: AtomicUsize,
        next_decision: tokio::sync::Notify,
        stops: std::sync::Mutex<Vec<String>>,
    }
    #[async_trait::async_trait]
    impl KeepWarmDriver for ChargedDriver {
        fn note_stop(&self, _: &RunId, reason: &str) {
            self.stops.lock().unwrap().push(reason.into());
            self.next_decision.notify_one();
        }
        fn timing(&self, _: &RunConfig) -> Result<WarmTiming, String> {
            Ok(WarmTiming {
                ttl_ms: 1000,
                lead_ms: 0,
                after_send_ms: Some(1),
            })
        }
        fn last_sent_at_ms(&self) -> Option<u64> {
            Some(now_ms())
        }
        fn costs(&self, _: &RunConfig) -> Result<crate::keep_warm::WarmCosts, String> {
            // No case here pays for a third warm. A wait that asks for a fourth decision has lost
            // its spend, and would go on without an end.
            if self.costs_called.fetch_add(1, Ordering::SeqCst) == 3 {
                self.next_decision.notify_one();
            }
            Ok(crate::keep_warm::WarmCosts {
                warm: 10.0,
                bust: 21.0,
            })
        }
        async fn warm(&self, _: &RunConfig, _: &RunId) -> WarmTick {
            self.warms.fetch_add(1, Ordering::SeqCst);
            // A measured failed first attempt cost four, then the successful resend cost ten.
            WarmTick::SentWithCost { cost: 14.0 }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn live_budget_counts_failed_usage_before_a_successful_resend() {
        charged_tool_wait(broca_protocol::request::KeepWarm::Auto, 0.0, 2).await;
    }

    #[tokio::test(start_paused = true)]
    async fn tool_waits_warms_and_keeps_the_auto_cost_cap() {
        let keep_warm = serde_json::from_value(serde_json::json!("tool_waits")).unwrap();
        // Seven was spent in an earlier wait; the first warm costs fourteen, reaching the cap.
        charged_tool_wait(keep_warm, 7.0, 1).await;
    }

    async fn charged_tool_wait(
        keep_warm: broca_protocol::request::KeepWarm,
        spent: f64,
        expected_warms: usize,
    ) {
        let driver = Arc::new(ChargedDriver {
            costs_called: AtomicUsize::new(0),
            warms: AtomicUsize::new(0),
            next_decision: Default::default(),
            stops: Default::default(),
        });
        let done = CancellationToken::new();
        let task = {
            let driver = driver.clone();
            let done = done.clone();
            tokio::spawn(async move {
                let driver: Arc<dyn KeepWarmDriver> = driver;
                let config = serde_json::from_value(serde_json::json!({
                    "model": broca_protocol::request::ModelHandle::new("p", "m"), "tools": [],
                    "tool_choice": broca_protocol::ToolChoice::Auto, "generation": broca_protocol::GenerationConfig::default(),
                    "response_format": broca_protocol::request::ResponseFormat::default(), "context_epoch": 0, "renderer_version": 1,
                })).unwrap();
                let unsupported = AtomicBool::new(false);
                let missed = AtomicBool::new(false);
                let run = RunId("r".into());
                wait_tools_with_spend(
                    done.cancelled(),
                    Some(WarmWait {
                        driver: &driver,
                        config: &config,
                        run_id: &run,
                        cancel: None,
                        unsupported_logged: &unsupported,
                        warm_missed: &missed,
                        keep_warm: &keep_warm,
                        warms_before: 0,
                    }),
                    spent,
                )
                .await;
            })
        };
        driver.next_decision.notified().await;
        done.cancel();
        task.await.unwrap();
        assert_eq!(*driver.stops.lock().unwrap(), ["budget"]);
        assert_eq!(
            driver.warms.load(Ordering::SeqCst),
            expected_warms,
            "warms cost fourteen each and stop at one rewrite (twenty-one)"
        );
    }

    /// A driver whose warm, once started, waits for `release` before the provider answers and
    /// its record is written.
    #[derive(Default)]
    struct HeldDriver {
        started: AtomicUsize,
        recorded: AtomicUsize,
        sending: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }
    #[async_trait::async_trait]
    impl KeepWarmDriver for HeldDriver {
        fn timing(&self, _: &RunConfig) -> Result<WarmTiming, String> {
            Ok(WarmTiming {
                ttl_ms: 1000,
                lead_ms: 0,
                after_send_ms: Some(1),
            })
        }
        fn last_sent_at_ms(&self) -> Option<u64> {
            Some(now_ms())
        }
        fn costs(&self, _: &RunConfig) -> Result<crate::keep_warm::WarmCosts, String> {
            Ok(crate::keep_warm::WarmCosts {
                warm: 1.0,
                bust: 1_000.0,
            })
        }
        async fn warm(&self, _: &RunConfig, _: &RunId) -> WarmTick {
            self.started.fetch_add(1, Ordering::SeqCst);
            self.sending.notify_one();
            self.release.notified().await;
            self.recorded.fetch_add(1, Ordering::SeqCst);
            WarmTick::Sent
        }
    }

    /// A driver of a Responses cache: thirty minutes long, warmed after twenty-five.
    struct ResponsesDriver {
        last_sent_at_ms: std::sync::Mutex<u64>,
        warms: AtomicUsize,
        stops: std::sync::Mutex<Vec<String>>,
        decided: tokio::sync::Notify,
    }
    #[async_trait::async_trait]
    impl KeepWarmDriver for ResponsesDriver {
        fn note_stop(&self, _: &RunId, reason: &str) {
            self.stops.lock().unwrap().push(reason.into());
            self.decided.notify_one();
        }
        fn timing(&self, _: &RunConfig) -> Result<WarmTiming, String> {
            Ok(WarmTiming::for_ttl(30 * 60 * 1000, Some(25 * 60 * 1000)))
        }
        fn last_sent_at_ms(&self) -> Option<u64> {
            Some(*self.last_sent_at_ms.lock().unwrap())
        }
        fn costs(&self, _: &RunConfig) -> Result<crate::keep_warm::WarmCosts, String> {
            Ok(crate::keep_warm::WarmCosts {
                warm: 1.0,
                bust: 1_000.0,
            })
        }
        async fn warm(&self, _: &RunConfig, _: &RunId) -> WarmTick {
            self.warms.fetch_add(1, Ordering::SeqCst);
            *self.last_sent_at_ms.lock().unwrap() = now_ms();
            self.decided.notify_one();
            WarmTick::Sent
        }
    }

    /// The computer sleeps while a tool is out, or after the model asked for the tool and before
    /// the wait for it began. After 26 minutes the cache is still there and the warm goes out at
    /// the wake. After a night it isn't, and nothing is sent.
    #[tokio::test(start_paused = true)]
    async fn a_warm_that_a_sleep_overtook_is_sent_only_while_the_cache_lives() {
        let watcher = tokio::spawn(crate::clock::watch_for_wakes());
        for (slept_minutes, before_the_wait, warms) in [
            (26, false, 1),
            (8 * 60, false, 0),
            (26, true, 1),
            (8 * 60, true, 0),
        ] {
            let driver = Arc::new(ResponsesDriver {
                last_sent_at_ms: now_ms().into(),
                warms: AtomicUsize::new(0),
                stops: Default::default(),
                decided: Default::default(),
            });
            let started = tokio::time::Instant::now();
            let sleep = || crate::clock::pretend_sleep(Duration::from_secs(slept_minutes * 60));
            if before_the_wait {
                sleep();
            }
            let done = CancellationToken::new();
            let task = {
                let (driver, done) = (driver.clone(), done.clone());
                tokio::spawn(async move {
                    let driver: Arc<dyn KeepWarmDriver> = driver;
                    let config = serde_json::from_value(serde_json::json!({
                        "model": broca_protocol::request::ModelHandle::new("p", "m"), "tools": [],
                        "tool_choice": broca_protocol::ToolChoice::Auto, "generation": broca_protocol::GenerationConfig::default(),
                        "response_format": broca_protocol::request::ResponseFormat::default(), "context_epoch": 0, "renderer_version": 1,
                    })).unwrap();
                    let wait = WarmWait {
                        driver: &driver,
                        config: &config,
                        run_id: &RunId("r".into()),
                        cancel: None,
                        unsupported_logged: &AtomicBool::new(false),
                        warm_missed: &AtomicBool::new(false),
                        keep_warm: &broca_protocol::request::KeepWarm::Auto,
                        warms_before: 0,
                    };
                    wait_tools_with_spend(done.cancelled(), Some(wait), 0.0).await;
                })
            };
            if !before_the_wait {
                tokio::time::sleep(Duration::from_secs(1)).await;
                sleep();
            }
            driver.decided.notified().await;
            assert!(started.elapsed() < Duration::from_secs(30));
            done.cancel();
            task.await.unwrap();
            assert_eq!(driver.warms.load(Ordering::SeqCst), warms);
            let stops: &[&str] = if warms == 0 { &["unsupported"] } else { &[] };
            assert_eq!(*driver.stops.lock().unwrap(), stops);
        }
        watcher.abort();
    }

    /// Runs a tool wait whose first warm is in flight when the run is cancelled (with `cancel`)
    /// and then its tools finish, and answers how many warms started and how many were recorded.
    async fn warm_in_flight_at_the_wait_end(cancel: bool) -> (usize, usize) {
        let driver = Arc::new(HeldDriver::default());
        let tools_done = CancellationToken::new();
        let run_cancel = CancellationToken::new();
        let task = {
            let driver = driver.clone();
            let tools_done = tools_done.clone();
            let run_cancel = run_cancel.clone();
            tokio::spawn(async move {
                let driver: Arc<dyn KeepWarmDriver> = driver;
                let config = serde_json::from_value(serde_json::json!({
                    "model": broca_protocol::request::ModelHandle::new("p", "m"), "tools": [],
                    "tool_choice": broca_protocol::ToolChoice::Auto, "generation": broca_protocol::GenerationConfig::default(),
                    "response_format": broca_protocol::request::ResponseFormat::default(), "context_epoch": 0, "renderer_version": 1,
                })).unwrap();
                let unsupported = AtomicBool::new(false);
                let missed = AtomicBool::new(false);
                let run = RunId("r".into());
                wait_tools_with_spend(
                    tools_done.cancelled(),
                    Some(WarmWait {
                        driver: &driver,
                        config: &config,
                        run_id: &run,
                        cancel: Some(&run_cancel),
                        unsupported_logged: &unsupported,
                        warm_missed: &missed,
                        keep_warm: &broca_protocol::request::KeepWarm::Auto,
                        warms_before: 0,
                    }),
                    0.0,
                )
                .await;
            })
        };
        driver.sending.notified().await;
        if cancel {
            run_cancel.cancel();
            // The provider answers the warm well before the cancelled tools finish, leaving time
            // in which another warm would be due.
            tokio::time::sleep(Duration::from_millis(10)).await;
            driver.release.notify_one();
            tokio::time::sleep(Duration::from_millis(50)).await;
            tools_done.cancel();
        } else {
            tools_done.cancel();
            driver.release.notify_one();
        }
        task.await.unwrap();
        (
            driver.started.load(Ordering::SeqCst),
            driver.recorded.load(Ordering::SeqCst),
        )
    }

    /// A warm the provider may already have accepted is billed, so its record must be written:
    /// tools that finish while it is in flight let it finish before the wait ends.
    #[tokio::test(start_paused = true)]
    async fn tools_that_finish_during_a_warm_let_it_finish_and_record() {
        assert_eq!(warm_in_flight_at_the_wait_end(false).await, (1, 1));
    }

    /// A cancel during a warm lets that warm finish and record, and sends no other.
    #[tokio::test(start_paused = true)]
    async fn a_cancel_during_a_warm_lets_it_finish_and_sends_no_other() {
        assert_eq!(warm_in_flight_at_the_wait_end(true).await, (1, 1));
    }
}
