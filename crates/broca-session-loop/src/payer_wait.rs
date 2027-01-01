//! A pending payer can be checked again without retrying any paid operation.

use broca_core::ended_scope_clock::{EndedScopeClock, END_WAIT_MS};
use broca_core::payer_observation::PayerFailure;
use broca_core::Clock;
use broca_protocol::SessionScope;
use broca_session_store::session::SessionError;
use std::time::Duration;
use tokio::time::{sleep_until, timeout_at, Instant};
use tokio_util::sync::CancellationToken;

use crate::payer_confirmation::PayerPermit;
use crate::session_payer::{decide_payer, PayerDecision};
use crate::spend_limit::{BudgetPayerSource, PayerObservationSource};
use crate::Writer;

#[cfg(test)]
#[path = "payer_wait/tests.rs"]
mod tests;

const WINDOW: Duration = Duration::from_millis(END_WAIT_MS);
const QUESTION: Duration = Duration::from_secs(1);

pub enum Outcome {
    Matched(Box<PayerPermit>),
    Refused(PayerFailure),
    Interrupted,
}

pub struct Wait<'a> {
    clock: Option<&'a Clock>,
    stop: [Option<&'a CancellationToken>; 3],
    ends: Option<Deadline<'a>>,
    ended: EndedScopeClock<Deadline<'a>>,
    delay: Duration,
}

impl<'a> Wait<'a> {
    pub fn new(clock: Option<&'a Clock>, stop: [Option<&'a CancellationToken>; 3]) -> Self {
        Self {
            clock,
            stop,
            ends: None,
            ended: EndedScopeClock::default(),
            delay: Duration::from_secs(1),
        }
    }

    /// An unstarted queued run lets its actor own the wait. `after_pending` repeats a check
    /// that already failed at a spending gate; it doesn't reset the deadline or the backoff.
    pub async fn check<W: Writer>(
        &mut self,
        writer: &mut W,
        scope: &SessionScope,
        source: Option<&BudgetPayerSource>,
        (retry, mut after_pending): (bool, bool),
    ) -> Result<Outcome, SessionError> {
        loop {
            if after_pending {
                if !retry {
                    return Ok(Outcome::Refused(PayerFailure::Pending));
                }
                let limit = match self.ended.since() {
                    Some(limit) => limit,
                    None => self.ends.get_or_insert_with(|| Deadline::new(self.clock)),
                };
                tokio::select! {
                    biased;
                    () = stopped(self.stop) => return Ok(Outcome::Interrupted),
                    () = limit.wait(self.delay) => {}
                }
                if self.ended.since().is_none() && limit.left().is_zero() {
                    return Ok(Outcome::Refused(PayerFailure::Pending));
                }
                self.delay = (self.delay * 2).min(Duration::from_secs(15));
            }
            let remaining = self
                .ends
                .as_ref()
                .map_or(QUESTION, |limit| limit.left().min(QUESTION));
            if remaining.is_zero() {
                return Ok(Outcome::Refused(PayerFailure::Pending));
            }
            let deadline = Instant::now() + remaining;
            let observation = tokio::select! {
                biased;
                () = stopped(self.stop) => return Ok(Outcome::Interrupted),
                () = until_end(self.ends.as_ref()) => return Ok(Outcome::Refused(PayerFailure::Pending)),
                result = timeout_at(deadline, async {
                    Some(source?.observe(scope, deadline).await)
                }) => result.ok().flatten(),
            };
            let readiness = observation
                .as_ref()
                .and_then(|answer| answer.owner_readiness());
            // Stop can abandon an observation, but it must not drop a synchronized decision.
            match decide_payer(writer, scope, observation).await? {
                PayerDecision::Linked(permit) => {
                    self.ends = None;
                    self.ended.observe(None, || Deadline::new(self.clock));
                    self.delay = Duration::from_secs(1);
                    return Ok(Outcome::Matched(Box::new(permit)));
                }
                PayerDecision::Changed | PayerDecision::Ordinary => {
                    return Ok(Outcome::Refused(PayerFailure::Changed));
                }
                PayerDecision::ParentEnded | PayerDecision::ScopeEnded => {
                    let already_ended = self.ended.since().is_some();
                    if let Some(ended) = self.ended.observe(readiness, || Deadline::new(self.clock))
                    {
                        if !retry || ended.left().is_zero() {
                            return Ok(Outcome::Refused(PayerFailure::Ended));
                        }
                        self.ends = None;
                        if !already_ended {
                            self.delay = Duration::from_secs(1);
                        }
                    }
                    after_pending = true;
                }
                _ => {
                    if self.ended.since().is_some() {
                        self.ended.observe(None, || Deadline::new(self.clock));
                        self.delay = Duration::from_secs(1);
                    }
                    after_pending = true;
                }
            }
        }
    }
}

async fn stopped(stop: [Option<&CancellationToken>; 3]) {
    async fn trip(token: Option<&CancellationToken>) {
        match token {
            Some(token) => token.cancelled().await,
            None => std::future::pending().await,
        }
    }
    tokio::select! {
        () = trip(stop[0]) => {}
        () = trip(stop[1]) => {}
        () = trip(stop[2]) => {}
    }
}

async fn until_end(limit: Option<&Deadline<'_>>) {
    match limit {
        Some(limit) => limit.wait(limit.left()).await,
        None => std::future::pending().await,
    }
}

struct Deadline<'a> {
    real: Instant,
    clock: Option<&'a Clock>,
    ends_ms: u64,
}

impl<'a> Deadline<'a> {
    fn new(clock: Option<&'a Clock>) -> Self {
        Self {
            real: Instant::now() + WINDOW,
            clock,
            ends_ms: clock.map_or(0, |clock| clock.now_ms().saturating_add(END_WAIT_MS)),
        }
    }

    fn left(&self) -> Duration {
        let real = self.real.saturating_duration_since(Instant::now());
        self.clock.map_or(real, |clock| {
            real.min(Duration::from_millis(
                self.ends_ms.saturating_sub(clock.now_ms()),
            ))
        })
    }

    async fn wait(&self, delay: Duration) {
        let window = self.left().min(delay);
        let until = Instant::now() + window;
        let Some(clock) = self.clock else {
            return sleep_until(until).await;
        };
        let mut changes = clock.subscribe();
        let at_ms = clock
            .now_ms()
            .saturating_add(window.as_millis() as u64)
            .min(self.ends_ms);
        while clock.now_ms() < at_ms {
            tokio::select! {
                () = sleep_until(until) => return,
                _ = changes.changed() => {}
            }
        }
    }
}
