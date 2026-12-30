//! The stop signal a session's actor gives each of its run's model steps, and the record of the
//! attempt it stops.
//!
//! A caller's cancel travels on the run's cancel token, and the run loop answers it by writing
//! a `Cancelled` terminal. A graceful stop must never produce that terminal: `Cancelled` means
//! a caller decided, and once written it cannot be told apart from one. So the actor does not
//! touch the cancel token at all. It trips THIS signal instead ([`ShutdownSeal::seal_and_wait`]),
//! which only the provider transport observes. The transport stops the attempt it has in
//! flight, hands that attempt's record back here (outcome `sealed_in_flight`), and then goes
//! quiet without ending its stream, so the run loop sees nothing and decides nothing. The actor
//! then aborts the run task, and the run that seals the stopped run
//! (`broca_session_loop::seal`) takes the handed-over record ([`ShutdownSeal::take_handed_over`])
//! and appends it ahead of the run's restart pause or `Interrupted` close-out.
//!
//! Only a graceful stop records the cut attempt this way. A crash leaves no record of it:
//! covering a crash would need a durable write before every send.
//!
//! The same seal also carries each send of the run for cache warms (`note_sent`, `note_usage`,
//! `last_sent` and the session's cache clock); a run whose cache nothing warms has a seal that
//! keeps no request ([`ShutdownSeal::stop_only`]). Every method is cheap and synchronous except
//! [`ShutdownSeal::seal_and_wait`], whose wait is bounded by its caller. A provider that never
//! uses this signal (every in-process provider) never reports an attempt in flight, so sealing
//! it costs nothing.
//!
//! The run itself uses the seal too, while its step waits for a network with nothing sent: a
//! restart then takes the step back ([`ShutdownSeal::take_back_unsent`]) instead of waiting for
//! it, and the run sends it again afterwards.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use broca_protocol::{ModelAttempt, ModelHandle, StepId};

use crate::cache_warm::{CacheClock, SentRequest, SentRequestFacts};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poison| poison.into_inner())
}

/// One run's shutdown stop signal. Clones share state: the actor keeps one, and the run's
/// provider transport gets another through [`crate::RunControl::shutdown_seal`] with each model
/// step.
#[derive(Clone, Default)]
pub struct ShutdownSeal {
    inner: Arc<Inner>,
    routed_model: Option<ModelHandle>,
    request_facts: Option<Arc<SentRequestFacts>>,
    waits_out_outages: bool,
}

#[derive(Default)]
struct Inner {
    /// Tripped once by the actor. Separate from the state below only so the transport can
    /// `select!` on it.
    tripped: CancellationToken,
    state: Mutex<State>,
    /// Woken whenever the in-flight attempt ends or its record is handed over, which the
    /// actor's bounded wait in [`ShutdownSeal::seal_and_wait`] listens for.
    changed: Notify,
    /// The most recent request this run's transport started sending, kept so a cache warm
    /// during the run re-sends exactly those bytes. Separate from `state` so reading it never
    /// waits on the seal.
    last_sent: Mutex<Option<SentRequest>>,
    /// A `client`-mode episode's latest send to its own model, held until its answer is accepted:
    /// only then does it become `last_sent`, so a refused request is never what a warm re-sends.
    staged: Mutex<Option<SentRequest>>,
    /// The step the run's latest attempt belongs to, and where it went: the step a warm during
    /// its tool wait counts under.
    current_step: Mutex<Option<(StepId, crate::refusal_fallback::StepRoute)>>,
    /// The session's cache clock, which every send of this run moves.
    cache_clock: Option<CacheClock>,
    /// Nothing warms this run's cache, so the two slots for sent requests stay empty.
    stop_only: bool,
}

#[derive(Default)]
struct State {
    sealed: bool,
    in_flight: bool,
    /// The step whose model call the run made last, and whether an attempt of it started.
    called: Option<(StepId, bool)>,
    /// The step waits for a network, with no request out.
    waits_unsent: bool,
    /// The run took such a step back, so none of its attempts may start any more.
    taken_back: bool,
    /// Set when the actor's wait ran out: a record handed over afterwards is dropped, so the
    /// stopped run's seal writes nothing for an attempt the actor stopped waiting for.
    gave_up: bool,
    handed_over: Option<SealedAttempt>,
}

/// The record of the attempt that was in flight when the seal stopped it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SealedAttempt {
    /// The step the attempt belongs to.
    pub step_id: StepId,
    /// The attempt record, with outcome `sealed_in_flight`.
    pub attempt: ModelAttempt,
    /// The catalog handle the transport rendered against, if it went to a fallback.
    pub routed_model: Option<ModelHandle>,
    /// Live diagnostics from this transport's call, not part of the attempt record.
    pub request_facts: Option<Arc<SentRequestFacts>>,
}

impl ShutdownSeal {
    /// A seal whose run's sends also move the session's cache clock.
    pub fn with_cache_clock(cache_clock: CacheClock) -> Self {
        Self {
            inner: Arc::new(Inner {
                cache_clock: Some(cache_clock),
                ..Inner::default()
            }),
            routed_model: None,
            request_facts: None,
            waits_out_outages: false,
        }
    }

    /// A seal for a run whose cache nothing keeps warm. It stops and hands over attempts like any
    /// other, but keeps none of the requests sent under it: only a warm sends one again, and a
    /// request's body, tens of megabytes in a chat with images, would otherwise stay in memory
    /// while the run waits for its tools.
    pub fn stop_only() -> Self {
        Self {
            inner: Arc::new(Inner {
                stop_only: true,
                ..Inner::default()
            }),
            ..Self::default()
        }
    }

    /// The run's steps may wait for a network for as long as there is none. Without this a step
    /// gives up after the time a request that can't connect is tried for: the caller of a
    /// one-shot run waits in a call with a deadline of its own.
    pub fn waiting_out_outages(mut self) -> Self {
        self.waits_out_outages = true;
        self
    }

    /// Transport side: whether a step waits for as long as there is no network.
    pub fn waits_out_outages(&self) -> bool {
        self.waits_out_outages
    }

    /// Keep sharing the run's stop signal, but label attempts handed over through this
    /// transport's handle with its selected fallback, if any.
    pub fn with_routed_model(mut self, routed_model: Option<ModelHandle>) -> Self {
        self.routed_model = routed_model;
        self
    }

    /// Label the per-call transport handle, so staging or sending its bytes keeps the facts of
    /// that call even if another step later changes the request or the applied view.
    pub fn with_request_facts(mut self, facts: Arc<SentRequestFacts>) -> Self {
        self.request_facts = Some(facts);
        self
    }

    /// Transport side: an attempt started sending `request`. A provider whose cache lives
    /// `cache_ttl_ms` restarts that lifetime now.
    pub fn note_sent(&self, mut request: SentRequest, cache_ttl_ms: Option<u64>) {
        request.facts.clone_from(&self.request_facts);
        if let Some(clock) = &self.inner.cache_clock {
            clock.note_sent(request.sent_at_ms, cache_ttl_ms);
        }
        if self.inner.stop_only {
            return;
        }
        *self
            .inner
            .last_sent
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = Some(request);
    }

    /// Transport side: like [`Self::note_sent`], but with `staged` the request waits in a
    /// staging slot until [`Self::accept_staged`] confirms its answer was accepted; the cache
    /// clock moves at once either way, since the send reached the cache.
    pub fn note_or_stage_sent(
        &self,
        mut request: SentRequest,
        cache_ttl_ms: Option<u64>,
        staged: bool,
    ) {
        if !staged {
            return self.note_sent(request, cache_ttl_ms);
        }
        if let Some(clock) = &self.inner.cache_clock {
            clock.note_sent(request.sent_at_ms, cache_ttl_ms);
        }
        if self.inner.stop_only {
            return;
        }
        request.facts.clone_from(&self.request_facts);
        *lock(&self.inner.staged) = Some(request);
    }

    /// Run side: step `step_id`'s answer to its staged send was accepted (not refused), so that
    /// send becomes what a warm re-sends. A staged send of another step stays staged.
    pub fn accept_staged(&self, step_id: StepId) {
        let mut staged = lock(&self.inner.staged);
        if staged.as_ref().is_some_and(|sent| sent.step_id == step_id) {
            *lock(&self.inner.last_sent) = staged.take();
        }
    }

    /// Run side: the staged send was refused, so it never becomes what a warm re-sends.
    pub fn drop_staged(&self) {
        *lock(&self.inner.staged) = None;
    }

    /// Transport side: an attempt of step `step_id`, sent to `route`, is starting.
    pub fn note_step(&self, step_id: StepId, route: crate::refusal_fallback::StepRoute) {
        *lock(&self.inner.current_step) = Some((step_id, route));
    }

    /// The step the run's latest attempt belongs to, and where it went.
    pub fn current_step(&self) -> Option<(StepId, crate::refusal_fallback::StepRoute)> {
        *lock(&self.inner.current_step)
    }

    /// Label the matching send with its response's input occupancy. A warm sent later keeps
    /// its own usage even when the real step's response arrives afterwards.
    pub fn note_usage(&self, step_id: StepId, usage: broca_protocol::Usage) {
        if let (Some(clock), Some(sent)) = (&self.inner.cache_clock, self.last_sent()) {
            if sent.step_id == step_id {
                clock.note_usage(sent.sent_at_ms, usage);
            }
        }
    }

    /// The most recent request this run's transport started sending, if any.
    pub fn last_sent(&self) -> Option<SentRequest> {
        self.inner
            .last_sent
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone()
    }

    /// The bytes of the request bodies this seal keeps for a warm: the last one sent and, beside
    /// it, one whose answer isn't accepted yet. A body both slots name counts once.
    pub fn kept_request_bytes(&self) -> usize {
        // Read one slot at a time: `accept_staged` holds the staging slot while it takes the other.
        let staged = lock(&self.inner.staged).clone();
        let last = self.last_sent();
        match (&last, &staged) {
            (Some(last), Some(staged)) if std::ptr::eq(last.bytes(), staged.bytes()) => {
                last.bytes().len()
            }
            _ => [&last, &staged]
                .into_iter()
                .flatten()
                .map(|sent| sent.bytes().len())
                .sum(),
        }
    }

    /// Transport side: an HTTP attempt is about to start. Returns false once the seal has
    /// tripped or the run took the step back, in which case the attempt must not start. Checked under the same lock the seal
    /// trips under, so an attempt either starts before the seal looks (and the seal waits for
    /// its record) or never starts.
    pub fn begin_attempt(&self) -> bool {
        let mut state = self.inner.state.lock().unwrap();
        if state.sealed || state.taken_back {
            return false;
        }
        state.in_flight = true;
        if let Some((_, attempted)) = &mut state.called {
            *attempted = true;
        }
        true
    }

    /// Run side: the run is about to make a model call of step `step_id`. A step can take several.
    pub fn calling(&self, step_id: StepId) {
        let mut state = lock(&self.inner.state);
        if state.called.is_none_or(|(called, _)| called != step_id) {
            state.called = Some((step_id, false));
        }
    }

    /// Seal side: whether an attempt of step `step_id` started, so its request may have gone out
    /// even if no record of the attempt was handed over.
    pub fn attempted(&self, step_id: StepId) -> bool {
        lock(&self.inner.state).called == Some((step_id, true))
    }

    /// Transport side: the step starts or stops waiting for a network. Everything the run needs
    /// of the step's earlier attempts must be in its hands when the wait starts.
    pub fn set_waits_unsent(&self, waits: bool) {
        lock(&self.inner.state).waits_unsent = waits;
        self.inner.changed.notify_waiters();
    }

    /// Run side: resolves once the step waits for a network, having taken the step back: none of
    /// its attempts starts afterwards. Decided under the lock [`Self::begin_attempt`] takes, so
    /// a step whose network comes back at the same moment is either taken back unsent or goes
    /// on. Dropped before it resolves, it changed nothing.
    pub async fn take_back_unsent(&self) {
        loop {
            // Registered before the state is read, so a wait that starts in between is seen.
            let changed = self.inner.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let mut state = lock(&self.inner.state);
                if state.waits_unsent {
                    state.taken_back = true;
                    return;
                }
            }
            changed.await;
        }
    }

    /// Transport side: the attempt that [`Self::begin_attempt`] started ended on its own, and
    /// its record went to the run loop the ordinary way. Nothing is handed over for it.
    pub fn end_attempt(&self) {
        self.inner.state.lock().unwrap().in_flight = false;
        self.inner.changed.notify_waiters();
    }

    /// Transport side: resolves once the seal has tripped.
    pub async fn tripped(&self) {
        self.inner.tripped.cancelled().await
    }

    /// Transport side: the seal stopped the in-flight attempt; hand over its record. The
    /// attempt is no longer in flight afterwards. A record handed over after the actor stopped
    /// waiting is dropped: the stopped run is already being sealed without it.
    pub fn hand_over(&self, step_id: StepId, attempt: ModelAttempt) {
        let mut state = self.inner.state.lock().unwrap();
        state.in_flight = false;
        if !state.gave_up {
            state.handed_over = Some(SealedAttempt {
                step_id,
                attempt,
                routed_model: self.routed_model.clone(),
                request_facts: self.request_facts.clone(),
            });
        }
        drop(state);
        self.inner.changed.notify_waiters();
    }

    /// Actor side: trip the signal, then wait at most `bound` for the in-flight attempt's
    /// record. Returns false at once when no attempt was in flight, and false after `bound` when
    /// the transport never handed one over; a record it hands over later is dropped. Returns
    /// true when a record was handed over, which [`Self::take_handed_over`] then gives out.
    ///
    /// THE CALLER MUST THEN ABORT THE RUN TASK. Once tripped, the transport keeps its stream
    /// open and silent on purpose, so the run loop can't pick a terminal of its own; nothing
    /// else ever wakes it. Tripping this without aborting the run leaves that run parked
    /// forever.
    pub async fn seal_and_wait(&self, bound: Duration) -> bool {
        self.inner.state.lock().unwrap().sealed = true;
        self.inner.tripped.cancel();
        let deadline = tokio::time::Instant::now() + bound;
        loop {
            // Register for the wakeup BEFORE reading the state, so a hand-over that lands
            // between the read and the wait is not missed.
            let changed = self.inner.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let mut state = self.inner.state.lock().unwrap();
                if state.handed_over.is_some() {
                    return true;
                }
                if !state.in_flight {
                    return false;
                }
                if tokio::time::Instant::now() >= deadline {
                    state.gave_up = true;
                    return false;
                }
            }
            // The deadline is checked under the lock above, so a hand-over racing the timeout
            // either lands before it is checked and counts, or after `gave_up` and is dropped.
            let _ = tokio::time::timeout_at(deadline, changed).await;
        }
    }

    /// Seal side: the record the transport handed over within the actor's wait, taken once.
    pub fn take_handed_over(&self) -> Option<SealedAttempt> {
        self.inner.state.lock().unwrap().handed_over.take()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_protocol::AttemptOutcome;

    /// Only a transport that started an attempt marks its step, and the mark stays with that step.
    #[test]
    fn an_attempt_marks_the_step_whose_call_started_it() {
        let seal = ShutdownSeal::default();
        seal.calling(StepId(1));
        assert!(!seal.attempted(StepId(1)));
        assert!(seal.begin_attempt());
        seal.end_attempt();
        seal.calling(StepId(1));
        assert!(seal.attempted(StepId(1)), "a second call of the step");
        assert!(!seal.attempted(StepId(2)));
        seal.calling(StepId(2));
        assert!(!seal.attempted(StepId(2)));
    }

    fn attempt() -> ModelAttempt {
        ModelAttempt {
            content_progress: Default::default(),
            attempt: 0,
            request_body_len: 1,
            request_body_sha256: "aa".into(),
            http_status: Some(200),
            content_type: None,
            response_body_len: 0,
            response_body_sha256: "bb".into(),
            response_body_cap: None,
            outcome: AttemptOutcome::SealedInFlight,
            ts_ms: 0,
            sent_at_ms: None,
            transport: None,
            websocket_request: None,
            cache_evidence: None,
            websocket_close_code: None,
            input_transformations: None,
            input_transformations_unmeasured: false,
            credential_refresh: None,
            served_account_ref: None,
            stopped_usage: None,
            account_observation: Default::default(),
            tier_observation: None,
        }
    }

    /// With nothing in flight the wait returns at once, and no attempt starts afterwards.
    #[tokio::test]
    async fn nothing_in_flight_returns_at_once_and_blocks_later_attempts() {
        let seal = ShutdownSeal::default();
        assert_eq!(
            futures::poll!(Box::pin(seal.seal_and_wait(Duration::from_secs(5)))),
            std::task::Poll::Ready(false)
        );
        assert!(!seal.begin_attempt(), "no attempt may start after the seal");
        assert_eq!(seal.take_handed_over(), None);
    }

    /// The attempt in flight when the seal trips hands its record over, and the wait returns
    /// with it; it is taken once.
    #[tokio::test]
    async fn the_attempt_in_flight_hands_its_record_over() {
        let seal = ShutdownSeal::default();
        assert!(seal.begin_attempt());
        let transport = seal.clone();
        tokio::spawn(async move {
            transport.tripped().await;
            transport.hand_over(StepId(3), attempt());
        });
        assert!(seal.seal_and_wait(Duration::from_secs(10)).await);
        let sealed = seal.take_handed_over().expect("the record was handed over");
        assert_eq!(sealed.step_id, StepId(3));
        assert_eq!(sealed.attempt, attempt());
        assert_eq!(seal.take_handed_over(), None);
    }

    /// A step that waits for a network can be taken back, and then none of its attempts starts; a
    /// step with an attempt out can't.
    #[tokio::test]
    async fn only_a_step_that_waits_unsent_is_taken_back() {
        let seal = ShutdownSeal::default();
        assert!(seal.begin_attempt());
        let run = seal.clone();
        let taken = run.take_back_unsent();
        tokio::pin!(taken);
        assert!(futures::poll!(&mut taken).is_pending());
        seal.end_attempt();
        seal.set_waits_unsent(true);
        seal.set_waits_unsent(false);
        assert!(futures::poll!(&mut taken).is_pending());
        assert!(seal.begin_attempt(), "the step went on");
        seal.end_attempt();
        seal.set_waits_unsent(true);
        assert!(futures::poll!(&mut taken).is_ready());
        assert!(!seal.begin_attempt(), "the step was taken back");
    }

    /// A transport that doesn't hand over within the bound leaves nothing, even when its
    /// record arrives afterwards.
    #[tokio::test(start_paused = true)]
    async fn a_record_handed_over_after_the_bound_is_dropped() {
        let seal = ShutdownSeal::default();
        assert!(seal.begin_attempt());
        assert!(!seal.seal_and_wait(Duration::from_millis(300)).await);
        seal.hand_over(StepId(1), attempt());
        assert_eq!(seal.take_handed_over(), None);
    }
}

#[cfg(test)]
mod staging_tests {
    use super::*;
    use crate::refusal_fallback::StepRoute;

    fn sent(step: u64) -> SentRequest {
        SentRequest {
            step_id: StepId(step),
            body: Arc::new(format!("step {step}").into_bytes()),
            sha256: String::new(),
            sent_at_ms: step,
            route: StepRoute::Source,
            facts: None,
        }
    }

    /// A staged send becomes what a warm re-sends only once its step's answer is accepted; a
    /// refused one is dropped and leaves the last accepted send in place.
    #[test]
    fn a_staged_send_counts_only_once_accepted() {
        let seal = ShutdownSeal::default();
        seal.note_or_stage_sent(sent(1), None, true);
        assert!(seal.last_sent().is_none());
        seal.accept_staged(StepId(2));
        assert!(
            seal.last_sent().is_none(),
            "another step's answer accepts nothing"
        );
        seal.accept_staged(StepId(1));
        assert_eq!(seal.last_sent().unwrap().step_id, StepId(1));
        seal.note_or_stage_sent(sent(2), None, true);
        seal.drop_staged();
        seal.accept_staged(StepId(2));
        assert_eq!(
            seal.last_sent().unwrap().step_id,
            StepId(1),
            "the refused send never counts"
        );
        seal.note_or_stage_sent(sent(3), None, false);
        assert_eq!(
            seal.last_sent().unwrap().step_id,
            StepId(3),
            "an unstaged send counts at once"
        );
    }

    /// A run whose cache nothing warms keeps no request, sent or staged, while its attempts still
    /// start, end and stop as they do under any other seal.
    #[tokio::test]
    async fn a_stop_only_seal_keeps_no_request() {
        let seal = ShutdownSeal::stop_only().waiting_out_outages();
        let body = Arc::new(b"a request".to_vec());
        let request = |step| SentRequest {
            body: Arc::clone(&body) as Arc<dyn AsRef<[u8]> + Send + Sync>,
            ..sent(step)
        };
        assert!(seal.begin_attempt());
        seal.note_step(StepId(1), StepRoute::Source);
        seal.note_or_stage_sent(request(1), Some(1_000), false);
        seal.note_or_stage_sent(request(2), Some(1_000), true);
        assert_eq!(Arc::strong_count(&body), 1, "the seal kept a request");
        assert_eq!(seal.kept_request_bytes(), 0);
        seal.accept_staged(StepId(2));
        assert!(seal.last_sent().is_none());
        seal.end_attempt();
        assert_eq!(seal.current_step(), Some((StepId(1), StepRoute::Source)));
        assert!(seal.waits_out_outages());
        assert!(!seal.seal_and_wait(Duration::from_secs(5)).await);
        assert!(!seal.begin_attempt(), "no attempt starts after the stop");
    }

    /// A seal for a warmed run says what the bodies it keeps weigh: each once, a staged one too.
    #[test]
    fn a_warmed_runs_seal_counts_the_bodies_it_keeps() {
        let seal = ShutdownSeal::with_cache_clock(CacheClock::default());
        seal.note_or_stage_sent(sent(1), None, false);
        assert_eq!(seal.kept_request_bytes(), "step 1".len());
        let staged = SentRequest {
            step_id: StepId(2),
            ..seal.last_sent().unwrap()
        };
        seal.note_or_stage_sent(staged, None, true);
        assert_eq!(seal.kept_request_bytes(), "step 1".len(), "one shared body");
        seal.note_or_stage_sent(sent(10), None, true);
        assert_eq!(seal.kept_request_bytes(), "step 1step 10".len());
        seal.drop_staged();
        assert_eq!(seal.kept_request_bytes(), "step 1".len());
    }
}
