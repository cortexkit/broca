//! Reader-facing waits for `broca_session_store` sessions. Every surface folds the same run
//! records here.

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::sync::Arc;

use broca_protocol::{PauseReason, RunFinishReason};
use broca_records::record::AuthSelection;
use broca_session_store::record::Record;
use cortexkit_role_llm_runner::{
    awaits::{AwaitAction, AwaitParty, AwaitPerson, RunAwaits},
    pool_reset::PoolReset,
    run::RunReason,
};

/// What a projection of a session's records reads besides the records: the executor's cached
/// account labels, and whether a run's messages are announced block by block.
#[derive(Clone, Default)]
pub struct Labels(
    pub(crate) Option<std::sync::Arc<dyn crate::executor::RunExecutor>>,
    pub(crate) Option<BlockOrderRuns>,
);

/// Whether the run a start record begins streamed its messages with their blocks announced in
/// stored order (llm-runner's `block_order`), by the run's frozen family
/// (`store_output_refs::run_block_order_of_start`).
pub type BlockOrderRuns =
    std::sync::Arc<dyn Fn(&broca_session_store::record::RunStart) -> bool + Send + Sync>;

impl Labels {
    fn email(&self, selection: Option<&AuthSelection>) -> Option<String> {
        self.0.as_ref()?.cached_account_email(selection?)
    }
}

impl std::fmt::Debug for Labels {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Labels(cache-only)")
    }
}

#[derive(Debug, Clone, Default)]
pub struct RunWait {
    labels: Labels,
    selection: Option<broca_records::record::AuthSelection>,
    message: Option<cortexkit_role_llm_runner::awaits::AwaitMessage>,
    label: Option<String>,
    pause: Option<(PauseReason, Option<u64>, Option<u64>)>,
    pool_reset: Option<Box<PoolReset>>,
    refuse_at_limit: bool,
    finished_step: bool,
    held: BTreeMap<(String, String), u64>,
    end: Option<(
        RunFinishReason,
        Option<u64>,
        Option<cortexkit_role_llm_runner::run::RunError>,
    )>,
}

pub(crate) struct Snapshot {
    pub state: &'static str,
    pub reason: Option<String>,
    pub awaits: Option<RunAwaits>,
}

/// Only the fields of a closed head's wait that can change without an append. Its other
/// fields, including the oldest held call's time and deadline, are already in the reply.
#[derive(Clone, Default)]
pub(crate) struct HeadClock {
    next: Option<NonZeroU64>,
    selection: Option<Arc<AuthSelection>>,
}

impl HeadClock {
    pub(crate) fn heap_bytes(&self) -> usize {
        self.selection.as_deref().map_or(0, |selection| {
            std::mem::size_of::<AuthSelection>()
                + 2 * std::mem::size_of::<usize>()
                + broca_session_store::held::serde_heap_bytes(selection)
        })
    }

    pub(crate) fn refresh(&self, awaits: &mut RunAwaits, labels: &Labels, now: u64) {
        awaits.next_ms = self.next.map(NonZeroU64::get).filter(|next| *next > now);
        if let (Some(selection), Some(person)) = (&self.selection, &mut awaits.person) {
            let email = labels.email(Some(selection));
            person.on = email.as_deref().and_then(visible_account_label);
        }
    }

    pub(crate) fn clear(&self, awaits: &mut RunAwaits) {
        awaits.next_ms = None;
        if let (Some(_), Some(person)) = (&self.selection, &mut awaits.person) {
            person.on = None;
        }
    }
}

pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub(crate) fn spending_unsettled(since_ms: u64, deadline_ms: u64) -> RunAwaits {
    let mut wait = RunAwaits::new(AwaitParty::Runner, since_ms);
    wait.reason = Some(PauseReason::SpendingUnsettled.as_str().to_owned().into());
    wait.deadline_ms = Some(deadline_ms);
    wait
}

impl RunWait {
    pub(crate) fn account_resume_ms(&self) -> Option<u64> {
        match self.pause {
            Some((PauseReason::AccountLimit, _, wake)) => wake,
            _ => None,
        }
    }

    /// Snapshot the wait for a head. A closed head has no in-flight retry; capture the next
    /// time before filtering it by the clock, and the selection only when the sign-in label
    /// comes from the executor's cache rather than the records.
    pub(crate) fn for_head(
        mut self,
        labels: &Labels,
        retry: Option<&RunAwaits>,
        deadline_ms: Option<u64>,
        live: bool,
    ) -> (Snapshot, HeadClock) {
        let now = now_ms();
        if live || retry.is_some() {
            self.set_labels(labels.clone());
            return (
                self.snapshot(now, retry, deadline_ms, None),
                HeadClock::default(),
            );
        }
        let mut snapshot = self.snapshot(0, None, deadline_ms, None);
        let Some(awaits) = &mut snapshot.awaits else {
            return (snapshot, HeadClock::default());
        };
        let clock = HeadClock {
            next: awaits.next_ms.and_then(NonZeroU64::new),
            selection: self
                .selection
                .filter(|_| self.label.is_none() && awaits.person.is_some())
                .map(Arc::new),
        };
        clock.refresh(awaits, labels, now);
        (snapshot, clock)
    }

    /// What the wait holds on the heap, estimated as `broca_session_store::held` walks values:
    /// its auth selection, await message and label, the held calls' keys, and the end's error.
    pub(crate) fn heap_bytes(&self) -> usize {
        use broca_session_store::held::{serde_heap_bytes, HeldBytes};
        let held = self
            .held
            .keys()
            .map(|(a, b)| {
                std::mem::size_of::<((String, String), u64)>() + a.heap_bytes() + b.heap_bytes()
            })
            .sum::<usize>();
        self.selection.as_ref().map_or(0, serde_heap_bytes)
            + self.message.as_ref().map_or(0, serde_heap_bytes)
            + self.pool_reset.as_deref().map_or(0, |reset| {
                std::mem::size_of::<PoolReset>() + serde_heap_bytes(reset)
            })
            + self.label.heap_bytes()
            + held
            + self
                .end
                .as_ref()
                .and_then(|(_, _, error)| error.as_ref())
                .map_or(0, serde_heap_bytes)
    }

    pub(crate) fn set_labels(&mut self, labels: Labels) {
        self.labels = labels;
    }
    pub(crate) fn resumed(&mut self) {
        self.pause = None;
        self.pool_reset = None;
    }
    pub(crate) fn record(&mut self, record: &Record) -> Result<(), String> {
        match record {
            Record::RunStart(start) => {
                let labels = self.labels.clone();
                *self = Self::default();
                self.labels = labels;
                self.selection = start
                    .auth_selection
                    .as_ref()
                    .and_then(|selection| serde_json::from_value(selection.clone()).ok());
                self.label = start.auth_selection.as_ref().and_then(account_label);
                self.refuse_at_limit =
                    broca_session_loop::spend_limit::CheckWait::stored_refuses_at_limit(start);
            }
            Record::AuthRefrozen(auth) => {
                self.selection = serde_json::from_value(auth.auth_selection.clone()).ok();
                self.label = account_label(&auth.auth_selection);
            }
            Record::StepStart(_) => self.resumed(),
            Record::StepEnd(end) if end.stopped != Some(true) => self.finished_step = true,
            Record::Pause(pause) => {
                if let Some(wait) = &pause.unsettled {
                    self.message = None;
                    self.pool_reset = None;
                    self.pause = Some((
                        pause.reason,
                        Some(wait.first_wait_ms()),
                        Some(wait.deadline_ms()),
                    ));
                    return Ok(());
                }
                let admission_wake = pause.error.as_ref().and_then(|error| {
                    broca_session_store::record::ModelReturnWait::from_pause(pause, &error.parse())
                        .map(|wait| wait.wake_ms)
                });
                let error = pause.error.as_ref().and_then(|error| {
                    serde_json::from_str::<broca_protocol::ProviderError>(error.text()).ok()
                });
                self.message = error
                    .as_ref()
                    .and_then(broca_protocol::provider::await_message);
                self.pool_reset = error
                    .filter(|_| pause.reason == PauseReason::AccountLimit)
                    .and_then(|error| error.pool_reset);
                self.pause = Some((
                    pause.reason,
                    pause.ts_ms,
                    pause
                        .account_limit
                        .as_ref()
                        .and_then(|limit| limit.parse().get("resume_not_before_ms")?.as_u64())
                        .or(admission_wake),
                ));
            }
            Record::ToolHeld(held) => {
                self.held.insert(
                    (held.batch_id.clone(), held.tool_call_id.0.clone()),
                    held.held_at_ms,
                );
            }
            Record::ToolOutcome(outcome) => {
                self.held
                    .remove(&(outcome.batch_id.clone(), outcome.tool_call_id.0.clone()));
            }
            Record::RunEnd(end) => {
                let error = end
                    .error
                    .as_ref()
                    .map(|error| {
                        serde_json::from_value::<broca_protocol::ProviderError>(
                            error.clone().parse(),
                        )
                    })
                    .transpose()
                    .map_err(|error| format!("a run end's error: {error}"))?;
                self.ended(end.reason, end.ts_ms, error);
            }
            Record::Retraction(retraction) if retraction.failure.is_some() => {
                let labels = self.labels.clone();
                *self = Self::default();
                self.labels = labels;
                // A send that ended undelivered records when its run ended, so that run waits
                // like any other that ended in error.
                if let (Some(ended), Some(failure)) = (&retraction.ended, &retraction.failure) {
                    let failure: broca_records::record::QueuedAdmissionFailure =
                        serde_json::from_value(failure.clone())
                            .map_err(|error| format!("an undelivered send's error: {error}"))?;
                    self.ended(
                        RunFinishReason::Error,
                        Some(ended.at_ms),
                        Some(failure.error),
                    );
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// The wait of a run that ended before it started, from what the fold keeps of it.
    pub(crate) fn undelivered(
        run: &broca_session_store::fold::operations::Undelivered,
    ) -> Result<Self, String> {
        let error = serde_json::from_value(run.error.clone())
            .map_err(|error| format!("an undelivered send's error: {error}"))?;
        let mut wait = Self::default();
        wait.ended(RunFinishReason::Error, Some(run.at_ms), Some(error));
        Ok(wait)
    }

    /// Records that the run ended at `at_ms` for `reason`, with its error when it had one.
    fn ended(
        &mut self,
        reason: RunFinishReason,
        at_ms: Option<u64>,
        error: Option<broca_protocol::ProviderError>,
    ) {
        self.message = error
            .as_ref()
            .and_then(broca_protocol::provider::await_message);
        // Await policy needs the code and retry times, not the public error's diagnostic
        // details. Do not pass the stored error JSON through this type.
        let error = error.map(|error| {
            let shared = broca_protocol::caller::SharedProviderError::from(error);
            let mut wait_error = cortexkit_role_llm_runner::run::RunError::new(
                shared.class_wire(),
                shared.message.as_str(),
                shared
                    .provider_code
                    .as_deref()
                    .expect("shared error has a code"),
            );
            wait_error.retry_after_secs = shared.retry_after_secs;
            wait_error.resets_at_ms = shared.resets_at_ms;
            wait_error
        });
        self.end = Some((reason, at_ms, error));
        self.resumed();
        self.held.clear();
    }

    pub(crate) fn snapshot(
        &self,
        now: u64,
        retry: Option<&RunAwaits>,
        deadline_ms: Option<u64>,
        account_label: Option<&str>,
    ) -> Snapshot {
        if let Some((reason, ended_at, error)) = &self.end {
            let awaits = if *reason == RunFinishReason::Error {
                ended_at.zip(error.as_ref()).map(|(time, error)| {
                    let mut wait = cortexkit_role_llm_runner::errors::ending_awaits(error, time);
                    wait.message = self.message.clone();
                    wait.next_ms = wait.next_ms.filter(|next| *next > now);
                    wait
                })
            } else {
                None
            };
            return Snapshot {
                state: "terminal",
                reason: None,
                awaits,
            };
        }
        if let Some((reason, since, next)) = self
            .pause
            .filter(|(reason, _, _)| *reason != PauseReason::ToolHeld)
        {
            let awaits = since.map(|since| {
                if reason == PauseReason::SpendingUnsettled {
                    return spending_unsettled(since, next.expect("unsettled wait has a deadline"));
                }
                let party = if reason == PauseReason::AuthRequired {
                    AwaitParty::Person
                } else {
                    AwaitParty::Runner
                };
                let mut wait = RunAwaits::new(party, since);
                wait.message = self.message.clone();
                wait.reason = Some(RunReason::from(reason.as_str().to_owned()));
                if reason == PauseReason::AccountLimit {
                    wait.next_ms = next.filter(|next| *next > now);
                    wait.pool_reset = self.pool_reset.as_deref().cloned();
                }
                if reason == PauseReason::SpendCheck {
                    wait.deadline_ms = broca_session_loop::spend_limit::check_deadline(
                        since,
                        self.finished_step,
                        self.refuse_at_limit,
                    );
                }
                if reason == PauseReason::AuthRequired {
                    let mut person = AwaitPerson::new(AwaitAction::SignIn);
                    let email = self.labels.email(self.selection.as_ref());
                    person.on = account_label
                        .or(self.label.as_deref())
                        .or(email.as_deref())
                        .and_then(visible_account_label);
                    wait.person = Some(person);
                }
                wait
            });
            return Snapshot {
                state: "paused",
                reason: Some(reason.as_str().into()),
                awaits,
            };
        }
        if let Some(since) = self.held.values().min().copied() {
            let mut wait = RunAwaits::new(AwaitParty::Runner, since);
            wait.reason = Some(RunReason::from("tool_held".to_owned()));
            wait.deadline_ms = deadline_ms;
            return Snapshot {
                state: "active",
                reason: Some("tool_held".into()),
                awaits: Some(wait),
            };
        }
        let awaits = broca_protocol::provider::visible_retry_awaits(retry, now);
        let reason = awaits
            .as_ref()
            .and_then(|wait| wait.reason.clone())
            .map(String::from);
        Snapshot {
            state: "active",
            reason,
            awaits,
        }
    }
}

fn visible_account_label(label: &str) -> Option<String> {
    let label = label.trim();
    (1..=120)
        .contains(&label.chars().count())
        .then(|| label.to_owned())
}

fn account_label(selection: &serde_json::Value) -> Option<String> {
    let id = selection.get("credential_id")?.as_str()?;
    let mut parts = id.splitn(3, ':');
    let method = parts.next()?;
    parts.next()?;
    broca_protocol::AuthMethod::from_token(method)?;
    let label = parts.next()?.trim();
    (1..=120)
        .contains(&label.chars().count())
        .then(|| label.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pool_reset_survives_error_reads_without_becoming_the_provider_clock() {
        use broca_protocol::{caller::SharedProviderError, ProviderError};
        use serde_json::json;

        for code in ["account_limit_exhausted", "account_selection_refused"] {
            let original = json!({
                "class":"transient", "message":"limited", "provider_code":code,
                "retry_after_secs":2.0, "resets_at_ms":12000
            });
            let old: ProviderError = serde_json::from_value(original.clone()).unwrap();
            assert_eq!(serde_json::to_value(old).unwrap(), original);
            for (hint, valid) in [
                (
                    json!({"accounts":2,"resets_at_ms":5000,"limit_window":"future_window"}),
                    true,
                ),
                (json!({"accounts":3}), true),
                (json!({"accounts":0}), false),
                (json!({"accounts":2,"resets_at_ms":5000}), false),
                (json!("bad"), false),
            ] {
                let mut raw = original.clone();
                raw["pool_reset"] = hint.clone();
                let error: ProviderError = serde_json::from_value(raw).unwrap();
                let head = crate::store_head::last_run_error(&error);
                let shared = SharedProviderError::from(error);
                for wire in [
                    serde_json::to_value(head).unwrap(),
                    serde_json::to_value(shared).unwrap(),
                ] {
                    assert_eq!(wire.get("pool_reset"), valid.then_some(&hint));
                    assert_eq!(wire["resets_at_ms"], 12000);
                    assert_eq!(wire["retry_after_secs"].as_f64(), Some(2.0));
                }
            }
        }
    }

    #[test]
    fn pool_reset_belongs_to_one_pause_even_when_the_clock_moves_back() {
        use broca_session_store::record::Pause;
        use serde_json::json;
        let display = json!({"accounts":2,"resets_at_ms":1500,"limit_window":"five_hour"});
        let pause = |reason, hint: Option<serde_json::Value>| {
            let mut error = json!({"class":"transient", "message":"limited", "provider_code":"account_limit_exhausted", "resets_at_ms":12000});
            if let Some(value) = hint {
                error["pool_reset"] = value;
            }
            Record::Pause(Pause {
                run_id: "run".into(),
                reason,
                ts_ms: Some(1000),
                error: Some(error.into()),
                account_limit: (reason == PauseReason::AccountLimit)
                    .then(|| json!({"resume_not_before_ms":3000}).into()),
                spend_limit: None,
                unsettled: None,
                routing_admission: None,
            })
        };
        let mut wait = RunWait::default();
        let labels = Labels::default();
        let first = pause(PauseReason::AccountLimit, Some(display.clone()));
        wait.record(&first).unwrap();
        let (snapshot, clock) = wait.clone().for_head(&labels, None, None, false);
        let mut cached = snapshot.awaits.unwrap();
        clock.clear(&mut cached);
        for now in [1499, 1500, 2999, 3000, 3001, 1200] {
            let live = wait.snapshot(now, None, None, None).awaits.unwrap();
            clock.refresh(&mut cached, &labels, now);
            assert_eq!(cached, live);
            assert_eq!(live.next_ms, (now < 3000).then_some(3000));
            assert_eq!(serde_json::to_value(live.pool_reset).unwrap(), display);
        }
        for answer in [Some(json!({"accounts":3})), None] {
            wait.record(&pause(PauseReason::AccountLimit, answer.clone()))
                .unwrap();
            let live = wait.snapshot(1200, None, None, None).awaits.unwrap();
            assert_eq!(live.next_ms, Some(3000));
            assert_eq!(
                serde_json::to_value(live).unwrap().get("pool_reset"),
                answer.as_ref()
            );
        }
        wait.record(&first).unwrap();
        wait.record(&pause(PauseReason::AuthRequired, Some(display)))
            .unwrap();
        assert!(wait
            .snapshot(1200, None, None, None)
            .awaits
            .unwrap()
            .pool_reset
            .is_none());
        wait.record(&first).unwrap();
        wait.resumed();
        assert!(wait.snapshot(1200, None, None, None).awaits.is_none());
    }

    #[test]
    fn terminal_wait_reads_the_clock_without_retyping_open_error_detail() {
        use broca_session_store::record::RunEnd;

        let detail = r#"{"class":"permanent","detail":{"routing_detail":{"reason":"capacity"}},"message":"no capacity","provider_code":"concurrency_full","retry_after_secs":2.0}"#;
        let record = Record::RunEnd(RunEnd {
            run_id: "run".into(),
            reason: RunFinishReason::Error,
            usage: None,
            ts_ms: Some(1000),
            retries_used: 0,
            interrupt_reason: None,
            error: Some(broca_protocol::json::Json::from_text(detail).unwrap()),
        });
        let mut wait = RunWait::default();
        let bytes = serde_json::to_vec(&record).unwrap();
        wait.record(&record).unwrap();
        let awaits = wait.snapshot(1999, None, None, None).awaits.unwrap();
        assert_eq!(awaits.party, AwaitParty::Caller);
        assert_eq!(awaits.next_ms, Some(3000));
        assert_eq!(serde_json::to_vec(&record).unwrap(), bytes);
    }

    #[test]
    fn run_awaits_past_floor_is_omitted_without_changing_the_recorded_floor() {
        let wait = RunWait {
            pause: Some((PauseReason::AccountLimit, Some(1000), Some(2000))),
            ..Default::default()
        };
        assert_eq!(
            wait.snapshot(1500, None, None, None)
                .awaits
                .unwrap()
                .next_ms,
            Some(2000)
        );
        assert_eq!(
            wait.snapshot(2001, None, None, None)
                .awaits
                .unwrap()
                .next_ms,
            None
        );
        assert_eq!(wait.pause.unwrap().2, Some(2000));
    }

    #[test]
    fn a_closed_heads_wait_matches_a_fresh_snapshot_across_its_deadline() {
        let wait = RunWait {
            pause: Some((PauseReason::AccountLimit, Some(1000), Some(2000))),
            ..Default::default()
        };
        let labels = Labels::default();
        let (snapshot, clock) = wait.clone().for_head(&labels, None, None, false);
        let mut cached = snapshot.awaits.unwrap();
        clock.clear(&mut cached);
        for now in [1999, 2000, 2001, 1999] {
            let mut served = cached.clone();
            clock.refresh(&mut served, &labels, now);
            let fresh = wait.snapshot(now, None, None, None).awaits.unwrap();
            assert_eq!(
                serde_json::to_vec(&served).unwrap(),
                serde_json::to_vec(&fresh).unwrap()
            );
        }
    }

    #[test]
    fn run_awaits_held_deadline_is_the_top_level_deadline() {
        let mut wait = RunWait::default();
        wait.held.insert(("batch".into(), "call".into()), 1000);
        let snapshot = wait.snapshot(2000, None, Some(3000), None);
        assert_eq!(snapshot.state, "active");
        assert_eq!(snapshot.awaits.unwrap().deadline_ms, Some(3000));
    }

    #[test]
    fn run_awaits_short_retry_is_hidden_until_one_second_and_never_shows_a_past_next() {
        let mut retry = RunAwaits::new(AwaitParty::Runner, 1000);
        retry.next_ms = Some(1500);
        let wait = RunWait::default();
        assert!(wait
            .snapshot(1200, Some(&retry), None, None)
            .awaits
            .is_none());
        assert_eq!(
            wait.snapshot(2001, Some(&retry), None, None)
                .awaits
                .unwrap()
                .next_ms,
            None
        );
        retry.next_ms = Some(2500);
        assert!(wait
            .snapshot(1000, Some(&retry), None, None)
            .awaits
            .is_some());
        assert!(wait
            .snapshot(1800, Some(&retry), None, None)
            .awaits
            .is_some());
    }

    #[test]
    fn run_awaits_account_labels_never_fall_back_to_a_vault_id() {
        assert_eq!(
            account_label(&serde_json::json!({"credential_id":"oauth:anthropic:acct2"})).as_deref(),
            Some("acct2")
        );
        assert_eq!(
            account_label(&serde_json::json!({"credential_id":"oauth:anthropic"})),
            None
        );
        assert_eq!(
            account_label(
                &serde_json::json!({"credential_id":"opaque:provider:uuid", "auth_method":"oauth"})
            ),
            None
        );
    }
}
