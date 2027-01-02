//! Run events (`event.broca.run.*.v1`) of the sessions kept in the session store.
//!
//! Prefrontal, Magic Context and Colliculus learn that a run started, paused, consumed a steer or
//! ended from these events, and fall back to polling while none arrive. Each event is derived
//! from one of the session's records once a barrier has made that record durable, so no event
//! ever names a record a crash could take back. Each event carries a body, a subject and a
//! publication id:
//!
//! - `seq` is the record's seq. `epoch` is the physical incarnation of the log holding that
//!   record, in hex, not the history incarnation returned by `session.head`. Readers dedupe on
//!   `(epoch, run_id, seq)`.
//! - `at_ms` is the record's own timestamp, or the wall clock when the record has none.
//! - A steer accepted into a running run is reported when the step that places it starts
//!   (`run.steer_consumed`), also when the session was opened again in between.
//! - A run seeded by an import or a fork never calls a provider and nobody waits on it, so it
//!   has no events.
//!
//! The projector runs on the session's writer as an append observer, beside the subscribe
//! stream's. It hands each durable batch's events to a [`RunEventSink`], which records them in
//! the outbox the publisher drains (see `broca_module_serve::bus_events`).
//!
//! The same projection names the end of each run routing admitted ([`RoutedRunEnd`]), so the
//! `run_finished` report routing is owed is stored with the end itself. The run's own reporter
//! still sends it at once; the stored copy is what reaches routing when that report can't: the
//! process stopped before routing answered (a daemon cut takes routing and the bus down
//! together), or the run ended while paused, where no reporting task runs.

use std::sync::Arc;

use broca_protocol::run_events::{RunEvent, RunEventDetail, StructuredOutputStatus};
use broca_protocol::{BindIdentity, Role, RunFinishReason};
use broca_session_store::backend::SessionBackend;
use broca_session_store::fold::operations::PendingInput;
use broca_session_store::idindex::IdKind;
use broca_session_store::record::{Placement, Record, StepStart};
use broca_session_store::session::{AppendWait, AppendWaits, Appended, Session, SessionError};

/// Where the run events of a store session go once their records are durable.
pub trait RunEventSink: Send + Sync {
    /// The events of records a barrier just made durable, in seq order, and `through`, the seq
    /// of the last record that barrier made durable. Called on the session's writer, on a thread
    /// that other sessions share, so it writes nothing itself. It returns what the append waits
    /// for before it returns: the end of the write, but never the bus.
    fn durable(
        &self,
        session: &BindIdentity,
        epoch: &str,
        through: u64,
        events: Vec<RunEvent>,
    ) -> Option<AppendWait>;

    /// The ends of runs routing admitted that the same barrier made durable, called on the
    /// writer like [`Self::durable`]. A sink with no routing to report to ignores them.
    fn routed_ends(&self, _session: &BindIdentity, _ends: Vec<RoutedRunEnd>) -> Option<AppendWait> {
        None
    }
}

/// The durable end of a run routing admitted: what its `run_finished` report names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutedRunEnd {
    /// The report's event id: the account history and the end record's sequence,
    /// as the run's own reporter names the same report.
    pub event_id: String,
    pub admission_id: String,
    pub run_id: String,
    pub reason: RunFinishReason,
}

/// The admission routing granted the run started with `selection` (its run start's auth
/// selection), when routing chose its account. Other decision paths hold no admission.
fn routed_admission(selection: Option<&serde_json::Value>) -> Option<String> {
    let decision = selection?.get("account_decision")?;
    if decision.get("path")?.as_str()? != broca_records::record::ACCOUNT_DECISION_ROUTED {
        return None;
    }
    decision.get("admission_id")?.as_str().map(str::to_owned)
}

/// Projects `session`'s appends into run events for `sink`, from its next append on.
pub fn observe<B: SessionBackend>(
    session: &mut Session<B>,
    key: &BindIdentity,
    sink: Arc<dyn RunEventSink>,
) {
    let mut projector = Projector::new(
        key.clone(),
        hex(&session.head().incarnation.0),
        sink,
        wall_now_ms,
    );
    projector.account_history = hex(&session.head().account_history().0);
    projector.waits = session.append_waits();
    // A run open when the session opens (paused, or resumed after a restart) started before
    // this projector saw anything, so its admission and the steers that wait in it come from the
    // open run the session rebuilt from its records when it loaded.
    if let Some(run) = session
        .operations
        .run
        .as_ref()
        .filter(|run| run.finished.is_none())
    {
        projector.settings = broca_session_store::fold::operations::RecordedSettings::from_run(
            session.next_seq().saturating_sub(1),
            run,
        );
        let admission = match run.model_placement() {
            Some(placement) => placement.admission_id().map(str::to_owned),
            None => run
                .pending_prepaid_admission_id()
                .map(str::to_owned)
                .or_else(|| routed_admission(run.start.as_ref()?.auth_selection.as_ref())),
        };
        projector.admission = admission.map(|admission| (run.run_id.clone(), admission));
        projector.steers = PendingSteers::of(&run.pending_steers);
    }
    session.add_append_observer(Box::new(move |appended| projector.appended(appended)));
}

/// Tells `sink` of the runs that a repair of `session`'s damaged log ended, as [`observe`] would
/// have. `ended` holds the ends the repair wrote, which are durable. No actor is there while a
/// log is repaired, and one that opens the session later finds the run over. No append waits here,
/// so this returns before `sink` has written what it was given.
pub(crate) async fn tell_repaired<B: SessionBackend>(
    session: &Session<B>,
    key: &BindIdentity,
    sink: Arc<dyn RunEventSink>,
    ended: &[(u64, Record)],
) -> Result<(), SessionError> {
    let mut projector = Projector::new(
        key.clone(),
        hex(&session.head().incarnation.0),
        sink,
        wall_now_ms,
    );
    projector.account_history = hex(&session.head().account_history().0);
    for (seq, record) in ended {
        let Record::RunEnd(end) = record else {
            continue;
        };
        let named = session.find_id(IdKind::RunId, &end.run_id).await?;
        // A run whose start is lost has its end told all the same.
        let start = named.iter().find_map(|(seq, record)| match record {
            Record::RunStart(start) => Some((*seq, start)),
            _ => None,
        });
        if let Some((first, start)) = start {
            projector.run = Some((end.run_id.clone(), start.seeded == Some(true)));
            projector.admission = routed_admission(start.auth_selection.as_ref())
                .map(|admission| (end.run_id.clone(), admission));
            if session
                .head()
                .names(broca_records::floor::MODEL_CHANGE_FEATURE)
            {
                let mut settings =
                    broca_session_store::fold::operations::RecordedSettings::new(first, start);
                for (pos, record) in session
                    .records_between(first, seq.saturating_sub(1))
                    .await?
                {
                    settings.observe(pos, &record);
                }
                if let Some(entry) = settings.at(*seq) {
                    projector.set_placement(entry);
                }
            }
        }
        projector.project(*seq, record, &[]);
        projector.last = *seq;
    }
    if !projector.unsynced.is_empty() || !projector.unsynced_ends.is_empty() {
        projector.release();
    }
    Ok(())
}

fn wall_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The steers accepted into the open run since its last step started.
#[derive(Default)]
struct PendingSteers {
    count: u64,
    send_ids: Vec<String>,
    /// Whether a send id was left out to keep ids within the 512-byte prefix.
    truncated: bool,
    last_at_ms: Option<u64>,
}

impl PendingSteers {
    /// The steers among the messages that wait for a run's next step. A queued send delivered into the
    /// run waits there, too, and is none.
    fn of(waiting: &[PendingInput]) -> Self {
        let mut pending = Self::default();
        for input in waiting {
            if input.placement == Placement::Steer {
                pending.accept(input.send_id.clone(), input.written_at_ms);
            }
        }
        pending
    }

    fn accept(&mut self, send_id: Option<String>, at_ms: Option<u64>) {
        self.count += 1;
        self.last_at_ms = at_ms.or(self.last_at_ms);
        if let Some(id) = send_id {
            let held: usize = self.send_ids.iter().map(String::len).sum();
            if !self.truncated && held + id.len() <= SEND_IDS_BYTES {
                self.send_ids.push(id);
            } else {
                self.truncated = true;
            }
        }
    }
}

/// The longest run of send ids a `run.steer_consumed` starts with: once the next id can't fit,
/// later ids can't join without reordering, so they are left out and the event says so.
const SEND_IDS_BYTES: usize = 512;

/// Whether this start only sends a held request again, as after an account or spending limit: it
/// lists the steers that wait and places none, so they join at a later step.
fn keeps_steers_waiting(start: &StepStart) -> bool {
    !start.steers.is_empty() && start.steers.iter().all(|steer| steer.mid.is_none())
}

struct Projector {
    session: BindIdentity,
    session_ref: String,
    epoch: String,
    sink: Arc<dyn RunEventSink>,
    /// Where the append finds what the sink gave it to wait for.
    waits: AppendWaits,
    now_ms: fn() -> u64,
    /// Events of records appended without a barrier, released when a barrier makes them durable.
    unsynced: Vec<RunEvent>,
    /// The seq of the last record appended.
    last: u64,
    /// The run whose records follow, and whether it was seeded (it has no events).
    run: Option<(String, bool)>,
    steers: PendingSteers,
    structured: Option<StructuredOutputStatus>,
    /// The session's id, which names a routed run's end report (see [`RoutedRunEnd`]).
    account_history: String,
    /// The open run and the admission routing granted it, when routing chose its account.
    admission: Option<(String, String)>,
    settings: Option<broca_session_store::fold::operations::RecordedSettings>,
    /// Ends of routed runs appended without a barrier, released with the events.
    unsynced_ends: Vec<RoutedRunEnd>,
}

impl Projector {
    fn new(
        session: BindIdentity,
        epoch: String,
        sink: Arc<dyn RunEventSink>,
        now_ms: fn() -> u64,
    ) -> Self {
        Self {
            session_ref: broca_core::session_refs::agent_session_ref(&session),
            session,
            epoch,
            sink,
            waits: AppendWaits::default(),
            now_ms,
            unsynced: Vec::new(),
            last: 0,
            run: None,
            steers: PendingSteers::default(),
            structured: None,
            account_history: String::new(),
            admission: None,
            settings: None,
            unsynced_ends: Vec::new(),
        }
    }

    /// Whether `run_id` is the open run and came with an import or a fork.
    fn seeded(&self, run_id: &str) -> bool {
        self.run
            .as_ref()
            .is_some_and(|(open, seeded)| open == run_id && *seeded)
    }

    fn appended(&mut self, appended: Appended<'_>) {
        match appended {
            Appended::Records {
                first,
                records,
                durable,
            } => {
                for (offset, record) in records.iter().enumerate() {
                    let seq = first + offset as u64;
                    self.project(seq, record, &records[offset + 1..]);
                    self.last = seq;
                }
                if durable {
                    self.release();
                }
            }
            Appended::Synced => self.release(),
            // A revert took back records told before; their events, if not yet released, go
            // with them, and the run state they built is no longer known.
            Appended::Replaced => {
                self.unsynced.clear();
                self.unsynced_ends.clear();
                self.admission = None;
                self.settings = None;
                self.run = None;
                self.steers = PendingSteers::default();
                self.structured = None;
            }
        }
    }

    fn release(&mut self) {
        let events = std::mem::take(&mut self.unsynced);
        let recorded = self
            .sink
            .durable(&self.session, &self.epoch, self.last, events);
        if let Some(recorded) = recorded {
            self.waits.push(recorded);
        }
        if !self.unsynced_ends.is_empty() {
            let ends = std::mem::take(&mut self.unsynced_ends);
            if let Some(recorded) = self.sink.routed_ends(&self.session, ends) {
                self.waits.push(recorded);
            }
        }
    }

    fn project(&mut self, seq: u64, record: &Record, following: &[Record]) {
        let changed = self
            .settings
            .as_mut()
            .is_some_and(|settings| settings.observe(seq, record));
        let detail = match record {
            Record::RunStart(start) => {
                self.settings =
                    Some(broca_session_store::fold::operations::RecordedSettings::new(seq, start));
                let seeded = start.seeded == Some(true);
                self.run = Some((start.run_id.clone(), seeded));
                self.admission = routed_admission(start.auth_selection.as_ref())
                    .map(|admission| (start.run_id.clone(), admission));
                self.steers = PendingSteers::default();
                self.structured = None;
                let (start_mid, system_mid) = start_mids(&start.run_id, following);
                Some((
                    start.run_id.as_str(),
                    start.ts_ms.or(start.written_at_ms),
                    RunEventDetail::Started {
                        session: Some(self.session.session.clone()),
                        start_mid,
                        system_mid,
                    },
                ))
            }
            Record::ModelChange(_) if changed => {
                if let Some(entry) = self
                    .settings
                    .as_ref()
                    .and_then(|settings| settings.at(seq))
                    .cloned()
                {
                    self.set_placement(&entry);
                }
                None
            }
            Record::Steer(steer) => {
                let send_id = steer.receipt.as_ref().and_then(|receipt| {
                    receipt
                        .parse()
                        .get("send_id")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_owned)
                });
                self.steers.accept(send_id, steer.written_at_ms);
                None
            }
            Record::StepStart(start) if self.steers.count > 0 && !keeps_steers_waiting(start) => {
                let pending = std::mem::take(&mut self.steers);
                Some((
                    start.run_id.as_str(),
                    pending.last_at_ms,
                    RunEventDetail::SteerConsumed {
                        step: start.step_id,
                        consumed: pending.count,
                        send_ids: pending.send_ids,
                        truncated: pending.truncated,
                    },
                ))
            }
            Record::StructuredResult(result) => {
                self.structured = Some(
                    match result.result.get("validation").and_then(|v| v.as_str()) {
                        Some("passed") => StructuredOutputStatus::Passed,
                        Some("failed") => StructuredOutputStatus::Failed,
                        _ => StructuredOutputStatus::Absent,
                    },
                );
                None
            }
            Record::Pause(pause) => Some((
                pause.run_id.as_str(),
                pause.ts_ms,
                RunEventDetail::Paused {
                    pause_reason: pause.reason,
                    spend_limit: pause
                        .spend_limit
                        .as_ref()
                        .map(|pause| Box::new(pause.limit_for_reply())),
                },
            )),
            Record::RunEnd(end) => {
                if let Some((_, admission_id)) = self
                    .admission
                    .take()
                    .filter(|(run_id, _)| *run_id == end.run_id)
                {
                    self.unsynced_ends.push(RoutedRunEnd {
                        event_id: format!("{}:{seq}", self.account_history),
                        admission_id,
                        run_id: end.run_id.clone(),
                        reason: end.reason,
                    });
                }
                let error = end.error.as_ref().and_then(|error| {
                    serde_json::from_value::<broca_protocol::ProviderError>(error.parse()).ok()
                });
                let error_class = error.as_ref().map(|error| error.class.shared_class());
                if end.reason == RunFinishReason::Error && !self.seeded(&end.run_id) {
                    // Without the error's own sentence, which can quote the provider. It's served
                    // to the run's readers.
                    tracing::warn!(
                        target: "lifecycle",
                        session = %broca_core::session_addr(&self.session),
                        run_id = %end.run_id,
                        class = ?error_class,
                        provider_code = error
                            .as_ref()
                            .and_then(|error| error.provider_code.as_deref())
                            .unwrap_or("none"),
                        "a run ended with an error"
                    );
                }
                Some((
                    end.run_id.as_str(),
                    end.ts_ms,
                    RunEventDetail::Ended {
                        terminal: end.reason,
                        error_class,
                        structured_output: Some(
                            self.structured
                                .take()
                                .unwrap_or(StructuredOutputStatus::Absent),
                        ),
                    },
                ))
            }
            _ => None,
        };
        let Some((run_id, at_ms, detail)) = detail else {
            return;
        };
        let seeded = self.seeded(run_id);
        let event = RunEvent {
            v: 1,
            session_ref: self.session_ref.clone(),
            run_id: run_id.to_owned(),
            seq,
            at_ms: at_ms.unwrap_or_else(|| (self.now_ms)()),
            detail,
        };
        if matches!(record, Record::RunEnd(_)) {
            self.run = None;
        }
        if !seeded {
            self.unsynced.push(event);
        }
    }

    fn set_placement(&mut self, entry: &broca_session_store::fold::operations::SettingsAt) {
        let admission = match &entry.model_placement {
            Some(placement) => placement.admission_id().map(str::to_owned),
            None => routed_admission(entry.start.auth_selection.as_ref()),
        };
        self.admission = admission.map(|admission| (entry.start.run_id.clone(), admission));
    }
}

/// A fresh run appends its start, its inputs, then their entry facts in one batch. Pair them
/// in placement order rather than minting ids: these are the ids the transcript serves.
fn start_mids(run_id: &str, following: &[Record]) -> (Option<String>, Option<String>) {
    let roles = following.iter().map_while(|record| match record {
        Record::Input(input)
            if input.run_id == run_id && input.placement == Placement::RunInput =>
        {
            Some(input.message.role)
        }
        _ => None,
    });
    let facts = following
        .iter()
        .skip_while(|record| matches!(record, Record::Input(_)))
        .map_while(|record| match record {
            Record::EntryFacts(facts)
                if facts.run_id.as_deref() == Some(run_id) && !facts.native =>
            {
                Some(&facts.mid)
            }
            _ => None,
        });
    let mut system_mid = None;
    for (role, mid) in roles.zip(facts) {
        if role != Role::System {
            return (Some(mid.clone()), system_mid);
        }
        system_mid.get_or_insert_with(|| mid.clone());
    }
    (None, None)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use broca_protocol::{ErrorClass, PauseReason, RunFinishReason};
    use broca_session_store::record::{Pause, RunEnd, Steer, SteerPlace, StructuredResult};

    use super::*;

    #[derive(Default)]
    struct Recorded(Mutex<Vec<(u64, Vec<RunEvent>)>>);

    impl RunEventSink for Recorded {
        fn durable(
            &self,
            _: &BindIdentity,
            _: &str,
            through: u64,
            events: Vec<RunEvent>,
        ) -> Option<AppendWait> {
            self.0.lock().unwrap().push((through, events));
            None
        }
    }

    fn projector(sink: Arc<Recorded>) -> Projector {
        Projector::new(
            BindIdentity::new("/project", "broca", "s1"),
            "00".repeat(16),
            sink,
            || 42,
        )
    }

    fn pause(ts_ms: Option<u64>) -> Record {
        Record::Pause(Pause {
            run_id: "r1".into(),
            reason: PauseReason::AuthRequired,
            ts_ms,
            error: None,
            account_limit: None,
            spend_limit: None,
            unsettled: None,
            routing_admission: None,
        })
    }

    /// A step that is sent again after a limit leaves a waiting steer where it is. The step that
    /// places it reports it.
    #[test]
    fn a_steer_is_reported_by_the_step_that_places_it() {
        let sink = Arc::new(Recorded::default());
        let mut projector = projector(Arc::clone(&sink));
        let steer = Record::Steer(Steer {
            named_speaker: None,
            kept_notice: None,
            media: Vec::new(),
            input: Vec::new(),
            written_at_ms: Some(5),
            tags_v1: None,
            receipt: None,
            message_marks: None,
        });
        let step = |step_id, mid: Option<&str>| {
            Record::StepStart(StepStart {
                answer_check: None,
                run_id: "r1".into(),
                step_id,
                mid: None,
                started_at_ms: None,
                account_ref: None,
                steers: vec![SteerPlace {
                    seq: 1,
                    mid: mid.map(str::to_owned),
                }],
            })
        };
        projector.appended(Appended::Records {
            first: 1,
            records: &[steer, step(1, None), step(2, Some("m1"))],
            durable: true,
        });
        let handed = sink.0.lock().unwrap();
        let details: Vec<_> = handed.iter().flat_map(|(_, events)| events).collect();
        assert_eq!(details.len(), 1);
        assert_eq!(
            details[0].detail,
            RunEventDetail::SteerConsumed {
                step: 2,
                consumed: 1,
                send_ids: Vec::new(),
                truncated: false,
            }
        );
    }

    /// A session that is opened again counts the steers that wait in its run, not the queued sends
    /// that were delivered into it.
    #[test]
    fn a_reopened_session_counts_the_steers_that_wait() {
        let waiting = |placement, send_id: &str| PendingInput {
            seq: Some(1),
            placement,
            messages: Vec::new(),
            written_at_ms: Some(5),
            tags_v1: None,
            submission_id: None,
            sender: None,
            request_identity_digest: None,
            media: Vec::new(),
            message_marks: None,
            named_speaker: None,
            send_id: Some(send_id.into()),
            kept_notice: None,
            changed_by: None,
        };
        let pending = PendingSteers::of(&[
            waiting(Placement::Steer, "one"),
            waiting(Placement::Delivered, "queued"),
            waiting(Placement::Steer, "two"),
        ]);
        assert_eq!(pending.count, 2);
        assert_eq!(pending.send_ids, ["one", "two"]);
        assert_eq!(pending.last_at_ms, Some(5));
    }

    fn failed_end() -> Record {
        let error = serde_json::json!({"class": "auth_required", "message": "signed out"});
        Record::RunEnd(RunEnd {
            run_id: "r1".into(),
            reason: RunFinishReason::Error,
            usage: None,
            ts_ms: Some(7),
            retries_used: 0,
            interrupt_reason: None,
            error: Some(broca_protocol::json::Json::from_value(&error)),
        })
    }

    /// Records appended without a barrier hand nothing; the barrier that makes them durable
    /// hands their events. A pause is `run.paused`, and a failed end carries its error class and
    /// the structured result's validation.
    #[test]
    fn events_wait_for_the_barrier_and_carry_what_the_records_say() {
        let sink = Arc::new(Recorded::default());
        let mut projector = projector(Arc::clone(&sink));
        let records = [
            pause(None),
            Record::StructuredResult(StructuredResult {
                run_id: "r1".into(),
                result: serde_json::json!({"validation": "failed"}),
            }),
            failed_end(),
        ];
        projector.appended(Appended::Records {
            first: 10,
            records: &records,
            durable: false,
        });
        assert!(sink.0.lock().unwrap().is_empty(), "nothing is durable yet");
        projector.appended(Appended::Synced);
        let handed = std::mem::take(&mut *sink.0.lock().unwrap());
        assert_eq!(handed.len(), 1);
        let (through, events) = &handed[0];
        assert_eq!(*through, 12);
        let summary: Vec<_> = events
            .iter()
            .map(|event| (event.seq, event.at_ms, event.detail.clone()))
            .collect();
        assert_eq!(
            summary,
            [
                (
                    10,
                    42,
                    RunEventDetail::Paused {
                        pause_reason: PauseReason::AuthRequired,
                        spend_limit: None,
                    }
                ),
                (
                    12,
                    7,
                    RunEventDetail::Ended {
                        terminal: RunFinishReason::Error,
                        error_class: Some(ErrorClass::Auth),
                        structured_output: Some(StructuredOutputStatus::Failed),
                    }
                ),
            ]
        );
    }

    /// The log says that a run ended with an error, and by which class and code, but not the
    /// error's sentence, which can quote what a provider sent. An imported run's end isn't news.
    #[test]
    fn a_failed_end_is_logged_without_the_errors_sentence() {
        let Record::RunEnd(mut end) = failed_end() else {
            unreachable!("a run's end")
        };
        end.error = Some(broca_protocol::json::Json::from_value(&serde_json::json!({
            "class": "permanent",
            "message": "the provider's own words",
            "provider_code": "credential_host_not_allowed",
        })));
        let append = |projector: &mut Projector| {
            projector.appended(Appended::Records {
                first: 10,
                records: &[Record::RunEnd(end.clone())],
                durable: true,
            });
        };
        let logs = broca_test_support::LogCapture::new();
        let mut imported = projector(Arc::default());
        imported.run = Some(("r1".into(), true));
        logs.in_scope(|| append(&mut imported));
        assert!(
            logs.events().is_empty(),
            "an imported run's end isn't logged"
        );

        logs.in_scope(|| append(&mut projector(Arc::default())));
        let events = logs.events();
        let [event] = events.as_slice() else {
            panic!("expected one line, got {events:?}");
        };
        assert_eq!(event.level, tracing::Level::WARN);
        assert_eq!(event.message(), "a run ended with an error");
        assert_eq!(event.fields["run_id"], "r1");
        assert_eq!(event.fields["class"], "Some(Permanent)");
        assert_eq!(event.fields["provider_code"], "credential_host_not_allowed");
        assert!(!format!("{event:?}").contains("own words"), "{event:?}");
    }

    /// A revert takes back records appended without a barrier, and their events with them.
    #[test]
    fn a_revert_drops_events_not_yet_durable() {
        let sink = Arc::new(Recorded::default());
        let mut projector = projector(Arc::clone(&sink));
        projector.appended(Appended::Records {
            first: 3,
            records: &[pause(Some(5))],
            durable: false,
        });
        projector.appended(Appended::Replaced);
        projector.appended(Appended::Synced);
        let handed = std::mem::take(&mut *sink.0.lock().unwrap());
        assert!(handed.iter().all(|(_, events)| events.is_empty()));
    }
}
