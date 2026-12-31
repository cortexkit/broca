//! Cancellation evidence for held calls on the session store, without reading the transcript.
//!
//! A call whose withdrawal is `owed` for another reason, by what its outbox row says, needs no
//! such evidence: only its run's plan is read, for how to name the session to the provider.

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

use broca_core::tool_plane::LateResultRegistration;
use broca_protocol::{BindIdentity, RunFinishReason};
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::record::{CallOutcome, CancelPoint, Record};
use broca_session_store::session::{LedgerTail, Position, Session, StoredLedger};
use cortexkit_role_llm_runner::run::cancel_reason::PERSON_STOPPED;

use crate::store_open::{triple, view_error, StoreRuntime};

const MAX_MEMO_ENTRIES: usize = 1024;

type Identities = HashMap<String, Result<Option<Identity>, String>>;

#[derive(Clone)]
pub(super) struct Identity {
    pub session_identity: bool,
    pub reason: Option<String>,
}

impl From<bool> for Identity {
    fn from(session_identity: bool) -> Self {
        Self {
            session_identity,
            reason: None,
        }
    }
}

/// A withdrawal can wait through many retries. Keep its answer, not the records used to read it.
#[derive(Default)]
pub(super) struct CancellationMemo(Mutex<HashMap<(BindIdentity, String), Answer>>);

#[derive(Clone)]
struct Answer {
    class: StorageClass,
    position: Position,
    identity: Option<Identity>,
}

impl CancellationMemo {
    pub(super) fn forget(&self, call: &LateResultRegistration) {
        self.forget_calls(&call.bind, std::iter::once(call.call_key.as_str()));
    }

    pub(super) fn forget_calls<'a>(
        &self,
        bind: &BindIdentity,
        calls: impl Iterator<Item = &'a str>,
    ) {
        let mut memo = self.0.lock().expect("cancellation memo");
        for key in calls {
            memo.remove(&(bind.clone(), key.to_owned()));
        }
    }

    fn candidates(&self, calls: &[LateResultRegistration]) -> HashMap<String, Answer> {
        let memo = self.0.lock().expect("cancellation memo");
        calls
            .iter()
            .filter_map(|call| {
                memo.get(&(call.bind.clone(), call.call_key.clone()))
                    .map(|answer| (call.call_key.clone(), answer.clone()))
            })
            .collect()
    }

    fn remember(&self, call: &LateResultRegistration, answer: Answer) {
        let mut memo = self.0.lock().expect("cancellation memo");
        let room = memo.len() < MAX_MEMO_ENTRIES;
        match memo.entry((call.bind.clone(), call.call_key.clone())) {
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                entry.insert(answer);
            }
            std::collections::hash_map::Entry::Vacant(entry) if room => {
                entry.insert(answer);
            }
            _ => {}
        }
    }
}

pub(super) async fn cancellation_identity(
    memo: &CancellationMemo,
    runtime: &StoreRuntime,
    call: &LateResultRegistration,
    owed: &HashSet<String>,
) -> Result<Option<Identity>, String> {
    let calls = std::slice::from_ref(call);
    let mut identities = cancellation_identities(memo, runtime, calls, owed).await?;
    identities
        .remove(&call.call_key)
        .unwrap_or_else(|| Err("withdrawal dispatch intent is missing".into()))
}

/// [`cancellation_identity`] for several calls of one session, by call key, from one read of
/// its ledger: back to the oldest of their intents, not once per call.
pub(super) async fn cancellation_identities(
    memo: &CancellationMemo,
    runtime: &StoreRuntime,
    calls: &[LateResultRegistration],
    owed: &HashSet<String>,
) -> Result<Identities, String> {
    let Some(first) = calls.first() else {
        return Ok(Identities::new());
    };
    let bind = &first.bind;
    let class = runtime
        .class_of(bind)
        .map_err(|error| error.to_string())?
        .ok_or("withdrawal session is missing")?;
    let backend = runtime.class_backend(class);
    let addr = SessionAddr(broca_core::session_addr(bind));
    let mut identities = Identities::new();
    let mut candidates = memo.candidates(calls);
    // The row can say that a withdrawal is owed since the ledger was read, at the same position.
    candidates.retain(|key, answer| answer.identity.is_some() || !owed.contains(key));
    let memo_position = if candidates.is_empty() {
        None
    } else {
        // A negative answer can become positive after a cancel. A seal, revert or replacement
        // can also change what is readable. Only reuse evidence from the current stored position.
        Session::stored_position(&backend, &addr, runtime.deployment())
            .await
            .ok()
            .flatten()
    };
    if let Some(position) = memo_position {
        identities.extend(candidates.into_iter().filter_map(|(key, answer)| {
            (answer.class == class && answer.position == position)
                .then_some((key, Ok(answer.identity)))
        }));
    }
    if calls
        .iter()
        .all(|call| identities.contains_key(&call.call_key))
    {
        return Ok(identities);
    }
    // The writer can advance between the memo probe and pinning either ledger. Keep the whole
    // batch on that ledger's position rather than mixing answers from two snapshots.
    let unseen = |position| {
        calls
            .iter()
            .map(|call| call.call_key.as_str())
            .filter(|key| memo_position != Some(position) || !identities.contains_key(*key))
            .collect::<HashSet<_>>()
    };
    let triple = triple(bind);
    let _slot = crate::closed_view_load::acquire(&addr.0, "withdrawal.cancellation").await;
    let mut tail = async {
        let projected = async {
            let ledger = Box::pin(StoredLedger::project_at(
                runtime.class_backend(class),
                addr.clone(),
                &triple,
                runtime.deployment(),
                None,
                cancellation_record,
                &[],
            ))
            .await?
            .ok_or(broca_session_store::session::SessionError::Missing)?;
            let keys = unseen(ledger.position());
            ledger.ledger_tail_until(stop_at_intents(keys)).await
        }
        .await;
        if let Ok(tail) = projected {
            return Ok(tail);
        }
        tracing::debug!(session = %addr.0, "withdrawal cancellation projection fell back to the full ledger");
        let ledger = StoredLedger::open(backend, addr.clone(), &triple, runtime.deployment())
            .await
            .map_err(|error| view_error(bind, error).to_string())?
            .ok_or("withdrawal session is missing")?;
        let keys = unseen(ledger.position());
        ledger.ledger_tail_until(stop_at_intents(keys)).await
            .map_err(|error| view_error(bind, error).to_string())
    }
    .await?;
    if memo_position != Some(tail.position()) {
        identities.clear();
    }
    for call in calls {
        if identities.contains_key(&call.call_key) {
            continue;
        }
        let owed = owed.contains(&call.call_key);
        let identity = call_identity(runtime, class, &mut tail, call, owed).await;
        if let Ok(identity) = &identity {
            memo.remember(
                call,
                Answer {
                    class,
                    position: tail.position(),
                    identity: identity.clone(),
                },
            );
        }
        identities.insert(call.call_key.clone(), identity);
    }
    Ok(identities)
}

fn cancellation_record(record: Record) -> Option<Record> {
    match record {
        Record::HarnessHeldResult(saved) => Some(crate::late_results_puller::without_output(saved)),
        record => crate::late_results_puller::withdrawal_record(record),
    }
}

/// A boundary cancellation can precede the tool intent: walk back to the run's start, not
/// just the intent, before deciding whether it carries a reason.
fn stop_at_intents(mut unseen: HashSet<&str>) -> impl FnMut(&Record) -> bool + '_ {
    let mut runs = HashSet::new();
    move |record| match record {
        Record::ToolIntent(intent) => {
            if intent
                .call_key
                .as_deref()
                .is_some_and(|key| unseen.remove(key))
            {
                runs.insert(intent.run_id.clone());
            }
            false
        }
        Record::RunStart(start) => {
            runs.remove(&start.run_id) && unseen.is_empty() && runs.is_empty()
        }
        _ => false,
    }
}

/// Whether `call` was cancelled while held, from `tail`, the session's ledger from the
/// newest record back to at least the call's intent. A call whose withdrawal is `owed` anyway
/// skips that check.
async fn call_identity(
    runtime: &StoreRuntime,
    class: StorageClass,
    tail: &mut LedgerTail<LocalBackend>,
    call: &LateResultRegistration,
    owed: bool,
) -> Result<Option<Identity>, String> {
    let records = tail.records();
    let Some(at) = records.iter().position(|(_, record)| {
        matches!(record, Record::ToolIntent(intent) if intent.call_key.as_deref() == Some(&call.call_key))
    }) else {
        return Err("withdrawal dispatch intent is missing".into());
    };
    // Newest first: the call's suffix runs from the newest record to its intent.
    let Record::ToolIntent(intent) = &records[at].1 else {
        return Err("withdrawal dispatch intent is missing".into());
    };
    let held = records.iter().find_map(|(_, record)| match record {
        Record::ToolHeld(held)
            if held.call_key == call.call_key
                && held.batch_id == intent.batch_id
                && held.tool_call_id == intent.tool_call_id =>
        {
            Some(held)
        }
        _ => None,
    });
    let terminal = records.iter().find_map(|(seq, record)| match record {
        Record::ToolOutcome(outcome)
            if outcome.run_id == intent.run_id
                && outcome.batch_id == intent.batch_id
                && outcome.tool_call_id == intent.tool_call_id =>
        {
            Some((seq, outcome))
        }
        _ => None,
    });
    let end = records.iter().find_map(|(_, record)| match record {
        Record::RunEnd(end) if end.run_id == intent.run_id => Some(end.reason),
        _ => None,
    });
    let cancelled = end == Some(RunFinishReason::Cancelled);
    let cancels = records
        .iter()
        .rev()
        .filter_map(|(seq, record)| match record {
            Record::CancelRequest(cancel) if cancel.run_id == intent.run_id => Some((*seq, cancel)),
            _ => None,
        });
    let stop = cancels
        .clone()
        .find_map(|(seq, cancel)| cancel.reason.as_deref().map(|reason| (seq, reason)));
    let now = cancels
        .clone()
        .find_map(|(seq, cancel)| (cancel.at == CancelPoint::Now).then_some(seq));
    // The terminal clears the saved answer from the open batch, but the ledger retains evidence
    // that the provider already answered. This call doesn't need a withdrawal.
    let answered = records.iter().any(|(_, record)| {
        matches!(record, Record::HarnessHeldResult(saved)
            if saved.call_key == call.call_key && saved.run_id == intent.run_id
            && saved.batch_id == intent.batch_id && saved.tool_call_id == intent.tool_call_id
            && broca_protocol::same_module(&saved.module, &call.module))
    });
    let shown = held.is_some()
        && cancelled
        && !answered
        && terminal.is_some_and(|(_, outcome)| {
            outcome.outcome == CallOutcome::Interrupted
                && outcome.reason.as_deref() == Some("provider_held_cancelled")
        });
    // A cancelled original request leaves no final provider result. Its synthetic outcome does not
    // retire the withdrawal, and the same intent is owed after a crash before close-out.
    let person_stop = stop.filter(|(_, reason)| *reason == PERSON_STOPPED);
    let live_cut = held.is_none()
        && person_stop.is_some_and(|(at, _)| {
            (cancelled || (end.is_none() && now.is_some()))
                && terminal.is_none_or(|(seq, outcome)| {
                    *seq > now.unwrap_or(at)
                        && outcome.outcome == CallOutcome::Unknown
                        && outcome.yielded_by.is_none()
                })
        });
    if !owed && !shown && !live_cut {
        return Ok(None);
    }
    // A held call the run still waited on is withdrawn for the same reason as a live call.
    // A yielded call does not owe a withdrawal; a scope ending does not carry a Stop reason.
    let reason = (!owed)
        .then_some(stop)
        .flatten()
        .map(|(_, reason)| reason.to_owned());
    let run_id = intent.run_id.clone();
    let start = tail
        .find_run_start(&run_id)
        .await
        .map_err(|error| format!("{error:?}"))?
        .ok_or("withdrawal run start is missing")?;
    let admission = broca_session_loop::run::admission_of_start(
        &start,
        runtime.parts_for(class, tail.cipher()),
    )
    .map_err(|error| format!("withdrawal plan is unreadable: {error:?}"))?;
    let session_identity = match admission.manifest.as_deref() {
        Some(manifest) => broca_core::ToolManifest::from_tools(Vec::new())
            .with_plan_manifest(manifest)
            .map(|manifest| manifest.uses_session_identity(&call.module))
            .map_err(|error| format!("withdrawal plan is unreadable: {error}"))?,
        None => false,
    };
    Ok(Some(Identity {
        session_identity,
        reason,
    }))
}
