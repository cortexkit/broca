//! The admission ids this process gives routing.
//!
//! A run's admission id is its run id. For a request with `caller`, routing answers the same id
//! with its first grant, with its hold, again unless one of the members it compares for an
//! admission changed: `provider`, `model`, `affinity_model`, `conversation_key`, `mode`,
//! `expected_pin`, `requested_account`, `preferred_existing_account`, `pool`,
//! `parent_conversation_key`, `service_tier`, `warm_credential`, `fork_of` or `head_turn`. Only a
//! changed member of that list brings `admission_conflict`. `candidates` and `view_digest` are
//! not in it, so a changed list of keys alone gets the first grant again, not a conflict. An
//! admission that was released, because the send it was granted for started no run, is not asked
//! for again under that id: routing would repeat an admission already reported ended, and no
//! longer counts the run against an account for it. So a released admission's next ask gets a
//! new id. The id that a run started with is part of its account decision, which every later
//! report and question reads it from.
//!
//! Routing can also know the id of a run that hasn't started when this process doesn't: its answer
//! came too late, or the process restarted since. When the send asks again, a member routing
//! compares can have changed: `service_tier`, for one, is resolved anew from the session's model
//! selection on each fresh try when the caller omitted it. Then routing answers
//! `admission_conflict`. No run uses the earlier admission, so it's given back, and the same ask
//! goes out once more under a new id. Routing takes the admission id alone for that: the run never
//! reported its start, and this process doesn't know what the admission granted.
//!
//! New ids are remembered in memory only. After a restart a repeated send asks under its run id
//! again. If a compared member changed since, that is such a conflict. If only an uncompared one
//! did, routing repeats its first answer, which names an admission that may be finished already:
//! routing then doesn't count the run against its account.
//!
//! On a paid key, routing places the run's spending hold under the admission id. So the run's own
//! questions about the hold and its usage facts name that id, too (`broca_records::admission_id`).
//!
//! At a spending limit, a run pauses until the person approves the spending. The pause can only
//! keep a request made under the run id (`RoutingAdmission`). So a run that asked under a new id
//! doesn't pause. It is refused, and a queued send ends with that refusal.

use super::*;

use std::collections::VecDeque;

use broca_records::admission_id::{is_of_run, second_admission_id};

/// How many runs' new ids are kept, more than enough for the sends that a caller may repeat.
const REMEMBERED: usize = 256;

/// Each run id with the new id that its next ask uses, oldest first.
#[derive(Default)]
pub(super) struct NewAdmissionIds(Mutex<VecDeque<(String, String)>>);

impl NewAdmissionIds {
    fn get(&self, run_id: &str) -> Option<String> {
        let ids = self.0.lock().unwrap();
        ids.iter()
            .find(|(run, _)| run == run_id)
            .map(|(_, id)| id.clone())
    }

    /// Gives the next ask for `run_id` an id that was never used.
    pub(super) fn renew(&self, run_id: &str) -> String {
        let id = new_id(run_id);
        let mut ids = self.0.lock().unwrap();
        ids.retain(|(run, _)| run != run_id);
        ids.push_back((run_id.to_owned(), id.clone()));
        if ids.len() > REMEMBERED {
            ids.pop_front();
        }
        id
    }
}

fn new_id(run_id: &str) -> String {
    let mut bytes = [0_u8; 8];
    getrandom::fill(&mut bytes).expect("the system gives random bytes");
    second_admission_id(run_id, u64::from_be_bytes(bytes))
}

/// What a client asks routing for accounts for.
#[derive(Clone, Default)]
pub(super) enum AsksFor {
    #[default]
    AnyRun,
    /// A run that hasn't started. `reports` tells routing about an admission it leaves unused. That
    /// can take longer than the session whose route the ask itself uses.
    Unstarted { reports: Arc<dyn RoutingTransport> },
    /// A run that started under this admission id.
    Started(String),
}

impl RoutingClient {
    /// This client for a run that hasn't started. Reports go out on this client's own transport,
    /// also when the ask goes out on a session's ([`Self::for_session`]).
    pub fn for_unstarted_run(&self) -> Self {
        Self {
            asks_for: AsksFor::Unstarted {
                reports: Arc::clone(&self.transport),
            },
            ..self.clone()
        }
    }

    /// This client for run `run_id`, which started under `admission_id`.
    pub fn for_started_run(&self, run_id: &str, admission_id: Option<&str>) -> Cow<'_, Self> {
        match admission_id.filter(|id| *id != run_id && is_of_run(id, run_id)) {
            Some(id) => Cow::Owned(Self {
                asks_for: AsksFor::Started(id.to_owned()),
                ..self.clone()
            }),
            None => Cow::Borrowed(self),
        }
    }

    pub(super) fn admission_id_of(&self, run_id: &str) -> String {
        match &self.asks_for {
            AsksFor::AnyRun => None,
            AsksFor::Unstarted { .. } => self.new_ids.get(run_id),
            AsksFor::Started(id) => Some(id.clone()),
        }
        .unwrap_or_else(|| admission_id(run_id))
    }

    /// A new id to ask under once more after `outcome`, the answer to an ask under `admission_id`,
    /// or `None` to keep that answer. Gives back what routing granted under `admission_id` before.
    /// The caller asks this once for each ask, so a conflict under an id made a moment ago is an
    /// answer.
    pub(super) fn id_after_conflict(
        &self,
        run_id: &str,
        admission_id: &str,
        outcome: &AccountForOutcome,
    ) -> Option<String> {
        let AsksFor::Unstarted { reports } = &self.asks_for else {
            return None;
        };
        let conflict = matches!(outcome, AccountForOutcome::Refused(refusal)
            if refusal.routing_code == "admission_conflict");
        conflict.then(|| {
            tracing::info!(
                target: "accounts",
                run_id,
                "routing knows the run's admission id with another request; asking under a new id"
            );
            // The report must still arrive after the session's own route, which carried the ask,
            // has closed, so it goes on the client's own transport.
            let reporting = Self {
                transport: Arc::clone(reports),
                ..self.clone()
            };
            reporting.give_back(run_id, admission_id);
            self.new_ids.renew(run_id)
        })
    }

    /// Releases `admission_id`, which routing granted for a send that started no run. The report
    /// goes on by itself when the caller stops waiting for it.
    pub fn release_unstarted(
        &self,
        run_id: &str,
        admission_id: &str,
    ) -> tokio::task::JoinHandle<()> {
        self.new_ids.renew(run_id);
        self.give_back(run_id, admission_id)
    }

    /// Reports the end of `admission_id`, under which nothing was sent, from a task of its own.
    fn give_back(&self, run_id: &str, admission_id: &str) -> tokio::task::JoinHandle<()> {
        let event_id = format!("{admission_id}:run_finished");
        let mut body = report("run_finished", &event_id, admission_id);
        body.insert("run_id".into(), json!(run_id));
        let client = self.clone();
        tokio::spawn(async move {
            client
                .observe_until_taken(Value::Object(body), &mut None)
                .await;
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_new_id_names_its_run_and_was_never_used() {
        let ids = NewAdmissionIds::default();
        assert_eq!(ids.get("run"), None);
        let first = ids.renew("run");
        assert!(is_of_run(&first, "run"));
        let second = ids.renew("run");
        assert_ne!(second, first);
        assert_eq!(ids.get("run"), Some(second));
    }

    #[test]
    fn only_the_latest_new_ids_are_kept() {
        let ids = NewAdmissionIds::default();
        for run in 0..=REMEMBERED {
            ids.renew(&run.to_string());
        }
        assert_eq!(ids.get("0"), None);
        assert!(ids.get("1").is_some());
        assert_eq!(ids.0.lock().unwrap().len(), REMEMBERED);
    }
}
