//! The admission ids this process gives routing.
//!
//! A run's admission id is its run id. Routing answers the same id with the same request with its
//! first answer again, and refuses the same id with another request as `admission_conflict`. So an
//! admission that was released, because the send it was granted for started no run, can't be asked
//! for again under that id: the send's next ask gets a new one. The id that a run started with is
//! part of its account decision, which every later report and question reads it from.
//!
//! A run that hasn't started can be asked for again with another request, too: a queued send whose
//! sign-in couldn't be read for a moment asks again after a wait, and the accounts it offers or
//! the time it would wait for one can have changed. Routing then answers `admission_conflict`. No
//! run uses the earlier admission, so the same ask goes out once more under a new id. That
//! admission isn't given back: it lapses at routing.
//!
//! New ids are remembered in memory only. After a restart a repeated send asks under its run id
//! again. If its request changed since, that is such a conflict. If it didn't, routing repeats its
//! first answer, which names an admission that may be finished already: routing then doesn't count
//! the run against its account.
//!
//! At a spending limit, a run pauses until the person approves the spending. The pause can only
//! keep a request made under the run id (`RoutingAdmission`). So a run that asked under a new id
//! doesn't pause. It is refused, and a queued send ends with that refusal.

use super::*;

use std::collections::VecDeque;

/// How many runs' new ids are kept, more than enough for the sends that a caller may repeat.
const REMEMBERED: usize = 256;
/// Routing takes at most 128 characters.
const LONGEST_RUN_ID: usize = 128 - 1 - SUFFIX;
const SUFFIX: usize = 16;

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
    let mut bytes = [0_u8; SUFFIX / 2];
    getrandom::fill(&mut bytes).expect("the system gives random bytes");
    let run: String = run_id.chars().take(LONGEST_RUN_ID).collect();
    format!("{run}:{:016x}", u64::from_be_bytes(bytes))
}

/// Whether `admission_id` was given to run `run_id` itself, not to an earlier run whose account it
/// goes on using.
pub(super) fn is_of_run(admission_id: &str, run_id: &str) -> bool {
    admission_id == run_id
        || admission_id.rsplit_once(':').is_some_and(|(run, suffix)| {
            suffix.len() == SUFFIX
                && suffix.bytes().all(|byte| byte.is_ascii_hexdigit())
                && run.chars().eq(run_id.chars().take(LONGEST_RUN_ID))
        })
}

/// What a client asks routing for accounts for.
#[derive(Clone, Default)]
pub(super) enum AsksFor {
    #[default]
    AnyRun,
    /// A run that hasn't started.
    Unstarted,
    /// A run that started under this admission id.
    Started(String),
}

impl RoutingClient {
    /// This client for a run that hasn't started.
    pub fn for_unstarted_run(&self) -> Self {
        Self {
            asks_for: AsksFor::Unstarted,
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
            AsksFor::Unstarted => self.new_ids.get(run_id),
            AsksFor::Started(id) => Some(id.clone()),
        }
        .unwrap_or_else(|| admission_id(run_id))
    }

    /// A new id to ask under once more after `outcome`, or `None` to keep that answer. The caller
    /// asks this once for each ask, so a conflict under an id made a moment ago is an answer.
    pub(super) fn id_after_conflict(
        &self,
        run_id: &str,
        outcome: &AccountForOutcome,
    ) -> Option<String> {
        let unstarted = matches!(self.asks_for, AsksFor::Unstarted);
        let conflict = matches!(outcome, AccountForOutcome::Refused(refusal)
            if refusal.routing_code == "admission_conflict");
        (unstarted && conflict).then(|| {
            tracing::info!(
                target: "accounts",
                run_id,
                "routing knows the run's admission id with another request; asking under a new id"
            );
            self.new_ids.renew(run_id)
        })
    }

    /// Releases `admission_id`, which routing granted for a send that started no run. The report
    /// goes on by itself when the caller stops waiting for it.
    pub fn release_unstarted(
        self: &Arc<Self>,
        run_id: &str,
        admission_id: &str,
    ) -> tokio::task::JoinHandle<()> {
        self.new_ids.renew(run_id);
        let event_id = format!("{admission_id}:run_finished");
        let mut body = report("run_finished", &event_id, admission_id);
        body.insert("run_id".into(), json!(run_id));
        let client = Arc::clone(self);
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
    fn a_new_id_names_its_run_and_fits_routings_limit() {
        let long = "ä".repeat(300);
        for run_id in ["run", "run:0123456789abcdef", long.as_str()] {
            let ids = NewAdmissionIds::default();
            assert_eq!(ids.get(run_id), None);
            let first = ids.renew(run_id);
            assert!(first.chars().count() <= 128, "{first}");
            assert!(is_of_run(&first, run_id));
            assert!(!is_of_run(&first, "other"));
            let second = ids.renew(run_id);
            assert_ne!(second, first);
            assert_eq!(ids.get(run_id), Some(second));
        }
        assert!(is_of_run("run", "run"));
        assert!(!is_of_run("run:step-1", "run"));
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
