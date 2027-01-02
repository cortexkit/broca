use std::{
    collections::HashMap,
    sync::{atomic::AtomicU64, Arc, Mutex},
};

use broca_core::AuthSelection;
use broca_module_serve::account_routing::{RoutingClient, RunReporter};
use broca_protocol::ModelAttempt;

type CredentialUseKey = (String, Option<String>, Option<String>);
#[derive(Default)]
pub(in crate::executor) struct SentCredentials {
    versions: HashMap<CredentialUseKey, u64>,
    pub(in crate::executor) last: Option<(broca_core::AuthSelection, u64)>,
}

impl SentCredentials {
    fn key(selection: &broca_core::AuthSelection) -> CredentialUseKey {
        (
            selection.credential_id.clone(),
            selection.account_ref.clone(),
            selection
                .account_decision
                .as_ref()
                .and_then(|decision| decision.decision_id.clone()),
        )
    }
    pub(in crate::executor) fn prepared(
        &mut self,
        selection: Option<&broca_core::AuthSelection>,
        version: Option<u64>,
    ) {
        if let (Some(selection), Some(version)) = (selection, version) {
            self.versions.insert(Self::key(selection), version);
        }
    }
    pub(in crate::executor) fn attempted(
        &mut self,
        selection: Option<&broca_core::AuthSelection>,
        attempt: &broca_protocol::ModelAttempt,
    ) {
        let Some(selection) = selection else {
            return;
        };
        let key = Self::key(selection);
        let version = attempt
            .credential_refresh
            .as_ref()
            .and_then(|refresh| refresh.record_version)
            .or_else(|| self.versions.get(&key).copied());
        if let Some(version) = version {
            self.versions.insert(key, version);
            self.last = Some((selection.clone(), version));
        }
    }
}

/// Forward routing observations and retain the credential version of actual attempts.
pub(in crate::executor) struct StoreAccountReports {
    pub(in crate::executor) routing: Option<Arc<broca_module_serve::account_routing::RunReporter>>,
    pub(in crate::executor) sent: Arc<std::sync::Mutex<SentCredentials>>,
    pub(in crate::executor) model: Option<Reports>,
}

impl broca_session_loop::AccountReports for StoreAccountReports {
    fn admission_replaced(&self, selection: &broca_core::AuthSelection) {
        let current = self
            .model
            .as_ref()
            .and_then(|model| model.replaced(selection));
        if let Some(reporter) = current.as_ref().or(self.routing.as_ref()) {
            reporter.key_search_replaced(selection);
        }
    }

    fn run_started(&self, _event_id: &str, seq: u64) {
        if let Some(reporter) = &self.routing {
            broca_core::AccountReporter::run_started(&**reporter, seq);
        }
    }

    fn attempt_recorded(&self, _event_id: &str, seq: u64, attempt: &broca_protocol::ModelAttempt) {
        if let Some(reporter) = &self.routing {
            broca_core::AccountReporter::attempt_recorded(&**reporter, seq, attempt);
        }
    }

    fn attempt_recorded_on(
        &self,
        _event_id: &str,
        seq: u64,
        attempt: &broca_protocol::ModelAttempt,
        selection: Option<&broca_core::AuthSelection>,
    ) {
        self.sent.lock().unwrap().attempted(selection, attempt);
        if let Some(model) = &self.model {
            if let Some(reporter) = model.attempt(selection, attempt) {
                reporter.attempt_recorded_on(seq, attempt, selection);
                return;
            }
        }
        if let Some(reporter) = &self.routing {
            reporter.attempt_recorded_on(seq, attempt, selection);
        }
    }

    fn account_moved(&self, _event_id: &str, seq: u64, selection: &broca_core::AuthSelection) {
        let current = self
            .model
            .as_ref()
            .and_then(|model| model.reporter(Some(selection)));
        if let Some(reporter) = current.as_ref().or(self.routing.as_ref()) {
            reporter.moved(seq, selection);
        }
    }

    fn prepaid_attempt_recorded(
        &self,
        event_id: &str,
        seq: u64,
        attempt: &ModelAttempt,
        selection: Option<&broca_core::AuthSelection>,
    ) {
        // The continuation reports this attempt under its own durable id, not at RunEnd.
        let mut attempt = attempt.clone();
        attempt.account_observation.empty_balance_proof = None;
        self.attempt_recorded_on(event_id, seq, &attempt, selection);
    }

    fn finish_admission(&self, seq: u64, selection: &broca_core::AuthSelection) -> bool {
        self.model
            .as_ref()
            .is_some_and(|model| model.finish(seq, selection, self.routing.as_ref()))
    }

    fn model_admitted(&self, seq: u64, selection: &broca_core::AuthSelection) {
        if let Some(model) = &self.model {
            model.start(seq, selection);
        }
    }
}

pub(in crate::executor) struct Reports {
    client: Arc<RoutingClient>,
    durable: Arc<AtomicU64>,
    history: String,
    run: String,
    inner: Mutex<Placements>,
}

#[derive(Default)]
struct Placements {
    original_used: bool,
    original_ended: bool,
    current: Option<(String, Arc<RunReporter>)>,
    retired: std::collections::HashMap<String, Arc<RunReporter>>,
    finishes: Vec<tokio::sync::oneshot::Receiver<bool>>,
}

impl Reports {
    pub(in crate::executor) fn new(
        client: Arc<RoutingClient>,
        durable: Arc<AtomicU64>,
        history: String,
        run: String,
        original_used: bool,
    ) -> Self {
        Self {
            client,
            durable,
            history,
            run,
            inner: Mutex::new(Placements {
                original_used,
                ..Placements::default()
            }),
        }
    }

    pub(in crate::executor) fn start(&self, seq: u64, selection: &AuthSelection) {
        let Some(decision) = selection.account_decision.as_ref() else {
            return;
        };
        let Some(reporter) = RunReporter::start_for_decision(
            self.client.clone(),
            decision,
            self.run.clone(),
            None,
            self.durable.clone(),
            Some(self.history.clone()),
        ) else {
            return;
        };
        if let Some(account) = &selection.account_ref {
            reporter.admitted_on(account.clone(), selection.credential_id.clone());
        }
        broca_core::AccountReporter::run_started(&*reporter, seq);
        let Some(id) = &decision.admission_id else {
            return;
        };
        let mut inner = self.inner.lock().unwrap();
        if let Some((id, previous)) = inner.current.replace((id.clone(), reporter)) {
            inner.retired.insert(id, previous);
        }
    }

    /// The chosen model goes on with another key, under the admission `selection` names. Its
    /// reporter stays the same and is found under the new name.
    fn replaced(&self, selection: &AuthSelection) -> Option<Arc<RunReporter>> {
        let id = admission_id(Some(selection))?;
        let mut inner = self.inner.lock().unwrap();
        let (current, reporter) = inner.current.as_mut()?;
        *current = id.to_owned();
        Some(reporter.clone())
    }

    pub(in crate::executor) fn attempt(
        &self,
        selection: Option<&AuthSelection>,
        attempt: &ModelAttempt,
    ) -> Option<Arc<RunReporter>> {
        let id = admission_id(selection)?;
        let mut inner = self.inner.lock().unwrap();
        if let Some(reporter) = lookup(&inner, id) {
            return Some(reporter.clone());
        }
        inner.original_used |= attempt.sent_at_ms.is_some();
        None
    }

    pub(in crate::executor) fn reporter(
        &self,
        selection: Option<&AuthSelection>,
    ) -> Option<Arc<RunReporter>> {
        lookup(&self.inner.lock().unwrap(), admission_id(selection)?).cloned()
    }

    pub(in crate::executor) fn finish(
        &self,
        seq: u64,
        selection: &AuthSelection,
        original: Option<&Arc<RunReporter>>,
    ) -> bool {
        let Some(id) = admission_id(Some(selection)) else {
            return false;
        };
        if !broca_records::admission_id::is_of_run(id, &self.run) {
            return false;
        }
        let mut inner = self.inner.lock().unwrap();
        if let Some(reporter) = inner.retired.remove(id).or_else(|| {
            inner
                .current
                .take_if(|(current, _)| current == id)
                .map(|(_, reporter)| reporter)
        }) {
            inner.finishes.push(reporter.finish_placement(seq));
            return true;
        }
        if inner.original_ended {
            return true;
        }
        inner.original_ended = true;
        if let Some(reporter) = original.filter(|_| inner.original_used) {
            inner.finishes.push(reporter.finish_placement(seq));
            true
        } else {
            false
        }
    }

    pub(in crate::executor) async fn wait_for_finishes(&self) -> bool {
        let pending = std::mem::take(&mut self.inner.lock().unwrap().finishes);
        let mut acknowledged = !pending.is_empty();
        for reply in pending {
            acknowledged &= reply.await.unwrap_or(false);
        }
        acknowledged
    }
}

fn admission_id(selection: Option<&AuthSelection>) -> Option<&str> {
    selection?
        .account_decision
        .as_ref()?
        .admission_id
        .as_deref()
}

fn lookup<'a>(inner: &'a Placements, id: &str) -> Option<&'a Arc<RunReporter>> {
    inner
        .current
        .as_ref()
        .filter(|(current, _)| current == id)
        .map(|(_, reporter)| reporter)
        .or_else(|| inner.retired.get(id))
}
