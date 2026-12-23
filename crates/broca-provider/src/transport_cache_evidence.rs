//! Request-prefix comparisons shared by project root, harness, and session name.

use super::*;
use crate::cache_evidence::{compare_fingerprints, fingerprint, RequestFingerprint, TtlKind, View};
use crate::wire::{CacheClass, CacheTtl, MOONSHOT_HOUR_MS};
use broca_core::provider::CacheEvidenceSource;
use broca_records::account_identity::same_account;
use std::{collections::HashMap, sync::Mutex};

#[path = "cache_evidence_file.rs"]
pub mod files;

impl ProviderHttpClient {
    pub fn session_accepted_send_evidence(
        &self,
        session: &broca_protocol::BindIdentity,
        account: &str,
    ) -> broca_core::provider::AcceptedSendEvidence {
        self.cache_sessions.evidence(session, account)
    }

    /// Seed one account before routing admission, without acquiring its WebSocket lease.
    pub fn seed_session_accepted_send(
        &self,
        session: &broca_protocol::BindIdentity,
        account: &str,
        evidence: broca_core::provider::AcceptedSendEvidence,
    ) {
        self.cache_sessions
            .bind(session)
            .seed_accepted_send(account, evidence);
    }

    /// Read accepted-attempt evidence without loading a session or reading its log.
    /// `None` means not loaded in this process; `Some(None)` means loaded with no accepted
    /// send on this account. This distinction lets admission count conservative cold starts.
    pub fn session_last_accepted_at_ms(
        &self,
        session: &broca_protocol::BindIdentity,
        account: &str,
    ) -> Option<Option<u64>> {
        self.cache_sessions.accepted_at_ms(session, account)
    }

    /// Save restart diagnostics without holding up shutdown past its deadline.
    pub async fn save_cache_evidence(&self, deadline: tokio::time::Instant) {
        self.cache_sessions.save(deadline).await;
    }

    pub fn forget_cache_evidence(&self, session: &broca_protocol::BindIdentity) {
        self.cache_sessions.forget(session);
    }
}

#[derive(Clone, Default)]
pub(super) struct Sessions(
    Arc<Mutex<HashMap<broca_protocol::BindIdentity, Arc<Session>>>>,
    Arc<AtomicBool>,
);

impl std::fmt::Debug for Sessions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CacheEvidenceSessions")
            .finish_non_exhaustive()
    }
}

impl Sessions {
    pub(super) fn evidence(
        &self,
        bind: &broca_protocol::BindIdentity,
        account: &str,
    ) -> broca_core::provider::AcceptedSendEvidence {
        self.0.lock().unwrap().get(bind).map_or(
            broca_core::provider::AcceptedSendEvidence::NotLoaded,
            |session| session.0.lock().unwrap().accepted_evidence(account),
        )
    }

    pub(super) fn accepted_at_ms(
        &self,
        bind: &broca_protocol::BindIdentity,
        account: &str,
    ) -> Option<Option<u64>> {
        let sessions = self.0.lock().unwrap();
        let session = sessions.get(bind)?;
        let state = session.0.lock().unwrap();
        state.accepted_evidence(account).loaded_at_ms()
    }

    pub(super) fn bind(&self, bind: &broca_protocol::BindIdentity) -> Arc<Session> {
        self.0
            .lock()
            .unwrap()
            .entry(bind.clone())
            .or_default()
            .clone()
    }

    pub(super) async fn save(&self, deadline: tokio::time::Instant) {
        if tokio::time::Instant::now() >= deadline || self.1.swap(true, Ordering::Relaxed) {
            return;
        }
        let sessions = self.clone();
        let work = tokio::task::spawn_blocking(move || {
            let sessions: Vec<_> = sessions.0.lock().unwrap().values().cloned().collect();
            for session in sessions {
                if tokio::time::Instant::now() >= deadline {
                    break;
                }
                session.save(deadline);
            }
        });
        let _ = tokio::time::timeout_at(deadline, work).await;
    }

    pub(super) fn forget(&self, bind: &broca_protocol::BindIdentity) {
        if let Some(session) = self.0.lock().unwrap().remove(bind) {
            session.0.lock().unwrap().source = None;
        }
    }
}

#[derive(Default)]
pub(super) struct Session(
    Mutex<State>,
    #[cfg(test)] pub(super) Mutex<Option<Arc<Gate>>>,
);

#[cfg(test)]
#[derive(Default)]
pub(super) struct Gate {
    pub(super) entered: AtomicBool,
    /// How many fingerprint workers have reached the gate.
    pub(super) entries: AtomicUsize,
    open: Mutex<bool>,
    wake: std::sync::Condvar,
}

#[cfg(test)]
impl Gate {
    fn wait(&self) {
        self.entries.fetch_add(1, Ordering::SeqCst);
        self.entered.store(true, Ordering::Release);
        let (open, _) = self
            .wake
            .wait_timeout_while(
                self.open.lock().unwrap(),
                broca_test_support::EVENT_HANG_GUARD,
                |open| !*open,
            )
            .unwrap();
        assert!(*open, "fingerprint test gate was not released");
    }
    pub(super) fn release(&self) {
        *self.open.lock().unwrap() = true;
        self.wake.notify_all();
    }
}

#[derive(Default)]
struct State {
    source: Option<CacheEvidenceSource>,
    cold: bool,
    locator: Option<String>,
    view: Option<u64>,
    previous: Option<Arc<Previous>>,
    digest: Option<String>,
    accepted_by_account: HashMap<String, u64>,
    accepted_evidence: HashMap<String, broca_core::provider::AcceptedSendEvidence>,
}

impl State {
    fn accepted_evidence(&self, account: &str) -> broca_core::provider::AcceptedSendEvidence {
        use broca_core::provider::AcceptedSendEvidence;
        if let Some(sent) = self.last_accepted_at_ms(account) {
            AcceptedSendEvidence::At(sent)
        } else if let Some(evidence) = self.accepted_evidence.get(account) {
            *evidence
        } else {
            AcceptedSendEvidence::NotLoaded
        }
    }

    fn last_accepted_at_ms(&self, account: &str) -> Option<u64> {
        // Only live observations carry the actual served account spelling. A loaded ledger
        // result is evidence for its exact query, not for other spellings that match it.
        let observed = self
            .accepted_by_account
            .iter()
            .filter_map(|(served, sent)| same_account(served, account).then_some(*sent));
        let loaded = self
            .accepted_evidence
            .get(account)
            .and_then(|evidence| evidence.loaded_at_ms().flatten());
        observed.chain(loaded).max()
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Previous {
    fingerprint: RequestFingerprint,
    family: crate::spec::WireFamilyId,
    sent: Option<u64>,
    model: String,
    account: Option<String>,
    ttl: (Option<u64>, TtlKind),
    view: Option<u64>,
}

fn ttl(frozen: &FrozenRenderConfig) -> (Option<u64>, TtlKind) {
    if frozen.asks_moonshot_hour() {
        return (Some(MOONSHOT_HOUR_MS), TtlKind::Explicit);
    }
    match frozen.cache.as_ref().map(|c| &c.class) {
        Some(CacheClass::Markers { ttl, .. }) => (
            Some(match ttl {
                CacheTtl::FiveMinutes => 300_000,
                CacheTtl::OneHour => 3_600_000,
            }),
            TtlKind::Explicit,
        ),
        Some(CacheClass::Hints { retention, .. }) => (
            retention
                .as_deref()
                .filter(|r| *r == "24h")
                .map(|_| 86_400_000),
            TtlKind::Implicit,
        ),
        _ => (
            None,
            if matches!(
                frozen.family_id,
                crate::spec::WireFamilyId::AnthropicMessages
                    | crate::spec::WireFamilyId::BedrockConverse
            ) {
                TtlKind::Explicit
            } else {
                TtlKind::Implicit
            },
        ),
    }
}

impl Session {
    pub(super) fn set_source(&self, source: CacheEvidenceSource) {
        let mut state = self.0.lock().unwrap();
        if state.source.as_ref().is_none_or(|prior| {
            prior.lineage != source.lineage || prior.incarnation != source.incarnation
        }) {
            state.cold = true;
            state.previous = None;
            state.locator = None;
        }
        state.source = Some(source);
    }

    fn save(&self, deadline: tokio::time::Instant) {
        let snapshot = {
            let state = self.0.lock().unwrap();
            let Some(source) = &state.source else { return };
            let pos = *source.position.lock().unwrap();
            let Some((seq, sha256)) = pos.last_cut else {
                return;
            };
            let Some((locator, previous)) = state.locator.as_ref().zip(state.previous.as_ref())
            else {
                return;
            };
            if !pos.synced
                || locator != &format!("{}:{seq}", source.lineage)
                || state.digest.as_deref() != Some(lower_hex(&sha256).as_str())
            {
                return;
            }
            (
                source.clone(),
                files::Header {
                    lineage: source.lineage.clone(),
                    incarnation: source.incarnation.clone(),
                    history_version: pos.history_version,
                    stop_next_seq: pos.next_seq,
                    seq,
                    locator: locator.clone(),
                    request_body_sha256: sha256,
                },
                Arc::clone(previous),
            )
        };
        let (source, header, previous) = snapshot;
        if let Err(error) = files::save(&source.file, &header, &previous, deadline, |temporary| {
            // Retention and moves can disown a session while the blocking write is in flight.
            let state = self.0.lock().unwrap();
            if state
                .source
                .as_ref()
                .is_some_and(|active| Arc::ptr_eq(&active.position, &source.position))
            {
                std::fs::rename(temporary, &source.file)?;
            }
            Ok(())
        }) {
            tracing::debug!(target: "provider", %error, "could not save cache evidence");
        }
    }
    pub(super) fn accepted_send_evidence(
        &self,
        account: &str,
    ) -> broca_core::provider::AcceptedSendEvidence {
        self.0.lock().unwrap().accepted_evidence(account)
    }

    pub(super) fn seed_accepted_send(
        &self,
        account: &str,
        evidence: broca_core::provider::AcceptedSendEvidence,
    ) {
        let mut state = self.0.lock().unwrap();
        let slot = state
            .accepted_evidence
            .entry(account.to_owned())
            .or_insert(evidence);
        if let Some(sent) = slot.loaded_at_ms().flatten() {
            *slot = broca_core::provider::AcceptedSendEvidence::At(
                sent.max(evidence.loaded_at_ms().flatten().unwrap_or(sent)),
            );
        } else {
            *slot = evidence;
        }
    }

    pub(super) fn set_view(&self, view: Option<u64>) {
        self.0.lock().unwrap().view = view;
    }
    pub(super) fn annotate(&self, attempt: &mut ModelAttempt) {
        let mut state = self.0.lock().unwrap();
        note_accepted(
            &mut state.accepted_by_account,
            attempt.http_status,
            attempt.sent_at_ms,
            attempt.served_account_ref.as_deref(),
        );
        if let Some(evidence) = attempt.cache_evidence.as_mut() {
            evidence["compared_to"] =
                serde_json::to_value(&state.locator).expect("locator serializes");
        }
    }

    pub(super) fn last_accepted_at_ms(&self, account: &str) -> Option<u64> {
        self.0.lock().unwrap().last_accepted_at_ms(account)
    }
    pub(super) fn recorded(&self, locator: Option<String>) {
        self.0.lock().unwrap().locator = locator;
    }

    fn finish(
        &self,
        previous: Option<Arc<Previous>>,
        (fingerprint, digest): (Result<RequestFingerprint, String>, Option<String>),
        frozen: &FrozenRenderConfig,
        model: &str,
        sent: Option<u64>,
        account: Option<String>,
    ) -> Option<Box<Value>> {
        let mut state = self.0.lock().unwrap();
        let current = fingerprint.ok().map(|fingerprint| {
            Arc::new(Previous {
                fingerprint,
                family: frozen.family_id,
                sent,
                model: model.to_owned(),
                account,
                ttl: ttl(frozen),
                view: state.view,
            })
        });
        let evidence = previous
            .as_ref()
            .zip(current.as_ref())
            .filter(|(p, c)| p.family == c.family)
            .map(|(p, c)| {
                let mut evidence = compare_fingerprints(&p.fingerprint, &c.fingerprint);
                evidence.idle_gap_ms = p.sent.zip(c.sent).map_or(0, |(a, b)| b.saturating_sub(a));
                (evidence.cache_ttl_ms, evidence.ttl_kind) = p.ttl.clone();
                evidence.model_changed = p.model != c.model;
                evidence.account_changed =
                    p.account
                        .as_ref()
                        .zip(c.account.as_ref())
                        .is_some_and(|(a, b)| {
                            if c.family == crate::spec::WireFamilyId::OpenAiResponsesChatgpt {
                                a != b
                            } else {
                                !same_account(a, b)
                            }
                        });
                evidence.view = (p.view.is_some() || c.view.is_some()).then_some(View {
                    applied: c.view,
                    previous: p.view,
                });
                Box::new(serde_json::to_value(evidence).expect("cache evidence serializes"))
            });
        // Evidence compares model attempts only. Ordinary warms and warms of the original
        // source model after a fallback refresh provider caches, but record no evidence
        // and never replace this predecessor.
        state.previous = current;
        state.digest = digest;
        evidence
    }
}

fn note_accepted(
    accepted: &mut HashMap<String, u64>,
    status: Option<u16>,
    sent: Option<u64>,
    account: Option<&str>,
) {
    if !status.is_some_and(|status| (200..300).contains(&status)) {
        return;
    }
    if let Some((account, sent)) = account.zip(sent) {
        let last = accepted.entry(account.to_owned()).or_insert(sent);
        *last = (*last).max(sent);
    }
}

type Work = tokio::task::JoinHandle<Result<RequestFingerprint, String>>;

/// The fingerprint of one step's request, shared by every attempt of the step. Each attempt
/// sends the same body, so hashing it again, possibly megabytes on a long session, would only
/// repeat work whose answer is already known.
#[derive(Clone, Default)]
pub(super) struct StepFingerprint(Arc<Mutex<Option<Fingerprinting>>>);

enum Fingerprinting {
    Running(Work),
    Done(Result<RequestFingerprint, String>),
}

impl StepFingerprint {
    fn start(&self, request: &PreparedHttpRequest, frozen: &FrozenRenderConfig) {
        let mut state = self.0.lock().unwrap();
        if state.is_some() {
            return;
        }
        let body = request.body.clone();
        let family = frozen.family_id;
        let provenance = request.cache_provenance.clone();
        // No fingerprint work runs before the transport has accepted the request. Even
        // small requests use the blocking pool so hashing cannot postpone stream polling.
        #[cfg(test)]
        let gate = request
            .cache_session
            .as_ref()
            .and_then(|(session, _)| session.1.lock().unwrap().clone());
        *state = Some(Fingerprinting::Running(tokio::task::spawn_blocking(
            move || {
                #[cfg(test)]
                if let Some(gate) = gate {
                    gate.wait();
                }
                fingerprint(family, &body).map(|fingerprint| match provenance {
                    Some(provenance) => fingerprint.with_provenance(&provenance),
                    None => fingerprint,
                })
            },
        )));
    }

    /// The result if it is already known, without waiting for the hashing.
    fn ready(&self) -> Option<Result<RequestFingerprint, String>> {
        match self.0.lock().unwrap().as_ref()? {
            Fingerprinting::Done(result) => Some(result.clone()),
            Fingerprinting::Running(_) => None,
        }
    }

    async fn result(&self) -> Result<RequestFingerprint, String> {
        let work = {
            let mut state = self.0.lock().unwrap();
            match state.take() {
                Some(Fingerprinting::Running(work)) => work,
                Some(Fingerprinting::Done(result)) => {
                    *state = Some(Fingerprinting::Done(result.clone()));
                    return result;
                }
                None => return Err("fingerprint was never started".into()),
            }
        };
        let result = work
            .await
            .unwrap_or_else(|_| Err("fingerprint worker failed".into()));
        *self.0.lock().unwrap() = Some(Fingerprinting::Done(result.clone()));
        result
    }
}

#[derive(Default)]
struct InFlight {
    cold: Option<CacheEvidenceSource>,
    previous: Option<Arc<Previous>>,
    prepared: bool,
}
#[derive(Clone, Default)]
pub(super) struct Pending(Arc<Mutex<InFlight>>, StepFingerprint);

/// One attempt's evidence inputs, taken out of its [`Pending`] so they can be finished away
/// from the attempt.
struct Finishing {
    session: Arc<Session>,
    frozen: Arc<FrozenRenderConfig>,
    model: String,
    fingerprint: StepFingerprint,
    previous: Option<Arc<Previous>>,
    cold: Option<CacheEvidenceSource>,
    digest: Option<String>,
    sent: Option<u64>,
    account: Option<String>,
}

impl Finishing {
    async fn complete(self) -> Option<Box<Value>> {
        let Self {
            session,
            frozen,
            model,
            fingerprint,
            mut previous,
            cold,
            digest,
            sent,
            account,
        } = self;
        if let Some(source) = cold {
            if let Ok(Some((locator, loaded))) =
                tokio::task::spawn_blocking(move || files::take(&source)).await
            {
                session.recorded(Some(locator));
                previous = Some(Arc::new(loaded));
            }
        }
        let result = fingerprint.result().await;
        session.finish(previous, (result, digest), &frozen, &model, sent, account)
    }
}

impl Pending {
    /// An attempt's evidence work that shares `fingerprint` with the step's other attempts.
    pub(super) fn for_step(fingerprint: &StepFingerprint) -> Self {
        Self(Arc::default(), fingerprint.clone())
    }

    pub(super) fn prepare(&self, request: &PreparedHttpRequest) {
        let Some((session, _)) = &request.cache_session else {
            return;
        };
        let mut pending = self.0.lock().unwrap();
        if !pending.prepared {
            // Remove the predecessor while a request is in flight. An aborted task must not
            // let a later run silently skip over it by comparing with an older attempt.
            let mut state = session.0.lock().unwrap();
            if std::mem::take(&mut state.cold) && state.previous.is_none() {
                pending.cold = state.source.clone();
            }
            pending.previous = state.previous.take();
            state.digest = None;
            pending.prepared = true;
        }
    }

    pub(super) fn start(&self, request: &PreparedHttpRequest) {
        let Some((_, frozen)) = &request.cache_session else {
            return;
        };
        self.prepare(request);
        self.1.start(request, frozen);
    }

    fn finishing(
        &self,
        request: &PreparedHttpRequest,
        digest: Option<String>,
        sent: Option<u64>,
        account: Option<String>,
    ) -> Option<Finishing> {
        let (session, frozen) = request.cache_session.as_ref()?;
        self.start(request);
        let mut pending = self.0.lock().unwrap();
        pending.prepared = false;
        Some(Finishing {
            session: Arc::clone(session),
            frozen: Arc::clone(frozen),
            model: request
                .cache_model
                .clone()
                .unwrap_or_else(|| frozen.wire_model_id.clone()),
            fingerprint: self.1.clone(),
            previous: pending.previous.take(),
            cold: pending.cold.take(),
            digest,
            sent,
            account,
        })
    }

    pub(super) async fn finish(
        &self,
        request: &PreparedHttpRequest,
        digest: &str,
        sent: Option<u64>,
        account: Option<String>,
    ) -> Option<Box<Value>> {
        self.finishing(request, Some(digest.to_owned()), sent, account)?
            .complete()
            .await
    }

    /// [`Self::finish`] for an attempt the caller cancelled, which must not wait for hashing or
    /// a store load. Evidence whose inputs are already known is returned at once. Otherwise the
    /// work finishes in the background, still moving the session's predecessor on, and this
    /// attempt records no evidence: it was never measured.
    pub(super) fn finish_without_waiting(
        &self,
        request: &PreparedHttpRequest,
        sent: Option<u64>,
        account: Option<String>,
    ) -> Option<Box<Value>> {
        // A cancelled or sealed attempt can finish hashing after the run has stopped. Without
        // the digest bound to the finish, its fingerprint is not eligible for a restart file.
        let finishing = self.finishing(request, None, sent, account)?;
        match finishing.fingerprint.ready() {
            Some(result) if finishing.cold.is_none() => finishing.session.finish(
                finishing.previous,
                (result, None),
                &finishing.frozen,
                &finishing.model,
                finishing.sent,
                finishing.account,
            ),
            _ => {
                tokio::spawn(finishing.complete());
                None
            }
        }
    }
}

#[cfg(test)]
#[path = "cache_evidence_restart_tests.rs"]
mod restart_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn accepted_account_clock_distinguishes_unloaded_from_known_empty_without_a_read() {
        let sessions = Sessions::default();
        let bind = broca_protocol::BindIdentity::new("/project", "runner", "session");
        assert_eq!(sessions.accepted_at_ms(&bind, "a"), None);
        let session = sessions.bind(&bind);
        assert_eq!(sessions.accepted_at_ms(&bind, "a"), None);
        session.seed_accepted_send("a", broca_core::provider::AcceptedSendEvidence::None);
        assert_eq!(sessions.accepted_at_ms(&bind, "a"), Some(None));
        assert_eq!(sessions.accepted_at_ms(&bind, "other"), None);
        note_accepted(
            &mut session.0.lock().unwrap().accepted_by_account,
            Some(200),
            Some(1000),
            Some("a"),
        );
        assert_eq!(sessions.accepted_at_ms(&bind, "a"), Some(Some(1000)));
        // Each account is loaded on its own: a send accepted on "a" says nothing about "other".
        assert_eq!(sessions.accepted_at_ms(&bind, "other"), None);
    }

    #[test]
    fn a_kimi_hour_is_an_explicit_lifetime_only_on_moonshots_paid_api() {
        let mut frozen = crate::families::frozen_config_for_family(
            crate::spec::WireFamilyId::OpenAiChat,
            "k3.1-pro",
        );
        frozen.moonshot_schema_types = true;
        frozen.base_url = Some("https://api.moonshot.cn/v1".into());
        assert_eq!(ttl(&frozen), (None, TtlKind::Implicit), "no policy");
        frozen.cache = Some(crate::wire::CachePolicy {
            version: 1,
            class: CacheClass::Hints {
                cache_key: "k".into(),
                retention: Some(crate::wire::MOONSHOT_HOUR_RETENTION.into()),
            },
        });
        assert_eq!(ttl(&frozen), (Some(3_600_000), TtlKind::Explicit));
        frozen.base_url = Some("https://api.kimi.com/coding/v1".into());
        assert_eq!(ttl(&frozen), (None, TtlKind::Implicit), "the coding plan");
    }

    fn previous() -> Previous {
        let family = crate::spec::WireFamilyId::OpenAiResponses;
        Previous {
            fingerprint: fingerprint(
                family,
                br#"{"model":"old","input":[{"role":"user","content":"A"}]}"#,
            )
            .unwrap(),
            family,
            sent: Some(100),
            model: "old".into(),
            account: Some("account-one".into()),
            ttl: (Some(3_600_000), TtlKind::Explicit),
            view: Some(1),
        }
    }

    #[test]
    fn cache_evidence_model_identity_includes_provider_without_changing_prefix() {
        let session = Session::default();
        let mut before = previous();
        before.model = "first/old".into();
        let frozen = crate::families::frozen_config_for_family(before.family, "old");
        let body = br#"{"model":"old","input":[{"role":"user","content":"A"}]}"#;
        let evidence = session
            .finish(
                Some(Arc::new(before)),
                (fingerprint(frozen.family_id, body), None),
                &frozen,
                "second/old",
                Some(200),
                Some("account-one".into()),
            )
            .unwrap();
        assert_eq!(evidence["extends_previous"], true);
        assert_eq!(evidence["model_changed"], true);
        let before = session.0.lock().unwrap().previous.take();
        let stable = session
            .finish(
                before,
                (fingerprint(frozen.family_id, body), None),
                &frozen,
                "second/old",
                Some(300),
                Some("account-one".into()),
            )
            .unwrap();
        assert_eq!(stable["model_changed"], false);
    }

    #[tokio::test]
    async fn cache_evidence_live_metadata_and_abort_gap_do_not_retain_a_body() {
        let frozen = Arc::new(crate::families::frozen_config_for_family(
            crate::spec::WireFamilyId::OpenAiResponses,
            "new",
        ));
        let session = Arc::new(Session::default());
        session.0.lock().unwrap().previous = Some(Arc::new(previous()));
        session.set_view(Some(2));
        let mut request = PreparedHttpRequest::from(HttpRequest {
            method: crate::wire::HttpMethod::Post,
            url: "http://synthetic.invalid".into(),
            headers: Vec::new(),
            body: serde_json::to_vec(
                &json!({"model":"new","input":[{"role":"user","content":"A"}]}),
            )
            .unwrap(),
        });
        request.cache_session = Some((Arc::clone(&session), Arc::clone(&frozen)));
        let pending = Pending::default();
        pending.prepare(&request);
        assert!(
            session.0.lock().unwrap().previous.is_none(),
            "an aborted task cannot leave an older predecessor reusable"
        );
        drop(pending);
        assert!(session.0.lock().unwrap().previous.is_none());
        let evidence = session
            .finish(
                Some(Arc::new(previous())),
                (fingerprint(frozen.family_id, &request.body), None),
                &frozen,
                "new",
                Some(350),
                Some("account-two".into()),
            )
            .unwrap();
        assert_eq!(evidence["extends_previous"], false);
        assert_eq!(evidence["first_divergence"]["region"], "provider_state");
        assert!(evidence["first_divergence"].get("field").is_none());
        assert_eq!(evidence["idle_gap_ms"], 250);
        assert_eq!(evidence["cache_ttl_ms"], 3_600_000);
        assert_eq!(evidence["ttl_kind"], "explicit");
        assert_eq!(evidence["model_changed"], true);
        assert_eq!(evidence["account_changed"], true);
        assert_eq!(evidence["view"], json!({"previous":1,"applied":2}));
        session.recorded(Some("lineage:42".into()));
        assert!(session.0.lock().unwrap().previous.is_some());
        let old = session.0.lock().unwrap().previous.take();
        assert!(session
            .finish(
                old,
                (Err("unavailable".into()), None),
                &frozen,
                "new",
                None,
                None
            )
            .is_none());
        assert!(
            session
                .finish(
                    None,
                    (fingerprint(frozen.family_id, &request.body), None),
                    &frozen,
                    "new",
                    Some(500),
                    None
                )
                .is_none(),
            "a gap must not be bridged"
        );
    }
    #[test]
    fn accepted_account_clock_tracks_all_2xx_sends() {
        let session = Session::default();
        for (account, status, sent, outcome) in [
            ("a", Some(200), Some(100), "complete"),
            ("b", Some(200), Some(200), "eof_before_completion"),
            ("a", Some(204), Some(300), "provider_error"),
            ("a", Some(429), Some(400), "http_error"),
            ("a", None, Some(500), "no_status"),
            ("a", Some(200), None, "complete"),
            ("a", Some(200), Some(50), "cancelled"),
        ] {
            let mut attempt: ModelAttempt = serde_json::from_value(serde_json::json!({
                "attempt":0, "request_body_len":1, "request_body_sha256":"a".repeat(64),
                "response_body_len":0, "response_body_sha256":"0".repeat(64),
                "outcome":outcome, "ts_ms":1000, "served_account_ref":account,
                "http_status":status, "sent_at_ms":sent
            }))
            .unwrap();
            session.annotate(&mut attempt);
        }
        assert_eq!(session.last_accepted_at_ms("a"), Some(300));
        assert_eq!(session.last_accepted_at_ms("a:org"), Some(300));
        assert_eq!(session.last_accepted_at_ms("b"), Some(200));
        assert_eq!(session.last_accepted_at_ms("other"), None);

        // A bare query can witness a qualified send, but that result does not stand for
        // another organization. A positive seed does not carry the original spelling.
        session.seed_accepted_send(
            "person",
            broca_core::provider::AcceptedSendEvidence::At(600),
        );
        assert_eq!(session.last_accepted_at_ms("person"), Some(600));
        assert_eq!(session.last_accepted_at_ms("person:other-org"), None);
    }
}
