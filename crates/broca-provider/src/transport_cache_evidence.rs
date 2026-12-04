//! Runtime-only prefix hashes shared by project root, harness, and session name.

use super::*;
use crate::cache_evidence::{compare_fingerprints, fingerprint, RequestFingerprint, TtlKind, View};
use crate::wire::{CacheClass, CacheTtl};
use broca_records::account_identity::same_account;
use std::{collections::HashMap, sync::Mutex};

#[derive(Clone, Default)]
pub(super) struct Sessions(Arc<Mutex<HashMap<broca_protocol::BindIdentity, Arc<Session>>>>);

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
    loader: Option<Arc<dyn broca_core::provider::CachePredecessorLoader>>,
    seeded: bool,
    locator: Option<String>,
    view: Option<u64>,
    previous: Option<Previous>,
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
    pub(super) fn set_loader(
        &self,
        loader: Option<Arc<dyn broca_core::provider::CachePredecessorLoader>>,
    ) {
        self.0.lock().unwrap().loader = loader;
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
        previous: Option<Previous>,
        fingerprint: Result<RequestFingerprint, String>,
        frozen: &FrozenRenderConfig,
        model: &str,
        sent: Option<u64>,
        account: Option<String>,
    ) -> Option<Box<Value>> {
        let mut state = self.0.lock().unwrap();
        let current = fingerprint.ok().map(|fingerprint| Previous {
            fingerprint,
            family: frozen.family_id,
            sent,
            model: model.to_owned(),
            account,
            ttl: ttl(frozen),
            view: state.view,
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
        state.seeded = state.previous.is_some();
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
    loader: Option<Arc<dyn broca_core::provider::CachePredecessorLoader>>,
    previous: Option<Previous>,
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
    previous: Option<Previous>,
    loader: Option<Arc<dyn broca_core::provider::CachePredecessorLoader>>,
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
            loader,
            sent,
            account,
        } = self;
        if let Some(loader) = loader {
            match loader.load().await {
                Ok(Some(recorded)) => {
                    let locator = recorded.locator.clone();
                    previous = tokio::task::spawn_blocking(move || rebuild_predecessor(recorded))
                        .await
                        .ok()
                        .flatten();
                    if previous.is_some() {
                        session.recorded(Some(locator));
                    }
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::debug!(target: "provider", error, "cold cache predecessor is unknown")
                }
            }
        }
        let result = fingerprint.result().await;
        session.finish(previous, result, &frozen, &model, sent, account)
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
            // let a later run silently skip over it; that run reconstructs the log instead.
            let mut state = session.0.lock().unwrap();
            if !state.seeded && state.previous.is_none() {
                pending.loader = state.loader.take();
            }
            pending.previous = state.previous.take();
            state.seeded = false;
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
            loader: pending.loader.take(),
            sent,
            account,
        })
    }

    pub(super) async fn finish(
        &self,
        request: &PreparedHttpRequest,
        sent: Option<u64>,
        account: Option<String>,
    ) -> Option<Box<Value>> {
        self.finishing(request, sent, account)?.complete().await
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
        let finishing = self.finishing(request, sent, account)?;
        match finishing.fingerprint.ready() {
            Some(result) if finishing.loader.is_none() => finishing.session.finish(
                finishing.previous,
                result,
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

fn rebuild_predecessor(recorded: broca_core::provider::CachePredecessor) -> Option<Previous> {
    let request = recorded.request;
    let provider = request
        .route
        .as_ref()
        .map_or(&request.config.model, |route| &route.model)
        .provider_module_id
        .clone();
    let frozen: FrozenRenderConfig =
        serde_json::from_value(request.config.frozen_render_config).ok()?;
    let frozen = match &request.route {
        Some(route) => frozen.routed(&route.model)?.clone(),
        None => frozen,
    };
    let mut provenance = broca_protocol::render_provenance::RenderProvenance::default();
    let body = crate::registry::wire_family(frozen.family_id)?.render_with_provenance(
        &frozen,
        &request.opts,
        Some(&mut provenance),
    );
    if RequestDigest::of(&body).sha256 != request.request_body_sha256 {
        tracing::debug!(target: "provider", "cold cache predecessor digest mismatch; comparison is unknown");
        return None;
    }
    Some(Previous {
        fingerprint: fingerprint(frozen.family_id, &body)
            .ok()?
            .with_provenance(&provenance),
        family: frozen.family_id,
        sent: recorded.sent_at_ms,
        model: format!("{provider}/{}", frozen.wire_model_id),
        account: recorded.account,
        ttl: ttl(&frozen),
        view: recorded.view,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    struct ColdLoader {
        calls: std::sync::atomic::AtomicUsize,
        request: Mutex<Option<broca_core::provider::CachePredecessor>>,
    }

    #[async_trait::async_trait]
    impl broca_core::provider::CachePredecessorLoader for ColdLoader {
        async fn load(&self) -> Result<Option<broca_core::provider::CachePredecessor>, String> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(self.request.lock().unwrap().take())
        }
    }

    async fn cold_comparison(valid_digest: bool) -> Option<Box<Value>> {
        let frozen = Arc::new(crate::families::openai_responses_frozen_config(
            "cold-model",
        ));
        let opts = serde_json::from_value(
            json!({"prompt":[{"role":"user", "content":[{"type":"text","text":"stable prefix"}]}]}),
        )
        .unwrap();
        let body = crate::registry::wire_family(frozen.family_id)
            .unwrap()
            .render(&frozen, &opts);
        let config = broca_records::record::RunConfig {
            account_route: None,
            global_system: None,
            route_decision_id: None,
            served_provider: None,
            account_limit_pause: false,
            turn_directives_v1: None,
            render_tags: false,
            computed_tags: None,
            model: broca_protocol::request::ModelHandle {
                provider_module_id: "openai".into(),
                model_id: "cold-model".into(),
            },
            tools: vec![].into(),
            tool_choice: Default::default(),
            generation: Default::default(),
            response_format: Default::default(),
            provider_options: Value::Null,
            cache_tiers: Value::Null,
            context_epoch: 0,
            renderer_version: 1,
            frozen_render_config: serde_json::to_value(&*frozen).unwrap(),
            auth_selection: None,
            tools_were_omitted: false,
            budget: None,
            context_limit: None,
            work_class: None,
            variant: None,
            service_tier: None,
            stop_when: vec![],
            context_management: None,
        };
        let loader = Arc::new(ColdLoader {
            calls: Default::default(),
            request: Mutex::new(Some(broca_core::provider::CachePredecessor {
                request: broca_core::RecordedRequest {
                    run_id: broca_protocol::RunId("previous".into()),
                    step_id: broca_protocol::StepId(1),
                    config,
                    opts,
                    request_body_sha256: if valid_digest {
                        RequestDigest::of(&body).sha256
                    } else {
                        "0".repeat(64)
                    },
                    route: None,
                },
                sent_at_ms: Some(100),
                account: Some("account".into()),
                locator: "lineage:42".into(),
                view: None,
            })),
        });
        let session = Arc::new(Session::default());
        session.seed_accepted_send(
            "account",
            broca_core::provider::AcceptedSendEvidence::At(100),
        );
        session.set_loader(Some(loader.clone()));
        let mut request = PreparedHttpRequest::from(HttpRequest {
            method: crate::wire::HttpMethod::Post,
            url: "http://synthetic.invalid".into(),
            headers: vec![],
            body,
        });
        request.cache_session = Some((session.clone(), frozen));
        let pending = Pending::default();
        pending.prepare(&request);
        assert_eq!(
            loader.calls.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "no read during preparation"
        );
        pending.start(&request);
        assert_eq!(
            loader.calls.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "no read until the comparison"
        );
        let evidence = pending
            .finish(&request, Some(200), Some("account".into()))
            .await;
        assert_eq!(loader.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(
            session.last_accepted_at_ms("account"),
            Some(100),
            "diagnostic recovery preserves accepted-send evidence"
        );
        let again = Pending::default()
            .finish(&request, Some(300), Some("account".into()))
            .await
            .unwrap();
        assert_eq!(again["extends_previous"], true);
        assert_eq!(
            loader.calls.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "only the cold comparison loads history"
        );
        evidence
    }

    #[tokio::test]
    async fn cold_cache_predecessor_is_loaded_only_for_the_first_comparison() {
        let evidence = cold_comparison(true).await.unwrap();
        assert_eq!(evidence["extends_previous"], true);
        assert_eq!(evidence["idle_gap_ms"], 100);
    }

    #[tokio::test]
    async fn cold_cache_predecessor_digest_mismatch_is_unknown() {
        assert!(cold_comparison(false).await.is_none());
    }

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
                Some(before),
                fingerprint(frozen.family_id, body),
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
                fingerprint(frozen.family_id, body),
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
        session.0.lock().unwrap().seeded = true;
        session.0.lock().unwrap().previous = Some(previous());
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
            !session.0.lock().unwrap().seeded,
            "an aborted task cannot leave an older predecessor reusable"
        );
        drop(pending);
        assert!(!session.0.lock().unwrap().seeded);
        let evidence = session
            .finish(
                Some(previous()),
                fingerprint(frozen.family_id, &request.body),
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
        assert!(session.0.lock().unwrap().seeded);
        let old = session.0.lock().unwrap().previous.take();
        assert!(session
            .finish(old, Err("unavailable".into()), &frozen, "new", None, None)
            .is_none());
        assert!(
            session
                .finish(
                    None,
                    fingerprint(frozen.family_id, &request.body),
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
