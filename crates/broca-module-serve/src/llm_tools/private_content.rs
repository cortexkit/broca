//! Private-content admission for the model-tools classify route.
//!
//! Before this route calls a third-party provider it has to know whether the call may carry the
//! person's private content, and it has to be right the first time: a run that read the person's
//! Chrome must not reach a provider broca has no permission for. Two questions answer that.
//!
//! - *Marked?* Cerebellum says whether a scope read the person's Chrome, a desktop app or a site
//!   where they are signed in. Only a "marked" answer is cached, keyed by the full scope
//!   identity (owner, reference and epoch, plus the flow id or linked parent), together with the
//!   source kinds a card would name. If Cerebellum cannot verify the session, the call stops
//!   for a retry without asking for consent. Other errors count as marked and are not cached.
//! - *Which providers?* An unmarked run may call any provider. A marked run may call local
//!   models and the providers on the operator's configured list. The route also checks live
//!   grants before filing a consent card. A flow never raises
//!   a card: its extra providers come from Basal's answer for the flow's approved version, a
//!   flow Basal has not approved is refused by name, and a marked flow asking for a provider
//!   outside its set is refused `provider_not_allowed`.
//!
//! This policy itself writes nothing. A marked run needing approval returns `consent_required`
//! to the route, which checks a grant, holds a caller that supplies a `call_key` and declares
//! held-reply support, or returns that refusal. No recognized source means no card can be filed.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use broca_protocol::SendScope;
use broca_subc::PrivateContentError;
use cortexkit_role_classifier::errors::{ErrorClass, Refusal, RefusalDetail};
use serde::Serialize;
use subc_protocol::Principal;

use super::observed::{Counters, Verdict};
use crate::config::LlmToolsConfig;

/// `detail.consent` for a marked scope that may not call this provider. No consent card is
/// filed, so this is the call's end: nothing is written or held.
pub const CONSENT_REQUIRED: &str = "consent_required";

/// `detail.consent` for a scope broca counts as marked but cannot name a source for.
pub const PRIVATE_CONTENT_UNKNOWN: &str = "private_content_unknown";

/// `detail.consent` for a scope broca could not ask about at all. The two codes differ so a
/// caller, and an operator reading a log, can tell "the person would have to approve this"
/// from "nothing could tell refusals from unknown scopes": a rig with no cerebellum at all.
pub const PRIVATE_CONTENT_UNREACHABLE: &str = "private_content_unreachable";

/// The scope identity an answer belongs to. Owner, reference and epoch together: an answer for
/// one epoch says nothing about the next run under the same reference.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct ScopeIdentity {
    owner: String,
    scope_ref: String,
    scope_epoch: u64,
    flow_id: Option<String>,
    parent: Option<ParentIdentity>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct ParentIdentity {
    owner: String,
    scope_ref: String,
    scope_epoch: u64,
}

impl ScopeIdentity {
    /// The stamp this route froze at admission. A call without a stamp never reaches this
    /// policy: admission refuses it with `scope_required` first. The parent is the one
    /// [`broca_subc::private_content::linked_parent`] selects, so the key names exactly the
    /// parent a question about this scope names.
    pub(super) fn of(scope: &SendScope) -> Option<Self> {
        let SendScope::Stamped(bind) = scope else {
            return None;
        };
        Some(Self {
            owner: bind.scope.owner.as_owner_string(),
            scope_ref: bind.scope.scope_ref.clone(),
            scope_epoch: bind.scope.scope_epoch,
            flow_id: bind.scope.flow_id.clone(),
            parent: broca_subc::private_content::linked_parent(bind).map(|parent| ParentIdentity {
                owner: parent.owner.as_owner_string(),
                scope_ref: parent.scope_ref.clone(),
                scope_epoch: parent.scope_epoch,
            }),
        })
    }
}

/// One admitted call's scope: the cache key, and the identities a question names, or why the
/// stamp cannot be named.
struct Subject {
    key: ScopeIdentity,
    wire: Result<broca_subc::StampedScope, broca_subc::UnverifiableScope>,
}

impl Subject {
    fn of(scope: &SendScope) -> Option<Self> {
        let SendScope::Stamped(bind) = scope else {
            return None;
        };
        Some(Self {
            key: ScopeIdentity::of(scope)?,
            wire: broca_subc::StampedScope::of(bind),
        })
    }
}

/// The daemon principal a frozen scope names, from the stamp's owner spelling
/// (`reserved:<module>`, `direct`).
pub(super) fn owner_principal(owner: &str) -> Principal {
    match owner.strip_prefix("reserved:") {
        Some(module_id) => Principal::Reserved {
            module_id: module_id.to_owned(),
        },
        None if owner == "direct" => Principal::Direct,
        None => Principal::Unverified,
    }
}

/// One scope's cached answer: whether it is marked and which source kinds it named.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct MarkedScope {
    pub(super) marked: bool,
    pub(super) sources: Vec<broca_subc::SourceKind>,
}

impl MarkedScope {
    fn same_as(&self, other: &Self) -> bool {
        self.marked == other.marked && self.sources == other.sources
    }
}

/// The questions this policy asks, abstracted so tests drive the decision without a daemon.
#[async_trait::async_trait]
pub trait Asks: Send + Sync {
    /// Cerebellum's union of the scope and linked parent's marks, or why it could not answer.
    /// `scope` holds the stamped identities exactly as [`broca_subc::StampedScope::of`]
    /// selected them.
    async fn marked(
        &self,
        scope: &broca_subc::StampedScope,
    ) -> Result<broca_subc::PrivateContent, PrivateContentError>;

    /// Basal's answer for the flow's approved version, or why there is none.
    async fn flow_providers(
        &self,
        flow_id: &str,
    ) -> Result<broca_subc::FlowPolicy, broca_subc::FlowProvidersError>;
}

/// The real asks: cerebellum and Basal over broca's module connection.
pub struct SubcAsks {
    private_content: Arc<broca_subc::PrivateContentClient>,
    flow_providers: Arc<broca_subc::FlowProvidersClient>,
}

impl SubcAsks {
    pub fn new(
        private_content: Arc<broca_subc::PrivateContentClient>,
        flow_providers: Arc<broca_subc::FlowProvidersClient>,
    ) -> Self {
        Self {
            private_content,
            flow_providers,
        }
    }
}

#[async_trait::async_trait]
impl Asks for SubcAsks {
    async fn marked(
        &self,
        scope: &broca_subc::StampedScope,
    ) -> Result<broca_subc::PrivateContent, PrivateContentError> {
        let answer = self
            .private_content
            .query(scope.scope(), scope.parent())
            .await;
        match &answer {
            Err(error @ PrivateContentError::SessionUnverified { .. }) => {
                tracing::warn!(
                    target: "llm_tools",
                    scope = %scope.scope().scope_ref,
                    error = %error,
                    "private_content.query could not verify the session; the call must be retried",
                )
            }
            Err(error) => {
                tracing::warn!(
                    target: "llm_tools",
                    scope = %scope.scope().scope_ref,
                    error = %error,
                    "private_content.query did not answer; the scope counts as marked",
                )
            }
            Ok(_) => {}
        }
        answer
    }

    async fn flow_providers(
        &self,
        flow_id: &str,
    ) -> Result<broca_subc::FlowPolicy, broca_subc::FlowProvidersError> {
        self.flow_providers.query(flow_id).await
    }
}

/// The refusals only this policy returns. They use the same `{code, message, detail}` shape as
/// every other model-tool refusal; `detail.consent` is what a caller checks to tell a call that
/// needs the person's approval from one that failed.
#[derive(Serialize)]
struct ConsentRefusal<'a> {
    code: &'a str,
    message: String,
    detail: ConsentDetail<'a>,
}

#[derive(Serialize)]
struct ConsentDetail<'a> {
    class: ErrorClass,
    provider: &'a str,
    consent: &'a str,
    /// Always `true`: these refusals end the call before any provider attempt.
    no_spend: bool,
}

/// How many scopes each answer cache keeps. Scopes come and go for the life of the process,
/// and nothing says when one has ended, so the caches keep the scopes used most recently.
const MAX_CACHED_SCOPES: usize = 4096;

/// Answers cached per scope, at most [`MAX_CACHED_SCOPES`] of them: inserting past that drops
/// the scope used longest ago. Dropping one only means its next call asks again, as the
/// first call after a restart does.
#[derive(Debug)]
struct ScopeCache<V> {
    entries: BTreeMap<ScopeIdentity, (u64, V)>,
    uses: u64,
}

impl<V> ScopeCache<V> {
    fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
            uses: 0,
        }
    }

    fn get_mut(&mut self, identity: &ScopeIdentity) -> Option<&mut V> {
        self.uses += 1;
        let uses = self.uses;
        self.entries.get_mut(identity).map(|(used, value)| {
            *used = uses;
            value
        })
    }

    fn insert(&mut self, identity: ScopeIdentity, value: V) {
        self.uses += 1;
        if !self.entries.contains_key(&identity) && self.entries.len() >= MAX_CACHED_SCOPES {
            let oldest = self
                .entries
                .iter()
                .min_by_key(|(_, (used, _))| *used)
                .map(|(identity, _)| identity.clone());
            if let Some(oldest) = oldest {
                self.entries.remove(&oldest);
            }
        }
        self.entries.insert(identity, (self.uses, value));
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries.len()
    }

    #[cfg(test)]
    fn contains_key(&self, identity: &ScopeIdentity) -> bool {
        self.entries.contains_key(identity)
    }
}

/// The decisions and the cache they produce, for the life of one `LlmTools`.
pub(super) struct PrivateContent {
    config: LlmToolsConfig,
    asks: Arc<dyn Asks>,
    marked: Mutex<ScopeCache<MarkedScope>>,
    flows: Mutex<ScopeCache<broca_subc::ApprovedFlowProviders>>,
    /// Each admitted call's verdict, and the route's record of how marked calls ended.
    pub(super) counters: Counters,
}

impl PrivateContent {
    pub(super) fn new(config: LlmToolsConfig, asks: Arc<dyn Asks>) -> Self {
        Self {
            config,
            asks,
            marked: Mutex::new(ScopeCache::new()),
            flows: Mutex::new(ScopeCache::new()),
            counters: Counters::default(),
        }
    }

    /// Whether the call may reach `provider`. Runs once per admitted call, before any provider
    /// attempt, after replay and pricing.
    pub(super) async fn admit(&self, scope: &SendScope, provider: &str) -> Result<(), Vec<u8>> {
        let Some(subject) = Subject::of(scope) else {
            // Admission refuses an unstamped scope before this point.
            return Err(encoded_refusal(
                "scope_required",
                "model tools require a daemon-stamped run or flow scope".into(),
                None,
            ));
        };
        if is_local(provider) || self.listed(provider) {
            self.counters.verdict(Verdict::NotAsked);
            return Ok(());
        }
        match subject.key.flow_id.clone() {
            Some(flow_id) => self.admit_flow(&subject, &flow_id, provider).await,
            None => self.admit_run(&subject, provider).await,
        }
    }

    /// Refresh immediately before a card is filed. A successful marked refresh adds sources
    /// to the cache. An unverified session must stop the call even when sources are cached;
    /// other failures keep the recognized cached sources.
    pub(super) async fn card_sources(
        &self,
        scope: &SendScope,
    ) -> Result<Vec<broca_subc::SourceKind>, Vec<u8>> {
        let Some(subject) = Subject::of(scope) else {
            return Ok(Vec::new());
        };
        self.ask(&subject)
            .await
            .map_err(|_| self.retry_unverified_session())?;
        Ok(self
            .cached(&subject.key)
            .map_or_else(Vec::new, |marked| marked.sources))
    }

    fn listed(&self, provider: &str) -> bool {
        self.config
            .private_content_providers
            .iter()
            .any(|listed| listed == provider)
    }

    async fn admit_run(&self, subject: &Subject, provider: &str) -> Result<(), Vec<u8>> {
        let (marked, answered) = self.admission_mark(subject).await?;
        if !marked.marked {
            return Ok(());
        }
        // The route checks live grants before acting on this policy's consent refusal.
        if marked.sources.is_empty() {
            let consent = if answered {
                PRIVATE_CONTENT_UNKNOWN
            } else {
                PRIVATE_CONTENT_UNREACHABLE
            };
            return Err(consent_refusal(provider, consent));
        }
        Err(consent_refusal(provider, CONSENT_REQUIRED))
    }

    async fn admit_flow(
        &self,
        subject: &Subject,
        flow_id: &str,
        provider: &str,
    ) -> Result<(), Vec<u8>> {
        let identity = &subject.key;
        let allowed = match self.cached_flow(identity) {
            Some(allowed) => Some(allowed),
            None => match self.asks.flow_providers(flow_id).await {
                Ok(broca_subc::FlowPolicy::Allowed(approved)) => {
                    self.flows
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .insert(identity.clone(), approved.clone());
                    Some(approved)
                }
                // Basal's refusal is the call's refusal. Nothing is written and nothing is
                // cached: a flow's approved version can change, and only a new question sees it.
                Ok(broca_subc::FlowPolicy::NotApproved { message }) => {
                    tracing::warn!(target: "llm_tools", flow = flow_id,
                        code = broca_subc::flow_providers::FLOW_NOT_APPROVED,
                        "flow has no approved version; the flow may call the base set only");
                    return Err(encoded_refusal(
                        broca_subc::flow_providers::FLOW_NOT_APPROVED,
                        message,
                        None,
                    ));
                }
                // No Basal, no such operation, or no answer: the base set only, not cached.
                Err(error) => {
                    tracing::warn!(
                        target: "llm_tools",
                        flow = flow_id,
                        code = error.code().unwrap_or("unavailable"),
                        error = %error,
                        "flow providers unavailable; the flow may call the base set only",
                    );
                    None
                }
            },
        };
        if let Some(approved) = allowed {
            tracing::info!(target: "llm_tools", flow = flow_id, version = approved.version,
                code_hash = %approved.code_hash, "using the flow's approved provider policy");
            if approved.providers.iter().any(|listed| listed == provider) {
                self.counters.verdict(Verdict::NotAsked);
                return Ok(());
            }
        }
        // A flow broca asked about is one cerebellum may have marked. An unmarked flow may call
        // any provider; Basal's list adds providers to the base set for a marked one.
        let (marked, _) = self.admission_mark(subject).await?;
        if !marked.marked {
            return Ok(());
        }
        Err(encoded_refusal(
            "provider_not_allowed",
            format!("the flow's approved version does not allow the provider {provider}"),
            None,
        ))
    }

    async fn admission_mark(&self, subject: &Subject) -> Result<(MarkedScope, bool), Vec<u8>> {
        // A cached mark still counts as marked. An unmarked reply is never cached, because a
        // mark written between two calls must be seen.
        let (marked, answered) = match self.cached(&subject.key) {
            Some(marked) => (marked, true),
            None => self.ask(subject).await.map_err(|_| {
                self.counters.verdict(Verdict::SessionUnverified);
                self.retry_unverified_session()
            })?,
        };
        self.counters.verdict(verdict(&marked, answered));
        Ok((marked, answered))
    }

    fn retry_unverified_session(&self) -> Vec<u8> {
        self.counters
            .outcome(super::observed::Outcome::RefusedSessionUnverified);
        let refusal = cortexkit_llm_tools::errors::refusal(
            "provider_error",
            "the private-content check could not verify the session; repeat the call with the same call_key later",
        )
        .expect("the contract classifies provider_error");
        serde_json::to_vec(&super::spend::Spend::Nothing.mark(refusal)).expect("a refusal encodes")
    }

    /// Ask cerebellum and cache only a marked answer. An unmarked answer, an error and a timeout
    /// all leave the cache alone, so a failed question is asked again on the next call. An
    /// unverified session must be retried; other failures are treated as marked with no known
    /// source, and the flag says nothing answered. A stamp that cannot be named to cerebellum
    /// is not asked about at all and counts as no answer.
    async fn ask(&self, subject: &Subject) -> Result<(MarkedScope, bool), PrivateContentError> {
        let asked = match &subject.wire {
            Ok(stamped) => self.asks.marked(stamped).await,
            Err(reason) => {
                tracing::warn!(target: "llm_tools", reason = reason.reason_code(),
                    "the scope stamp cannot be named to cerebellum; the scope counts as marked");
                Err(PrivateContentError::Unnameable(*reason))
            }
        };
        let answer = match asked {
            Ok(answer) => answer,
            Err(error @ PrivateContentError::SessionUnverified { .. }) => return Err(error),
            Err(_) => {
                return Ok((
                    MarkedScope {
                        marked: true,
                        sources: Vec::new(),
                    },
                    false,
                ));
            }
        };
        let fresh = recognized(answer);
        if fresh.marked {
            self.remember(subject.key.clone(), fresh.clone());
        }
        Ok((fresh, true))
    }

    /// Record a marked answer under the full scope identity. An unmarked answer never replaces
    /// a marked one, and an answer equal to the cached one changes nothing.
    fn remember(&self, identity: ScopeIdentity, scope: MarkedScope) {
        let mut marked = self.marked.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(cached) = marked.get_mut(&identity) {
            if cached.marked && scope.marked {
                for source in scope.sources {
                    if !cached.sources.contains(&source) {
                        cached.sources.push(source);
                    }
                }
                return;
            }
        }
        let keep = marked
            .get_mut(&identity)
            .is_some_and(|cached| cached.same_as(&scope) || (cached.marked && !scope.marked));
        if !keep {
            marked.insert(identity, scope);
        }
    }

    fn cached(&self, identity: &ScopeIdentity) -> Option<MarkedScope> {
        self.marked
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(identity)
            .filter(|scope| scope.marked)
            .cloned()
    }

    fn cached_flow(&self, identity: &ScopeIdentity) -> Option<broca_subc::ApprovedFlowProviders> {
        self.flows
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(identity)
            .map(|approved| approved.clone())
    }
}

/// The answer, keeping only the source kinds the approved card text can name. An answer whose
/// kinds broca does not know leaves nothing for a card to show, so the call ends
/// `private_content_unknown` rather than with a card that names no source.
fn recognized(answer: broca_subc::PrivateContent) -> MarkedScope {
    MarkedScope {
        marked: answer.marked,
        sources: answer
            .sources
            .into_iter()
            .filter(|kind| !matches!(kind, broca_subc::SourceKind::Other(_)))
            .collect(),
    }
}

/// The verdict a looked-up scope counts under. No answer is treated as marked by the policy,
/// but it is counted apart so an operator can tell a marked run from a failed question.
fn verdict(marked: &MarkedScope, answered: bool) -> Verdict {
    match (marked.marked, answered) {
        (false, _) => Verdict::Unmarked,
        (true, true) => Verdict::Marked,
        (true, false) => Verdict::Unreachable,
    }
}

/// A local model runs on this machine, so private content never leaves it. These are the
/// provider ids broca's catalog gives models it serves locally.
fn is_local(provider: &str) -> bool {
    matches!(provider, "ollama" | "llama-cpp" | "local")
}

/// The refusal body for a call that ends before any provider attempt.
fn encoded_refusal(code: &str, message: String, consent: Option<(&str, &str)>) -> Vec<u8> {
    match consent {
        None => {
            let mut detail = RefusalDetail::new(ErrorClass::Permanent);
            detail.field = Some("model".into());
            let refusal = Refusal::new(code, message).with_detail(detail);
            serde_json::to_vec(&super::spend::Spend::Nothing.mark(refusal))
                .expect("a refusal encodes")
        }
        Some((provider, consent)) => serde_json::to_vec(&ConsentRefusal {
            code,
            message,
            detail: ConsentDetail {
                class: ErrorClass::Permanent,
                provider,
                consent,
                no_spend: true,
            },
        })
        .expect("a consent refusal encodes"),
    }
}

fn consent_refusal(provider: &str, consent: &str) -> Vec<u8> {
    encoded_refusal(
        "not_started",
        format!("the provider {provider} needs the person's approval before this call may run"),
        Some((provider, consent)),
    )
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use serde_json::Value;

    use super::*;

    /// What the stub answers, and how often it was asked.
    #[derive(Default)]
    struct Stub {
        marked: Mutex<Option<broca_subc::PrivateContent>>,
        marked_fails: std::sync::atomic::AtomicBool,
        flow: Mutex<Option<Result<broca_subc::FlowPolicy, broca_subc::FlowProvidersError>>>,
        marked_asks: AtomicUsize,
        flow_asks: AtomicUsize,
        /// The identities each question named, in order.
        asked: Mutex<Vec<broca_subc::StampedScope>>,
    }

    impl Stub {
        fn answering(marked: broca_subc::PrivateContent) -> Arc<Self> {
            let stub = Arc::new(Self::default());
            *stub.marked.lock().unwrap() = Some(marked);
            stub
        }

        fn silent() -> Arc<Self> {
            let stub = Arc::new(Self::default());
            stub.marked_fails.store(true, Ordering::SeqCst);
            stub
        }

        fn answering_flows(self: &Arc<Self>, policy: broca_subc::FlowPolicy) -> Arc<Self> {
            *self.flow.lock().unwrap() = Some(Ok(policy));
            Arc::clone(self)
        }
    }

    #[async_trait::async_trait]
    impl Asks for Stub {
        async fn marked(
            &self,
            scope: &broca_subc::StampedScope,
        ) -> Result<broca_subc::PrivateContent, PrivateContentError> {
            self.marked_asks.fetch_add(1, Ordering::SeqCst);
            self.asked.lock().unwrap().push(scope.clone());
            if self.marked_fails.load(Ordering::SeqCst) {
                return Err(PrivateContentError::Unanswered("no answer".into()));
            }
            self.marked
                .lock()
                .unwrap()
                .clone()
                .ok_or_else(|| PrivateContentError::Unanswered("no answer".into()))
        }

        async fn flow_providers(
            &self,
            _flow_id: &str,
        ) -> Result<broca_subc::FlowPolicy, broca_subc::FlowProvidersError> {
            self.flow_asks.fetch_add(1, Ordering::SeqCst);
            self.flow.lock().unwrap().clone().unwrap_or(Err(
                broca_subc::FlowProvidersError::Unanswered("no answer".into()),
            ))
        }
    }

    fn policy(config: LlmToolsConfig, asks: Arc<Stub>) -> PrivateContent {
        PrivateContent::new(config, asks)
    }

    fn listed() -> LlmToolsConfig {
        LlmToolsConfig {
            private_content_providers: vec!["anthropic".into(), "anthropic-platform".into()],
        }
    }

    fn run(epoch: u64) -> SendScope {
        SendScope::Stamped(broca_protocol::BindScope {
            scope: broca_protocol::SessionScope {
                owner: broca_protocol::BindPrincipal::Reserved {
                    module_id: "owner".into(),
                },
                agent_id_frozen: false,
                scope_ref: "run".into(),
                scope_epoch: epoch,
                flow_id: None,
                sender: None,
                agent_id: Some("agent".into()),
                run_id: Some("run".into()),
            },
            owner_authorized: true,
            kind: broca_protocol::ScopeKind::Head,
            parent: None,
            parent_state: None,
        })
    }

    fn flow(epoch: u64) -> SendScope {
        SendScope::Stamped(broca_protocol::BindScope {
            scope: broca_protocol::SessionScope {
                owner: broca_protocol::BindPrincipal::Reserved {
                    module_id: "owner".into(),
                },
                agent_id_frozen: false,
                scope_ref: "flow".into(),
                scope_epoch: epoch,
                flow_id: Some("tool-flow".into()),
                sender: None,
                agent_id: None,
                run_id: None,
            },
            owner_authorized: true,
            kind: broca_protocol::ScopeKind::Head,
            parent: None,
            parent_state: None,
        })
    }

    /// The cache key a scope produces.
    fn identity(scope: &SendScope) -> ScopeIdentity {
        ScopeIdentity::of(scope).expect("a stamped scope has an identity")
    }

    #[test]
    fn only_linked_run_parents_enter_the_private_content_cache_identity() {
        use broca_protocol::{BindPrincipal, ParentState, ScopeParent};
        let mut scope = run(1);
        if let SendScope::Stamped(bind) = &mut scope {
            bind.parent = Some(Box::new(ScopeParent {
                owner: BindPrincipal::Reserved {
                    module_id: "parent-owner".into(),
                },
                scope_ref: "head".into(),
                scope_epoch: 8,
            }));
            bind.parent_state = Some(ParentState::Linked);
        }
        let linked = identity(&scope);
        assert_eq!(
            linked.parent,
            Some(ParentIdentity {
                owner: "reserved:parent-owner".into(),
                scope_ref: "head".into(),
                scope_epoch: 8,
            })
        );
        for state in [None, Some(ParentState::Pending), Some(ParentState::Ended)] {
            let mut other = scope.clone();
            if let SendScope::Stamped(bind) = &mut other {
                bind.parent_state = state;
            }
            assert!(identity(&other).parent.is_none());
        }
        let mut other = scope.clone();
        if let SendScope::Stamped(bind) = &mut other {
            bind.scope.flow_id = Some("flow".into());
        }
        assert!(identity(&other).parent.is_none());
        for (owner, epoch) in [("another-owner", 8), ("parent-owner", 9)] {
            let mut other = scope.clone();
            if let SendScope::Stamped(bind) = &mut other {
                let parent = bind.parent.as_mut().unwrap();
                parent.owner = BindPrincipal::Reserved {
                    module_id: owner.into(),
                };
                parent.scope_epoch = epoch;
            }
            assert_ne!(identity(&other), linked);
        }
    }

    fn wire(module_id: &str, scope_ref: &str, epoch: u64) -> subc_protocol::scope::ScopeParent {
        subc_protocol::scope::ScopeParent::new(
            Principal::Reserved {
                module_id: module_id.into(),
            },
            scope_ref,
            epoch,
        )
    }

    fn with_linked_parent(
        mut scope: SendScope,
        owner: &str,
        scope_ref: &str,
        epoch: u64,
    ) -> SendScope {
        if let SendScope::Stamped(bind) = &mut scope {
            bind.parent = Some(Box::new(broca_protocol::ScopeParent {
                owner: broca_protocol::BindPrincipal::Reserved {
                    module_id: owner.into(),
                },
                scope_ref: scope_ref.into(),
                scope_epoch: epoch,
            }));
            bind.parent_state = Some(broca_protocol::ParentState::Linked);
        }
        scope
    }

    #[tokio::test]
    async fn questions_name_the_stamped_owner_ref_and_epoch_and_only_a_linked_run_parent() {
        let stub = Stub::answering(broca_subc::PrivateContent::unmarked());
        let policy = policy(LlmToolsConfig::default(), stub.clone());
        admitted(policy.admit(&run(4), "typesafe").await);
        admitted(
            policy
                .admit(
                    &with_linked_parent(run(5), "prefrontal", "head", 9),
                    "typesafe",
                )
                .await,
        );
        // A flow's linked parent is never named.
        admitted(
            policy
                .admit(
                    &with_linked_parent(flow(6), "prefrontal", "head", 9),
                    "typesafe",
                )
                .await,
        );
        // Epoch 0 is a present epoch, for the run and its linked parent.
        admitted(
            policy
                .admit(
                    &with_linked_parent(run(0), "prefrontal", "head", 0),
                    "typesafe",
                )
                .await,
        );
        let asked = stub.asked.lock().unwrap().clone();
        let named: Vec<_> = asked
            .iter()
            .map(|scope| (scope.scope().clone(), scope.parent().cloned()))
            .collect();
        assert_eq!(
            named,
            vec![
                (wire("owner", "run", 4), None),
                (wire("owner", "run", 5), Some(wire("prefrontal", "head", 9))),
                (wire("owner", "flow", 6), None),
                (wire("owner", "run", 0), Some(wire("prefrontal", "head", 0))),
            ]
        );
    }

    #[tokio::test]
    async fn an_unverifiable_stamp_is_never_asked_about_and_needs_approval() {
        use broca_protocol::BindPrincipal;
        let with_owner = |owner: BindPrincipal| {
            let mut scope = run(1);
            if let SendScope::Stamped(bind) = &mut scope {
                bind.scope.owner = owner;
            }
            scope
        };
        let with_parent_owner = |owner: BindPrincipal| {
            let mut scope = with_linked_parent(run(1), "prefrontal", "head", 1);
            if let SendScope::Stamped(bind) = &mut scope {
                bind.parent.as_mut().unwrap().owner = owner;
            }
            scope
        };
        let mut linked_without_parent = run(1);
        if let SendScope::Stamped(bind) = &mut linked_without_parent {
            bind.parent_state = Some(broca_protocol::ParentState::Linked);
        }
        // An unknown kind, and the valid principals that never own a session, for the scope
        // and for its linked parent.
        let mut scopes = vec![linked_without_parent];
        for owner in [
            BindPrincipal::Unknown(serde_json::json!({"kind": "operator"})),
            BindPrincipal::Direct,
            BindPrincipal::Unverified,
        ] {
            scopes.push(with_owner(owner.clone()));
            scopes.push(with_parent_owner(owner));
        }
        for scope in scopes {
            // An answer that would admit anything is on offer, and is never asked for.
            let stub = Stub::answering(broca_subc::PrivateContent::unmarked());
            let policy = policy(listed(), stub.clone());
            for _ in 0..2 {
                let error = refused(policy.admit(&scope, "typesafe").await);
                assert_eq!(error["detail"]["consent"], PRIVATE_CONTENT_UNREACHABLE);
            }
            assert!(policy.card_sources(&scope).await.unwrap().is_empty());
            assert_eq!(stub.marked_asks.load(Ordering::SeqCst), 0);
            assert!(policy.marked.lock().unwrap().is_empty());
            // Local models and the operator's list keep their existing policy.
            admitted(policy.admit(&scope, "ollama").await);
            admitted(policy.admit(&scope, "anthropic").await);
        }
    }

    #[tokio::test]
    async fn a_cached_mark_belongs_to_one_owner_and_one_parent() {
        let stub = Stub::answering(marked(&["person_browser"]));
        let policy = policy(listed(), stub.clone());
        refused(policy.admit(&run(1), "typesafe").await);
        assert_eq!(stub.marked_asks.load(Ordering::SeqCst), 1);
        // The same ref and epoch under another owner, and the same run under another linked
        // parent owner or epoch, are other scopes: each asks again.
        let mut other_owner = run(1);
        if let SendScope::Stamped(bind) = &mut other_owner {
            bind.scope.owner = broca_protocol::BindPrincipal::Reserved {
                module_id: "basal".into(),
            };
        }
        *stub.marked.lock().unwrap() = Some(broca_subc::PrivateContent::unmarked());
        for scope in [
            other_owner,
            with_linked_parent(run(1), "prefrontal", "head", 1),
            with_linked_parent(run(1), "basal", "head", 1),
            with_linked_parent(run(1), "prefrontal", "head", 2),
        ] {
            admitted(policy.admit(&scope, "typesafe").await);
        }
        assert_eq!(stub.marked_asks.load(Ordering::SeqCst), 5);
        // The original scope's mark is still cached.
        refused(policy.admit(&run(1), "typesafe").await);
        assert_eq!(stub.marked_asks.load(Ordering::SeqCst), 5);
    }

    fn marked(kinds: &[&str]) -> broca_subc::PrivateContent {
        broca_subc::PrivateContent {
            marked: true,
            sources: kinds
                .iter()
                .map(|kind| match *kind {
                    "person_browser" => broca_subc::SourceKind::PersonBrowser,
                    "desktop_app" => broca_subc::SourceKind::DesktopApp,
                    "signed_in_site" => broca_subc::SourceKind::SignedInSite,
                    other => broca_subc::SourceKind::Other(other.into()),
                })
                .collect(),
        }
    }

    fn error_of(body: Vec<u8>) -> Value {
        serde_json::from_slice(&body).expect("a refusal is JSON")
    }

    fn refused(verdict: Result<(), Vec<u8>>) -> Value {
        match verdict {
            Ok(_) => panic!("the call must be refused"),
            Err(body) => error_of(body),
        }
    }

    fn admitted(verdict: Result<(), Vec<u8>>) {
        assert!(verdict.is_ok(), "the call must be admitted");
    }

    #[tokio::test]
    async fn an_unmarked_run_calls_any_provider() {
        let stub = Stub::answering(broca_subc::PrivateContent::unmarked());
        let policy = policy(LlmToolsConfig::default(), stub.clone());
        admitted(policy.admit(&run(1), "typesafe").await);
        assert_eq!(stub.marked_asks.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_marked_run_needs_approval_for_an_unlisted_provider_and_files_nothing() {
        let stub = Stub::answering(marked(&["person_browser"]));
        let policy = policy(listed(), stub.clone());
        let error = refused(policy.admit(&run(1), "typesafe").await);
        assert_eq!(error["code"], "not_started");
        assert_eq!(error["detail"]["consent"], CONSENT_REQUIRED);
        assert_eq!(error["detail"]["provider"], "typesafe");
        // The marker is cached, so the second call does not ask cerebellum again.
        refused(policy.admit(&run(1), "typesafe").await);
        assert_eq!(stub.marked_asks.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_marked_run_calls_local_models_and_the_configured_list() {
        let stub = Stub::answering(marked(&["desktop_app"]));
        let policy = policy(listed(), stub);
        admitted(policy.admit(&run(1), "ollama").await);
        admitted(policy.admit(&run(1), "anthropic").await);
    }

    #[tokio::test]
    async fn a_marked_answer_with_only_unknown_kinds_has_no_source_to_name() {
        let stub = Stub::answering(marked(&["future_source"]));
        let policy = policy(listed(), stub);
        let error = refused(policy.admit(&run(1), "typesafe").await);
        assert_eq!(error["detail"]["consent"], PRIVATE_CONTENT_UNKNOWN);
    }

    #[tokio::test]
    async fn no_answer_counts_as_marked_and_is_asked_again() {
        let stub = Stub::silent();
        let policy = policy(LlmToolsConfig::default(), stub.clone());
        for _ in 0..2 {
            let error = refused(policy.admit(&run(1), "typesafe").await);
            assert_eq!(error["detail"]["consent"], PRIVATE_CONTENT_UNREACHABLE);
        }
        assert_eq!(stub.marked_asks.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn only_a_marked_answer_is_cached_and_the_cache_is_keyed_by_epoch() {
        let stub = Arc::new(Stub::default());
        *stub.marked.lock().unwrap() = Some(broca_subc::PrivateContent::unmarked());
        let policy = policy(listed(), stub.clone());
        admitted(policy.admit(&run(1), "typesafe").await);
        // Nothing is remembered: a cached answer would be served without asking again, and an
        // unmarked answer is never trusted as one.
        let after_arm = format!("{:?}", policy.marked.lock().unwrap());
        assert!(policy.marked.lock().unwrap().is_empty(), "{after_arm}");
        admitted(policy.admit(&run(1), "typesafe").await);
        assert_eq!(stub.marked_asks.load(Ordering::SeqCst), 2);

        // A new epoch asks again, and this marked answer is cached for that epoch.
        *stub.marked.lock().unwrap() = Some(marked(&["signed_in_site"]));
        refused(policy.admit(&run(2), "typesafe").await);
        assert!(policy
            .marked
            .lock()
            .unwrap()
            .contains_key(&identity(&run(2))));
        assert!(!policy
            .marked
            .lock()
            .unwrap()
            .contains_key(&identity(&run(1))));
        refused(policy.admit(&run(2), "typesafe").await);
        assert_eq!(stub.marked_asks.load(Ordering::SeqCst), 3);
        // The epoch after that is new work: the earlier mark does not apply to it.
        refused(policy.admit(&run(3), "typesafe").await);
        assert_eq!(stub.marked_asks.load(Ordering::SeqCst), 4);
    }

    fn verdicts(policy: &PrivateContent) -> Value {
        policy.counters.health()["verdicts"].clone()
    }

    #[tokio::test]
    async fn each_call_counts_the_verdict_it_was_admitted_or_refused_on() {
        let counts = |not_asked: u64, unmarked: u64, marked: u64, unreachable: u64| {
            serde_json::json!({"not_asked": not_asked, "unmarked": unmarked,
                "marked": marked, "unreachable": unreachable, "session_unverified": 0})
        };
        let stub = Stub::answering(broca_subc::PrivateContent::unmarked());
        let policy = policy(listed(), stub.clone());
        admitted(policy.admit(&run(1), "typesafe").await);
        assert_eq!(verdicts(&policy), counts(0, 1, 0, 0));
        // A local model and a listed provider never ask cerebellum.
        admitted(policy.admit(&run(1), "ollama").await);
        admitted(policy.admit(&run(1), "anthropic").await);
        assert_eq!(verdicts(&policy), counts(2, 1, 0, 0));
        assert_eq!(stub.marked_asks.load(Ordering::SeqCst), 1);

        // A fresh marked answer and the cached one each count as marked, an answer naming no
        // known source included.
        *stub.marked.lock().unwrap() = Some(marked(&["person_browser"]));
        refused(policy.admit(&run(2), "typesafe").await);
        refused(policy.admit(&run(2), "typesafe").await);
        *stub.marked.lock().unwrap() = Some(marked(&["future_source"]));
        refused(policy.admit(&run(3), "typesafe").await);
        assert_eq!(verdicts(&policy), counts(2, 1, 3, 0));

        // No answer is refused like a marked scope but counted apart.
        stub.marked_fails.store(true, Ordering::SeqCst);
        let error = refused(policy.admit(&run(4), "typesafe").await);
        assert_eq!(error["detail"]["consent"], PRIVATE_CONTENT_UNREACHABLE);
        assert_eq!(verdicts(&policy), counts(2, 1, 3, 1));
    }

    #[tokio::test]
    async fn flow_calls_count_their_verdicts_and_an_unapproved_flow_counts_none() {
        let stub = Stub::answering(marked(&["person_browser"]))
            .answering_flows(approved_providers(vec!["cloudflare-workers-ai".into()]));
        let approved = policy(listed(), stub.clone());
        // Basal's approved list admits without asking cerebellum.
        admitted(approved.admit(&flow(1), "cloudflare-workers-ai").await);
        refused(approved.admit(&flow(1), "typesafe").await);
        assert_eq!(
            verdicts(&approved),
            serde_json::json!({
                "not_asked": 1, "unmarked": 0, "marked": 1, "unreachable": 0,
                "session_unverified": 0,
            })
        );

        let stub = Stub::answering(broca_subc::PrivateContent::unmarked()).answering_flows(
            broca_subc::FlowPolicy::NotApproved {
                message: "this flow has no approved version".into(),
            },
        );
        let unapproved = policy(listed(), stub);
        refused(unapproved.admit(&flow(1), "typesafe").await);
        assert_eq!(
            verdicts(&unapproved),
            serde_json::json!({
                "not_asked": 0, "unmarked": 0, "marked": 0, "unreachable": 0,
                "session_unverified": 0,
            })
        );
    }

    #[tokio::test]
    async fn an_unmarked_flow_unknown_to_basal_is_served() {
        let stub = Stub::answering(broca_subc::PrivateContent::unmarked())
            .answering_flows(approved_providers(Vec::new()));
        let policy = policy(listed(), stub.clone());
        admitted(policy.admit(&flow(1), "cloudflare-workers-ai").await);
        // Basal is asked once for the life of the flow's scope identity, and an unmarked flow
        // may then call a provider Basal never named.
        admitted(policy.admit(&flow(1), "typesafe").await);
        assert_eq!(stub.flow_asks.load(Ordering::SeqCst), 1);
    }

    fn approved_providers(providers: Vec<String>) -> broca_subc::FlowPolicy {
        broca_subc::FlowPolicy::Allowed(broca_subc::ApprovedFlowProviders {
            version: 7,
            code_hash: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".into(),
            providers,
        })
    }

    #[tokio::test]
    async fn an_unapproved_flow_is_refused_by_name_and_nothing_is_cached() {
        let stub = Stub::answering(broca_subc::PrivateContent::unmarked()).answering_flows(
            broca_subc::FlowPolicy::NotApproved {
                message: "this flow has no approved version".into(),
            },
        );
        let policy = policy(listed(), stub.clone());
        let logs = broca_test_support::LogCapture::new();
        for _ in 0..2 {
            let error = refused(logs.scope_future(policy.admit(&flow(1), "typesafe")).await);
            assert_eq!(error["code"], "flow_not_approved");
        }
        assert_eq!(stub.flow_asks.load(Ordering::SeqCst), 2);
        assert!(logs
            .events()
            .iter()
            .any(|event| event.level == tracing::Level::WARN
                && event.fields.get("code").map(String::as_str) == Some("flow_not_approved")));
    }

    #[tokio::test]
    async fn an_absent_basal_operation_narrows_a_marked_flow_to_the_base_set() {
        // The stub serves no `flow.private_content_providers` at all, which is what an older
        // Basal or an unapproved one looks like here: the base set, and nothing cached.
        let stub = Stub::answering(marked(&["person_browser"]));
        let policy = policy(listed(), stub.clone());
        let error = refused(policy.admit(&flow(1), "typesafe").await);
        assert_eq!(error["code"], "provider_not_allowed");
        for _ in 0..2 {
            refused(policy.admit(&flow(2), "typesafe").await);
        }
        assert_eq!(stub.flow_asks.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn a_marked_flow_calls_the_base_set_and_basals_list() {
        let stub = Stub::answering(marked(&["person_browser"]))
            .answering_flows(approved_providers(vec!["cloudflare-workers-ai".into()]));
        let policy = policy(listed(), stub.clone());
        admitted(policy.admit(&flow(1), "anthropic").await);
        admitted(policy.admit(&flow(1), "cloudflare-workers-ai").await);
        let error = refused(policy.admit(&flow(1), "typesafe").await);
        assert_eq!(error["code"], "provider_not_allowed");
        // Basal is asked once for the life of the flow's scope identity.
        assert_eq!(stub.flow_asks.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn approved_flow_metadata_is_logged_on_fresh_and_cached_use() {
        let stub = Stub::answering(marked(&["person_browser"]))
            .answering_flows(approved_providers(vec!["typesafe".into()]));
        let policy = policy(listed(), stub.clone());
        let logs = broca_test_support::LogCapture::new();
        logs.scope_future(async {
            admitted(policy.admit(&flow(1), "typesafe").await);
            admitted(policy.admit(&flow(1), "typesafe").await);
        })
        .await;
        assert_eq!(stub.flow_asks.load(Ordering::SeqCst), 1);
        let events: Vec<_> = logs
            .events()
            .into_iter()
            .filter(|event| {
                event.target == "llm_tools"
                    && event.level == tracing::Level::INFO
                    && event.message() == "using the flow's approved provider policy"
            })
            .collect();
        assert_eq!(events.len(), 2);
        for event in events {
            assert_eq!(event.fields["version"], "7");
            assert_eq!(
                event.fields["code_hash"],
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
            );
        }
    }

    #[tokio::test]
    async fn empty_approved_flow_providers_add_nothing_to_the_base_set() {
        let stub = Stub::answering(marked(&["person_browser"]))
            .answering_flows(approved_providers(vec![]));
        let policy = policy(listed(), stub.clone());
        admitted(policy.admit(&flow(1), "anthropic").await);
        assert_eq!(stub.flow_asks.load(Ordering::SeqCst), 0);
        for _ in 0..2 {
            assert_eq!(
                refused(policy.admit(&flow(1), "typesafe").await)["code"],
                "provider_not_allowed"
            );
        }
        assert_eq!(stub.flow_asks.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn permanent_and_transient_basal_refusals_warn_and_never_expand_the_base_set() {
        for code in [
            "not_permitted",
            "invalid_params",
            "module_warming",
            "storage_unavailable",
        ] {
            let stub = Stub::answering(marked(&["person_browser"]));
            *stub.flow.lock().unwrap() = Some(Err(broca_subc::FlowProvidersError::Refused {
                code: code.into(),
                message: "Basal refused the lookup".into(),
                detail: None,
            }));
            let policy = policy(listed(), stub.clone());
            admitted(policy.admit(&flow(1), "anthropic").await);
            assert_eq!(stub.flow_asks.load(Ordering::SeqCst), 0);
            let logs = broca_test_support::LogCapture::new();
            for _ in 0..2 {
                let error = logs.scope_future(policy.admit(&flow(1), "typesafe")).await;
                assert_eq!(refused(error)["code"], "provider_not_allowed");
            }
            assert_eq!(stub.flow_asks.load(Ordering::SeqCst), 2);
            assert!(policy.flows.lock().unwrap().is_empty());
            assert!(logs
                .events()
                .iter()
                .any(|event| event.level == tracing::Level::WARN
                    && event.fields.get("code").map(String::as_str) == Some(code)));
        }
    }

    /// The answer caches stay bounded however many scopes a long-running process sees, and keep
    /// the scopes used most recently.
    #[test]
    fn the_scope_caches_keep_only_the_most_recently_used_scopes() {
        let mut cache = ScopeCache::new();
        let last = MAX_CACHED_SCOPES as u64;
        for epoch in 0..last {
            cache.insert(identity(&run(epoch)), epoch);
        }
        assert!(cache.get_mut(&identity(&run(0))).is_some());
        cache.insert(identity(&run(last)), last);
        assert_eq!(cache.len(), MAX_CACHED_SCOPES);
        assert!(
            cache.contains_key(&identity(&run(0))),
            "a recent use keeps a scope"
        );
        assert!(
            !cache.contains_key(&identity(&run(1))),
            "the oldest scope goes"
        );
        assert!(cache.contains_key(&identity(&run(last))));
    }
}
