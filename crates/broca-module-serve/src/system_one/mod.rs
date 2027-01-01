//! System One: broca serving one-pass decision models (`classifier/v1`) beside its agent
//! sessions, in the same process.
//!
//! A System One model answers in one pass and bills on input only. A caller opens a route to
//! broca's management surface declaring the `classifier` role (see
//! [`broca_subc::CLASSIFIER_ROLE_VERSIONS`]) and sends `classify.run` batches: one model, a
//! set of questions, and items, each answered by one provider call. The role's rules are the
//! published contracts `cortexkit-role-classifier` (its `CONTRACT.md`) and
//! `cortexkit-model-batch` (its `RULES.md`).
//!
//! Sharing a process with agent sessions puts one hard requirement on everything here: this
//! path can never block, interrupt or corrupt a session. So:
//!
//! - It holds no session. Nothing here opens or creates a session, takes a session lease, or
//!   reads or writes a WAL or `run-index.db`. Its durable record is its own SQLite file
//!   (`broca_store::SystemOneStore`).
//! - Each batch call runs on its own task ([`SystemOne::spawn_call`]), never on the serve
//!   loop, and holds none of the connection's request slots, so a slow or hung provider waits
//!   only on itself. Concurrency is capped per process (batch calls) and per model (provider
//!   calls).
//! - A panic while serving a call answers that call with an error and releases its batch;
//!   nothing else sees it.
//! - Each running batch call raises broca's busy gauge, so a drain waits for it within the
//!   existing grace, and never longer.

mod budget;
pub(crate) use budget::with_spending_causes;
mod clairic;
mod classify;
mod extract;
pub(crate) use extract::extraction_refusal_body;
mod images;
mod lease;
pub(crate) mod list_admission;
mod routed;
mod send_once;
pub use images::ImageResolver;
pub(crate) use images::PreparedImages;
pub(crate) use routed::ToolRoute;
pub(crate) use routed::CONSUMER_ROOT as ROUTING_CONSUMER_ROOT;
pub use routed::{Routing, RoutingCredentials, VaultRoutingCredentials};
pub mod credential;
pub mod openai_decisions;
pub mod typesafe;
pub mod workers_ai;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use broca_catalog::ModelBatchRow;
use broca_core::provider::BeforeAttempt;
use broca_store::SystemOneStore;
use cortexkit_role_classifier::{
    describe::{ImageSupport, Limits, ModelEntry, Price, RoleDescribe},
    errors::{ErrorClass, Refusal, RefusalDetail},
};
use serde_json::value::RawValue;
use tokio::sync::Semaphore;

use crate::catalog_trust::{CatalogTrustReader, FrozenListId};

#[cfg(test)]
type AfterFallbackRelease = Box<dyn FnOnce(Arc<SystemOneStore>) + Send>;

/// The store's role key for `classifier/v1` batches, and the role a [`SystemOne`] serves
/// under unless [`SystemOne::with_store_role`] names another.
pub(crate) const STORE_ROLE: &str = "classifier";

/// The store's role key for the `llm.classify/v1` tool's batches. The tool runs on its own
/// [`SystemOne`] under this role, so a tool call and a `classifier/v1` batch that happen to
/// share a `batch_id` are two batches: neither replays, holds or refuses the other.
pub const LLM_CLASSIFY_STORE_ROLE: &str = "llm.classify";

/// The method names this surface answers.
pub const OP_ROLE_DESCRIBE: &str = cortexkit_role_classifier::ops::ROLE_DESCRIBE;
pub const OP_CLASSIFY_RUN: &str = cortexkit_role_classifier::ops::CLASSIFY_RUN;
pub const OP_EXTRACT_RUN: &str = cortexkit_role_extractor::ops::EXTRACT_RUN;
pub use cortexkit_role_extractor::provider::models::CLAIRIC as CLAIRIC_MODEL_PATH;

/// The catalog id of TypeSafe's Jev 1.13.0.
pub const JEV_1_13_0: &str = cortexkit_role_classifier::provider::catalog_ids::JEV_1_13_0;
/// The catalog id of Cloudflare Workers AI's Clef.
pub const CLEF: &str = cortexkit_role_classifier::provider::catalog_ids::CLEF;
/// The catalog id of Cloudflare Workers AI's Clef-flash.
pub const CLEF_FLASH: &str = cortexkit_role_classifier::provider::catalog_ids::CLEF_FLASH;
/// The catalog row for OpenAI's Decisions endpoint, distinct from a chat model row.
pub const OPENAI_DECISIONS: &str = "openai/gpt-6-luna-decisions";

/// The code a call is answered with when serving it failed inside broca (a panic, or the
/// batch store refusing a write). Transient: the caller re-sends, and the stored outcomes
/// spare the provider calls already answered.
pub const INTERNAL_ERROR: &str = "internal_error";

/// How long a caller refused `batch_in_progress` is told to wait before re-sending.
pub const BATCH_IN_PROGRESS_RETRY_AFTER_MS: u64 = 1_000;

/// How often the retention sweep runs.
pub const SWEEP_INTERVAL: Duration = Duration::from_secs(60 * 60);

/// The limits this build serves under.
#[derive(Clone, Debug)]
pub struct Config {
    /// Most items in one batch. A call is synchronous, so a batch has to fit the caller's call
    /// deadline: items are sent one after another; each provider attempt is bounded by
    /// `attempt_timeout`, and a retry the provider asked for adds its attempts and wait.
    pub max_items: u64,
    /// Largest `classify.run` params, in bytes.
    pub max_request_bytes: u64,
    /// Batch calls this process runs at once; a call beyond it waits, on its own task.
    pub process_calls: usize,
    /// Provider calls one model gets at once.
    pub model_calls: usize,
    /// One provider attempt's whole deadline.
    pub attempt_timeout: Duration,
    /// The longest `Retry-After` the module waits out itself before a retry. A longer one
    /// ends the item with the provider's error, carrying the wait for the caller.
    pub max_retry_wait: Duration,
    /// Provider attempts per item, the first included.
    pub max_attempts: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            max_items: 16,
            max_request_bytes: 1024 * 1024,
            process_calls: 16,
            model_calls: 4,
            attempt_timeout: Duration::from_secs(30),
            max_retry_wait: Duration::from_secs(2),
            max_attempts: 3,
        }
    }
}

/// A catalog row, with the trust id of the model list it was read from.
#[derive(Clone, Debug)]
pub struct ListedRow {
    pub row: ModelBatchRow,
    /// `None` when that list has no id, or it is not known.
    pub trust_id: Option<String>,
}

/// What the module reads from its catalog. The live implementation is
/// [`LiveCatalog`]; tests supply rows directly.
pub trait BatchCatalog: Send + Sync {
    /// The row for a catalog id, `None` when the catalog lists none.
    fn row(&self, catalog_id: &str) -> Option<ModelBatchRow>;

    /// [`Self::row`] with its list's trust id, for a call that stores the row's prices. A catalog
    /// whose list can be replaced must read both from one copy of the list: a row stored with
    /// another list's id would pass as current after its own list was replaced. This default is
    /// for a catalog that has no id.
    fn listed(&self, catalog_id: &str) -> Option<ListedRow> {
        Some(ListedRow {
            row: self.row(catalog_id)?,
            trust_id: None,
        })
    }
}

/// broca's live catalog: the process-global snapshot, read without IO.
pub struct LiveCatalog;

impl BatchCatalog for LiveCatalog {
    fn row(&self, catalog_id: &str) -> Option<ModelBatchRow> {
        self.listed(catalog_id).map(|listed| listed.row)
    }

    fn listed(&self, catalog_id: &str) -> Option<ListedRow> {
        let list = broca_catalog::catalog().ok()?;
        Some(ListedRow {
            row: list.model_batch_row(catalog_id)?,
            trust_id: list.trust_id().map(str::to_owned),
        })
    }
}

/// What one provider attempt came back with.
#[derive(Clone, Debug)]
pub enum ProviderReply {
    /// HTTP 200, with the body as received.
    Answered(Vec<u8>),
    /// An answer tied to the credential resolved for this attempt, not a later lookup.
    AttributedAnswer {
        body: Vec<u8>,
        auth_selection: Option<String>,
        account_ref: Option<String>,
    },
    /// Any other HTTP status, with the wait the provider asked for, if it asked.
    Status {
        status: u16,
        retry_after_ms: Option<u64>,
    },
    /// A Cloudflare Workers AI reply that carried no answer: its HTTP status, the first
    /// `errors[].code` of its body when it named one, and the wait it asked for. Mapped by
    /// that code first, then by the status (the classifier role's Workers AI table).
    WorkersAiError {
        status: u16,
        code: Option<u64>,
        retry_after_ms: Option<u64>,
        /// The usage of a 200 whose envelope can't be used.
        reported: Option<Box<ReportedErrorUsage>>,
        credential_refusal_proof: Option<CredentialRefusalProof>,
    },
    /// An adapter-classified error. Provider codes remain diagnostic, separate from the
    /// role's error code; billing distinguishes rejected requests from possibly paid ones.
    ClassifiedError {
        error: cortexkit_role_classifier::errors::ItemError,
        provider_code: Option<String>,
        may_have_spent: bool,
        reported: Option<Box<ReportedErrorUsage>>,
        credential_refusal_proof: Option<CredentialRefusalProof>,
    },
    /// No reply: the attempt ran out of time, or the connection failed in a way that may
    /// have come after the request was sent, so the provider may have billed it.
    Transport(String),
    /// No reply because no connection was ever made (name lookup, a refused connect, TLS
    /// setup): nothing reached the provider. Answered exactly as [`Self::Transport`]; only the
    /// model tools' refusal spend tells the two apart.
    Unconnected(String),
    /// The vault refused the credential (it needs a new sign-in, isn't granted, is unreadable),
    /// so nothing was sent.
    Credential(String),
    /// The credential could not be read right now (the vault's listing hasn't loaded, or the
    /// vault couldn't be reached or couldn't refresh), so nothing was sent. Nothing is known to
    /// be wrong with the credential, and a later attempt may read it.
    CredentialUnavailable(String),
    /// A model tool's credential gate refused the sign-in the adapter was about to send with:
    /// the vault does not currently list it as billed per token. Nothing was sent.
    Unbillable(String),
    /// The check before the send held the request back, because the model list its batch was
    /// priced from may not be used now, or because the lease of its account wasn't renewed. This
    /// attempt sent nothing.
    Withheld(String),
}

/// A payment refusal proven by the provider's own response, separate from the item error.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CredentialRefusalProof {
    OpenAiPrepaidCredit,
    WorkersAiEntitlement,
}

/// Read only the fields used for proof, rejecting repeats instead of taking the last value.
/// Keep nested values raw so the adapter can apply the same check inside its error object.
fn refusal_fields<'a>(body: &'a str, names: &[&str]) -> Option<BTreeMap<String, &'a RawValue>> {
    use serde::de::{Deserializer, MapAccess, Visitor};

    struct Fields<'a>(&'a [&'a str]);

    impl<'de> Visitor<'de> for Fields<'_> {
        type Value = BTreeMap<String, &'de RawValue>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a provider error object")
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut fields = BTreeMap::new();
            while let Some((key, value)) = map.next_entry::<String, &RawValue>()? {
                if self.0.contains(&key.as_str()) && fields.insert(key, value).is_some() {
                    return Err(serde::de::Error::custom("repeated provider error field"));
                }
            }
            Ok(fields)
        }
    }

    let mut json = serde_json::Deserializer::from_str(body);
    let fields = json.deserialize_map(Fields(names)).ok()?;
    json.end().ok()?;
    Some(fields)
}

/// Usage and attribution from a response whose answer could not be used.
#[derive(Clone, Debug)]
pub struct ReportedErrorUsage {
    usage: cortexkit_role_classifier::reply::Usage,
    auth_selection: Option<String>,
    account_ref: Option<String>,
}

impl ReportedErrorUsage {
    /// The usage in a provider's answer, `{answers, usage}`, whatever its answers look like: a
    /// provider also bills an answer that broca can't use. `None` when it reports no count.
    fn read(
        answer: &[u8],
        auth_selection: Option<String>,
        account_ref: Option<String>,
    ) -> Option<Box<Self>> {
        #[derive(serde::Deserialize)]
        struct Metered {
            usage: Option<cortexkit_role_classifier::reply::Usage>,
        }
        let usage = serde_json::from_slice::<Metered>(answer).ok()?.usage?;
        (!usage.is_empty()).then(|| {
            Box::new(Self {
                usage,
                auth_selection,
                account_ref,
            })
        })
    }
}

/// One provider's classification endpoint.
#[async_trait]
pub trait ClassifierProvider: Send + Sync {
    /// The host item text is sent to, as `role.describe` names it.
    fn egress_host(&self) -> String;
    /// The id of the credential this provider presents, for `auth_failed`'s detail. Never a
    /// token.
    fn credential_id(&self) -> Option<String>;
    /// The credential source this adapter sends with, so a model tool can check and gate the
    /// sign-in it reads. `None` for an adapter that reads none.
    fn credential(&self) -> Option<Arc<dyn credential::CredentialSource>> {
        None
    }
    /// Build a per-run adapter without mutating a credential shared with other batches.
    fn with_credential(
        &self,
        _credential: Arc<dyn credential::CredentialSource>,
    ) -> Option<Arc<dyn ClassifierProvider>> {
        None
    }
    /// The same adapter, asking `check` right before each request it sends and answering
    /// [`ProviderReply::Withheld`] when the check says no. `None` for an adapter that can't ask.
    fn with_send_check(
        &self,
        _check: Arc<dyn BeforeAttempt>,
    ) -> Option<Arc<dyn ClassifierProvider>> {
        None
    }
    /// Send one provider request body (`{model, state, questions, images?}`) and return what
    /// came back.
    async fn call(&self, body: String) -> ProviderReply;
}

/// Budget hold, not a measurement: without tokens to price a possibly billed attempt,
/// reserve its full ceiling so another send cannot use money that may already be spent.
pub(crate) fn unknown_spend_debit(ceiling_nanos: Option<u64>) -> u64 {
    ceiling_nanos.unwrap_or(i64::MAX as u64)
}

/// One model broca routes, pinned in code: the catalog id, the provider's own model value,
/// and the module's limits for it. The catalog says whether the model is listed, its kind,
/// price and context; this says how broca reaches it.
#[derive(Clone)]
pub struct ModelPin {
    pub catalog_id: String,
    /// The `model` value the provider expects in its request body.
    pub provider_model: String,
    pub max_questions: u64,
    /// Images per item when the catalog row allows attachments; `None` for a text-only
    /// provider.
    pub images_max: Option<u64>,
    pub provider: Arc<dyn ClassifierProvider>,
}

/// TypeSafe's Jev 1.14.0 row in the curated catalog, the version Artificial Analysis's Decision
/// Index grades. The `cortexkit-role-classifier` crate defines a constant for 1.13.0 only;
/// newer versions come from the catalog and use the same TypeSafe endpoint and host as 1.13.0.
pub const JEV_1_14_0: &str = "typesafe/jev-1.14.0";

/// TypeSafe's Jev 1.16.0 row in the curated catalog.
pub const JEV_1_16_0: &str = "typesafe/jev-1.16.0";

/// A catalog key's provider id and model id. Catalog keys are `<provider>/<model>` and only
/// the provider id is free of slashes, so the key splits once, at its first slash: Clef's
/// `cloudflare-workers-ai/@cf/cloudflare/clef` is provider `cloudflare-workers-ai`, model
/// `@cf/cloudflare/clef`. Usage facts carry the two ids apart, as session facts do, so a
/// consumer prices them by the provider's own model id. `None` for a key that does not name
/// both.
pub(crate) fn catalog_key_parts(key: &str) -> Option<(&str, &str)> {
    key.split_once('/')
        .filter(|(provider, model)| !provider.is_empty() && !model.is_empty())
}

/// Consent uses only the catalog's human labels. A missing display fact is not permission
/// to show a provider or model identifier on the person's approval card.
pub(crate) fn consent_model_labels(row: &ModelBatchRow) -> Option<(&str, &str)> {
    let provider = row.provider_name.as_deref()?;
    let model = row.model_name.as_deref()?;
    if provider.trim().is_empty() || model.trim().is_empty() {
        return None;
    }
    Some((provider, model))
}

impl ModelPin {
    /// OpenAI Decisions, with a module image bound and OpenAI's 400-question limit.
    pub fn openai_decisions(provider: Arc<dyn ClassifierProvider>) -> Self {
        Self {
            catalog_id: OPENAI_DECISIONS.to_owned(),
            provider_model: openai_decisions::MODEL.to_owned(),
            max_questions: openai_decisions::MAX_QUESTIONS,
            images_max: Some(openai_decisions::MAX_IMAGES),
            provider,
        }
    }

    /// TypeSafe's Jev 1.13.0.
    pub fn jev(provider: Arc<dyn ClassifierProvider>) -> Self {
        Self::typesafe_jev(JEV_1_13_0, provider)
    }

    /// TypeSafe's Jev 1.14.0.
    pub fn jev_1_14(provider: Arc<dyn ClassifierProvider>) -> Self {
        Self::typesafe_jev(JEV_1_14_0, provider)
    }

    /// TypeSafe's Jev 1.16.0.
    pub fn jev_1_16(provider: Arc<dyn ClassifierProvider>) -> Self {
        Self::typesafe_jev(JEV_1_16_0, provider)
    }

    /// The TypeSafe Jev version `catalog_id` names, text only. The request's `model` is the
    /// catalog id's model part (`typesafe/jev-1.14.0` sends `jev-1.14.0`): a pinned version,
    /// never TypeSafe's moving `jev-latest` alias, which already names a newer model and would
    /// let it answer, and be billed, as the version asked for. TypeSafe states no question limit,
    /// so it takes the classifier role's general limit, `clef_limits::MAX_QUESTIONS` (64).
    fn typesafe_jev(catalog_id: &str, provider: Arc<dyn ClassifierProvider>) -> Self {
        let (_, model) = catalog_key_parts(catalog_id).expect("a pinned catalog id names a model");
        Self {
            catalog_id: catalog_id.to_owned(),
            provider_model: model.to_owned(),
            max_questions: cortexkit_role_classifier::provider::clef_limits::MAX_QUESTIONS as u64,
            images_max: None,
            provider,
        }
    }

    /// Cloudflare Workers AI's Clef, which takes `clef`: up to 64 questions and 4 images per
    /// item (Cloudflare's limits), images only where the catalog row allows attachments.
    pub fn clef(provider: Arc<dyn ClassifierProvider>) -> Self {
        Self::workers_ai(
            CLEF,
            cortexkit_role_classifier::provider::models::CLEF,
            provider,
        )
    }

    /// Cloudflare Workers AI's Clef-flash, which takes `clef-flash`, with Clef's limits.
    pub fn clef_flash(provider: Arc<dyn ClassifierProvider>) -> Self {
        Self::workers_ai(
            CLEF_FLASH,
            cortexkit_role_classifier::provider::models::CLEF_FLASH,
            provider,
        )
    }

    fn workers_ai(
        catalog_id: &str,
        provider_model: &str,
        provider: Arc<dyn ClassifierProvider>,
    ) -> Self {
        use cortexkit_role_classifier::provider::clef_limits;
        Self {
            catalog_id: catalog_id.to_owned(),
            provider_model: provider_model.to_owned(),
            max_questions: clef_limits::MAX_QUESTIONS as u64,
            images_max: Some(clef_limits::MAX_IMAGES as u64),
            provider,
        }
    }
}

#[derive(Default)]
struct FactFlush {
    generation: Option<u64>,
    pending: Arc<[broca_store::system_one::PendingFact]>,
    next: usize,
    conflicts: HashSet<String>,
}

/// The System One service: the batch store, the routing pins, and the concurrency caps.
pub struct SystemOne {
    routing: Option<Routing>,
    extractor: Option<extract::Extractor>,
    image_resolver: Option<Arc<dyn ImageResolver>>,
    store: Option<Arc<SystemOneStore>>,
    /// The store role every batch this service claims, records and releases is keyed under.
    role: String,
    /// This process's name on a batch it holds, so a hold left by another process is told
    /// apart and a write after a lost hold is refused.
    owner: String,
    catalog: Arc<dyn BatchCatalog>,
    pins: Vec<ModelPin>,
    config: Config,
    /// Batch ids a call in this process holds now: the in-process half of single flight.
    claims: Mutex<HashMap<String, broca_store::system_one::BatchScope>>,
    call_slots: Arc<Semaphore>,
    model_slots: Mutex<HashMap<String, Arc<Semaphore>>>,
    in_flight: Arc<AtomicUsize>,
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    metrics: Arc<Mutex<Metrics>>,
    export: Option<Arc<broca_store::SqliteStore>>,
    fact_flush: Arc<Mutex<FactFlush>>,
    /// How the vault bills each sign-in, consulted only by the model tools. Unset, no vault
    /// sign-in is eligible for a model tool.
    tool_billing: Option<credential::ChargeBasisLookup>,
    /// Asked right before each provider request. `None` sends without asking.
    catalog_trust: Option<Arc<CatalogTrustReader>>,
    send_list: Option<Arc<crate::catalog_trust::SendList>>,
    /// Asked before paid work that routing didn't admit. `None` sends without asking.
    spend_budget: Option<Arc<dyn broca_session_loop::spend_limit::BudgetOwner>>,
    /// Tests only: when set, the next store release made from a hold's `Drop` (the fallback
    /// for a panicked or dropped call) waits until the sender side is dropped. A test holds
    /// it shut to prove that a call which ends normally never leaves its release to that
    /// fallback, since a release still pending after the reply refuses an immediate re-send.
    #[cfg(test)]
    fallback_release_gate: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    /// Runs after the fallback releases the row but still owns the store's owner lock.
    #[cfg(test)]
    after_fallback_release: Mutex<Option<AfterFallbackRelease>>,
    /// Tests hold publication after the outcome/outbox commit to expose premature replay.
    #[cfg(test)]
    pub(crate) fact_publish_hook: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    fact_scans: AtomicUsize,
    #[cfg(test)]
    routing_journal_writes: AtomicUsize,
}

/// The batch identifies the caller for replay. The project on the service's route stamp
/// also identifies whose spending limits apply, but is not part of the batch key.
pub(crate) struct ToolScope<'a> {
    pub(crate) batch: &'a broca_store::system_one::BatchScope,
    pub(crate) project_id: Option<&'a str>,
}

/// Pricing accepted before private-content admission, with the list needed to check it again
/// if the call was held.
#[derive(Clone)]
pub(crate) struct ToolAdmission {
    pub(crate) frozen_row: String,
    /// The trust id of the model list `frozen_row` was taken from, when it is known. It stays
    /// with the prices: a stored or held row passes on its own id, never the current list's.
    pub(crate) trust_id: Option<String>,
}

/// Process-lifetime observations only. No batch ids, questions, states or answers enter health.
#[derive(Default, serde::Serialize)]
struct Metrics {
    batches_answered: u64,
    batches_failed: u64,
    items_answered: u64,
    items_failed: u64,
    spend_nanos_by_model: std::collections::BTreeMap<String, u64>,
    last_provider_error: std::collections::BTreeMap<String, String>,
}

/// The wall clock in milliseconds since the Unix epoch.
pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as i64)
}

impl SystemOne {
    /// [`Self::spawn_call`] for a call admitted before it runs. When `admitted_at_ms` is given
    /// and the batch is new, its seven-day retention runs from that time rather than from
    /// now, so a call held for consent and executed later expires on the same day as the
    /// record of its admission. A batch already recorded keeps its first admission time.
    pub async fn spawn_call_admitted_at(
        self: Arc<Self>,
        params: String,
        scope: broca_store::system_one::BatchScope,
        admitted_at_ms: Option<i64>,
    ) -> Result<Box<RawValue>, Vec<u8>> {
        // An in-process caller has no route, so routing sees it as a direct opener.
        self.spawn_call_with_images(
            params,
            scope,
            admitted_at_ms,
            images::PreparedImages::default(),
            routed::consumer_for(None),
            None,
        )
        .await
    }

    /// Run one `classify.run` on a task of its own and wait for it. A panic inside answers
    /// this call `internal_error`; the batch it held is released by its hold's drop.
    pub async fn spawn_call(
        self: Arc<Self>,
        params: String,
        scope: broca_store::system_one::BatchScope,
    ) -> Result<Box<RawValue>, Vec<u8>> {
        self.spawn_call_admitted_at(params, scope, None).await
    }

    /// A service over `store`. `in_flight` is the gauge each running batch call raises (the
    /// registry's `batches_in_flight_gauge`).
    pub fn new(
        store: impl Into<Option<Arc<SystemOneStore>>>,
        owner: impl Into<String>,
        catalog: Arc<dyn BatchCatalog>,
        pins: Vec<ModelPin>,
        config: Config,
        in_flight: Arc<AtomicUsize>,
    ) -> Self {
        Self {
            routing: None,
            extractor: None,
            image_resolver: None,
            store: store.into(),
            role: STORE_ROLE.to_owned(),
            owner: owner.into(),
            catalog,
            pins,
            call_slots: Arc::new(Semaphore::new(config.process_calls.max(1))),
            config,
            claims: Mutex::new(HashMap::new()),
            model_slots: Mutex::new(HashMap::new()),
            in_flight,
            clock: Arc::new(now_ms),
            metrics: Arc::default(),
            export: None,
            fact_flush: Arc::default(),
            tool_billing: None,
            catalog_trust: None,
            send_list: None,
            spend_budget: None,
            #[cfg(test)]
            fallback_release_gate: Mutex::new(None),
            #[cfg(test)]
            after_fallback_release: Mutex::new(None),
            #[cfg(test)]
            fact_publish_hook: Mutex::new(None),
            #[cfg(test)]
            fact_scans: AtomicUsize::new(0),
            #[cfg(test)]
            routing_journal_writes: AtomicUsize::new(0),
        }
    }

    /// Reuse the daemon-wide immutable export stream, without opening any session projection.
    pub fn with_export(mut self, export: Arc<broca_store::SqliteStore>) -> Self {
        self.export = Some(export);
        self
    }

    /// Tell the model tools how the vault bills each sign-in, by exact vault id.
    /// `llm.classify/v1` and `llm.extract/v1` send only with a sign-in this answers as billed per
    /// token: it is checked when a call is admitted and again for the credential each provider
    /// attempt actually reads. Forks for the tools and the extractor inherit it. Without it,
    /// every vault sign-in is refused to the tools; an adapter that presents no credential (a
    /// stand-in on the mock provider path, where no vault is opened) is not affected.
    pub fn with_tool_billing(mut self, billing: credential::ChargeBasisLookup) -> Self {
        self.tool_billing = Some(billing);
        self.rebind_extractor();
        self
    }

    /// Stop every provider request of a batch whose model list `reader` no longer permits. The
    /// extractor and the forks for the tools inherit it. In the server the executor installs
    /// the same reader on the shared routing client.
    pub fn with_catalog_trust(mut self, reader: Arc<CatalogTrustReader>) -> Self {
        self.catalog_trust = Some(reader);
        self.rebind_extractor();
        self
    }

    /// Resolve new System One work only from an installed list that trust permits.
    pub fn with_send_list(mut self, list: Arc<crate::catalog_trust::SendList>) -> Self {
        self.send_list = Some(list);
        self.rebind_extractor();
        self
    }

    /// The check for the requests of a batch priced from the model list with the id `trust_id`.
    fn send_check(&self, trust_id: Option<&str>) -> Option<Arc<dyn BeforeAttempt>> {
        self.catalog_trust
            .as_ref()
            .map(|reader| reader.request_check(FrozenListId::known(trust_id)))
    }

    /// `provider`, asking [`Self::send_check`] before each request. An adapter that can't ask is
    /// refused rather than used unchecked.
    fn checked_provider(
        &self,
        provider: Arc<dyn ClassifierProvider>,
        trust_id: Option<&str>,
    ) -> Result<Arc<dyn ClassifierProvider>, Refusal> {
        match self.send_check(trust_id) {
            None => Ok(provider),
            Some(check) => provider
                .with_send_check(check)
                .ok_or_else(|| internal_refusal("the adapter cannot check its model list")),
        }
    }

    /// The adapter a model tool sends through in place of `provider`. An adapter that presents
    /// no credential is returned as it is. Otherwise its sign-in must be one the vault bills per
    /// token, and the adapter comes back bound to a credential that checks every secret it reads
    /// again, so a change after this check still stops the send. The error says why the sign-in
    /// is not eligible.
    pub(crate) fn tool_provider(
        &self,
        provider: &Arc<dyn ClassifierProvider>,
    ) -> Result<Arc<dyn ClassifierProvider>, ToolSignIn> {
        match self.tool_credential(provider.credential_id(), provider.credential())? {
            None => Ok(provider.clone()),
            Some(source) => provider.with_credential(source).ok_or_else(|| {
                ToolSignIn::Ineligible("the adapter cannot bind a checked credential".to_owned())
            }),
        }
    }

    /// The tool's checked credential for a source reporting `credential_id`, or `None` when it
    /// presents no credential at all. See [`Self::tool_provider`].
    pub(crate) fn tool_credential(
        &self,
        credential_id: Option<String>,
        source: Option<Arc<dyn credential::CredentialSource>>,
    ) -> Result<Option<Arc<dyn credential::CredentialSource>>, ToolSignIn> {
        let Some(credential_id) = credential_id else {
            return Ok(None);
        };
        let unchecked = || {
            ToolSignIn::Ineligible(format!(
                "the credential {credential_id} is not a vault sign-in whose billing can be checked"
            ))
        };
        let source = source.ok_or_else(unchecked)?;
        let vault_id = source
            .vault_id()
            .map_err(|error| match error {
                // The vault can't answer yet (its listing hasn't loaded, as right after a start,
                // or it is unreachable). That says nothing about the sign-in itself.
                credential::CredentialError::Unavailable(reason) => ToolSignIn::Unavailable(
                    format!("the sign-in for {credential_id} could not be resolved yet: {reason}"),
                ),
                // Missing, or not the only one: the reason already says what to do.
                credential::CredentialError::Refused(reason) => ToolSignIn::Missing(reason),
                credential::CredentialError::Unbillable(reason) => ToolSignIn::Ineligible(format!(
                    "the sign-in for {credential_id} could not be resolved: {reason}"
                )),
            })?
            .ok_or_else(unchecked)?;
        if !credential::billed_per_token(self.tool_billing.as_ref(), &vault_id) {
            return Err(ToolSignIn::Ineligible(format!(
                "the sign-in {vault_id} is not billed per token"
            )));
        }
        Ok(Some(Arc::new(credential::ToolBilledCredential {
            inner: source,
            billing: self.tool_billing.clone(),
        })))
    }

    /// Whether a routed account's sign-in, named by its vault id, is one a model tool may use.
    pub(crate) fn tool_account_billed(&self, vault_id: &str) -> bool {
        credential::billed_per_token(self.tool_billing.as_ref(), vault_id)
    }

    /// A routed account's source as a model tool sends with it, checked again on every read.
    pub(crate) fn tool_account_source(
        &self,
        source: Arc<dyn credential::CredentialSource>,
    ) -> Arc<dyn credential::CredentialSource> {
        Arc::new(credential::ToolBilledCredential {
            inner: source,
            billing: self.tool_billing.clone(),
        })
    }

    /// Discovery and consent still operate when the decision store could not be opened.
    pub fn store_damaged(&self) -> bool {
        self.store.is_none()
    }

    /// Whether the model list was withdrawn. The same reader judges the chats' requests, so this
    /// says whether they are refused as well.
    pub(crate) fn list_withdrawn(&self) -> bool {
        self.catalog_trust
            .as_ref()
            .is_some_and(|reader| reader.list_withdrawn())
    }

    /// Keep discovery available when startup recovery found damage after opening the store.
    pub fn without_damaged_store(mut self) -> Self {
        self.store = None;
        self.rebind_extractor();
        self
    }

    fn store(&self) -> &Arc<SystemOneStore> {
        self.store
            .as_ref()
            .expect("decision execution requires the batch store")
    }

    fn flush_facts(&self) -> Result<(), String> {
        use broca_store::export_index::SystemOneFactEmission;
        let (Some(export), Some(store)) = (&self.export, &self.store) else {
            return Ok(());
        };
        let state = || self.fact_flush.lock().unwrap_or_else(|p| p.into_inner());
        let (generation, pending, next) = {
            let mut state = state();
            let generation = store.fact_generation();
            if state.generation != Some(generation) {
                #[cfg(test)]
                self.fact_scans.fetch_add(1, Ordering::Relaxed);
                state.pending = store.pending_facts().map_err(|e| e.to_string())?.into();
                state.generation = Some(generation);
                state.next = 0;
            }
            (generation, state.pending.clone(), state.next)
        };
        for (index, pending) in pending.iter().enumerate().skip(next) {
            let advance = || {
                let mut state = state();
                if state.generation == Some(generation) {
                    state.next = state.next.max(index + 1);
                }
            };
            let fact = &pending.fact;
            if state().conflicts.contains(&fact.fact_id) {
                advance();
                continue;
            }
            #[cfg(test)]
            {
                let hook = self.fact_publish_hook.lock().unwrap().clone();
                if let Some(hook) = hook {
                    hook();
                }
            }
            match export
                .emit_system_one_fact(&pending.fact)
                .map_err(|e| e.to_string())?
            {
                SystemOneFactEmission::Inserted => {
                    let mut metrics = self.metrics.lock().unwrap_or_else(|p| p.into_inner());
                    // Health keys spend by catalog key, which the fact's bare model id alone does
                    // not name. A fact written by an older build already carries the whole key as
                    // its model and is counted under it unchanged.
                    let catalog_key = if fact.model.starts_with(&format!("{}/", fact.provider)) {
                        fact.model.clone()
                    } else {
                        format!("{}/{}", fact.provider, fact.model)
                    };
                    let spend = metrics.spend_nanos_by_model.entry(catalog_key).or_default();
                    *spend = spend.saturating_add(pending.spend_nanos);
                }
                SystemOneFactEmission::AlreadyPresent => {}
                SystemOneFactEmission::ConflictingBytes => {
                    // Keep the original intent for inspection. Re-sending immutable bytes cannot
                    // resolve an identity conflict, and must not block newer measurements.
                    if state().conflicts.insert(fact.fact_id.clone()) {
                        tracing::error!(target: "system_one", fact_id = %fact.fact_id,
                        "usage export fact conflicts with stored bytes; retaining the outbox row");
                    }
                    advance();
                    continue;
                }
            }
            store
                .acknowledge_fact(&pending.fact.fact_id)
                .map_err(|e| e.to_string())?;
            advance();
        }
        // The snapshot is kept across transient failures, but a settled backlog need not
        // occupy memory. A newly committed fact may already have caused another pass to load
        // a newer snapshot.
        let mut state = state();
        if state.generation == Some(generation) {
            state.pending = Arc::default();
        }
        Ok(())
    }

    async fn publish_facts(self: &Arc<Self>) -> Result<(), Refusal> {
        let service = Arc::clone(self);
        tokio::task::spawn_blocking(move || service.flush_facts())
            .await
            .map_err(|_| internal_refusal("usage export task failed"))?
            .map_err(|_| internal_refusal("usage export is unavailable; re-send the batch"))
    }

    pub fn health(&self) -> serde_json::Value {
        let metrics = self.metrics.lock().unwrap_or_else(|p| p.into_inner());
        let mut value = serde_json::to_value(&*metrics).expect("health counters encode");
        value["batches_in_flight"] = self.in_flight.load(Ordering::Relaxed).into();
        value
    }

    /// Serve under another store role. Each `SystemOne` keeps its own in-process claims and its
    /// own process-call and per-model semaphores, so a second instance under another role (the
    /// `llm.classify/v1` tool's, [`LLM_CLASSIFY_STORE_ROLE`]) can share the batch store
    /// without sharing a batch id space or concurrency with `classifier/v1`.
    pub fn with_store_role(mut self, role: impl Into<String>) -> Self {
        self.role = role.into();
        self
    }

    /// The store role this service's batches are keyed under.
    pub fn store_role(&self) -> &str {
        &self.role
    }

    /// Share durable storage and provider clients, but not claims or concurrency permits.
    /// Startup releases abandoned claims once, before either instance starts serving.
    pub fn fork_for_tools(&self) -> Self {
        let mut service = Self::new(
            self.store.clone(),
            self.owner.clone(),
            self.catalog.clone(),
            self.pins.clone(),
            self.config.clone(),
            self.in_flight.clone(),
        )
        .with_store_role(LLM_CLASSIFY_STORE_ROLE)
        .with_clock(self.clock.clone());
        service.export = self.export.clone();
        service.fact_flush = self.fact_flush.clone();
        service.tool_billing = self.tool_billing.clone();
        service.catalog_trust = self.catalog_trust.clone();
        service.send_list = self.send_list.clone();
        service.spend_budget = self.spend_budget.clone();
        service.image_resolver = self.image_resolver.clone();
        service.routing = self.routing.clone();
        self.fork_tool_extractor(&mut service);
        service
    }

    pub(crate) fn tool_now(&self) -> i64 {
        (self.clock)()
    }

    /// The `llm.complete/v1` tool over this service's batch store, as this process, on its clock.
    /// It records under its own store role, so its keys never meet a batch's.
    pub fn complete(
        &self,
        select: Arc<dyn crate::llm_tools::complete::Select>,
        sessions: Arc<dyn crate::llm_tools::complete::Sessions>,
    ) -> crate::llm_tools::complete::Complete {
        crate::llm_tools::complete::Complete::new(
            self.store.clone(),
            self.owner.clone(),
            select,
            sessions,
            "broca",
        )
        .with_clock(self.clock.clone())
        .with_send_list(self.send_list.clone())
    }

    pub(crate) fn admit_tool(
        &self,
        params: &str,
        stored: Option<&broca_store::system_one::StoredBatch>,
    ) -> Result<ToolAdmission, Refusal> {
        classify::admit_tool(self, params, stored)
    }

    pub(crate) fn tool_model_row(&self, model: &str) -> Option<ModelBatchRow> {
        self.catalog.row(model)
    }

    pub(crate) async fn replay_tool(
        self: &Arc<Self>,
        params: &str,
        stored: &broca_store::system_one::StoredBatch,
    ) -> Result<Box<RawValue>, Refusal> {
        // The outcome and outbox commit together, but publication is a separate transaction.
        // A replay can see that outcome while its original execution is still exporting it.
        self.publish_facts().await?;
        classify::replay_tool(params, stored)
    }

    pub(crate) async fn execute_tool(
        self: Arc<Self>,
        params: String,
        scope: ToolScope<'_>,
        args_digest: String,
        admission: ToolAdmission,
        admitted_at_ms: Option<i64>,
        images: Arc<images::PreparedImages>,
    ) -> Result<Box<RawValue>, Refusal> {
        // Every refusal of a model tool states its spend. One that no step marked is marked
        // here by whether a provider attempt was ever started: before the first one nothing was
        // spent; after it the provider may have billed a call nothing measured.
        let mut dispatched = false;
        let answer = async {
            self.sweep()
                .await
                .map_err(|_| internal_refusal("batch retention is unavailable"))?;
            let gauge = self.in_flight.clone();
            gauge.fetch_add(1, Ordering::Relaxed);
            let _lowered = GaugeGuard(gauge);
            let _slot = self.call_slots.clone().acquire_owned().await;
            classify::run_inner(
                &self,
                &params,
                scope.batch,
                admitted_at_ms,
                Some((&args_digest, &admission)),
                Some(&images),
                scope.project_id,
                &mut dispatched,
            )
            .await
        }
        .await;
        let spend = crate::llm_tools::spend::Spend::unmarked(dispatched);
        answer.map_err(|refusal| spend.mark_undeclared(refusal))
    }

    pub(crate) async fn execute_routed_tool(
        self: &Arc<Self>,
        params: &str,
        scope: &broca_store::system_one::BatchScope,
        args_digest: &str,
        route: ToolRoute,
        admitted_at_ms: Option<i64>,
        images: &images::PreparedImages,
    ) -> Result<Box<RawValue>, Vec<u8>> {
        let gauge = self.in_flight.clone();
        gauge.fetch_add(1, Ordering::Relaxed);
        let _lowered = GaugeGuard(gauge);
        let _slot = self.call_slots.acquire().await;
        routed::run_tool(
            self,
            params,
            scope,
            admitted_at_ms,
            images,
            routed::ToolRun { args_digest, route },
        )
        .await
    }

    /// The batch recorded under this service's role for `batch_id`, with its outcomes; `None`
    /// when there is none or its routed content expired. Cleanup uses a separate raw snapshot.
    pub async fn stored_batch(
        &self,
        batch_id: &str,
    ) -> Result<Option<broca_store::system_one::StoredBatch>, String> {
        let store = self
            .store
            .clone()
            .ok_or(crate::start_databases::DECISION_DB_DAMAGED)?;
        let (role, batch_id) = (self.role.clone(), batch_id.to_owned());
        let now = (self.clock)();
        tokio::task::spawn_blocking(move || store.lookup_live(&role, &batch_id, now))
            .await
            .map_err(|e| e.to_string())?
            .map_err(|e| e.to_string())
    }

    async fn stored_batch_for_routing_cleanup(
        &self,
        batch_id: &str,
    ) -> Result<Option<broca_store::system_one::StoredBatch>, String> {
        let (store, role, id) = (self.store().clone(), self.role.clone(), batch_id.to_owned());
        tokio::task::spawn_blocking(move || store.lookup_for_routing_cleanup(&role, &id))
            .await
            .map_err(|error| error.to_string())?
            .map_err(|error| error.to_string())
    }

    /// Replace the clock; tests drive retention with it.
    pub fn with_clock(mut self, clock: Arc<dyn Fn() -> i64 + Send + Sync>) -> Self {
        self.clock = clock;
        self
    }

    /// Release provably abandoned batches without disturbing a live owner. Call before serving.
    pub fn release_abandoned(&self) -> Result<usize, String> {
        self.flush_facts()?;
        self.store().release_abandoned().map_err(|e| e.to_string())
    }

    /// [`Self::release_abandoned`], waiting up to `wait` for an owner still holding its lock to
    /// let go (see `SystemOneStore::release_abandoned_within`). Blocks the calling thread while
    /// it waits. Answers the batches released and those still claimed.
    pub fn release_abandoned_within(&self, wait: Duration) -> Result<(usize, usize), String> {
        self.flush_facts()?;
        self.store()
            .release_abandoned_within(wait)
            .map_err(|e| e.to_string())
    }

    /// Delete batches past retention. Returns how many batches went.
    pub async fn sweep(&self) -> Result<usize, String> {
        let store = self
            .store
            .clone()
            .ok_or(crate::start_databases::DECISION_DB_DAMAGED)?;
        let now = (self.clock)();
        tokio::task::spawn_blocking(move || store.sweep(now))
            .await
            .map_err(|e| e.to_string())?
            .map(|counts| counts.batches)
            .map_err(|e| e.to_string())
    }

    /// Run the retention sweep every [`SWEEP_INTERVAL`], first at once, until `stop` fires.
    pub fn spawn_sweeper(
        self: &Arc<Self>,
        stop: tokio_util::sync::CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        let service = Arc::clone(self);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(SWEEP_INTERVAL);
            loop {
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => return,
                    _ = tick.tick() => {}
                }
                match service.sweep().await {
                    Ok(0) => {}
                    Ok(batches) => tracing::info!(target: "system_one", batches,
                        "retention removed batches first admitted over seven days ago"),
                    Err(error) => tracing::warn!(target: "system_one", %error,
                        "retention sweep failed; it runs again within the hour"),
                }
            }
        })
    }

    fn pin(&self, catalog_id: &str) -> Option<&ModelPin> {
        self.pins.iter().find(|pin| pin.catalog_id == catalog_id)
    }

    fn model_slot(&self, catalog_id: &str) -> Arc<Semaphore> {
        let mut slots = self.model_slots.lock().unwrap_or_else(|p| p.into_inner());
        Arc::clone(
            slots
                .entry(catalog_id.to_owned())
                .or_insert_with(|| Arc::new(Semaphore::new(self.config.model_calls.max(1)))),
        )
    }

    /// The `role.describe` entry for a pinned model whose catalog row says it is a classifier.
    fn model_entry(&self, pin: &ModelPin, row: &ModelBatchRow) -> ModelEntry {
        let mut entry = ModelEntry::new(
            pin.catalog_id.clone(),
            pin.max_questions,
            self.config.max_items,
            row.context_tokens.filter(|tokens| *tokens > 0),
            pin.provider.egress_host(),
        );
        if let (Some(max), true) = (pin.images_max, row.attachment) {
            entry = entry.with_images(ImageSupport::new(max));
        }
        let rate = |nanos: Option<i64>| {
            nanos
                .and_then(|nanos| u64::try_from(nanos).ok())
                .map(cortexkit_model_batch::estimate::nanos_to_usd)
        };
        let (input, output) = (rate(row.input_rate_nanos), rate(row.output_rate_nanos));
        if input.is_some() || output.is_some() {
            let mut price = Price::new();
            if let Some(input) = input {
                price = price.with_input_per_mtok_usd(input);
            }
            if let Some(output) = output {
                price = price.with_output_per_mtok_usd(output);
            }
            entry = entry.with_price(price);
        }
        entry
    }

    fn classifier_models(&self) -> impl Iterator<Item = (&ModelPin, ModelBatchRow)> {
        self.pins.iter().filter_map(|pin| {
            let row = self.catalog.row(&pin.catalog_id)?;
            classify::is_classifier_row(&row).then_some((pin, row))
        })
    }

    pub(crate) fn has_classifier_login(&self, listing: &broca_subc::vault::ScopedList) -> bool {
        self.classifier_models().any(|(pin, _)| {
            catalog_key_parts(&pin.catalog_id).is_some_and(|(provider, _)| {
                !routed::classifier_candidates(listing, provider)
                    .accounts
                    .is_empty()
            })
        })
    }

    /// The `classifier/v1` `role.describe` answer: every pinned model the live catalog lists
    /// as a classifier, with the catalog's facts and this build's limits.
    pub fn describe(&self) -> RoleDescribe {
        let models = self
            .classifier_models()
            .map(|(pin, row)| self.model_entry(pin, &row))
            .collect();
        RoleDescribe::new(
            Limits::new(self.config.max_items, self.config.max_request_bytes),
            models,
        )
        .with_image_reference(cortexkit_model_batch::image::ImageReferenceSupport::new())
    }

    /// A fresh routing probe precedes the declaration. A previously reachable router is not
    /// enough evidence to offer model-less calls after its route has closed.
    pub async fn describe_live(&self) -> RoleDescribe {
        let describe = self.describe();
        if self.routing_ready(None).await.is_ok() {
            describe.with_routed_models()
        } else {
            describe
        }
    }

    /// Answer one request on a classifier route. The reply is the `result` text, or the body
    /// of the `ERROR` frame. `role.describe` is answered at once; `classify.run` on the
    /// caller's task (see [`Self::spawn_call`]).
    pub async fn answer(
        self: Arc<Self>,
        body: &[u8],
        principal: Option<&broca_protocol::BindPrincipal>,
        send: &broca_protocol::SendScope,
    ) -> Result<Box<RawValue>, Vec<u8>> {
        self.answer_in_project(body, principal, send, None).await
    }

    /// [`Self::answer`] for a caller whose route the daemon stamped with `project_id`.
    pub async fn answer_in_project(
        self: Arc<Self>,
        body: &[u8],
        principal: Option<&broca_protocol::BindPrincipal>,
        send: &broca_protocol::SendScope,
        project_id: Option<&str>,
    ) -> Result<Box<RawValue>, Vec<u8>> {
        #[derive(serde::Deserialize)]
        struct Envelope<'a> {
            method: String,
            #[serde(borrow, default)]
            params: Option<&'a RawValue>,
        }
        let envelope: Envelope<'_> = serde_json::from_slice(body).map_err(|e| {
            error_body(
                "invalid_request",
                &format!("request body not decodable: {e}"),
            )
        })?;
        let params = envelope.params.map_or("null", RawValue::get);
        match envelope.method.as_str() {
            OP_ROLE_DESCRIBE => {
                let empty = serde_json::from_str::<serde_json::Value>(params)
                    .ok()
                    .is_some_and(|value| {
                        value.is_null() || value.as_object().is_some_and(|map| map.is_empty())
                    });
                if !empty {
                    return Err(refusal_body(&Refusal::invalid_params(
                        "params",
                        "role.describe takes no params",
                    )));
                }
                serde_json::value::to_raw_value(&self.describe_live().await)
                    .map_err(|e| error_body(INTERNAL_ERROR, &e.to_string()))
            }
            OP_CLASSIFY_RUN if self.store_damaged() => Err(store_damaged_body()),
            OP_CLASSIFY_RUN => {
                let scope = caller_scope(principal, send).map_err(|e| {
                    self.metrics
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .batches_failed += 1;
                    refusal_body(&e)
                })?;
                let request = cortexkit_role_classifier::request::parse_request(params)
                    .map_err(|e| refusal_body(&e))?;
                let stored = self
                    .stored_batch(&request.batch_id)
                    .await
                    .map_err(|_| refusal_body(&internal_refusal("batch replay is unavailable")))?
                    .filter(|stored| {
                        (self.clock)().saturating_sub(stored.admitted_at_ms)
                            < broca_store::system_one::RETENTION_MS
                    });
                let images = self
                    .prepare_images(params, send, stored.as_ref())
                    .await
                    .map_err(|e| refusal_body(&e))?;
                self.spawn_call_with_images(
                    params.to_owned(),
                    scope,
                    None,
                    images,
                    routed::consumer_for(principal),
                    project_id.map(str::to_owned),
                )
                .await
            }
            other => Err(error_body(
                "unknown_method",
                &format!("unknown method '{other}' on a classifier/v1 route"),
            )),
        }
    }

    async fn spawn_call_with_images(
        self: Arc<Self>,
        params: String,
        scope: broca_store::system_one::BatchScope,
        admitted_at_ms: Option<i64>,
        images: images::PreparedImages,
        consumer: String,
        project_id: Option<String>,
    ) -> Result<Box<RawValue>, Vec<u8>> {
        if self.store_damaged() {
            return Err(store_damaged_body());
        }
        self.spawn_batch_task(move |service| async move {
            if service.role == STORE_ROLE {
                if let Some(reply) = routed::run(
                    &service,
                    &params,
                    &scope,
                    admitted_at_ms,
                    &images,
                    &consumer,
                )
                .await
                .map_err(routed::Error::bytes)?
                {
                    return Ok(reply);
                }
            }
            classify::run_inner(
                &service,
                &params,
                &scope,
                admitted_at_ms,
                None,
                Some(&images).filter(|images| !images.0.is_empty()),
                project_id.as_deref(),
                &mut false,
            )
            .await
            .map_err(|error| refusal_body(&error))
        })
        .await
    }

    async fn spawn_batch_task<F>(
        self: Arc<Self>,
        run: impl FnOnce(Arc<Self>) -> F + Send + 'static,
    ) -> Result<Box<RawValue>, Vec<u8>>
    where
        F: std::future::Future<Output = Result<Box<RawValue>, Vec<u8>>> + Send + 'static,
    {
        // Raised here and lowered by the task itself, so a caller that stops waiting (its
        // route closed) does not hide a call that is still running.
        let gauge = Arc::clone(&self.in_flight);
        gauge.fetch_add(1, Ordering::Relaxed);
        let lowered = GaugeGuard(gauge);
        let service = Arc::clone(&self);
        let spending = broca_session_loop::spend_limit::CallSpendContext::current();
        let task = tokio::spawn(spending.scope(async move {
            let _lowered = lowered;
            let _slot = Arc::clone(&service.call_slots).acquire_owned().await;
            with_spending_causes(run(service)).await
        }));
        let result = match task.await {
            Ok(Ok(reply)) => Ok(reply),
            Ok(Err(refusal)) => Err(refusal),
            Err(error) => {
                tracing::error!(target: "system_one", %error,
                    "a System One batch task ended abnormally; the call is answered internal_error");
                Err(refusal_body(&internal_refusal(
                    "serving this call failed inside broca; re-send the batch",
                )))
            }
        };
        let mut metrics = self.metrics.lock().unwrap_or_else(|p| p.into_inner());
        if result.is_ok() {
            metrics.batches_answered += 1;
        } else {
            metrics.batches_failed += 1;
        }
        result
    }
}

pub(crate) fn caller_scope(
    principal: Option<&broca_protocol::BindPrincipal>,
    send: &broca_protocol::SendScope,
) -> Result<broca_store::system_one::BatchScope, Refusal> {
    caller_scope_for(principal, send, "classifier")
}

pub(crate) fn caller_scope_for(
    principal: Option<&broca_protocol::BindPrincipal>,
    send: &broca_protocol::SendScope,
    role: &str,
) -> Result<broca_store::system_one::BatchScope, Refusal> {
    use broca_store::system_one::BatchScope;
    let stamp = match send {
        broca_protocol::SendScope::Stamped(bind) => Some(&bind.scope),
        _ => None,
    };
    if broca_core::scope_admission::is_flow_only(principal)
        && stamp.and_then(|s| s.flow_id.as_ref()).is_none()
    {
        return Err(Refusal::new(
            "flow_scope_required",
            format!("Basal {role} calls require a daemon-stamped flow scope"),
        ));
    }
    if let Some(stamp) = stamp {
        if let Some(flow_id) = &stamp.flow_id {
            return Ok(BatchScope::Flow {
                flow_id: flow_id.clone(),
            });
        }
        if let (Some(agent_id), Some(run_id)) = (&stamp.agent_id, &stamp.run_id) {
            return Ok(BatchScope::Run {
                agent_id: agent_id.clone(),
                run_id: run_id.clone(),
            });
        }
    }
    Err(Refusal::new(
        "scope_required",
        format!("{role} calls require a daemon-stamped agent/run or flow scope"),
    ))
}

/// Lowers the busy gauge when a call ends, however it ends.
struct GaugeGuard(Arc<AtomicUsize>);

impl Drop for GaugeGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// A transient refusal for a failure inside broca, so the caller re-sends.
pub(crate) fn internal_refusal(message: &str) -> Refusal {
    Refusal::new(INTERNAL_ERROR, message).with_detail(RefusalDetail::new(ErrorClass::Transient))
}

pub(crate) fn store_damaged_body() -> Vec<u8> {
    serde_json::to_vec(
        &subc_protocol::ErrorBody::new(
            "store_damaged",
            crate::start_databases::DECISION_DB_DAMAGED,
        )
        .with_detail(serde_json::json!({"class":"permanent", "retryable":false})),
    )
    .expect("the refusal encodes")
}

pub(crate) fn refusal_body(refusal: &Refusal) -> Vec<u8> {
    if refusal.code == broca_session_loop::spend_limit::SpendUnavailable::CODE {
        if let Some(causes) = budget::spending_causes() {
            let mut body = serde_json::to_value(refusal).expect("refusal encodes");
            body["detail"]["causes"] = causes;
            return serde_json::to_vec(&body).expect("refusal encodes");
        }
    }
    serde_json::to_vec(refusal).unwrap_or_else(|_| error_body(INTERNAL_ERROR, &refusal.message))
}

fn error_body(code: &str, message: &str) -> Vec<u8> {
    serde_json::to_vec(&subc_protocol::ErrorBody::new(code, message)).unwrap_or_default()
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;

#[cfg(test)]
pub(crate) use tests::with_test_routing;

#[cfg(test)]
#[path = "workers_ai_tests.rs"]
mod workers_ai_tests;

#[cfg(test)]
mod openai_decisions_tests;

#[cfg(test)]
mod single_request_tests;

#[cfg(test)]
mod proxy_tests;

#[cfg(test)]
mod send_once_tests;

#[cfg(test)]
pub(crate) mod test_sign_in;

#[cfg(test)]
mod tool_billing_tests;

#[cfg(test)]
mod list_check_tests;

#[cfg(test)]
mod budget_tests;

#[cfg(test)]
mod tool_admission_tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicI64};

    struct Catalog {
        present: AtomicBool,
        reads: AtomicUsize,
    }
    impl BatchCatalog for Catalog {
        fn row(&self, _: &str) -> Option<ModelBatchRow> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.present.load(Ordering::SeqCst).then(|| ModelBatchRow {
                model_name: None,
                provider_name: None,
                kind: Some("decision".into()),
                context_tokens: None,
                attachment: false,
                input_rate_nanos: Some(42_000_000),
                output_rate_nanos: Some(0),
            })
        }
    }
    struct Answer;
    #[async_trait::async_trait]
    impl ClassifierProvider for Answer {
        fn egress_host(&self) -> String {
            "localhost".into()
        }
        fn credential_id(&self) -> Option<String> {
            None
        }
        async fn call(&self, _: String) -> ProviderReply {
            ProviderReply::Answered(br#"{"model":"jev-1.13.0","answers":{"q":{"type":"noul","noul":0.5}},"usage":{"input_tokens":100}}"#.to_vec())
        }
    }

    #[tokio::test]
    async fn frozen_admission_and_original_time_survive_delayed_execution() {
        let catalog = Arc::new(Catalog {
            present: AtomicBool::new(true),
            reads: AtomicUsize::new(0),
        });
        let clock = Arc::new(AtomicI64::new(1000 + 24 * 60 * 60 * 1000));
        let read_clock = clock.clone();
        let service = Arc::new(
            SystemOne::new(
                Arc::new(SystemOneStore::open_in_memory().unwrap()),
                "delayed-owner",
                catalog.clone(),
                vec![ModelPin::jev(Arc::new(Answer))],
                Config::default(),
                Arc::default(),
            )
            .with_store_role(LLM_CLASSIFY_STORE_ROLE)
            .with_clock(Arc::new(move || read_clock.load(Ordering::SeqCst))),
        );
        let params = serde_json::json!({"batch_id":"held","model":JEV_1_13_0,"questions":{"q":{"type":"noul","instructions":"Flag?"}},"items":[{"state":"invented"}],"max_cost_usd":0.01}).to_string();
        let admission = service.admit_tool(&params, None).unwrap();
        catalog.present.store(false, Ordering::SeqCst);
        let scope = broca_store::system_one::BatchScope::Run {
            agent_id: "agent".into(),
            run_id: "run".into(),
        };
        service
            .clone()
            .execute_tool(
                params,
                ToolScope {
                    batch: &scope,
                    project_id: None,
                },
                "digest".into(),
                admission,
                Some(1000),
                Arc::new(images::PreparedImages::default()),
            )
            .await
            .unwrap();
        let stored = service.stored_batch("held").await.unwrap().unwrap();
        assert_eq!(
            stored.admitted_at_ms, 1000,
            "execution must not reset the admission anchor"
        );
        assert_eq!(stored.args_digest, "digest");
        assert_eq!(stored.outcomes.len(), 1);
        assert_eq!(
            catalog.reads.load(Ordering::SeqCst),
            1,
            "execution must not reread the admitted catalog row"
        );
        clock.store(
            1000 + broca_store::system_one::RETENTION_MS - 1,
            Ordering::SeqCst,
        );
        assert_eq!(service.sweep().await.unwrap(), 0);
        clock.fetch_add(1, Ordering::SeqCst);
        assert_eq!(service.sweep().await.unwrap(), 1);
    }
}

/// Why a model tool can't send with its sign-in now.
#[derive(Debug)]
pub(crate) enum ToolSignIn {
    /// The vault can't answer for the sign-in yet: its credential listing hasn't loaded, as
    /// right after a start, or the vault is unreachable. The same call can be repeated later.
    Unavailable(String),
    /// No single key can be picked for the model: there is none, or there are several.
    Missing(String),
    /// The sign-in isn't one a model tool may send with.
    Ineligible(String),
}

impl ToolSignIn {
    /// The message of the retryable refusal for a vault that can't answer yet.
    pub(crate) fn retry_message(reason: &str) -> String {
        format!(
            "the vault can't answer for the model tool's sign-in yet ({reason}); repeat the call with the same call_key later"
        )
    }
}
