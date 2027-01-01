//! Spending limits on batches and model tools whose account broca selects without routing.
//! Each test drives a caller's real request against a stand-in spending service
//! and a loopback stand-in for Cloudflare that counts the requests it receives.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::AtomicUsize;
use std::sync::Mutex;

use broca_core::AuthSelection;
use broca_protocol::spend_budget::{
    Period, RefuseReason, Scope, SpendLimit, UnpricedVerdictRequest, Verdict, VerdictRequest,
};
use broca_protocol::{BindIdentity, SessionScope};
use broca_provider::spec::CostSchedule;
use broca_session_loop::spend_limit::{
    BudgetOwner, BudgetReply, CallSpendContext, Question, RecheckGuard, SpendCheckOwner,
    SpendCheckReply,
};
use broca_store::grants::GrantsStore;
use broca_store::system_one::{BatchClaim, BatchScope, Claimed};
use broca_subc::{ConsentRecord, ConsentState};
use cortexkit_role_extractor::provider::catalog_ids::CLAIRIC;
use serde_json::{json, Value};
use tokio::time::Instant;

use super::credential::{CredentialError, CredentialSource, ProviderSecret};
use super::test_sign_in::Billing;
use super::workers_ai::{WorkersAi, CLEF_MODEL_PATH};
use super::workers_ai_tests::{
    loopback_hosts, start, Answer, Cloudflare, Vaulted, ACCOUNT, VAULTED_ROW,
};
use super::*;
use crate::llm_tools::consent::Consent;
use crate::llm_tools::held::HeldCalls;
use crate::llm_tools::held_images_tests::{principal, stamp, Io, Marked};
use crate::llm_tools::{ConsumerFormat, LlmTools, NoPrivateContent};

const RATE: i64 = 240_000_000;
const PROJECT: &str = "pj-example";
const FIRST: &str = "vault-row-first";
const SECOND: &str = "vault-row-second";

/// A provider whose listed key can change while the spending service answers.
struct Changing {
    issued: Mutex<&'static str>,
    /// How many of the next reads find no sign-in.
    unresolved: AtomicUsize,
    reads: AtomicUsize,
}

impl Changing {
    fn new(unresolved: usize) -> Arc<Self> {
        Arc::new(Self {
            issued: Mutex::new(FIRST),
            unresolved: AtomicUsize::new(unresolved),
            reads: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl CredentialSource for Changing {
    fn credential_id(&self) -> Option<String> {
        Some(workers_ai::CREDENTIAL_ID.into())
    }

    async fn bearer(&self) -> Result<Option<String>, CredentialError> {
        Ok(self.secret().await?.map(|secret| secret.token))
    }

    async fn secret(&self) -> Result<Option<ProviderSecret>, CredentialError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        Ok(Some(ProviderSecret {
            token: "synthetic-token-not-a-secret".into(),
            account_id: Some(ACCOUNT.into()),
            auth_selection: Some((*self.issued.lock().unwrap()).into()),
            hosts: loopback_hosts(),
        }))
    }

    fn vault_id(&self) -> Result<Option<String>, CredentialError> {
        if self
            .unresolved
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            return Err(CredentialError::Unavailable("not listed yet".into()));
        }
        Ok(Some((*self.issued.lock().unwrap()).into()))
    }
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Says {
    Allow,
    AllowWithoutHold,
    Refuse,
    TotalsUnsynced,
    Pending,
    /// The next question gets no answer.
    LoseOneReply,
    NotInstalled,
    Damaged,
    /// The question doesn't fit an earlier one with the same id.
    Mismatch,
}

/// The spending service: what it says, what it was asked and which holds were released.
pub(super) struct Tracker {
    module: &'static str,
    says: Mutex<Says>,
    takes_unpriced: bool,
    subscription: bool,
    wait: bool,
    asked: Mutex<Vec<Value>>,
    released: Mutex<Vec<String>>,
    /// Runs once, while a question waits for its answer.
    during: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Tracker {
    pub(super) fn new(says: Says) -> Arc<Self> {
        Self::with(says, true, false)
    }

    fn with(says: Says, takes_unpriced: bool, subscription: bool) -> Arc<Self> {
        Arc::new(Self {
            module: "astrocyte",
            says: Mutex::new(says),
            takes_unpriced,
            subscription,
            wait: false,
            asked: Mutex::default(),
            released: Mutex::default(),
            during: Mutex::default(),
        })
    }

    /// The same service under another module's name.
    pub(super) fn named(says: Says, module: &'static str) -> Arc<Self> {
        let mut tracker = Self::new(says);
        Arc::get_mut(&mut tracker).unwrap().module = module;
        tracker
    }

    fn waiting(says: Says) -> Arc<Self> {
        let mut tracker = Self::new(says);
        Arc::get_mut(&mut tracker).unwrap().wait = true;
        tracker
    }

    pub(super) fn say(&self, says: Says) {
        *self.says.lock().unwrap() = says;
    }

    fn asked(&self) -> Vec<Value> {
        self.asked.lock().unwrap().clone()
    }

    pub(super) fn released(&self) -> Vec<String> {
        self.released.lock().unwrap().clone()
    }

    async fn answer(&self, request: Value) -> BudgetReply {
        let hold = format!("hold-{}", request["request_id"].as_str().unwrap());
        self.asked.lock().unwrap().push(request);
        if let Some(during) = self.during.lock().unwrap().take() {
            during();
        }
        let limit = SpendLimit::new(Scope::Overall, Period::Day, 5, 5, 9);
        let says = *self.says.lock().unwrap();
        BudgetReply::answer(match says {
            Says::Allow => Verdict::allow_with_hold(hold, 60_000),
            Says::AllowWithoutHold => Verdict::allow(),
            Says::Refuse => Verdict::Refuse { limit },
            Says::TotalsUnsynced => Verdict::Refuse {
                limit: limit.with_reason(RefuseReason::TotalsUnsynced),
            },
            Says::Pending => Verdict::Pending {
                limit,
                card_id: "card".into(),
            },
            Says::LoseOneReply => {
                self.say(Says::Allow);
                std::future::pending().await
            }
            Says::Mismatch => Verdict::PlacementMismatch,
            Says::NotInstalled => return BudgetReply::Removed,
            Says::Damaged => panic!("a damaged Tracker sends a transport error, not a verdict"),
        })
    }
}

#[async_trait]
impl BudgetOwner for Tracker {
    fn writes_spend_checks(&self) -> bool {
        self.wait
    }
    fn must_wait_for_verdict(&self) -> bool {
        self.wait
    }

    async fn spend_check_owner(&self) -> Option<SpendCheckOwner> {
        Some(SpendCheckOwner {
            issuer: self.module.into(),
            instance: None,
            running: true,
            accepts_unpriced: true,
            extends_unpriced: false,
            reports_limits: true,
            approves_runs: false,
            releases_unused: false,
            approves_at_placement: false,
        })
    }

    async fn exact_step_verdict(
        &self,
        _: &SpendCheckOwner,
        request: Value,
        guard: RecheckGuard<'_>,
        deadline: Instant,
        _payer: Option<broca_session_loop::spend_limit::ExactPayer<'_>>,
    ) -> SpendCheckReply {
        if *self.says.lock().unwrap() == Says::Damaged {
            self.asked.lock().unwrap().push(request);
            return SpendCheckReply::Damaged(broca_session_loop::spend_limit::TrackerDamage {
                message: "The spending ledger needs repair.".into(),
                causes: Some(json!([{"code":"database_damaged"}])),
            });
        }
        tokio::select! {
            biased;
            () = guard.cancel.cancelled() => SpendCheckReply::Unanswered,
            () = tokio::time::sleep_until(deadline) => SpendCheckReply::Unanswered,
            reply = self.answer(request) => match reply {
                BudgetReply::Answer(answer) => SpendCheckReply::Answer(answer),
                _ => SpendCheckReply::Unanswered,
            },
        }
    }

    fn needs_check(&self, selection: &AuthSelection) -> bool {
        assert!(selection.resolved_credential_id.is_some());
        !self.subscription
    }

    fn rates(&self, _: &str, _: &str) -> Option<CostSchedule> {
        None
    }

    async fn verdict(
        &self,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        _: VerdictRequest,
        _: Question,
        _: Instant,
    ) -> BudgetReply {
        panic!("a batch belongs to no session")
    }

    async fn batch_verdict(&self, request: VerdictRequest, _: Instant) -> BudgetReply {
        request.validate().unwrap();
        self.answer(serde_json::to_value(request).unwrap()).await
    }

    async fn batch_unpriced_verdict(
        &self,
        request: UnpricedVerdictRequest,
        _: Instant,
    ) -> Option<BudgetReply> {
        if !self.takes_unpriced {
            return None;
        }
        request.validate().unwrap();
        Some(self.answer(serde_json::to_value(request).unwrap()).await)
    }

    async fn release(&self, release: broca_session_loop::spend_limit::HoldRelease<'_>) -> bool {
        if release.issuer.is_some_and(|issuer| issuer != self.module) {
            return false;
        }
        self.released
            .lock()
            .unwrap()
            .push(release.hold_id.to_owned());
        *self.says.lock().unwrap() != Says::NotInstalled
    }
}

struct Rows(Mutex<HashMap<String, ModelBatchRow>>);

impl BatchCatalog for Rows {
    fn row(&self, catalog_id: &str) -> Option<ModelBatchRow> {
        self.0.lock().unwrap().get(catalog_id).cloned()
    }
}

fn row(kind: &str, input_rate_nanos: Option<i64>, output_rate_nanos: Option<i64>) -> ModelBatchRow {
    ModelBatchRow {
        model_name: Some("Example model".into()),
        provider_name: Some("Example provider".into()),
        kind: Some(kind.into()),
        context_tokens: Some(65_536),
        attachment: true,
        input_rate_nanos,
        output_rate_nanos,
    }
}

/// Each way to ask for paid work that routing doesn't admit.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Path {
    ClassifyRun,
    ExtractRun,
    ClassifyTool,
    ExtractTool,
}

const PATHS: [Path; 4] = [
    Path::ClassifyRun,
    Path::ExtractRun,
    Path::ClassifyTool,
    Path::ExtractTool,
];

impl Path {
    fn classifies(self) -> bool {
        matches!(self, Self::ClassifyRun | Self::ClassifyTool)
    }

    fn is_tool(self) -> bool {
        matches!(self, Self::ClassifyTool | Self::ExtractTool)
    }

    fn answer(self) -> Answer {
        Answer::Result(
            if self.classifies() {
                r#"{"model":"clef","answers":{"q":{"type":"noul","noul":0.25}},"usage":{"input_tokens":100}}"#
            } else {
                r#"{"answers":{"total":{"type":"number","value":7}},"truncated":false,"usage":{"input_tokens":100}}"#
            }
            .into(),
        )
    }
}

struct Rig {
    direct: Arc<SystemOne>,
    tool: Arc<SystemOne>,
    tools: Arc<LlmTools>,
    tracker: Arc<Tracker>,
    cloudflare: Arc<Cloudflare>,
    rows: Arc<Rows>,
    export: Arc<broca_store::SqliteStore>,
}

impl Rig {
    async fn new(tracker: Arc<Tracker>) -> Self {
        let key = Arc::new(Vaulted {
            account_id: Some(ACCOUNT.into()),
        });
        Self::with_key(tracker, key).await
    }

    async fn with_key(tracker: Arc<Tracker>, key: Arc<dyn CredentialSource>) -> Self {
        let cloudflare = Arc::new(Cloudflare::default());
        let base = start(cloudflare.clone()).await;
        let client = |path| {
            let limit = Duration::from_secs(10);
            Arc::new(WorkersAi::new(Some(&base), path, key.clone(), limit).unwrap())
        };
        let rows = Arc::new(Rows(Mutex::new(HashMap::from([
            (CLEF.into(), row("decision", Some(RATE), Some(0))),
            (CLAIRIC.into(), row("extraction", Some(RATE), Some(0))),
        ]))));
        let export = Arc::new(broca_store::SqliteStore::open_in_memory().unwrap());
        let direct = Arc::new(
            SystemOne::new(
                Arc::new(SystemOneStore::open_in_memory().unwrap()),
                "budget-tests",
                rows.clone(),
                vec![ModelPin::clef(client(CLEF_MODEL_PATH))],
                Config::default(),
                Arc::new(AtomicUsize::new(0)),
            )
            .with_export(export.clone())
            .with_clairic(client(CLAIRIC_MODEL_PATH))
            .with_spend_budget(tracker.clone())
            .with_tool_billing(Billing::metered(&[VAULTED_ROW, FIRST, SECOND]).lookup()),
        );
        let tool = Arc::new(direct.fork_for_tools());
        let tools = Arc::new(LlmTools::new(
            tool.clone(),
            crate::config::LlmToolsConfig {
                private_content_providers: vec!["cloudflare-workers-ai".into()],
            },
            Arc::new(NoPrivateContent),
        ));
        Self {
            direct,
            tool,
            tools,
            tracker,
            cloudflare,
            rows,
            export,
        }
    }

    /// Only a batch saved before routing can use the classifier's fixed account. Save the
    /// admission without any answers, then let the ordinary request handler resume it. A
    /// repeat must find the real stored batch, not a second copy of this fixture.
    async fn save_before_routing(&self, params: &Value, scope: &BatchScope) {
        use cortexkit_role_classifier::{identity::BatchIdentity, request::parse_request};
        let request = parse_request(&params.to_string()).unwrap();
        let id = &request.batch_id;
        if self.direct.stored_batch(id).await.unwrap().is_some() {
            return;
        }
        let identity = serde_json::to_string(&BatchIdentity::of(&request).unwrap()).unwrap();
        let row = self.rows.row(CLEF).unwrap();
        let frozen = serde_json::to_string(&classify::FrozenRow {
            input_rate_nanos: row.input_rate_nanos,
            output_rate_nanos: row.output_rate_nanos,
            charge_basis: None,
        })
        .unwrap();
        let claim = BatchClaim {
            role: STORE_ROLE,
            batch_id: id,
            model: CLEF,
            identity: &identity,
            body_digest: &classify::sha256_hex(&identity),
            frozen_row: &frozen,
            trust_id: None,
            scope,
            ceiling_nanos: request.max_cost_usd.as_ref().map(|usd| {
                use cortexkit_model_batch::estimate::{usd_to_nanos, Rounding};
                usd_to_nanos(usd, Rounding::Down).unwrap()
            }),
            owner: "earlier-launch",
            now_ms: (self.direct.clock)(),
        };
        let store = self.direct.store();
        assert!(matches!(store.claim(&claim).unwrap(), Claimed::Fresh));
        store.release(STORE_ROLE, id, claim.owner).unwrap();
    }

    /// Send `states` as the batch or tool call `id`. A tool call has one item and needs a
    /// ceiling.
    async fn send(
        &self,
        path: Path,
        id: &str,
        states: &[&str],
        cap: Option<f64>,
    ) -> Result<Value, Value> {
        let mut params = if path.classifies() {
            json!({"model": CLEF, "questions": {"q": {"type": "noul", "instructions": "Urgent?"}}})
        } else {
            json!({"model": CLAIRIC, "fields": {"total": {"type": "number"}}})
        };
        if let Some(cap) = cap {
            params["max_cost_usd"] = json!(cap);
        }
        if path.is_tool() {
            params["item"] = json!({"state": states[0]});
            params["max_cost_usd"] = json!(cap.unwrap_or(1.0));
            return call_tool(&self.tools, path, id, params, PROJECT).await;
        }
        params["batch_id"] = json!(id);
        params["items"] = states
            .iter()
            .map(|state| json!({"state": state}))
            .collect::<Vec<_>>()
            .into();
        let (caller, scope) = (principal(), stamp());
        let reply = if path.classifies() {
            self.save_before_routing(&params, &caller_scope(Some(&caller), &scope).unwrap())
                .await;
            let body = json!({"method": OP_CLASSIFY_RUN, "params": params}).to_string();
            self.direct
                .clone()
                .answer_in_project(body.as_bytes(), Some(&caller), &scope, Some(PROJECT))
                .await
        } else {
            let body = json!({"method": OP_EXTRACT_RUN, "params": params}).to_string();
            self.direct
                .answer_extractor_in_project(body.as_bytes(), Some(&caller), &scope, Some(PROJECT))
                .await
        };
        decoded(reply)
    }

    fn sent(&self) -> usize {
        self.cloudflare.received().len()
    }

    fn charges(&self) -> usize {
        self.export.read_export_page(None, 100).unwrap().facts.len()
    }
}

async fn call_tool(
    tools: &Arc<LlmTools>,
    path: Path,
    key: &str,
    arguments: Value,
    project: &str,
) -> Result<Value, Value> {
    let name = if path.classifies() {
        "llm_classify"
    } else {
        "llm_extract"
    };
    let format = ConsumerFormat {
        result_format: None,
        held_reply: true,
    };
    decoded(
        tools
            .answer_for_consumer_in_project(
                &serde_json::to_vec(
                    &json!({"name": name, "call_key": key, "arguments": arguments}),
                )
                .unwrap(),
                Some(&principal()),
                &stamp(),
                format,
                None,
                Some(project),
            )
            .await,
    )
}

fn decoded(reply: Result<Box<RawValue>, Vec<u8>>) -> Result<Value, Value> {
    reply
        .map(|reply| serde_json::from_str(reply.get()).unwrap())
        .map_err(|body| {
            let _: Refusal = serde_json::from_slice(&body).expect("the role's refusal shape");
            serde_json::from_slice(&body).unwrap()
        })
}

/// Whether the provider's answer reached the caller.
fn answered(reply: &Value) -> bool {
    reply["answers"].is_object() || reply["items"][0]["answers"].is_object()
}

#[tokio::test]
async fn spend_limit_refusal_sends_nothing_and_frees_the_batch() {
    for path in PATHS {
        let rig = Rig::new(Tracker::new(Says::Refuse)).await;
        rig.cloudflare.script("item", vec![path.answer()]);
        for says in [Says::Refuse, Says::TotalsUnsynced, Says::Pending] {
            rig.tracker.say(says);
            let refusal = rig.send(path, "batch", &["item"], None).await.unwrap_err();
            assert_eq!(refusal["code"], "spend_limit_reached", "{path:?}");
            assert_eq!(refusal["detail"]["class"], "permanent", "{path:?}");
            assert_eq!(
                refusal["detail"].get("no_spend"),
                path.is_tool().then_some(&json!(true)),
                "{path:?}"
            );
            assert_eq!(
                refusal["message"]
                    .as_str()
                    .unwrap()
                    .contains("could not be checked"),
                says == Says::TotalsUnsynced
            );
        }
        assert_eq!((rig.sent(), rig.charges()), (0, 0), "{path:?} sent");
        assert!(rig.tracker.released().is_empty(), "no hold was placed");

        // The same batch runs once a limit leaves room, so the refusals left no claim.
        rig.tracker.say(Says::Allow);
        let reply = rig.send(path, "batch", &["item"], None).await.unwrap();
        assert!(answered(&reply), "{path:?}: {reply}");
        assert_eq!((rig.sent(), rig.charges()), (1, 1), "{path:?}");
        let asked = rig.tracker.asked();
        assert_eq!(asked.len(), 4, "{path:?} asks once for each attempt");
        for request in &asked {
            assert_eq!(request["kind"], "model");
            assert_eq!(request["card"], "never");
            assert_eq!(request["agent_id"], "agent");
            assert_eq!(request["project_id"], PROJECT);
            assert_eq!(request["credential_id"], VAULTED_ROW);
            assert!(request["est_cost_nanos"].as_u64().unwrap() > 0);
            assert!(request.get("hold_id").is_none());
        }
        let ids: HashSet<_> = asked
            .iter()
            .map(|request| request["request_id"].as_str().unwrap())
            .collect();
        assert_eq!(ids.len(), 4, "{path:?} never reuses a request id");
        assert!(ids.iter().all(|id| id.starts_with("broca-system-one:")));
        let hold = format!("hold-{}", asked[3]["request_id"].as_str().unwrap());
        assert_eq!(rig.tracker.released(), [hold], "{path:?}");

        // A replay is neither asked about nor sent, whatever the limits have become.
        rig.tracker.say(Says::Refuse);
        assert_eq!(
            rig.send(path, "batch", &["item"], None).await.unwrap(),
            reply
        );
        assert_eq!((rig.sent(), rig.charges()), (1, 1), "{path:?} replayed");
        assert_eq!(rig.tracker.asked().len(), 4, "{path:?} replayed");
    }
}

#[tokio::test]
async fn spend_limit_question_covers_only_the_items_still_to_send() {
    for path in [Path::ClassifyRun, Path::ExtractRun] {
        let rig = Rig::new(Tracker::new(Says::Allow)).await;
        rig.cloudflare.script("item 1", vec![path.answer()]);
        let failure = Answer::Error {
            status: 500,
            code: None,
            retry_after_s: None,
        };
        rig.cloudflare
            .script("item 2", vec![failure, path.answer()]);
        let states = ["item 1", "item 2"];
        let first = rig.send(path, "batch", &states, None).await.unwrap();
        assert_eq!(first["items"][1]["error"]["code"], "provider_error");
        // The unanswered item is refused without losing the stored one.
        rig.tracker.say(Says::Refuse);
        let refusal = rig.send(path, "batch", &states, None).await.unwrap_err();
        assert_eq!(refusal["code"], "spend_limit_reached");
        assert_eq!(rig.sent(), 2, "{path:?}");
        rig.tracker.say(Says::Allow);
        let second = rig.send(path, "batch", &states, None).await.unwrap();
        assert_eq!(second["items"][0], first["items"][0]);
        assert!(second["items"][1]["answers"].is_object(), "{second}");
        assert_eq!(rig.cloudflare.calls("item 1"), 1);
        assert_eq!(rig.cloudflare.calls("item 2"), 2);
        let costs: Vec<_> = rig
            .tracker
            .asked()
            .iter()
            .map(|request| request["est_cost_nanos"].as_u64().unwrap())
            .collect();
        // Both items are equally long, so one of them is half of the first question.
        assert_eq!(costs, [2 * costs[1], costs[1], costs[1]], "{path:?}");
    }
}

#[tokio::test]
async fn spend_limit_lost_answer_sends_the_work_and_is_not_asked_again() {
    for path in PATHS {
        let rig = Rig::new(Tracker::new(Says::LoseOneReply)).await;
        rig.cloudflare.script("item", vec![path.answer()]);
        let started = std::time::Instant::now();
        let context = CallSpendContext::default();
        let cancel = context.cancel.clone();
        rig.tracker
            .during
            .lock()
            .unwrap()
            .replace(Box::new(move || cancel.cancel()));
        let reply = context
            .scope(rig.send(path, "lost", &["item"], None))
            .await
            .unwrap();
        assert!(started.elapsed() >= broca_session_loop::spend_limit::CHECK_BOUND);
        assert!(answered(&reply), "{path:?}: {reply}");
        assert_eq!(rig.sent(), 1);
        // The next batch asks its own question and releases its own hold. Nothing asks for the
        // lost one, which could place a hold for work that is already done.
        rig.send(path, "next", &["item"], None).await.unwrap();
        assert_eq!(rig.sent(), 2);
        let asked = rig.tracker.asked();
        assert_eq!(asked.len(), 2, "{path:?}");
        let hold = format!("hold-{}", asked[1]["request_id"].as_str().unwrap());
        assert_eq!(rig.tracker.released(), [hold], "{path:?}");
    }
}

#[tokio::test]
async fn extra_spending_batch_retries_the_exact_question_and_replays_its_answer() {
    for path in PATHS {
        let rig = Rig::new(Tracker::waiting(Says::LoseOneReply)).await;
        rig.cloudflare.script("item", vec![path.answer()]);
        let reply = rig.send(path, "wait", &["item"], None).await.unwrap();
        assert!(answered(&reply), "{path:?}: {reply}");
        let asks = rig.tracker.asked();
        assert_eq!(asks.len(), 2, "{path:?}");
        assert_eq!(asks[0], asks[1]);
        assert_eq!(asks[0]["card"], "never");
        assert_eq!(
            rig.tracker.released(),
            [format!("hold-{}", asks[0]["request_id"].as_str().unwrap())]
        );
        assert_eq!((rig.sent(), rig.charges()), (1, 1));
        assert_eq!(
            rig.send(path, "wait", &["item"], None).await.unwrap(),
            reply
        );
        assert_eq!(rig.tracker.asked(), asks);
        assert_eq!((rig.sent(), rig.charges()), (1, 1));
    }
}

#[tokio::test]
async fn extra_spending_cancelled_batch_releases_its_claim_without_sending() {
    for path in PATHS {
        let rig = Rig::new(Tracker::waiting(Says::LoseOneReply)).await;
        let context = CallSpendContext::default();
        let cancel = context.cancel.clone();
        rig.tracker
            .during
            .lock()
            .unwrap()
            .replace(Box::new(move || cancel.cancel()));
        let refusal = context
            .scope(rig.send(path, "stopped", &["item"], None))
            .await
            .unwrap_err();
        assert_eq!(refusal["code"], "spend_check_unavailable", "{path:?}");
        assert_eq!(refusal["detail"]["class"], "permanent");
        assert_eq!(
            refusal["detail"].get("no_spend"),
            path.is_tool().then_some(&json!(true))
        );
        assert_eq!(rig.tracker.asked().len(), 1);
        assert!(rig.tracker.released().is_empty());
        assert_eq!((rig.sent(), rig.charges()), (0, 0));
        // The claim is no longer live, even when the call reused a saved batch.
        rig.cloudflare.script("item", vec![path.answer()]);
        let reply = rig.send(path, "stopped", &["item"], None).await.unwrap();
        assert!(answered(&reply), "{path:?}: {reply}");
        assert_eq!((rig.sent(), rig.charges()), (1, 1));
        assert_eq!(rig.tracker.asked().len(), 2);
        assert_eq!(rig.tracker.released().len(), 1);
    }
}

#[tokio::test]
async fn extra_spending_batch_damage_keeps_the_causes_and_tool_spend_mark() {
    for path in PATHS {
        let rig = Rig::new(Tracker::waiting(Says::Damaged)).await;
        let refusal = rig
            .send(path, "damaged", &["item"], None)
            .await
            .unwrap_err();
        assert_eq!(refusal["code"], "spend_check_unavailable", "{path:?}");
        assert_eq!(refusal["message"], "The spending ledger needs repair.");
        assert_eq!(
            refusal["detail"]["causes"],
            json!([{"code":"database_damaged"}])
        );
        assert_eq!(
            refusal["detail"].get("no_spend"),
            path.is_tool().then_some(&json!(true))
        );
        assert_eq!(rig.tracker.asked().len(), 1);
        assert!(rig.tracker.released().is_empty());
        assert_eq!((rig.sent(), rig.charges()), (0, 0));
    }
}

#[tokio::test]
async fn extra_spending_batch_sends_nothing_when_its_question_fits_no_earlier_one() {
    for path in PATHS {
        let rig = Rig::new(Tracker::waiting(Says::Mismatch)).await;
        rig.cloudflare.script("item", vec![path.answer()]);
        let refusal = rig
            .send(path, "mismatch", &["item"], None)
            .await
            .unwrap_err();
        assert_eq!(refusal["code"], "spend_check_unavailable", "{path:?}");
        assert_eq!(
            refusal["detail"].get("no_spend"),
            path.is_tool().then_some(&json!(true))
        );
        assert!(rig.tracker.released().is_empty());
        assert_eq!((rig.sent(), rig.charges()), (0, 0));
    }
}

#[tokio::test]
async fn spend_limit_hold_is_released_when_the_provider_refuses() {
    for path in PATHS {
        let rig = Rig::new(Tracker::new(Says::Allow)).await;
        rig.cloudflare.script(
            "item",
            vec![Answer::Error {
                status: 401,
                code: None,
                retry_after_s: None,
            }],
        );
        let refusal = rig.send(path, "batch", &["item"], None).await.unwrap_err();
        assert_eq!(refusal["code"], "auth_failed", "{path:?}");
        assert_eq!(rig.tracker.asked().len(), 1);
        assert_eq!(rig.tracker.released().len(), 1, "{path:?}");
    }
}

#[tokio::test]
async fn spend_limit_question_leaves_out_an_unknown_price() {
    for path in [Path::ClassifyRun, Path::ExtractRun] {
        for takes_unpriced in [true, false] {
            let rig = Rig::new(Tracker::with(Says::Refuse, takes_unpriced, false)).await;
            for row in rig.rows.0.lock().unwrap().values_mut() {
                row.input_rate_nanos = None;
                row.output_rate_nanos = None;
            }
            rig.cloudflare.script("item", vec![path.answer()]);
            let result = rig.send(path, "batch", &["item"], None).await;
            let asked = rig.tracker.asked();
            if takes_unpriced {
                assert_eq!(result.unwrap_err()["code"], "spend_limit_reached");
                assert_eq!(rig.sent(), 0, "{path:?}");
                assert_eq!(asked.len(), 1);
                assert!(asked[0].get("est_cost_nanos").is_none(), "{path:?}");
                assert_eq!(asked[0]["card"], "never");
                assert_eq!(asked[0]["agent_id"], "agent");
                assert_eq!(asked[0]["project_id"], PROJECT);
                assert_eq!(asked[0]["credential_id"], VAULTED_ROW);
            } else {
                assert!(answered(&result.unwrap()));
                assert_eq!(rig.sent(), 1);
                assert!(asked.is_empty(), "never asked with a made-up price");
            }
        }
    }
}

#[tokio::test]
async fn spend_limit_is_not_asked_about_work_that_costs_nothing_or_is_not_sent() {
    for path in PATHS {
        // The batch's own ceiling refuses first.
        let rig = Rig::new(Tracker::new(Says::Allow)).await;
        let refusal = rig.send(path, "capped", &["item"], Some(0.0)).await;
        let code = match &refusal {
            Err(refusal) => &refusal["code"],
            Ok(reply) => &reply["items"][0]["error"]["code"],
        };
        assert_eq!(code, "cost_exceeded", "{path:?}");
        assert_eq!(rig.sent(), 0);
        assert!(rig.tracker.asked().is_empty(), "{path:?}");

        // The subscription includes this call, so there is no separate charge.
        let rig = Rig::new(Tracker::with(Says::Refuse, true, true)).await;
        rig.cloudflare.script("item", vec![path.answer()]);
        assert!(answered(
            &rig.send(path, "plan", &["item"], None).await.unwrap()
        ));
        assert!(rig.tracker.asked().is_empty(), "{path:?}");

        // Without a limit or a spending service there is no hold to release.
        for says in [Says::AllowWithoutHold, Says::NotInstalled] {
            let rig = Rig::new(Tracker::new(says)).await;
            rig.cloudflare.script("item", vec![path.answer()]);
            assert!(answered(
                &rig.send(path, "open", &["item"], None).await.unwrap()
            ));
            assert_eq!(rig.tracker.asked().len(), 1);
            assert!(rig.tracker.released().is_empty(), "{path:?}");
        }
    }
}

/// A new batch needs routing even when the caller supplied a model. Never fall back to
/// the fixed account or ask about its limits when routing is absent.
#[tokio::test]
async fn spend_limit_new_classifier_batch_still_needs_routing() {
    let rig = Rig::new(Tracker::new(Says::Allow)).await;
    let params = json!({"batch_id": "new", "model": CLEF, "items": [{"state": "item"}],
        "questions": {"q": {"type": "noul", "instructions": "Urgent?"}}});
    let scope = caller_scope(Some(&principal()), &stamp()).unwrap();
    let reply = rig
        .direct
        .clone()
        .spawn_call(params.to_string(), scope)
        .await;
    assert_eq!(decoded(reply).unwrap_err()["code"], "routing_unavailable");
    assert!(rig.tracker.asked().is_empty());
    assert_eq!((rig.sent(), rig.charges()), (0, 0));
}

/// A flow's spend is not its owner agent's.
#[tokio::test]
async fn spend_limit_question_names_no_agent_for_a_flow() {
    let rig = Rig::new(Tracker::new(Says::Allow)).await;
    rig.cloudflare
        .script("item", vec![Path::ClassifyRun.answer()]);
    let params = json!({"batch_id": "flow", "model": CLEF, "items": [{"state": "item"}],
        "questions": {"q": {"type": "noul", "instructions": "Urgent?"}}});
    let scope = BatchScope::Flow {
        flow_id: "flow".into(),
    };
    rig.save_before_routing(&params, &scope).await;
    rig.direct
        .clone()
        .spawn_call(params.to_string(), scope)
        .await
        .unwrap();
    let asked = rig.tracker.asked();
    assert_eq!(asked.len(), 1);
    assert!(asked[0].get("agent_id").is_none());
    assert!(asked[0].get("project_id").is_none());
}

/// Once the person allows the tool to send private content, check the original project's
/// spending limit, even if a caller from another project repeats the call.
#[tokio::test]
async fn spend_limit_question_of_an_approved_call_keeps_its_project() {
    for path in [Path::ClassifyTool, Path::ExtractTool] {
        let rig = Rig::new(Tracker::new(Says::Allow)).await;
        rig.cloudflare.script("item", vec![path.answer()]);
        let store = Arc::new(GrantsStore::open_in_memory().unwrap());
        let io = Arc::new(Io::default());
        let consent = Arc::new(Consent::new(store.clone(), io.clone()));
        let stop = tokio_util::sync::CancellationToken::new();
        stop.cancel();
        let tools = Arc::new(
            LlmTools::new(
                rig.tool.clone(),
                crate::config::LlmToolsConfig::default(),
                Arc::new(Marked),
            )
            .with_held(Arc::new(HeldCalls::new(store.clone(), "test".into())))
            .with_consent(consent.clone(), stop),
        );
        let mut arguments = if path.classifies() {
            json!({"model": CLEF, "questions": {"q": {"type": "noul", "instructions": "Urgent?"}}})
        } else {
            json!({"model": CLAIRIC, "fields": {"total": {"type": "number"}}})
        };
        arguments["item"] = json!({"state": "item"});
        arguments["max_cost_usd"] = json!(1);
        let held = call_tool(&tools, path, "held", arguments.clone(), PROJECT)
            .await
            .unwrap();
        assert_eq!(held["held"]["reason"], "consent", "{held}");
        assert!(rig.tracker.asked().is_empty());

        let row = store
            .recovering(rig.tool.tool_now())
            .unwrap()
            .pop()
            .unwrap();
        *io.answer.lock().unwrap() = Some(ConsentRecord {
            elicitation_id: "card".into(),
            state: ConsentState::Answered,
            fields: BTreeMap::from([
                ("requester_ref".into(), json!(row.dedup_key)),
                ("answered_choice_id".into(), json!("allow_run")),
            ]),
        });
        consent
            .wait_once(&row.dedup_key, rig.tool.tool_now())
            .await
            .unwrap();
        let reply = call_tool(&tools, path, "held", arguments, "pj-other")
            .await
            .unwrap();
        assert!(answered(&reply), "{path:?}: {reply}");
        let asked = rig.tracker.asked();
        assert_eq!(asked.len(), 1);
        assert_eq!(asked[0]["project_id"], PROJECT, "{path:?}");
    }
}

/// The error of a call whose sign-in could not be used: a tool's refusal, or the batch's one item.
fn unavailable(path: Path, reply: Result<Value, Value>) {
    let (code, class) = match &reply {
        Err(refusal) => (&refusal["code"], &refusal["detail"]["class"]),
        Ok(reply) => {
            let error = &reply["items"][0]["error"];
            (&error["code"], &error["class"])
        }
    };
    assert_eq!(code, "provider_error", "{path:?}: {reply:?}");
    assert_eq!(class, "transient", "{path:?}: {reply:?}");
}

#[tokio::test]
async fn spend_limit_checked_sign_in_is_the_only_one_sent_with() {
    for path in PATHS {
        let key = Changing::new(0);
        let rig = Rig::with_key(Tracker::new(Says::Allow), key.clone()).await;
        rig.cloudflare.script("item", vec![path.answer()]);
        let listing = key.clone();
        *rig.tracker.during.lock().unwrap() = Some(Box::new(move || {
            *listing.issued.lock().unwrap() = SECOND;
        }));
        unavailable(path, rig.send(path, "changed", &["item"], None).await);
        assert_eq!((rig.sent(), rig.charges()), (0, 0), "{path:?}");
        assert_eq!(rig.tracker.released().len(), 1, "{path:?}");

        // Repeating the same tool call returns its recorded outcome. Only a new call can try
        // again. A direct batch, by contrast, retries unanswered items under the same id.
        let next = if path.is_tool() { "next" } else { "changed" };
        let reads = key.reads.load(Ordering::SeqCst);
        let reply = rig.send(path, next, &["item"], None).await.unwrap();
        assert!(answered(&reply), "{path:?}: {reply}");
        assert_eq!(rig.sent(), 1);
        assert_eq!(
            key.reads.load(Ordering::SeqCst) - reads,
            1,
            "one vault read for the send and none for the spending estimate"
        );
        let ids: Vec<_> = rig
            .tracker
            .asked()
            .iter()
            .map(|request| request["credential_id"].clone())
            .collect();
        assert_eq!(ids, [FIRST, SECOND], "{path:?} asks about who pays");
    }
}

#[tokio::test]
async fn spend_limit_does_not_treat_a_free_extraction_as_unpriced() {
    for path in [Path::ExtractRun, Path::ExtractTool] {
        let rig = Rig::new(Tracker::new(Says::Refuse)).await;
        for row in rig.rows.0.lock().unwrap().values_mut() {
            row.input_rate_nanos = Some(0);
        }
        rig.cloudflare.script("item", vec![path.answer()]);
        let result = rig.send(path, "free", &["item"], None).await.unwrap();
        assert!(answered(&result), "{path:?}: {result:?}");
        assert_eq!(rig.sent(), 1);
        assert!(rig.tracker.asked().is_empty());
    }
}

#[tokio::test]
async fn spend_limit_unresolved_sign_in_sends_nothing_when_one_appears_later() {
    for path in PATHS {
        let key = Changing::new(1);
        let rig = Rig::with_key(Tracker::new(Says::Allow), key.clone()).await;
        rig.cloudflare.script("item", vec![path.answer()]);
        unavailable(path, rig.send(path, "early", &["item"], None).await);
        assert_eq!(rig.sent(), 0, "{path:?}");
        assert!(rig.tracker.asked().is_empty(), "{path:?}");
        // The vault could not name a key at admission. No outcome was recorded, so
        // the caller can retry the same call key once the listing becomes available.
        assert!(answered(
            &rig.send(path, "early", &["item"], None).await.unwrap()
        ));
        assert_eq!((rig.sent(), rig.tracker.asked().len()), (1, 1), "{path:?}");
    }
}
