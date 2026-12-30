//! Which model list a System One request is judged by, and that the model tools ask at all. The
//! requests go through the real Workers AI client to a loopback stand-in for Cloudflare.

use std::path::Path;

use broca_store::system_one::BatchScope;
use cortexkit_llm_tools::errors::{refusal_spend, RefusalSpend};
use fusiform_protocol::{CatalogTrust, CatalogTrustFormat, CatalogTrustState};
use serde_json::{json, Value};

use super::test_sign_in::{Billing, SignIn};
use super::workers_ai::{WorkersAi, CLEF_MODEL_PATH};
use super::workers_ai_tests::{start, Answer, Cloudflare, ACCOUNT};
use super::*;
use crate::catalog_trust::TestTrust;
use crate::llm_tools::held_images_tests::{principal, stamp};
use crate::llm_tools::{LlmTools, NoPrivateContent};

mod relist;

const A: &str = "b5c5d3e41310b47d2bf2e7e3663c8c4f";
const B: &str = "c6d6e4f52421c58e3c03f8f4774d9d50";
const CLAIRIC: &str = "cloudflare-workers-ai/@cf/cloudflare/clairic";
/// The vault row of the Workers AI key, billed per token as the tools require.
const ROW: &str = "vault-row-cloudflare";

/// The record of a trusted list. No list was ever withdrawn (`since_ms` is 0), so the record also
/// permits work stored without an id: a batch that lost its id would be sent, not stopped.
fn verified(id: &str) -> CatalogTrust {
    CatalogTrust {
        format: CatalogTrustFormat::V1,
        state: CatalogTrustState::Verified,
        id: id.into(),
        since_ms: 0,
        key_list_seq: 0,
        reason: String::new(),
    }
}

/// The installed list: Clef and Clairic, under one trust id.
struct Installed(&'static str);

impl BatchCatalog for Installed {
    fn row(&self, catalog_id: &str) -> Option<ModelBatchRow> {
        let kind = match catalog_id {
            CLEF => "decision",
            CLAIRIC => "extraction",
            _ => return None,
        };
        Some(ModelBatchRow {
            model_name: None,
            provider_name: None,
            kind: Some(kind.into()),
            context_tokens: Some(65_536),
            attachment: true,
            input_rate_nanos: Some(110_000_000),
            output_rate_nanos: Some(0),
        })
    }

    fn listed(&self, catalog_id: &str) -> Option<ListedRow> {
        Some(ListedRow {
            row: self.row(catalog_id)?,
            trust_id: Some(self.0.into()),
        })
    }
}

/// The two kinds of batch, each with the state its item sends.
#[derive(Clone, Copy, Debug)]
enum Kind {
    Classify,
    Extract,
}

impl Kind {
    fn state(self) -> &'static str {
        match self {
            Self::Classify => "Is it urgent?",
            Self::Extract => "The invented total is 123.",
        }
    }

    fn succeeds(self, cloudflare: &Cloudflare) {
        self.answers(cloudflare, self.state());
    }

    fn answers(self, cloudflare: &Cloudflare, state: &str) {
        let answer = match self {
            Self::Classify => {
                r#"{"model":"clef","answers":{"q":{"type":"noul","noul":0.25}},"usage":{"input_tokens":10}}"#
            }
            Self::Extract => {
                r#"{"answers":{"total":{"type":"number","value":123}},"truncated":false,"usage":{"input_tokens":10,"output_tokens":0,"passes":1}}"#
            }
        };
        cloudflare.script(state, vec![Answer::Result(answer.into())]);
    }
}

struct Rig {
    root: std::path::PathBuf,
    cloudflare: Arc<Cloudflare>,
    base: String,
    trust: TestTrust,
}

impl Rig {
    /// A computer that trusts list A.
    async fn new(name: &str) -> Self {
        let root = broca_test_support::scratch_root().join(name);
        std::fs::create_dir_all(&root).unwrap();
        let cloudflare = Arc::new(Cloudflare::default());
        Self {
            base: start(cloudflare.clone()).await,
            cloudflare,
            trust: TestTrust::open(&root, verified(A)),
            root,
        }
    }

    /// The next read finds `record`, and every permission given before has run out.
    fn turn(&self, record: CatalogTrust) {
        self.trust.answer(Some(record));
        self.trust.expire_permission();
    }

    /// A process serving the batches stored on this computer, with list `installed`.
    fn process(&self, installed: &'static str) -> Arc<SystemOne> {
        Arc::new(self.service(installed, Arc::new(Installed(installed))))
    }

    fn service(&self, owner: &str, catalog: Arc<dyn BatchCatalog>) -> SystemOne {
        let client = |model| {
            let key = Arc::new(SignIn {
                credential_id: ROW.into(),
                addressing: None,
                resolved: None,
                account: Some(ACCOUNT.into()),
            });
            let limit = Duration::from_secs(10);
            Arc::new(WorkersAi::new(Some(&self.base), model, key, limit).unwrap())
        };
        let store = SystemOneStore::open(self.root.join("system-one.db"))
            .unwrap()
            .with_feature_floor(floor(&self.root));
        SystemOne::new(
            Arc::new(store),
            format!("process-{owner}"),
            catalog,
            vec![ModelPin::clef(client(CLEF_MODEL_PATH))],
            Config::default(),
            Arc::default(),
        )
        .with_clairic(client(CLAIRIC_MODEL_PATH))
        .with_tool_billing(Billing::metered(&[ROW]).lookup())
        .with_catalog_trust(self.trust.reader.clone())
    }

    fn sent(&self) -> usize {
        self.cloudflare.received().len()
    }

    async fn remove(self) {
        self.trust.writes_ended().await;
        broca_test_support::remove_rig_dir(&self.root);
    }
}

fn floor(root: &Path) -> std::path::PathBuf {
    root.join(broca_records::FEATURE_FLOOR_FILENAME)
}

/// The one item of the batch that `kind` asks for, under the same id every time.
async fn batch_item(service: Arc<SystemOne>, kind: Kind) -> Value {
    batch_items(service, kind, "batch", &[kind.state()]).await[0].clone()
}

async fn batch_items(service: Arc<SystemOne>, kind: Kind, id: &str, states: &[&str]) -> Value {
    batch_result(service, kind, id, states, None).await.unwrap()["items"].clone()
}

async fn batch_result(
    service: Arc<SystemOne>,
    kind: Kind,
    id: &str,
    states: &[&str],
    cap: Option<f64>,
) -> Result<Value, Value> {
    let items: Vec<_> = states.iter().map(|state| json!({"state": state})).collect();
    let reply = match kind {
        Kind::Classify => {
            let mut params = json!({"batch_id": id, "model": CLEF, "items": items,
                "questions": {"q": {"type": "noul", "instructions": "Urgent?"}}});
            if let Some(cap) = cap {
                params["max_cost_usd"] = json!(cap);
            }
            let scope = BatchScope::Run {
                agent_id: "agent".into(),
                run_id: "run".into(),
            };
            service
                .spawn_legacy_call_for_test(params.to_string(), scope)
                .await
        }
        Kind::Extract => {
            let mut params = json!({"batch_id": id, "model": CLAIRIC, "items": items,
                "fields": {"total": {"type": "number"}}});
            if let Some(cap) = cap {
                params["max_cost_usd"] = json!(cap);
            }
            let body = json!({"method": OP_EXTRACT_RUN, "params": params}).to_string();
            service
                .answer_extractor(body.as_bytes(), Some(&principal()), &stamp())
                .await
        }
    };
    reply
        .map(|reply| serde_json::from_str(reply.get()).unwrap())
        .map_err(|body| serde_json::from_slice(&body).unwrap())
}

async fn blocked_item_spend(kind: Kind) {
    for (after_attempt, sends) in [(false, 0), (true, 1)] {
        let rig = Rig::new(&format!("blocked-item-{kind:?}-{sends}")).await;
        let process = rig.process(A);
        let role = match kind {
            Kind::Classify => STORE_ROLE,
            Kind::Extract => super::extract::STORE_ROLE,
        };
        rig.cloudflare.script(
            "unavailable",
            vec![Answer::Error {
                status: 429,
                code: Some(cortexkit_model_batch::status::workers_ai_codes::OUT_OF_CAPACITY),
                retry_after_s: Some(0),
            }],
        );
        // A genuine provider error precedes the block. The preceding answer in this batch
        // must still replay, including its ten billed input tokens.
        let _ = batch_items(process.clone(), kind, "previous", &["previous"]).await;
        let health = process.health()["last_provider_error"].clone();
        assert!(health["cloudflare-workers-ai"].is_string(), "{health}");
        kind.answers(&rig.cloudflare, "paid");
        rig.trust.withdraw_after_answers(1 + sends);
        let states = ["paid", "unavailable"];
        let items = batch_items(process.clone(), kind, "blocked", &states).await;
        let paid = items[0].clone();
        assert_eq!(paid["usage"]["input_tokens"], 10, "{paid}");
        assert_blocked(&items[1]);
        assert_eq!(rig.cloudflare.calls("unavailable"), sends);
        assert_eq!(rig.sent(), 2 + sends);
        let expected_health = if after_attempt {
            match kind {
                Kind::Classify => json!(
                    cortexkit_model_batch::status::workers_ai_codes::OUT_OF_CAPACITY.to_string()
                ),
                Kind::Extract => json!("rate_limited"),
            }
        } else {
            health["cloudflare-workers-ai"].clone()
        };
        assert_eq!(
            process.health()["last_provider_error"]["cloudflare-workers-ai"],
            expected_health
        );
        let spent =
            |store: &SystemOneStore| store.lookup(role, "blocked").unwrap().unwrap().spent_nanos;
        assert_eq!(spent(process.store()), 1_100);
        drop(process);

        rig.turn(CatalogTrust {
            state: CatalogTrustState::Withdrawn,
            since_ms: 1,
            ..verified(A)
        });
        let reopened = rig.process(A);
        let replay = batch_items(reopened.clone(), kind, "blocked", &states).await;
        assert_eq!(replay[0], paid);
        assert_blocked(&replay[1]);
        assert_eq!(rig.sent(), 2 + sends);
        assert_eq!(spent(reopened.store()), 1_100);
        drop(reopened);
        rig.remove().await;
    }
}

fn assert_blocked(item: &Value) {
    let error = &item["error"];
    assert_eq!(error["code"], "provider_error", "{item}");
    assert_eq!(error["class"], "transient", "{item}");
    assert!(error.get("retry_after_ms").is_none(), "{item}");
    assert!(
        error["message"].as_str().unwrap().contains("withdrawn"),
        "{item}"
    );
}

#[tokio::test]
async fn classifier_blocks_attempts_without_changing_answers_or_spend() {
    blocked_item_spend(Kind::Classify).await;
}

#[tokio::test]
async fn extractor_blocks_attempts_without_changing_answers_or_spend() {
    blocked_item_spend(Kind::Extract).await;
}

/// A batch is stored under list A, and its request fails in passing. After a restart list B is
/// installed. Asking again is judged by A: stopped once B replaced A as the trusted list, and
/// sent while A is still the trusted one.
async fn resumed_under_another_list(kind: Kind) {
    for (trusted, sends) in [(B, 0), (A, 1)] {
        let rig = Rig::new(&format!("resumed-list-{kind:?}-{sends}")).await;
        // The stand-in answers 500 until it is told more.
        let failed = batch_item(rig.process(A), kind).await;
        assert_eq!(failed["error"]["code"], "provider_error", "{failed}");
        assert_eq!(rig.sent(), 1);

        kind.succeeds(&rig.cloudflare);
        rig.turn(verified(trusted));
        let item = batch_item(rig.process(B), kind).await;
        assert_eq!(rig.sent(), 1 + sends, "{trusted} is trusted: {item}");
        if sends == 1 {
            assert!(item["answers"].is_object(), "{item}");
        } else {
            assert_eq!(item["error"]["code"], "provider_error", "{item}");
            assert_eq!(
                item["error"]["message"],
                "The model list changed while this run was active."
            );
        }
        rig.remove().await;
    }
}

#[tokio::test]
async fn a_resumed_classification_is_judged_by_the_list_it_was_stored_with() {
    resumed_under_another_list(Kind::Classify).await;
}

#[tokio::test]
async fn a_resumed_extraction_is_judged_by_the_list_it_was_stored_with() {
    resumed_under_another_list(Kind::Extract).await;
}

/// A model tool sends while its list may be used. Once the list is withdrawn, the next call
/// sends nothing and says that nothing was spent.
async fn tool_stops_with_its_list(kind: Kind) {
    let rig = Rig::new(&format!("tool-list-{kind:?}")).await;
    kind.succeeds(&rig.cloudflare);
    let tools = Arc::new(LlmTools::new(
        Arc::new(rig.process(A).fork_for_tools()),
        crate::config::LlmToolsConfig {
            private_content_providers: vec!["cloudflare-workers-ai".into()],
        },
        Arc::new(NoPrivateContent),
    ));
    let call = |key: &'static str| {
        let item = json!({"state": kind.state()});
        let (name, arguments) = match kind {
            Kind::Classify => (
                "llm_classify",
                json!({"model": CLEF, "item": item, "max_cost_usd": 1.0,
                    "questions": {"q": {"type": "noul", "instructions": "Urgent?"}}}),
            ),
            Kind::Extract => (
                "llm_extract",
                json!({"model": CLAIRIC, "item": item, "max_cost_usd": 1.0,
                    "fields": {"total": {"type": "number"}}}),
            ),
        };
        let body = json!({"name": name, "call_key": key, "arguments": arguments}).to_string();
        let tools = tools.clone();
        async move {
            tools
                .answer(body.as_bytes(), Some(&principal()), &stamp())
                .await
        }
    };
    call("trusted")
        .await
        .unwrap_or_else(|body| panic!("{}", String::from_utf8_lossy(&body)));
    assert_eq!(rig.sent(), 1);

    rig.turn(CatalogTrust {
        state: CatalogTrustState::Withdrawn,
        since_ms: 1,
        ..verified(A)
    });
    let answer = call("withdrawn").await;
    assert_eq!(rig.sent(), 1, "no request once the list is withdrawn");
    let refusal: Refusal = serde_json::from_slice(&answer.unwrap_err()).unwrap();
    assert_eq!(refusal.code, "provider_error", "{refusal:?}");
    assert!(refusal.message.contains("withdrawn"), "{refusal:?}");
    assert_eq!(refusal_spend(&refusal), Ok(RefusalSpend::NoSpend));
    drop(tools);
    rig.remove().await;
}

#[tokio::test]
async fn the_classify_tool_sends_nothing_once_its_list_is_withdrawn() {
    tool_stops_with_its_list(Kind::Classify).await;
}

#[tokio::test]
async fn the_extract_tool_sends_nothing_once_its_list_is_withdrawn() {
    tool_stops_with_its_list(Kind::Extract).await;
}
