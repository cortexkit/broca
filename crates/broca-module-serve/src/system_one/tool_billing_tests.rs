//! `llm.classify/v1` sends only with a sign-in the vault bills per token, through the real
//! Workers AI client against a loopback stand-in for Cloudflare: the sign-in is checked when a
//! call is admitted and again for the credential each attempt actually reads. A refusal sends
//! nothing and charges nothing; a recorded answer replays whatever the sign-in has become.

use std::collections::HashMap;
use std::sync::atomic::AtomicUsize;
use std::sync::Mutex;

use broca_core::ChargeBasis;
use broca_store::system_one::BatchScope;
use cortexkit_llm_tools::errors::{refusal_spend, RefusalSpend};
use serde_json::{json, Value};

use super::credential::CredentialSource;
use super::test_sign_in::{Billing, SignIn};
use super::workers_ai::{WorkersAi, CLEF_MODEL_PATH};
use super::workers_ai_tests::{start, Answer, Cloudflare, ACCOUNT};
use super::*;
use crate::llm_tools::held_images_tests::{principal, stamp};
use crate::llm_tools::{LlmTools, NoPrivateContent};

/// The vault row the fixed Workers AI key resolves to in these tests.
const ROW: &str = "vault-row-cloudflare";
const STATE: &str = "is it urgent";
const RATE: i64 = 240_000_000;

struct Rows(Mutex<HashMap<String, ModelBatchRow>>);

impl BatchCatalog for Rows {
    fn row(&self, catalog_id: &str) -> Option<ModelBatchRow> {
        self.0.lock().unwrap().get(catalog_id).cloned()
    }
}

fn clef_row(input_rate_nanos: Option<i64>) -> ModelBatchRow {
    ModelBatchRow {
        model_name: None,
        provider_name: None,
        kind: Some("decision".into()),
        context_tokens: Some(65_536),
        attachment: true,
        input_rate_nanos,
        output_rate_nanos: Some(0),
    }
}

struct Rig {
    /// The service `classifier/v1` answers on; the tool runs on its fork.
    direct: Arc<SystemOne>,
    tool: Arc<SystemOne>,
    tools: Arc<LlmTools>,
    cloudflare: Arc<Cloudflare>,
    rows: Arc<Rows>,
    export: Arc<broca_store::SqliteStore>,
}

/// A process serving Clef with the fixed Workers AI key `source`, telling the tools how the
/// vault bills each sign-in through `billing` (none: the lookup is not configured).
async fn serving(source: Arc<dyn CredentialSource>, billing: Option<&Billing>) -> Rig {
    let cloudflare = Arc::new(Cloudflare::default());
    cloudflare.script(
        STATE,
        vec![Answer::Result(
            r#"{"model":"clef","answers":{"q":{"type":"noul","noul":0.25}},"usage":{"input_tokens":100}}"#.into(),
        )],
    );
    let base = start(cloudflare.clone()).await;
    let clef = WorkersAi::new(
        Some(&base),
        CLEF_MODEL_PATH,
        source,
        std::time::Duration::from_secs(10),
    )
    .unwrap();
    let rows = Arc::new(Rows(Mutex::new(HashMap::from([(
        CLEF.to_owned(),
        clef_row(Some(RATE)),
    )]))));
    let export = Arc::new(broca_store::SqliteStore::open_in_memory().unwrap());
    let mut service = SystemOne::new(
        Arc::new(SystemOneStore::open_in_memory().unwrap()),
        "tool-billing",
        rows.clone(),
        vec![ModelPin::clef(Arc::new(clef))],
        Config::default(),
        Arc::new(AtomicUsize::new(0)),
    )
    .with_export(export.clone());
    if let Some(billing) = billing {
        service = service.with_tool_billing(billing.lookup());
    }
    let direct = Arc::new(service);
    let tool = Arc::new(direct.fork_for_tools());
    let tools = Arc::new(LlmTools::new(
        tool.clone(),
        crate::config::LlmToolsConfig {
            private_content_providers: vec!["cloudflare-workers-ai".into()],
        },
        Arc::new(NoPrivateContent),
    ));
    Rig {
        direct,
        tool,
        tools,
        cloudflare,
        rows,
        export,
    }
}

/// The fixed key, read as the vault row it names.
fn key() -> Arc<SignIn> {
    Arc::new(SignIn {
        credential_id: ROW.into(),
        addressing: None,
        resolved: None,
        account: Some(ACCOUNT.into()),
    })
}

fn arguments(max_cost_usd: f64) -> Value {
    json!({"model":CLEF,"questions":{"q":{"type":"noul","instructions":"Urgent?"}},
        "item":{"state":STATE},"max_cost_usd":max_cost_usd})
}

impl Rig {
    async fn call(&self, call_key: &str, arguments: Value) -> Result<String, Vec<u8>> {
        self.tools
            .answer(
                &serde_json::to_vec(
                    &json!({"name":"llm_classify","call_key":call_key,"arguments":arguments}),
                )
                .unwrap(),
                Some(&principal()),
                &stamp(),
            )
            .await
            .map(|reply| reply.get().to_owned())
    }

    fn sends(&self) -> usize {
        self.cloudflare.received().len()
    }

    fn charges(&self) -> usize {
        self.export.read_export_page(None, 100).unwrap().facts.len()
    }
}

/// The refusal's code and the spend it states.
fn refused(body: &[u8]) -> (String, RefusalSpend, String) {
    let refusal: Refusal = serde_json::from_slice(body).unwrap();
    let spend = refusal_spend(&refusal).unwrap();
    (refusal.code, spend, refusal.message)
}

#[tokio::test]
async fn one_provider_answers_on_a_metered_sign_in_and_refuses_the_others() {
    let billing = Billing::metered(&[ROW]);
    let rig = serving(key(), Some(&billing)).await;
    let answered = rig.call("metered", arguments(1.0)).await.unwrap();
    assert!(answered.contains("0.25"), "{answered}");
    assert_eq!((rig.sends(), rig.charges()), (1, 1));

    for (key, basis) in [
        ("subscription", Some(ChargeBasis::SubscriptionIncluded)),
        ("unknown", Some(ChargeBasis::Unknown)),
        ("unanswered", None),
    ] {
        match basis {
            Some(basis) => billing.set(ROW, basis),
            None => billing.forget(ROW),
        }
        let body = rig.call(key, arguments(1.0)).await.unwrap_err();
        let (code, spend, message) = refused(&body);
        assert_eq!(code, "cost_unpriceable", "{key}: {message}");
        assert_eq!(spend, RefusalSpend::NoSpend, "{key}");
        assert!(message.contains(ROW), "{key}: {message}");
        assert_eq!(
            (rig.sends(), rig.charges()),
            (1, 1),
            "{key} sent or charged"
        );
        assert!(
            rig.tool.stored_batch(key).await.unwrap().is_none(),
            "{key} wrote a batch"
        );
    }
}

/// A sign-in whose vault row can't be resolved yet, as right after a start before the vault's
/// listing has loaded.
struct Unloaded;

#[async_trait::async_trait]
impl CredentialSource for Unloaded {
    fn credential_id(&self) -> Option<String> {
        Some(ROW.into())
    }

    async fn bearer(&self) -> Result<Option<String>, super::credential::CredentialError> {
        Ok(None)
    }

    fn vault_id(&self) -> Result<Option<String>, super::credential::CredentialError> {
        Err(super::credential::CredentialError::Unavailable(
            "the vault credential listing has not loaded yet".into(),
        ))
    }
}

#[tokio::test]
async fn a_vault_that_cannot_answer_yet_is_a_retryable_refusal_that_sends_nothing() {
    let billing = Billing::metered(&[ROW]);
    let rig = serving(Arc::new(Unloaded), Some(&billing)).await;
    let body = rig.call("unloaded", arguments(1.0)).await.unwrap_err();
    let (code, spend, message) = refused(&body);
    assert_eq!(
        (code.as_str(), spend),
        ("provider_error", RefusalSpend::NoSpend),
        "{message}"
    );
    assert!(message.contains("call_key"), "{message}");
    assert_eq!((rig.sends(), rig.charges()), (0, 0));
    assert!(rig.tool.stored_batch("unloaded").await.unwrap().is_none());
}

#[tokio::test]
async fn an_unconfigured_lookup_admits_no_vault_sign_in_but_keeps_a_credential_free_stand_in() {
    let rig = serving(key(), None).await;
    let body = rig.call("unconfigured", arguments(1.0)).await.unwrap_err();
    let (code, spend, _) = refused(&body);
    assert_eq!(
        (code.as_str(), spend),
        ("cost_unpriceable", RefusalSpend::NoSpend)
    );
    assert_eq!(rig.sends(), 0);

    // The mock provider path opens no vault: its adapter presents no credential at all.
    let stand_in = serving(Arc::new(super::credential::NoCredential), None).await;
    stand_in.call("stand-in", arguments(1.0)).await.unwrap();
    assert_eq!(stand_in.sends(), 1);
}

#[tokio::test]
async fn a_fixed_key_is_checked_as_the_vault_row_it_resolves_to() {
    let cache = Arc::new(crate::account_routing::ListingCache::default());
    let mut listing = crate::auth_routing::row_listing();
    let mut row = listing
        .credentials
        .iter()
        .find(|row| row.id == "apikey:openai")
        .unwrap()
        .clone();
    row.id = ROW.into();
    row.provider_ids = vec!["cloudflare-workers-ai".into()];
    listing.credentials.push(row);
    cache.store(listing);
    let addressing = crate::VaultAddressing::new(cache);
    let alias = |resolved: Option<&str>| {
        Arc::new(SignIn {
            credential_id: workers_ai::CREDENTIAL_ID.into(),
            addressing: Some(addressing.clone()),
            resolved: resolved.map(str::to_owned),
            account: Some(ACCOUNT.into()),
        })
    };

    // The broca key itself is never the input to the check, even when an answer exists for it.
    let billing = Billing::metered(&[workers_ai::CREDENTIAL_ID]);
    billing.set(ROW, ChargeBasis::SubscriptionIncluded);
    let rig = serving(alias(None), Some(&billing)).await;
    let (code, spend, message) = refused(&rig.call("alias", arguments(1.0)).await.unwrap_err());
    assert_eq!(
        (code.as_str(), spend),
        ("cost_unpriceable", RefusalSpend::NoSpend)
    );
    assert!(message.contains(ROW), "{message}");
    assert_eq!(rig.sends(), 0);

    // The row it resolves to decides.
    billing.set(ROW, ChargeBasis::MeteredApi);
    billing.set(workers_ai::CREDENTIAL_ID, ChargeBasis::SubscriptionIncluded);
    rig.call("row", arguments(1.0)).await.unwrap();
    assert_eq!(rig.sends(), 1);

    // When the vault answers the read with another row, that row is what would be sent with.
    let other = "vault-row-cloudflare-renewed";
    billing.set(other, ChargeBasis::SubscriptionIncluded);
    let rig = serving(alias(Some(other)), Some(&billing)).await;
    let (code, spend, message) = refused(&rig.call("resolved", arguments(1.0)).await.unwrap_err());
    assert_eq!(
        (code.as_str(), spend),
        ("cost_unpriceable", RefusalSpend::NoSpend)
    );
    assert!(message.contains(other), "{message}");
    assert_eq!((rig.sends(), rig.charges()), (0, 0));
}

fn scope() -> BatchScope {
    BatchScope::Run {
        agent_id: "agent".into(),
        run_id: "run".into(),
    }
}

fn params(batch_id: &str) -> String {
    json!({"batch_id":batch_id,"model":CLEF,"questions":{"q":{"type":"noul","instructions":"Urgent?"}},
        "items":[{"state":STATE}],"max_cost_usd":1.0})
    .to_string()
}

async fn execute(rig: &Rig, batch_id: &str, admission: ToolAdmission) -> Result<String, Refusal> {
    rig.tool
        .clone()
        .execute_tool(
            params(batch_id),
            ToolScope {
                batch: &scope(),
                project_id: None,
            },
            format!("digest-{batch_id}"),
            admission,
            None,
            Arc::new(images::PreparedImages::default()),
        )
        .await
        .map(|reply| reply.get().to_owned())
}

/// A sign-in that stops being billed per token after admission (for example while the call
/// waits for consent) is refused before the send, writes nothing, and can run once it is
/// billed per token again.
#[tokio::test]
async fn a_plan_change_between_admission_and_dispatch_sends_nothing() {
    let billing = Billing::metered(&[ROW]);
    let rig = serving(key(), Some(&billing)).await;
    let admission = rig.tool.admit_tool(&params("held"), None).unwrap();
    billing.set(ROW, ChargeBasis::SubscriptionIncluded);
    let refusal = execute(&rig, "held", admission.clone()).await.unwrap_err();
    assert_eq!(refusal.code, "cost_unpriceable");
    assert_eq!(refusal_spend(&refusal), Ok(RefusalSpend::NoSpend));
    assert_eq!((rig.sends(), rig.charges()), (0, 0));
    assert!(rig.tool.stored_batch("held").await.unwrap().is_none());

    billing.set(ROW, ChargeBasis::MeteredApi);
    execute(&rig, "held", admission).await.unwrap();
    assert_eq!((rig.sends(), rig.charges()), (1, 1));
}

/// The credential the adapter actually reads is checked at the send: a change after the call
/// began, between an unbilled attempt and its retry, stops the retry.
#[tokio::test]
async fn a_plan_change_before_a_retry_stops_the_retry() {
    let billing = Billing::metered(&[ROW]);
    let rig = serving(key(), Some(&billing)).await;
    rig.cloudflare.script(
        STATE,
        vec![Answer::Error {
            status: 429,
            code: None,
            retry_after_s: Some(0),
        }],
    );
    let admission = rig.tool.admit_tool(&params("retry"), None).unwrap();
    // Admission, the call's own check and the first attempt's read see a metered sign-in;
    // the retry's read does not.
    billing.change_after(ROW, billing.lookups(ROW) + 2, None);
    let refusal = execute(&rig, "retry", admission).await.unwrap_err();
    assert_eq!(refusal.code, "cost_unpriceable", "{}", refusal.message);
    assert_eq!(rig.sends(), 1, "the retry was sent");
    assert_eq!(billing.lookups(ROW), 4);
    assert_eq!(rig.charges(), 0);
}

#[tokio::test]
async fn a_recorded_answer_replays_after_the_sign_in_changes() {
    let billing = Billing::metered(&[ROW]);
    let rig = serving(key(), Some(&billing)).await;
    let first = rig.call("replay", arguments(1.0)).await.unwrap();
    for change in [Some(ChargeBasis::SubscriptionIncluded), None] {
        match change {
            Some(basis) => billing.set(ROW, basis),
            None => billing.forget(ROW),
        }
        assert_eq!(rig.call("replay", arguments(1.0)).await.unwrap(), first);
    }
    assert_eq!((rig.sends(), rig.charges()), (1, 1));
}

#[tokio::test]
async fn the_direct_classifier_is_unaffected() {
    let billing = Billing::default();
    let rig = serving(key(), Some(&billing)).await;
    let reply = rig
        .direct
        .clone()
        .spawn_legacy_call_for_test(
            json!({"batch_id":"direct","model":CLEF,"questions":{"q":{"type":"noul","instructions":"Urgent?"}},
                "items":[{"state":STATE}]})
            .to_string(),
            scope(),
        )
        .await
        .unwrap();
    assert!(reply.get().contains("0.25"), "{}", reply.get());
    assert_eq!(rig.sends(), 1);
    assert_eq!(
        billing.lookups(ROW),
        0,
        "the classifier consulted tool billing"
    );
}

#[tokio::test]
async fn the_ceiling_and_price_refusals_stand_beside_the_sign_in_rule() {
    let billing = Billing::metered(&[ROW]);
    let rig = serving(key(), Some(&billing)).await;
    let (code, spend, _) = refused(&rig.call("ceiling", arguments(1e-12)).await.unwrap_err());
    assert_eq!(
        (code.as_str(), spend),
        ("cost_exceeded", RefusalSpend::NoSpend)
    );

    rig.rows
        .0
        .lock()
        .unwrap()
        .insert(CLEF.into(), clef_row(None));
    let (code, spend, message) = refused(&rig.call("unpriced", arguments(1.0)).await.unwrap_err());
    assert_eq!(
        (code.as_str(), spend),
        ("cost_unpriceable", RefusalSpend::NoSpend)
    );
    assert!(message.contains("per-token input price"), "{message}");
    assert_eq!((rig.sends(), rig.charges()), (0, 0));
}

/// An answer the tool can't use was billed all the same. When the provider metered it, the refusal,
/// each repeat of the key and the usage export carry that cost; otherwise the cost stays unknown.
#[tokio::test]
async fn an_unusable_answer_is_refused_with_its_measured_cost() {
    let billing = Billing::metered(&[ROW]);
    for (usage, spend, charges) in [
        (
            r#","usage":{"input_tokens":100}"#,
            RefusalSpend::Measured(0.000024),
            1,
        ),
        ("", RefusalSpend::ChargeCeiling, 0),
    ] {
        let rig = serving(key(), Some(&billing)).await;
        rig.cloudflare.script(
            STATE,
            vec![Answer::Result(format!(
                r#"{{"model":"clef","answers":[]{usage}}}"#
            ))],
        );
        let body = rig.call("unusable", arguments(1.0)).await.unwrap_err();
        let (code, stated, message) = refused(&body);
        assert_eq!((code.as_str(), stated), ("provider_error", spend));
        assert!(message.contains("no answers object"), "{message}");
        assert_eq!(
            rig.call("unusable", arguments(1.0)).await.unwrap_err(),
            body
        );
        assert_eq!((rig.sends(), rig.charges()), (1, charges));
        for fact in rig.export.read_export_page(None, 100).unwrap().facts {
            let fact = serde_json::to_value(&fact.segment).unwrap();
            assert_eq!(fact["provider"], "cloudflare-workers-ai");
            assert_eq!(fact["usage"], json!({"input_tokens":100}));
            assert!(fact.get("error").is_none(), "{fact}");
        }
    }
}
