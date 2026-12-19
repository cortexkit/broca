//! A completion held for the person's consent, through the model-tool route: the card, the
//! held call and the approved run.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use broca_store::grants::{GrantsStore, HeldState};
use broca_subc::{ConsentRecord, ConsentState};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use super::complete::tests::{completed, metered, route, text_call, FakeSelect, FakeSessions};
use super::complete::Complete;
use super::consent::Consent;
use super::held::HeldCalls;
use super::held_images_tests::{principal, stamp, Catalog, Io, Marked, Provider};
use super::LlmTools;
use crate::system_one::{BatchCatalog, Config, ModelPin, SystemOne, LLM_CLASSIFY_STORE_ROLE};

/// A completion asked by a run that read the person's private content waits for the person's
/// consent as a classify call does: a consent card is filed and the call held, nothing runs, and
/// a repeat of its key answers as held. Once the person allows it, the completion runs on the
/// route it was held with, under the caller's stamp kept beside the hold, and its answer becomes
/// the held call's result, which a repeat of the key then answers.
#[tokio::test]
async fn a_completion_waits_for_consent_and_runs_once_approved() {
    let clock = Arc::new(AtomicI64::new(1000));
    let now = clock.clone();
    let system = Arc::new(
        SystemOne::new(
            Arc::new(broca_store::SystemOneStore::open_in_memory().unwrap()),
            "complete-consent",
            Arc::new(Catalog),
            vec![ModelPin::clef(Arc::new(Provider::default()))],
            Config::default(),
            Arc::default(),
        )
        .with_store_role(LLM_CLASSIFY_STORE_ROLE)
        .with_clock(Arc::new(move || now.load(Ordering::SeqCst))),
    );
    let grants = Arc::new(GrantsStore::open_in_memory().unwrap());
    let held = Arc::new(HeldCalls::new(grants.clone(), "process".into()));
    let io = Arc::new(Io::default());
    let now = clock.clone();
    let consent = Arc::new(
        Consent::new(grants, io.clone()).with_clock(Arc::new(move || now.load(Ordering::SeqCst))),
    );
    // The test decides the card itself rather than racing a background reader.
    let stop = CancellationToken::new();
    stop.cancel();
    let sessions = FakeSessions::ending(vec![completed("Teal.", Some(1_000), Some(500))]);
    let complete = Arc::new(
        Complete::new(
            Arc::new(broca_store::SystemOneStore::open_in_memory().unwrap()),
            "process",
            FakeSelect::answering(Ok(route("anthropic", "claude-sonnet", Some(metered())))),
            sessions.clone(),
            "broca",
        )
        .with_poll(Duration::from_millis(1)),
    );
    let tools = Arc::new(
        LlmTools::new(
            system,
            // No provider is approved for the person's private content.
            crate::config::LlmToolsConfig {
                private_content_providers: vec![],
            },
            Arc::new(Marked),
        )
        .with_held(held.clone())
        .with_consent(consent.clone(), stop)
        .with_complete(complete),
    );
    let call = || async {
        let body = json!({"name": "llm_complete", "call_key": "k1", "arguments": text_call()});
        let answer = tools
            .answer(
                &serde_json::to_vec(&body).unwrap(),
                Some(&principal()),
                &stamp(),
            )
            .await
            .unwrap();
        serde_json::from_str::<Value>(answer.get()).unwrap()
    };

    assert_eq!(call().await["held"]["reason"], "consent");
    assert!(
        sessions.sent().is_empty(),
        "nothing runs before the person answers"
    );
    let row = held
        .store
        .recovering(clock.load(Ordering::SeqCst))
        .unwrap()
        .into_iter()
        .find(|row| row.call_key == "k1")
        .expect("the completion is held");
    assert!(
        row.batch_id.starts_with("llm.complete:"),
        "{}",
        row.batch_id
    );
    assert_eq!(row.provider, "anthropic");
    assert_eq!(call().await["held"]["reason"], "consent");
    assert!(sessions.sent().is_empty());

    *io.answer.lock().unwrap() = Some(ConsentRecord {
        elicitation_id: "card".into(),
        state: ConsentState::Answered,
        fields: BTreeMap::from([
            ("requester_ref".into(), json!(row.dedup_key)),
            ("answered_choice_id".into(), json!("allow_run")),
        ]),
    });
    consent
        .wait_once(&row.dedup_key, clock.load(Ordering::SeqCst))
        .await
        .unwrap();
    tools.recover_authorized().unwrap();
    let settled = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = held
                .store
                .lookup(&row.batch_id, clock.load(Ordering::SeqCst))
                .unwrap()
                .expect("the held call is kept");
            if current.state == HeldState::Final {
                break current;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the approved completion runs");
    let result = settled.final_result.expect("a result");
    assert!(!result.is_error);
    assert!(result.body.contains("Teal."), "{}", result.body);
    let sent = sessions.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(
        sent[0].request.scope,
        stamp(),
        "charged to the caller's run"
    );
    assert_eq!(sent[0].request.model.provider_module_id, "anthropic");
    assert_eq!(call().await["text"], "Teal.");
    assert_eq!(sessions.sent().len(), 1);
}

/// A catalog that names one chat model, keyed as Model Catalog keys its rows:
/// `<provider>/<model>`, never with a variant.
struct ChatCatalog;

impl BatchCatalog for ChatCatalog {
    fn row(&self, catalog_id: &str) -> Option<broca_catalog::ModelBatchRow> {
        (catalog_id == "anthropic/claude-sonnet").then(|| broca_catalog::ModelBatchRow {
            model_name: Some("Claude Sonnet 4".into()),
            provider_name: Some("Anthropic".into()),
            kind: Some("chat".into()),
            context_tokens: Some(200_000),
            attachment: true,
            input_rate_nanos: Some(3_000_000_000),
            output_rate_nanos: Some(15_000_000_000),
        })
    }
}

/// One `llm_complete` call from a scope that read the person's private content, routed to
/// `provider/model` with `variant`: the caller's answer, every consent card filed and the
/// held rows.
async fn hold_routed_completion(
    provider: &str,
    model: &str,
    variant: Option<&str>,
) -> (Value, Vec<Value>, Vec<broca_store::grants::HeldCall>) {
    let system = Arc::new(
        SystemOne::new(
            Arc::new(broca_store::SystemOneStore::open_in_memory().unwrap()),
            "complete-consent-names",
            Arc::new(ChatCatalog),
            vec![ModelPin::clef(Arc::new(Provider::default()))],
            Config::default(),
            Arc::default(),
        )
        .with_store_role(LLM_CLASSIFY_STORE_ROLE)
        .with_clock(Arc::new(|| 1000)),
    );
    let grants = Arc::new(GrantsStore::open_in_memory().unwrap());
    let held = Arc::new(HeldCalls::new(grants.clone(), "process".into()));
    let io = Arc::new(Io::default());
    let consent = Arc::new(Consent::new(grants, io.clone()).with_clock(Arc::new(|| 1000)));
    let stop = CancellationToken::new();
    stop.cancel();
    let mut answer = route(provider, model, Some(metered()));
    answer.runner.model.variant = variant.map(str::to_owned);
    let complete = Arc::new(Complete::new(
        Arc::new(broca_store::SystemOneStore::open_in_memory().unwrap()),
        "process",
        FakeSelect::answering(Ok(answer)),
        FakeSessions::ending(vec![]),
        "broca",
    ));
    let tools = Arc::new(
        LlmTools::new(
            system,
            crate::config::LlmToolsConfig {
                private_content_providers: vec![],
            },
            Arc::new(Marked),
        )
        .with_held(held.clone())
        .with_consent(consent, stop)
        .with_complete(complete),
    );
    let body = json!({"name": "llm_complete", "call_key": "k1", "arguments": text_call()});
    let reply = match tools
        .answer(
            &serde_json::to_vec(&body).unwrap(),
            Some(&principal()),
            &stamp(),
        )
        .await
    {
        Ok(reply) => serde_json::from_str::<Value>(reply.get()).unwrap(),
        Err(refusal) => serde_json::from_slice::<Value>(&refusal).unwrap(),
    };
    let cards = io.cards.lock().unwrap().clone();
    (reply, cards, held.store.recovering(1000).unwrap())
}

/// A completion routing sent to a chat model is held behind a consent card that names the
/// model as Model Catalog does, whether or not the route carries a variant: the catalog keys
/// rows by model, so a variant does not hide the names. The held row keeps the route with its
/// variant, which an approved run is sent on.
#[tokio::test]
async fn a_routed_completion_card_names_its_model_from_the_catalog() {
    for (variant, held_model) in [
        (None, "anthropic/claude-sonnet"),
        (Some("high"), "anthropic/claude-sonnet:high"),
    ] {
        let (reply, cards, rows) =
            hold_routed_completion("anthropic", "claude-sonnet", variant).await;
        assert_eq!(reply["held"]["reason"], "consent", "{variant:?}: {reply}");
        let [card] = cards.as_slice() else {
            panic!("{variant:?}: one card is filed, got {cards:?}");
        };
        assert_eq!(card["target"]["label"], "Anthropic", "{variant:?}");
        let prompt = card["prompt"].as_str().unwrap();
        assert!(
            prompt.contains("with Anthropic (Claude Sonnet 4)"),
            "{variant:?}: {prompt}"
        );
        let row = rows
            .iter()
            .find(|row| row.call_key == "k1")
            .expect("the completion is held");
        assert_eq!(row.model, held_model);
    }
}

/// A routed model the catalog has no display names for is still refused, unsent, rather than
/// shown to the person by its identifier.
#[tokio::test]
async fn a_routed_completion_the_catalog_cannot_name_is_refused() {
    let (reply, cards, rows) = hold_routed_completion("anthropic", "unlisted", Some("high")).await;
    assert_eq!(reply["detail"]["consent"], "consent_unavailable", "{reply}");
    assert!(cards.is_empty(), "no card is filed: {cards:?}");
    assert!(rows.is_empty(), "nothing is held: {rows:?}");
}
