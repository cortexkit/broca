use std::{collections::BTreeMap, sync::atomic::Ordering};

use broca_store::grants::{GrantsStore, HeldState};
use broca_subc::{ConsentRecord, ConsentState};
use cortexkit_llm_tools::{errors::RefusalSpend, extract as contract};

use super::*;
use crate::{
    config::LlmToolsConfig,
    llm_tools::{
        consent::Consent,
        held::HeldCalls,
        held_images_tests::{principal, stamp, Io, Marked, Source},
        session_unverified_tests::{assert_retry, Check, Queries},
        ConsumerFormat, LlmTools, NoPrivateContent, TOOL_RESULT_V1,
    },
};

const TOOL: &str = "llm_extract";
const FORMAT: ConsumerFormat = ConsumerFormat {
    result_format: Some(TOOL_RESULT_V1),
    held_reply: true,
};

fn arguments(state: &str, cap: f64) -> Value {
    json!({
        "model":CLAIRIC, "fields":{"total":{"type":"number"}},
        "item":{"state":state}, "options":{"state_text":true}, "max_cost_usd":cap
    })
}

fn tools(rig: &Rig) -> Arc<LlmTools> {
    Arc::new(LlmTools::new(
        Arc::new(rig.service.fork_for_tools()),
        LlmToolsConfig {
            private_content_providers: vec!["cloudflare-workers-ai".into()],
        },
        Arc::new(NoPrivateContent),
    ))
}

async fn route(tools: &Arc<LlmTools>, body: Value) -> Result<Box<RawValue>, Vec<u8>> {
    tools
        .answer_for_consumer(
            &serde_json::to_vec(&body).unwrap(),
            Some(&principal()),
            &stamp(),
            FORMAT,
        )
        .await
}

async fn call(
    tools: &Arc<LlmTools>,
    key: &str,
    arguments: Value,
) -> Result<Box<RawValue>, Vec<u8>> {
    route(
        tools,
        json!({"name":TOOL,"call_key":key,"arguments":arguments}),
    )
    .await
}

fn refusal(body: &[u8], code: &str, spend: RefusalSpend) -> Refusal {
    let refusal: Refusal = serde_json::from_slice(body).unwrap();
    assert_eq!(refusal.code, code, "{}", String::from_utf8_lossy(body));
    assert_eq!(
        cortexkit_llm_tools::errors::refusal_spend(&refusal),
        Ok(spend)
    );
    refusal
}

#[tokio::test]
async fn capture_unknown_extraction_model_refusal() {
    let rig = Rig::new().await;
    let mut args = arguments("unused", 0.02);
    args["model"] = json!("clairic");
    let body = call(&tools(&rig), "extract-unknown", args)
        .await
        .unwrap_err();
    refusal(&body, "model_unknown", RefusalSpend::NoSpend);
    if let Some(path) = std::env::var_os("BROCA_EXTRACT_UNKNOWN_SAMPLE") {
        std::fs::write(path, &body).unwrap();
    }
}

#[tokio::test]
async fn unknown_extraction_model_lists_accepted_models_without_spend() {
    let rig = Rig::new().await;
    let tools = tools(&rig);
    rig.rows
        .0
        .lock()
        .unwrap()
        .insert("other/extractor".into(), row(Some("extraction".into())));
    for model in [
        "clairic",
        "cloudflare/clairic",
        "clairic-1",
        "@cf/clairic",
        "other/extractor",
    ] {
        let mut args = arguments("unused", 0.02);
        args["model"] = json!(model);
        let body = call(&tools, model, args).await.unwrap_err();
        refusal(&body, "model_unknown", RefusalSpend::NoSpend);
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["detail"]["model"], model);
        assert_eq!(
            body["detail"]["accepted_models"],
            json!(["cloudflare-workers-ai/@cf/cloudflare/clairic"])
        );
        assert!(body["message"]
            .as_str()
            .unwrap()
            .contains("cloudflare-workers-ai/@cf/cloudflare/clairic"));
    }
    assert!(rig.cloudflare.received().is_empty());
}

#[tokio::test]
async fn llm_extract_route_replies_and_samples() {
    let rig = Rig::new().await;
    let tools = tools(&rig);
    let catalog = route(&tools, json!({"name":"tool.catalog", "arguments":{}}))
        .await
        .unwrap();
    let catalog: Value = serde_json::from_str(catalog.get()).unwrap();
    let listing = catalog["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == TOOL)
        .expect("catalog must list llm_extract when Clairic is served");
    assert_eq!(listing["capabilities"], json!([contract::TAG]));
    assert_eq!(listing["modes"], json!(["codemode", "flow"]));
    assert_eq!(listing["result_format"], TOOL_RESULT_V1);
    assert_eq!(
        listing["input_schema"],
        contract::input_schema_with_image_references()
    );

    const STATE: &str = "The invented total is 123.";
    const USAGE: &str = r#", "usage":{"input_tokens":10,"output_tokens":5,"passes":1}"#;
    rig.script_ok(
        STATE,
        r#"{"total":{"type":"number","value":1.2300e+2,"new_member":0.0100}}"#,
        USAGE,
    );
    let args = arguments(STATE, 0.02);
    let success = call(&tools, "extract-success", args.clone())
        .await
        .unwrap_or_else(|body| panic!("extract success: {}", String::from_utf8_lossy(&body)));
    #[derive(Deserialize)]
    struct ToolResult<'a> {
        #[serde(borrow, rename = "structuredContent")]
        structured: &'a RawValue,
    }
    let wrapped: ToolResult<'_> = serde_json::from_str(success.get()).unwrap();
    let result: contract::Result = serde_json::from_str(wrapped.structured.get()).unwrap();
    contract::validate_result(&result).unwrap();
    assert!(wrapped
        .structured
        .get()
        .contains(r#""value":1.2300e+2,"new_member":0.0100"#));
    assert_eq!(result.cost_usd.as_f64(), Some(0.0000011));
    assert_eq!(result.truncated, Some(false));
    assert_eq!(result.state_text.as_deref(), Some(STATE));
    assert_eq!(result.usage.input_tokens, Some(10));
    assert_eq!(result.usage.output_tokens, Some(5));

    let large = "7".repeat(MAX_ANSWER_BYTES as usize + 1);
    rig.script_ok(
        "paid oversized answer",
        &format!(r#"{{"total":{{"type":"number","value":{large}}}}}"#),
        USAGE,
    );
    let paid = call(
        &tools,
        "extract-paid",
        arguments("paid oversized answer", 0.02),
    )
    .await
    .unwrap_err();
    let marked = refusal(&paid, "answer_too_large", RefusalSpend::Measured(0.0000011));
    assert_eq!(marked.detail.class, errors::ErrorClass::Permanent);
    assert_eq!(rig.cloudflare.calls("paid oversized answer"), 1);
    let preflight = call(&tools, "extract-ceiling", arguments("unused", 0.0))
        .await
        .unwrap_err();
    let marked = refusal(&preflight, "cost_exceeded", RefusalSpend::NoSpend);
    assert_eq!(marked.detail.class, errors::ErrorClass::Permanent);
    assert_eq!(rig.cloudflare.calls("unused"), 0);

    rig.rows.0.lock().unwrap().clear();
    let replay = call(&tools, "extract-success", args).await.unwrap();
    assert_eq!(success.get(), replay.get());
    assert_eq!(
        call(
            &tools,
            "extract-paid",
            arguments("paid oversized answer", 0.02)
        )
        .await
        .unwrap_err(),
        paid
    );
    assert_eq!(
        call(&tools, "extract-ceiling", arguments("unused", 0.0))
            .await
            .unwrap_err(),
        preflight
    );
    assert_eq!(rig.cloudflare.received().len(), 2);
    let facts = rig.export.read_export_page(None, 100).unwrap().facts;
    assert_eq!(facts.len(), 2);
    for fact in facts {
        let fact = serde_json::to_value(fact.segment).unwrap();
        assert_eq!(fact["run_id"], "run");
        assert!(fact.get("flow_id").is_none());
        assert_eq!(fact["usage"], json!({"input_tokens":10,"output_tokens":5}));
    }

    if let Some(dir) = std::env::var_os("BROCA_EXTRACT_REPLY_SAMPLES") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        for (name, body) in [
            ("extract-success.ok.json", success.get().as_bytes()),
            ("extract-paid.refused.json", paid.as_slice()),
            ("extract-ceiling.refused.json", preflight.as_slice()),
            ("extract-replay.ok.json", replay.get().as_bytes()),
        ] {
            std::fs::write(dir.join(name), body).unwrap();
        }
    }
}

#[tokio::test]
async fn llm_extract_keeps_the_program_result_when_a_second_copy_would_not_fit() {
    let rig = Rig::new().await;
    let tools = tools(&rig);
    let state = "\"".repeat(510_000);
    let mut args = arguments(&state, 10.0);
    let mut answers = json!({});
    let answer = json!({"type":"number", "value":123, "extra":"\"".repeat(4_070)});
    assert!(answer.to_string().len() <= MAX_ANSWER_BYTES as usize);
    for i in 0..8 {
        let name = format!("field{i}");
        args["fields"][&name] = json!({"type":"number"});
        answers[&name] = answer.clone();
    }
    answers["total"] = json!({"type":"number", "value":123});
    rig.script_ok(
        &state,
        &answers.to_string(),
        r#", "usage":{"input_tokens":10}"#,
    );

    let reply = call(&tools, "large-result", args.clone()).await.unwrap();
    let limit = cortexkit_role_tool_provider::result::MAX_RESULT_BYTES;
    assert!(reply.get().len() < limit, "{} bytes", reply.get().len());
    let decoded: Value = serde_json::from_str(reply.get()).unwrap();
    let data = &decoded["structuredContent"];
    assert!(data["state_text"].as_str() == Some(state.as_str()));
    assert!(data["answers"] == answers);
    assert_eq!(data["cost_usd"], 0.0000011);
    let text = decoded["content"][0]["text"].as_str().unwrap();
    assert!(text.contains("structuredContent"));
    let duplicated = json!({
        "content":[{"type":"text", "text":data.to_string()}], "structuredContent":data
    });
    assert!(duplicated.to_string().len() >= limit);
    let replay = call(&tools, "large-result", args).await.unwrap();
    assert!(replay.get() == reply.get());
    assert_eq!(rig.cloudflare.received().len(), 1);
    assert_eq!(
        rig.export.read_export_page(None, 100).unwrap().facts.len(),
        1
    );
}

#[tokio::test]
async fn llm_extract_retries_an_unverified_run_without_a_card() {
    let rig = Rig::new().await;
    {
        let mut rows = rig.rows.0.lock().unwrap();
        let clairic = rows.get_mut(CLAIRIC).unwrap();
        clairic.model_name = Some("Clairic".into());
        clairic.provider_name = Some("Cloudflare Workers AI".into());
    }
    for check in [Check::Admission, Check::Refresh] {
        let queries = Queries::new(&check);
        let store = Arc::new(GrantsStore::open_in_memory().unwrap());
        let stop = tokio_util::sync::CancellationToken::new();
        stop.cancel();
        let io = Arc::new(Io::default());
        let tools = Arc::new(
            LlmTools::new(
                Arc::new(rig.service.fork_for_tools()),
                LlmToolsConfig::default(),
                queries.clone(),
            )
            .with_held(Arc::new(HeldCalls::new(store.clone(), "test".into())))
            .with_consent(Arc::new(Consent::new(store, io.clone())), stop),
        );
        let result = call(&tools, "extract-retry", arguments("Private content", 0.02)).await;
        queries.assert_finished();
        assert!(rig.cloudflare.received().is_empty());
        let refusal =
            result.expect_err("an unverifiable session must not hold or start extraction");
        assert_retry(&refusal, &tools, &io, &check);
    }
}

#[tokio::test]
async fn llm_extract_holds_a_marked_run() {
    let mut rig = Rig::new().await;
    let source = Arc::new(Source {
        present: true.into(),
        calls: 0.into(),
        scopes: Mutex::default(),
    });
    rig.service = rig.service.with_image_resolver(source.clone());
    {
        let mut rows = rig.rows.0.lock().unwrap();
        let clairic = rows.get_mut(CLAIRIC).unwrap();
        clairic.model_name = Some("Clairic".into());
        clairic.provider_name = Some("Cloudflare Workers AI".into());
    }
    let store = Arc::new(GrantsStore::open_in_memory().unwrap());
    let stop = tokio_util::sync::CancellationToken::new();
    // Deliver the consent answer explicitly rather than racing a card watcher.
    stop.cancel();
    let io = Arc::new(Io::default());
    let consent = Arc::new(Consent::new(store.clone(), io.clone()));
    let tools = Arc::new(
        LlmTools::new(
            Arc::new(rig.service.fork_for_tools()),
            LlmToolsConfig::default(),
            Arc::new(Marked),
        )
        .with_held(Arc::new(HeldCalls::new(store.clone(), "test".into())))
        .with_consent(consent.clone(), stop),
    );
    let catalog = route(&tools, json!({"name":"tool.catalog","arguments":{}}))
        .await
        .unwrap();
    let catalog: Value = serde_json::from_str(catalog.get()).unwrap();
    let listing = catalog["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == TOOL)
        .unwrap();
    assert_eq!(
        listing["input_schema"],
        contract::input_schema_with_image_references()
    );
    let mut args = arguments("Private content", 0.02);
    args["item"]["images"] = json!([{"handle":"shot:1"}]);
    let response = call(&tools, "extract-hold", args.clone())
        .await
        .unwrap_or_else(|body| panic!("extract consent: {}", String::from_utf8_lossy(&body)));
    let held: Value = serde_json::from_str(response.get()).unwrap();
    assert_eq!(held["held"]["reason"], "consent");
    assert_eq!(
        held["held"]["detail"],
        json!({"call_key":"extract-hold", "ask_id":"card"})
    );
    assert_eq!(
        call(&tools, "extract-hold", args.clone())
            .await
            .unwrap()
            .get(),
        response.get()
    );
    assert!(rig.cloudflare.received().is_empty());

    source.present.store(false, Ordering::SeqCst);
    rig.script_ok(
        "Private content",
        r#"{"total":{"type":"number","value":1.2300e+2}}"#,
        r#", "usage":{"input_tokens":10}"#,
    );
    let row = store
        .recovering(rig.service.tool_now())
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
        .wait_once(&row.dedup_key, rig.service.tool_now())
        .await
        .unwrap();
    rig.rows.0.lock().unwrap().clear();
    tools.recover_authorized().unwrap();
    broca_test_support::wait_until("the approved extraction to settle", || async {
        let current = store.lookup(&row.batch_id, rig.service.tool_now()).unwrap();
        if current
            .as_ref()
            .is_some_and(|row| row.state == HeldState::Final)
        {
            Ok(())
        } else {
            Err(format!("current state: {:?}", current.map(|row| row.state)))
        }
    })
    .await;
    let late = route(&tools, json!({"name":"late_results","arguments":{}}))
        .await
        .unwrap();
    #[derive(Deserialize)]
    struct Page<'a> {
        #[serde(borrow)]
        entries: Vec<Entry<'a>>,
    }
    #[derive(Deserialize)]
    struct Entry<'a> {
        #[serde(borrow)]
        result: &'a RawValue,
    }
    let page: Page<'_> = serde_json::from_str(late.get()).unwrap();
    assert_eq!(page.entries.len(), 1);
    let replay = call(&tools, "extract-hold", args).await.unwrap();
    assert_eq!(page.entries[0].result.get(), replay.get());
    assert!(replay.get().contains(r#""value":1.2300e+2"#));
    let received = rig.cloudflare.received();
    assert_eq!(received.len(), 1);
    let sent: Value = serde_json::from_str(&received[0].body).unwrap();
    assert_eq!(sent["images"][0]["content_type"], "image/png");
    assert!(sent["images"][0]["base64"]
        .as_str()
        .is_some_and(|encoded| encoded.starts_with("iVBORw0KGgo")));
    assert!(!received[0].body.contains("shot:1"));
    assert_eq!(source.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn llm_extract_admits_only_valid_contract_vector_requests() {
    let rig = Rig::new().await;
    // The date-estimate vector uses a zero cap; a measured zero price is allowed.
    rig.rows
        .0
        .lock()
        .unwrap()
        .get_mut(CLAIRIC)
        .unwrap()
        .input_rate_nanos = Some(0);
    let tools = tools(&rig);
    let vectors: Value = serde_json::from_str(cortexkit_llm_tools::vectors::EXTRACT).unwrap();
    for case in vectors["invalid_requests"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let mut args = case["value"].clone();
        if args.get("model").is_some() {
            args["model"] = json!(CLAIRIC);
        }
        let body = call(&tools, name, args).await.unwrap_err();
        let marked = refusal(&body, "invalid_params", RefusalSpend::NoSpend);
        if name.starts_with("missing-cost-ceiling") {
            assert_eq!(marked.detail.field.as_deref(), Some("max_cost_usd"));
        }
    }
    assert!(rig.cloudflare.received().is_empty());
    for case in vectors["valid_requests"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let mut args = case["value"].clone();
        args["model"] = json!(CLAIRIC);
        let (field, spec) = args["fields"].as_object().unwrap().iter().next().unwrap();
        let state = args["item"]["state"].as_str().unwrap();
        let answers = json!({field: {"type":spec["type"], "value":null}});
        rig.script_ok(
            state,
            &answers.to_string(),
            r#", "usage":{"input_tokens":1}"#,
        );
        let answer = call(&tools, name, args)
            .await
            .unwrap_or_else(|body| panic!("{name}: {}", String::from_utf8_lossy(&body)));
        let reply: Value = serde_json::from_str(answer.get()).unwrap();
        assert_eq!(reply["structuredContent"]["answers"], answers, "{name}");
    }
    assert_eq!(rig.cloudflare.received().len(), 4);

    #[derive(Deserialize)]
    struct Vectors {
        valid_results: Vec<Case>,
        invalid_results: Vec<Case>,
    }
    #[derive(Deserialize)]
    struct Case {
        name: String,
        value: Box<RawValue>,
    }
    let vectors: Vectors = serde_json::from_str(cortexkit_llm_tools::vectors::EXTRACT).unwrap();
    let conforms = |case: &Case| {
        serde_json::from_str::<contract::Result>(case.value.get())
            .is_ok_and(|result| contract::validate_result(&result).is_ok())
    };
    for case in vectors.valid_results {
        assert!(conforms(&case), "{}", case.name);
    }
    for case in vectors.invalid_results {
        assert!(!conforms(&case), "{}", case.name);
    }
}

/// Clairic's sign-in must be billed per token, checked at admission and again at the send; a
/// refusal sends and charges nothing, and a recorded result replays whatever it has become.
#[tokio::test]
async fn llm_extract_sends_only_with_a_sign_in_billed_per_token() {
    use broca_core::ChargeBasis;
    let rig = Rig::new().await;
    let tools = tools(&rig);
    const STATE: &str = "The invented total is 7.";
    rig.script_ok(
        STATE,
        r#"{"total":{"type":"number","value":7}}"#,
        r#", "usage":{"input_tokens":10,"output_tokens":5,"passes":1}"#,
    );
    let row = workers_ai_tests::VAULTED_ROW;
    let charges = || rig.export.read_export_page(None, 100).unwrap().facts.len();
    let answered = call(&tools, "metered", arguments(STATE, 0.02))
        .await
        .unwrap();
    assert_eq!((rig.cloudflare.calls(STATE), charges()), (1, 1));

    rig.billing.set(row, ChargeBasis::SubscriptionIncluded);
    let body = call(&tools, "subscription", arguments(STATE, 0.02))
        .await
        .unwrap_err();
    let refused = refusal(&body, "cost_unpriceable", RefusalSpend::NoSpend);
    assert!(refused.message.contains(row), "{}", refused.message);
    assert_eq!(
        call(&tools, "metered", arguments(STATE, 0.02))
            .await
            .unwrap()
            .get(),
        answered.get(),
        "a recorded result replays after the sign-in changes"
    );
    assert_eq!((rig.cloudflare.calls(STATE), charges()), (1, 1));

    // Admitted (1) and checked before the send (2) as billed per token; the send's read (3)
    // finds the plan changed.
    rig.billing.set(row, ChargeBasis::MeteredApi);
    let seen = rig.billing.lookups(row);
    rig.billing
        .change_after(row, seen + 2, Some(ChargeBasis::Unknown));
    let body = call(&tools, "late", arguments(STATE, 0.02))
        .await
        .unwrap_err();
    refusal(&body, "cost_unpriceable", RefusalSpend::NoSpend);
    assert_eq!(rig.billing.lookups(row), seen + 3);
    assert_eq!((rig.cloudflare.calls(STATE), charges()), (1, 1));
}

/// The extraction tool freezes the rate at admission, with the id of the list it came from. An
/// admission for a recorded call takes both from the record, not from the list of the moment.
#[tokio::test]
async fn an_extraction_tool_call_keeps_the_id_of_the_list_that_priced_it() {
    const FIRST: &str = "b5c5d3e41310b47d2bf2e7e3663c8c4f";
    const NEXT: &str = "c6d6e4f52421c58e3c03f8f4774d9d50";
    for trust_id in [None, Some(FIRST)] {
        let root = broca_test_support::scratch_root().join(format!(
            "extract-tool-trust-id-{}-{}",
            trust_id.is_some(),
            std::process::id()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join("system-one.db");
        let store = SystemOneStore::open(&path)
            .unwrap()
            .with_feature_floor(root.join(broca_records::FEATURE_FLOOR_FILENAME));
        let rig = Rig::with_store(store).await;
        *rig.rows.1.lock().unwrap() = trust_id.map(str::to_owned);
        rig.script_ok(
            "sample",
            r#"{"total":{"type":"number","value":2}}"#,
            r#","usage":{"input_tokens":10}"#,
        );
        call(&tools(&rig), "listed", arguments("sample", 0.02))
            .await
            .unwrap();
        let batch_id: String = rusqlite::Connection::open(&path)
            .unwrap()
            .query_row("SELECT batch_id FROM batch", [], |row| row.get(0))
            .unwrap();
        let service = rig.service.fork_for_tools();
        let extractor = service.tool_extractor().unwrap();
        let stored = extractor
            .service
            .store()
            .lookup("llm.extract", &batch_id)
            .unwrap()
            .unwrap();
        assert_eq!(stored.trust_id.as_deref(), trust_id);
        assert_eq!(stored.frozen_row, RATE.to_string());

        *rig.rows.1.lock().unwrap() = Some(NEXT.into());
        let params = json!({
            "batch_id": batch_id, "model": CLAIRIC, "fields": {"total": {"type": "number"}},
            "items": [{"state": "sample"}], "max_cost_usd": 0.02
        })
        .to_string();
        for (recorded, expected) in [(Some(&stored), trust_id), (None, Some(NEXT))] {
            let admission = extractor.admit_tool(&params, recorded).unwrap();
            assert_eq!(admission.trust_id.as_deref(), expected);
        }
        drop((service, rig));
        broca_test_support::remove_rig_dir(root);
    }
}
