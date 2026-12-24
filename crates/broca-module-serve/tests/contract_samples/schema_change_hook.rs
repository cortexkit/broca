use async_trait::async_trait;
use broca_core::{HookPlane, HookUnavailable};
use broca_fetch_plan::admit::{Admitted, DescribeAnswer, FetchError, Fetcher};
use broca_fetch_plan::{Plan, PlanAdmitter, Refusal};
use broca_protocol::{BindIdentity, SessionScope};
use cortexkit_role_step_transform_provider::{
    answer::HookAnswer, hook::HookCall, subscription::DeclareRequest,
};
use cortexkit_role_tool_provider::catalog::{composition_digest, CatalogRequest};

use super::*;

const HOOK: &str = "sample-post-hook";
const OPTIONAL_HOOK: &str = "sample-optional-hook";

struct Catalog {
    schema: Value,
    digest: String,
}

fn subscription(provider: &str) -> Value {
    let on_unavailable = match provider {
        OPTIONAL_HOOK => "pass",
        HOOK => "refuse",
        _ => panic!("unexpected hook provider"),
    };
    json!({"hook":"post_tool", "ops":["replace"], "on_unavailable":on_unavailable, "budget_ms":1000})
}

fn plan() -> Value {
    // The optional hook leaves a trace before the required hook withholds the result.
    let hooks = json!([
        {"provider":OPTIONAL_HOOK, "preset":"sample", "params":{}, "subscriptions":[subscription(OPTIONAL_HOOK)]},
        {"provider":HOOK, "preset":"sample", "params":{}, "subscriptions":[subscription(HOOK)]}
    ]);
    let composition = json!({"providers":[
        {"provider":OPTIONAL_HOOK,"tools":[]},
        {"provider":HOOK,"tools":[]},
        {"provider":MODULE,"tools":[{"name":"read","capabilities":[]}]}
    ],"step_transform_items":hooks});
    json!({"tool_items":[{"provider":MODULE,"preset":"sample","params":{}}],
        "system_text_items":[], "step_transform_items":hooks,
        "composition_digest":composition_digest(&composition).unwrap(), "composition":composition})
}

#[async_trait]
impl PlanAdmitter for Catalog {
    async fn admit(
        &self,
        plan: &Plan,
        bind: &BindIdentity,
        _: Option<&SessionScope>,
    ) -> Result<Admitted, Refusal> {
        broca_fetch_plan::admit::admit(plan, self, bind, broca_test_support::EVENT_HANG_GUARD).await
    }
}

#[async_trait]
impl Fetcher for Catalog {
    async fn catalog(&self, provider: &str, request: &CatalogRequest) -> Result<Value, FetchError> {
        assert_eq!(provider, MODULE);
        let composition =
            composition_digest(&serde_json::to_value(request).unwrap()["composition"]).unwrap();
        Ok(
            json!({"generation":"1", "catalog_digest":"local-synthetic-catalog", "composition_digest":composition,
            "tools":[{"name":"read", "description":"Read", "input_schema":self.schema,
                "schema_digest":self.digest, "semantics":1, "capabilities":[]}]}),
        )
    }

    async fn declare(&self, provider: &str, _: &DeclareRequest) -> Result<Value, FetchError> {
        Ok(json!({"subscriptions":[subscription(provider)]}))
    }

    async fn describe_compaction(&self, _: &str) -> Result<DescribeAnswer, FetchError> {
        unreachable!("sample plan has no compaction item")
    }
}

struct Unavailable;

#[async_trait]
impl HookPlane for Unavailable {
    async fn hook(
        &self,
        provider: &str,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        _: HookCall,
    ) -> Result<HookAnswer, HookUnavailable> {
        assert!(matches!(provider, OPTIONAL_HOOK | HOOK));
        Err(HookUnavailable)
    }
}

#[tokio::test]
async fn local_schema_refusal_emits_even_when_a_required_hook_withholds_the_result() {
    let mut rig = Rig::start("schema-refusal-withheld").await;
    let schema = json!({"type":"object"});
    let digest = schema_digest(&schema).unwrap();
    let current = "b".repeat(64);
    let refusal = detail("read", &digest, &current);
    let (conn, daemon) = local_provider(&rig.dir.join("schema-connection.json"), || RUNNING, {
        let pin = format!("tp1:read:{digest}:1");
        let refusal = refusal.clone();
        let mut sent = false;
        move |request| {
            assert!(!std::mem::replace(&mut sent, true), "sent twice");
            assert_eq!(request["name"], "read");
            assert_eq!(request["schema_pin"], pin);
            (
                FrameType::Error,
                json!({"code":SCHEMA,"message":REFUSAL,"detail":refusal}),
            )
        }
    })
    .await;
    rig.registry()
        .set_plan_admitter(Arc::new(Catalog { schema, digest }));
    rig.set_hook_plane(Arc::new(Unavailable));
    *rig.script.tool_plane.lock().unwrap() = Some(Arc::new(SubcToolPlane::new(conn, MODULE)));
    rig.script
        .push(&[read_call("withheld"), Step::Text("done")]);

    let send = rig
        .request(
            7,
            json!({"method":"session.send", "params":{
                "send_id":"schema-refusal-withheld", "prompt":"Synthetic schema refusal",
                "model":{"provider":"fake","model":"fake"}, "plan":plan()
            }}),
        )
        .await;
    let run_id = result(&send)["run_id"].clone();
    let records = rig.wait_for_finished(1).await;
    let reply = records
        .iter()
        .find_map(|record| match record {
            Record::ToolReply(reply) => Some(&reply.result),
            _ => None,
        })
        .expect("stored withheld result");
    assert!(reply.is_error);
    assert_eq!(
        reply.output.model_text(),
        format!("post_tool_unavailable: {HOOK}; the call executed, but its result is withheld")
    );
    let outcome = records
        .iter()
        .find_map(|record| match record {
            Record::ToolOutcome(outcome) => Some(outcome),
            _ => None,
        })
        .expect("stored outcome");
    assert_eq!(outcome.reason.as_deref(), Some(SCHEMA));
    let hooks = serde_json::to_value(outcome.hooks.as_ref().unwrap()).unwrap();
    assert_eq!(hooks["unavailable"], json!([OPTIONAL_HOOK]));
    // The refusal's text is withheld, so the record doesn't keep it beside the result either.
    assert!(hooks.get("original").is_none(), "{hooks}");
    assert!(!serde_json::to_string(&records).unwrap().contains(REFUSAL));

    let list = rig
        .request(
            7,
            json!({"method":"run.tool_calls", "params":{"run_id":run_id}}),
        )
        .await;
    let list = result(&list);
    let [call] = list["calls"].as_array().unwrap().as_slice() else {
        panic!("one call")
    };
    assert_eq!(call["tool_call_id"], "withheld");
    assert_eq!(call["outcome"], "refused");

    rig.bind(8).await;
    let corr = rig.subscribe_open(8, json!({"from":"start"})).await;
    let replay = collect_through(&mut rig, corr, "run_finished").await;
    let events: Vec<_> = replay
        .iter()
        .filter_map(|(_, body)| (body["event"]["type"] == "tool_changed").then_some(&body["event"]))
        .collect();
    assert_eq!(
        events,
        [
            &json!({"type":"tool_changed", "provider":MODULE, "tool":"read",
        "expected":refusal["expected"], "current":current})
        ]
    );
    rig.finish().await;
    daemon.abort();
    if let Err(error) = daemon.await {
        assert!(
            error.is_cancelled(),
            "local provider stand-in failed: {error}"
        );
    }
}
