use broca_module_serve::account_routing::{
    classify_account_for_reply, classify_continue_reply, AccountForOutcome, ContinueOutcome,
    RoutingClient, RoutingReply, RoutingTransport,
};
use cortexkit_role_routing::{account_continue::ContinueAnswer, select::SelectRequest};
use serde_json::Value;
use std::sync::Arc;

macro_rules! sample {
    ($name:literal) => {
        (
            include_bytes!(concat!("fixtures/route-limits-v1/", $name, ".request.json")).as_slice(),
            include_bytes!(concat!("fixtures/route-limits-v1/", $name, ".reply.json")).as_slice(),
        )
    };
}

#[test]
fn striatum_account_samples_decode_with_limits() {
    for ((request, reply), admission, expected) in [
        (
            sample!("api-key-catalog"),
            "api-key-catalog",
            (1_050_000, 128_000, "catalog", "catalog"),
        ),
        (
            sample!("chatgpt-placeholder"),
            "chatgpt-placeholder",
            (500_000, 32_000, "catalog", "fallback"),
        ),
        (
            sample!("project-rule"),
            "project-rule",
            (250_000, 32_000, "rule", "fallback"),
        ),
        (
            sample!("alfonso-rule"),
            "alfonso-rule",
            (300_000, 16_000, "rule", "rule"),
        ),
    ] {
        let request: Value = serde_json::from_slice(request).unwrap();
        assert_eq!(request["method"], "route.account_for");
        assert_eq!(request["params"]["admission_id"], admission);
        let outcome = classify_account_for_reply(Ok(reply.to_vec()));
        let AccountForOutcome::Chosen {
            limits: Some(limits),
            ..
        } = outcome
        else {
            panic!("{admission} resolved no limits: {outcome:?}");
        };
        assert_eq!(limits.context_tokens, Some(expected.0));
        assert_eq!(limits.output_tokens, Some(expected.1));
        let context_source = limits.source.context_tokens.unwrap();
        assert_eq!(context_source.from.as_str(), expected.2);
        assert_eq!(
            limits.source.output_tokens.unwrap().from.as_str(),
            expected.3
        );
        match admission {
            "project-rule" => {
                assert_eq!(context_source.level.unwrap().as_str(), "project");
                assert_eq!(context_source.workload.as_deref(), Some("mason"));
            }
            "alfonso-rule" => assert_eq!(context_source.level.unwrap().as_str(), "alfonso"),
            _ => {}
        }
    }

    let (request, reply) = sample!("continue-oauth");
    let request: Value = serde_json::from_slice(request).unwrap();
    assert_eq!(request["method"], "route.account_for");
    assert_eq!(request["params"]["mode"], "continue");
    let outcome = classify_continue_reply(Ok(reply.to_vec()));
    let ContinueOutcome::Answered(ContinueAnswer::Offer(offer)) = outcome else {
        panic!("expected a continuation offer, got {outcome:?}");
    };
    let limits = offer.limits.expect("continuation resolves both limits");
    assert_eq!(limits.context_tokens, Some(200_000));
    assert_eq!(limits.output_tokens, Some(64_000));
}

struct SelectReply(Vec<u8>);

#[async_trait::async_trait]
impl RoutingTransport for SelectReply {
    async fn request(&self, body: Vec<u8>) -> RoutingReply {
        let request: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(request["method"], "route.select");
        assert_eq!(request["params"]["consumer"], "mason");
        Ok(Ok(self.0.clone()))
    }
}

#[tokio::test]
async fn striatum_select_sample_decodes_on_the_select_path() {
    let (request, reply) = sample!("select");
    let request: Value = serde_json::from_slice(request).unwrap();
    let params: SelectRequest = serde_json::from_value(request["params"].clone()).unwrap();
    let client = RoutingClient::new(Arc::new(SelectReply(reply.to_vec())), Default::default());
    let selected = client.classifier_select(&params).await.unwrap();
    let limits = selected
        .limits
        .expect("the select decoder kept the resolved numbers");
    assert_eq!(limits.context_tokens, Some(420_000));
    assert_eq!(limits.output_tokens, Some(16_000));
}
