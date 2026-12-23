//! Admission of a plan that names a provider the daemon doesn't expect back.

use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Value};
use tokio::time::Instant;

use crate::*;
use cortexkit_role_step_transform_provider::subscription::DeclareRequest;
use cortexkit_role_tool_provider::catalog::{composition_digest, CatalogRequest};

/// Two providers: `present` answers any composition with no tools, and `refusing` fails with the
/// error it holds.
struct Fetches(FetchError);

#[async_trait]
impl Fetcher for Fetches {
    async fn catalog(&self, provider: &str, request: &CatalogRequest) -> Result<Value, FetchError> {
        if provider == "refusing" {
            return Err(self.0.clone());
        }
        let request = serde_json::to_value(request).unwrap();
        let digest = composition_digest(&request["composition"]).unwrap();
        Ok(json!({"generation": "1", "catalog_digest": "catalog",
            "composition_digest": digest, "tools": []}))
    }
    async fn declare(&self, _: &str, _: &DeclareRequest) -> Result<Value, FetchError> {
        unreachable!("the plan has no step transforms")
    }
    async fn describe_compaction(&self, _: &str) -> Result<DescribeAnswer, FetchError> {
        unreachable!("the plan has no compaction item")
    }
}

/// The admission's answer as its caller and the session's log get it, and how long it took.
async fn admission(
    optional: bool,
    error: FetchError,
) -> (Result<Value, (String, Value)>, Duration) {
    let mut refusing = json!({"provider": "refusing", "preset": "head", "params": {}});
    if optional {
        refusing["optional"] = json!(true);
    }
    let composition = json!({"providers": [
        {"provider": "present", "tools": []}, {"provider": "refusing", "tools": []}],
        "step_transform_items": []});
    let plan = json!({
        "tool_items": [{"provider": "present", "preset": "head", "params": {}}, refusing],
        "system_text_items": [], "step_transform_items": [],
        "composition_digest": composition_digest(&composition).unwrap(),
        "composition": composition,
    });
    let plan = parse_plan(&plan, CompactionSupport::Unsupported).unwrap();
    let session = broca_protocol::BindIdentity::new("/project", "test", "not-returning");
    let asked = Instant::now();
    let admitted = admit(&plan, &Fetches(error), &session, ADMISSION_DEADLINE).await;
    let answer = admitted
        .map(|admitted| serde_json::to_value(&admitted.manifest).unwrap())
        .map_err(|refusal| (refusal.code().to_owned(), refusal.detail()));
    (answer, asked.elapsed())
}

/// The caller and the frozen plan get the same with and without the wait, for a provider the plan
/// can do without and for one it needs.
#[tokio::test(start_paused = true)]
async fn a_provider_not_expected_back_ends_the_wait_and_changes_no_answer() {
    let code = || "target_unavailable".to_owned();
    for optional in [true, false] {
        let (retried, waited) = admission(
            optional,
            FetchError::Refused {
                code: code(),
                detail: None,
                retryable: true,
            },
        )
        .await;
        assert!(waited >= Duration::from_secs(5), "{waited:?}");
        let (given_up, waited) =
            admission(optional, FetchError::NotReturning { code: code() }).await;
        assert_eq!(waited, Duration::ZERO);
        assert_eq!(retried.is_ok(), optional);
        assert_eq!(given_up, retried);
    }
}
