use super::*;
use broca_core::{provider::AcceptedSendEvidence, SameAccountWait};
use broca_protocol::{
    provider::AccountLimitDisposition, AttemptAccountLimit, CallOptions, ModelAttempt,
    NormalizedEvent,
};
use broca_session_store::{
    backend::{MemoryBackend, SessionAddr},
    codec::Digest,
    head::SessionTriple,
    keys::{Cipher, DeploymentKey},
    record::Attempt,
    session::Session,
};
use serde_json::json;
use std::{collections::HashMap, sync::Mutex};

#[derive(Default)]
struct EvidenceProvider(Mutex<HashMap<String, AcceptedSendEvidence>>);

#[async_trait::async_trait]
impl Provider for EvidenceProvider {
    async fn step(
        &self,
        _: StepId,
        _: &CallOptions,
    ) -> tokio::sync::mpsc::Receiver<NormalizedEvent> {
        panic!("the quota pause decision does not send a provider step")
    }

    fn seed_accepted_send(&self, account: &str, evidence: AcceptedSendEvidence) {
        self.0.lock().unwrap().insert(account.into(), evidence);
    }

    fn accepted_send_evidence(&self, account: &str) -> AcceptedSendEvidence {
        self.0
            .lock()
            .unwrap()
            .get(account)
            .copied()
            .unwrap_or(AcceptedSendEvidence::NotLoaded)
    }

    fn last_accepted_at_ms(&self, account: &str) -> Option<u64> {
        self.accepted_send_evidence(account)
            .loaded_at_ms()
            .flatten()
    }
}

fn recorded_attempt(account: &str, http_status: u32, sent: u64) -> Record {
    Record::Attempt(Box::new(Attempt {
        run_id: "run".into(),
        step_id: 1,
        attempt: 0,
        attempt_id: None,
        outcome: if http_status == 200 {
            "complete"
        } else {
            "http_error"
        }
        .into(),
        http_status: Some(http_status),
        request_body_len: 0,
        request_body_sha256: Digest([0; 32]),
        response_body_len: 0,
        response_body_sha256: Digest([0; 32]),
        ts_ms: sent,
        sent_at_ms: Some(sent),
        first_content_at_ms: None,
        last_content_at_ms: None,
        transport: None,
        served_account_ref: Some(account.into()),
        billing: None,
        telemetry: None,
        reached_cache: None,
        requested_cache_ttl_ms: None,
        tools_digest: None,
        system_digest: None,
        signed_floor: None,
        removed_reasoning: Vec::new(),
        stopped_usage: None,
        estimated: Vec::new(),
        stopped_after_start: None,
        prepaid_refusal: None,
    }))
}

#[tokio::test]
async fn cold_quota_pause_recovers_accepted_send_after_vault_account_qualification() {
    let key = DeploymentKey::new(1, &[4; 32]).creating(Cipher::None);
    let mut writer = Session::create(
        MemoryBackend::default(),
        SessionAddr("0123456789abcdef".into()),
        SessionTriple {
            project_root: "/project".into(),
            harness: "test".into(),
            session: "resume".into(),
        },
        &key,
        false,
    )
    .await
    .unwrap();
    writer
        .append(
            &[
                recorded_attempt("A", 200, 1_000),
                recorded_attempt("A:O", 429, 2_000),
            ],
            true,
        )
        .await
        .unwrap();
    let selection: AuthSelection = serde_json::from_value(json!({
        "credential_id": "vault-credential", "auth_method": "oauth", "account_ref": "A"
    }))
    .unwrap();
    let config = json!({});
    let provider = EvidenceProvider::default();
    // On a cold resume only the spelling frozen at admission is loaded initially.
    crate::transport::seed(
        &writer,
        &provider,
        selection.account_ref.as_deref(),
        &config,
        2_000,
    )
    .await
    .unwrap();
    assert_eq!(
        provider.accepted_send_evidence("A"),
        AcceptedSendEvidence::At(1_000)
    );
    assert_eq!(
        provider.accepted_send_evidence("A:O"),
        AcceptedSendEvidence::NotLoaded
    );

    let mut attempt: ModelAttempt = serde_json::from_value(json!({
        "attempt": 0, "request_body_len": 1, "request_body_sha256": "a".repeat(64),
        "response_body_len": 0, "response_body_sha256": "0".repeat(64),
        "outcome": "http_error", "ts_ms": 2_000, "http_status": 429,
        "served_account_ref": "A:O"
    }))
    .unwrap();
    attempt.account_observation.limit = Some(AttemptAccountLimit {
        disposition: AccountLimitDisposition::ACCOUNT,
        observed_at_ms: 2_000,
        resets_at_ms: Some(62_000),
        resets_at_source: None,
        limit_window: None,
    });
    let limited = FailedAccountLimitAttempt { seq: 2, attempt };
    let error = serde_json::from_value(json!({
        "class": "transient", "message": "quota wall", "status": 429
    }))
    .unwrap();
    let cache_expiry_ms = account_cache_expiry(
        &writer,
        &provider,
        limited.attempt.served_account_ref.as_deref(),
        Some(&selection),
        &config,
        2_000,
    )
    .await
    .unwrap();
    let budget = PauseBudget {
        setting: SameAccountWait::Max,
        cache_expiry_ms,
    };
    let pause = limited
        .pause(StepId(1), 2_000, &error, Some(&selection), &budget)
        .unwrap();
    assert_eq!(pause.resume_not_before_ms, 62_000);
    assert_eq!(pause.account_ref.as_deref(), Some("A:O"));
    assert_eq!(selection.account_ref.as_deref(), Some("A"));
    assert_eq!(
        provider.accepted_send_evidence("A:O"),
        AcceptedSendEvidence::At(1_000)
    );
}
