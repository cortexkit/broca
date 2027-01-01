use super::*;
use broca_session_store::codec::Digest;
use broca_session_store::record::{Attempt, PrepaidRefusal};
use serde_json::json;

#[tokio::test]
async fn paid_key_held_guard_at_loop_entry_refuses_before_seeding_or_appending() {
    let ran = run_frozen(
        broca_provider::families::openai_responses_chatgpt_frozen_config("m"),
        vec![finished(
            vec![ContentBlock::Text {
                text: "done".into(),
            }],
            FinishReason::Stop,
        )],
        Vec::new(),
    )
    .await;
    assert_eq!(ran.reason, RunFinishReason::Completed);
    let (addr, triple, deployment) = chat();
    let mut cut = Session::create(MemoryBackend::default(), addr, triple, &deployment, false)
        .await
        .unwrap();
    let run_id = ran.admission.run_id.clone();
    for (_, mut record) in ran.session.open_log_records().await.unwrap() {
        match &mut record {
            Record::RunStart(start) => {
                start.auth_selection = Some(json!({
                    "credential_id": "spent-key", "resolved_credential_id": "spent-key",
                    "auth_method": "apikey", "account_decision": {
                        "path": "routed", "admission_id": "admission", "decision_id": "decision",
                        "conversation_key": "conversation", "routed_ref": "route"
                    }
                }));
            }
            Record::WriterOpened(_) => continue,
            Record::StepStart(_) => {
                cut.append(&[record], true).await.unwrap();
                break;
            }
            _ => {}
        }
        cut.append(&[record], true).await.unwrap();
    }
    cut.append(&[refused_attempt(&run_id)], true).await.unwrap();
    let run = cut.operations.run.as_ref().unwrap();
    assert_eq!(run.pending_prepaid_admission_id(), Some("admission"));
    let next_seq = cut.next_seq();
    let provider = done_model(ran.admission.render_config.as_ref().clone());
    let tools = StubToolPlane::new();
    let seams = seams(&provider, &now_ms, (&tools, None));
    assert!(matches!(
        crate::run::resume(&mut cut, &ran.parts, &seams).await,
        Err(crate::LoopError::Held)
    ));
    assert_eq!(cut.next_seq(), next_seq);
    assert!(provider.asked.lock().unwrap().is_empty());
}

fn refused_attempt(run_id: &str) -> Record {
    Record::Attempt(Box::new(Attempt {
        run_id: run_id.into(),
        step_id: 1,
        attempt: 1,
        attempt_id: None,
        outcome: "http_error".into(),
        http_status: Some(402),
        request_body_len: 0,
        request_body_sha256: Digest([1; 32]),
        response_body_len: 0,
        response_body_sha256: Digest([2; 32]),
        ts_ms: 1,
        sent_at_ms: None,
        first_content_at_ms: None,
        last_content_at_ms: None,
        transport: None,
        served_account_ref: None,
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
        prepaid_refusal: Some(Box::new(PrepaidRefusal {
            credential_id: "spent-key".into(),
            routed_account: "spent-key".into(),
            observed_at_ms: 1,
            error: json!({
                "class": "permanent", "status": 402, "message": "balance exhausted",
                "provider_code": "billing_exhausted"
            })
            .into(),
        })),
    }))
}
