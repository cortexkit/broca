//! A graceful stop while a model attempt streams: the transport hands that attempt over to the
//! run's shutdown seal, and the seal writes it as an `Attempt` record (outcome
//! `sealed_in_flight`) ahead of the restart pause, so the spend of the cut attempt reaches the
//! usage export once the run ends. Written only when `BROCA_CUT_ATTEMPT_SAMPLE_DIR` names a
//! folder: the export fact of the cut attempt, for readers of the export.

use super::*;
use broca_core::billing::attempt::AttemptFact;
use broca_session_store::codec::{Digest, Message};

/// The session's `Attempt` records, with the seq each took.
async fn attempts(rig: &Rig) -> Vec<(u64, broca_session_store::record::Attempt)> {
    rig.view()
        .await
        .records_from(0)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(seq, record)| match record {
            Record::Attempt(attempt) => Some((seq, attempt)),
            _ => None,
        })
        .collect()
}

/// The seq of the run's restart pause.
async fn pause_seq(rig: &Rig) -> u64 {
    rig.view()
        .await
        .records_from(0)
        .await
        .unwrap()
        .into_iter()
        .find_map(|(seq, record)| matches!(record, Record::Pause(_)).then_some(seq))
        .expect("the run paused for the restart")
}

/// Every attempt fact the module's usage export holds.
fn attempt_facts(rig: &Rig) -> Vec<AttemptFact> {
    rig.export
        .read_export_page(None, 1_000)
        .unwrap()
        .facts
        .into_iter()
        .filter_map(|fact| match fact.segment {
            broca_core::system_one_fact::UsageExportSegment::Attempt(attempt) => Some(*attempt),
            _ => None,
        })
        .collect()
}

/// `r1`'s first step, streaming, is cut by a short drain; its provider does with the seal what
/// `on_seal` says. The run freezes a credential selection, as account routing has every run in
/// production freeze one.
async fn cut(on_seal: OnSeal) -> Rig {
    let provider = Cutting::new(1, partial_reply(), Vec::new()).on_seal(on_seal);
    let original = Rig::with_selection(provider, Some(frozen_selection())).await;
    original.send_and_hang(request("hello")).await;
    original.stop().await;
    original
}

/// A subscription credential's selection, as the vault resolves one: its broca key, the account
/// it served and the vault's own id for it.
fn frozen_selection() -> broca_records::record::AuthSelection {
    serde_json::from_value(serde_json::json!({
        "credential_id": "oauth:anthropic:acct-1",
        "account_ref": "acct-1",
        "resolved_credential_id": "vault-credential-1",
    }))
    .unwrap()
}

/// The step sent again after the restart: one complete try, which the provider reports with the
/// step's usage, numbered from the call's first ordinal.
fn resent_step() -> Vec<NormalizedEvent> {
    let mut step = super::super::super::tests::text_step("a1", "the whole answer");
    step.insert(0, completed_attempt());
    step
}

fn completed_attempt() -> NormalizedEvent {
    let attempt = serde_json::from_value(serde_json::json!({
        "attempt": 0, "request_body_len": 512, "request_body_sha256": "0".repeat(64),
        "http_status": 200, "response_body_len": 64, "response_body_sha256": "1".repeat(64),
        "outcome": "complete", "ts_ms": 2_100, "sent_at_ms": 2_000,
        "first_content_at_ms": 2_050, "last_content_at_ms": 2_060,
    }))
    .unwrap();
    NormalizedEvent::Control(broca_protocol::ProviderControl::AttemptFinished { attempt })
}

/// A graceful stop while the step's attempt streams writes exactly one `Attempt` for it, outcome
/// `sealed_in_flight`, just before the restart pause: it names the request the transport sent,
/// and leaves the digests and floor only the run loop knows absent.
#[tokio::test]
async fn a_graceful_stop_records_the_streaming_attempt_ahead_of_the_restart_pause() {
    let original = cut(OnSeal::HandsOver).await;
    assert_eq!(
        original.story().await,
        ["start r1", "step start 1", "attempt 1", "pause Restart"]
    );
    let attempts = attempts(&original).await;
    assert_eq!(attempts.len(), 1, "{attempts:?}");
    let (seq, attempt) = &attempts[0];
    assert_eq!(
        *seq + 1,
        pause_seq(&original).await,
        "just before the pause"
    );
    let sent = original.provider.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(hex(&attempt.request_body_sha256.0), sent[0]);
    assert!(attempt.attempt_id.is_some());
    let unchanged = broca_session_store::record::Attempt {
        run_id: "r1".into(),
        step_id: 1,
        attempt: 0,
        attempt_id: attempt.attempt_id.clone(),
        outcome: "sealed_in_flight".into(),
        http_status: Some(200),
        request_body_len: 512,
        request_body_sha256: attempt.request_body_sha256,
        response_body_len: 48,
        response_body_sha256: Digest(broca_core::render::request_digest(b"half of an ans")),
        ts_ms: 1_100,
        sent_at_ms: Some(1_000),
        first_content_at_ms: Some(1_050),
        last_content_at_ms: Some(1_060),
        transport: None,
        served_account_ref: None,
        billing: None,
        telemetry: None,
        reached_cache: Some(true),
        requested_cache_ttl_ms: None,
        tools_digest: None,
        system_digest: None,
        signed_floor: None,
        removed_reasoning: Vec::new(),
    };
    assert_eq!(attempt.encode(), unchanged.encode(), "{attempt:?}");
}

/// Once the run continues after the restart and ends, its billing gives the cut attempt its own
/// export fact with usage absent, which reads as unknown, never zero, and gives the step's usage
/// to the try that answered it. The step sent again numbers its try after the cut one, so the
/// two tries keep distinct ordinals and facts.
#[tokio::test]
async fn the_cut_attempt_gets_an_export_fact_with_unknown_usage_once_the_run_ends() {
    let original = cut(OnSeal::HandsOver).await;
    let restarted = original
        .restarted(Cutting::new(0, Vec::new(), vec![resent_step()]))
        .await;
    restarted.ended().await;
    assert_eq!(
        restarted.story().await,
        [
            "start r1",
            "step start 1",
            "attempt 1",
            "pause Restart",
            "resumed",
            "step start 1",
            "attempt 1",
            "step end 1",
            "end Completed ",
        ]
    );
    assert_eq!(
        *restarted.provider.first_attempts.lock().unwrap(),
        [1],
        "the step sent again numbers its tries after the cut one"
    );
    let facts = attempt_facts(&restarted);
    assert_eq!(facts.len(), 2, "{facts:?}");
    let (cut, resent) = (&facts[0], &facts[1]);
    assert_eq!(cut.outcome, "sealed_in_flight");
    assert_eq!((cut.step_id, cut.attempt), (1, 0));
    assert_eq!(cut.usage_by_model, None, "unknown, not zero");
    assert!(cut.content_received);
    assert_eq!(cut.response_bytes, 48);
    assert_eq!(resent.outcome, "complete");
    // Who paid is the run's frozen selection, the same for the cut try and the try sent again.
    assert_eq!(
        cut.auth_selection.as_deref(),
        Some("oauth:anthropic:acct-1")
    );
    assert_eq!(cut.auth_selection, resent.auth_selection);
    assert_eq!(
        cut.resolved_credential_id.as_deref(),
        Some("vault-credential-1")
    );
    assert_eq!(cut.resolved_credential_id, resent.resolved_credential_id);
    assert_eq!(cut.account_ref.as_deref(), Some("acct-1"));
    assert_eq!(cut.account_ref, resent.account_ref);
    assert_eq!(
        cut.charge_basis,
        broca_core::ChargeBasis::SubscriptionIncluded
    );
    assert_eq!(cut.charge_basis, resent.charge_basis);
    assert_eq!((resent.step_id, resent.attempt), (1, 1));
    let usage = resent.usage_by_model.as_ref().expect("the step's usage");
    assert_eq!(usage.len(), 1);
    assert_eq!(usage[0].usage.input_tokens, Some(100));
    assert_eq!(usage[0].usage.output_tokens, Some(20));
    assert_ne!(cut.fact_id, resent.fact_id);
    assert_ne!(cut.attempt_id, resent.attempt_id);
    let ordinals: Vec<_> = attempts(&restarted)
        .await
        .into_iter()
        .map(|(_, attempt)| (attempt.attempt, attempt.outcome))
        .collect();
    assert_eq!(
        ordinals,
        [
            (0, "sealed_in_flight".to_owned()),
            (1, "complete".to_owned())
        ]
    );
    if let Some(dir) = std::env::var_os("BROCA_CUT_ATTEMPT_SAMPLE_DIR") {
        write_sample(&restarted, std::path::Path::new(&dir));
    }
    restarted.stop().await;
}

#[tokio::test]
async fn a_restart_cut_on_a_scheduled_fallback_exports_the_fallback_model() {
    use broca_protocol::{FinishReason, ModelHandle, ProviderControl};

    let target = ModelHandle::new("anthropic", "claude-opus-4-8");
    // The source refuses after calling a tool, so the *next* step goes to the fallback
    // without a refusal on that step.
    let mut refused = super::super::super::tests::read_step("refused");
    let Some(NormalizedEvent::Control(ProviderControl::Finished { finish_reason, .. })) =
        refused.last_mut()
    else {
        panic!("the tool step ends with a finish reason");
    };
    *finish_reason = FinishReason::ContentFilter;
    refused.insert(0, completed_attempt());
    let mut provider = Cutting::new(1, partial_reply(), vec![refused]).on_seal(OnSeal::HandsOver);
    provider.first_cut_step = 2;
    provider.inner = provider.inner.with_refusal_fallback(target.clone(), None);
    let original = Rig::new(provider).await;
    original.send_and_hang(request("hello")).await;
    original.stop().await;
    let story = original.story().await;
    assert_eq!(story.last().unwrap(), "pause Restart", "{story:?}");
    assert!(story.contains(&"attempt 2".into()), "{story:?}");

    let mut provider = Cutting::new(0, Vec::new(), vec![resent_step()]);
    provider.inner = provider.inner.with_refusal_fallback(target.clone(), None);
    let restarted = original.restarted(provider).await;
    restarted.ended().await;
    assert_eq!(restarted.status().await["state"], "completed");
    restarted.stop().await;
    let facts = attempt_facts(&restarted);
    let cut = facts
        .iter()
        .find(|fact| fact.outcome == "sealed_in_flight")
        .expect("the scheduled step's cut attempt is exported");
    assert_eq!((cut.step_id, cut.attempt), (2, 0));
    assert_eq!(cut.usage_by_model, None, "no usage was received");
    assert_eq!(
        (cut.provider.as_str(), cut.model.as_str()),
        (target.provider_module_id.as_str(), target.model_id.as_str()),
        "the cut attempt is attributed to the fallback it went to"
    );
}

/// Writes the cut attempt's row of the usage export as the export database stores it: its
/// columns, and its `segment_json` byte for byte in a file of its own.
fn write_sample(rig: &Rig, dir: &std::path::Path) {
    std::fs::create_dir_all(dir).unwrap();
    let db = rusqlite::Connection::open_with_flags(
        rig.dir.join("run-index.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let (export_seq, fact_id, run_id, segment_json): (i64, String, String, String) = db
        .query_row(
            "SELECT export_seq, fact_id, run_id, segment_json FROM export_facts \
             WHERE json_extract(segment_json, '$.outcome') = 'sealed_in_flight'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap();
    let row = serde_json::json!({
        "export_seq": export_seq,
        "fact_id": fact_id,
        "run_id": run_id,
        "segment_json": segment_json,
    });
    let mut bytes = serde_json::to_vec_pretty(&row).unwrap();
    bytes.push(b'\n');
    std::fs::write(dir.join("export-facts-row.json"), bytes).unwrap();
    std::fs::write(dir.join("segment.json"), segment_json).unwrap();
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// A transport that doesn't hand its attempt over within the actor's short wait leaves no
/// attempt record, and the run still pauses for the restart.
#[tokio::test]
async fn a_transport_that_never_hands_over_leaves_no_attempt_and_the_run_still_pauses() {
    let original = cut(OnSeal::NeverHandsOver).await;
    assert_eq!(
        original.story().await,
        ["start r1", "step start 1", "pause Restart"]
    );
    let view = original.view().await;
    let run = view.operations.run.as_ref().unwrap();
    assert_eq!(run.paused, Some(broca_protocol::PauseReason::Restart));
}

/// A caller's cancel while the step's attempt streams is unchanged: the attempt ends `cancelled`
/// on the run's stream, its record precedes the run's `Cancelled` end, and nothing is handed
/// over to the seal.
#[tokio::test]
async fn a_caller_cancel_records_the_attempt_cancelled_as_before() {
    let rig =
        Rig::new(Cutting::new(1, partial_reply(), Vec::new()).on_seal(OnSeal::HandsOver)).await;
    rig.send_and_hang(request("hello")).await;
    rig.registry
        .route_cancel(&rig.key, RunId("r1".into()))
        .await
        .unwrap();
    rig.ended().await;
    assert_eq!(
        rig.story().await,
        ["start r1", "step start 1", "attempt 1", "end Cancelled "]
    );
    let attempts = attempts(&rig).await;
    assert_eq!(attempts.len(), 1, "{attempts:?}");
    assert_eq!(attempts[0].1.outcome, "cancelled");
    rig.stop().await;
}
