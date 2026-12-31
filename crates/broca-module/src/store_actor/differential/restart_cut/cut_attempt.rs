//! A graceful stop while a model attempt streams: the transport hands that attempt over to the
//! run's shutdown seal, and the seal writes it as an `Attempt` record (outcome
//! `sealed_in_flight`) ahead of the restart pause, so the spend of the cut attempt reaches the
//! usage export with the resent step or, if that step never ends, at run end. Written only when `BROCA_CUT_ATTEMPT_SAMPLE_DIR` names a
//! folder: the export fact of the cut attempt, for readers of the export.

use super::*;
use broca_core::billing::attempt::AttemptFact;
use broca_session_store::codec::{Digest, Message};

#[path = "live_attempt_export.rs"]
mod live_attempt_export;

/// The session's `Attempt` records, with the seq each took.
async fn attempts(rig: &Rig) -> Vec<(u64, broca_session_store::record::Attempt)> {
    rig.view()
        .await
        .records_from(0)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(seq, record)| match record {
            Record::Attempt(attempt) => Some((seq, *attempt)),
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

#[tokio::test]
async fn completed_step_attempts_are_exported_before_the_run_ends() {
    let mut step = super::super::super::tests::read_step("a1");
    step.insert(0, completed_attempt());
    let mut provider = Cutting::new(1, partial_reply(), vec![step]).on_seal(OnSeal::HandsOver);
    provider.first_cut_step = 2;
    let original = Rig::with_selection(provider, Some(frozen_selection())).await;
    let lock = broca_store::open_sqlite_writer(
        &original.dir.join("run-index.db"),
        rusqlite::OpenFlags::default(),
    )
    .unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    // The following request must start while SQLite cannot accept an attempt insert.
    original.send_and_hang(request("hello")).await;
    lock.execute_batch("ROLLBACK").unwrap();
    let before = wait_for_attempt_rows(&original, 1).await;
    let first_mid = assistant_mids(&original).await.remove(0);
    assert_eq!(
        attempt_facts(&original)[0].reply_mid.as_deref(),
        Some(first_mid.as_str())
    );
    assert!(original
        .view()
        .await
        .operations
        .run
        .as_ref()
        .is_some_and(|run| run.finished.is_none()));
    assert_eq!(
        original
            .export
            .read_export_page(None, 1_000)
            .unwrap()
            .facts
            .len(),
        1
    );
    // Take the crash image without letting the old actor write a restart pause or run end.
    let restarted = original
        .restart_snapshot(
            Cutting::new(0, Vec::new(), vec![resent_step()]),
            Some(frozen_selection()),
            true,
        )
        .await;
    original.stop().await;
    restarted.recover().await;
    restarted.ended().await;
    let after = export_rows(&restarted);
    assert_eq!(
        after[0], before[0],
        "the original attempt row is retained byte for byte"
    );
    let facts = attempt_facts(&restarted);
    let mids = assistant_mids(&restarted).await;
    assert_eq!(mids.len(), 2);
    assert_eq!(mids[0], first_mid);
    assert_eq!(facts.len(), 2);
    assert_eq!(facts[0].reply_mid.as_deref(), Some(mids[0].as_str()));
    assert_eq!(facts[1].reply_mid.as_deref(), Some(mids[1].as_str()));
    assert_eq!(
        after.len(),
        3,
        "two attempts and the normal segment after crash recovery"
    );
    assert_run_end_bytes(&restarted, &after).await;
    if std::env::var_os("BROCA_MEASURE_STEP_EXPORT").is_some() {
        measure_step_export(&restarted).await;
    }
    restarted.stop().await;
}

async fn assistant_mids(rig: &Rig) -> Vec<String> {
    rig.view()
        .await
        .entries(1, 100)
        .await
        .unwrap()
        .into_iter()
        .filter(|entry| entry.message.role == broca_protocol::Role::Assistant)
        .map(|entry| entry.state.facts.unwrap().mid.clone())
        .collect()
}

#[derive(Debug, PartialEq, Eq, serde::Serialize)]
struct ExportRow {
    export_seq: i64,
    fact_id: String,
    run_id: String,
    segment_json: String,
}

fn readback_db(rig: &Rig) -> rusqlite::Connection {
    rusqlite::Connection::open_with_flags(
        rig.dir.join("run-index.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap()
}

fn export_rows(rig: &Rig) -> Vec<ExportRow> {
    let db = readback_db(rig);
    let mut statement = db.prepare(
        "SELECT export_seq, fact_id, run_id, segment_json FROM export_facts ORDER BY export_seq",
    ).unwrap();
    let rows = statement
        .query_map([], |row| {
            Ok(ExportRow {
                export_seq: row.get(0)?,
                fact_id: row.get(1)?,
                run_id: row.get(2)?,
                segment_json: row.get(3)?,
            })
        })
        .unwrap();
    rows.map(Result::unwrap).collect()
}

async fn wait_for_attempt_rows(rig: &Rig, count: usize) -> Vec<ExportRow> {
    broca_test_support::wait_until(
        "attempt rows without segments during an active run",
        || async {
            let rows = export_rows(rig);
            if rows.len() == count
                && rows
                    .iter()
                    .all(|row| row.segment_json.starts_with("{\"kind\":\"model_attempt\""))
            {
                Ok(rows)
            } else {
                Err(format!("exported rows: {rows:?}"))
            }
        },
    )
    .await
}

async fn assert_run_end_bytes(rig: &Rig, stored: &[ExportRow]) {
    use broca_session_loop::parts::{DeploymentParts, SetupSource};
    use broca_session_store::{backend::LocalBackend, setup::SetupKey};
    let parts = DeploymentParts::stored(Arc::new(SetupSource {
        backend: LocalBackend::for_state_root(
            rig.dir.join(broca_records::SESSION_STORAGE_DIR),
            &rig.dir,
        ),
        key: SetupKey::plain(),
    }));
    let view = rig.view().await;
    let (records, attempts) = broca_session_loop::billing::run_billing_inputs::<LocalBackend>(
        &view, "r1", &rig.key, &parts,
    )
    .await
    .unwrap();
    let facts = broca_core::billing::attempt::compute_attempt_facts(
        &records,
        &RunId("r1".into()),
        &attempts,
        rig.export.source_instance_id(),
    );
    assert_eq!(facts.orphan_step, None);
    assert_eq!(stored.len(), facts.attempts.len() + facts.segments.len());
    for (id, json) in facts
        .attempts
        .iter()
        .map(|fact| (&fact.fact_id, serde_json::to_string(fact)))
        .chain(
            facts
                .segments
                .iter()
                .map(|fact| (&fact.fact_id, serde_json::to_string(fact))),
        )
    {
        let row = stored
            .iter()
            .find(|row| &row.fact_id == id)
            .expect("derived fact was stored");
        assert_eq!(row.segment_json, json.unwrap(), "stored bytes for {id}");
    }
}

async fn expect_cut_step_in_flight(rig: &Rig, phase: &str) {
    tokio::select! {
        () = rig.provider.hung() => {},
        () = rig.ended() => panic!("{phase}: run ended before the cut: {:?}, status: {}", rig.story().await, rig.status().await),
    }
}

#[tokio::test]
async fn midrun_export_matches_run_end_for_a_refrozen_retried_fallback_run() {
    use super::super::super::tests::{read_step, text_step};
    use broca_protocol::{FinishReason, ModelHandle, ProviderControl};

    let target = ModelHandle::new("anthropic", "synthetic-fallback-model");
    let tool_step = |id: &str| {
        let mut events = read_step(id);
        let NormalizedEvent::Control(ProviderControl::AssistantMessage { message }) =
            &mut events[0]
        else {
            panic!("the scripted step sends a message");
        };
        let broca_protocol::content::ContentBlock::ToolCall(call) = &mut message.content[0] else {
            panic!("the scripted step calls a tool");
        };
        call.tool_call_id = broca_protocol::ToolCallId(id.into());
        call.input = serde_json::json!({"synthetic": id}).into();
        events
    };
    let mut first = tool_step("synthetic-tool-one");
    let mut failed = completed_attempt();
    if let NormalizedEvent::Control(ProviderControl::AttemptFinished { attempt }) = &mut failed {
        attempt.outcome = broca_protocol::AttemptOutcome::HttpError;
        attempt.http_status = Some(503);
    }
    let mut retried = completed_attempt();
    if let NormalizedEvent::Control(ProviderControl::AttemptFinished { attempt }) = &mut retried {
        attempt.attempt = 1;
    }
    first.splice(0..0, [failed, retried]);
    let mut provider = Cutting::new(1, partial_reply(), vec![first]).on_seal(OnSeal::HandsOver);
    provider.first_cut_step = 2;
    provider.inner = provider.inner.with_refusal_fallback(target.clone(), None);
    let original = Rig::at(
        scratch_dir(),
        BindIdentity::new(
            "/synthetic/project",
            "synthetic-harness",
            "synthetic-session",
        ),
        provider,
        Some(frozen_selection()),
    )
    .await;
    let mut request = request("synthetic request");
    request.stop_when.clear();
    let reply = original.send(request).await;
    assert!(matches!(reply, SendOutcome::Active { .. }), "{reply:?}");
    expect_cut_step_in_flight(&original, "initial run").await;
    let before = wait_for_attempt_rows(&original, 2).await;
    original.stop().await;
    assert_eq!(
        export_rows(&original),
        before,
        "a restart seal alone does not export its attempt"
    );

    let mut refused = text_step("synthetic-refusal", "synthetic refusal");
    let Some(NormalizedEvent::Control(ProviderControl::Finished { finish_reason, .. })) =
        refused.last_mut()
    else {
        panic!("a model step reports a finish reason");
    };
    *finish_reason = FinishReason::ContentFilter;
    refused.insert(0, completed_attempt());
    let mut fallback = tool_step("synthetic-tool-two");
    fallback.insert(0, completed_attempt());
    let mut third = tool_step("synthetic-tool-three");
    third.insert(0, completed_attempt());
    let mut provider =
        Cutting::new(1, partial_reply(), vec![refused, fallback, third]).on_seal(OnSeal::HandsOver);
    provider.first_cut_step = 4;
    provider.inner = provider.inner.with_refusal_fallback(target.clone(), None);
    let mut moved = frozen_selection();
    moved.account_ref = Some("synthetic-account-two".into());
    moved.resolved_credential_id = Some("synthetic-credential-two".into());
    let restarted = original.restart_snapshot(provider, Some(moved), true).await;
    restarted.recover().await;
    expect_cut_step_in_flight(&restarted, "resumed run").await;
    let during = wait_for_attempt_rows(&restarted, 6).await;
    assert_eq!(during[..2], before);
    let attempts = attempt_facts(&restarted);
    assert_eq!(
        attempts.iter().map(|a| a.step_id).collect::<Vec<_>>(),
        [1, 1, 2, 2, 2, 3]
    );
    assert_eq!(attempts[0].outcome, "http_error");
    assert_eq!(attempts[2].outcome, "sealed_in_flight");
    assert!(
        attempts[3].usage_by_model.is_some(),
        "the refused send has its own usage"
    );
    assert_eq!(attempts[4].model, target.model_id);
    assert_eq!(
        attempts[4].account_ref.as_deref(),
        Some("synthetic-account-two")
    );
    restarted
        .registry
        .route_cancel(&restarted.key, RunId("r1".into()))
        .await
        .unwrap();
    restarted.ended().await;
    let after = export_rows(&restarted);
    assert_eq!(after[..during.len()], during);
    assert_run_end_bytes(&restarted, &after).await;
    assert!(
        after[during.len()..]
            .iter()
            .filter(|row| row.segment_json.contains("\"usage_in_attempts\":true"))
            .count()
            >= 2
    );
    if std::env::var_os("BROCA_MEASURE_STEP_EXPORT").is_some() {
        measure_step_export(&restarted).await;
    }
    if let Some(dir) = std::env::var_os("BROCA_MIDRUN_ATTEMPT_SAMPLE_DIR") {
        let dir = std::path::Path::new(&dir);
        std::fs::create_dir_all(dir).unwrap();
        let rows: String = after
            .iter()
            .map(|row| serde_json::to_string(row).unwrap() + "\n")
            .collect();
        std::fs::write(dir.join("export-facts.jsonl"), rows).unwrap();
    }
    restarted.stop().await;
}

async fn measure_step_export(rig: &Rig) {
    use broca_core::ExportIndex as _;
    let records = rig
        .view()
        .await
        .records_from(0)
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .skip_while(|record| !matches!(record, Record::Attempt(_)))
        .take_while(|record| !matches!(record, Record::StepEnd(_)))
        .chain(
            rig.view()
                .await
                .records_from(0)
                .await
                .unwrap()
                .into_iter()
                .find_map(|(_, record)| matches!(record, Record::StepEnd(_)).then_some(record)),
        )
        .collect::<Vec<_>>();
    let (enqueue_p50_ns, enqueue_p90_ns) =
        crate::store_billing::step_export::measure_enqueue(&records);
    let store = broca_store::SqliteStore::open(rig.dir.join("measurement-index.db")).unwrap();
    let mut facts = attempt_facts(rig)
        .into_iter()
        .filter(|fact| fact.step_id == 1)
        .collect::<Vec<_>>();
    let mut commits = Vec::new();
    for step in 0..400 {
        for (index, fact) in facts.iter_mut().enumerate() {
            fact.fact_id = format!("synthetic-probe-{step:05}-{index}");
        }
        let start = std::time::Instant::now();
        store.emit_step_attempts(&facts).unwrap();
        commits.push(start.elapsed().as_micros());
    }
    commits.sort_unstable();
    println!("early export per step: enqueue p50 {enqueue_p50_ns} ns, p90 {enqueue_p90_ns} ns (2000 samples); SQLite commit p50 {} µs, p90 {} µs (400 batches, {} rows per batch)", commits[200], commits[360], facts.len());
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
        stopped_usage: None,
        estimated: Vec::new(),
        stopped_after_start: None,
        prepaid_refusal: None,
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
    // Neither try records a charge basis: the spending tracker values new usage.
    assert_eq!(
        (
            cut.charge_basis,
            cut.charge_basis_mapping_version,
            cut.charge_basis_overrides.as_deref()
        ),
        (None, None, None)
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
    let db = readback_db(rig);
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
/// attempt record, and the run still pauses for the restart. The resume entry before the pause
/// says that the step may have sent its request, as after a crash.
#[tokio::test]
async fn a_transport_that_never_hands_over_leaves_no_attempt_and_the_run_still_pauses() {
    let original = cut(OnSeal::NeverHandsOver).await;
    assert_eq!(
        original.story().await,
        ["start r1", "step start 1", "resumed", "pause Restart"]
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
