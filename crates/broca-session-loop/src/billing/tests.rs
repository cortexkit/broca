use broca_core::billing::{BillingEvent, BillingRecord};
use broca_protocol::BindIdentity;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::{Billed, Record, RestoreBoundary};
use broca_session_store::session::Session;
use futures::executor::block_on;

use super::{billing_records, run_records};
use crate::parts::MemoryParts;

mod first_step_grant;

/// A stored history: its records and setup parts, as the converter that moved sessions from the
/// old storage wrote them. In `log`, run `r1` ends and is warmed twice, once after `r2`
/// started; `r2` pauses, then continues to its end; `r3` pauses and never ends. Every run
/// starts on model `p/m` with the input "hi", and each step answers "ok" with 3 input tokens.
/// `cache-write-split` is `log` whose first step reports 30 cache-write tokens, split 10
/// five-minute and 20 one-hour, served on the priority tier.
struct Stored {
    records: Vec<broca_session_store::record::Record>,
    parts: std::collections::BTreeMap<broca_session_store::codec::Digest, Vec<u8>>,
}

fn stored(name: &str) -> Stored {
    let text = match name {
        "log" => include_str!("fixtures/log.json"),
        "cache-write-split" => include_str!("fixtures/cache-write-split.json"),
        other => panic!("no stored history {other}"),
    };
    let fixture: serde_json::Value = serde_json::from_str(text).unwrap();
    let bytes = |value: &serde_json::Value| -> Vec<u8> {
        let text = value.as_str().unwrap();
        (0..text.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&text[at..at + 2], 16).unwrap())
            .collect()
    };
    Stored {
        records: fixture["records"]
            .as_array()
            .unwrap()
            .iter()
            .map(|record| {
                let kind = u32::try_from(record["kind"].as_u64().unwrap()).unwrap();
                broca_session_store::record::Record::decode(kind, &bytes(&record["body"])).unwrap()
            })
            .collect(),
        parts: fixture["parts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|part| {
                let digest: [u8; 32] = bytes(&part[0]).try_into().unwrap();
                (broca_session_store::codec::Digest(digest), bytes(&part[1]))
            })
            .collect(),
    }
}

/// The session `log` is stored as, and its setup parts.
async fn session(backend: &MemoryBackend) -> (Session<&MemoryBackend>, MemoryParts) {
    let converted = stored("log");
    let triple = SessionTriple {
        project_root: "/project".into(),
        harness: "runner".into(),
        session: "s".into(),
    };
    let mut session = Session::create(
        backend,
        SessionAddr("feed".into()),
        triple,
        &DeploymentKey::new(1, &[1; 32]),
        false,
    )
    .await
    .unwrap();
    session.append(&converted.records, true).await.unwrap();
    let parts = MemoryParts {
        parts: converted.parts,
    };
    (session, parts)
}

fn bind() -> BindIdentity {
    BindIdentity::new("/project", "runner", "s")
}

#[test]
fn late_warm_billing_stops_at_the_newest_bill_or_restore() {
    let example = stored("log")
        .records
        .into_iter()
        .find_map(|record| match record {
            Record::Warmed(warm) => Some(warm),
            _ => None,
        })
        .unwrap();
    let warm = |run_id: &str| {
        let mut warm = example.clone();
        warm.run_id = run_id.into();
        Record::Warmed(warm)
    };
    let billed = |run_id: &str| {
        Record::Billed(Billed {
            run_id: run_id.into(),
        })
    };
    let operations = Default::default();
    let assert_late = |records: &[(u64, Record)], expected: &[&str]| {
        assert_eq!(
            super::late_warmed_runs(records, &operations),
            expected.iter().map(|id| (*id).to_owned()).collect()
        );
    };
    let records = [
        (1, billed("before")),
        (2, warm("before")),
        (3, Record::RestoreBoundary(RestoreBoundary { at_ms: 10 })),
        (4, warm("after")),
        (5, billed("after")),
        (6, warm("latest")),
    ];
    assert_late(&records[..2], &["before"]);
    assert_late(&records[..4], &["after"]);
    assert_late(&records, &["latest"]);
}

#[test]
fn a_refresh_can_name_its_original_payer_without_relabelling_old_records() {
    use broca_core::billing::compute_segments_for_run;
    use serde_json::json;
    let history = stored("log");
    let mut records: Vec<_> = (1u64..).zip(history.records).collect();
    let parts = MemoryParts {
        parts: history.parts,
    };
    for (_, row) in &mut records {
        if let Record::RunStart(start) = row {
            start.auth_selection =
                Some(json!({"credential_id": "current", "account_ref": "later"}));
        }
    }
    let project = |records: &[(u64, Record)]| {
        let rows = billing_records(records, "r1", &bind(), &parts).unwrap();
        compute_segments_for_run(&rows, &broca_protocol::RunId("r1".into()), "source")
    };
    let mut expected = project(&records);
    assert_eq!(expected.iter().filter(|row| row.warm).count(), 2);
    let changed = expected.iter_mut().rfind(|row| row.warm).unwrap();
    assert_eq!(changed.auth_selection.as_deref(), Some("current"));
    changed.auth_selection = Some("original".into());
    changed.account_ref = None;
    changed.resolved_credential_id = Some("original-key".into());
    changed.account_decision = Some("routed".into());
    changed.vault_request = Some(
        serde_json::from_value(json!({"min_ttl_ms": 600000, "force_refresh": false})).unwrap(),
    );
    let seq = changed.segment_ordinal;
    let (_, Record::Warmed(warm)) = records.iter_mut().find(|(n, _)| *n == seq).unwrap() else {
        panic!("expected a refresh")
    };
    let mut billing = warm
        .billing
        .as_ref()
        .map_or_else(|| json!({}), |value| value.parse());
    billing["source_payer"] = json!({
        "credential_id": "original", "account_ref": null, "resolved_credential_id": "original-key",
        "account_decision": "routed", "vault_request": {"min_ttl_ms": 600000, "force_refresh": false}
    });
    warm.billing = Some(billing.into());
    assert_eq!(project(&records), expected);
}

#[test]
fn stored_cache_write_lifetimes_reach_the_shared_billing_builder() {
    block_on(async {
        let converted = stored("cache-write-split");
        let backend = MemoryBackend::default();
        let mut session = Session::create(
            &backend,
            SessionAddr("cache-write-split".into()),
            SessionTriple {
                project_root: "/project".into(),
                harness: "runner".into(),
                session: "s".into(),
            },
            &DeploymentKey::new(1, &[1; 32]),
            false,
        )
        .await
        .unwrap();
        session.append(&converted.records, true).await.unwrap();
        let parts = MemoryParts {
            parts: converted.parts,
        };
        let rebuilt = run_records(&session, "r1", &bind(), &parts).await.unwrap();
        let usage = rebuilt
            .iter()
            .find_map(|framed| match &framed.event {
                BillingEvent::StepFinished { usage, .. } => Some(usage),
                _ => None,
            })
            .unwrap();
        assert_eq!(usage.cache_write_tokens, Some(30));
        assert_eq!(usage.cache_write_5m_tokens, Some(10));
        assert_eq!(usage.cache_write_1h_tokens, Some(20));
        let facts = broca_core::billing::compute_segments_for_run(
            &rebuilt,
            &broca_protocol::RunId("r1".into()),
            "synthetic-source",
        );
        let mut without_splits = rebuilt.clone();
        for framed in &mut without_splits {
            if let BillingEvent::StepFinished { usage, .. } = &mut framed.event {
                usage.cache_write_5m_tokens = None;
                usage.cache_write_1h_tokens = None;
            }
        }
        let old_facts = broca_core::billing::compute_segments_for_run(
            &without_splits,
            &broca_protocol::RunId("r1".into()),
            "synthetic-source",
        );
        for (fact, old) in facts.iter().zip(&old_facts) {
            assert_eq!(fact.fact_id, old.fact_id);
        }
        assert_eq!(facts[0].usage.cache_write_tokens, Some(30));
        assert_eq!(facts[0].usage.cache_write_5m_tokens, Some(10));
        assert_eq!(facts[0].usage.cache_write_1h_tokens, Some(20));
        assert_eq!(
            facts[0].usage_by_service_tier.as_ref().unwrap()["priority"],
            facts[0].usage
        );
        let mut comparable = facts.clone();
        for fact in &mut comparable {
            fact.usage.cache_write_5m_tokens = None;
            fact.usage.cache_write_1h_tokens = None;
            if let Some(tiers) = &mut fact.usage_by_service_tier {
                for usage in tiers.values_mut() {
                    usage.cache_write_5m_tokens = None;
                    usage.cache_write_1h_tokens = None;
                }
            }
        }
        assert_eq!(
            serde_json::to_vec(&comparable).unwrap(),
            serde_json::to_vec(&old_facts).unwrap()
        );
    });
}

/// Each fed record's kind, and the run it names when it names one.
fn kinds(records: &[BillingRecord]) -> Vec<String> {
    records
        .iter()
        .map(|record| match &record.event {
            BillingEvent::RunStarted { run_id, .. } => format!("run_started {}", run_id.0),
            BillingEvent::ConfigRefrozen { .. } => "config_refrozen".into(),
            BillingEvent::AuthRefrozen { .. } => "auth_refrozen".into(),
            BillingEvent::ModelSettings { .. } => "model_settings".into(),
            BillingEvent::StepFinished { .. } => "step_finished".into(),
            BillingEvent::StepRefused { .. } => "step_refused".into(),
            BillingEvent::StoppedAttempt { .. } => "stopped_attempt".into(),
            BillingEvent::RunFinished { .. } => "run_finished".into(),
            BillingEvent::RunPaused { .. } => "run_paused".into(),
            BillingEvent::Warmed { run_id, .. } => format!("warmed {}", run_id.0),
        })
        .collect()
}

/// For `run`, billing feeds only what that run reads, never the whole history.
fn fed(run: &str) -> Vec<String> {
    block_on(async {
        let backend = MemoryBackend::default();
        let (session, parts) = session(&backend).await;
        kinds(&run_records(&session, run, &bind(), &parts).await.unwrap())
    })
}

#[test]
fn an_ended_run_is_fed_its_own_records_and_its_later_warms() {
    assert_eq!(
        fed("r1"),
        [
            "run_started r1",
            "step_finished",
            "run_finished",
            "warmed r1",
            "warmed r1",
        ]
    );
}

/// A pause doesn't end a run: what follows it until its end is fed too.
#[test]
fn a_paused_run_is_fed_through_its_end() {
    assert_eq!(
        fed("r2"),
        [
            "run_started r2",
            "step_finished",
            "run_paused",
            "step_finished",
            "run_finished",
        ]
    );
}

/// No record before a run's start and no other run's warm is fed; a run that never ended is fed
/// through the end of the records.
#[test]
fn a_later_run_is_fed_nothing_from_before_it() {
    assert_eq!(fed("r3"), ["run_started r3", "step_finished", "run_paused"]);
}

/// If another run starts before a run ends, that run is fed the later start to close its last
/// segment and no other records from the later run except warms naming the earlier run.
#[test]
fn an_unended_run_is_fed_the_start_that_closes_it() {
    block_on(async {
        let backend = MemoryBackend::default();
        let (session, parts) = session(&backend).await;
        let records: Vec<_> = session
            .records_from(1)
            .await
            .unwrap()
            .into_iter()
            .filter(|(_, record)| !matches!(record, Record::RunEnd(end) if end.run_id == "r1"))
            .collect();
        assert_eq!(
            kinds(&billing_records(&records, "r1", &bind(), &parts).unwrap()),
            [
                "run_started r1",
                "step_finished",
                "warmed r1",
                "run_started r2",
                "warmed r1",
            ]
        );
    });
}

/// A turn that ends before its first request, as after a no on its spending card, names no usage.
/// It is billed as a run that sent nothing, so that it isn't owed for ever. An end that names none
/// although a step ended is still refused.
#[test]
fn a_run_that_ended_before_any_step_is_billed_without_a_total() {
    block_on(async {
        let backend = MemoryBackend::default();
        let (session, parts) = session(&backend).await;
        let mut records = session.records_from(1).await.unwrap();
        for (_, record) in &mut records {
            if let Record::RunEnd(end) = record {
                end.usage = None;
            }
        }
        let error = billing_records(&records, "r1", &bind(), &parts).unwrap_err();
        assert!(error.contains("records no usage"), "{error}");

        records.retain(|(_, record)| match record {
            Record::RunStart(start) => start.run_id == "r1",
            Record::RunEnd(end) => end.run_id == "r1",
            _ => false,
        });
        let billed = billing_records(&records, "r1", &bind(), &parts).unwrap();
        assert_eq!(kinds(&billed), ["run_started r1", "run_finished"]);
        let segments = broca_core::billing::compute_segments_for_run(
            &billed,
            &broca_protocol::RunId("r1".into()),
            "this-computer",
        );
        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].usage, broca_protocol::Usage::default());
    });
}

/// The history of [`session`] had a power cut damaged it while `r1` was in its second step: the
/// repair ended the run without a total, and what `lost` names is gone.
async fn repaired(
    backend: &MemoryBackend,
    lost: impl Fn(&Record) -> bool,
) -> (Vec<(u64, Record)>, MemoryParts) {
    use broca_protocol::RunFinishReason;
    use broca_session_store::record::{StepStart, STORAGE_DAMAGE};
    let (session, parts) = session(backend).await;
    let mut records = Vec::new();
    for (seq, mut record) in session.records_from(1).await.unwrap() {
        let seq = seq * 10;
        if lost(&record) {
            continue;
        }
        if let Record::RunEnd(end) = &mut record {
            if end.run_id == "r1" {
                let second = Record::StepStart(StepStart {
                    answer_check: None,
                    run_id: "r1".into(),
                    step_id: 2,
                    mid: None,
                    started_at_ms: None,
                    account_ref: None,
                    steers: Vec::new(),
                });
                records.push((seq - 1, second));
                end.usage = None;
                end.reason = RunFinishReason::Interrupted;
                end.interrupt_reason = Some(STORAGE_DAMAGE.into());
            }
        }
        records.push((seq, record));
    }
    (records, parts)
}

/// What a repaired run was measured at is billed, whether the damage took nothing of its first
/// step, that step's message or its end. Its second step was sent and never answered, which an
/// attempt without usage says.
#[test]
fn a_run_a_repair_ended_is_billed_for_what_was_measured() {
    type Lost = fn(&Record) -> bool;
    let cases: [(&str, Lost); 3] = [
        ("nothing", |_| false),
        (
            "message",
            |record| matches!(record, Record::Assistant(answer) if answer.run_id == "r1"),
        ),
        (
            "end",
            |record| matches!(record, Record::StepEnd(end) if end.run_id == "r1"),
        ),
    ];
    block_on(async {
        for (name, lost) in cases {
            let backend = MemoryBackend::default();
            let (records, parts) = repaired(&backend, lost).await;
            let billed = billing_records(&records, "r1", &bind(), &parts).unwrap();
            assert_eq!(
                kinds(&billed)[..3],
                ["run_started r1", "step_finished", "run_finished"],
                "{name}"
            );
            let BillingEvent::StepFinished { usage, .. } = &billed[1].event else {
                unreachable!("just checked");
            };
            assert_eq!(usage.input_tokens, Some(3), "{name}");
            let evidence = super::attempt_evidence(&records, "r1");
            let last = evidence.last().unwrap();
            assert_eq!(
                (last.step_id, last.outcome.as_str(), last.stopped_usage),
                (2, "unknown", None),
                "{name}"
            );
            let steps: Vec<u64> = evidence.iter().map(|attempt| attempt.step_id).collect();
            assert!(steps.is_sorted(), "{name}: {steps:?}");
        }
    });
}

#[test]
fn a_repaired_attempt_does_not_inherit_the_frozen_credit_estimate() {
    block_on(async {
        let backend = MemoryBackend::default();
        let (mut records, parts) = repaired(&backend, |_| false).await;
        for (_, record) in &mut records {
            if let Record::RunStart(start) = record {
                if start.run_id == "r1" {
                    start.auth_selection = Some(serde_json::json!({
                        "credential_id": "synthetic-credential",
                        "account_decision": {"path": "routed", "paid_credits": true},
                    }));
                }
            }
        }
        let billed = billing_records(&records, "r1", &bind(), &parts).unwrap();
        let evidence = super::attempt_evidence(&records, "r1");
        let facts = broca_core::billing::attempt::compute_attempt_facts(
            &billed,
            &broca_protocol::RunId("r1".into()),
            &evidence,
            "synthetic-source",
        );
        let recovered = facts
            .attempts
            .iter()
            .find(|attempt| attempt.step_id == 2)
            .unwrap();
        assert_eq!(recovered.outcome, "unknown");
        assert_eq!(
            recovered.auth_selection.as_deref(),
            Some("synthetic-credential")
        );
        assert_eq!(recovered.usage_by_model, None);
        let payload = serde_json::to_value(recovered).unwrap();
        assert!(payload.get("paid_credits").is_none());
        assert!(payload.get("provider_paid_credits").is_none());
    });
}

/// Stores the first `through` records of [`session`], of which a power cut damaged the one at
/// `damaged`, the first that no sync confirms. Returns the session as its repair left it.
async fn cut_at(
    backend: &MemoryBackend,
    damaged: usize,
    through: usize,
) -> (Session<&MemoryBackend>, MemoryParts) {
    use broca_session_store::backend::SessionBackend as _;
    use broca_session_store::session::Recovery;
    let converted = stored("log");
    let triple = SessionTriple {
        project_root: "/project".into(),
        harness: "runner".into(),
        session: "s".into(),
    };
    let (addr, key) = (SessionAddr("feed".into()), DeploymentKey::new(1, &[1; 32]));
    let mut session = Session::create(backend, addr.clone(), triple.clone(), &key, false)
        .await
        .unwrap();
    let records = &converted.records;
    session.append(&records[..damaged], true).await.unwrap();
    let (log, at) = session.open_log();
    session
        .append(&records[damaged..through], false)
        .await
        .unwrap();
    let end = session.open_log().1;
    drop(session);
    let mut bytes = backend.read_log(&addr, &log, 0..end).await.unwrap();
    bytes[at as usize + 60] ^= 0x40;
    backend.set_log(&addr, &log, bytes);
    let repaired = Session::recover(backend, addr.clone(), &triple, &key, 1_000).await;
    assert!(matches!(repaired, Ok(Recovery::Recovered(_))));
    let session = Session::load(backend, addr, &triple, &key).await.unwrap();
    let parts = MemoryParts {
        parts: converted.parts,
    };
    (session, parts)
}

/// The damage takes a step's message, and the step's end and the run's own are kept. The repair
/// writes no second end, and the run is still billed, once, for what the step was measured at.
#[test]
fn a_run_that_lost_a_message_before_its_own_end_is_billed_for_what_was_measured() {
    block_on(async {
        let backend = MemoryBackend::default();
        let (session, parts) = cut_at(&backend, 5, 9).await;
        let records = super::session_records(&session, "r1").await.unwrap();
        let ends = records.iter().filter_map(|(_, record)| match record {
            Record::RunEnd(end) => Some(end.by_repair()),
            _ => None,
        });
        assert_eq!(ends.collect::<Vec<_>>(), [false], "only the run's own end");
        assert!(!records
            .iter()
            .any(|(_, record)| matches!(record, Record::Assistant(_))));

        let billed = billing_records(&records, "r1", &bind(), &parts).unwrap();
        assert_eq!(
            kinds(&billed),
            ["run_started r1", "step_finished", "run_finished"]
        );
        let facts = broca_core::billing::compute_segments_for_run(
            &billed,
            &broca_protocol::RunId("r1".into()),
            "source",
        );
        assert_eq!(facts.len(), 1);
        assert_eq!(facts[0].usage.input_tokens, Some(3));
        // Its request's record could have been where the message was.
        let evidence = super::attempt_evidence(&records, "r1");
        let evidence: Vec<_> = evidence
            .iter()
            .map(|attempt| (attempt.step_id, attempt.outcome.as_str()))
            .collect();
        assert_eq!(evidence, [(1, "complete")]);
    });
}

/// The damage takes the message of the run after `r1`, whose own records are all kept, though the
/// repair counts the transcript as lost from the last message it kept, which is of `r1`. That run
/// is billed as if there had been no damage.
#[test]
fn a_run_that_lost_nothing_is_billed_as_before_the_repair() {
    block_on(async {
        let backend = MemoryBackend::default();
        let (session, parts) = cut_at(&backend, 12, 14).await;
        let records = super::session_records(&session, "r1").await.unwrap();
        let ended = records.iter().find_map(|(seq, record)| match record {
            Record::RunEnd(end) if end.run_id == "r1" => Some(*seq),
            _ => None,
        });
        let cut = records.iter().find_map(|(_, record)| match record {
            Record::RecoveryCut(cut) => Some(cut.removed_from),
            _ => None,
        });
        assert!(cut.unwrap() <= ended.unwrap(), "{cut:?}, {ended:?}");
        let billed = billing_records(&records, "r1", &bind(), &parts).unwrap();
        assert_eq!(
            kinds(&billed),
            [
                "run_started r1",
                "step_finished",
                "run_finished",
                "warmed r1"
            ]
        );
        assert!(super::attempt_evidence(&records, "r1").is_empty());
    });
}

/// An older repair could end an earlier run once more, while a later run was the latest. That end
/// is no end of the later run, which is billed by its own.
#[test]
fn another_runs_end_does_not_end_a_run() {
    let expected = fed("r2");
    block_on(async {
        let backend = MemoryBackend::default();
        let (session, parts) = session(&backend).await;
        let mut records = session.records_from(1).await.unwrap();
        let at = records
            .iter()
            .position(|(_, record)| matches!(record, Record::StepEnd(end) if end.run_id == "r2"))
            .unwrap();
        let mut end = records
            .iter()
            .find_map(|(_, record)| match record {
                Record::RunEnd(end) if end.run_id == "r1" => Some(end.clone()),
                _ => None,
            })
            .unwrap();
        end.usage = None;
        end.interrupt_reason = Some(broca_session_store::record::STORAGE_DAMAGE.into());
        records.insert(at + 1, (records[at].0, Record::RunEnd(end)));
        let billed = billing_records(&records, "r2", &bind(), &parts).unwrap();
        assert_eq!(kinds(&billed), expected);
    });
}

const MARKED_RUN: &str = "r1";
const MARKED_ID: &str = "r1:0123456789abcdef";
const MARKED_SUBMISSION: &str = "sub-r1";

#[test]
fn billing_projection_refuses_an_invalid_queued_placement() {
    let fixture = stored("log");
    let mut start = fixture
        .records
        .into_iter()
        .find_map(|record| match record {
            Record::RunStart(start) if start.run_id == MARKED_RUN => Some(start),
            _ => None,
        })
        .unwrap();
    start.run_choices.as_mut().unwrap()["record"] =
        serde_json::json!({"queued_placement_id": null});
    let parts = MemoryParts {
        parts: fixture.parts,
    };
    let error =
        billing_records(&[(1, Record::RunStart(start))], MARKED_RUN, &bind(), &parts).unwrap_err();
    assert!(
        error.contains("RunStart.run_choices.record.queued_placement_id"),
        "{error}"
    );
}

/// A send that can wait for an account, with a saved admission id distinct from the run id.
fn saved_question() -> (Vec<Record>, serde_json::Value) {
    use broca_session_store::codec::{Raw, Value as _};
    use broca_session_store::record::{AccountQuestion, QueuedAdmission, QueuedSend};
    use serde_json::json;

    let mut saved: serde_json::Value = serde_json::from_str(include_str!(
        "../../../broca-session-store/src/record/account_question/account_question.golden.json"
    ))
    .unwrap();
    saved["provider"] = json!("catalog-provider");
    saved["model"] = json!("catalog-model");
    saved["admission"]["params"]["admission_id"] = json!(MARKED_ID);
    saved["admission"]["params"]
        .as_object_mut()
        .unwrap()
        .remove("card");
    saved["admission"]["params"]["service_tier"] = json!("fast");
    saved.as_object_mut().unwrap().remove("scope");
    let question = AccountQuestion::read(Raw::Len(saved.to_string().as_bytes())).unwrap();
    (
        vec![
            Record::QueuedSend(QueuedSend {
                wait_for_account: Some(true),
                media: Vec::new(),
                named_speaker: None,
                kept_notice: None,
                message_marks: None,
                submission_id: MARKED_SUBMISSION.into(),
                replaces_send_id: None,
                refuse_spend_limit: None,
                send_id: Some("fixture-send".into()),
                input: Vec::new(),
                setup: Vec::new(),
                written_at_ms: None,
                ts_ms: Some(40),
                request: None,
                receipt: None,
                delivery: None,
            }),
            Record::QueuedAdmission(QueuedAdmission {
                submission_id: MARKED_SUBMISSION.into(),
                previous_id: None,
                question: Box::new(question),
            }),
        ],
        saved,
    )
}

fn marked_pause(admission: &serde_json::Value) -> Record {
    use broca_protocol::spend_budget::{Period, Scope, SpendLimit};
    use broca_protocol::{PauseReason, SpendLimitReached};
    use broca_session_store::codec::{Raw, Value as _};
    use broca_session_store::record::{
        Pause, RoutingAdmission, SpendLimitPause, SpendLimitQuestion,
    };

    Record::Pause(Pause {
        run_id: MARKED_RUN.into(),
        reason: PauseReason::SpendLimit,
        ts_ms: Some(100),
        error: None,
        account_limit: None,
        spend_limit: Some(Box::new(SpendLimitPause {
            detail: SpendLimitReached::new(SpendLimit::new(Scope::Overall, Period::Day, 20, 21, 5)),
            request_id: MARKED_ID.into(),
            question: SpendLimitQuestion::RoutingAdmission,
        })),
        unsettled: None,
        routing_admission: Some(Box::new(
            RoutingAdmission::read(Raw::Len(admission.to_string().as_bytes())).unwrap(),
        )),
    })
}

fn refreeze_for_billing(account: &str, at: u64, admission: Option<&str>) -> Record {
    use broca_session_store::record::AuthRefrozen;
    use serde_json::json;

    let mut auth_selection = json!({
        "credential_id": format!("apikey:{account}"), "account_ref": account,
        "auth_method": "apikey",
    });
    if let Some(admission) = admission {
        auth_selection["account_decision"] = json!({
            "path": "routed", "decision_id": "fixture-decision", "admission_id": admission,
        });
    }
    Record::AuthRefrozen(AuthRefrozen {
        replaces: None,
        run_id: MARKED_RUN.into(),
        ts_ms: Some(at),
        auth_selection,
    })
}

fn paid_attempt() -> Record {
    use broca_session_store::codec::Digest;
    use broca_session_store::record::Attempt;

    Record::Attempt(Box::new(Attempt {
        run_id: MARKED_RUN.into(),
        step_id: 1,
        attempt: 1,
        attempt_id: Some("fixture-attempt".into()),
        outcome: "complete".into(),
        http_status: Some(200),
        request_body_len: 1,
        request_body_sha256: Digest([1; 32]),
        response_body_len: 2,
        response_body_sha256: Digest([2; 32]),
        ts_ms: 110,
        sent_at_ms: Some(108),
        first_content_at_ms: Some(109),
        last_content_at_ms: Some(109),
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
        prepaid_refusal: None,
    }))
}

#[test]
fn paid_facts_keep_the_queued_placement_through_refreezes_and_cold_export() {
    paid_facts_live_and_reopened(false);
}

#[test]
fn paid_facts_after_replacement_match_live_export_byte_for_byte_after_reopen() {
    paid_facts_live_and_reopened(true);
}

fn paid_facts_live_and_reopened(replaces_placement: bool) {
    use broca_core::billing::attempt::{compute_attempt_facts, StepAttemptBilling};
    use broca_protocol::RunId;
    use broca_session_store::record::{AuthReplaced, PartKind, Resumed};
    use broca_session_store::setup::SetupStore;
    use serde_json::{json, to_value, to_vec};

    block_on(async {
        for seal in [false, true] {
            let backend = MemoryBackend::default();
            let mut fixture = stored("log");
            let at = fixture.records.iter().position(|record| {
                matches!(record, Record::RunStart(start) if start.run_id == MARKED_RUN)
            }).unwrap();
            let mut episode = fixture.records.split_off(at).into_iter();
            let Some(Record::RunStart(mut start)) = episode.next() else {
                unreachable!();
            };
            let (pending, saved) = saved_question();
            let addr = SessionAddr("feed".into());
            let triple = SessionTriple {
                project_root: "/project".into(),
                harness: "runner".into(),
                session: "s".into(),
            };
            let key = DeploymentKey::new(1, &[1; 32]);
            let mut session = Session::create(&backend, addr.clone(), triple.clone(), &key, false)
                .await
                .unwrap();
            session.append(&pending, true).await.unwrap();

            let render = json!({"wire_mode":"fast", "service_tier_applied":"fast"})
                .to_string()
                .into_bytes();
            let setup_key = key.setup_key_for(key.new_sessions()).unwrap();
            let (part, _) = SetupStore::new(&backend, &setup_key)
                .put(PartKind::RenderConfig, &render)
                .await
                .unwrap();
            fixture.parts.insert(part.digest, render);
            let parts = MemoryParts {
                parts: fixture.parts,
            };

            start.submission_id = Some(MARKED_SUBMISSION.into());
            start.send_id = Some("fixture-send".into());
            start.setup.push(part);
            start.model.model_id = "catalog-model".into();
            start.principal = Some(json!({"kind":"direct"}));
            start.route_decision_id = Some("fixture-decision".into());
            let choices = start.run_choices.as_mut().unwrap();
            choices["record"] = json!({"queued_placement_id": MARKED_ID});
            choices["config"]["served_provider"] = json!("catalog-provider");
            session
                .append(
                    &[Record::RunStart(start), marked_pause(&saved["admission"])],
                    true,
                )
                .await
                .unwrap();

            let resumed_from_seq = session.newest_pause(MARKED_RUN).await.unwrap().unwrap().0;
            if seal {
                session.seal(None, 101).await.unwrap();
                session.close().await.unwrap();
                session = Session::load(&backend, addr.clone(), &triple, &key)
                    .await
                    .unwrap();
            }
            session
                .append(
                    &[
                        refreeze_for_billing("approved", 102, Some(MARKED_ID)),
                        Record::Resumed(Resumed {
                            run_id: MARKED_RUN.into(),
                            resumed_from_seq,
                            messages: 0,
                            model_steps: 0,
                            tool_results: 0,
                            redone: Vec::new(),
                            indeterminate: Vec::new(),
                            terminal_batch: None,
                        }),
                    ],
                    true,
                )
                .await
                .unwrap();
            let replacement = broca_records::admission_id::second_admission_id(MARKED_RUN, 987);
            let expected_admission = if replaces_placement {
                &replacement
            } else {
                MARKED_ID
            };
            let mut moved = refreeze_for_billing(
                "moved",
                103,
                replaces_placement.then_some(replacement.as_str()),
            );
            if replaces_placement {
                let Record::AuthRefrozen(row) = &mut moved else {
                    unreachable!()
                };
                row.replaces = Some(Box::new(AuthReplaced {
                    admission_id: MARKED_ID.into(),
                    hold_id: Some("first-hold".into()),
                    issuer: Some("tracker".into()),
                    used: true,
                }));
            }
            session.append(&[moved], true).await.unwrap();

            let mut paid_step = Vec::new();
            for record in episode {
                let ended = matches!(&record, Record::RunEnd(end) if end.run_id == MARKED_RUN);
                if matches!(&record, Record::Assistant(_)) {
                    paid_step.push(paid_attempt());
                }
                paid_step.push(record);
                if ended {
                    break;
                }
            }
            session.append(&paid_step, true).await.unwrap();

            let read_facts = async |session: &Session<&MemoryBackend>| {
                let (events, attempts) =
                    super::run_billing_inputs(session, MARKED_RUN, &bind(), &parts)
                        .await
                        .unwrap();
                let facts =
                    compute_attempt_facts(&events, &RunId(MARKED_RUN.into()), &attempts, "source");
                let mut live = StepAttemptBilling::new(&events[0], "source").unwrap();
                let mut attempts = attempts.into_iter().peekable();
                let mut published = Vec::new();
                for event in &events[1..] {
                    while attempts
                        .peek()
                        .is_some_and(|attempt| attempt.seq < event.seq)
                    {
                        live.attempt(attempts.next().unwrap());
                    }
                    published.extend(live.apply(event, true));
                }
                assert_eq!(
                    to_vec(&published).unwrap(),
                    to_vec(&facts.attempts).unwrap()
                );
                assert_eq!(facts.orphan_step, None);
                let [attempt] = facts.attempts.as_slice() else {
                    panic!("expected one paid attempt")
                };
                let attempt = to_value(attempt).unwrap();
                let shares = attempt["usage_by_model"].as_array().unwrap();
                assert_eq!(shares.len(), 1);
                let segment = facts
                    .segments
                    .iter()
                    .map(|segment| to_value(segment).unwrap())
                    .find(|segment| segment["fact_id"] == shares[0]["segment_fact_id"])
                    .unwrap();
                for fact in [&attempt, &segment] {
                    assert_eq!(fact["run_id"], MARKED_RUN);
                    assert_eq!(fact["admission_id"], expected_admission);
                    assert_eq!(fact["auth_selection"], "apikey:moved");
                }
                assert_eq!(segment["usage"]["input_tokens"], 3);
                (
                    to_vec(&facts.attempts).unwrap(),
                    to_vec(&facts.segments).unwrap(),
                )
            };
            let before = read_facts(&session).await;
            session.close().await.unwrap();
            let reopened = Session::load(&backend, addr, &triple, &key).await.unwrap();
            assert_eq!(read_facts(&reopened).await, before, "sealed={seal}");
        }
    });
}
