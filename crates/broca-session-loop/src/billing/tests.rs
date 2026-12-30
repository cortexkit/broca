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
