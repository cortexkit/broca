//! What a starting run reads its signed floor from is held in memory, and is what a walk of the
//! ledger finds.

use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::synthetic::{write_long, Long};

use super::*;

fn triple() -> SessionTriple {
    SessionTriple {
        project_root: "/project".into(),
        harness: "cuts".into(),
        session: "s1".into(),
    }
}

fn addr() -> SessionAddr {
    SessionAddr("0123456789abcdef".into())
}

fn deployment() -> DeploymentKey {
    DeploymentKey::new(1, &[7; 32])
}

/// The records as a walk back through the ledger finds them.
async fn walked(session: &Session<&MemoryBackend>) -> Vec<Record> {
    let latest = session
        .operations
        .run
        .as_ref()
        .map(|run| run.run_id.clone());
    session
        .ledger_tail_until(|record| {
            is_floor_anchor(record)
                || matches!(record, Record::RunStart(start)
                    if start.renderer_version < 4 && latest.as_ref() != Some(&start.run_id))
        })
        .await
        .unwrap()
        .into_iter()
        .rev()
        .map(|(_, record)| record)
        .filter(is_cut_record)
        .collect()
}

async fn compare(session: &Session<&MemoryBackend>, at: &str) -> bool {
    let encoded = |records: Vec<Record>| {
        records
            .iter()
            .map(|record| (record.kind(), record.encode_body()))
            .collect::<Vec<_>>()
    };
    let held = session.cut_tail().is_some();
    let read = Writer::cut_records(session).await.unwrap();
    assert!(encoded(read) == encoded(walked(session).await), "{at}");
    held
}

#[test]
fn a_runs_cut_records_are_what_a_walk_of_the_ledger_finds() {
    futures::executor::block_on(async {
        let mut held = 0;
        for seed in 0..40u64 {
            let mut state = seed;
            let mut pick = move |bound: usize| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                (state >> 33) as usize % bound
            };
            let backend = MemoryBackend::default();
            let mut session = Session::create(&backend, addr(), triple(), &deployment(), false)
                .await
                .unwrap();
            let long = Long {
                run_messages: 4 + pick(20),
                window: 20 + pick(60),
                seal_in_run: seed % 2 == 0,
                ..Long::new(60 + pick(300))
            };
            let mut resend = Vec::new();
            // Runs on old and new renderers, some of whose attempts were cut off by a restart or
            // never made.
            let mut attempts = 0;
            write_long(&mut session, &long, |batch| {
                for record in batch.iter_mut() {
                    match record {
                        Record::RunStart(start) => {
                            start.renderer_version = [1, 4, 4, 5][pick(4)];
                            attempts = pick(3);
                        }
                        Record::Attempt(attempt) if attempts == 1 => {
                            attempt.outcome = "sealed_in_flight".into();
                        }
                        _ => {}
                    }
                    let starts = matches!(
                        record,
                        Record::RunStart(_) | Record::Input(_) | Record::EntryFacts(_)
                    );
                    if starts && resend.len() < 3 {
                        resend.push(record.clone());
                    }
                }
                batch.retain(|record| attempts != 0 || !matches!(record, Record::Attempt(_)));
            })
            .await
            .unwrap();
            held += usize::from(compare(&session, &format!("seed {seed}, as written")).await);
            session.seal(None, 1).await.unwrap();
            held += usize::from(compare(&session, &format!("seed {seed}, sealed")).await);
            session.close().await.unwrap();
            let mut session = Session::load(&backend, addr(), &triple(), &deployment())
                .await
                .unwrap();
            compare(&session, &format!("seed {seed}, loaded")).await;
            let inputs: Vec<_> = session
                .entries(2, usize::MAX)
                .await
                .unwrap()
                .into_iter()
                .filter(|entry| entry.message.role == broca_protocol::content::Role::User)
                .collect();
            let Some(undone) = inputs.get(pick(inputs.len().max(1))) else {
                continue;
            };
            for record in &mut resend {
                match record {
                    Record::RunStart(start) => {
                        start.run_id = "again".into();
                        start.send_id = Some("again".into());
                    }
                    Record::Input(input) => input.run_id = "again".into(),
                    _ => {}
                }
            }
            let mid = undone.state.facts.as_ref().unwrap().mid.clone();
            session.revert(&mid, resend, None, 2).await.unwrap();
            compare(&session, &format!("seed {seed}, undone")).await;
        }
        assert!(held > 40, "only {held} chats answered from memory");
    });
}

/// Finding a starting run's cut records reads nothing of the stored log, whatever its length.
#[test]
fn a_runs_cut_records_read_no_storage() {
    futures::executor::block_on(async {
        let backend = MemoryBackend::default();
        let mut session = Session::create(&backend, addr(), triple(), &deployment(), false)
            .await
            .unwrap();
        write_long(&mut session, &Long::new(400), |_| {})
            .await
            .unwrap();
        let mut start = session
            .operations
            .run
            .as_ref()
            .and_then(|run| run.start.clone())
            .unwrap();
        start.run_id = "next".into();
        session
            .append(&[Record::RunStart(Box::new(start))], true)
            .await
            .unwrap();
        let before = (backend.object_reads(), backend.log_reads());
        assert_eq!(Writer::cut_records(&session).await.unwrap().len(), 2);
        assert_eq!((backend.object_reads(), backend.log_reads()), before);
    });
}

/// The session holds a bounded number of these records. Past the bound it offers none, rather
/// than ones that lack the newest: a run then finds them by walking the ledger, and the next
/// model attempt starts a new tail.
#[test]
fn a_full_cut_tail_is_given_up_for_the_walk_until_the_next_attempt() {
    futures::executor::block_on(async {
        let backend = MemoryBackend::default();
        let mut session = Session::create(&backend, addr(), triple(), &deployment(), false)
            .await
            .unwrap();
        let long = Long {
            window: 10_000,
            ..Long::new(60)
        };
        write_long(&mut session, &long, |_| {}).await.unwrap();
        let written = session.open_log_records().await.unwrap();
        let last = |matches: fn(&Record) -> bool| {
            let found = written.iter().rev().find(|(_, record)| matches(record));
            found.unwrap().1.clone()
        };
        let start = last(|record| matches!(record, Record::RunStart(_)));
        let attempt = last(is_floor_anchor);
        let end = last(|record| matches!(record, Record::RunEnd(_)));
        // A run that ends before its first request, or after one when `sends`.
        let run = |at: usize, sends: bool| {
            let mut records = vec![start.clone()];
            records.extend(sends.then(|| attempt.clone()));
            records.push(end.clone());
            for record in &mut records {
                let run_id = format!("short-{at}");
                match record {
                    Record::RunStart(start) => {
                        start.run_id = run_id;
                        // On older renderers the walk ends at the run before the latest.
                        start.renderer_version = 4;
                    }
                    Record::Attempt(attempt) => attempt.run_id = run_id,
                    Record::RunEnd(end) => end.run_id = run_id,
                    _ => {}
                }
            }
            records
        };

        assert!(compare(&session, "as written").await, "held at first");
        let mut runs = 0;
        while session.cut_tail().is_some() {
            assert!(runs < 1_000, "the held records are bounded");
            session.append(&run(runs, false), true).await.unwrap();
            runs += 1;
            compare(&session, &format!("after {runs} runs without an attempt")).await;
        }
        assert!(runs > 100, "given up after {runs} runs");
        // Given up, it stays so while more boundaries come.
        session.append(&run(runs, false), true).await.unwrap();
        runs += 1;
        assert!(!compare(&session, "past the bound").await, "none is held");
        let found = Writer::cut_records(&session).await.unwrap();
        let starts = found
            .iter()
            .filter(|record| matches!(record, Record::RunStart(_)))
            .count();
        assert_eq!(starts, runs, "the walk finds every run since the attempt");
        assert!(is_floor_anchor(&found[0]));

        session.append(&run(runs, true), true).await.unwrap();
        assert!(compare(&session, "after a new attempt").await, "held again");
        assert_eq!(session.cut_tail().unwrap().len(), 1);
        session.append(&run(runs + 1, false), true).await.unwrap();
        assert!(compare(&session, "and a run after it").await);
        assert_eq!(session.cut_tail().unwrap().len(), 2);
    });
}
