use std::path::Path;
use std::sync::Arc;

use broca_protocol::caller::RunFinishReason;
use broca_protocol::content::{ContentBlock, FinishReason, Message, Role};
use broca_records::floor::{
    self, ANSWER_CHECK_FEATURE, FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME,
};
use futures::executor::block_on;

use super::{RevertRefusal, Reverted, Session, SessionError};
use crate::backend::{LocalBackend, SessionAddr, SessionBackend};
use crate::fold::operations::Resolution;
use crate::head::SessionTriple;
use crate::keys::{Cipher, DeploymentKey};
use crate::placement::entry_facts;
use crate::record::{Input, Notice, Placement, Record, StepStart};
use crate::synthetic::{Runs, Shape};

const RUN: &str = "first";
const CHECK: &str = "Send the person your answer now.";

cipher_tests!(
    answer_check_crash_at_record_boundaries,
    answer_check_barrier_reopens_for_unmarked_retry,
    answer_check_move_preserves_the_in_progress_step,
    answer_check_accepts_other_after_a_hot_end_reopen_or_seal,
    answer_check_refuses_other_finish_buckets_without_writing,
);

/// A folder of the test's own: it removes it at its end, while other tests of the same process
/// still use theirs.
fn folder(test: &str) -> std::path::PathBuf {
    broca_test_support::scratch_root().join(format!("answer-check-{test}"))
}

fn address() -> SessionAddr {
    SessionAddr("0123456789abcdef".into())
}

fn triple() -> SessionTriple {
    SessionTriple {
        project_root: "/project".into(),
        harness: "broca".into(),
        session: "answer-check-proof".into(),
    }
}

fn deployment(cipher: Cipher) -> DeploymentKey {
    DeploymentKey::new(1, &[5; 32]).creating(cipher)
}

async fn create(backend: &LocalBackend, cipher: Cipher) -> Session<&LocalBackend> {
    Session::create(backend, address(), triple(), &deployment(cipher), false)
        .await
        .unwrap()
}

async fn reopen(backend: &LocalBackend, cipher: Cipher) -> Session<&LocalBackend> {
    Session::load(backend, address(), &triple(), &deployment(cipher))
        .await
        .unwrap()
}

fn run_input<B: SessionBackend>(
    session: &Session<B>,
    run: &str,
    send: Option<&str>,
) -> Vec<Record> {
    let mut records = Runs::new(&Shape::production(0), session.conversation.placed)
        .start(run)
        .concat();
    let [Record::RunStart(start), Record::Input(_), Record::EntryFacts(facts)] = &mut records[..]
    else {
        panic!("a run start places one input and its facts");
    };
    start.compaction_plan_version = None;
    start.send_id = send.map(str::to_owned);
    Arc::make_mut(facts).mid = session.message_id(2);
    records
}

async fn prior_natural_end(session: &mut Session<&LocalBackend>) {
    write_prior_end(session, Some(FinishReason::Stop), None).await;
}

async fn write_prior_end(
    session: &mut Session<&LocalBackend>,
    reason: Option<FinishReason>,
    raw: Option<&str>,
) {
    let first = session.conversation.placed + 1;
    let mut records = run_input(session, RUN, None);
    let mut finish = Runs::new(&Shape::production(0), first).finish(RUN, 1);
    assert!(matches!(
        finish.pop().unwrap().as_slice(),
        [Record::RunEnd(_)]
    ));
    let mut finish = finish.concat();
    let end = finish
        .iter_mut()
        .find_map(|record| match record {
            Record::StepEnd(end) => Some(end),
            _ => None,
        })
        .unwrap();
    end.finish_reason = reason;
    if let Some(raw) = raw {
        end.fallback = Some(serde_json::json!({"raw_finish_reason": raw}).into());
    }
    records.extend(finish);
    session.append(&records, true).await.unwrap();
}

fn marked_batch<B: SessionBackend>(session: &Session<B>, step_id: u64) -> [Record; 3] {
    let reminder = Record::Input(Input {
        run_id: RUN.into(),
        placement: Placement::AnswerCheck,
        message: Message::new(Role::User, vec![ContentBlock::Text { text: CHECK.into() }]).into(),
        written_at_ms: Some(1_700_000_004_000),
        submission_id: None,
        notice: None,
        tags_v1: None,
        receipt_seq: None,
        pruned: vec![],
        media: vec![],
    });
    let mut facts = entry_facts(
        &reminder,
        session.conversation.placed + 1,
        session.message_id(2),
        Some(1_700_000_004_000),
        0,
        false,
    );
    facts.run_id = Some(RUN.into());
    facts.notice = Some(
        Notice {
            sender: "broca".into(),
            template: None,
            answer_check: Some(true),
        }
        .into(),
    );
    let step = Record::StepStart(StepStart {
        run_id: RUN.into(),
        step_id,
        mid: Some(session.message_id(1)),
        started_at_ms: None,
        account_ref: None,
        steers: vec![],
        answer_check: Some(true),
    });
    [reminder, step, Record::EntryFacts(facts.into())]
}

async fn assert_prior_end<B: SessionBackend>(session: &Session<B>) {
    let run = session.operations.run.as_ref().unwrap();
    assert_eq!(run.completed_steps, 1);
    assert_eq!(run.answer_check_step, None);
    assert!(run.natural_end.as_ref().is_some_and(|end| end.extendable));
    assert_eq!(
        run.resolution(),
        Resolution::Idle(RunFinishReason::Completed)
    );
    let rows = session.entries(1, usize::MAX).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows
        .iter()
        .all(|row| !row.state.facts.as_ref().unwrap().has_answer_check_notice()));
}

async fn assert_in_progress<B: SessionBackend>(session: &Session<B>, reminder_mid: &str) {
    let run = session.operations.run.as_ref().unwrap();
    assert_eq!(run.completed_steps, 1);
    assert_eq!(run.answer_check_step, Some(2));
    assert_eq!(run.natural_end, None);
    assert_eq!(run.resolution(), Resolution::Resume);
    let rows = session.entries(1, usize::MAX).await.unwrap();
    assert_eq!(rows.len(), 3);
    let reminder = &rows[2];
    assert_eq!(
        reminder.message.content,
        [ContentBlock::Text { text: CHECK.into() }]
    );
    let facts = reminder.state.facts.as_ref().unwrap();
    assert_eq!(facts.mid, reminder_mid);
    assert_eq!(facts.run_id.as_deref(), Some(RUN));
    assert!(facts.has_answer_check_notice());
    assert!(rows[..2].iter().all(|row| !row
        .state
        .facts
        .as_ref()
        .unwrap()
        .has_answer_check_notice()));
}

fn assert_floor(root: &Path) {
    assert!(floor::read_floor(&root.join(FEATURE_FLOOR_FILENAME))
        .unwrap()
        .contains(ANSWER_CHECK_FEATURE));
    let format: serde_json::Value =
        serde_json::from_slice(&std::fs::read(root.join(FORMAT_FLOOR_FILENAME)).unwrap()).unwrap();
    assert_eq!(format["floors"]["sessions"], 40);
}

fn answer_check_accepts_other_after_a_hot_end_reopen_or_seal(cipher: Cipher) {
    block_on(async {
        for (reopen_first, seal) in [(false, false), (true, false), (true, true)] {
            let root = broca_test_support::scratch_root().join(format!(
                "answer-check-other-{cipher:?}-{reopen_first}-{seal}"
            ));
            let backend = LocalBackend::new(&root);
            let mut session = create(&backend, cipher).await;
            // The writer's token policy must not affect whether a reader accepts these bytes.
            write_prior_end(&mut session, Some(FinishReason::Other), Some("failed")).await;
            if seal {
                session.seal(None, 1_700_000_010_000).await.unwrap();
            }
            if reopen_first {
                drop(session);
                session = reopen(&backend, cipher).await;
            }
            assert_prior_end(&session).await;
            let batch = marked_batch(&session, 2);
            let Record::EntryFacts(facts) = &batch[2] else {
                unreachable!()
            };
            session.append(&batch, true).await.unwrap();
            assert!(!session.unsynced());
            assert_floor(&root);
            assert_in_progress(&session, &facts.mid).await;
            drop(session);

            let session = reopen(&backend, cipher).await;
            assert_in_progress(&session, &facts.mid).await;
            drop(session);
            drop(backend);
            broca_test_support::remove_rig_dir(&root);
        }
    });
}

fn answer_check_refuses_other_finish_buckets_without_writing(cipher: Cipher) {
    block_on(async {
        for reason in [
            Some(FinishReason::Length),
            Some(FinishReason::ContentFilter),
            Some(FinishReason::Error),
            Some(FinishReason::ToolCalls),
            None,
        ] {
            let root = broca_test_support::scratch_root()
                .join(format!("answer-check-denied-{cipher:?}-{reason:?}"));
            let backend = LocalBackend::new(&root);
            let mut session = create(&backend, cipher).await;
            write_prior_end(&mut session, reason, None).await;
            let batch = marked_batch(&session, 2);
            let next_seq = session.next_seq();
            let head = backend.read_head(&address()).await.unwrap();
            let records = serde_json::to_vec(&session.open_log_records().await.unwrap()).unwrap();
            let result = session.append(&batch, true).await;
            assert!(
                matches!(
                    result,
                    Err(SessionError::InvalidAnswerCheckAppend(
                        "the last step did not record Stop or Other"
                    ))
                ),
                "{reason:?}: {result:?}"
            );
            assert_eq!(session.next_seq(), next_seq);
            assert!(!session.head().names(ANSWER_CHECK_FEATURE));
            assert_eq!(backend.read_head(&address()).await.unwrap(), head);
            assert_eq!(
                serde_json::to_vec(&session.open_log_records().await.unwrap()).unwrap(),
                records
            );
            assert_prior_end(&session).await;
            drop(session);
            drop(backend);
            broca_test_support::remove_rig_dir(&root);
        }
    });
}

fn answer_check_crash_at_record_boundaries(cipher: Cipher) {
    block_on(async {
        let scratch = folder(&format!("cuts-{cipher:?}"));
        for raised in [false, true] {
            // Only a writer that first required a reminder-aware reader can leave a
            // complete three-record batch on disk. A crash can also leave any prefix.
            for frames in 0..(if raised { 4 } else { 3 }) {
                let root = scratch.join(format!("{cipher:?}-{raised}-{frames}"));
                let backend = LocalBackend::new(&root);
                let mut session = create(&backend, cipher).await;
                prior_natural_end(&mut session).await;
                assert_prior_end(&session).await;
                assert!(!session.unsynced());
                let first = session.next_seq();
                let reminder_mid = session.message_id(2);
                let batch = marked_batch(&session, 2);
                let (log, before) = session.open_log();
                let encoded = session.encoder.batch(&batch).unwrap();
                let mut boundaries = vec![before];
                boundaries.extend(encoded.places(before).map(|p| p.at + u64::from(p.len)));
                assert_eq!(boundaries.len(), 4);
                let cut = boundaries[frames];
                if raised {
                    session.append(&batch, false).await.unwrap();
                    assert!(session.unsynced());
                    assert_floor(&root);
                    assert_eq!(session.open_log().1, boundaries[3]);
                    if frames < 3 {
                        backend
                            .truncate_log(&address(), &log, cut, boundaries[3], session.version)
                            .await
                            .unwrap();
                    }
                } else {
                    // Inject a torn batch directly, before the session head declares support
                    // for reminders. The log reader must discard it by its framing alone.
                    if frames != 0 {
                        backend
                            .append_log(
                                &address(),
                                &log,
                                &encoded.bytes[..(cut - before) as usize],
                                before,
                                session.version,
                                false,
                            )
                            .await
                            .unwrap();
                    }
                    assert!(!root.join(FEATURE_FLOOR_FILENAME).exists());
                    assert!(!root.join(FORMAT_FLOOR_FILENAME).exists());
                }
                drop(session);

                let reopened = reopen(&backend, cipher).await;
                assert_eq!(reopened.head().names(ANSWER_CHECK_FEATURE), raised);
                let writer_opened = if frames == 3 {
                    assert_in_progress(&reopened, &reminder_mid).await;
                    first + 3
                } else {
                    assert_prior_end(&reopened).await;
                    first
                };
                assert!(matches!(
                    reopened.ledger_record(writer_opened).await.unwrap(),
                    Some(Record::WriterOpened(_))
                ));
                assert_eq!(reopened.next_seq(), writer_opened + 1);
            }
        }
        broca_test_support::remove_rig_dir(&scratch);
    });
}

fn answer_check_barrier_reopens_for_unmarked_retry(cipher: Cipher) {
    block_on(async {
        let root = folder(&format!("retry-{cipher:?}"));
        let backend = LocalBackend::new(&root);
        let mut session = create(&backend, cipher).await;
        prior_natural_end(&mut session).await;
        assert_prior_end(&session).await;
        let batch = marked_batch(&session, 2);
        let Record::EntryFacts(facts) = &batch[2] else {
            unreachable!()
        };
        let Record::StepStart(start) = &batch[1] else {
            unreachable!()
        };
        assert_ne!(start.mid.as_deref(), Some(facts.mid.as_str()));
        session.append(&batch, true).await.unwrap();
        assert!(!session.unsynced());
        assert_floor(&root);
        assert_in_progress(&session, &facts.mid).await;
        drop(session);

        let mut session = reopen(&backend, cipher).await;
        assert!(session.head().names(ANSWER_CHECK_FEATURE));
        assert_in_progress(&session, &facts.mid).await;
        let next_seq = session.next_seq();
        let retry_marked = marked_batch(&session, 2);
        assert!(matches!(
            session.append(&retry_marked, true).await,
            Err(SessionError::InvalidAnswerCheckAppend(reason)) if reason.contains("natural end")
        ));
        assert_eq!(session.next_seq(), next_seq);
        let retry_mid = session.message_id(0);
        assert_ne!(start.mid.as_deref(), Some(retry_mid.as_str()));
        session
            .append(
                &[Record::StepStart(StepStart {
                    answer_check: None,
                    mid: Some(retry_mid.clone()),
                    ..start.clone()
                })],
                true,
            )
            .await
            .unwrap();
        assert_in_progress(&session, &facts.mid).await;
        let finish = Runs::new(&Shape::production(0), 3).finish(RUN, 2).concat();
        let mut reply: Vec<_> = finish
            .into_iter()
            .filter(|r| !matches!(r, Record::StepStart(_) | Record::RunEnd(_)))
            .collect();
        for record in &mut reply {
            if let Record::EntryFacts(facts) = record {
                Arc::make_mut(facts).mid = retry_mid.clone();
            }
        }
        session.append(&reply, true).await.unwrap();
        assert_eq!(
            session.entries(4, 1).await.unwrap()[0]
                .state
                .facts
                .as_ref()
                .unwrap()
                .mid,
            retry_mid
        );
        assert_eq!(
            session.operations.run.as_ref().unwrap().answer_check_step,
            Some(2)
        );
        let ordinary = Runs::new(&Shape::production(0), 4).finish(RUN, 3).concat();
        session.append(&ordinary, true).await.unwrap();
        let run = session.operations.run.as_ref().unwrap();
        assert_eq!(run.completed_steps, 3);
        assert_eq!(run.answer_check_step, Some(2));
        let next = run_input(&session, "next", None);
        session.append(&next, true).await.unwrap();
        assert_eq!(
            session.operations.run.as_ref().unwrap().answer_check_step,
            None
        );
        drop(session);
        drop(backend);
        broca_test_support::remove_rig_dir(&root);
    });
}

fn answer_check_move_preserves_the_in_progress_step(cipher: Cipher) {
    use super::moves::Export;

    block_on(async {
        let root = folder(&format!("move-{cipher:?}"));
        let source = root.join("source");
        let backend = LocalBackend::new(&source);
        let mut session = create(&backend, cipher).await;
        prior_natural_end(&mut session).await;
        let batch = marked_batch(&session, 2);
        let Record::EntryFacts(facts) = &batch[2] else {
            unreachable!()
        };
        session.append(&batch, true).await.unwrap();
        session.seal(None, 1_700_000_010_000).await.unwrap();
        assert_in_progress(&session, &facts.mid).await;
        assert!(session.head().names(ANSWER_CHECK_FEATURE));
        session.close().await.unwrap();

        let (_, version) = backend.read_head(&address()).await.unwrap().unwrap();
        let key = deployment(cipher);
        let export = Export::pinned(&backend, &address(), version, "durable", &key)
            .await
            .unwrap();
        let staged = root.join("staged");
        let destination = root.join("destination");
        let class_root = destination.join("session-store-durable");
        export.stage(&staged, &address(), &key).await.unwrap();
        export
            .activate(&staged, &class_root, &address(), &key, &destination)
            .unwrap();
        let receiver = LocalBackend::for_state_root(&class_root, &destination);
        let mut moved = reopen(&receiver, cipher).await;
        assert!(moved.head().names(ANSWER_CHECK_FEATURE));
        assert_floor(&destination);
        assert_in_progress(&moved, &facts.mid).await;

        let finish = Runs::new(&Shape::production(0), 3).finish(RUN, 2).concat();
        let step_end = finish
            .into_iter()
            .find(|r| matches!(r, Record::StepEnd(_)))
            .unwrap();
        moved.append(&[step_end], true).await.unwrap();
        let next = moved.next_seq();
        let repeat = marked_batch(&moved, 3);
        assert!(matches!(moved.append(&repeat, true).await,
            Err(SessionError::InvalidAnswerCheckAppend(reason)) if reason.contains("already has an answer-check step")));
        assert_eq!(moved.next_seq(), next);
        assert_eq!(
            moved.operations.run.as_ref().unwrap().answer_check_step,
            Some(2)
        );
        assert_eq!(moved.entries(1, usize::MAX).await.unwrap().len(), 3);
        drop(moved);
        drop(receiver);
        drop(backend);
        broca_test_support::remove_rig_dir(&root);
    });
}

#[test]
fn answer_check_undo_follows_run_inputs_not_reminder_placement() {
    block_on(async {
        let scratch = folder("undo");
        for target in ["earlier", RUN, "later"] {
            let root = scratch.join(target);
            let backend = LocalBackend::new(&root);
            let mut session = create(&backend, Cipher::None).await;
            let input = run_input(&session, "earlier", None);
            session.append(&input, true).await.unwrap();
            let end = |run: &str| {
                Runs::new(&Shape::production(0), 0)
                    .finish(run, 1)
                    .pop()
                    .unwrap()
            };
            session.append(&end("earlier"), true).await.unwrap();

            prior_natural_end(&mut session).await;
            let batch = marked_batch(&session, 2);
            let Record::EntryFacts(reminder) = &batch[2] else {
                unreachable!()
            };
            session.append(&batch, true).await.unwrap();
            session.append(&end(RUN), true).await.unwrap();
            let input = run_input(&session, "later", None);
            session.append(&input, true).await.unwrap();
            session.append(&end("later"), true).await.unwrap();

            let resend = run_input(&session, "resent", Some("resend"));
            let before = session.next_seq();
            assert!(matches!(
                session
                    .revert(&reminder.mid, resend.clone(), None, 1_700_000_010_000)
                    .await,
                Err(SessionError::RevertRefused(RevertRefusal::NotRunInput))
            ));
            assert_eq!(session.next_seq(), before);

            let ordinal = match target {
                "earlier" => 1,
                RUN => 2,
                "later" => 5,
                _ => unreachable!(),
            };
            let target_mid = session.entries(ordinal, 1).await.unwrap()[0]
                .state
                .facts
                .as_ref()
                .unwrap()
                .mid
                .clone();
            assert!(
                matches!(session.revert(&target_mid, resend, None, 1_700_000_010_000).await.unwrap(),
                Reverted::Applied { ordinal: replaced, .. } if replaced == ordinal)
            );
            session.close().await.unwrap();

            let reopened = reopen(&backend, Cipher::None).await;
            let run = reopened.operations.run.as_ref().unwrap();
            assert_eq!(run.run_id, "resent");
            assert_eq!(run.answer_check_step, None);
            let entries = reopened.entries(1, usize::MAX).await.unwrap();
            assert_eq!(entries.len() as u64, ordinal);
            let marked: Vec<_> = entries
                .iter()
                .filter_map(|row| row.state.facts.as_deref())
                .filter(|facts| facts.has_answer_check_notice())
                .collect();
            if target == "later" {
                assert_eq!(marked, [reminder.as_ref()]);
            } else {
                assert!(marked.is_empty());
                assert!(reopened
                    .find_message(&reminder.mid)
                    .await
                    .unwrap()
                    .is_none());
            }
        }
        broca_test_support::remove_rig_dir(&scratch);
    });
}

#[test]
#[ignore = "writes persistent fixtures for an older reader; set BROCA_ANSWER_CHECK_ROLLBACK_ROOT"]
fn answer_check_write_rollback_fixtures() {
    block_on(async {
        let root = std::env::var_os("BROCA_ANSWER_CHECK_ROLLBACK_ROOT")
            .map(std::path::PathBuf::from)
            .expect("set BROCA_ANSWER_CHECK_ROLLBACK_ROOT to an empty fixture directory");
        assert!(root.is_absolute(), "the fixture directory must be absolute");
        std::fs::create_dir_all(&root).unwrap();
        for (name, cipher) in [
            ("plain", Cipher::None),
            ("encrypted", Cipher::XChaCha20Poly1305),
        ] {
            let state_root = root.join(name);
            std::fs::create_dir(&state_root).expect("refusing to reuse a fixture state root");
            let store = state_root.join("session-store-durable");
            let backend = LocalBackend::for_state_root(&store, &state_root);
            let mut session = create(&backend, cipher).await;
            prior_natural_end(&mut session).await;
            let batch = marked_batch(&session, 2);
            session.append(&batch, true).await.unwrap();
            session.close().await.unwrap();
            let reopened = reopen(&backend, cipher).await;
            assert!(reopened.head().names(ANSWER_CHECK_FEATURE));
            assert_floor(&state_root);
            assert_eq!(
                reopened.operations.run.as_ref().unwrap().answer_check_step,
                Some(2)
            );
            println!("{name} store: {}", store.display());
            println!(
                "{name} format floor: {}",
                state_root.join(FORMAT_FLOOR_FILENAME).display()
            );
        }
    });
}
