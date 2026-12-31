use std::path::{Path, PathBuf};

use broca_protocol::caller::RunFinishReason;
use broca_protocol::content::FinishReason;
use broca_records::floor::ANSWER_CHECK_FEATURE;

use super::*;
use crate::fold::media::tests::{assistant, end, said, start, steer, step_end, step_start};
use crate::fold::operations::Resolution;

struct Root(PathBuf);

impl Root {
    fn new(name: &str) -> Self {
        Self(broca_test_support::scratch_root().join(name))
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        broca_test_support::remove_rig_dir(&self.0);
    }
}

fn finished_step(step: u64, stop_met: bool) -> Record {
    let Record::StepEnd(mut end) = step_end("r", step, 0) else {
        unreachable!()
    };
    end.finish_reason = Some(FinishReason::Stop);
    end.stop_met = stop_met.then_some(true);
    Record::StepEnd(end)
}

async fn run_at_natural_end<B: SessionBackend>(session: &mut Session<B>, stop_met: bool) {
    let ask = input("first");
    let answer = assistant("r", 1, said("first answer").content);
    let ask_facts = facts(1, &ask, false);
    let mut answer_facts = facts(2, &answer, false);
    answer_facts.notice = None;
    session
        .append(
            &[
                start("r", vec![], false),
                ask,
                Record::EntryFacts(ask_facts.into()),
                step_start("r", 1),
                answer,
                Record::EntryFacts(answer_facts.into()),
                finished_step(1, stop_met),
            ],
            true,
        )
        .await
        .unwrap();
    let run = session.operations.run.as_ref().unwrap();
    assert_eq!(
        run.resolution(),
        Resolution::Idle(RunFinishReason::Completed)
    );
    assert_eq!(run.answer_check_step, None);
}

fn new_check<B: SessionBackend>(session: &Session<B>, step: u64) -> [Record; 3] {
    let row = Record::Input(Input {
        written_at_ms: Some(5),
        ..reminder("check")
    });
    let mut facts = facts(session.conversation.placed + 1, &row, true);
    facts.mid = session.message_id(2);
    facts.runner_tag_base = Some(12);
    [
        row,
        Record::StepStart(StepStart {
            run_id: "r".into(),
            step_id: step,
            mid: Some(session.message_id(5)),
            started_at_ms: None,
            account_ref: None,
            steers: Vec::new(),
            answer_check: Some(true),
        }),
        Record::EntryFacts(facts.into()),
    ]
}

fn floors(root: &Path) -> [Option<Vec<u8>>; 2] {
    [FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME].map(|name| {
        match std::fs::read(root.join(name)) {
            Ok(bytes) => Some(bytes),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => panic!("reading {name}: {error}"),
        }
    })
}

async fn refuse_unchanged(
    session: &mut Session<&LocalBackend>,
    backend: &LocalBackend,
    root: &Path,
    records: &[Record],
    reason: &str,
) {
    let before_floors = floors(root);
    let before_head = backend.read_head(&addr()).await.unwrap();
    let before_state = state(session);
    let before_messages = session.conversation.held_messages().unwrap();
    let before_features = session.head().features.clone();
    let next = session.next_seq();
    for source in [AppendSource::Caller, AppendSource::Import] {
        let refusal = session.append_folding(source, records, true).await;
        assert!(
            matches!(&refusal, Err(SessionError::InvalidAnswerCheckAppend(why)) if why.contains(reason)),
            "{reason}: expected preflight refusal, got {refusal:?}"
        );
        assert_eq!(session.next_seq(), next, "{reason}");
        assert_eq!(
            session.conversation.held_messages().unwrap(),
            before_messages
        );
        assert_eq!(state(session), before_state, "{reason}");
        assert!(!session.poisoned(), "{reason}");
        assert_eq!(session.head().features, before_features, "{reason}");
        assert_eq!(
            backend.read_head(&addr()).await.unwrap(),
            before_head,
            "{reason}"
        );
        assert_eq!(floors(root), before_floors, "{reason}");
    }
}

#[test]
fn answer_check_preflight_refuses_malformed_triples_before_any_write() {
    block_on(async {
        let root = Root::new("answer-check-batch-shape");
        let backend = LocalBackend::new(&root.0);
        let key = deployment(Cipher::None);
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        run_at_natural_end(&mut session, false).await;
        assert_eq!(floors(&root.0), [None, None]);

        let valid = new_check(&session, 2);
        let [row, step, entry] = valid.clone();
        let mut cases = vec![
            ("exactly an input", vec![row.clone()]),
            ("exactly an input", vec![step.clone(), entry.clone()]),
            ("exactly an input", vec![row.clone(), step.clone()]),
            (
                "exactly an input",
                vec![step.clone(), row.clone(), entry.clone()],
            ),
            (
                "exactly an input",
                [valid.to_vec(), vec![input("extra")]].concat(),
            ),
            (
                "placement and both marks",
                vec![input("ordinary"), step.clone(), entry.clone()],
            ),
            (
                "placement and both marks",
                vec![row.clone(), step_start("r", 2), entry.clone()],
            ),
        ];
        let Record::Input(row) = row else {
            unreachable!()
        };
        let Record::StepStart(step) = step else {
            unreachable!()
        };
        let Record::EntryFacts(entry) = entry else {
            unreachable!()
        };
        let entry = entry.as_ref();
        for (reason, changed) in [
            ("nonblank", reminder(" \t\u{2003}")),
            ("2048 bytes", reminder(&"é".repeat(1025))),
            (
                "one plain text block",
                Input {
                    message: {
                        let mut message = said("one");
                        message.content.extend(said("two").content);
                        Arc::new(message)
                    },
                    ..row.clone()
                },
            ),
            (
                "cannot carry notice",
                Input {
                    notice: Some(runner_notice()),
                    ..row.clone()
                },
            ),
            (
                "belongs only on entry facts",
                Input {
                    notice: Some(marked_notice()),
                    ..row.clone()
                },
            ),
            (
                "media",
                Input {
                    media: vec![InputMedia {
                        block: 0,
                        part: None,
                        log: Id128([1; 16]),
                        generation: Id128([2; 16]),
                        seq: 2,
                    }],
                    ..row.clone()
                },
            ),
            (
                "same run",
                Input {
                    run_id: "other".into(),
                    ..row.clone()
                },
            ),
        ] {
            cases.push((
                reason,
                vec![Record::Input(changed), valid[1].clone(), valid[2].clone()],
            ));
        }
        for (reason, changed) in [
            (
                "true or absent",
                StepStart {
                    answer_check: Some(false),
                    ..step.clone()
                },
            ),
            (
                "not the next step",
                StepStart {
                    step_id: 3,
                    ..step.clone()
                },
            ),
            (
                "collides",
                StepStart {
                    mid: Some(entry.mid.clone()),
                    ..step.clone()
                },
            ),
        ] {
            cases.push((
                reason,
                vec![
                    valid[0].clone(),
                    Record::StepStart(changed),
                    valid[2].clone(),
                ],
            ));
        }
        for (reason, changed) in [
            (
                "placement and both marks",
                EntryFacts {
                    notice: None,
                    ..entry.clone()
                },
            ),
            (
                "input's ordinal",
                EntryFacts {
                    ordinal: entry.ordinal + 1,
                    ..entry.clone()
                },
            ),
            (
                "minted",
                EntryFacts {
                    mid: step.mid.clone().unwrap(),
                    ..entry.clone()
                },
            ),
            (
                "same run",
                EntryFacts {
                    run_id: Some("wrong".into()),
                    ..entry.clone()
                },
            ),
            (
                "native",
                EntryFacts {
                    native: false,
                    ..entry.clone()
                },
            ),
            (
                "no template",
                EntryFacts {
                    notice: Some(
                        Notice {
                            template: Some("answer_check".into()),
                            ..marked_notice()
                        }
                        .into(),
                    ),
                    ..entry.clone()
                },
            ),
            (
                "sender",
                EntryFacts {
                    sender: Some("caller".into()),
                    ..entry.clone()
                },
            ),
            (
                "imported display",
                EntryFacts {
                    imported_display: Some(Box::new(serde_json::json!({}).into())),
                    ..entry.clone()
                },
            ),
        ] {
            cases.push((
                reason,
                vec![
                    valid[0].clone(),
                    valid[1].clone(),
                    Record::EntryFacts(changed.into()),
                ],
            ));
        }
        for (reason, batch) in cases {
            refuse_unchanged(&mut session, &backend, &root.0, &batch, reason).await;
        }

        let Record::Steer(mut steer) = steer(vec![said("keep my steer")]) else {
            unreachable!()
        };
        steer.receipt = Some(serde_json::json!({"send_id": "steer-id"}).into());
        let receipt_seq = session.append(&[Record::Steer(steer)], true).await.unwrap();
        let pending = new_check(&session, 2);
        refuse_unchanged(&mut session, &backend, &root.0, &pending, "pending steers").await;
        let pending = &session.operations.run.as_ref().unwrap().pending_steers[0];
        assert_eq!(pending.send_id.as_deref(), Some("steer-id"));
        assert_eq!(pending.seq, Some(receipt_seq));
        session
            .append(&[input("ordinary append")], true)
            .await
            .unwrap();
        assert_eq!(floors(&root.0), [None, None]);
    });
}

cipher_tests!(answer_check_append_keeps_first_id_and_refuses_a_second_check);

fn answer_check_append_keeps_first_id_and_refuses_a_second_check(cipher: Cipher) {
    block_on(async {
        let root = Root::new(&format!("answer-check-append-{cipher:?}"));
        let backend = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        let explicit_stop = cipher != Cipher::None;
        run_at_natural_end(&mut session, explicit_stop).await;
        let start = session.next_seq();
        let batch = new_check(&session, 2);
        let Record::EntryFacts(marked) = &batch[2] else {
            unreachable!()
        };
        let Record::StepStart(step) = &batch[1] else {
            unreachable!()
        };
        assert_eq!(floors(&root.0), [None, None]);
        assert_eq!(session.append(&batch, true).await.unwrap(), start);
        let (_, facts_seq) = marked.mid.rsplit_once('.').unwrap();
        assert_eq!(facts_seq.parse::<u64>().unwrap(), start + 2);
        assert!(session.head().names(ANSWER_CHECK_FEATURE));
        assert!(floor::read_floor(&root.0.join(FEATURE_FLOOR_FILENAME))
            .unwrap()
            .contains(ANSWER_CHECK_FEATURE));
        let [_, Some(format)] = floors(&root.0) else {
            panic!("missing format floor")
        };
        let format: serde_json::Value = serde_json::from_slice(&format).unwrap();
        assert_eq!(format["floors"]["sessions"], 40);
        assert_eq!(session.next_seq(), start + 3);
        let run = session.operations.run.as_ref().unwrap();
        assert_eq!(run.answer_check_step, Some(2));
        assert_eq!(run.resolution(), Resolution::Resume);
        assert_eq!(run.step_mid, step.mid);

        let ordinary = session
            .conversation
            .window_entry(1)
            .unwrap()
            .1
            .facts
            .as_ref()
            .unwrap()
            .as_ref()
            .clone();
        let original = marked.as_ref();
        for replacement in [
            EntryFacts {
                notice: None,
                ..original.clone()
            },
            EntryFacts {
                sender: Some("somebody".into()),
                ..original.clone()
            },
            EntryFacts {
                tag_base: original.tag_base + 1,
                ..original.clone()
            },
            EntryFacts {
                runner_tag_base: Some(13),
                ..original.clone()
            },
            EntryFacts {
                run_id: Some("changed".into()),
                ..original.clone()
            },
            EntryFacts {
                mid: "new-id".into(),
                ..original.clone()
            },
            EntryFacts {
                notice: original.notice.clone(),
                ..ordinary.clone()
            },
        ] {
            refuse_unchanged(
                &mut session,
                &backend,
                &root.0,
                &[Record::EntryFacts(replacement.into())],
                "replacement cannot add, drop or change",
            )
            .await;
        }
        session.append(&batch[2..], true).await.unwrap();
        session
            .append(
                &[Record::EntryFacts(
                    EntryFacts {
                        tag_base: 7,
                        ..ordinary
                    }
                    .into(),
                )],
                true,
            )
            .await
            .unwrap();

        let reply = assistant("r", 2, said("second answer").content);
        let mut reply_facts = facts(4, &reply, false);
        reply_facts.notice = None;
        reply_facts.mid = step.mid.clone().unwrap();
        session
            .append(
                &[
                    reply,
                    Record::EntryFacts(reply_facts.into()),
                    finished_step(2, false),
                ],
                true,
            )
            .await
            .unwrap();
        let repeated = new_check(&session, 3);
        refuse_unchanged(
            &mut session,
            &backend,
            &root.0,
            &repeated,
            "already has an answer-check step",
        )
        .await;

        session.seal(None, 1_000).await.unwrap();
        assert!(session.head().names(ANSWER_CHECK_FEATURE));
        assert_eq!(
            session.ledger_record(start + 1).await.unwrap().as_ref(),
            Some(&batch[1])
        );
        assert!(session
            .open_log_records()
            .await
            .unwrap()
            .iter()
            .any(|(seq, record)| *seq == start && record == &batch[0]));
        session.close().await.unwrap();
        let mut session = Session::load(&backend, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(session.head().names(ANSWER_CHECK_FEATURE));
        assert_eq!(
            session.operations.run.as_ref().unwrap().answer_check_step,
            Some(2)
        );
        let repeated = new_check(&session, 3);
        refuse_unchanged(
            &mut session,
            &backend,
            &root.0,
            &repeated,
            "already has an answer-check step",
        )
        .await;
        let entries = session.entries(1, usize::MAX).await.unwrap();
        assert_eq!(entries.len(), 4);
        let checked: Vec<_> = entries
            .iter()
            .filter_map(|entry| entry.state.facts.as_deref())
            .filter(|facts| facts.has_answer_check_notice())
            .collect();
        assert_eq!(checked, [original]);
        assert_eq!(
            entries[3].state.facts.as_ref().unwrap().mid,
            step.mid.clone().unwrap()
        );
        session.append(&[end("r")], true).await.unwrap();
    });
}

fn run_input<B: SessionBackend>(
    session: &Session<B>,
    run: &str,
    send: Option<&str>,
) -> [Record; 3] {
    let Record::RunStart(mut start) = start(run, vec![], false) else {
        unreachable!()
    };
    start.send_id = send.map(str::to_owned);
    let Record::Input(mut row) = input(run) else {
        unreachable!()
    };
    row.run_id = run.into();
    let row = Record::Input(row);
    let mut entry = entry_facts(
        &row,
        session.conversation.placed + 1,
        session.message_id(2),
        Some(5),
        14,
        true,
    );
    entry.run_id = Some(run.into());
    [
        Record::RunStart(start),
        row,
        Record::EntryFacts(entry.into()),
    ]
}

#[test]
fn answer_check_floor_blocks_late_facts_but_real_seal_and_revert_copy_them() {
    use crate::session::{moves::Export, Reverted};

    block_on(async {
        for marked in [false, true] {
            let root = Root::new(&format!("answer-check-copied-facts-{marked}"));
            let store = root.0.join("source");
            let backend = LocalBackend::new(&store);
            let key = deployment(Cipher::None);
            let mut session = Session::create(&backend, addr(), triple(), &key, false)
                .await
                .unwrap();
            run_at_natural_end(&mut session, false).await;
            let earlier = if marked {
                let batch = new_check(&session, 2);
                session.append(&batch, true).await.unwrap();
                session
                    .append(&[finished_step(2, false)], true)
                    .await
                    .unwrap();
                batch[2].clone()
            } else {
                Record::EntryFacts(
                    session
                        .conversation
                        .window_entry(1)
                        .unwrap()
                        .1
                        .facts
                        .clone()
                        .unwrap(),
                )
            };
            let Record::EntryFacts(earlier_facts) = &earlier else {
                unreachable!()
            };
            session.append(&[end("r")], true).await.unwrap();

            let kept = run_input(&session, "kept", None);
            let cut = session.append(&kept, true).await.unwrap() + 1;
            // While the earlier row is still in the window, writing its identical facts after
            // the cut is legal. The new open log will carry the record but not its target row.
            let later = session
                .append(std::slice::from_ref(&earlier), true)
                .await
                .unwrap();
            session.append(&[end("kept")], true).await.unwrap();
            let removed = run_input(&session, "removed", None);
            let Record::EntryFacts(target) = &removed[2] else {
                unreachable!()
            };
            session.append(&removed, true).await.unwrap();
            session.append(&[end("removed")], true).await.unwrap();

            session.seal(Some(cut), 1_000).await.unwrap();
            assert!(earlier_facts.ordinal < session.conversation.window_start());
            session.close().await.unwrap();
            let mut session = Session::load(&backend, addr(), &triple(), &key)
                .await
                .unwrap();
            assert!(session
                .open_log_records()
                .await
                .unwrap()
                .contains(&(later, earlier.clone())));
            assert_eq!(session.head().names(ANSWER_CHECK_FEATURE), marked);
            let replacement = Record::EntryFacts(
                EntryFacts {
                    notice: None,
                    ..earlier_facts.as_ref().clone()
                }
                .into(),
            );
            if marked {
                refuse_unchanged(
                    &mut session,
                    &backend,
                    &store,
                    std::slice::from_ref(&earlier),
                    "below the window",
                )
                .await;
                refuse_unchanged(
                    &mut session,
                    &backend,
                    &store,
                    &[replacement],
                    "below the window",
                )
                .await;
            } else {
                let placed = session.conversation.placed;
                session.append(&[replacement], true).await.unwrap();
                assert_eq!(session.conversation.placed, placed);
                assert!(session
                    .conversation
                    .window_entry(earlier_facts.ordinal)
                    .is_none());
                assert!(!session.head().names(ANSWER_CHECK_FEATURE));
            }
            let resend = run_input(&session, "resent", Some("send-resent"));
            assert!(matches!(
                session
                    .revert(&target.mid, resend.into(), None, 2_000)
                    .await
                    .unwrap(),
                Reverted::Applied { .. }
            ));
            session.close().await.unwrap();

            let mut session = Session::load(&backend, addr(), &triple(), &key)
                .await
                .unwrap();
            assert!(session
                .open_log_records()
                .await
                .unwrap()
                .contains(&(later, earlier.clone())));
            assert_eq!(session.head().names(ANSWER_CHECK_FEATURE), marked);
            assert_eq!(
                session.entries(earlier_facts.ordinal, 1).await.unwrap()[0]
                    .state
                    .facts
                    .as_deref(),
                Some(earlier_facts.as_ref())
            );
            assert_eq!(
                session.operations.run.as_ref().unwrap().answer_check_step,
                None
            );
            session.append(&[end("resent")], true).await.unwrap();
            session.close().await.unwrap();

            let (_, version) = backend.read_head(&addr()).await.unwrap().unwrap();
            let export = Export::pinned(&backend, &addr(), version, "durable", &key)
                .await
                .unwrap();
            let staged = root.0.join("staged");
            let destination = root.0.join("destination");
            let class_root = destination.join("session-store-durable");
            export.stage(&staged, &addr(), &key).await.unwrap();
            export
                .activate(&staged, &class_root, &addr(), &key, &destination)
                .unwrap();
            let receiver = LocalBackend::for_state_root(&class_root, &destination);
            let moved = Session::load(&receiver, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_eq!(moved.head().names(ANSWER_CHECK_FEATURE), marked);
            for floor in [&store, &destination] {
                assert_eq!(
                    floor::read_floor(&floor.join(FEATURE_FLOOR_FILENAME))
                        .unwrap()
                        .contains(ANSWER_CHECK_FEATURE),
                    marked,
                );
            }
            assert_eq!(
                moved.entries(earlier_facts.ordinal, 1).await.unwrap()[0]
                    .state
                    .facts
                    .as_ref()
                    .unwrap()
                    .mid,
                earlier_facts.mid
            );
        }
    });
}

#[cfg(feature = "fs-override")]
#[test]
fn answer_check_floor_and_head_survive_a_failed_log_append() {
    block_on(async {
        let root = Root::new("answer-check-before-log-write");
        let backend = LocalBackend::new(&root.0);
        let key = deployment(Cipher::XChaCha20Poly1305);
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        run_at_natural_end(&mut session, false).await;
        let batch = new_check(&session, 2);
        assert_eq!(floors(&root.0), [None, None]);
        assert!(!session.head().names(ANSWER_CHECK_FEATURE));

        crate::backend::fill_disk_for_next_append_for_test();
        assert!(matches!(
            session.append(&batch, true).await,
            Err(SessionError::Backend(_))
        ));
        assert!(session.poisoned(), "the failed append reached the log");
        let [Some(_), Some(_)] = floors(&root.0) else {
            panic!("the floor must precede the log write")
        };
        assert!(floor::read_floor(&root.0.join(FEATURE_FLOOR_FILENAME))
            .unwrap()
            .contains(ANSWER_CHECK_FEATURE));
        drop(session);

        let reopened = Session::load(&backend, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(reopened.head().names(ANSWER_CHECK_FEATURE));
        let run = reopened.operations.run.as_ref().unwrap();
        assert_eq!(run.answer_check_step, None);
        assert_eq!(
            run.resolution(),
            Resolution::Idle(RunFinishReason::Completed)
        );
        assert_eq!(reopened.entries(1, usize::MAX).await.unwrap().len(), 2);
    });
}
