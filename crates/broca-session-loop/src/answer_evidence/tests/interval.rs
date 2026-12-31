use std::collections::BTreeMap;
use std::io;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use broca_session_store::backend::{BackendError, LocalBackend, MemoryBackend, Version};
use broca_session_store::codec::Id128;
use broca_session_store::idindex::IdKind;
use broca_session_store::record::{Event, Resumed, StructuredResult, ViewRef};
use broca_session_store::session::{Carry, Cold, SessionError};

use super::super::{interval as reader, ReadError, Reason};
use super::replies::{batch, batch_end, intent, outcome, success};
use super::*;

fn fact(ordinal: u64, mid: &str, native: bool) -> Record {
    Record::EntryFacts(facts(ordinal, mid, Some(RUN), native).into())
}

fn person_facts(ordinal: u64, mid: &str, stamp: Option<&str>, native: bool) -> EntryFacts {
    let mut row = facts(ordinal, mid, stamp, native);
    row.sender = Some(PERSON.into());
    row.marks = Some(json!({"notice": false}).into());
    row
}

fn person_start(contract: bool) -> Record {
    let mut start = opening(RUN, contract);
    start.principal = Some(principal(PERSON));
    start.message_marks = Some(json!({"notice": false}));
    Record::RunStart(start)
}

async fn append<B: SessionBackend>(session: &mut Session<B>, records: &[Record]) -> u64 {
    session.append(records, true).await.unwrap()
}

async fn previous<B: SessionBackend>(session: &mut Session<B>, contract: bool) {
    append(
        session,
        &[
            start(PREVIOUS, contract),
            input(PREVIOUS, Role::User, Placement::RunInput),
            Record::EntryFacts(person_facts(1, "earlier-run", Some(PREVIOUS), false).into()),
            input(PREVIOUS, Role::System, Placement::RunInput),
            Record::EntryFacts(facts(2, "earlier-system", Some(PREVIOUS), false).into()),
            end(PREVIOUS),
        ],
    )
    .await;
}

fn files(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn collect(dir: &Path, snapshot: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                collect(&entry.path(), snapshot);
            } else {
                let path = entry.path();
                snapshot.insert(path.clone(), std::fs::read(&path).unwrap());
            }
        }
    }
    let mut snapshot = BTreeMap::new();
    collect(root, &mut snapshot);
    snapshot
}

async fn projection<B: SessionBackend>(
    session: &Session<B>,
) -> BTreeMap<u64, reader::PlacementEvidence> {
    let position = (session.position(), session.next_seq());
    let evidence = reader::read(session, RUN, |_, _, _| {})
        .await
        .unwrap()
        .unwrap();
    assert_eq!((session.position(), session.next_seq()), position);
    evidence
}

async fn pad_to<B: SessionBackend>(session: &mut Session<B>, seq: u64) {
    let event = Record::Event(Event {
        name: "padding".into(),
        run_id: None,
        body: None,
    });
    let count = usize::try_from(seq.checked_sub(session.next_seq()).unwrap()).unwrap();
    append(session, &vec![event; count]).await;
    assert_eq!(session.next_seq(), seq);
}

async fn sealed_pages(cipher: Cipher, contract: bool) {
    let fixture = Fixture::new(cipher);
    let dir =
        broca_test_support::scratch_root().join(format!("evidence-pages-{cipher:?}-{contract}"));
    let backend = LocalBackend::new(&dir);
    let mut writer = fixture.create(&backend).await;
    previous(&mut writer, contract).await;
    let start_seq = append(&mut writer, &[person_start(contract)]).await;
    append(
        &mut writer,
        &[Record::Resumed(Resumed {
            terminal_batch: None,
            run_id: RUN.into(),
            resumed_from_seq: start_seq,
            messages: 2,
            model_steps: 0,
            tool_results: 0,
            redone: Vec::new(),
            indeterminate: Vec::new(),
        })],
    )
    .await;
    pad_to(&mut writer, start_seq + 126).await;
    let first = append(
        &mut writer,
        &[
            input(RUN, Role::User, Placement::RunInput),
            input(RUN, Role::User, Placement::RunInput),
            Record::EntryFacts(person_facts(4, "second-input", Some(RUN), false).into()),
            // The cut checks that the batch has two facts records, not that they name two
            // different ordinals. Restate the second input without filling the first one's gap.
            Record::EntryFacts(person_facts(4, "second-input", Some(RUN), false).into()),
        ],
    )
    .await;
    let second = first + 1;
    assert_eq!(second, start_seq + 127);
    pad_to(&mut writer, start_seq + 254).await;
    let step_start_seq = append(&mut writer, &[Record::StepStart(step_start(1))]).await;
    let mut answer_facts = facts(5, "assistant", Some(RUN), true);
    answer_facts.generated_under = Some(
        ViewRef {
            version: 3,
            checksum: "view".into(),
        }
        .into(),
    );
    let answer = Candidate {
        mid: "assistant".into(),
        ordinal: 5,
        step_id: 1,
        step_start_seq,
        attempt_seq: None,
        generated_under: answer_facts.generated_under.clone(),
    };
    let [first_reply, first_outcome] = success("paged", "repeat");
    let [second_reply, _] = success("paged", "repeat");
    let mut second_outcome = outcome("paged", "repeat");
    second_outcome.call_key = Some("writer:duplicate".into());
    let turn = append(
        &mut writer,
        &[
            assistant(
                1,
                vec![
                    text("prefix"),
                    call("repeat", "answer"),
                    call("repeat", "other"),
                ],
                false,
            ),
            Record::EntryFacts(answer_facts.into()),
            batch(1, "paged", &["repeat", "repeat"]),
            intent("paged", "repeat", "writer:original"),
            first_reply,
            first_outcome,
            second_reply,
            Record::ToolOutcome(second_outcome),
            fact(6, "results", false),
            batch_end("paged"),
        ],
    )
    .await;

    let active_files = files(&dir);
    assert!(!active_files.is_empty());
    let expected = projection(&writer).await;
    let plan = people(&[PERSON]);
    let expected_query = || proven("second-input", 4, vec![answer.clone()]);
    assert_query(&writer, "answer", &plan, expected_query()).await;
    assert_eq!(files(&dir), active_files);
    assert_eq!(
        expected.keys().copied().collect::<Vec<_>>(),
        [first, second, turn, turn + 6]
    );
    assert_eq!(
        expected[&first],
        reader::PlacementEvidence {
            ordinal: 3,
            facts: None
        }
    );
    assert_eq!(
        expected[&second],
        reader::PlacementEvidence {
            ordinal: 4,
            facts: Some(reader::Facts {
                mid: "second-input".into(),
                sender: Some(PERSON.into()),
                marks: Some(json!({"notice": false}).into()),
                native: false,
                generated_under: None,
            }),
        }
    );
    assert_eq!(expected[&turn].ordinal, 5);
    let answer = expected[&turn].facts.as_ref().unwrap();
    assert_eq!(answer.mid, "assistant");
    assert!(answer.native);
    assert_eq!(answer.generated_under.as_deref().unwrap().version, 3);
    assert_eq!(expected[&(turn + 6)].ordinal, 6);
    assert_eq!(expected[&(turn + 6)].facts.as_ref().unwrap().mid, "results");
    assert!(matches!(
        reader::read(&writer, PREVIOUS, |_, _, _| panic!("wrong run was read")).await,
        Err(ReadError::WrongRun)
    ));
    assert!(matches!(
        candidates(&writer, PREVIOUS, "answer", &plan).await,
        Err(ReadError::WrongRun)
    ));

    append(
        &mut writer,
        &[
            Record::StructuredResult(StructuredResult {
                run_id: RUN.into(),
                result: json!(42),
            }),
            end(RUN),
        ],
    )
    .await;
    assert!(writer.operations.run.as_ref().unwrap().finished.is_some());
    let finished_files = files(&dir);
    assert_eq!(projection(&writer).await, expected);
    assert_query(&writer, "answer", &plan, expected_query()).await;
    assert_eq!(files(&dir), finished_files);

    let sealed = writer.seal(Some(turn), 50).await.unwrap();
    assert!(sealed.ledger_records > 128);
    assert!(sealed.transcript_records > 0);
    let persisted = files(&dir);
    let view_backend = LocalBackend::new(&dir);
    let view = fixture.view(&view_backend).await;
    assert_eq!(view.position(), writer.position());
    assert_eq!(view.kept_run_start(RUN), None);
    let lookup = view.find_id(IdKind::RunId, RUN).await.unwrap();
    assert_eq!(lookup.len(), 4);
    assert!(matches!(lookup[0], (_, Record::RunStart(_))));
    assert!(matches!(lookup[1], (_, Record::Resumed(_))));
    assert!(matches!(lookup[2], (_, Record::StructuredResult(_))));
    assert!(matches!(lookup[3], (_, Record::RunEnd(_))));
    let position = (view.position(), view.next_seq());
    let mut last = start_seq - 1;
    let actual = reader::read(&*view, RUN, |seq, record, _| {
        if last == start_seq - 1 {
            assert_eq!(seq, start_seq);
            assert!(matches!(record, Record::RunStart(_)));
        }
        assert!(seq > last && seq < position.1);
        last = seq;
    })
    .await
    .unwrap()
    .unwrap();
    assert!(last >= turn + 4);
    assert_eq!(actual, expected);
    assert_query(&view, "answer", &plan, expected_query()).await;
    assert_eq!((view.position(), view.next_seq()), position);
    assert_eq!(files(&dir), persisted);
    drop(view);
    drop(view_backend);

    // Give the cold step timed open records; a ledger-only seal does not invent activity.
    let cut = writer.cold(100, 1, &Carry::default()).await.unwrap();
    assert!(matches!(cut, Cold::Applied { pruned: true, .. }));
    writer.close().await.unwrap();
    drop(backend);
    let cold_files = files(&dir);
    let cold = fixture.view(LocalBackend::new(&dir)).await;
    assert_eq!(projection(&cold).await, expected);
    assert_query(&cold, "answer", &plan, expected_query()).await;
    assert_eq!(files(&dir), cold_files);
}

#[tokio::test]
async fn sealed_multi_page_plain() {
    for contract in [false, true] {
        sealed_pages(Cipher::None, contract).await;
    }
}

#[tokio::test]
async fn sealed_multi_page_encrypted() {
    for contract in [false, true] {
        sealed_pages(Cipher::XChaCha20Poly1305, contract).await;
    }
}

async fn counted_turn(contract: bool, with_episode: bool) -> (Vec<u64>, Vec<u64>) {
    let fixture = Fixture::new(Cipher::None);
    let backend = MemoryBackend::default();
    let mut writer = fixture.create(&backend).await;
    previous(&mut writer, contract).await;
    let placement = if with_episode {
        Placement::RunInput
    } else {
        Placement::Steer
    };
    append(
        &mut writer,
        &[
            start(RUN, contract),
            input(RUN, Role::Assistant, placement),
            fact(3, "supplied-history", false),
        ],
    )
    .await;
    let receipt = append(&mut writer, &[steer(Some(principal(PERSON)), None)]).await;
    append(
        &mut writer,
        &[
            linked_input(Placement::Steer, Some(receipt), None),
            entry_facts(4, "person", Some(RUN), Some(PERSON), None),
            assistant(1, vec![text("answer without calls")], false),
            fact(5, "no-calls", true),
            assistant(
                2,
                vec![text("finalizing"), call("never-run", "answer")],
                true,
            ),
            fact(6, "finalized", true),
        ],
    )
    .await;
    let step_start_seq = append(&mut writer, &[Record::StepStart(step_start(3))]).await;
    let [first_reply, first_outcome] = success("reserved", "duplicate");
    append(
        &mut writer,
        &[
            assistant(
                3,
                vec![call("duplicate", "answer"), call("duplicate", "answer")],
                false,
            ),
            fact(7, "reserved", true),
            batch(3, "reserved", &["duplicate", "duplicate"]),
            intent("reserved", "duplicate", "writer:original"),
            first_reply,
            first_outcome,
        ],
    )
    .await;
    assert_eq!(
        writer
            .conversation
            .episodes
            .iter()
            .any(|episode| episode.run_id == RUN),
        with_episode
    );
    assert_eq!(writer.conversation.placed, 6);
    assert!(writer.conversation.open_tool_turn().is_some());
    let plan = people(&[PERSON]);
    let query = || {
        proven(
            "person",
            4,
            vec![Candidate {
                mid: "reserved".into(),
                ordinal: 7,
                step_id: 3,
                step_start_seq,
                attempt_seq: None,
                generated_under: None,
            }],
        )
    };
    assert_query(&writer, "answer", &plan, query()).await;
    let open = projection(&writer).await;
    let view = fixture.view(&backend).await;
    assert_eq!(projection(&view).await, open);
    assert_query(&view, "answer", &plan, query()).await;
    assert_eq!(
        open.last_key_value().unwrap().1.facts.as_ref().unwrap().mid,
        "reserved"
    );

    let [second_reply, _] = success("reserved", "duplicate");
    let mut second_outcome = outcome("reserved", "duplicate");
    second_outcome.call_key = Some("writer:duplicate".into());
    append(
        &mut writer,
        &[
            second_reply,
            Record::ToolOutcome(second_outcome),
            fact(8, "results", false),
            batch_end("reserved"),
        ],
    )
    .await;
    assert_eq!(writer.conversation.placed, 8);
    assert!(writer.conversation.open_tool_turn().is_none());
    let closed = projection(&writer).await;
    assert_query(&writer, "answer", &plan, query()).await;
    for view in fixture.sealed_and_cold(&backend, writer).await {
        assert_eq!(projection(&view).await, closed);
        assert_query(&view, "answer", &plan, query()).await;
    }
    assert!(open.iter().all(|(seq, row)| closed.get(seq) == Some(row)));
    (
        open.values().map(|row| row.ordinal).collect(),
        closed.values().map(|row| row.ordinal).collect(),
    )
}

#[tokio::test]
async fn both_bases_count_a_nonfirst_run_with_an_open_then_closed_turn() {
    for contract in [false, true] {
        let with_episode = counted_turn(contract, true).await;
        let without_episode = counted_turn(contract, false).await;
        assert_eq!(with_episode, (vec![3, 4, 5, 6, 7], vec![3, 4, 5, 6, 7, 8]));
        assert_eq!(without_episode, with_episode);
    }
}

#[tokio::test]
async fn first_facts_cannot_be_repaired_by_restating_the_run_stamp_on_either_layout() {
    for contract in [false, true] {
        let fixture = Fixture::new(Cipher::None);
        let backend = MemoryBackend::default();
        let mut writer = fixture.create(&backend).await;
        let start_seq = append(
            &mut writer,
            &[
                person_start(contract),
                input(RUN, Role::User, Placement::RunInput),
                input(RUN, Role::User, Placement::RunInput),
                input(RUN, Role::User, Placement::RunInput),
                Record::EntryFacts(person_facts(2, "wrong-stamp", Some(PREVIOUS), false).into()),
                Record::EntryFacts(person_facts(3, "no-stamp", None, false).into()),
                Record::EntryFacts(person_facts(1, "original", Some(RUN), false).into()),
                Record::EntryFacts(person_facts(1, "not-the-first", Some(RUN), false).into()),
                Record::EntryFacts(person_facts(2, "wrong-stamp", Some(RUN), false).into()),
                Record::EntryFacts(person_facts(3, "no-stamp", Some(RUN), false).into()),
                assistant(1, vec![call("c", "answer")], false),
                Record::EntryFacts(person_facts(4, "unstamped-reply", None, true).into()),
                Record::EntryFacts(person_facts(4, "unstamped-reply", Some(RUN), true).into()),
                reply("c"),
                Record::EntryFacts(
                    person_facts(5, "wrong-stamp-results", Some(PREVIOUS), false).into(),
                ),
                Record::EntryFacts(person_facts(5, "wrong-stamp-results", Some(RUN), false).into()),
            ],
        )
        .await;
        assert_eq!(writer.operations.on_contract(), contract);
        let rows = projection(&writer).await;
        let expected = Outcome::Unproven {
            reason: Reason::PlacementFacts,
        };
        assert_query(&writer, "answer", &people(&[PERSON]), expected.clone()).await;
        assert_eq!(
            rows[&(start_seq + 1)].facts.as_ref().unwrap().mid,
            "original"
        );
        for (seq_offset, ordinal) in [(2, 2), (3, 3), (10, 4), (13, 5)] {
            assert_eq!(
                rows[&(start_seq + seq_offset)],
                reader::PlacementEvidence {
                    ordinal,
                    facts: None
                }
            );
        }
        for view in fixture.sealed_and_cold(&backend, writer).await {
            assert_eq!(projection(&view).await, rows);
            assert_query(&view, "answer", &people(&[PERSON]), expected.clone()).await;
        }
    }
}

#[tokio::test]
async fn ordinal_base_gap_wins_over_missing_placement_facts() {
    for contract in [false, true] {
        ordinal_base_gap_wins_over_missing_placement_facts_on_layout(contract).await;
    }
}

async fn ordinal_base_gap_wins_over_missing_placement_facts_on_layout(contract: bool) {
    let fixture = Fixture::new(Cipher::None);
    let backend = MemoryBackend::default();
    let mut writer = fixture.create(&backend).await;
    previous(&mut writer, false).await;
    let start_seq = append(
        &mut writer,
        &[
            start(RUN, contract),
            input(RUN, Role::User, Placement::RunInput),
        ],
    )
    .await;
    let seq = start_seq + 1;
    assert_eq!(
        projection(&writer).await[&seq],
        reader::PlacementEvidence {
            ordinal: 3,
            facts: None
        }
    );

    // A real append keeps the Episode start and the placed count consistent. Change only the
    // conversation state to exercise the damaged states the reader should reject.
    let episode = writer.conversation.episodes.last_mut().unwrap();
    assert_eq!(episode.run_id, RUN);
    episode.start += 1;
    assert_query(
        &writer,
        "answer",
        &people(&[PERSON]),
        Outcome::Unproven {
            reason: Reason::OrdinalBase,
        },
    )
    .await;
    let Err(reason) = reader::read(&writer, RUN, |_, _, _| {}).await.unwrap() else {
        panic!("bad Episode base accepted")
    };
    assert_eq!(
        Reason::first_surviving(
            [(seq, Reason::PlacementFacts), (seq + 1, reason)],
            Some(seq)
        ),
        Some(Reason::OrdinalBase)
    );

    writer.conversation.episodes.clear();
    writer.conversation.placed = 0;
    assert!(matches!(
        reader::read(&writer, RUN, |_, _, _| {}).await,
        Ok(Err(Reason::OrdinalBase))
    ));
    assert_query(
        &writer,
        "answer",
        &people(&[PERSON]),
        Outcome::Unproven {
            reason: Reason::OrdinalBase,
        },
    )
    .await;
}

#[test]
fn reasons_prioritize_global_base_then_stored_position_then_variant() {
    use Reason::*;
    let ranked = [
        OrdinalBase,
        PlacementFacts,
        QueueOccurrence,
        Marks,
        Identity,
        RideJoin,
        CallEvidence,
    ];
    for pair in ranked.windows(2) {
        assert_eq!(
            Reason::first_surviving([(129, pair[1]), (129, pair[0])], None),
            Some(pair[0])
        );
    }
    for offset in [0, 1, 128] {
        let old = (126 + offset, PlacementFacts);
        let first = (127 + offset, Marks);
        let later = (128 + offset, QueueOccurrence);
        assert_eq!(
            Reason::first_surviving([later, old, first], Some(first.0)),
            Some(Marks)
        );
        assert_eq!(
            Reason::first_surviving([first, old, later], Some(later.0)),
            Some(QueueOccurrence)
        );
        assert_eq!(
            Reason::first_surviving([later, first, old], Some(later.0 + 1)),
            None
        );
        assert_eq!(
            Reason::first_surviving([later, (old.0, OrdinalBase)], Some(later.0)),
            Some(OrdinalBase)
        );
    }
}

#[test]
fn missing_run_start_is_not_replaced_by_another_indexed_record() {
    // The operational state cannot name a run that did not start. Test the selection at the
    // index boundary with each of the other record kinds that the run-id index finds.
    let result = reader::select_start(vec![
        (
            201,
            Record::Resumed(Resumed {
                terminal_batch: None,
                run_id: RUN.into(),
                resumed_from_seq: 200,
                messages: 1,
                model_steps: 0,
                tool_results: 0,
                redone: Vec::new(),
                indeterminate: Vec::new(),
            }),
        ),
        (
            202,
            Record::StructuredResult(StructuredResult {
                run_id: RUN.into(),
                result: json!(42),
            }),
        ),
        (203, end(RUN)),
    ]);
    assert!(matches!(result, Err(ReadError::MissingRunStart)));
}

#[tokio::test]
async fn released_writer_retains_tool_evidence_without_reading_content_back() {
    for (contract, cipher) in [(false, Cipher::None), (true, Cipher::XChaCha20Poly1305)] {
        released_writer(contract, cipher).await;
    }
}

async fn released_writer(contract: bool, cipher: Cipher) {
    let fixture = Fixture::new(cipher);
    let backend = MemoryBackend::default();
    let mut writer = fixture.create(&backend).await;
    let [result, outcome] = success("released", "c");
    let start = append(
        &mut writer,
        &[
            person_start(contract),
            input(RUN, Role::User, Placement::RunInput),
            Record::EntryFacts(person_facts(1, "source", Some(RUN), false).into()),
            Record::StepStart(step_start(1)),
            assistant(1, vec![text("before call"), call("c", "answer")], false),
            fact(2, "reply", true),
            batch(1, "released", &["c"]),
            intent("released", "c", "writer:released"),
            result,
            outcome,
            fact(3, "results", false),
            batch_end("released"),
            input(RUN, Role::User, Placement::BudgetNudge),
            fact(4, "after turn", false),
        ],
    )
    .await;

    let reads_before = (backend.log_bytes_read(), backend.object_reads());
    let plan = people(&[PERSON]);
    let answer = || {
        proven(
            "source",
            1,
            vec![Candidate {
                mid: "reply".into(),
                ordinal: 2,
                step_id: 1,
                step_start_seq: start + 3,
                attempt_seq: None,
                generated_under: None,
            }],
        )
    };
    assert_query(&writer, "answer", &plan, answer()).await;
    let observe = |released| {
        move |_, record: &Record, ordinal| match record {
            Record::Assistant(assistant) => {
                let ContentBlock::ToolCall(call) = &assistant.message.content[1] else {
                    panic!("lost call block")
                };
                assert_eq!(call.tool_name, "answer");
                assert_eq!(call.tool_call_id.0, "c");
                assert_eq!(call.input.is_released(), released);
                assert_eq!(ordinal, Some(2));
            }
            Record::ToolReply(reply) => {
                assert_eq!(reply.result.tool_call_id.0, "c");
                assert!(!reply.result.is_error);
                let ToolOutput::Text { text } = &reply.result.output else {
                    panic!("lost text result kind")
                };
                assert_eq!(text.is_released(), released);
                assert_eq!(ordinal, Some(3));
            }
            _ => {}
        }
    };
    let expected = reader::read(&writer, RUN, observe(false))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        expected.values().map(|row| row.ordinal).collect::<Vec<_>>(),
        [1, 2, 3, 4]
    );

    writer.release(&[(2, vec![1]), (3, vec![0])]);
    assert_eq!(writer.conversation.released_ordinals(), [2, 3]);
    let actual = reader::read(&writer, RUN, observe(true))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(actual, expected);
    assert_query(&writer, "answer", &plan, answer()).await;
    assert_eq!(
        (backend.log_bytes_read(), backend.object_reads()),
        reads_before
    );
}

#[tokio::test]
async fn sealed_view_propagates_the_backend_error_from_the_interval() {
    for contract in [false, true] {
        sealed_view_propagates_the_backend_error_from_the_interval_on_layout(contract).await;
    }
}

async fn sealed_view_propagates_the_backend_error_from_the_interval_on_layout(contract: bool) {
    let fixture = Fixture::new(Cipher::None);
    let backend = MemoryBackend::default();
    let mut writer = fixture.create(&backend).await;
    let start_seq = append(
        &mut writer,
        &[
            start(RUN, contract),
            input(RUN, Role::User, Placement::RunInput),
            fact(1, "sealed input", false),
            assistant(1, vec![text("kept answer")], false),
            fact(2, "kept answer", true),
            end(RUN),
        ],
    )
    .await;
    let sealed = writer.seal(Some(start_seq + 3), 50).await.unwrap();
    assert_eq!(sealed.transcript_records, 2);
    let fault = ReadGate {
        inner: &backend,
        armed: AtomicBool::new(false),
    };
    let view = fixture.view(&fault).await;
    assert_eq!(projection(&view).await.len(), 2);
    // Load another view before arming; no successful interval read has warmed its caches.
    let view = fixture.view(&fault).await;
    fault.armed.store(true, Ordering::SeqCst);
    assert_eq!(
        reader::select_start(view.find_id(IdKind::RunId, RUN).await.unwrap()).unwrap(),
        start_seq
    );
    let error = candidates(&*view, RUN, "answer", &[]).await.unwrap_err();
    let ReadError::Store(SessionError::Backend(BackendError::Io(error))) = error else {
        panic!("interval did not return the backend error: {error:?}");
    };
    assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
    assert_eq!(error.to_string(), "sealed transcript unavailable");
}

struct ReadGate<'a> {
    inner: &'a MemoryBackend,
    armed: AtomicBool,
}

impl ReadGate<'_> {
    fn check(&self, name: &str) -> Result<(), BackendError> {
        if self.armed.load(Ordering::SeqCst) && name.ends_with("/t") {
            return Err(
                io::Error::new(io::ErrorKind::BrokenPipe, "sealed transcript unavailable").into(),
            );
        }
        Ok(())
    }
}

impl SessionBackend for ReadGate<'_> {
    async fn read_head(&self, s: &SessionAddr) -> Result<Option<(Vec<u8>, Version)>, BackendError> {
        self.inner.read_head(s).await
    }

    async fn read_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        range: Range<u64>,
    ) -> Result<Vec<u8>, BackendError> {
        self.inner.read_log(s, log, range).await
    }

    async fn log_end(&self, s: &SessionAddr, log: &Id128) -> Result<u64, BackendError> {
        self.inner.log_end(s, log).await
    }

    async fn get_object(
        &self,
        s: &SessionAddr,
        name: &str,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        self.check(name)?;
        self.inner.get_object(s, name).await
    }

    async fn object_size(&self, s: &SessionAddr, name: &str) -> Result<Option<u64>, BackendError> {
        self.check(name)?;
        self.inner.object_size(s, name).await
    }

    async fn get_object_range(
        &self,
        s: &SessionAddr,
        name: &str,
        range: Range<u64>,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        self.check(name)?;
        self.inner.get_object_range(s, name, range).await
    }

    async fn get_setup(&self, _: &str) -> Result<Option<Vec<u8>>, BackendError> {
        panic!("interval fixture does not read setup")
    }

    async fn list_setup(&self) -> Result<Vec<String>, BackendError> {
        panic!("interval fixture does not read setup")
    }

    async fn write_head(
        &self,
        _: &SessionAddr,
        _: &[u8],
        _: Option<Version>,
        _: Version,
    ) -> Result<Version, BackendError> {
        panic!("view cannot write")
    }

    async fn create_log(&self, _: &SessionAddr, _: &Id128, _: Version) -> Result<(), BackendError> {
        panic!("view cannot write")
    }

    async fn append_log(
        &self,
        _: &SessionAddr,
        _: &Id128,
        _: &[u8],
        _: u64,
        _: Version,
        _: bool,
    ) -> Result<u64, BackendError> {
        panic!("view cannot write")
    }

    async fn truncate_log(
        &self,
        _: &SessionAddr,
        _: &Id128,
        _: u64,
        _: u64,
        _: Version,
    ) -> Result<(), BackendError> {
        panic!("view cannot write")
    }

    async fn delete_log(&self, _: &SessionAddr, _: &Id128, _: Version) -> Result<(), BackendError> {
        panic!("view cannot write")
    }

    async fn put_object(
        &self,
        _: &SessionAddr,
        _: &str,
        _: &[u8],
        _: Version,
    ) -> Result<(), BackendError> {
        panic!("view cannot write")
    }

    async fn sync_objects(
        &self,
        _: &SessionAddr,
        _: &Id128,
        _: Version,
    ) -> Result<(), BackendError> {
        panic!("view cannot write")
    }

    async fn delete_object(
        &self,
        _: &SessionAddr,
        _: &str,
        _: Version,
    ) -> Result<(), BackendError> {
        panic!("view cannot write")
    }

    async fn delete_change(
        &self,
        _: &SessionAddr,
        _: &Id128,
        _: Version,
    ) -> Result<(), BackendError> {
        panic!("view cannot write")
    }

    async fn delete_session(&self, _: &SessionAddr, _: Version) -> Result<(), BackendError> {
        panic!("view cannot write")
    }

    async fn put_setup(&self, _: &str, _: &[u8]) -> Result<(), BackendError> {
        panic!("view cannot write")
    }
}
