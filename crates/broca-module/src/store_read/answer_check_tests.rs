use std::sync::Arc;

use broca_protocol::content::{ContentBlock, Message, Role};
use broca_protocol::RunId;
use broca_session_loop::entries::{with_facts, OpenCalls, Placing, Tags};
use broca_session_loop::parts::MemoryParts;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::{Input, Placement, Record, StepStart, TagRange};
use broca_session_store::session::{Carry, Session};
use broca_session_store::synthetic::{Runs, Shape};
use cortexkit_role_llm_runner::tag_read::{TagReadAnswer, TagReadRequest};
use serde_json::{json, Value};

use crate::store_reads::PageRequest;

const RUN: &str = "run";
const CHECK: &str = "Send the person your answer now.";
const FIRST_ANSWER: &str = "Here is my first answer.";
const NEW_ANSWER: &str = "Here is the revised answer.";

type Stored<'a> = Session<&'a MemoryBackend>;

struct Fixture {
    backend: MemoryBackend,
    key: DeploymentKey,
    address: SessionAddr,
    triple: SessionTriple,
}

impl Fixture {
    fn new() -> Self {
        Self {
            backend: MemoryBackend::default(),
            key: DeploymentKey::new(1, &[5; 32]),
            address: SessionAddr("0123456789abcdef".into()),
            triple: SessionTriple {
                project_root: "/project".into(),
                harness: "broca".into(),
                session: "answer-check-proof".into(),
            },
        }
    }

    async fn create(&self) -> Stored<'_> {
        Session::create(
            &self.backend,
            self.address.clone(),
            self.triple.clone(),
            &self.key,
            false,
        )
        .await
        .unwrap()
    }

    async fn reopen(&self) -> Stored<'_> {
        Session::load(&self.backend, self.address.clone(), &self.triple, &self.key)
            .await
            .unwrap()
    }
}

fn text(role: Role, text: &str) -> Arc<Message> {
    Message::new(role, vec![ContentBlock::Text { text: text.into() }]).into()
}

async fn first_answer(session: &mut Stored<'_>, entries: bool) -> (String, Vec<Record>) {
    let mut runs = Runs::new(&Shape::production(0), 0);
    let mut batch = runs.start(RUN).concat();
    let Record::RunStart(start) = &mut batch[0] else {
        panic!("run start")
    };
    start.compaction_plan_version = entries.then_some(5);
    let mut finish = runs.finish(RUN, 1);
    let end = finish.pop().unwrap();
    batch.extend(finish.concat());
    let mut mid = None;
    for record in &mut batch {
        match record {
            Record::Assistant(assistant) => assistant.message = text(Role::Assistant, FIRST_ANSWER),
            Record::EntryFacts(facts) => {
                let facts = Arc::make_mut(facts);
                facts.tag_base = if entries { facts.ordinal - 1 } else { 0 };
                facts.render_tags = entries;
                if facts.ordinal == 2 {
                    mid = Some(facts.mid.clone());
                }
            }
            _ => {}
        }
    }
    session.append(&batch, true).await.unwrap();
    (mid.unwrap(), end)
}

fn place(session: &Stored<'_>, records: Vec<Record>, entries: bool) -> Vec<Record> {
    with_facts(
        records,
        &Placing {
            conversation: &session.conversation,
            operations: &session.operations,
            calls: &OpenCalls::default(),
            first_seq: session.next_seq(),
            prefix: &session.message_id_prefix(),
            session: "answer-check-proof",
            tags: Tags {
                entries,
                ..Tags::default()
            },
            view: None,
            rich_ui: None,
            reply: &Default::default(),
            runner: None,
        },
    )
    .unwrap()
}

async fn reminder(session: &mut Stored<'_>, entries: bool) -> (Record, String) {
    let batch = place(
        session,
        vec![
            Record::Input(Input {
                run_id: RUN.into(),
                placement: Placement::AnswerCheck,
                message: text(Role::User, CHECK),
                written_at_ms: Some(1_700_000_004_000),
                submission_id: None,
                notice: None,
                tags_v1: None,
                receipt_seq: None,
                pruned: vec![],
                media: vec![],
            }),
            Record::StepStart(StepStart {
                run_id: RUN.into(),
                step_id: 2,
                mid: None,
                started_at_ms: None,
                account_ref: None,
                steers: vec![],
                answer_check: Some(true),
            }),
        ],
        entries,
    );
    let [Record::Input(_), Record::StepStart(start), Record::EntryFacts(facts)] = &batch[..] else {
        panic!("a reminder must have its own facts and announce the assistant separately")
    };
    assert_eq!(facts.mid, session.message_id(2));
    assert_eq!(start.mid.as_deref(), Some(session.message_id(1).as_str()));
    session.append(&batch, true).await.unwrap();
    (batch[2].clone(), start.mid.clone().unwrap())
}

async fn assert_run_result(session: &Stored<'_>, ordinal: u64, mid: &str, text: &str) {
    let parts = MemoryParts::default();
    let reader = crate::store_status::Reader {
        labels: Default::default(),
        parts: &parts,
        live: false,
        settled: None,
        session_name: "answer-check-proof",
        live_step: None,
    };
    let result = reader
        .run_result(session, &RunId(RUN.into()))
        .await
        .unwrap();
    assert_eq!(result.state, "completed");
    let last = result
        .final_message
        .expect("the completed run has an assistant reply");
    assert_eq!(
        (last.ordinal, last.mid.as_str(), last.text.as_str()),
        (ordinal, mid, text)
    );
}

#[tokio::test]
async fn answer_check_run_result_uses_the_last_assistant_with_or_without_a_new_reply() {
    for entries in [false, true] {
        for replies_again in [false, true] {
            let fixture = Fixture::new();
            let mut session = fixture.create().await;
            let (first_mid, end) = first_answer(&mut session, entries).await;
            let (_, announced) = reminder(&mut session, entries).await;
            if replies_again {
                let mut reply: Vec<_> = Runs::new(&Shape::production(0), 3)
                    .finish(RUN, 2)
                    .concat()
                    .into_iter()
                    .filter(|record| {
                        !matches!(
                            record,
                            Record::StepStart(_) | Record::EntryFacts(_) | Record::RunEnd(_)
                        )
                    })
                    .collect();
                let Some(Record::Assistant(assistant)) =
                    reply.iter_mut().find(|r| matches!(r, Record::Assistant(_)))
                else {
                    panic!("a synthetic reply")
                };
                assistant.message = text(Role::Assistant, NEW_ANSWER);
                let batch = place(&session, reply, entries);
                session.append(&batch, true).await.unwrap();
            }
            session.append(&end, true).await.unwrap();
            session.close().await.unwrap();
            let mut session = fixture.reopen().await;
            let (last, assistant, expected_mid, expected_text) = if replies_again {
                (4, 4, announced.as_str(), NEW_ANSWER)
            } else {
                (3, 2, first_mid.as_str(), FIRST_ANSWER)
            };
            for sealed in [false, true] {
                if sealed {
                    session
                        .seal_at_entry(last, &Carry::default(), 1_700_000_010_000)
                        .await
                        .unwrap()
                        .expect("earlier rows must be archived");
                    session.close().await.unwrap();
                    session = fixture.reopen().await;
                    assert_eq!(session.conversation.window_start(), last);
                }
                let rows = session.entries(1, usize::MAX).await.unwrap();
                assert_eq!(rows.len() as u64, last);
                assert_eq!(rows[2].message.role, Role::User);
                let facts = rows[2].state.facts.as_ref().unwrap();
                assert_eq!(facts.notice.as_ref().unwrap().answer_check, Some(true));
                assert_run_result(&session, assistant, expected_mid, expected_text).await;
            }
        }
    }
}

const PERSON_TAG: u64 = 3;
const REMINDER_TAG: u64 = 4;

async fn citing_call(session: &mut Stored<'_>, announced: &str) -> String {
    let citation = json!({"cite": [PERSON_TAG, REMINDER_TAG]});
    let mut key = None;
    let mut batches = Runs::new(&Shape::production(0), 4).tool_step(RUN, 2, 1);
    batches[0].retain(|r| !matches!(r, Record::StepStart(_)));
    for mut batch in batches {
        for record in &mut batch {
            match record {
                Record::Assistant(assistant) => {
                    for block in &mut Arc::make_mut(&mut assistant.message).content {
                        if let ContentBlock::ToolCall(call) = block {
                            call.input = citation.clone().into();
                        }
                    }
                }
                Record::BatchStart(batch) => {
                    batch.shown_tags = vec![TagRange {
                        first: PERSON_TAG,
                        last: REMINDER_TAG,
                    }]
                }
                Record::ToolIntent(intent) => {
                    intent.args = Some(citation.clone().into());
                    key = intent.call_key.clone();
                }
                Record::EntryFacts(facts) => {
                    let facts = Arc::make_mut(facts);
                    facts.tag_base = facts.ordinal + 5;
                    if facts.ordinal == 5 {
                        facts.mid = announced.into();
                    }
                }
                _ => {}
            }
        }
        session.append(&batch, true).await.unwrap();
    }
    key.expect("the stored dispatch has a call key")
}

async fn read_citation(session: &Stored<'_>, key: &str, tag: u64, ordinal: u64) -> Value {
    let request = TagReadRequest::new(tag, key);
    let resolved = crate::store_tag_read::resolve(session, None, &request)
        .await
        .unwrap();
    assert_eq!((resolved.ordinal, resolved.part), (ordinal, 0));
    let page = super::page(
        session,
        &MemoryParts::default(),
        None,
        &PageRequest {
            from_ordinal: Some(resolved.ordinal),
            limit: Some(1),
            include_display_facts: true,
            ..Default::default()
        },
        Some(None),
    )
    .await
    .unwrap()
    .response;
    let [message] = &page.messages[..] else {
        panic!("the cited message must read back")
    };
    assert_eq!(message.ordinal, ordinal);
    assert!(page.row_shape.is_none());
    let entry = serde_json::from_value(json!(message)).unwrap();
    let answer = TagReadAnswer::new(entry, resolved.part);
    let answer = super::answer_check::tag_answer(answer, message, resolved.part, session, None)
        .await
        .unwrap();
    assert_eq!(answer.host, tag == REMINDER_TAG);
    let answer = json!(answer);
    assert_eq!(answer["entry"]["message"]["content"][0]["text"], CHECK);
    let history = json!(crate::history::display_row(message, false, None));
    if tag == REMINDER_TAG {
        assert_eq!(message.run.as_ref().unwrap().run_id, RUN);
        assert!(message.sender.is_none() && message.delivered_as.is_none());
        assert_eq!(
            json!(message.host_parts),
            json!([{"part": "m3#0", "host_code": "answer_check"}])
        );
        assert_eq!(answer["host_code"], "answer_check");
        assert!(answer["entry"].get("sender").is_none());
        assert_eq!(history["parts"][0]["host"], true);
        assert_eq!(history["parts"][0]["host_code"], "answer_check");
        assert!(history.get("sender").is_none());
    } else {
        assert!(answer.get("host_code").is_none());
        assert_eq!(answer["entry"]["sender"], "synthetic.caller");
        assert!(message.host_parts.is_empty());
        assert!(history["parts"][0].get("host").is_none());
        assert_eq!(history["sender"], "synthetic.caller");
    }
    answer
}

#[tokio::test]
async fn answer_check_citations_resolve_adjacent_rows_by_number_and_survive_restatement() {
    let fixture = Fixture::new();
    let mut session = fixture.create().await;
    first_answer(&mut session, true).await;
    let mut person = Runs::new(&Shape::production(0), 2).steered(RUN, CHECK, None);
    let Record::EntryFacts(facts) = &mut person[1] else {
        panic!("person's facts")
    };
    Arc::make_mut(facts).tag_base = PERSON_TAG - 1;
    session.append(&person, true).await.unwrap();
    let (facts, announced) = reminder(&mut session, true).await;
    let call_key = citing_call(&mut session, &announced).await;

    let rows = session.entries(3, 2).await.unwrap();
    let [person, check] = &rows[..] else {
        panic!("the adjacent citation targets")
    };
    assert_eq!(person.message, check.message);
    let person = person.state.facts.as_ref().unwrap();
    let check = check.state.facts.as_ref().unwrap();
    assert!(!person.native && person.notice.is_none());
    assert_eq!(person.sender.as_deref(), Some("synthetic.caller"));
    assert!(check.native);
    assert_eq!(check.notice.as_ref().unwrap().answer_check, Some(true));
    assert!(check.sender.is_none() && check.delivery_mode.is_none());
    assert_eq!(person.tag_base + 1, PERSON_TAG);
    assert_eq!(check.tag_base + 1, REMINDER_TAG);

    let old_person = read_citation(&session, &call_key, PERSON_TAG, 3).await;
    let old_check = read_citation(&session, &call_key, REMINDER_TAG, 4).await;
    session.append(&[facts], true).await.unwrap();
    assert_eq!(
        read_citation(&session, &call_key, REMINDER_TAG, 4).await,
        old_check
    );
    session
        .seal_at_entry(5, &Carry::default(), 1_700_000_010_000)
        .await
        .unwrap()
        .expect("both cited rows must be archived");
    session.close().await.unwrap();
    let session = fixture.reopen().await;
    assert_eq!(session.conversation.window_start(), 5);
    assert_eq!(
        read_citation(&session, &call_key, PERSON_TAG, 3).await,
        old_person
    );
    assert_eq!(
        read_citation(&session, &call_key, REMINDER_TAG, 4).await,
        old_check
    );
}
