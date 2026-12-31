use std::sync::Arc;

use broca_protocol::content::{ContentBlock, Message, Role};
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::placement::{entry_facts, runner_notice};
use broca_session_store::record::{Input, Notice, Placement, Record, StepStart};
use broca_session_store::session::Session;
use broca_session_store::synthetic::{Runs, Shape};
use serde_json::json;

use super::{project, with_facts, OpenCalls, Placing, Tags};

const RUN: &str = "run";
const TEXT: &str = "Send the person your answer now.";
const EARLIER_TIME: u64 = 1_700_000_004_000;

fn words() -> Arc<Message> {
    Message::new(Role::User, vec![ContentBlock::Text { text: TEXT.into() }]).into()
}

fn input(placement: Placement) -> Record {
    Record::Input(Input {
        run_id: RUN.into(),
        placement,
        message: words(),
        written_at_ms: None,
        submission_id: None,
        notice: None,
        tags_v1: None,
        receipt_seq: None,
        pruned: vec![],
        media: vec![],
    })
}

async fn old_notice(session: &mut Session<&MemoryBackend>, entries: bool) {
    let row = input(Placement::BudgetNudge);
    let ordinal = session.conversation.placed + 1;
    let mut facts = entry_facts(
        &row,
        ordinal,
        session.message_id(1),
        Some(EARLIER_TIME),
        if entries { ordinal - 1 } else { 0 },
        entries,
    );
    facts.notice = Some(runner_notice().into());
    facts.run_id = Some(RUN.into());
    session
        .append(&[row, Record::EntryFacts(facts.into())], true)
        .await
        .unwrap();
}

async fn place_check(session: &mut Session<&MemoryBackend>, entries: bool) -> (u64, String) {
    let batch = with_facts(
        vec![
            input(Placement::AnswerCheck),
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
        &Placing {
            conversation: &session.conversation,
            operations: &session.operations,
            calls: &OpenCalls::default(),
            first_seq: session.next_seq(),
            prefix: &session.message_id_prefix(),
            session: "compaction-proof",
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
    .unwrap();
    let [Record::Input(input), Record::StepStart(step), Record::EntryFacts(facts)] = &batch[..]
    else {
        panic!("the check must place exactly one row after announcing the new step")
    };
    assert_eq!(input.placement, Placement::AnswerCheck);
    assert!(input.receipt_seq.is_none());
    assert!(step.steers.is_empty());
    assert_eq!(facts.mid, session.message_id(2));
    assert_eq!(step.mid.as_deref(), Some(session.message_id(1).as_str()));
    assert_eq!(facts.run_id.as_deref(), Some(RUN));
    assert!(facts.sender.is_none() && facts.marks.is_none() && facts.send_id.is_none());
    assert!(facts.delivery_mode.is_none() && facts.delivery_tool_call_id.is_none());
    assert!(facts.notices.is_empty());
    assert_eq!(facts.tag_base, if entries { facts.ordinal - 1 } else { 0 });
    let identity = (facts.ordinal, facts.mid.clone());
    session.append(&batch, true).await.unwrap();
    identity
}

async fn assert_compaction(session: &Session<&MemoryBackend>, marked: (u64, &str), enrolled: bool) {
    let rows = session.compaction_entries(1, 4).await.unwrap();
    assert_eq!(rows.len(), 4);
    let raw = session.entries(marked.0, 1).await.unwrap();
    let raw = raw[0].state.facts.as_ref().unwrap();
    if enrolled {
        assert_eq!(raw.tag_base, 0);
        assert_eq!(raw.written_at_ms, None);
    }
    for row in &rows {
        let facts = row.state.facts.as_ref().unwrap();
        let entry = project(row).unwrap();
        if row.ordinal != marked.0 {
            assert!(entry.host_parts.is_empty());
            if row.ordinal > 2 {
                assert_eq!(
                    row.message.content,
                    [ContentBlock::Text { text: TEXT.into() }]
                );
                let notice = entry.notice.unwrap();
                assert_eq!(notice.sender, "broca");
                assert!(notice.template.is_none());
            }
            continue;
        }
        assert_eq!(entry.mid, marked.1);
        assert_eq!(entry.written_at, EARLIER_TIME);
        assert_eq!(facts.tag_base, if enrolled { 70 } else { 0 } + marked.0 - 1);
        assert_eq!(facts.notice.as_ref().unwrap().answer_check, Some(true));
        assert_eq!(entry.parts[0].tag, Some(facts.tag_base + 1));
        assert_eq!(
            json!(entry.host_parts),
            json!([{"part": "0", "host_code": "answer_check"}])
        );
        let notice = entry.notice.unwrap();
        assert_eq!(notice.sender, "broca");
        assert!(notice.template.is_none());
        assert!(facts.sender.is_none() && row.state.delivered.is_empty());
        assert_eq!(
            row.message.content,
            [ContentBlock::Text { text: TEXT.into() }]
        );
    }
}

#[tokio::test]
async fn answer_check_compaction_keeps_only_the_marked_notice_and_applies_enrollment() {
    for entries in [false, true] {
        for marked_first in [false, true] {
            let backend = MemoryBackend::default();
            let address = SessionAddr("0123456789abcdef".into());
            let triple = SessionTriple {
                project_root: "/project".into(),
                harness: "broca".into(),
                session: "compaction-proof".into(),
            };
            let key = DeploymentKey::new(1, &[5; 32]);
            let mut session =
                Session::create(&backend, address.clone(), triple.clone(), &key, false)
                    .await
                    .unwrap();
            let mut runs = Runs::new(&Shape::production(0), 0);
            let mut first = runs.start(RUN).concat();
            let [Record::RunStart(start), Record::Input(input), Record::EntryFacts(facts)] =
                &mut first[..]
            else {
                panic!("one run input")
            };
            start.compaction_plan_version = entries.then_some(5);
            input.message = words();
            Arc::make_mut(facts).notice = Some(
                Notice {
                    sender: "ordinary.module".into(),
                    template: Some("answer_check".into()),
                    answer_check: None,
                }
                .into(),
            );
            let mut finish = runs.finish(RUN, 1);
            let end = finish.pop().unwrap();
            first.extend(finish.concat());
            for record in &mut first {
                if let Record::EntryFacts(facts) = record {
                    let facts = Arc::make_mut(facts);
                    facts.tag_base = if entries { facts.ordinal - 1 } else { 0 };
                    facts.render_tags = entries;
                    facts.written_at_ms = Some(EARLIER_TIME);
                }
            }
            session.append(&first, true).await.unwrap();
            if !marked_first {
                old_notice(&mut session, entries).await;
            }
            let (ordinal, mid) = place_check(&mut session, entries).await;
            if marked_first {
                old_notice(&mut session, entries).await;
            }
            session.append(&end, true).await.unwrap();
            if !entries {
                let decided = crate::enroll::decide(&session, 70).await.unwrap();
                let mark_decision = &decided.entries.entries[(ordinal - 1) as usize];
                assert_eq!(mark_decision.notice.as_ref(), Some(&runner_notice()));
                assert_eq!(mark_decision.written_at_ms, EARLIER_TIME);
                let overlay = session.put_enrollment(&decided.entries).await.unwrap();
                let mut start = Runs::new(&Shape::production(0), 4)
                    .start("enrolling")
                    .concat();
                start.push(Record::CompactionEnrolled(decided.record(overlay)));
                session.append(&start, true).await.unwrap();
            }
            assert_compaction(&session, (ordinal, &mid), !entries).await;
            session.close().await.unwrap();
            let reopened = Session::view(&backend, address, &triple, &key)
                .await
                .unwrap();
            assert_compaction(&reopened, (ordinal, &mid), !entries).await;
        }
    }
}
