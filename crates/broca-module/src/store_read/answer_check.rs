use std::collections::BTreeSet;

use broca_session_loop::entries::{is_answer_check, ANSWER_CHECK_HOST_CODE};
use broca_session_store::backend::SessionBackend;
use broca_session_store::record::EntryFacts;
use broca_session_store::session::{PageDirection, Session};
use broca_wire::SessionReadMessage;
use cortexkit_role_llm_runner::{read::HostPart, tag_read::TagReadAnswer};

use crate::chat_parts::{closed_rows::part_name, Earlier, Rows};
use crate::serve::ServeError;
use crate::store_open::StoreRuntime;

pub(crate) fn marked(facts: &EntryFacts) -> bool {
    facts.notice.as_deref().is_some_and(is_answer_check)
}

pub(super) fn attach(messages: &mut [SessionReadMessage], ordinals: &BTreeSet<u64>) {
    if ordinals.is_empty() {
        return;
    }
    for message in messages {
        if ordinals.contains(&message.ordinal) {
            let key = part_name(message.ordinal, 0);
            message.host_parts = vec![HostPart::new(key).with_host_code(ANSWER_CHECK_HOST_CODE)];
        }
    }
}

pub(crate) async fn tag_answer<B: SessionBackend>(
    answer: TagReadAnswer,
    message: &SessionReadMessage,
    part: u32,
    session: &Session<B>,
    store: Option<&StoreRuntime>,
) -> Result<TagReadAnswer, ServeError> {
    if part != 0
        || !message.host_parts.iter().any(|host| {
            host.host_code.as_deref() == Some(ANSWER_CHECK_HOST_CODE)
                && host.part == part_name(message.ordinal, 0)
        })
    {
        return Ok(answer);
    }
    // Imported open rows can carry the same display code. Only a stored answer-check notice
    // changes the tag answer for an open row.
    let failed = |error| super::read_failed(&session.head().triple, None, error);
    let ordinal = message.ordinal;
    let rows = if ordinal >= session.first_ordinal() {
        session.entries(ordinal, 1).await.map_err(failed)?
    } else {
        let Some(earlier) = Earlier::of(session, store).map_err(failed)? else {
            return Ok(answer);
        };
        let Some(named) = earlier.holding(ordinal) else {
            return Ok(answer);
        };
        let part = earlier.open(named).await?;
        part.entries(ordinal, PageDirection::Forward, 1)
            .await
            .map_err(|_| part.refused())?
    };
    let is_reminder = rows.first().is_some_and(|row| {
        row.ordinal == ordinal
            && row
                .state
                .facts
                .as_deref()
                .is_some_and(|facts| facts.mid == message.mid && marked(facts))
    });
    Ok(if is_reminder {
        answer.with_host_code(ANSWER_CHECK_HOST_CODE)
    } else {
        answer
    })
}

#[cfg(test)]
mod tests {
    use broca_protocol::content::{ContentBlock, Message, Role};
    use broca_session_loop::entries::{with_facts, OpenCalls, Placing, Tags};
    use broca_session_loop::parts::MemoryParts;
    use broca_session_store::backend::{MemoryBackend, SessionAddr};
    use broca_session_store::head::SessionTriple;
    use broca_session_store::keys::DeploymentKey;
    use broca_session_store::record::{Input, Placement, Record, StepStart};
    use broca_session_store::session::Carry;
    use broca_session_store::synthetic::{Runs, Shape};
    use serde_json::json;

    use super::*;

    const WORDS: &str = "Send the person your answer now.";

    fn with_display_text(role: Role) -> std::sync::Arc<Message> {
        Message::new(role, vec![ContentBlock::Text { text: WORDS.into() }]).into()
    }

    fn place(
        session: &Session<&MemoryBackend>,
        records: Vec<Record>,
        entries: bool,
    ) -> Vec<Record> {
        with_facts(
            records,
            &Placing {
                conversation: &session.conversation,
                operations: &session.operations,
                calls: &OpenCalls::default(),
                first_seq: session.next_seq(),
                prefix: &session.message_id_prefix(),
                session: "answer-check-projections",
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

    async fn write_check(session: &mut Session<&MemoryBackend>, entries: bool) -> String {
        let run_id = "run";
        let shape = Shape::production(0);
        let mut runs = Runs::new(&shape, 0);
        let mut start = runs.start(run_id).concat();
        let Record::RunStart(run) = &mut start[0] else {
            panic!("run start")
        };
        run.compaction_plan_version = entries.then_some(5);
        let Record::Input(input) = &mut start[1] else {
            panic!("run input")
        };
        input.message = with_display_text(Role::User);
        let mut append = start;

        let mut finish = runs.finish(run_id, 1);
        let end = finish.pop().unwrap();
        let mut first_reply = finish.concat();
        let Record::Assistant(assistant) = &mut first_reply[2] else {
            panic!("first reply")
        };
        assistant.message = with_display_text(Role::Assistant);
        append.extend(first_reply);
        if !entries {
            for record in &mut append {
                if let Record::EntryFacts(facts) = record {
                    let facts = std::sync::Arc::make_mut(facts);
                    facts.tag_base = 0;
                    facts.render_tags = false;
                }
            }
        }
        session.append(&append, true).await.unwrap();

        let input = Record::Input(Input {
            run_id: run_id.into(),
            placement: Placement::AnswerCheck,
            message: with_display_text(Role::User),
            written_at_ms: Some(1_700_000_004_000),
            submission_id: None,
            notice: None,
            tags_v1: None,
            receipt_seq: None,
            pruned: Vec::new(),
            media: Vec::new(),
        });
        let step = Record::StepStart(StepStart {
            run_id: run_id.into(),
            step_id: 2,
            mid: None,
            started_at_ms: None,
            account_ref: None,
            steers: Vec::new(),
            answer_check: Some(true),
        });
        let batch = place(session, vec![input, step], entries);
        let [Record::Input(input), Record::StepStart(step), Record::EntryFacts(facts)] = &batch[..]
        else {
            panic!("the builder did not emit the required triple")
        };
        let prefix = session.message_id_prefix();
        let seq = session.next_seq();
        assert_eq!(facts.mid, format!("{prefix}.{}", seq + 2));
        let assistant_mid = format!("{prefix}.{}", seq + 1);
        assert_eq!(step.mid.as_deref(), Some(assistant_mid.as_str()));
        assert_eq!(step.step_id, 2);
        assert!(step.steers.is_empty());
        assert_eq!(input.receipt_seq, None);
        assert_eq!(facts.tag_base, if entries { 5 } else { 0 });
        session.append(&batch, true).await.unwrap();

        let second = runs.finish(run_id, 2).concat();
        let reply = second.into_iter().filter(|record| {
            !matches!(
                record,
                Record::StepStart(_) | Record::EntryFacts(_) | Record::RunEnd(_)
            )
        });
        let batch = place(session, reply.collect(), entries);
        let Some(Record::EntryFacts(facts)) = batch.last() else {
            panic!("second reply facts")
        };
        assert_eq!(facts.mid, assistant_mid);
        assert_eq!(facts.ordinal, 4);
        assert_eq!(facts.tag_base, if entries { 6 } else { 0 });
        session.append(&batch, false).await.unwrap();
        session.append(&end, true).await.unwrap();
        assistant_mid
    }

    async fn read_projections(session: &Session<&MemoryBackend>, assistant_mid: &str) {
        let parts = MemoryParts::default();
        let request = |include_display_facts| crate::store_reads::PageRequest {
            from_ordinal: Some(1),
            include_display_facts,
            ..Default::default()
        };
        let page = super::super::page(session, &parts, None, &request(false), Some(None))
            .await
            .unwrap()
            .response;
        assert!(page
            .messages
            .iter()
            .all(|message| message.host_parts.is_empty()));
        let page = super::super::page(session, &parts, None, &request(true), Some(None))
            .await
            .unwrap()
            .response;
        let [person, first_reply, reminder, reply] = &page.messages[..] else {
            panic!("the two replies and the reminder must all read back")
        };
        let host = json!([{"part": "m2#0", "host_code": "answer_check"}]);
        assert_eq!(json!(reminder.host_parts), host);
        assert_eq!(reminder.run.as_ref().unwrap().run_id, "run");
        assert_eq!(reminder.sender, None);
        assert!(reminder.delivered_as.is_none());
        assert_eq!(reply.mid, assistant_mid);
        assert!(person.host_parts.is_empty() && first_reply.host_parts.is_empty());
        assert_eq!(person.sender.as_deref(), Some("synthetic.caller"));
        let shown = json!(crate::history::display_row(reminder, false, None));
        assert_eq!(shown["parts"][0]["text"], WORDS);
        assert_eq!(shown["parts"][0]["host"], true);
        assert_eq!(shown["parts"][0]["host_code"], "answer_check");
        assert!(shown.get("sender").is_none());
        let control = json!(crate::history::display_row(person, false, None));
        assert_eq!(control["parts"][0]["text"], WORDS);
        assert_eq!(control["sender"], "synthetic.caller");
        assert!(control["parts"][0].get("host").is_none());

        let tag_of = async |message: &SessionReadMessage| {
            let entry = serde_json::from_value(json!(message)).unwrap();
            let answer = TagReadAnswer::new(entry, 0);
            json!(tag_answer(answer, message, 0, session, None).await.unwrap())
        };
        let native_tag = tag_of(reminder).await;
        assert_eq!(native_tag["host"], true);
        assert_eq!(native_tag["host_code"], "answer_check");
        // A display fact on an unmarked open row does not make its tag answer host-written.
        let mut unmarked = person.clone();
        unmarked.host_parts = vec![HostPart::new("m0#0").with_host_code("answer_check")];
        let ordinary_tag = tag_of(&unmarked).await;
        assert!(ordinary_tag.get("host").is_none());
        assert!(ordinary_tag.get("host_code").is_none());

        let exported = crate::store_export::neutral_messages(
            session,
            &parts,
            0,
            4,
            &crate::store_export::tests::unread(),
        )
        .await
        .unwrap();
        let host = json!([{"part": "0", "host_code": "answer_check"}]);
        assert_eq!(json!(exported[2].entry.host_parts), host);
        assert_eq!(exported[2].entry.notice.as_ref().unwrap().sender, "broca");
        assert_eq!(exported[2].facts["host_parts"], host);
        assert!(exported[2].facts.get("sender").is_none());
        assert!(exported[0].entry.host_parts.is_empty());
        assert!(exported[0].facts.get("host_parts").is_none());
        assert_eq!(exported[0].facts["sender"], "synthetic.caller");

        let package = broca_neutral::package::to_package(&exported).unwrap();
        let inbound = broca_neutral::package::from_package(package, &|_| {
            crate::store_export::tests::unread()
        })
        .unwrap();
        let imported =
            crate::store_export::tests::take_in(inbound, broca_neutral::Signatures::Drop);
        assert!(imported.rows.iter().all(|row| !marked(&row.facts)));
        let restored = broca_neutral::restore(&imported.rows).unwrap();
        assert_eq!(restored[2].facts["host_parts"], host);
        assert!(restored[0].facts.get("host_parts").is_none());
        assert_eq!(restored[0].facts["sender"], "synthetic.caller");
    }

    #[tokio::test]
    async fn answer_check_projects_stored_parts_live_and_after_seal() {
        for entries in [false, true] {
            let backend = MemoryBackend::default();
            let address = SessionAddr("0123456789abcdef".into());
            let triple = SessionTriple {
                project_root: "/project".into(),
                harness: "broca".into(),
                session: "answer-check-projections".into(),
            };
            let key = DeploymentKey::new(1, &[5; 32]);
            let mut session =
                Session::create(&backend, address.clone(), triple.clone(), &key, false)
                    .await
                    .unwrap();
            let assistant_mid = write_check(&mut session, entries).await;
            read_projections(&session, &assistant_mid).await;
            session
                .seal_at_entry(4, &Carry::default(), 1_700_000_010_000)
                .await
                .unwrap()
                .expect("the reminder left the open window");
            drop(session);
            let reopened = Session::view(&backend, address, &triple, &key)
                .await
                .unwrap();
            assert_eq!(reopened.conversation.window_start(), 4);
            read_projections(&reopened, &assistant_mid).await;
        }
    }
}
