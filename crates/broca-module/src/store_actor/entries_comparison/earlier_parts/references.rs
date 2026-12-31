//! References to tool outputs that lie in an earlier part, and replies there that name some.

use broca_records::record::{FetchOutcome, FrozenReferenceSlot, PlanManifest, ProviderFetch};
use broca_session_store::head::EarlierPart;
use broca_session_store::placement::entry_facts;
use broca_session_store::record::{Assistant, Event, Input, Placement, Record, RunEnd, StepStart};
use broca_session_store::session::PartError;

use super::super::tag_map_tests::{later_run, note_a_tool, owned, seal_before, writer};
use super::named::cited;
use super::*;

/// Runs the first send `run` of `side`'s session, under `manifest`.
pub async fn first_run(side: &Side, run: &str, text: &str, manifest: PlanManifest) {
    let plan = Some(planned("plan-1", Some(manifest)));
    side.send_request(run, owned(text), plan).await;
    side.settled(run).await;
    side.assert_completed(run).await;
}

/// `part` as one of a store that only a later build knows, so that nothing of it can be read.
pub fn of_a_later_store(part: &EarlierPart) -> EarlierPart {
    EarlierPart {
        store: "a-later-store".into(),
        ..part.clone()
    }
}

/// Where a chat's session says that part number `number` is.
async fn place(side: &Side, key: &BindIdentity, number: u64) -> Option<(u64, usize)> {
    let place = side.registry.tag_location(key, number).await.unwrap();
    place.unwrap().found
}

/// A part number is where the session that the message never left says it is.
#[test]
fn a_number_is_where_it_was_before_the_chat_moved() {
    on_a_large_stack("a_number_is_where_it_was_before_the_chat_moved", || async {
        let chat = chat(vec![]).await;
        let (side, key) = (&chat.side, &chat.side.key);
        for part in &chat.parts[..2] {
            for number in part.part.tag_before + 1..=part.part.through.tag_checkpoint {
                let before = place(side, &chat.old, number).await;
                assert!(before.is_some(), "{number}");
                assert_eq!(place(side, key, number).await, before, "{number}");
            }
        }
    });
}

/// The last number given before the border is on the last part's output, whichever module wrote
/// the part, and the first number after it is the session's own.
#[test]
fn the_last_number_before_the_border_is_the_parts() {
    on_a_large_stack("the_last_number_before_the_border_is_the_parts", || async {
        let steps = vec![
            text_step("c1", "It says $$tc(5), and not $$tc(6)."),
            text_step("c2", "It says $$tc(5), and not $$tc(6)."),
        ];
        let mut chat = chat(steps).await;
        // The fifth message is the answer of the only call, which has the last number.
        let own = |part| EarlierPart {
            store: crate::chat_parts::OWN_STORE.into(),
            part,
        };
        let whole = &chat.parts[0].part;
        let through_call = own(chat::part_through(&chat.side, whole, 5).await);
        let before_call = own(chat::part_through(&chat.side, whole, 2).await);
        let new = std::mem::replace(&mut chat.side.key, chat.old.clone());
        let turn = chat::moved_rows_of(&chat.side, 3, 3).await;
        let turn = chat::archive(&chat.archives(), "turn", &before_call.part, vec![turn]).await;
        for (name, parts) in [
            ("own-last", vec![through_call]),
            ("closed-last", vec![before_call, turn]),
        ] {
            assert_eq!(parts.last().unwrap().part.through.tag_checkpoint, 5);
            chat.side.key = chat::continuing(&chat.side, &parts, name).await;
            let (side, key) = (&chat.side, &chat.side.key);
            first_run(side, name, "compare", compacting_manifest(true)).await;
            assert_eq!(place(side, key, 5).await, Some((4, 0)), "{name}");
            assert_eq!(place(side, key, 6).await, Some((5, 0)), "{name}");
            let cited = cited(side, key, 7).await;
            let [(call, output), (words, none)] = &cited[..] else {
                panic!("{cited:?}");
            };
            assert_eq!(call["state"], "resolved", "{name}: {call}");
            assert_eq!(output.as_deref(), Some("file contents"));
            // The session's first message, which is a person's.
            assert_eq!(words["reason"], "not_a_tool_output", "{name}: {words}");
            assert_eq!(*none, None);
        }
        chat.side.key = new;
    });
}

/// Each reference opens the output that it was made for, and reads nothing but the part that
/// holds it: here nothing of an older part can be read.
#[test]
fn a_reference_opens_its_own_output_and_no_other_part() {
    on_a_large_stack(
        "a_reference_opens_its_own_output_and_no_other_part",
        || async {
            // Every output of the two archives that is text.
            let outputs = [
                (12, "file contents"),
                (17, "a lamp"),
                (19, r#"{"lit":true}"#),
                (22, "the second file"),
                (25, "the first"),
                (34, "nobody allowed it"),
            ];
            let cites = outputs.map(|(number, _)| format!("$$tc({number})"));
            let mut chat = chat(vec![text_step("c1", &cites.join(", "))]).await;
            let parts = [
                of_a_later_store(&chat.parts[0]),
                chat.parts[1].clone(),
                chat.parts[2].clone(),
            ];
            chat.side.key = chat::continuing(&chat.side, &parts, "s3").await;
            let (side, key) = (&chat.side, &chat.side.key);
            first_run(side, "x1", "compare", compacting_manifest(true)).await;
            let cited = cited(side, key, chat.first() + 1).await;
            assert_eq!(cited.len(), outputs.len());
            for ((record, output), (number, expected)) in cited.iter().zip(outputs) {
                assert_eq!(record["tag"], number.to_string());
                assert_eq!(output.as_deref(), Some(expected), "{number}: {record}");
            }
            chat.side.key = chat.old.clone();
        },
    );
}

/// The page of a chat's newest messages is served while a part that a reply on it cites can't be
/// read. Only that reply's row lacks its references, and a question for them says why. They are
/// back as soon as the part can be read again.
#[test]
fn the_newest_page_needs_no_part_that_a_reply_cites() {
    on_a_large_stack(
        "the_newest_page_needs_no_part_that_a_reply_cites",
        || async {
            let steps = vec![
                text_step("c1", "It says $$tc(5)."),
                // The session's first message, right after the border.
                text_step("c2", "You asked $$tc(8)."),
                text_step("c3", "And before it $$tc(1)."),
            ];
            let mut chat = chat(steps).await;
            let parts = [chat.parts[0].clone()];
            let border = parts[0].part.through.clone();
            assert_eq!(border.tag_checkpoint, 7);
            chat.side.key = chat::continuing(&chat.side, &parts, "s3").await;
            let (side, key) = (&chat.side, &chat.side.key);
            first_run(side, "x1", "compare", compacting_manifest(true)).await;
            later_run(side, "x2", "what did I ask?").await;
            later_run(side, "x3", "and before?").await;

            use broca_records::session_storage::{session_storage_head, StorageClass};
            let address = broca_core::session_addr(&chat.old);
            let head = session_storage_head(&side.dir, StorageClass::Ordinary, &address);
            let away = head.with_extension("away");
            std::fs::rename(&head, &away).unwrap();
            let refs = async || {
                let page = history(side, key, json!({"form": "display", "limit": 6})).await;
                assert_eq!(by_number(&page, "messages").len(), 6);
                [1, 3, 5].map(|at| page["messages"][at]["row"].get("output_refs").cloned())
            };
            let (found, logs) = broca_test_support::capture_logs(refs()).await;
            let [None, Some(own), None] = found else {
                panic!("only the replies that cite the part have no references");
            };
            let told = logs.iter().filter(|log| log.target == "broca.output_refs");
            assert_eq!(told.count(), 1, "one warning for the page");
            assert_eq!(own["count"], 1);
            // The two replies' sets differ in the message's position.
            let own_set = own["set_id"].as_str().unwrap();
            let (namespace, _) = own_set.split_once('/').unwrap();
            let set = format!("{namespace}/m{}", border.ordinal + 1);
            let list = serde_json::from_value(json!({"set_id": set})).unwrap();
            let read = json!({"ref_id": format!("{set}/r0"), "offset": 0, "length": 100});
            let read = serde_json::from_value(read).unwrap();
            for refused in [
                side.registry.output_refs(key, &list).await.map(|_| ()),
                side.registry.output_ref_read(key, &read).await.map(|_| ()),
            ] {
                match refused {
                    Err(ServeError::SealedPartUnreadable { through, reason }) => {
                        assert_eq!(
                            (through.ordinal, &through.mid),
                            (border.ordinal, &border.mid)
                        );
                        assert_eq!(reason, PartError::Missing);
                    }
                    other => panic!("{other:?}"),
                }
            }

            std::fs::rename(&away, &head).unwrap();
            let [Some(cites), Some(again), Some(_)] = refs().await else {
                panic!("every reply has references");
            };
            assert_eq!((&cites["set_id"], &again), (&json!(set), &own));
            let cited = cited(side, key, border.ordinal + 2).await;
            assert_eq!(cited[0].1.as_deref(), Some("file contents"));
            chat.side.key = chat.old.clone();
        },
    );
}

/// [`compacting_manifest`] with a tool whose argument is read for references.
fn scanning_manifest() -> PlanManifest {
    let mut manifest = compacting_manifest(true);
    let mut read = manifest.tools[0].clone();
    read.module = Some("files".into());
    manifest.tools = Arc::new(vec![read]);
    let path = FrozenReferenceSlot {
        name: "path".into(),
        kind: "token".into(),
    };
    manifest.fetches.push(ProviderFetch {
        provider: "files".into(),
        outcome: FetchOutcome::Answered {
            catalog_digest: "catalog".into(),
            tools: Arc::clone(&manifest.tools),
            text: None,
            result_ops: None,
            reply: None,
            declarations_frozen: None,
            reference_slots: Some([("read".to_owned(), vec![path])].into()),
        },
    });
    manifest
}

/// The run that made a call says whether the call's arguments are read for references, also when
/// it lies in an earlier part and the session's first run says otherwise.
#[test]
fn a_run_of_a_part_keeps_its_own_plan() {
    on_a_large_stack("a_run_of_a_part_keeps_its_own_plan", || async {
        let mut chat = chat(vec![tool_step("c1"), text_step("c2", "Read it.")]).await;
        let parts = [chat.parts[0].clone()];
        chat.side.key = chat::continuing(&chat.side, &parts, "s3").await;
        let (side, key) = (&chat.side, &chat.side.key);
        first_run(side, "x1", "read a", scanning_manifest()).await;
        let row = async |key: &BindIdentity, ordinal: u64| {
            let request = json!({"form": "display", "from_ordinal": ordinal, "limit": 1});
            let mut page = history(side, key, request).await;
            page["messages"][0]["row"]["parts"][1].take()
        };
        // Its own call, whose argument is read, and the first part's.
        let own = row(key, *chat.held(0).end() + 2).await;
        assert_eq!(own["output_refs"]["count"], 1, "{own}");
        let old = row(key, 4).await;
        assert_eq!(old["tool_call_id"], own["tool_call_id"]);
        assert!(old.get("output_refs").is_none(), "{old}");
        assert_eq!(old, row(&chat.old, 4).await);
        chat.side.key = chat.old.clone();
    });
}

/// Writes, to the session of `side`'s key, a reply that a request under a view of the first
/// compaction protocol gave, as a session converted from the old log format holds it: the view as
/// an event, whose seq the reply's facts name. The view left out all messages before it. A run
/// `next` follows. The reply's number.
async fn a_reply_under_a_legacy_view(side: &Side, text: &str) -> u64 {
    closed(side).await;
    let mut session = writer(side).await;
    let last = session.conversation.placed;
    let entries = session.compaction_entries(last, 1).await.unwrap();
    let before = entries[0].state.facts.clone().unwrap();
    // The last message is one text.
    let base = before.tag_base + 1;
    let mut start = chat::start_of_first_run(&session).await;
    start.submission_id = None;
    start.send_id = None;
    start.request_identity_digest = None;
    let model = start.model.clone();
    let started = |run: &str| {
        let mut start = start.clone();
        start.run_id = run.into();
        Record::RunStart(start)
    };
    let words = |text: &str| vec![ContentBlock::Text { text: text.into() }];
    let input = |run: &str, text: &str| {
        Record::Input(Input {
            run_id: run.into(),
            placement: Placement::RunInput,
            message: Arc::new(broca_protocol::Message::new(
                broca_protocol::content::Role::User,
                words(text),
            )),
            written_at_ms: before.written_at_ms,
            submission_id: None,
            notice: None,
            tags_v1: None,
            receipt_seq: None,
            pruned: Vec::new(),
            media: Vec::new(),
        })
    };
    let ended = |run: &str| {
        Record::RunEnd(RunEnd {
            run_id: run.into(),
            reason: broca_protocol::RunFinishReason::Completed,
            usage: None,
            ts_ms: None,
            retries_used: 0,
            interrupt_reason: None,
            error: None,
        })
    };
    let view = json!({
        "session_ref": "session", "view_version": 1, "lineage_id": "lineage",
        "covers_through": {"ordinal": last - 1, "mid": before.mid},
        "ranges": [{"kind": "replace", "from": 0, "to": last, "bytes": "[]"}], "digest": "00",
    });
    let view_seq = session.next_seq();
    // The id a message's own facts give it names the seq of those facts.
    let placed = |record: &Record, at: u64, run: &str, seq: u64| {
        let mid = session.message_id(seq);
        let (ordinal, base) = (last + at, base + at - 1);
        let mut facts = entry_facts(record, ordinal, mid, before.written_at_ms, base, true);
        facts.run_id = Some(run.into());
        facts.runner_tag_base = Some(base);
        facts.render_tags = before.render_tags;
        facts.legacy_view_seq = (at == 2).then_some(view_seq);
        Record::EntryFacts(Arc::new(facts))
    };
    let asked = input("viewed", "compare");
    let reply = Record::Assistant(Assistant {
        run_id: "viewed".into(),
        step_id: 1,
        provider_message_id: MessageId("v1".into()),
        message: Arc::new(broca_protocol::Message::assistant_from(words(text), model)),
        usage: None,
        written_at_ms: before.written_at_ms,
        last_content_at_ms: None,
        budget_finalize: None,
        tags_v1: None,
        pruned: Vec::new(),
        fallback_reasoning: Vec::new(),
    });
    let next = input("next", "go on");
    let records = [
        Record::Event(Event {
            name: "compaction_view_applied".into(),
            run_id: None,
            body: Some(json!({"view": view.to_string()})),
        }),
        started("viewed"),
        asked.clone(),
        placed(&asked, 1, "viewed", 3),
        Record::StepStart(StepStart {
            run_id: "viewed".into(),
            answer_check: None,
            step_id: 1,
            mid: None,
            started_at_ms: None,
            account_ref: None,
            steers: Vec::new(),
        }),
        reply.clone(),
        placed(&reply, 2, "viewed", 6),
        ended("viewed"),
        started("next"),
        next.clone(),
        placed(&next, 3, "next", 10),
        ended("next"),
    ];
    session.append(&records, true).await.unwrap();
    session.close().await.unwrap();
    last + 2
}

/// A reply names only what its request showed. The view that the request was sent under lies in
/// the reply's part, and what it left out stays unknown after the chat moved.
#[test]
fn a_reply_of_a_part_names_what_its_own_view_showed() {
    on_a_large_stack(
        "a_reply_of_a_part_names_what_its_own_view_showed",
        || async {
            let steps = vec![
                text_step("a1", "Done."),
                tool_step("a2"),
                text_step("a3", "It says file contents."),
                text_step("a4", "It says $$tc(5)."),
            ];
            let mut side = side(steps, false, true).await;
            note_a_tool(&side, ["r1", "q1", "r2"]).await;
            let reply = a_reply_under_a_legacy_view(&side, "It says $$tc(5).").await;
            seal_before(&side, "next", "go on").await;
            let session = writer(&side).await;
            let part = EarlierPart {
                store: crate::chat_parts::OWN_STORE.into(),
                part: session.sealed_part().await.unwrap().unwrap(),
            };
            session.close().await.unwrap();
            assert_eq!(part.part.through.ordinal, reply);
            let new = chat::continuing(&side, &[part], "s2").await;
            let old = std::mem::replace(&mut side.key, new);
            for key in [&old, &side.key] {
                let cited = cited(&side, key, reply).await;
                assert_eq!(cited.len(), 1);
                assert_eq!(cited[0].0["reason"], "unknown_tag", "{}", cited[0].0);
            }
            // The number is on an output, which a reply without that view names.
            first_run(&side, "x1", "compare", compacting_manifest(true)).await;
            let cited = cited(&side, &side.key, reply + 2).await;
            assert_eq!(cited[0].1.as_deref(), Some("file contents"));
        },
    );
}
