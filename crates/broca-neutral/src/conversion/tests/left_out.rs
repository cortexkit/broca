//! A chat that moves goes on without what no row can hold, and says what that was. What a sealed
//! file would refuse is refused there as before.

use cortexkit_role_compaction::move_list;
use cortexkit_role_compaction::part::Opaque;

use super::generated::{chat, Dice};
use super::own_rows::{found_by_a_request, move_list, own_rows};
use super::*;
use crate::{restore_source, Converted, LeftOutKind, ResultCut, ResultForm, ResultItem};

pub(super) fn leaving_out(messages: Vec<NeutralMessage>) -> Result<Converted, ConvertError> {
    let options = Options {
        first: 1,
        tag_before: 0,
        results: Results::OwnRow {
            id: &mut |row, mid| format!("results-{row}-{mid}"),
        },
        signatures: Signatures::Drop,
        unstored: Unstored::LeaveOut,
    };
    convert(messages, options)
}

fn opaque(id: &str) -> Part {
    Part::new(id, PartBody::Opaque(Opaque::new("provider.marker")))
}

fn thought(id: &str, words: Option<&str>) -> Part {
    let text = words.map(Into::into);
    let text_bytes = words.map(|words| words.len() as u64);
    Part::new(id, PartBody::Reasoning { text, text_bytes })
}

fn reported(page: &Converted) -> Vec<(u64, &str, Option<&str>, &LeftOutKind)> {
    let left_out = page.left_out.iter();
    left_out
        .map(|left| {
            let attachment = left.attachment.as_deref();
            (left.source, left.part.as_str(), attachment, &left.kind)
        })
        .collect()
}

/// Two parts are left out of a reply whose results stand beside its calls. Every fact that names a
/// place follows its part, and the source's results are found where they were.
#[test]
fn a_left_out_part_is_named_and_what_follows_it_moves_up() {
    let mut reply = full_reply();
    reply.entry.parts.insert(0, opaque("marker"));
    reply.entry.parts.insert(3, thought("empty", None));
    set(
        &mut reply,
        json!({
            "part_orders": [{"part": "marker", "order": 0}, {"part": "0", "order": 1},
                {"part": "1", "order": 2}, {"part": "empty", "order": 3},
                {"part": "2", "order": 4}, {"part": "3", "order": 9}],
            "part_keys": ["marker", "0", "1", "empty", "2", "5", "3"],
            "host_parts": [{"part": "marker", "host_code": "server_fallback"},
                {"part": "0", "host_code": "server_fallback"}],
        }),
    );
    let refused = own_rows(vec![reply.clone()], 1, 0).unwrap_err();
    assert!(refused.to_string().contains("opaque"), "{refused}");

    let page = leaving_out(vec![reply.clone()]).unwrap();
    assert_eq!(
        reported(&page),
        [
            (
                1,
                "marker",
                None,
                &LeftOutKind::Opaque("provider.marker".into())
            ),
            (1, "empty", None, &LeftOutKind::Reasoning),
        ]
    );
    let places = &page.places.messages[0].parts;
    let blocks: Vec<_> = places
        .iter()
        .map(|part| (part.part.as_str(), part.block.map(|block| block.block)))
        .collect();
    assert_eq!(
        blocks,
        [
            ("marker", None),
            ("0", Some(0)),
            ("1", Some(1)),
            ("empty", None),
            ("2", Some(2)),
            ("3", Some(3)),
        ]
    );
    assert_eq!(places[4].result.map(|result| result.block), Some(0));
    let stored = marks(&page.rows[0]);
    assert_eq!(stored["host_parts"][0]["part"], "0");
    assert_eq!(stored["host_parts"].as_array().unwrap().len(), 1);
    assert_eq!(stored["part_keys"], json!(["0", "1", "2", "3"]));
    assert_eq!(
        stored["part_orders"],
        json!([{"part": "0", "order": 1}, {"part": "1", "order": 2},
            {"part": "2", "order": 4}, {"part": "3", "order": 9}])
    );
    assert_eq!(page.rides.len(), 2);
    assert_eq!(page.rides[0].part, "2");
    assert_eq!(move_list::check(&move_list(&page)), Ok(()));
}

/// A result keeps its place for the list, which counts the source's parts, and its own row.
#[test]
fn a_carried_result_keeps_its_place_beside_a_left_out_part() {
    let reply = row(
        1,
        0,
        Role::Assistant,
        vec![
            call("a", done("a", "one")).with_tag(1),
            call("b", done("b", "two")).with_tag(2),
        ],
    );
    let words = vec![opaque("x"), text("t", "and").with_tag(3), opaque("y")];
    let mut mixed = row(2, 2, Role::User, words);
    mixed.results = vec![place(1, "a", 1), place(1, "b", 4)];
    set(&mut mixed, json!({"part_keys": ["x", "1", "t", "y", "4"]}));
    let page = leaving_out(vec![reply.clone(), mixed]).unwrap();
    let placed = &page.places.messages[1];
    let results: Vec<_> = placed.results.iter().map(|r| r.index).collect();
    assert_eq!(results, [1, 4]);
    let source = restore_source(&page.rows, &page.places).unwrap();
    assert_eq!(source[1].results, [place(1, "a", 0), place(1, "b", 2)]);
    assert_eq!(source[1].entry.parts[0].id, "1");
    assert_eq!(source[1].facts["part_keys"], json!(["0", "1", "2"]));

    // Nothing but results is left, so the message is their row.
    let mut only = row(2, 2, Role::User, vec![opaque("x")]);
    only.results = vec![place(1, "a", 0), place(1, "b", 2)];
    let page = leaving_out(vec![reply, only]).unwrap();
    assert_eq!(page.rows.len(), 2);
    assert_eq!(page.places.messages[1].parts[0].block, None);
    assert_eq!(page.places.messages[1].results[1].index, 2);
}

#[test]
fn details_without_a_place_are_left_out_one_by_one() {
    let png = {
        let mut file = FileMedia::inline("image/png", None);
        file.name = Some("shot.png".into());
        file.width = Some(3);
        file
    };
    let mut film = FileMedia::inline("video/mp4", None);
    film.duration_ms = Some(4_000);
    film.reasoning = true;
    (film.width, film.height) = (Some(640), Some(480));
    let shown = answered("a", ToolStatus::Denied, "no")
        .with_approval(Approval::new(false))
        .with_attachments(vec![
            Attachment::new("odd", AttachmentItem::Opaque(Opaque::new("p.container"))),
            Attachment::new("shot", AttachmentItem::File(png)),
        ]);
    let spelled = ToolPart::new(
        "b",
        "catalog",
        cortexkit_role_compaction::part::ToolInput::from_text(r#"{ "b": 1, "a": 2 }"#).unwrap(),
        ToolStatus::Error,
    );
    let mut reply = row(
        1,
        0,
        Role::Assistant,
        vec![
            call("0", shown).with_tag(1),
            call("1", spelled).with_tag(2),
            Part::new("2", PartBody::File(film)),
        ],
    );
    reply.results_inline = true;
    let medium = |part: &str, attachment: Option<&str>, mime: &str| Medium {
        part: part.into(),
        attachment: attachment.map(str::to_owned),
        mime: mime.into(),
        bytes: mime.as_bytes().to_vec().into(),
    };
    reply.media = vec![
        medium("0", Some("shot"), "image/png"),
        medium("2", None, "video/mp4"),
    ];
    set(
        &mut reply,
        json!({"tool_times": [item("a", json!({"unanswered": "denied", "outcome": "denied"})),
            item("b", json!({"unanswered": "interrupted"}))]}),
    );
    let page = leaving_out(vec![reply.clone()]).unwrap();
    assert_eq!(
        reported(&page),
        [
            (1, "0", None, &LeftOutKind::Approval),
            (
                1,
                "0",
                Some("odd"),
                &LeftOutKind::Opaque("p.container".into())
            ),
            (1, "0", Some("shot"), &LeftOutKind::FileName),
            (1, "0", None, &LeftOutKind::Denied),
            (1, "2", None, &LeftOutKind::FileDuration),
            (1, "2", None, &LeftOutKind::FileReasoning),
            (1, "2", None, &LeftOutKind::FileSize),
            // Its bytes don't say the height that is missing.
            (1, "0", Some("shot"), &LeftOutKind::FileSize),
        ]
    );
    let source = restore_source(&page.rows, &page.places).unwrap();
    let PartBody::Tool(tool) = &source[0].entry.parts[0].body else {
        panic!("a call stays one");
    };
    assert_eq!(tool.status, ToolStatus::Error);
    assert_eq!(tool.output.as_ref().unwrap().as_str(), "no");
    assert_eq!(tool.attachments().len(), 1);
    assert_eq!(source[0].facts["tool_times"][0]["unanswered"], "denied");
    // A row without a result says by itself that the call was interrupted.
    assert_eq!(
        source[0].facts["tool_times"][1],
        json!({"tool_call_id": "b"})
    );

    // Each one alone is enough for a sealed file to refuse the message.
    for step in 0..7 {
        let mut one = row(1, 0, Role::Assistant, vec![]);
        one.results_inline = true;
        let mut tool = done("a", "yes");
        match step {
            0 => tool.set_approval(Some(Approval::new(true))),
            1 | 2 => {
                if step == 1 {
                    tool = answered("a", ToolStatus::Denied, "no");
                }
                let mut file = FileMedia::inline("application/pdf", None);
                file.name = (step == 2).then(|| "a.pdf".into());
                tool.set_attachments(vec![Attachment::new("f", AttachmentItem::File(file))]);
                one.media = vec![medium("0", Some("f"), "application/pdf")];
            }
            3 => {
                let item = AttachmentItem::Opaque(Opaque::new("p.container"));
                tool.set_attachments(vec![Attachment::new("f", item)]);
            }
            _ => {
                let mut file = FileMedia::inline("video/mp4", None);
                match step {
                    4 => file.duration_ms = Some(1),
                    5 => file.reasoning = true,
                    _ => file.width = Some(1),
                }
                one.entry.parts.push(Part::new("1", PartBody::File(file)));
                one.media = vec![medium("1", None, "video/mp4")];
            }
        }
        one.entry.parts.insert(0, call("0", tool).with_tag(1));
        assert!(own_rows(vec![one.clone()], 1, 0).is_err(), "step {step}");
        assert_eq!(leaving_out(vec![one]).unwrap().left_out.len(), 1);
    }
}

/// Words and usable signatures stay, wherever the source keeps them.
#[test]
fn only_reasoning_that_says_nothing_to_anyone_is_left_out() {
    let mut reply = row(
        1,
        0,
        Role::Assistant,
        vec![
            thought("0", Some("a thought")),
            thought("1", None),
            thought("2", Some("")),
            thought("3", None),
        ],
    );
    set(
        &mut reply,
        json!({"reasoning_summaries": [{"part": 1, "text": "the short form"}]}),
    );
    let page = leaving_out(vec![reply.clone()]).unwrap();
    assert_eq!(kinds(&page.rows[0]), ["reasoning", "redacted"]);
    assert_eq!(
        reported(&page),
        [
            (1, "2", None, &LeftOutKind::Reasoning),
            (1, "3", None, &LeftOutKind::Reasoning),
        ]
    );
    assert_eq!(
        page.rows[0].facts.reasoning_summaries[0].text,
        "the short form"
    );
    // The size of words that are missing isn't a marker but a loss.
    let text_bytes = Some(5);
    let lost = PartBody::Reasoning {
        text: None,
        text_bytes,
    };
    reply.entry.parts[3] = Part::new("3", lost);
    assert!(leaving_out(vec![reply]).is_err());
}

#[test]
fn a_page_that_contradicts_itself_is_refused_in_both_forms() {
    let contradictions: [fn(&mut Vec<NeutralMessage>); 5] = [
        |page| page[1].results[0].call_id = "nobody".into(),
        |page| page[1].results.clear(),
        |page| page.swap(0, 1),
        |page| {
            page[1].results[0].index = 3;
        },
        |page| {
            let file = FileMedia::inline("application/pdf", None);
            page[0]
                .entry
                .parts
                .push(Part::new("file", PartBody::File(file)));
        },
    ];
    let mut results = row(2, 1, Role::User, Vec::new());
    results.results = vec![place(1, "a", 0)];
    let page = vec![
        row(
            1,
            0,
            Role::Assistant,
            vec![call("a", done("a", "x")).with_tag(1)],
        ),
        results,
    ];
    assert!(leaving_out(page.clone()).is_ok());
    for (at, contradict) in contradictions.iter().enumerate() {
        let mut page = page.clone();
        contradict(&mut page);
        assert!(own_rows(page.clone(), 1, 0).is_err(), "strict {at}");
        assert!(leaving_out(page).is_err(), "leaving out {at}");
    }
}

/// Text, picture, text: the order in which the model got them is in the stored result.
#[test]
fn an_ordered_and_a_cut_result_come_back() {
    let files = |ids: [&str; 2]| {
        ids.map(|id| {
            let file = FileMedia::inline("application/pdf", None);
            Attachment::new(id, AttachmentItem::File(file))
        })
    };
    let mut reply = row(
        1,
        0,
        Role::Assistant,
        vec![
            call(
                "a",
                done("a", "one\n\ntwo").with_attachments(files(["f", "g"]).into()),
            )
            .with_tag(1),
            call("b", done("b", "short")).with_tag(2),
            call(
                "c",
                done("c", "plain").with_attachments(files(["f", "g"]).into()),
            )
            .with_tag(3),
        ],
    );
    reply.results_inline = true;
    let medium = |part: &str, id: &str| Medium {
        part: part.into(),
        attachment: Some(id.into()),
        mime: "application/pdf".into(),
        bytes: format!("{part}{id}").into_bytes().into(),
    };
    reply.media = vec![
        medium("a", "f"),
        medium("a", "g"),
        medium("c", "f"),
        medium("c", "g"),
    ];
    let file = |id: &str| ResultItem::File(id.into());
    let words = |words: &str| ResultItem::Text(words.into());
    let form = |part: &str, cut, order| ResultForm {
        part: part.into(),
        cut,
        order,
    };
    let order = vec![words("one"), file("f"), words(""), words("two"), file("g")];
    let cut = Some(ResultCut::new(12, 3_400));
    reply.result_forms = vec![
        form("a", None, order.clone()),
        form("b", cut, Vec::new()),
        // This order says nothing that the part doesn't say.
        form("c", None, vec![words("plain"), file("f"), file("g")]),
    ];
    let page = own_rows(vec![reply.clone()], 1, 0).unwrap();
    let results: Vec<_> = page.rows[1]
        .message
        .content
        .iter()
        .map(|block| match block {
            ContentBlock::ToolResult(result) => result,
            other => panic!("a results row holds {other:?}"),
        })
        .collect();
    let ToolOutput::Parts { parts } = &results[0].output else {
        panic!("an ordered result has parts");
    };
    let shape: Vec<_> = parts
        .iter()
        .map(|part| json!(part)["kind"].clone())
        .collect();
    assert_eq!(shape, ["text", "media", "text", "text", "media"]);
    assert_eq!(results[1].cut, cut);
    let media: Vec<_> = page.rows[1]
        .media
        .iter()
        .map(|m| (m.block, m.part))
        .collect();
    assert_eq!(
        media,
        [(0, Some(1)), (0, Some(4)), (2, Some(1)), (2, Some(2)),]
    );
    let source = restore_source(&page.rows, &page.places).unwrap();
    let order = vec![words("one"), file("1"), words(""), words("two"), file("4")];
    assert_eq!(
        source[0].result_forms,
        [form("0", None, order), form("2", cut, Vec::new())]
    );
    assert_eq!(source[0], normalize(reply.clone()).unwrap());

    let refused = |change: fn(&mut NeutralMessage)| {
        let mut reply = reply.clone();
        change(&mut reply);
        own_rows(vec![reply], 1, 0).unwrap_err().to_string()
    };
    let other = refused(|reply| drop(reply.result_forms[0].order.pop()));
    assert!(other.contains("order of a result"), "{other}");
    let nobody = refused(|reply| reply.result_forms[1].part = "z".into());
    assert!(nobody.contains("names no call"), "{nobody}");
}

/// A model can use one id for two calls, and Model Runner stores their results in a row of their
/// own. The results are told apart by their order.
#[test]
fn results_in_another_row_find_the_calls_that_share_an_id() {
    let calls = vec![
        call("0", done("same", "one")).with_tag(1),
        call("1", running("same")).with_tag(2),
        call("2", done("same", "three")).with_tag(3),
    ];
    let reply = row(1, 0, Role::Assistant, calls);
    let mut results = row(2, 3, Role::User, Vec::new());
    results.results = vec![place(1, "same", 0), place(1, "same", 1)];
    let page = own_rows(vec![reply.clone(), results.clone()], 1, 0).unwrap();
    let answers: Vec<_> = page.rows[1]
        .message
        .content
        .iter()
        .map(|block| match block {
            ContentBlock::ToolResult(result) => (
                result.tool_call_id.0.as_str(),
                json!(result.output)["text"].clone(),
            ),
            _ => panic!("the row holds only results"),
        })
        .collect();
    assert_eq!(
        answers,
        [("same", json!("one")), ("same-3", json!("three"))]
    );
    found_by_a_request(&page);
    let expected: Vec<_> = [reply.clone(), results.clone()]
        .map(|message| normalize(message).unwrap())
        .into();
    assert_eq!(restore_source(&page.rows, &page.places).unwrap(), expected);
    // Where results stay at their source's places, the ids can't change.
    let refused = refusal(vec![reply, results]);
    assert!(
        refused.contains("two results name the same call"),
        "{refused}"
    );
}

/// A system message belongs to its place in a chat that goes on. A sealed one is never sent.
#[test]
fn a_system_message_stays_at_its_place_for_the_model() {
    let page = vec![row(1, 0, Role::System, vec![text("0", "a rule")])];
    let goes_on = own_rows(page.clone(), 1, 0).unwrap();
    assert!(goes_on.rows[0].message.turn_system);
    let sealed = encode_page(page).unwrap();
    assert!(!sealed[0].message.turn_system);
}

/// Parts without a place are put into generated chats. The rows are those of the chat without them.
#[test]
fn a_generated_chat_is_stored_as_if_the_left_out_parts_had_never_been() {
    let mut dice = Dice(0x2512_2026);
    let (mut same, mut left_out) = (0, 0);
    for round in 0..600 {
        let mut plain = chat(&mut dice, false);
        for message in &mut plain {
            message
                .entry
                .parts
                .retain(|part| !matches!(&part.body, PartBody::Reasoning { text: None, .. }));
        }
        let Ok(expected) = own_rows(plain.clone(), 1, 0) else {
            continue;
        };
        let mut odd = plain;
        let mut added = 0;
        for message in &mut odd {
            let mut at = 0;
            while at <= message.entry.parts.len() {
                if dice.one_in(4) {
                    let id = format!("odd-{added}");
                    let part = if dice.one_in(2) {
                        opaque(&id)
                    } else {
                        thought(&id, None)
                    };
                    // The block before which the part goes, among parts and carried results.
                    let results: Vec<_> = message.results.iter().map(|r| r.index).collect();
                    let blocks = message.entry.parts.len() + results.len();
                    let free: Vec<_> = (0..blocks).filter(|b| !results.contains(b)).collect();
                    let block = free.get(at).copied().unwrap_or(blocks);
                    for place in &mut message.results {
                        place.index += usize::from(place.index >= block);
                    }
                    let notices = message.facts.get_mut("notices");
                    for notice in notices.into_iter().flat_map(|n| n.as_array_mut().unwrap()) {
                        let part = notice["part"].as_u64().unwrap();
                        notice["part"] = json!(part + u64::from(part >= block as u64));
                    }
                    message.entry.parts.insert(at, part);
                    added += 1;
                    at += 1;
                }
                at += 1;
            }
        }
        let parts: Vec<Vec<_>> = odd
            .iter()
            .map(|message| message.entry.parts.iter().map(|p| p.id.clone()).collect())
            .collect();
        let page = leaving_out(odd).unwrap_or_else(|error| panic!("round {round}: {error}"));
        assert_eq!(page.left_out.len(), added, "round {round}");
        for (row, expected) in page.rows.iter().zip(&expected.rows) {
            assert_eq!(row.message, expected.message, "round {round}");
            assert_eq!(row.facts, expected.facts, "round {round}");
            assert_eq!(row.media, expected.media, "round {round}");
        }
        assert_eq!(page.rows.len(), expected.rows.len());
        let named = page.places.messages.iter();
        let named = named.map(|place| place.parts.iter().map(|p| p.part.clone()).collect());
        assert_eq!(named.collect::<Vec<Vec<_>>>(), parts);
        assert_eq!(
            restore_source(&page.rows, &page.places).unwrap(),
            restore_source(&expected.rows, &expected.places).unwrap(),
            "round {round}"
        );
        assert_eq!(move_list::check(&move_list(&page)), Ok(()), "round {round}");
        same += 1;
        left_out += added;
    }
    println!("{same} chats, {left_out} parts left out");
    assert!(same > 300 && left_out > 500, "{same} and {left_out}");
}

/// Model Runner says how a call ended, sometimes more than its part does, and its rows have a place
/// for it.
#[test]
fn an_outcome_that_says_more_than_the_part_stays() {
    let ends = |status: ToolStatus, more: Value| {
        let tool = answered("a", status, "stopped");
        let mut reply = row(1, 0, Role::Assistant, vec![call("a", tool).with_tag(1)]);
        reply.results_inline = true;
        set(&mut reply, json!({"tool_times": [item("a", more)]}));
        reply
    };
    let told = |page: Converted| {
        let source = restore_source(&page.rows, &page.places).unwrap();
        source[0].facts["tool_times"][0].clone()
    };
    let cancelled = json!({"outcome": "cancelled", "output_bytes": 90});
    let reply = ends(ToolStatus::Error, cancelled.clone());
    let page = leaving_out(vec![reply.clone()]).unwrap();
    let stored = &page.rows[0].turn.as_ref().unwrap().calls[0];
    let stored = stored.display_fact.as_ref().unwrap();
    assert_eq!(stored.outcome.as_deref(), Some("cancelled"));
    assert_eq!(told(page), item("a", cancelled));
    assert!(own_rows(vec![reply], 1, 0).is_err());

    // What only repeats the part is kept as well, since readers were shown it with the call.
    let same = json!({"outcome": "error", "output_bytes": 7});
    let page = leaving_out(vec![ends(ToolStatus::Error, same.clone())]).unwrap();
    assert_eq!(told(page), item("a", same));
    for (status, outcome) in [(ToolStatus::Error, "ok"), (ToolStatus::Completed, "error")] {
        let reply = ends(status, json!({"outcome": outcome}));
        assert!(leaving_out(vec![reply]).is_err(), "{outcome}");
    }
}

/// A frame around one text and a part that the harness wrote as a whole can stand in one message.
#[test]
fn marks_of_whole_parts_stand_beside_a_frame() {
    let frame = json!([{"part": 4, "code": "queued_message", "head_bytes": 2, "tail_bytes": 1}]);
    let edges = [
        ("4#host_frame:head", "queued_message"),
        ("4#host_frame:tail", "queued_message"),
    ];
    let mark = |(part, code): (&str, &str)| json!({"part": part, "host_code": code});
    let (first, last) = (("2", "interrupted"), ("7", "later"));
    let page = |marks: Vec<Value>| {
        let parts = vec![
            text("2", "stopped"),
            text("4", "> go."),
            text("7", "a note"),
        ];
        let mut words = row(1, 0, Role::User, parts);
        words.tag_base = None;
        set(
            &mut words,
            json!({"host_frames": frame, "host_parts": marks}),
        );
        words
    };
    let with_edges = [first, edges[0], edges[1], last].map(mark).to_vec();
    let without = [first, last].map(mark).to_vec();
    let shown: Vec<_> = [
        ("0", "interrupted"),
        ("1#host_frame:head", "queued_message"),
        ("1#host_frame:tail", "queued_message"),
        ("2", "later"),
    ]
    .map(mark)
    .to_vec();
    for marks_of in [with_edges, without] {
        let inline = Options {
            first: 1,
            tag_before: 0,
            results: Results::Inline,
            signatures: Signatures::Drop,
            unstored: Unstored::Refuse,
        };
        let sealed = convert(vec![page(marks_of.clone())], inline).unwrap();
        let goes_on = own_rows(vec![page(marks_of.clone())], 1, 0).unwrap();
        for stored in [
            &sealed,
            &goes_on,
            &leaving_out(vec![page(marks_of)]).unwrap(),
        ] {
            let own = marks(&stored.rows[0]);
            assert_eq!(own["host_parts"], json!([shown[0], shown[3]]));
            assert_eq!(own["host_frames"][0]["part"], 1);
            let source = restore_source(&stored.rows, &stored.places).unwrap();
            assert_eq!(source[0].facts["host_parts"], json!(shown));
        }
    }
    // A mark that names neither a part nor an edge of the frame, and only one of its edges.
    for wrong in [
        vec![("9", "x")],
        vec![("2#host_frame:head", "x")],
        vec![edges[0]],
    ] {
        let marks: Vec<_> = wrong.into_iter().map(mark).collect();
        assert!(
            own_rows(vec![page(marks.clone())], 1, 0).is_err(),
            "{marks:?}"
        );
        assert!(leaving_out(vec![page(marks.clone())]).is_err(), "{marks:?}");
    }
}

/// The call that a message went out with can stand before everything that moves.
#[test]
fn a_message_that_went_out_with_a_call_before_the_page_is_taken() {
    let mut steer = row(5, 0, Role::User, vec![text("t", "also this")]);
    let delivery = json!({"mode": "tool_result", "call_key": "k-9", "call_carrier": "elsewhere"});
    set(&mut steer, json!({"delivered_as": delivery}));
    let page = leaving_out(vec![steer.clone()]).unwrap();
    assert_eq!(
        reported(&page),
        [(5, "t", None, &LeftOutKind::CarryingCall)]
    );
    let source = restore_source(&page.rows, &page.places).unwrap();
    assert_eq!(
        source[0].facts["delivered_as"],
        json!({"mode": "tool_result"})
    );
    assert!(own_rows(vec![steer.clone()], 1, 0).is_err());

    // With its call in the page it says everything.
    let mut caller = row(4, 0, Role::Assistant, vec![call("c", done("c", "x"))]);
    caller.results_inline = true;
    let key = json!({"call_key": "k-9", "call_carrier": "elsewhere"});
    set(&mut caller, json!({"tool_calls": [item("c", key)]}));
    let page = leaving_out(vec![caller, steer]).unwrap();
    assert!(page.left_out.is_empty());
    let source = restore_source(&page.rows, &page.places).unwrap();
    assert_eq!(source[1].facts["delivered_as"], delivery);
}

/// A row says of a ride only what its notice says. Neither may invent the other.
#[test]
fn a_ride_without_a_notice_and_a_notice_without_a_ride_are_told_apart() {
    let sent = |text: &str| Delivered::new("example-module", text).with_send_id("s");
    let tool = done("a", "x").with_delivered(vec![sent("one"), sent("two"), sent("three")]);
    let mut reply = row(1, 0, Role::Assistant, vec![call("a", tool)]);
    reply.results_inline = true;
    let notice = |text: &str| {
        json!({"part": "a", "call_key": "k", "send_id": "s", "sender": "example-module",
            "text": text, "delivered_as": "tool_result"})
    };
    // In another order than the texts.
    let notices = [notice("three"), notice("never sent"), notice("one")];
    set(
        &mut reply,
        json!({"notices": notices, "tool_calls": [item("a", json!({"call_key": "k"}))]}),
    );
    assert!(own_rows(vec![reply.clone()], 1, 0).is_err());
    let page = leaving_out(vec![reply]).unwrap();
    let kinds = [&LeftOutKind::Notice, &LeftOutKind::Ride].map(|kind| (1, "a", None, kind));
    assert_eq!(reported(&page), kinds);
    // The model gets all three, in their order.
    let rides = page.rides.iter().map(|ride| {
        let text = ride.sent.text.as_ref().unwrap().to_string();
        let notice = ride.notice.as_ref().map(|notice| notice["text"].clone());
        (text, notice)
    });
    let told = |text: &str| (text.to_owned(), Some(json!(text)));
    assert_eq!(
        rides.collect::<Vec<_>>(),
        [told("one"), ("two".into(), None), told("three")]
    );
    let stored = page.rows[1].facts.notices.iter();
    let stored: Vec<_> = stored.map(|notice| notice.text.as_str()).collect();
    assert_eq!(stored, ["three", "one"]);
}
