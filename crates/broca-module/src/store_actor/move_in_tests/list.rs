//! The list of where every message went.

use cortexkit_role_compaction::move_list::{check, MoveList};
use cortexkit_role_compaction::view::{Edit, EditOp, View};
use serde_json::value::to_raw_value;

use super::*;
use crate::store_entries::{serve_compaction, EntryAttribution};

fn compaction(view: Option<&View>) -> Value {
    let mut compaction = json!({"provider": PROVIDER, "preset": "head"});
    if let Some(view) = view {
        compaction["view"] = json!(view);
    }
    compaction
}

async fn asked_by_provider(actor: &Actor, method: &str, params: Value) -> Value {
    let body = serve_compaction(
        &actor.parts,
        Some(&actor.session),
        &bind(),
        Some(PROVIDER),
        method,
        &to_raw_value(&params).unwrap(),
        &EntryAttribution::Known(false),
        None,
    )
    .await
    .unwrap_or_else(|refused| panic!("{method}: {refused:?}"));
    serde_json::from_str(body.get()).unwrap()
}

/// The bytes of the list that `reply` names, read as the provider reads them.
async fn list_of(actor: &Actor, reply: &ImportReply) -> Vec<u8> {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    let list = reply.list.as_ref().unwrap();
    let mut bytes = Vec::new();
    loop {
        let page = json!({"list_id": list.id, "offset": bytes.len(), "limit": 700});
        let page = asked_by_provider(actor, "harness_move.list_page", page).await;
        bytes.extend(
            STANDARD
                .decode(page["data_base64"].as_str().unwrap())
                .unwrap(),
        );
        if page["next_offset"].is_null() {
            break;
        }
    }
    assert_eq!(
        (bytes.len() as u64, hex(&bytes)),
        (list.bytes, list.sha256.clone())
    );
    bytes
}

/// The recorded packages after a border: every message of the source is named once, in order,
/// beside the entry that the session serves, and the view comes along as it is.
#[tokio::test]
async fn the_list_says_what_the_session_serves() {
    let view = View::seal(
        7,
        vec![Edit::new(
            1,
            EditOp::Cut {
                through: "msg_x".into(),
            },
        )],
    );
    for harness in samples::HARNESSES {
        let plain = samples::sample(harness, json!({"tag_floor": 0}));
        let end = plain.bytes.iter().position(|byte| *byte == b'\n').unwrap();
        // The sample counts from 1. Behind a border every number is higher.
        let mut lines = String::new();
        for line in std::str::from_utf8(&plain.bytes[end + 1..])
            .unwrap()
            .lines()
        {
            let mut entry: Value = serde_json::from_str(line).unwrap();
            entry["source_entry"] = json!(entry["source_entry"].as_u64().unwrap() + BORDER);
            for part in entry["parts"].as_array_mut().unwrap() {
                if let Some(at) = part.get("result_entry").and_then(Value::as_u64) {
                    part["result_entry"] = json!(at + BORDER);
                }
            }
            lines.push_str(&format!("\n{entry}"));
        }
        lines.push('\n');
        let mut header = header(true);
        header["compaction"] = compaction(Some(&view));
        let mut through = plain.header["through"].clone();
        through["source_entry"] = json!(through["source_entry"].as_u64().unwrap() + BORDER);
        header["through"] = through.clone();
        let packed =
            Packed::with_header(&plain.bytes[..end], lines.as_bytes(), plain.media, header);
        let (actor, reply) = taken_in(packed, None).await;
        let list: MoveList = serde_json::from_slice(&list_of(&actor, &reply).await).unwrap();
        check(&list).unwrap();
        assert_eq!(list.messages.len() as u64, reply.list.unwrap().messages);
        assert_eq!(list.view.as_ref(), Some(&view));
        assert_eq!(list.tag_floor, Some(5_000));
        assert_eq!(list.source_session, "source-session");
        assert_eq!(list.source_harness, plain.header["source"]["harness"]);
        assert_eq!(
            json!(list.project),
            json!({"id": "project-1", "root": "/work/project"})
        );
        let border = &list.sealed_through;
        assert_eq!(
            (border.ordinal, border.tag_checkpoint),
            (BORDER, BORDER_TAG)
        );
        assert_eq!(
            json!(list.source_newest)["ordinal"],
            through["source_entry"]
        );

        let entries = crate::store_entries::all_entries(&actor.session)
            .await
            .unwrap();
        assert_eq!(list.messages.len(), entries.len());
        for (row, entry) in list.messages.iter().zip(&entries) {
            assert_eq!(
                row.entry,
                broca_core::compaction_v2::entries::compact(entry)
            );
        }
        let first = entries
            .iter()
            .flat_map(|entry| &entry.parts)
            .find_map(|part| part.tag);
        assert_eq!(
            first,
            Some(BORDER_TAG + 1),
            "the numbers count on from the border"
        );
        // Every part of the source is named once, and the ones of a kind became that kind.
        for source in list
            .messages
            .iter()
            .filter_map(|row| row.source.as_ref())
            .flatten()
        {
            for part in &source.parts {
                assert!(part.to.len() <= 1, "{harness}: {part:?}");
            }
        }
    }
}

/// One old message of every kind that this store has no place for: the chat comes in without it,
/// and the list says that the part went nowhere.
#[tokio::test]
async fn what_has_no_place_here_is_left_out_and_named() {
    let entry = |number: u64, role: &str, parts: Value, facts: Value| -> Entry {
        serde_json::from_value(json!({
            "source_entry": BORDER + number, "source_mid": format!("mid-{number}"),
            "role": role, "parts": parts, "at_ms": 5, "facts": facts,
        }))
        .unwrap()
    };
    let png: &[u8] = &[7; 40];
    let file = json!({"kind": "file", "id": "shot", "media_ref": "shot", "mime": "text/plain",
        "bytes": png.len(), "sha256": hex(png)});
    let entries = [
        entry(
            1,
            "user",
            json!([{"kind": "text", "id": "t", "text": "go"}]),
            json!({"written_at": 5}),
        ),
        entry(
            2,
            "assistant",
            json!([
                {"kind": "opaque", "id": "timer", "provider_kind": "reasoning_deadline", "size": 12},
                {"kind": "reasoning", "id": "hidden"},
                {"kind": "text", "id": "words", "text": "done"},
                {"kind": "tool", "id": "asked", "call_id": "c1", "name": "run", "input": {},
                    "status": "completed", "output": "yes", "output_format": "text",
                    "approval": {"approved": true, "reason": "fine"},
                    "attachments": [
                        {"kind": "opaque", "id": "odd", "provider_kind": "thing"},
                        file,
                    ]},
                {"kind": "tool", "id": "denied", "call_id": "c2", "name": "run", "input": {},
                    "status": "denied", "output": "no", "output_format": "text",
                    "attachments": [file]},
            ]),
            json!({"written_at": 5}),
        ),
        entry(
            3,
            "assistant",
            json!([{"kind": "opaque", "id": "only", "provider_kind": "clock_call"}]),
            json!({"written_at": 5}),
        ),
    ];
    let media = BTreeMap::from([(hex(png), png.to_vec())]);
    let mut header = header(true);
    header["compaction"] = compaction(None);
    let (actor, reply) = taken_in(Packed::of(&entries, &media, header.clone()), None).await;
    // The log says how much is missing, and nothing that the source wrote.
    let packed = Packed::of(&entries, &media, header);
    let request = packed.request();
    let package = crate::move_in::package::read(&packed, &request).await;
    let package = package.unwrap();
    let start = broca_session_store::head::SessionStart {
        first_ordinal: BORDER + 1,
        tag_before: BORDER_TAG,
    };
    let media = media
        .into_iter()
        .map(|(sha, bytes)| (sha, Some(bytes)))
        .collect();
    let rows = crate::move_in::seed::rows(&package, &request, start, media, None).unwrap();
    let counts = json!(crate::move_in::seed::left_out(&rows));
    assert_eq!(counts["opaque"], 3);
    assert_eq!(counts["reasoning"], 1);
    assert!(!counts.to_string().contains("clock_call"));

    let list: MoveList = serde_json::from_slice(&list_of(&actor, &reply).await).unwrap();
    check(&list).unwrap();
    assert_eq!(list.view, None);
    let mut went = BTreeMap::new();
    let mut attached = None;
    for source in list
        .messages
        .iter()
        .filter_map(|row| row.source.as_ref())
        .flatten()
    {
        for part in &source.parts {
            went.insert(part.id.clone(), part.to.clone());
            if part.id == "asked" {
                attached.clone_from(&part.attachments);
            }
        }
    }
    let kept = |id: &str| went[id].len();
    assert_eq!(["timer", "hidden", "only"].map(kept), [0, 0, 0]);
    assert_eq!(["t", "words", "asked", "denied"].map(kept), [1, 1, 1, 1]);
    let attached = json!(attached.unwrap());
    assert_eq!(attached[0], json!({"id": "odd", "to": []}));
    assert_eq!(attached[1]["id"], "shot");
    assert_eq!(attached[1]["to"].as_array().unwrap().len(), 1);
}

/// The first send of the chat has to name the model and the preset that the list was made for. The
/// import doesn't say which variant of the model it is, so any may follow.
#[tokio::test]
async fn the_first_send_names_what_the_list_was_made_for() {
    let mut header = header(true);
    header["compaction"] = compaction(None);
    let (actor, _) = taken_in(Packed::of(&[], &BTreeMap::new(), header), None).await;
    let plan = json!({"compaction_item": {"provider": PROVIDER, "preset": "head"}});
    let manifest = broca_records::record::PlanManifest {
        route_providers: Vec::new(),
        rich_ui: None,
        plan: broca_records::record::OpaqueJson::from_json_text(plan.to_string()).unwrap(),
        plan_identity: "plan-1".into(),
        composition_digest: "composition".into(),
        tools: Default::default(),
        system_text: String::new(),
        system_digest: "system".into(),
        join_version: 1,
        role_versions: Default::default(),
        fetches: Vec::new(),
        declarations: Vec::new(),
    };
    let plan = crate::actor::SendPlan {
        identity: "plan-1".into(),
        manifest: Some(Arc::new(manifest)),
        model_check: None,
    };
    let mut request = said("go on");
    request.variant = Some("high".into());
    assert_eq!(actor.check_move_start(&request, Some(&plan)).await, Ok(()));
    request.model.model_id = "another".into();
    assert!(actor.check_move_start(&request, Some(&plan)).await.is_err());
}

/// With nothing in use after the border, the list names the border alone.
#[tokio::test]
async fn a_chat_without_a_message_in_use_has_an_empty_list() {
    let mut header = header(true);
    header["compaction"] = compaction(None);
    let (actor, reply) = taken_in(Packed::of(&[], &BTreeMap::new(), header), None).await;
    let list: MoveList = serde_json::from_slice(&list_of(&actor, &reply).await).unwrap();
    check(&list).unwrap();
    assert!(list.messages.is_empty());
    assert_eq!(
        (list.newest.ordinal, list.newest.mid.as_str()),
        (BORDER, "border")
    );
    assert_eq!(actor.session.conversation.placed, BORDER);
}

/// The first view of a chat that nothing was sealed of has no cut, and its provider says 0 for the
/// highest number before the messages it kept. The chat's highest number is right as well.
#[tokio::test]
async fn a_chat_that_begins_here_takes_a_first_view_without_a_cut() {
    use crate::store_import::InstallViewCommand;
    let view = View::seal(1, Vec::new());
    for (tag_checkpoint, taken) in [(0, true), (5_000, true), (7, false)] {
        let packed = samples::sample(samples::HARNESSES[0], json!({"tag_floor": 5_000}));
        let (mut actor, _) = taken_in(packed, None).await;
        assert_eq!(actor.session.first_ordinal(), 1);
        let command = StoreCommand::InstallView(Box::new(InstallViewCommand {
            tag_checkpoint: Some(tag_checkpoint),
            view: to_raw_value(&view).unwrap(),
            principal: super::super::import_tests::core(),
        }));
        let (outcome, _) = Box::pin(actor.store_command(command)).await;
        match outcome {
            StoreOutcome::ViewInstalled(reply) => assert!(taken, "{reply:?}"),
            other => {
                assert!(!taken, "{tag_checkpoint}: {other:?}");
                assert_eq!(refusal(other).code, "tag_checkpoint_mismatch");
            }
        }
    }
}

/// The chat's messages took numbers above the highest one that its package names, so the provider
/// is told the highest of both. No later message gets one of them again.
#[tokio::test]
async fn the_lists_highest_number_counts_the_messages_in_use() {
    let texts: Vec<Entry> = (1..=3)
        .map(|number| {
            let part = json!([{"kind": "text", "id": "p", "text": "words"}]);
            let entry = json!({
                "source_entry": BORDER + number, "source_mid": format!("mid-{number}"),
                "role": "user", "parts": part, "at_ms": 5, "facts": {"written_at": 5},
            });
            serde_json::from_value(entry).unwrap()
        })
        .collect();
    let mut header = header(true);
    header["compaction"] = compaction(None);
    for (floor, highest) in [(BORDER_TAG, BORDER_TAG + 3), (500, 500)] {
        header["tag_floor"] = json!(floor);
        let packed = Packed::of(&texts, &BTreeMap::new(), header.clone());
        let (actor, reply) = taken_in(packed, None).await;
        let list: MoveList = serde_json::from_slice(&list_of(&actor, &reply).await).unwrap();
        assert_eq!(list.tag_floor, Some(highest));
    }
}

/// Two calls of one reply. A person's message holds the second one's result beside words, and the
/// next message holds only the first one's. Results stand right after the reply here, so the
/// first message goes on after them, and the second has no row of its own.
fn results_in_two_messages(last: &str) -> [Entry; 4] {
    let entry = |number: u64, mid: &str, role: &str, parts: Value| {
        serde_json::from_value(json!({
            "source_entry": number, "source_mid": mid, "role": role, "parts": parts,
            "at_ms": 5, "facts": {"written_at": 5},
        }))
        .unwrap()
    };
    let call = |id: &str, message: u64| {
        json!({"kind": "tool", "id": id, "call_id": id, "name": "run", "input": {},
            "status": "completed", "output": "yes", "output_format": "text",
            "result_entry": message, "result_index": 0})
    };
    let text = |id: &str| json!([{"kind": "text", "id": id, "text": "words"}]);
    [
        entry(
            1,
            "reply",
            "assistant",
            json!([call("c1", 3), call("c2", 2)]),
        ),
        entry(2, "mixed", "user", text("1")),
        entry(3, "later", "user", json!([])),
        entry(4, last, "user", text("0")),
    ]
}

async fn receipt_of(entries: &[Entry]) -> Vec<(String, Option<u64>)> {
    let packed = Packed::of(entries, &BTreeMap::new(), header(false));
    let (actor, _) = taken_in(packed, None).await;
    let receipt = actor.session.import_receipt().await.unwrap().unwrap();
    let moves = receipt.moves.into_iter();
    moves.map(|moved| (moved.mid, moved.ordinal)).collect()
}

/// The receipt names every message of the source once, also one that has no row of its own, and
/// the rows that were added.
#[tokio::test]
async fn a_message_without_a_row_is_still_named() {
    let named = |mid: &str, ordinal| (mid.to_owned(), ordinal);
    assert_eq!(
        receipt_of(&results_in_two_messages("after")).await,
        [
            named("reply", Some(1)),
            named("xmove-012.2", Some(2)),
            named("xmove-012.3", Some(3)),
            named("mixed", Some(4)),
            named("later", None),
            named("after", Some(5)),
        ]
    );
}

/// An added row's id is made of the move's name and the row's number. A message of the chat can
/// have that id from an earlier move of the same name, so the row gets another one.
#[tokio::test]
async fn an_added_row_takes_no_id_that_the_chat_has() {
    let moves = receipt_of(&results_in_two_messages("xmove-012.2")).await;
    let added = moves.iter().find(|(_, ordinal)| *ordinal == Some(2));
    assert_eq!(added.unwrap().0, "xmove-012.11");
    assert_eq!(moves.last().unwrap(), &("xmove-012.2".to_owned(), Some(5)));
}

/// A text that went out with a tool's result, from a source that doesn't say in which ways it was
/// allowed to: it was allowed this one.
#[tokio::test]
async fn a_text_sent_with_a_result_may_go_with_a_result() {
    let call = json!([{"kind": "tool", "id": "0", "call_id": "c1", "name": "run", "input": {},
        "status": "completed", "output": "yes", "output_format": "text",
        "delivered": [{"sender": "example-module", "text": "a reminder", "text_bytes": 10,
            "send_id": "s-1"}]}]);
    let entry = json!({"source_entry": 1, "source_mid": "reply", "role": "assistant",
        "parts": call, "at_ms": 5, "facts": {"written_at": 5}});
    let entry: Entry = serde_json::from_value(entry).unwrap();
    let packed = Packed::of(&[entry], &BTreeMap::new(), header(false));
    let (actor, _) = taken_in(packed, None).await;
    let records = actor.session.open_log_records().await.unwrap();
    let mut rides = records.iter().filter_map(|(_, record)| match record {
        broca_session_store::record::Record::ResultAppend(append) => append.ride.as_ref(),
        _ => None,
    });
    assert_eq!(rides.next().unwrap().forms, ["tool_result"]);
    assert!(rides.next().is_none());
}

/// Nothing of a young chat is sealed. Its list has no border and names every message, and the view
/// that its source applied comes along, unless it cuts: a cut needs a border before it.
#[tokio::test]
async fn a_chat_with_nothing_sealed_has_a_list_without_a_border() {
    let message = json!({
        "source_entry": 1, "source_mid": "mid-1", "role": "user", "at_ms": 5,
        "parts": [{"kind": "text", "id": "p", "text": "words"}], "facts": {"written_at": 5},
    });
    let message: Entry = serde_json::from_value(message).unwrap();
    let packed = |view: &View| {
        let mut header = json!({"tag_floor": 0, "sealed": {"parts": []}});
        header["compaction"] = compaction(Some(view));
        Packed::of(std::slice::from_ref(&message), &BTreeMap::new(), header)
    };
    let view = View::seal(3, Vec::new());
    let (actor, reply) = taken_in(packed(&view), None).await;
    let bytes = list_of(&actor, &reply).await;
    let list: MoveList = serde_json::from_slice(&bytes).unwrap();
    check(&list).unwrap();
    let sent: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(sent.get("sealed_through"), None);
    assert_eq!((list.border(), list.view.as_ref()), (None, Some(&view)));
    let rows: Vec<_> = list.messages.iter().map(|row| row.entry.ordinal).collect();
    assert_eq!(rows, [1]);
    assert_eq!((list.newest.ordinal, list.tag_floor), (1, Some(1)));

    let through = "mid-1".into();
    let cut = View::seal(3, vec![Edit::new(1, EditOp::Cut { through })]);
    let packed = Arc::new(packed(&cut));
    let mut actor = empty(None).await;
    let command = command(&packed, packed.request(), Told::default());
    let refused = refusal(asked(&mut actor, command).await);
    assert_eq!(refused.code, "harness_move_package_invalid");
    assert_eq!(
        refused.detail,
        Some(json!({"reason": "invalid_compaction"}))
    );
}
