//! Thinking that a harness showed beside a reply and kept outside it. A sealed row holds it among the
//! reply's blocks and says that it isn't one of its parts.

use std::path::Path;

use broca_session_store::backend::LocalBackend;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::session::{PageDirection, PartRef, PartThrough, SealedPart};
use futures::executor::block_on;

use super::left_out::leaving_out;
use super::own_rows::own_rows;
use super::*;
use crate::package::{from_package, to_package};
use crate::{restore, restore_source, served_entry, Signature};

fn thought(id: &str, words: &str) -> Part {
    let body = PartBody::Reasoning {
        text: Some(words.into()),
        text_bytes: Some(words.len() as u64),
    };
    Part::new(id, body)
}

/// A reply in which `beside` stand among the parts that are its own.
fn reply(beside: &[(usize, Part)]) -> NeutralMessage {
    let mut parts = vec![
        text("words", "Let me look.").with_tag(1),
        thought("own", "This one is in the message."),
        call("call", done("c", "the left one")).with_tag(2),
        text("rest", "The left one.").with_tag(3),
    ];
    for (at, part) in beside {
        parts.insert(*at, part.clone());
    }
    let mut reply = row(1, 0, Role::Assistant, parts);
    reply.results_inline = true;
    reply.left_out = beside.iter().map(|(_, part)| part.id.clone()).collect();
    set(
        &mut reply,
        json!({"host_parts": [{"part": "own", "host_code": "note"}]}),
    );
    reply
}

/// The blocks that `row` says were never in the message.
fn stored(row: &Row) -> Value {
    let display = row.facts.imported_display.as_deref().map(Json::parse);
    let display = display.unwrap_or_default();
    display.get("left_out").cloned().unwrap_or_default()
}

fn ids(parts: &[Part]) -> Vec<&str> {
    parts.iter().map(|part| part.id.as_str()).collect()
}

/// One reply with such thinking at its start, between a call's result and the words after it, and at
/// its end.
fn everywhere() -> NeutralMessage {
    reply(&[
        (0, thought("thought", "I can look.")),
        (4, thought("left_out:0", "So it is the left one.")),
        (6, thought("left_out:1", "Done.")),
    ])
}

#[test]
fn the_mark_goes_into_the_row_and_comes_back() {
    let rows = round_trip(vec![everywhere(), reply(&[])].into_iter().zip(1..).fold(
        Vec::new(),
        |mut all, (mut message, ordinal)| {
            message.entry.ordinal = ordinal;
            message.entry.mid = format!("m{ordinal}");
            message.tag_base = Some((ordinal - 1) * 3);
            for part in &mut message.entry.parts {
                part.tag = part.tag.map(|tag| tag + (ordinal - 1) * 3);
            }
            all.push(message);
            all
        },
    ));
    // The result takes a block of its own, right after its call.
    assert_eq!(stored(&rows[0]), json!([0, 5, 7]));
    assert_eq!(
        stored(&rows[1]),
        Value::Null,
        "nothing says it of the other"
    );
    assert!(rows[1]
        .facts
        .imported_display
        .as_deref()
        .is_none_or(|display| !display.text().contains("left_out")));

    let read = restore(&rows).unwrap();
    let named: Vec<_> = read[0].left_out.iter().map(String::as_str).collect();
    assert_eq!(named, ["0", "5", "7"]);
    assert_eq!(
        ids(&read[0].entry.parts),
        ["0", "1", "2", "3", "5", "6", "7"]
    );
    assert!(read[1].left_out.is_empty());
    assert_reads_closed(&rows, &read);

    let options = Options {
        first: 1,
        tag_before: 0,
        results: Results::Inline,
        signatures: Signatures::Drop,
        unstored: Unstored::Refuse,
    };
    let page = convert(vec![everywhere()], options).unwrap();
    let source = restore_source(&page.rows, &page.places).unwrap();
    assert_eq!(source[0].left_out, read[0].left_out);
}

/// A compaction provider keeps the digest of a message to notice when the history was changed. So
/// the closed reply has to have the one it had while it was in use, when the thinking stood beside
/// it. The parts are called the same here: how a reader in use names them is its own affair.
#[test]
fn the_served_entry_is_the_reply_as_it_was_in_use() {
    let mut with = everywhere();
    let mut read = normalize(with.clone()).unwrap();
    // The mark of a host's own part goes with the part.
    read.entry.host_parts = ["0", "2"]
        .map(|part| serde_json::from_value(json!({"part": part})).unwrap())
        .into();
    let served = served_entry(read.entry, &read.left_out);
    assert_eq!(ids(&served.parts), ["1", "2", "3", "6"]);
    let marked: Vec<_> = served.host_parts.iter().map(|mark| &mark.part).collect();
    assert_eq!(marked, ["2"]);

    let beside = std::mem::take(&mut with.left_out);
    with.entry.parts.retain(|part| !beside.contains(&part.id));
    let mut in_use = normalize(with).unwrap().entry;
    assert_eq!(ids(&in_use.parts), ["0", "1", "2", "4"]);
    for (part, id) in in_use.parts.iter_mut().zip(["1", "2", "3", "6"]) {
        part.id = id.into();
    }
    assert_eq!(in_use.parts, served.parts);
    let digest = entry_digest(in_use.role, in_use.notice.as_ref(), &in_use.parts);
    assert_eq!(digest, served.digest);

    // With the thinking only at the end nothing has another name, and the entries are equal.
    let last = reply(&[(4, thought("thought", "Done."))]);
    let read = normalize(last.clone()).unwrap();
    let served = served_entry(read.entry, &read.left_out);
    let in_use = normalize(reply(&[])).unwrap();
    assert_eq!(served, in_use.entry);
    assert_ne!(normalize(last).unwrap().entry.digest, in_use.entry.digest);
}

#[test]
fn a_part_that_no_runner_shows_beside_a_reply_is_refused_by_its_name() {
    let signature = |part: &str| PartSignature {
        part: part.into(),
        signature: Signature::new("acme".into(), "one".into(), "c2lnbmVk".into()),
    };
    type Change = fn(&mut NeutralMessage, PartSignature);
    let changes: [(Change, &str, &str); 7] = [
        (|_, _| {}, "words", "isn't reasoning"),
        (|_, _| {}, "call", "isn't reasoning"),
        (|_, _| {}, "nobody", "isn't there"),
        (
            |reply, signature| reply.signatures.push(signature),
            "own",
            "has a signature",
        ),
        (
            |reply, _| reply.entry.parts[1].seal = Seal::Signed,
            "own",
            "has a signature",
        ),
        (
            |reply, _| reply.entry.parts[1].seal = Seal::Encrypted,
            "own",
            "has a signature",
        ),
        (
            |reply, _| {
                reply.entry.parts[1].body = PartBody::Reasoning {
                    text: None,
                    text_bytes: None,
                }
            },
            "own",
            "the provider withheld",
        ),
    ];
    for (change, part, reason) in changes {
        let mut message = reply(&[]);
        change(&mut message, signature(part));
        message.entry.ordinal = 7;
        message.left_out.insert(part.into());
        match encode_page(vec![message]) {
            Err(ConvertError::Unsupported {
                ordinal: 7,
                reason: said,
            }) => assert!(
                said.contains(&format!("{part:?}")) && said.contains(reason),
                "{said:?} instead of {reason:?}"
            ),
            other => panic!("{other:?} instead of {reason:?}"),
        }
    }
    // What the store's own check refuses names the block.
    let mut omitted = reply(&[(0, thought("thought", "I can look."))]);
    omitted.entry.parts[0].omitted = true;
    let said = refusal(vec![omitted]);
    assert!(said.contains("left_out at block 0"), "{said}");
}

/// In a chat that goes on, the row that is in use and the closed one are the same. So the thinking is
/// stored like any other part, and nothing marks it.
#[test]
fn a_chat_that_goes_on_stores_such_a_part_like_any_other() {
    let mut plain = everywhere();
    plain.left_out.clear();
    for convert in [
        (|message| own_rows(vec![message], 1, 0)) as fn(NeutralMessage) -> _,
        |message| leaving_out(vec![message]),
    ] {
        let (marked, plain) = (
            convert(everywhere()).unwrap(),
            convert(plain.clone()).unwrap(),
        );
        for (marked, plain) in marked.rows.iter().zip(&plain.rows) {
            assert_eq!(marked.message, plain.message);
            assert_eq!(marked.facts, plain.facts);
        }
        assert!(marked.rows.iter().all(|row| stored(row).is_null()));
        let source = restore_source(&marked.rows, &marked.places).unwrap();
        assert!(source[0].left_out.is_empty());
        assert_eq!(source[0].entry.parts.len(), 7);
    }
}

/// The package has no place for the mark. The thinking travels as reasoning with only its words, and
/// the runner that takes it decides what its own messages can hold.
#[test]
fn a_reply_with_the_mark_still_goes_into_a_package() {
    let rows = encode_page(vec![everywhere()]).unwrap();
    let packed = to_package(&restore(&rows).unwrap()).unwrap();
    let packed = super::package::travel(packed);
    let parts = json!(packed[0].parts);
    for (at, words) in [
        (0, "I can look."),
        (4, "So it is the left one."),
        (6, "Done."),
    ] {
        assert_eq!(parts[at]["kind"], "reasoning", "{parts}");
        assert_eq!(parts[at]["text"], words, "{parts}");
        assert!(parts[at].get("signature").is_none(), "{parts}");
        assert!(parts[at]
            .get("omitted")
            .is_none_or(|omitted| omitted == false));
    }
    assert!(!json!(packed).to_string().contains("left_out"));
    let back = from_package(packed, &|_| panic!("the reply has no file")).unwrap();
    assert!(back[0].left_out.is_empty());
    assert_eq!(back[0].entry.parts.len(), 7);
}

/// Where a part that no row can hold is left out before one with the mark, the mark follows its part.
#[test]
fn the_mark_follows_its_part_when_another_one_is_left_out() {
    let withheld = PartBody::Reasoning {
        text: None,
        text_bytes: None,
    };
    let mut message = reply(&[(4, thought("thought", "Done."))]);
    message.entry.parts.insert(0, Part::new("empty", withheld));
    let options = Options {
        first: 1,
        tag_before: 0,
        results: Results::Inline,
        signatures: Signatures::Drop,
        unstored: Unstored::LeaveOut,
    };
    let page = convert(vec![message], options).unwrap();
    assert_eq!(page.left_out.len(), 1);
    assert_eq!(stored(&page.rows[0]), json!([5]));
    let source = restore_source(&page.rows, &page.places).unwrap();
    let last = source[0].entry.parts.last().unwrap();
    assert_eq!(source[0].left_out, BTreeSet::from([last.id.clone()]));
}

/// An archive that another process sealed, long ago: its files are all that this one has.
#[test]
fn a_recorded_archive_gives_the_mark_to_its_reader() {
    let recorded = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../broca-session-store/tests/samples/left-out-blocks");
    let manifest = std::fs::read_to_string(recorded.join("manifest.json")).unwrap();
    let manifest: Value = serde_json::from_str(&manifest).unwrap();
    let archive = &manifest["archives"][0];
    let (part, through) = (&archive["part"], &archive["part"]["through"]);
    let words = |value: &Value| value.as_str().unwrap().to_owned();
    let number = |value: &Value| value.as_u64().unwrap();
    let part = PartRef {
        locator: words(&part["locator"]),
        incarnation: words(&part["incarnation"]),
        position: words(&part["position"]),
        first: number(&part["first"]),
        tag_before: number(&part["tag_before"]),
        through: PartThrough {
            ordinal: number(&through["ordinal"]),
            mid: words(&through["mid"]),
            tag_checkpoint: number(&through["tag_checkpoint"]),
        },
    };
    let store = LocalBackend::new(recorded.join(words(&archive["store"])));
    // The archive isn't encrypted, so any key will do.
    let key = DeploymentKey::new(1, &[0; 32]);
    let entries = block_on(async {
        let opened = SealedPart::open(store, &key, &part).await.unwrap();
        let forward = PageDirection::Forward;
        opened.entries(part.first, forward, 10).await.unwrap()
    });
    let rows: Vec<_> = entries
        .iter()
        .map(|entry| ClosedRow {
            message: &entry.message,
            facts: entry.state.facts.as_deref().unwrap(),
            turn: entry.state.turn.as_deref(),
        })
        .collect();
    let read = read_closed(&rows).unwrap();
    let (mut marked, mut served) = (Vec::new(), Vec::new());
    for message in read {
        marked.push(
            message
                .left_out
                .iter()
                .cloned()
                .collect::<Vec<_>>()
                .join(" "),
        );
        let entry = served_entry(message.entry, &message.left_out);
        served.push(ids(&entry.parts).join(" "));
    }
    assert_eq!(marked, ["", "0 4", "2"]);
    assert_eq!(served, ["0", "1 2 5", "0 1"]);
}
