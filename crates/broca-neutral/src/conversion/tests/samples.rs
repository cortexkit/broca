//! Synthetic chats recorded through Thalamus's real readers of four harnesses, with the rows that
//! it writes for them. Both runners must give the same rows, because each reads the other's.
//!
//! Each `tests/samples/<name>` holds two files.
//!
//! `messages.json` is an array of messages in order, each an object with the fields of
//! `NeutralMessage`: `entry` as `session.entries` serves it in full, `tag_base` (null without
//! numbers), `facts`, `results` as `[{call, call_id, index}]`, `results_inline`, `media` as
//! `[{part, attachment, mime, bytes}]` with the bytes in standard base64, and `listed`. `cuts`
//! says by a call's part how much of its result was cut; here that is a member of `result_forms`.
//!
//! `rows.json` is an array with one object for each row: `records` has its records in the order
//! in which they are written, each as `{name, body}`, where `body` is the stored form in standard
//! base64 (`Record::encode_body`). The run id in them is `sample`. `media` has the row's files as
//! `[{block, part, sha256}]`.

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use broca_session_store::session::ImportMedia;

use super::own_rows::own_rows;
use super::*;
use crate::{restore, restore_source};

fn message(sample: &Value) -> NeutralMessage {
    let field = |name: &str| sample[name].clone();
    let list = |name: &str| sample[name].as_array().cloned().unwrap_or_default();
    let words = |value: &Value| value.as_str().unwrap().to_owned();
    NeutralMessage {
        entry: serde_json::from_value(field("entry")).unwrap(),
        left_out: BTreeSet::new(),
        tag_base: serde_json::from_value(field("tag_base")).unwrap(),
        facts: field("facts").as_object().unwrap().clone(),
        results: list("results")
            .iter()
            .map(|place| ResultPlace {
                call: place["call"].as_u64().unwrap(),
                call_id: words(&place["call_id"]),
                index: place["index"].as_u64().unwrap() as usize,
            })
            .collect(),
        results_inline: sample["results_inline"].as_bool().unwrap(),
        result_forms: sample["cuts"]
            .as_object()
            .into_iter()
            .flatten()
            .map(|(part, cut)| ResultForm {
                part: part.clone(),
                cut: Some(serde_json::from_value(cut.clone()).unwrap()),
                order: Vec::new(),
            })
            .collect(),
        media: list("media")
            .iter()
            .map(|medium| Medium {
                part: words(&medium["part"]),
                attachment: medium["attachment"].as_str().map(str::to_owned),
                mime: words(&medium["mime"]),
                bytes: STANDARD.decode(words(&medium["bytes"])).unwrap().into(),
            })
            .collect(),
        signatures: Vec::new(),
        listed: sample["listed"].as_bool().unwrap(),
    }
}

/// A row in the form of `rows.json`.
fn sampled(row: &Row) -> Value {
    let (mut records, mut media) = (Vec::new(), ImportMedia::default());
    row.clone()
        .into_records("sample", &mut records, &mut media)
        .unwrap();
    let records: Vec<_> = records
        .iter()
        .map(|record| json!({"name": record.name(), "body": STANDARD.encode(record.encode_body())}))
        .collect();
    let media: Vec<_> = row
        .media
        .iter()
        .map(|medium| {
            json!({"block": medium.block, "part": medium.part, "sha256": medium.bytes.sha256()})
        })
        .collect();
    json!({"records": records, "media": media})
}

/// `messages` give exactly `rows`, and come back from both kinds of rows.
fn check(name: &str, messages: Vec<NeutralMessage>, rows: &[Value]) {
    let expected: Vec<_> = messages
        .iter()
        .map(|message| normalize(message.clone()).unwrap())
        .collect();
    let page = encode_page(messages.clone()).unwrap_or_else(|error| panic!("{name}: {error}"));
    let written: Vec<_> = page.iter().map(sampled).collect();
    assert_eq!(written.len(), rows.len(), "{name}");
    for ((written, row), message) in written.iter().zip(rows).zip(&messages) {
        assert_eq!(written, row, "{name}, message {}", message.entry.ordinal);
    }
    assert_eq!(restore(&page).unwrap(), expected, "{name}");
    assert_reads_closed(&page, &expected);
    let own = own_rows(messages, 1, 0).unwrap_or_else(|error| panic!("{name}: {error}"));
    let source = restore_source(&own.rows, &own.places).unwrap();
    assert_eq!(source, expected, "{name}");
}

#[test]
fn recorded_samples_give_the_rows_that_were_recorded_with_them() {
    let folder = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/samples");
    let samples: Vec<_> = std::fs::read_dir(&folder).unwrap().collect();
    assert_eq!(samples.len(), 6, "every recorded sample is there");
    for sample in samples.into_iter().map(|sample| sample.unwrap().path()) {
        let read = |file: &str| -> Vec<Value> {
            let text = std::fs::read(sample.join(file)).unwrap();
            serde_json::from_slice(&text).unwrap()
        };
        let messages = read("messages.json").iter().map(message).collect();
        check(&sample.display().to_string(), messages, &read("rows.json"));
    }
}

/// The form of the samples, on a message made here.
#[test]
fn a_sample_reads_as_the_message_it_was_written_from() {
    let reply = full_reply();
    let sample = json!([{
        "entry": reply.entry, "tag_base": 4, "facts": reply.facts, "results": [],
        "results_inline": true, "listed": true,
        "media": [{"part": "p", "attachment": null, "mime": "text/csv", "bytes": "YSxi"}],
    }]);
    let mut read = message(&sample[0]);
    let medium = read.media.remove(0);
    assert_eq!(medium.bytes, b"a,b".to_vec().into());
    assert_eq!(read, reply);
    let rows = encode_page(vec![reply.clone()]).unwrap();
    let rows: Vec<_> = rows.iter().map(sampled).collect();
    assert_eq!(rows[0]["records"][0]["name"], "Input");
    check("a message", vec![reply], &rows);
}
