//! Which model wrote a reply is kept in the message's own origin, and comes back from there.

use broca_protocol::request::ModelHandle;

use super::*;
use crate::package::{from_package, to_package};
use crate::reply_model;

fn reply(facts: Value) -> NeutralMessage {
    let mut reply = row(1, 0, Role::Assistant, vec![text("0", "Done.").with_tag(1)]);
    set(&mut reply, facts);
    reply
}

fn written_by(model: &str) -> Value {
    json!({"reply_model": {"provider": "example-provider", "model": model}})
}

#[test]
fn a_reply_keeps_the_model_that_wrote_it() {
    let plain = round_trip(vec![reply(json!({}))]).remove(0);
    assert_eq!(plain.message.origin, None);
    // A gateway's own id has a slash.
    for model in ["model-1", "vendor/model-1"] {
        let rows = round_trip(vec![reply(written_by(model))]);
        let origin = ModelHandle::new("example-provider", model);
        assert_eq!(rows[0].message.origin, Some(origin));
        assert!(!rows[0].message.reasoning_is_only_shown());
        // The origin is all that differs from a row without it.
        assert_eq!(rows[0].facts, plain.facts);
        assert_eq!(rows[0].message.content, plain.message.content);

        let read = decode_page(&rows).unwrap();
        assert_eq!(read[0].facts["reply_model"]["model"], model);
        assert_reads_closed(&rows, &read);

        // The same after a journey in the package.
        let entries = super::package::travel(to_package(&read).unwrap());
        assert_eq!(json!(entries[0].facts)["reply_model"]["model"], model);
        let arrived = from_package(entries, &|_| unreachable!("no file")).unwrap();
        assert_eq!(arrived[0].facts["reply_model"]["model"], model);
        let stored = encode_page(arrived).unwrap();
        assert_eq!(stored[0].message, rows[0].message);
    }
}

#[test]
fn only_a_models_reply_names_a_model() {
    let mut words = row(1, 0, Role::User, vec![text("0", "words").with_tag(1)]);
    set(&mut words, written_by("model-1"));
    assert!(refusal(vec![words]).contains("reply_model"));
    assert!(refusal(vec![reply(written_by("model 1"))]).contains("reply_model"));

    // A runner wrote this entry in place of a reply.
    let mut entry = reply(written_by("model-1"));
    set(
        &mut entry,
        json!({"runner_entry": {"code": "host_stored_no_reply"}}),
    );
    let rows = round_trip(vec![entry]);
    assert_eq!(rows[0].message.origin, None);
    let mut stored = rows[0].clone();
    Arc::make_mut(&mut stored.message).origin = Some(ModelHandle::new("p", "m"));
    let read = decode_page(&[stored]).unwrap();
    assert!(read[0].facts.get("reply_model").is_none());
}

/// Rows can hold ids that the contract doesn't allow, and the mark of a reply that no request takes
/// for its own model's.
#[test]
fn a_stored_id_is_served_as_it_is_or_not_at_all() {
    let mut row = round_trip(vec![reply(json!({}))]).remove(0);
    let mut served = |change: &dyn Fn(&mut Message)| {
        change(Arc::make_mut(&mut row.message));
        let model = reply_model(&row.message, &row.facts);
        let read = decode_page(std::slice::from_ref(&row)).unwrap();
        assert_eq!(
            read[0].facts.get("reply_model").cloned(),
            model.as_ref().map(|model| json!(model))
        );
        model.map(|model| format!("{}/{}", model.provider, model.model))
    };
    let made_by = |provider: &str, model: &str| Some(ModelHandle::new(provider, model));
    let shown = Some("anthropic/claude-opus-5".to_owned());
    let known = made_by("anthropic", "claude-opus-5");
    assert_eq!(served(&|message| message.origin = known.clone()), shown);
    let marked = |message: &mut Message| message.show_reasoning_only(known.clone());
    assert_eq!(served(&marked), shown);
    assert_eq!(served(&|message| message.show_reasoning_only(None)), None);
    for (provider, model) in [
        ("anthropic", "claude opus"),
        ("anthropic", ""),
        ("Not A Provider", "model"),
        ("", "model"),
    ] {
        let origin = made_by(provider, model);
        let bad = |message: &mut Message| message.origin = origin.clone();
        assert_eq!(served(&bad), None, "{provider}/{model}");
    }
}
