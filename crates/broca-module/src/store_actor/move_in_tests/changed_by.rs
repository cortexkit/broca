//! A message that modules changed before it was stored says so after its chat moved, whatever is
//! done with the chat then.

use broca_session_store::session::{Carry, Cold};

use super::*;
use crate::move_package::Order;

/// A chat of messages that these modules changed, each answered, after `before` other messages.
fn chat(before: u64, messages: &[&[&str]]) -> Vec<Entry> {
    let mut entries = Vec::new();
    for modules in messages {
        for role in ["user", "assistant"] {
            let ordinal = before + entries.len() as u64 + 1;
            let mut entry = json!({
                "source_entry": ordinal, "source_mid": format!("source-{ordinal}"), "role": role,
                "at_ms": ordinal,
                "parts": [{"kind": "text", "id": "text", "text": format!("words {ordinal}")}],
                "facts": {"written_at": ordinal},
            });
            if role == "user" {
                entry["facts"]["client_message_id"] = json!(format!("app-{ordinal}"));
                if !modules.is_empty() {
                    entry["facts"]["changed_by"] = json!(modules);
                }
            }
            entries.push(serde_json::from_value(entry).unwrap());
        }
    }
    entries
}

/// `changed_by` of each entry's facts.
fn named(entries: &[Entry]) -> Vec<Value> {
    let facts = entries.iter().map(|entry| json!(entry.facts));
    facts.map(|facts| facts["changed_by"].clone()).collect()
}

#[tokio::test]
async fn a_moved_message_keeps_who_changed_it() {
    let messages: [&[&str]; 3] = [&["hide-phones"], &["hide-phones", "translate"], &[]];
    let expected = [
        json!(["hide-phones"]),
        Value::Null,
        json!(["hide-phones", "translate"]),
        Value::Null,
        Value::Null,
        Value::Null,
    ];
    let model = ModelHandle::new("provider", "model");
    for border in [false, true] {
        let chat = chat(if border { BORDER } else { 0 }, &messages);
        let mut actor = moved(&chat, &BTreeMap::new(), border, None, &model).await;

        // The page of `session.read` has the member on exactly these messages, also when nobody asks
        // for display facts, and the row of `session.history` repeats it.
        for include_display_facts in [false, true] {
            let mut request = crate::serve::SessionReadRequest::new(bind(), Some(1), None);
            request.include_display_facts = include_display_facts;
            let parts = MemoryParts::default();
            let page = crate::store_read::serve_view(&actor.session, &parts, &request).await;
            let page = page.unwrap();
            let own = page.messages.len() - expected.len();
            for (message, expected) in page.messages[own..].iter().zip(&expected) {
                let row = json!(message);
                assert_eq!(row["changed_by"], *expected, "{row}");
                serde_json::from_value::<cortexkit_role_llm_runner::read::ReadMessage>(row)
                    .unwrap()
                    .check_changed_by(json!(message.message.role).as_str().unwrap())
                    .unwrap();
                let row = json!(crate::history::project(message, None));
                assert_eq!(row["changed_by"], *expected, "{row}");
                let raw = crate::history::raw_entry(message, 1);
                assert_eq!(raw["changed_by"], *expected, "{raw}");
            }
        }

        // It leaves with the chat only once every runner reads it.
        let out = entries_of(&actor.session).await;
        assert_eq!(named(&out), expected);
        let again = moved(&out, &BTreeMap::new(), border, None, &model).await;
        assert_eq!(entries_of(&again.session).await, out);
        if !border {
            let order = Order {
                package_id: "0123456789abcdef.1".into(),
                runner_module: "this-runner".into(),
                sealed: None,
                created_at_ms: 7,
            };
            let parts = MemoryParts::default();
            let package = crate::move_package::build(&actor.session, &parts, &order, &|_| ()).await;
            let (_, entries) = crate::move_package::tests::read(&package.unwrap(), 1_000);
            assert_eq!(named(&entries), vec![Value::Null; expected.len()]);
        }

        // Neither a cut nor a cold start loses it.
        let backend = *actor.session.backend();
        let before = samples::shown(backend).await;
        assert!(before[0].to_string().contains("translate"));
        let carry = Carry::default();
        let last = actor.session.entries(1, 100).await.unwrap();
        let cut = last.last().unwrap().ordinal - 1;
        let sealed = actor.session.seal_at_entry(cut, &carry, 10_000).await;
        assert!(sealed.unwrap().is_some());
        assert_eq!(samples::shown(backend).await, before, "after the cut");
        let cold = actor.session.cold(u64::MAX, 1, &carry).await.unwrap();
        assert!(matches!(cold, Cold::Applied { .. }), "{cold:?}");
        assert_eq!(samples::shown(backend).await, before, "gone cold");
    }
}
