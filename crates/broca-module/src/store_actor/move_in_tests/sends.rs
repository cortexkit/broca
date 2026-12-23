//! Sends that name a message which came with the chat.

use super::*;
use crate::actor::{SendKey, SendOutcome};

fn message(number: u64, mid: &str, text: &str, facts: Value) -> Entry {
    let part = json!([{"kind": "text", "id": "p", "text": text}]);
    serde_json::from_value(json!({
        "source_entry": number, "source_mid": mid, "role": "user", "parts": part,
        "at_ms": 5, "facts": facts,
    }))
    .unwrap()
}

/// A person's message with two texts became two messages in the harness that the chat comes from.
/// Only the first keeps the ids. What it says isn't what was sent, so it isn't compared.
#[tokio::test]
async fn a_message_that_was_split_is_known_by_its_ids_alone() {
    let sent = json!({"written_at": 5, "created_at": 4, "sender": "example-app"});
    let with = |members: Value| {
        let mut facts = sent.clone();
        for (name, value) in members.as_object().unwrap() {
            facts[name] = value.clone();
        }
        facts
    };
    let entries = [
        message(
            1,
            "one",
            "first text",
            with(json!({"client_message_id": "app-1"})),
        ),
        message(2, "two", "second text", sent.clone()),
        message(
            3,
            "three",
            "alone",
            with(json!({"client_message_id": "app-3"})),
        ),
        message(4, "four", "from later", with(json!({"created_at": 9}))),
    ];
    let packed = Packed::of(&entries, &BTreeMap::new(), header(false));
    let (mut actor, _) = taken_in(packed, None).await;
    let mut answer = async |app_id: &str, text: &str| {
        let mut request = said(text);
        request.client_message_id = Some(app_id.into());
        request.principal = Some(broca_protocol::BindPrincipal::Reserved {
            module_id: "example-app".into(),
        });
        // From broca itself, so that no owner is asked for.
        request.scope = broca_protocol::SendScope::Internal;
        let key = SendKey::SendId("send".into());
        let answer = actor.sent_before(&request, broca_protocol::Delivery::Queue, &key);
        answer.await
    };
    let mid = |answer: Option<SendOutcome>| match answer {
        Some(SendOutcome::Finished { delivered, .. }) => delivered.unwrap().r#ref.unwrap(),
        other => panic!("{other:?}"),
    };
    assert_eq!(
        mid(answer("app-1", "first text and second text").await),
        "one"
    );
    assert_eq!(mid(answer("app-3", "alone").await), "three");
    let other = answer("app-3", "alone and more").await;
    assert!(matches!(
        other,
        Some(SendOutcome::SendIdReuse {
            differing: "client_message_id"
        })
    ));
    assert_eq!(answer("app-9", "alone").await, None);

    // Another app's message with the same id is another message.
    let mut request = said("alone");
    request.client_message_id = Some("app-3".into());
    request.principal = Some(broca_protocol::BindPrincipal::Reserved {
        module_id: "another-app".into(),
    });
    request.scope = broca_protocol::SendScope::Internal;
    let key = SendKey::SendId("send".into());
    let answer = actor.sent_before(&request, broca_protocol::Delivery::Queue, &key);
    assert_eq!(answer.await, None);
}

/// A chat that never moved asks nothing, whatever a send carries.
#[tokio::test]
async fn a_chat_that_never_moved_reads_nothing_for_it() {
    let mut actor = empty(None).await;
    let backend = *actor.session.backend();
    let before = (backend.object_reads(), backend.log_reads());
    let mut request = said("hello");
    request.client_message_id = Some("app-1".into());
    request.principal = Some(super::super::import_tests::core());
    let key = SendKey::SendId("send".into());
    let answer = actor.sent_before(&request, broca_protocol::Delivery::Queue, &key);
    assert_eq!(answer.await, None);
    assert!(actor.came_with_chat.is_none());
    assert_eq!((backend.object_reads(), backend.log_reads()), before);
}
