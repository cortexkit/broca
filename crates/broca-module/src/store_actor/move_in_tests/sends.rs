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

/// The harness that the chat comes from wrote three waiting sends into one message. Each of them is
/// known by its own id, its sender and its own words, and none runs again.
#[tokio::test]
async fn each_send_in_a_joined_message_is_known() {
    let text = "Größer, bitte.\n\nAnd the lamp?\n\nIt's late.";
    let send = |start: u64, end: u64, sender: &str, app_id: &str| {
        json!({"part": 0, "start": start, "end": end, "sender": sender,
            "client_message_id": app_id})
    };
    let facts = json!({
        "written_at": 5, "created_at": 4, "sender": "example-app", "client_message_id": "app-1",
        "joined_sends": [
            send(0, 16, "example-app", "app-1"),
            send(18, 31, "example-app", "app-2"),
            send(33, 43, "another-app", "app-3"),
        ],
    });
    let entries = [
        message(1, "one", text, facts),
        message(
            2,
            "two",
            "alone",
            json!({"written_at": 5, "sender": "example-app"}),
        ),
    ];
    let packed = Packed::of(&entries, &BTreeMap::new(), header(false));
    let (mut actor, _) = taken_in(packed, None).await;
    let mut answer = async |sender: &str, app_id: &str, texts: &[&str]| {
        let mut request = said(texts[0]);
        for text in &texts[1..] {
            request.input.extend(said(text).input);
        }
        request.client_message_id = Some(app_id.into());
        request.principal = Some(broca_protocol::BindPrincipal::Reserved {
            module_id: sender.into(),
        });
        // From broca itself, so that no owner is asked for.
        request.scope = broca_protocol::SendScope::Internal;
        let key = SendKey::SendId("send".into());
        let answer = actor.sent_before(&request, broca_protocol::Delivery::Queue, &key);
        answer.await
    };
    for (sender, app_id, words) in [
        ("example-app", "app-1", "Größer, bitte."),
        ("example-app", "app-2", "And the lamp?"),
        ("another-app", "app-3", "It's late."),
    ] {
        match answer(sender, app_id, &[words]).await {
            Some(SendOutcome::Finished { delivered, .. }) => {
                assert_eq!(delivered.unwrap().r#ref.unwrap(), "one", "{app_id}");
            }
            other => panic!("{app_id}: {other:?}"),
        }
        // The words of the whole message, those of another send, and nearly the same words.
        for other in [text, "Something else", &words[1..], &format!("{words} ")] {
            if other.is_empty() || !words.is_char_boundary(1) {
                continue;
            }
            let answer = answer(sender, app_id, &[other]).await;
            assert!(
                matches!(
                    answer,
                    Some(SendOutcome::SendIdReuse {
                        differing: "client_message_id"
                    })
                ),
                "{app_id} with {other:?}: {answer:?}"
            );
        }
    }
    // The same id from another sender is another message.
    assert_eq!(
        answer("another-app", "app-2", &["And the lamp?"]).await,
        None
    );
    assert_eq!(answer("example-app", "app-3", &["It's late."]).await, None);
    assert_eq!(
        answer("example-app", "app-9", &["And the lamp?"]).await,
        None
    );

    // A send of two texts, which the host joined with a space.
    let texts = ["And the", "lamp?"];
    let known = answer("example-app", "app-2", &texts).await;
    assert!(
        matches!(known, Some(SendOutcome::Finished { .. })),
        "{known:?}"
    );
    let other = answer("example-app", "app-2", &["And the", "lamp"]).await;
    assert!(
        matches!(other, Some(SendOutcome::SendIdReuse { .. })),
        "{other:?}"
    );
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
