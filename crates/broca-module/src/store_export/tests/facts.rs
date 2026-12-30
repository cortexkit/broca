//! What travels beside a message, and a turn that isn't finished.

use broca_session_loop::parts::MemoryParts;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::{Record, RichUi};
use broca_session_store::synthetic::{Runs, Shape};

use super::*;

async fn session(batches: Vec<Vec<Record>>) -> Session<MemoryBackend> {
    let triple = SessionTriple {
        project_root: "/project".into(),
        harness: "test".into(),
        session: "export-facts".into(),
    };
    let addr = SessionAddr("0123456789abcdef".into());
    let key = DeploymentKey::new(1, &[7; 32]);
    let mut session = Session::create(MemoryBackend::default(), addr, triple, &key, false)
        .await
        .unwrap();
    for batch in batches {
        session.append(&batch, true).await.unwrap();
    }
    session
}

/// A reply that was made for rich display, and one made to be spoken, are so after a move too.
#[tokio::test]
async fn how_a_reply_is_shown_travels() {
    let mut runs = Runs::new(&Shape::production(0), 0);
    let steps = [
        runs.start("r1"),
        runs.tool_step("r1", 1, 1),
        runs.finish("r1", 2),
    ];
    let mut batches = steps.concat();
    let digest = "ab".repeat(32);
    // The first reply calls a tool, and the second one ends the run.
    let mut replies = 0;
    for batch in &mut batches {
        let is_reply = batch
            .iter()
            .any(|record| matches!(record, Record::Assistant(_)));
        if !is_reply {
            continue;
        }
        replies += 1;
        for record in batch {
            let Record::EntryFacts(facts) = record else {
                continue;
            };
            let facts = Arc::make_mut(facts);
            if replies == 1 {
                let stamp = RichUi {
                    dialect: "1.0".into(),
                    catalog_digest: digest.clone(),
                };
                facts.rich_ui = Some(stamp.into());
            } else {
                facts.reply_method = Some("say".into());
                facts.turn_end_word = Some("".into());
            }
        }
    }
    assert_eq!(replies, 2);
    let session = session(batches).await;
    let exported = check(&session, &MemoryParts::default()).await.unwrap();
    // The export knows that the plan of the last reply had no end-of-turn word, and that nobody
    // recorded it for the first. The package must preserve that difference.
    let words: Vec<_> = exported
        .iter()
        .filter(|message| message.entry.role == NeutralRole::Assistant)
        .map(|message| message.facts.get("turn_end_word"))
        .collect();
    assert_eq!(words, [None, Some(&Value::Null)]);
    let entries = encoded(to_package(&exported).unwrap());
    let facts: Vec<_> = entries.iter().map(|entry| json!(entry.facts)).collect();
    assert_eq!(facts[1]["rich_ui"]["catalog_digest"], json!(digest));
    assert_eq!(facts[1].get("reply_method"), None);
    assert_eq!(facts[1].get("turn_end_word"), None);
    let last = facts.last().unwrap();
    assert_eq!(last["reply_method"], "say");
    assert_eq!(last.get("turn_end_word"), Some(&Value::Null));
    assert_eq!(last.get("rich_ui"), None);
}

/// Logs of an older form lack some of the facts that reads show beside a message, so a message from
/// such a log is served with none of them. That goes for the model of a reply too.
#[tokio::test]
async fn a_reply_served_without_display_facts_names_no_model() {
    let mut runs = Runs::new(&Shape::production(0), 0);
    let steps = [
        runs.start("r1"),
        runs.tool_step("r1", 1, 1),
        runs.finish("r1", 2),
    ];
    let mut batches = steps.concat();
    let is_reply = |batch: &&mut Vec<Record>| {
        let mut records = batch.iter();
        records.any(|record| matches!(record, Record::Assistant(_)))
    };
    let first = batches.iter_mut().find(is_reply).unwrap();
    for record in first {
        if let Record::EntryFacts(facts) = record {
            Arc::make_mut(facts).no_display_facts = Some(true);
        }
    }
    let session = session(batches).await;
    let newest = Served::of(&session).newest;
    let parts = MemoryParts::default();
    let exported = neutral_messages(&session, &parts, 0, newest, &unread()).await;
    let exported = exported.unwrap();
    let replies = exported
        .iter()
        .filter(|message| message.entry.role == NeutralRole::Assistant);
    let named: Vec<_> = replies
        .map(|message| message.facts.contains_key("reply_model"))
        .collect();
    assert_eq!(named, [false, true]);
}

/// A message whose calls aren't all answered is half a turn, whatever its run is said to do.
#[tokio::test]
async fn a_turn_with_open_calls_is_refused() {
    let mut runs = Runs::new(&Shape::production(0), 0);
    let mut batches = runs.start("r1");
    for batch in runs.tool_step("r1", 1, 1) {
        let answers = batch
            .iter()
            .any(|record| matches!(record, Record::ToolReply(_)));
        if answers {
            break;
        }
        batches.push(batch);
    }
    let session = session(batches).await;
    assert!(session.conversation.open_tool_turn().is_some());
    let newest = Served::of(&session).newest;
    let parts = MemoryParts::default();
    let refused = neutral_messages(&session, &parts, 0, newest, &unread()).await;
    assert!(
        matches!(refused, Err(ExportError::InsideToolTurn { ordinal: 2 })),
        "{refused:?}"
    );
}
