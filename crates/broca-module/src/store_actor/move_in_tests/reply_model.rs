//! Which model wrote a reply stays known when its chat moves in, and moves on with it.

use super::*;
use crate::store_read::reply_model::tests::Served as ServedModel;

const SIGNATURE: &str = "c2lnbmVk";

/// A reply with these parts, its recorded model, and a fact besides.
fn reply(ordinal: u64, parts: Value, model: Option<(&str, &str)>, more: Value) -> Entry {
    let mut facts = json!({"written_at": ordinal});
    if let Some((provider, model)) = model {
        facts["reply_model"] = json!({"provider": provider, "model": model});
    }
    let more = more.as_object().unwrap().clone();
    facts.as_object_mut().unwrap().extend(more);
    let entry = json!({
        "source_entry": ordinal, "source_mid": format!("source-{ordinal}"), "role": "assistant",
        "at_ms": ordinal, "parts": parts, "facts": facts,
    });
    serde_json::from_value(entry).unwrap()
}

fn text(words: &str) -> Value {
    json!({"kind": "text", "id": "text", "text": words})
}

fn thought(signed_by: Option<(&str, &str)>) -> Value {
    let mut part = json!({"kind": "reasoning", "id": "thought", "text": "hm", "text_bytes": 2});
    if let Some((provider, model)) = signed_by {
        part["seal"] = json!("signed");
        part["signature"] = json!({"provider": provider, "model": model, "data": SIGNATURE});
    }
    part
}

/// The `reply_model` that the session's reads serve beside each message, as `<provider>/<model>`,
/// after the contract's own check, with the model that the display row shows.
async fn read(actor: &Actor) -> Vec<(Option<String>, Option<String>)> {
    let mut request = crate::serve::SessionReadRequest::new(bind(), Some(1), None);
    request.include_display_facts = true;
    let parts = MemoryParts::default();
    let page = crate::store_read::serve_view(&actor.session, &parts, &request).await;
    let page = page.unwrap();
    let rows = page.messages.iter().map(|message| {
        let row = serde_json::to_value(message).unwrap();
        let row: cortexkit_role_llm_runner::read::ReadMessage =
            serde_json::from_value(row).unwrap();
        row.check_reply_model("assistant").unwrap();
        let shown = crate::history::project(message, None).model;
        (row.reply_model.map(|model| model.display()), shown)
    });
    rows.collect()
}

#[tokio::test]
async fn a_moved_reply_names_its_model_and_is_nobodys_own() {
    // The session goes on with `provider`/`model`, whose signatures it keeps.
    let own = Some(("provider", "model"));
    let claude = Some(("anthropic", "claude-opus-5"));
    let gpt = Some(("openai", "gpt-5.6"));
    let cases = [
        // Without reasoning, and even with the name of the session's own model.
        (json!([text("a")]), claude, Some("anthropic/claude-opus-5")),
        (json!([text("b")]), own, Some("provider/model")),
        // The maker of a signature counts only where nothing else is recorded.
        (
            json!([thought(gpt), text("c")]),
            None,
            Some("openai/gpt-5.6"),
        ),
        (
            json!([thought(gpt), text("d")]),
            claude,
            Some("anthropic/claude-opus-5"),
        ),
        (json!([thought(None), text("e")]), None, None),
        (json!([text("f")]), None, None),
        (
            json!([thought(own), text("g")]),
            own,
            Some("provider/model"),
        ),
    ];
    let entries: Vec<_> = (1..)
        .zip(&cases)
        .map(|(ordinal, (parts, model, _))| reply(ordinal, parts.clone(), *model, json!({})))
        .collect();
    let media = BTreeMap::new();
    let packed = Packed::of(&entries, &media, header(false));
    let (actor, _) = taken_in(packed, Some(SignatureForm::Anthropic)).await;

    let stored = actor.session.entries(1, 100).await.unwrap();
    assert_eq!(stored.len(), cases.len());
    let is_marked = |at: usize| stored[at].message.reasoning_is_only_shown();
    let marked: Vec<_> = (0..stored.len()).map(is_marked).collect();
    assert_eq!(marked, [true, true, true, true, true, false, false]);
    assert_eq!(stored[5].message.origin, None);
    let model = ModelHandle::new("provider", "model");
    assert_eq!(stored[6].message.origin, Some(model.clone()));
    for entry in &stored[..6] {
        assert_ne!(entry.message.origin.as_ref(), Some(&model));
    }

    let named: Vec<_> = cases
        .iter()
        .map(|(_, _, named)| named.map(str::to_owned))
        .collect();
    let said = |entries: &[Entry]| -> Vec<Option<String>> {
        let facts = entries.iter().map(|entry| entry.facts.as_ref().unwrap());
        facts
            .map(|facts| facts.reply_model.as_ref().map(|model| model.display()))
            .collect()
    };
    for served in [false, true] {
        let _served = ServedModel::set(served);
        let expected = match served {
            true => named.clone(),
            false => vec![None; cases.len()],
        };
        let read = read(&actor).await;
        let (told, shown): (Vec<_>, Vec<_>) = read.into_iter().unzip();
        assert_eq!(told, expected);
        // The display row names the model whatever a read says.
        assert_eq!(shown, named);

        let out = entries_of(&actor.session).await;
        assert_eq!(said(&out), expected);
        let again = moved(&out, &media, false, Some(SignatureForm::Anthropic), &model).await;
        assert_eq!(entries_of(&again.session).await, out);
    }
}

/// What a runner wrote itself is no model's reply, whatever the package says beside it.
#[tokio::test]
async fn an_entry_of_the_runner_names_no_model() {
    let _served = ServedModel::set(true);
    let runner = json!({"runner_entry": {"code": "host_stored_no_reply"}});
    let entries = [
        reply(1, json!([text("a")]), Some(("p", "m")), runner.clone()),
        reply(2, json!([thought(Some(("p", "m")))]), None, runner),
    ];
    let packed = Packed::of(&entries, &BTreeMap::new(), header(false));
    let (actor, _) = taken_in(packed, None).await;
    let read = read(&actor).await;
    assert!(read.iter().all(|(told, _)| told.is_none()), "{read:?}");
    let out = entries_of(&actor.session).await;
    assert_eq!(out.len(), 2);
    for entry in out {
        let facts = entry.facts.unwrap();
        assert!(facts.runner_entry.is_some() && facts.reply_model.is_none());
    }
}
