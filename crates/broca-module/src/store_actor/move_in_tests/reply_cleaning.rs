use super::*;
use crate::chat_parts::formats::{ChatFormats, KEEPS_REPLY_TEXT};
use crate::chat_parts::OWN_STORE;
use broca_protocol::tags::ReplyCleaning;
use broca_records::floor::REPLY_CLEANING_FEATURE;
use cortexkit_role_llm_runner::sealed::Formats;

const CITATION: &str = "§ 433 BGB";

fn reply(ordinal: u64, text: &str) -> Entry {
    let parts = if text.is_empty() {
        json!([])
    } else {
        json!([{"kind": "text", "id": "text", "text": text}])
    };
    serde_json::from_value(json!({
        "source_entry": ordinal, "source_mid": format!("source-{ordinal}"),
        "role": "assistant", "at_ms": ordinal,
        "parts": parts,
        "facts": {"written_at": ordinal},
    }))
    .unwrap()
}

async fn take(entries: &[Entry]) -> Actor {
    taken_in(Packed::of(entries, &BTreeMap::new(), header(false)), None)
        .await
        .0
}

async fn shown(actor: &Actor, len: usize) -> Vec<String> {
    let mut replies = Vec::new();
    while replies.len() < len {
        let from = replies.len() as u64 + 1;
        let request = crate::serve::SessionReadRequest::new(bind(), Some(from), Some(256));
        let page = crate::store_read::serve_view(&actor.session, &MemoryParts::default(), &request)
            .await
            .unwrap();
        assert!(!page.messages.is_empty(), "read stopped before row {from}");
        replies.extend(page.messages.iter().map(|message| {
            let row = serde_json::to_value(message).unwrap();
            let message = &row["message"];
            assert_eq!(message["role"], "assistant");
            message["content"]
                .as_array()
                .unwrap()
                .iter()
                .map(|part| part["text"].as_str().expect("a text part"))
                .collect::<String>()
        }));
    }
    assert_eq!(replies.len(), len);
    replies
}

#[tokio::test]
async fn neutral_import_writes_the_rule_and_raises_the_floor_only_for_differing_replies() {
    let ordinary = take(&[reply(1, "Ordinary reply.")]).await;
    assert!(!ordinary.session.head().names(REPLY_CLEANING_FEATURE));
    let moved = take(&[reply(1, "Ordinary reply."), reply(2, CITATION)]).await;
    let enabled = broca_session_loop::compaction::writes_reply_cleaning_6();
    let rows = moved.session.entries(1, 10).await.unwrap();
    let rules: Vec<_> = rows
        .iter()
        .map(|row| row.state.facts.as_ref().unwrap().reply_cleaning)
        .collect();
    assert_eq!(
        rules,
        [None, enabled.then_some(ReplyCleaning::SECTION_SIGNS)]
    );
    assert_eq!(moved.session.head().names(REPLY_CLEANING_FEATURE), enabled);
    // Before the chat moves on, it says that its next runner has to keep that text.
    for (chat, needed) in [(&ordinary, false), (&moved, enabled)] {
        let formats = ChatFormats::of(&chat.session).with(&Formats::new());
        let named = formats[OWN_STORE]
            .iter()
            .any(|name| name == KEEPS_REPLY_TEXT);
        assert_eq!(named, needed, "{formats:?}");
    }
    let citation = if enabled { CITATION } else { "433 BGB" };
    assert_eq!(shown(&moved, 2).await, ["Ordinary reply.", citation]);
}

#[cfg(all(debug_assertions, feature = "test-hooks"))]
#[tokio::test]
async fn cleaned_sample_text_survives_two_neutral_moves_except_for_known_recleaning() {
    if !broca_session_loop::compaction::writes_reply_cleaning_6() {
        const CHILD: &str = "BROCA_REPLY_CLEANING_SAMPLE_CHILD";
        assert!(
            std::env::var_os(CHILD).is_none(),
            "the writer hook did not activate"
        );
        let name = module_path!().split_once("::").unwrap().1;
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &format!("{name}::cleaned_sample_text_survives_two_neutral_moves_except_for_known_recleaning"),
            ])
            .env(CHILD, "1")
            .env("BROCA_TEST_HOOKS_REPLY_CLEANING_V1", "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    // The view library's small-alphabet test goes through all texts of up to five pieces.
    let pieces = ["§", "5", "12", " ", "$", "\">", "a", "."];
    let mut raw = vec![String::new()];
    let mut longest = raw.clone();
    let mut moved_texts = 0;
    for pieces_in_text in 1..=5 {
        longest = longest
            .iter()
            .flat_map(|text| pieces.iter().map(move |piece| format!("{text}{piece}")))
            .collect();
        raw.extend_from_slice(&longest);
        if pieces_in_text == 3 {
            moved_texts = raw.len();
        }
    }
    // The cleaner preserves these leading references after removing a copied number. Once
    // alone at the start, they look like a model's number missing its closing sign.
    raw.push("§12§ §5 of the contract".into());
    let known = [("§5 of the contract", "of the contract")];
    fn cleaned<'a>(raw: impl Iterator<Item = &'a String>) -> BTreeSet<String> {
        raw.flat_map(|raw| {
            [ReplyCleaning::LEGACY, ReplyCleaning::SECTION_SIGNS].map(|rule| rule.clean(raw).text)
        })
        .collect()
    }
    let changed: Vec<_> = cleaned(raw.iter())
        .into_iter()
        .filter_map(|text| {
            let again = ReplyCleaning::SECTION_SIGNS.clean(&text).text;
            (again != text).then_some((text, again))
        })
        .collect();
    assert_eq!(
        changed,
        known.map(|(from, to)| (from.to_owned(), to.to_owned()))
    );

    // Moving all of them takes minutes, so the moves themselves take the texts of up to three pieces.
    let projected = cleaned(raw[..moved_texts].iter().chain(raw.last()));

    let entries: Vec<_> = (1..)
        .zip(&projected)
        .map(|(ordinal, text)| reply(ordinal, text))
        .collect();
    let expected: Vec<_> = projected
        .iter()
        .map(|text| {
            known
                .iter()
                .find(|(from, _)| text.as_str() == *from)
                .map_or_else(|| text.clone(), |(_, to)| (*to).to_owned())
        })
        .collect();
    let mut moved = take(&entries).await;
    for pass in 0..=2 {
        for ((actual, expected), package_text) in shown(&moved, entries.len())
            .await
            .into_iter()
            .zip(&expected)
            .zip(&projected)
        {
            assert_eq!(
                actual, *expected,
                "move {pass}, package text {package_text:?}"
            );
        }
        if pass < 2 {
            moved = take(&entries_of(&moved.session).await).await;
        }
    }
}
