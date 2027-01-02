//! The packages that Thalamus recorded, one for each of its harnesses.

use super::*;

/// A sample's lines and media, and the header `header` added to its first line.
pub(crate) fn sample(harness: &str, header: Value) -> Packed {
    sample_of("thalamus-v1.2", harness, header)
}

fn sample_of(set: &str, harness: &str, header: Value) -> Packed {
    let folder = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../broca-neutral/tests/move-packages")
        .join(set)
        .join(harness);
    let bytes = std::fs::read(folder.join("package.jsonl")).unwrap();
    let mut media = BTreeMap::new();
    for line in std::fs::read_to_string(folder.join("media.jsonl"))
        .unwrap()
        .lines()
    {
        let line: Value = serde_json::from_str(line).unwrap();
        let file = folder.join("media").join(line["sha256"].as_str().unwrap());
        let named = line["media_ref"].as_str().unwrap().to_owned();
        media.insert(named, std::fs::read(file).unwrap());
    }
    let end = bytes.iter().position(|byte| *byte == b'\n').unwrap();
    Packed::with_header(&bytes[..end], &bytes[end..], media, header)
}

pub(super) const HARNESSES: [&str; 4] = ["opencode2", "pi", "claude-code", "antigravity"];

/// A provider accepts what its model signed only from that model.
#[tokio::test]
async fn a_signature_stays_only_for_the_model_that_made_it() {
    let signed = async |model: Option<&str>, form: Option<SignatureForm>| {
        let packed = Arc::new(sample("claude-code", json!({"tag_floor": 7})));
        let made_by = &packed.header["source"]["model"];
        let name = |member: &str| made_by[member].as_str().unwrap().to_owned();
        let other = model.map(str::to_owned);
        let model = ModelHandle::new(name("provider"), other.unwrap_or_else(|| name("model")));
        let mut actor = empty(form).await;
        let command = command(&packed, packed.request_for(&model), Told::default());
        let outcome = asked(&mut actor, command).await;
        assert!(matches!(outcome, StoreOutcome::MovedIn(_)), "{outcome:?}");
        let entries = actor.session.entries(1, 100).await.unwrap();
        let blocks = entries.iter().flat_map(|entry| &*entry.message.content);
        let signed = blocks.filter(|block| {
            matches!(
                block,
                ContentBlock::Reasoning {
                    signature: Some(_),
                    ..
                }
            )
        });
        signed.count()
    };
    let form = Some(SignatureForm::Anthropic);
    assert!(signed(None, form).await > 0);
    assert_eq!(signed(Some("another"), form).await, 0);
    // The requests that the chat goes on with have no place for a signature.
    assert_eq!(signed(None, None).await, 0);
}

/// No new message gets a number that the chat gave before, also to a message that is gone.
#[tokio::test]
async fn new_numbers_start_above_the_chats_highest() {
    for floor in [0, 7, 5_000] {
        let (actor, _) = taken_in(sample("pi", json!({"tag_floor": floor})), None).await;
        let session = &actor.session;
        let high = broca_session_store::placement::lifetime_tag_high(
            &session.conversation,
            &session.operations,
        );
        let given = session.entries(1, 100).await.unwrap();
        let last = given.last().unwrap().state.facts.as_ref().unwrap().tag_base;
        assert!(last > 0 && last < 5_000);
        assert!(high.unwrap() >= last.max(floor), "{floor}");
    }
}

#[tokio::test]
async fn every_recorded_package_is_taken_in_and_goes_out_again() {
    for harness in HARNESSES {
        let packed = sample(harness, json!({"tag_floor": 7}));
        let media: BTreeMap<_, _> = packed
            .media
            .values()
            .map(|bytes| (hex(bytes), bytes.clone()))
            .collect();
        let (actor, reply) = taken_in(packed, None).await;
        assert_eq!(reply.session_id_new, "new-chat");
        let out = entries_of(&actor.session).await;
        let model = ModelHandle::new("provider", "model");
        let again = moved(&out, &media, false, None, &model).await;
        assert_eq!(entries_of(&again.session).await, out, "{harness}");
    }
}

/// A message that a module changed in the chat's runner before the move still says so after it, and
/// only that one does.
#[tokio::test]
async fn a_message_that_a_module_changed_says_so_after_the_move() {
    for harness in HARNESSES {
        let packed = sample_of("thalamus-changed-by-v1", harness, json!({}));
        let (actor, _) = taken_in(packed, None).await;
        let [messages, _] = shown(actor.session.backend()).await;
        let messages = messages.as_array().unwrap().iter();
        let changed: Vec<_> = messages
            .filter(|message| message.get("changed_by").is_some())
            .collect();
        let [message] = changed[..] else {
            panic!("{harness}: {changed:?}");
        };
        assert_eq!(message["changed_by"], json!(["key-guard"]), "{harness}");
        let said = message["message"]["content"].to_string();
        assert!(
            said.contains("[taken-out-by-key-guard]"),
            "{harness}: {said}"
        );
    }
}

/// What `session.read` and `session.entries` say about the stored chat's messages.
pub(super) async fn shown(backend: &'static MemoryBackend) -> [Value; 2] {
    use crate::store_reads::{execute, PageRequest, ReadContext, StoreReadReply, StoreReadRequest};
    let session = Session::view(backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    let context = ReadContext {
        labels: Default::default(),
        token_counts: None,
        parts: &MemoryParts::default(),
        deletion_generation: 0,
        held: false,
        open: false,
        settled: None,
        heads: None,
        session_name: "new-chat",
        live_step: None,
        stream_head: None,
        entry_speaks_for: crate::store_entries::EntryAttribution::Known(false),
        class: None,
        store: None,
        cache: None,
    };
    let page = StoreReadRequest::Page(PageRequest {
        from_ordinal: Some(1),
        limit: Some(100),
        include_display_facts: true,
        include_tools: true,
        include_rich_ui: true,
        include_reply_method: true,
        include_sealed: true,
        ..PageRequest::default()
    });
    let StoreReadReply::Page(page) = execute(&session, &context, &page).await else {
        panic!("a page is answered with a page");
    };
    let entries = StoreReadRequest::Entries {
        from: 1,
        limit: 100,
    };
    let StoreReadReply::Entries(entries) = execute(&session, &context, &entries).await else {
        panic!("entries are answered with entries");
    };
    let entries = entries.unwrap();
    let entries = entries.iter().map(crate::store_entries::project);
    let entries: Result<Vec<_>, _> = entries.collect();
    [
        json!(page.unwrap().response.messages),
        json!(entries.unwrap()),
    ]
}

/// A chat that came with facts only for display, such as the name of a file, can be cut and can
/// go cold. Its readers see the same afterwards.
#[tokio::test]
async fn what_came_only_for_display_is_shown_after_a_cut_and_a_cold_start() {
    use broca_session_store::session::{Carry, Cold};
    let mut displays = 0;
    for harness in HARNESSES {
        let (mut actor, _) = taken_in(sample(harness, json!({"tag_floor": 7})), None).await;
        let backend = *actor.session.backend();
        let entries = actor.session.entries(1, 100).await.unwrap();
        let facts = entries
            .iter()
            .filter_map(|entry| entry.state.facts.as_ref());
        displays += facts
            .filter(|facts| facts.imported_display.is_some())
            .count();
        let before = shown(backend).await;
        assert_eq!(before[1].as_array().unwrap().len(), entries.len());

        let carry = Carry::default();
        let mut asked = entries.iter().rev().filter(|entry| entry.ordinal > 1);
        let asked = asked.find(|entry| entry.message.role == broca_protocol::content::Role::User);
        let cut = asked.or(entries.last()).unwrap().ordinal;
        let sealed = actor.session.seal_at_entry(cut, &carry, 10_000).await;
        assert!(sealed.unwrap().is_some(), "{harness}");
        assert_eq!(shown(backend).await, before, "{harness}: after the cut");
        let cold = actor.session.cold(u64::MAX, 1, &carry).await.unwrap();
        assert!(matches!(cold, Cold::Applied { .. }), "{cold:?}");
        assert_eq!(shown(backend).await, before, "{harness}: gone cold");
    }
    assert!(displays > 0, "no sample has facts only for display");
}
