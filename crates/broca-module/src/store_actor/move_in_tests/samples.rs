//! The packages that Thalamus recorded, one for each of its harnesses.

use super::*;

/// A sample's lines and media, and the header `header` added to its first line.
pub(crate) fn sample(harness: &str, header: Value) -> Packed {
    let folder = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../broca-neutral/tests/move-packages/thalamus-v1.1")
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
    let signed = async |model: Option<&str>| {
        let packed = Arc::new(sample("claude-code", json!({"tag_floor": 7})));
        let made_by = &packed.header["source"]["model"];
        let name = |member: &str| made_by[member].as_str().unwrap().to_owned();
        let other = model.map(str::to_owned);
        let model = ModelHandle::new(name("provider"), other.unwrap_or_else(|| name("model")));
        let mut actor = empty(Some(SignatureForm::Anthropic)).await;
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
    assert!(signed(None).await > 0);
    assert_eq!(signed(Some("another")).await, 0);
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
