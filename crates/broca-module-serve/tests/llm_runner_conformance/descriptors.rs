use super::*;
use broca_protocol::{provider::ProviderControl, ContentBlock, Message, Role, StepId};
use broca_provider::{
    families::openai_chat::OpenAiChatNormalizer, wire::StreamNormalizer, AnthropicNormalizer,
    NormalizedEvent,
};
use cortexkit_role_llm_runner::read::descriptors::{DESCRIPTOR_MESSAGE_MAX, PART_INLINE_MAX};

fn read_message(content: Vec<ContentBlock>) -> broca_wire::SessionReadMessage {
    serde_json::from_value(json!({
        "ordinal": 1,
        "mid": "m0",
        "message": Message::new(Role::Assistant, content),
    }))
    .unwrap()
}

#[tokio::test]
async fn media_largest_first_describes_the_largest_parts_with_earlier_ties() {
    let subject = held_call_tests::subject(Arc::new(Shared::default()));
    let session = "cf-descriptor-largest-first-1";
    let sizes = [
        128_000, 230_000, 160_000, 240_000, 180_000, 230_000, 180_000, 180_000, 180_000, 180_000,
        180_000, 180_000, 180_000, 180_000, 180_000, 180_000, 180_000, 180_000, 180_000,
    ];
    let texts: Vec<_> = sizes
        .into_iter()
        .enumerate()
        .map(|(index, size)| {
            assert!(size < PART_INLINE_MAX);
            let prefix = format!("mixed-part-{index:02}:");
            format!("{prefix}{}", "x".repeat(size - prefix.len()))
        })
        .collect();
    subject
        .install_script(
            session,
            Script {
                turns: vec![ScriptedTurn::new(
                    texts.iter().cloned().map(ScriptedPart::Text).collect(),
                )],
            },
        )
        .await
        .unwrap();

    let fields = subject.send_fields(session, true);
    let messages = fields["model"]["provider"] == "anthropic";
    let endpoint = if messages {
        "messages"
    } else {
        "chat/completions"
    };
    let base = start_model(subject.shared.clone()).await;
    broca_provider::tls::install_crypto_provider();
    let body = reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .post(format!("{base}/{endpoint}"))
        .body(json!({"model": fields["model"]["model"], "system": fields["system"]}).to_string())
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .text()
        .await
        .unwrap();

    let events = if messages {
        let mut normalizer = AnthropicNormalizer::new(StepId(1));
        body.lines()
            .filter_map(|line| line.strip_prefix("data: "))
            .flat_map(|data| normalizer.push_json(data).unwrap())
            .collect()
    } else {
        let mut normalizer = OpenAiChatNormalizer::new(StepId(1), Default::default());
        let mut events = normalizer.push(body.as_bytes()).unwrap();
        events.extend(normalizer.finish().unwrap());
        events
    };
    let content = events
        .into_iter()
        .find_map(|event| match event {
            NormalizedEvent::Control(ProviderControl::AssistantMessage { message }) => {
                Some(message.content)
            }
            _ => None,
        })
        .expect("assembled assistant message");
    let mut entry = read_message(content);
    assert!(serde_json::to_vec(&entry).unwrap().len() > DESCRIPTOR_MESSAGE_MAX);
    entry.describe().unwrap();
    let bytes = serde_json::to_vec(&entry).unwrap();
    assert!(bytes.len() <= DESCRIPTOR_MESSAGE_MAX);
    let reply: Value = serde_json::from_slice(&bytes).unwrap();
    let parts = reply["message"]["content"].as_array().unwrap();
    let selected: Vec<_> = parts
        .iter()
        .enumerate()
        .filter_map(|(index, part)| (part["text"]["type"] == "text_ref").then_some(index))
        .collect();
    assert_eq!(selected, [1, 3]);
    assert_eq!(parts.len(), texts.len());
    assert!(parts[5]["text"].as_str() == Some(texts[5].as_str()));
}

#[test]
fn descriptors_read_under_budget_keeps_its_wire_bytes() {
    let mut entry = read_message(vec![ContentBlock::Text {
        text: "small answer".into(),
    }]);
    entry.describe().unwrap();
    assert_eq!(
        serde_json::to_string(&entry).unwrap(),
        concat!(
            r#"{"ordinal":1,"mid":"m0","message":{"role":"assistant","content":[{"type":"text","text":"small answer"}]}"#,
            r#","digest":"113e12ec9407b5ffe8cdddb8e86be29d798fe3cfdf65c871e0181b1b917f4473","#,
            r#""part_digests":[{"part":"m0#0","digest":"cd7675d724a385601b9e08229fda3add818717da06a14a3c5ee1f9fa73130f0d"}],"#,
            r#""role":"assistant"}"#,
        )
    );
}
