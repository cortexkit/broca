use super::*;
use crate::{
    families::{frozen_config_for_family, AnthropicMessages},
    media_render::InlineMedia,
    wire::WireFamily,
};
use broca_protocol::{render_provenance::RenderProvenance, CallOptions};

fn estimate(opts: &CallOptions, payloads: &[InlineMedia<'_>]) -> (u64, usize) {
    let mut frozen = frozen_config_for_family(WireFamilyId::AnthropicMessages, "model");
    frozen.media = Some(profile());
    let mut trace = RenderProvenance::for_spend_estimate();
    let ordinary = AnthropicMessages.render_with_media(&frozen, opts, payloads);
    let priced = AnthropicMessages.render_with_media_and_provenance(
        &frozen,
        opts,
        payloads,
        Some(&mut trace),
    );
    assert_eq!(
        ordinary, priced,
        "measuring the request cannot change its bytes"
    );
    (
        trace
            .media_cost()
            .unwrap()
            .input_tokens(priced.len() as u64),
        priced.len(),
    )
}

#[test]
fn spend_media_an_inline_picture_is_not_text_the_size_of_its_base64() {
    let mut fixture = Fixture::new();
    fixture.media.width = Some(512);
    fixture.media.height = Some(512);
    fixture.media.byte_size = 1_000_000;
    let encoded = "A".repeat(1_333_336);
    let opts = CallOptions::new(vec![fixture.person()]);
    let (tokens, bytes) = estimate(
        &opts,
        &[InlineMedia {
            reference: &fixture.media,
            base64: &encoded,
            tool: false,
        }],
    );
    let (_, envelope) = estimate(
        &opts,
        &[InlineMedia {
            reference: &fixture.media,
            base64: "",
            tool: false,
        }],
    );
    assert_eq!(bytes - envelope, encoded.len());
    assert_eq!(
        tokens,
        envelope as u64 / 4 + profile().media_tokens(&fixture.media)
    );
    assert!(tokens < 2 * profile().media_tokens(&fixture.media));
    // Omission becomes a text notice: no native media charge and no bytes to subtract.
    let (omitted, omitted_body) = estimate(&opts, &[]);
    assert_eq!(omitted, omitted_body as u64 / 4);
}

#[test]
fn spend_media_two_tool_pictures_count_both_carried_occurrences() {
    let fixture = Fixture::new();
    let mut reply = fixture.tool("image-tool");
    let ContentBlock::ToolResult(result) = &mut reply.content[0] else {
        panic!("a tool result")
    };
    let ToolOutput::Parts { parts } = &mut result.output else {
        panic!("a multimodal result")
    };
    parts.push(parts[0].clone());
    let opts = CallOptions::new(vec![reply]);
    let encoded = "A".repeat(200);
    let (tokens, bytes) = estimate(
        &opts,
        &[InlineMedia {
            reference: &fixture.media,
            base64: &encoded,
            tool: true,
        }],
    );
    let (_, envelope) = estimate(
        &opts,
        &[InlineMedia {
            reference: &fixture.media,
            base64: "",
            tool: true,
        }],
    );
    assert_eq!(bytes - envelope, 2 * encoded.len());
    assert_eq!(
        tokens,
        envelope as u64 / 4 + 2 * profile().media_tokens(&fixture.media)
    );
}
