use std::io::{self, Write};

use broca_catalog::live::WireFamilyId;
use broca_protocol::content::{ContentBlock, Message, Role, ToolOutput, ToolOutputPart};
use broca_protocol::request::ModelHandle;
use broca_provider::media_profile::{
    select_media_profile, select_provider_media_profile, MediaProfile,
};

pub(super) fn profile(model: &ModelHandle) -> MediaProfile {
    let catalog = broca_catalog::catalog().ok();
    if let Some((catalog, provider, spec)) = catalog.as_ref().and_then(|catalog| {
        catalog
            .model_for_serving(&model.provider_module_id, &model.model_id)
            .map(|(provider, spec)| (catalog, provider, spec))
    }) {
        let family = catalog
            .resolve_route(&model.provider_module_id, &model.model_id)
            .map_or(provider.wire_family, |(family, _)| family);
        return select_provider_media_profile(family, &provider, &spec.id, &spec);
    }
    select_media_profile(
        WireFamilyId::OpenAiChat,
        None,
        &model.model_id,
        Default::default(),
        None,
    )
}

#[derive(Default)]
pub(super) struct InputSize {
    bytes: u64,
    media: u64,
}

impl InputSize {
    pub(super) fn since_answer<'a>(
        self,
        newest_first: impl Iterator<Item = (Role, Option<&'a Message>)>,
        profile: &MediaProfile,
    ) -> Self {
        newest_first
            .take_while(|(role, _)| *role != Role::Assistant)
            .filter_map(|(_, message)| message)
            .fold(self, |size, message| size.add(message, profile))
    }
    pub(super) fn messages<'a>(
        messages: impl IntoIterator<Item = &'a Message>,
        profile: &MediaProfile,
    ) -> Self {
        messages
            .into_iter()
            .fold(Self::default(), |size, message| size.add(message, profile))
    }

    pub(super) fn add(mut self, message: &Message, profile: &MediaProfile) -> Self {
        // Use the provider's modality estimate, which also decides when older media must be
        // replaced by notices to keep the request within its context budget.
        // Its compressed or encoded size says nothing about the tokens it adds to the prompt.
        for block in &message.content {
            match block {
                ContentBlock::Media(media) => {
                    self.media = self.media.saturating_add(profile.media_tokens(media))
                }
                ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. } => {
                    self = self.with_bytes(text.len() as u64)
                }
                ContentBlock::ToolResult(result) => match &result.output {
                    ToolOutput::Parts { parts } => {
                        for part in parts {
                            match part {
                                ToolOutputPart::Text { text } => {
                                    self = self.with_bytes(text.len() as u64)
                                }
                                ToolOutputPart::Media { media } => {
                                    self.media =
                                        self.media.saturating_add(profile.media_tokens(media))
                                }
                            }
                        }
                    }
                    ToolOutput::Text { text } => self = self.with_bytes(text.len() as u64),
                    output => self = self.with_bytes(json_bytes(output)),
                },
                block => self = self.with_bytes(json_bytes(block)),
            }
        }
        self
    }

    pub(super) fn with_bytes(mut self, bytes: u64) -> Self {
        self.bytes = self.bytes.saturating_add(bytes);
        self
    }

    pub(super) fn after(self, measured: u64, output: u64) -> u64 {
        measured
            .saturating_add(output)
            .saturating_add(self.bytes.div_ceil(4))
            .saturating_add(self.media)
    }
}

// Count stored JSON-shaped inputs without allocating another copy of their bytes.
pub(super) fn json_bytes(value: &impl serde::Serialize) -> u64 {
    #[derive(Default)]
    struct Count(u64);
    impl Write for Count {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0 = self.0.saturating_add(bytes.len() as u64);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count::default();
    if serde_json::to_writer(&mut count, value).is_ok() {
        count.0
    } else {
        0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_protocol::content::{MediaKind, MediaRef, ToolResult};

    fn image() -> MediaRef {
        MediaRef {
            kind: MediaKind::Image,
            mime: "image/png".into(),
            byte_size: 1_500_000,
            sha256: "1".repeat(64),
            width: Some(512),
            height: Some(512),
        }
    }

    fn test_profile() -> MediaProfile {
        select_media_profile(
            WireFamilyId::OpenAiChat,
            None,
            "example-model",
            Default::default(),
            None,
        )
    }

    #[test]
    fn first_step_pricing_adds_only_new_input_to_measured_history() {
        let next = Message::new(
            Role::User,
            vec![ContentBlock::Text {
                text: "01234567".into(),
            }],
        );
        let earlier = Message::new(
            Role::User,
            vec![ContentBlock::Text {
                text: "Old history. ".repeat(4_000).into(),
            }],
        );
        let profile = test_profile();
        let size = InputSize::messages([&next], &profile).since_answer(
            [(Role::Assistant, None), (Role::User, Some(&earlier))].into_iter(),
            &profile,
        );
        assert_eq!(size.after(600, 70), 672);
    }

    #[test]
    fn first_step_pricing_a_large_image_uses_its_dimensions_not_its_bytes() {
        let profile = test_profile();
        let media = image();
        let expected = profile.media_tokens(&media);
        assert!(expected > 0 && expected < media.byte_size / 4);
        let next = Message::new(Role::User, vec![ContentBlock::Media(media)]);
        assert_eq!(InputSize::messages([&next], &profile).after(0, 0), expected);
    }

    #[test]
    fn first_step_pricing_a_tool_result_image_uses_media_tokens_after_an_answer() {
        let profile = test_profile();
        let media = image();
        let expected = profile.media_tokens(&media);
        let next = Message::new(
            Role::Tool,
            vec![ContentBlock::ToolResult(ToolResult {
                tool_call_id: broca_protocol::ToolCallId("image-result".into()),
                output: ToolOutput::Parts {
                    parts: vec![
                        ToolOutputPart::Text {
                            text: "shot".into(),
                        },
                        ToolOutputPart::Media { media },
                    ],
                },
                is_error: false,
                cut: None,
                provider_error_code: None,
                refused: false,
            })],
        );
        assert_eq!(
            InputSize::default()
                .since_answer(
                    [(Role::Tool, Some(&next)), (Role::Assistant, None)].into_iter(),
                    &profile
                )
                .after(600, 70),
            671 + expected
        );
    }
}
