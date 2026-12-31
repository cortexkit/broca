use broca_protocol::content::{ContentBlock, MediaKind, Message, Role, ToolOutput, ToolOutputPart};
use broca_protocol::request::CallOptions;

/// Content-free evidence carried by a sent attempt. Missing is not the same as zero or false.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ModelRequestFacts {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signed_reasoning: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_reasoning: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pictures: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub documents: Option<u64>,
}

impl ModelRequestFacts {
    pub fn from_prompt(opts: &CallOptions) -> Self {
        let mut facts = Self {
            signed_reasoning: Some(false),
            turn_reasoning: Some(false),
            pictures: Some(0),
            documents: Some(0),
        };
        let signed_from = opts
            .render_episodes
            .signed_floor
            .max(opts.render_episodes.compaction_prefix_len);
        let mut current_turn = true;
        for message in opts.prompt.iter().rev() {
            let signed = signed_from
                .is_none_or(|floor| message.ordinal.is_some_and(|ordinal| ordinal >= floor));
            facts.observe(message, signed, current_turn);
            if message.role == Role::User
                && message
                    .content
                    .iter()
                    .any(|block| !matches!(block, ContentBlock::ToolResult(_)))
            {
                current_turn = false;
            }
        }
        // The provider may already have removed a previously returned Responses reasoning item.
        // The summary doesn't retain identities, so it cannot certify which signatures remain.
        if !opts.render_episodes.removed_responses_reasoning.is_empty() {
            facts.signed_reasoning = None;
            facts.turn_reasoning = None;
        }
        facts
    }

    pub fn observe(&mut self, message: &Message, signed: bool, current_turn: bool) {
        for block in &message.content {
            match block {
                ContentBlock::Reasoning {
                    signature: Some(_), ..
                }
                | ContentBlock::RedactedReasoning { .. }
                    if signed =>
                {
                    self.signed_reasoning = Some(true);
                    if current_turn {
                        self.turn_reasoning = Some(true);
                    }
                }
                ContentBlock::Media(media) => self.observe_media(media.kind),
                ContentBlock::ToolResult(result) => {
                    if let ToolOutput::Parts { parts } = &result.output {
                        for item in parts {
                            if let ToolOutputPart::Media { media } = item {
                                self.observe_media(media.kind);
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }

    fn observe_media(&mut self, kind: MediaKind) {
        let count = match kind {
            MediaKind::Image => &mut self.pictures,
            MediaKind::Document => &mut self.documents,
            _ => return,
        };
        if let Some(count) = count {
            *count = count.saturating_add(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn model_request_facts_omit_unknown_values_and_do_not_keep_content() {
        let mut facts = ModelRequestFacts {
            pictures: Some(0),
            signed_reasoning: Some(false),
            ..Default::default()
        };
        let message = Message::new(
            Role::Assistant,
            vec![ContentBlock::Reasoning {
                text: "not part of the evidence".into(),
                signature: Some("not part of the evidence either".into()),
            }],
        );
        facts.observe(&message, false, true);
        assert_eq!(
            serde_json::to_value(facts).unwrap(),
            serde_json::json!({"signed_reasoning":false,"pictures":0})
        );
        facts.observe(&message, true, true);
        assert_eq!(
            serde_json::to_value(facts).unwrap(),
            serde_json::json!({"signed_reasoning":true,"turn_reasoning":true,"pictures":0})
        );
    }
}
