//! Hash each wire row in a canonical request, independently of moving cache markers.

use crate::{spec::WireFamilyId, wire::FrozenRenderConfig};
use broca_core::{request_shape::RequestShape, RecordedRequest};

#[path = "request_shape/scan.rs"]
mod scan;

/// Verify that replay reproduces the recorded body before using it as a comparison baseline.
/// An edited retry that replay can't reproduce can't prove which cached history survives.
pub fn from_recorded(request: &RecordedRequest) -> Result<RequestShape, String> {
    let frozen: FrozenRenderConfig =
        serde_json::from_value(request.config.frozen_render_config.clone())
            .map_err(|error| error.to_string())?;
    let frozen = match &request.route {
        Some(route) => frozen
            .routed(&route.model)
            .ok_or("unknown recorded route")?,
        None => &frozen,
    };
    let frozen = frozen.for_step(&request.opts);
    let wire = crate::registry::wire_family(frozen.family_id).ok_or("unknown wire family")?;
    let body = wire.render(&frozen, &request.opts);
    from_recorded_body(frozen.family_id, request, &body)
}

/// Use this entry point when replay resolves a recorded request's media from storage.
pub fn from_recorded_body(
    family: WireFamilyId,
    request: &RecordedRequest,
    body: &[u8],
) -> Result<RequestShape, String> {
    if broca_core::render::request_digest_hex(body) != request.request_body_sha256 {
        return Err("the rebuilt request does not match the recorded body digest".into());
    }
    from_body(family, body)
}

pub fn from_body(family: WireFamilyId, body: &[u8]) -> Result<RequestShape, String> {
    scan::shape(family, body)
}

#[cfg(test)]
mod reference {
    use super::{
        super::{array, get, layout, object, object_without, Layout, Source},
        *,
    };
    use serde_json::value::RawValue;
    use sha2::{Digest, Sha256};

    pub(super) fn from_body(family: WireFamilyId, body: &[u8]) -> Result<RequestShape, String> {
        let mut body: &RawValue = serde_json::from_slice(body).map_err(|e| e.to_string())?;
        if family == WireFamilyId::GoogleCodeAssist {
            body = get(body, "request")?.ok_or("missing Code Assist request")?;
        }
        let Layout {
            system,
            tools,
            messages,
            content,
        } = layout(family);
        let bedrock = family == WireFamilyId::BedrockConverse;
        let marker_route = bedrock || family == WireFamilyId::AnthropicMessages;
        let (mut system_raw, mut tools_raw, mut rows) = (None, None, None);
        object(body, |key, value| {
            if key == system {
                system_raw = Some(value);
            } else if key == tools {
                tools_raw = Some(value);
            } else if key == messages {
                rows = Some(value);
            }
            Ok(())
        })?;
        let mut leading = Sha256::new();
        let mut scratch = Vec::new();
        for (raw, system) in [(tools_raw, false), (system_raw, true)] {
            let digest: [u8; 32] = match raw {
                Some(raw) if marker_route => leading_surface(raw, bedrock, system, &mut scratch)?,
                Some(raw) => Sha256::digest(raw.get()).into(),
                None => Sha256::digest([]).into(),
            };
            leading.update(digest);
        }

        let mut messages = Vec::new();
        let mut markers = Vec::new();
        let mut endings = Vec::new();
        let mut first_history = None;
        let mut tool_end = None;
        array(rows.ok_or("missing rendered messages")?, |at, row| {
            let role = get(row, "role")?.map(RawValue::get);
            let system = matches!(role, Some("\"system\"" | "\"developer\""));
            if !system {
                first_history.get_or_insert(at);
            }
            let (digest, marked) = if marker_route {
                marker_row(row, content, bedrock, system, &mut scratch)?
            } else {
                (Sha256::digest(row.get()).into(), false)
            };
            messages.push(digest);
            if marked && first_history.is_some() {
                markers.push(at);
            }
            if !marker_route {
                let tool_result = role == Some("\"tool\"")
                    || get(row, "type")?
                        .is_some_and(|kind| kind.get() == "\"function_call_output\"")
                    || (matches!(
                        family,
                        WireFamilyId::Gemini | WireFamilyId::GoogleCodeAssist
                    ) && gemini_tool_result(row)?);
                if tool_result {
                    tool_end = Some(at);
                } else {
                    endings.extend(tool_end.take());
                    if role == Some("\"user\"") {
                        endings.push(at);
                    }
                }
            }
            Ok(())
        })?;
        endings.extend(tool_end);
        Ok(RequestShape {
            leading: leading.finalize().into(),
            first_history: first_history.unwrap_or(messages.len()),
            messages: messages.into_boxed_slice(),
            markers: markers.into_boxed_slice(),
            endings: endings.into_boxed_slice(),
            marker_route,
        })
    }

    fn gemini_tool_result(row: &RawValue) -> Result<bool, String> {
        let Some(parts) = get(row, "parts")? else {
            return Ok(false);
        };
        let (mut any, mut all) = (false, true);
        array(parts, |_, part| {
            any = true;
            all &= get(part, "functionResponse")?.is_some();
            Ok(())
        })?;
        Ok(any && all)
    }

    fn leading_surface(
        raw: &RawValue,
        bedrock: bool,
        system: bool,
        scratch: &mut Vec<u8>,
    ) -> Result<[u8; 32], String> {
        let mut hash = Sha256::new();
        if bedrock && !system {
            object_without(raw, &["tools"], scratch)?;
            hash.update(Sha256::digest(&*scratch));
            if let Some(tools) = get(raw, "tools")? {
                marker_parts(tools, bedrock, system, scratch, &mut hash)?;
            }
        } else {
            marker_parts(raw, bedrock, system, scratch, &mut hash)?;
        }
        Ok(hash.finalize().into())
    }

    fn marker_row(
        row: &RawValue,
        content: &str,
        bedrock: bool,
        system: bool,
        scratch: &mut Vec<u8>,
    ) -> Result<([u8; 32], bool), String> {
        let mut hash = Sha256::new();
        object_without(row, &[content], scratch)?;
        hash.update(Sha256::digest(&*scratch));
        let marked = match get(row, content)? {
            Some(raw) => marker_parts(raw, bedrock, system, scratch, &mut hash)?,
            None => false,
        };
        Ok((hash.finalize().into(), marked))
    }

    fn marker_parts(
        raw: &RawValue,
        bedrock: bool,
        system: bool,
        scratch: &mut Vec<u8>,
        hash: &mut Sha256,
    ) -> Result<bool, String> {
        let is_array = raw.get().starts_with('[');
        hash.update([u8::from(is_array)]);
        let mut marked = false;
        let mut part = |_, part: &RawValue| {
            let is_object = part.get().starts_with('{');
            if bedrock && is_object && get(part, "cachePoint")?.is_some() {
                marked = true;
            } else if !bedrock && is_object && get(part, "cache_control")?.is_some() {
                marked = true;
                if system && part.get().contains("x-anthropic-billing-header:") {
                    hash.update(Source::Part(part, true).hash(scratch)?);
                } else {
                    object_without(part, &["cache_control"], scratch)?;
                    hash.update(Sha256::digest(&*scratch));
                }
            } else {
                hash.update(Source::Part(part, system).hash(scratch)?);
            }
            Ok(())
        };
        if is_array {
            array(raw, part)?;
        } else {
            part(0, raw)?;
        }
        Ok(marked)
    }
}

#[cfg(test)]
mod tests {
    use super::super::layout;
    use super::*;
    use serde_json::json;

    #[test]
    fn streaming_shape_matches_the_reference_on_golden_bodies() {
        use WireFamilyId::*;
        macro_rules! golden {
            ($family:ident, $($file:literal),+ $(,)?) => {
                $(assert_shape($family, include_bytes!(concat!("../tests/fixtures/", $file, ".json")), $file);)+
            };
        }
        golden!(
            AnthropicMessages,
            "anthropic_render_golden",
            "anthropic_cache_markers_render_golden",
            "anthropic_persona_render_golden",
            "anthropic_tail_first_render_golden"
        );
        golden!(
            BedrockConverse,
            "bedrock_converse_render_golden",
            "bedrock_converse_cache_markers_render_golden"
        );
        golden!(
            OpenAiChat,
            "openai_chat_render_golden",
            "openai_chat_deepseek_reasoning_echo_render_golden"
        );
        golden!(OpenAiResponses, "openai_responses_render_golden");
        golden!(
            OpenAiResponsesChatgpt,
            "openai_responses_chatgpt_render_golden"
        );
        golden!(Gemini, "gemini_render_golden", "gemini_render_golden_v4");
        golden!(
            GoogleCodeAssist,
            "google_codeassist_render_golden",
            "google_codeassist_render_golden_v9"
        );
    }

    fn assert_shape(family: WireFamilyId, body: &[u8], case: &str) {
        let expected = reference::from_body(family, body).unwrap();
        assert_eq!(
            from_body(family, body).unwrap(),
            expected,
            "{family:?}: {case}"
        );
    }

    #[test]
    fn streaming_shape_matches_the_reference_on_randomized_bodies() {
        use WireFamilyId::*;
        let mut state = 0x1234_5678u32;
        let mut next = |limit| {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (state >> 8) as usize % limit
        };
        for family in [
            AnthropicMessages,
            BedrockConverse,
            OpenAiChat,
            OpenAiResponses,
            OpenAiResponsesChatgpt,
            Gemini,
            GoogleCodeAssist,
        ] {
            let layout = layout(family);
            for case in 0..128 {
                let mut part = || match next(7) {
                    0 => json!({"cachePoint":{"type":"default"}}),
                    1 => json!({"text":"text", "cache_control":{"type":"ephemeral"}}),
                    2 => json!({"functionResponse":{"name":"read", "response":{"ok":true}}}),
                    3 => json!({"text":"x-anthropic-billing-header: cc_version=1; cch=01234;"}),
                    4 => json!({"text":"braces: }], and escapes \t\\\"雪"}),
                    5 => json!({"sig":[1,null,{"nest":[false,"[]"]}]}),
                    _ => json!({}),
                };
                let leading = (0..5).map(|_| part()).collect::<Vec<_>>();
                let part_sets = (0..32)
                    .map(|_| (0..5).map(|_| part()).collect::<Vec<_>>())
                    .collect::<Vec<_>>();
                let rows = part_sets
                    .into_iter()
                    .take(next(32))
                    .map(|mut parts| {
                        parts.truncate(next(6));
                        let kind = ["message", "reasoning", "function_call_output"][next(3)];
                        let role =
                            ["system", "developer", "user", "assistant", "tool", "model"][next(6)];
                        let mut row = json!({
                            (layout.content): parts,
                            "type": kind,
                            "role": role,
                            "opaque": {"unsigned": 100, "items": ["foo",null,false]},
                        });
                        if next(4) == 0 {
                            row.as_object_mut().unwrap().remove("role");
                        }
                        row
                    })
                    .collect::<Vec<_>>();
                let mut body = json!({ (layout.messages): rows });
                if next(2) == 0 {
                    body[layout.system] = json!(leading);
                }
                if next(2) == 0 {
                    body[layout.tools] = if family == BedrockConverse {
                        json!({"toolChoice":{"any":{}}, "tools":leading})
                    } else {
                        json!(leading)
                    };
                }
                if family == GoogleCodeAssist {
                    body = json!({"project":"synthetic", "request":body});
                }
                let bytes = if case % 2 == 0 {
                    serde_json::to_vec(&body)
                } else {
                    serde_json::to_vec_pretty(&body)
                }
                .unwrap();
                assert_shape(family, &bytes, &case.to_string());
            }
        }
    }

    #[test]
    fn marker_positions_are_separate_from_message_digests() {
        use WireFamilyId::{AnthropicMessages, BedrockConverse};
        for family in [AnthropicMessages, BedrockConverse] {
            let render = |text: &str, marker_at: usize| {
                let mut rows = vec![
                    json!({"role":"user","content":[{"text":"first"}]}),
                    json!({"role":"assistant","content":[{"text":text}]}),
                    json!({"role":"user","content":[{"text":"last"}]}),
                ];
                let parts = rows[marker_at]["content"].as_array_mut().unwrap();
                if family == BedrockConverse {
                    parts.push(json!({"cachePoint":{"type":"default"}}));
                } else {
                    parts[0]["cache_control"] = json!({"type":"ephemeral"});
                }
                from_body(
                    family,
                    &serde_json::to_vec(&json!({"messages":rows})).unwrap(),
                )
                .unwrap()
            };
            let candidate = render("edited", 2);
            for marker in 0..3 {
                let old = render("old", marker);
                assert_eq!(old.markers.as_ref(), &[marker]);
                let change = old.difference(&candidate).unwrap();
                assert_eq!(change.at, 1);
                assert_eq!(change.history_marker_before, marker == 0);
                assert_eq!(old.rides(&candidate, 0), marker > 0);
            }
            assert!(render("old", 0).difference(&render("old", 2)).is_none());
        }
    }

    #[test]
    fn responses_count_only_users_and_the_ends_of_tool_result_runs() {
        let body = br#"{"input":[{"type":"message","role":"developer"},{"type":"message","role":"user"},{"type":"reasoning"},{"type":"function_call"},{"type":"function_call_output"},{"type":"function_call_output"},{"type":"message","role":"assistant"},{"type":"message","role":"user"},{"type":"function_call_output"}]}"#;
        let shape = from_body(WireFamilyId::OpenAiResponses, body).unwrap();
        assert_eq!(shape.first_history, 1);
        assert_eq!(shape.endings.as_ref(), &[1, 5, 7, 8]);
    }

    #[test]
    fn five_thousand_message_shape_measurement() {
        let messages: Vec<_> = (0..5_000)
            .map(|at| {
                let role = if at % 2 == 0 { "user" } else { "assistant" };
                json!({"role":role,"content":format!("message {at}: {}", "a".repeat(256))})
            })
            .collect();
        let body = serde_json::to_vec(&json!({"messages":messages})).unwrap();
        let started = std::time::Instant::now();
        let shape = from_body(WireFamilyId::OpenAiChat, &body).unwrap();
        eprintln!(
            "{} bytes of shape for {} wire rows ({} rendered bytes); scan took {:?}",
            shape.owned_bytes(),
            shape.messages.len(),
            body.len(),
            started.elapsed(),
        );
        assert_eq!(shape.messages.len(), 5_000);
        assert_eq!(shape.endings.len(), 2_500);
    }
}
