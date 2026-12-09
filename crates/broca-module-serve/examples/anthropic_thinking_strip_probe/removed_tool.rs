use super::{
    AnthropicMessages, AuthHandle, CallOptions, DeferredOutput, FrozenRenderConfig, Message, Role,
    WireFamily,
};
use broca_provider::{
    claude_code_persona::{sign_body, to_persona_json},
    credential_hosts::CredentialHosts,
    transport::build_single_attempt_http_client,
    ProviderHttpClient,
};
use serde_json::{json, Value};
use std::time::Duration;

const A: &str = "lookup_station";
const B: &str = "lookup_orbit_code";
const SEARCH: &str = "tool_search_tool_regex";
const HISTORY_PROMPT: &str = "Think briefly about which tool can provide an orbit code. Call lookup_orbit_code exactly once with {} to get the code. Do not guess the code or call lookup_station.";
const SEARCH_PROMPT: &str = "Use tool_search_tool_regex with pattern ^lookup_orbit_code$ to find the orbit-code tool. Only search for its definition. Do not call the discovered tool or any other tool. After the search reply with READY.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Case {
    History,
    Reference,
}

impl Case {
    fn name(self) -> &'static str {
        match self {
            Self::History => "removed-tool-history",
            Self::Reference => "removed-tool-reference",
        }
    }

    fn seed_prompt(self) -> &'static str {
        match self {
            Self::History => HISTORY_PROMPT,
            Self::Reference => SEARCH_PROMPT,
        }
    }

    pub(super) fn seed_message(self) -> Message {
        Message::new(
            Role::User,
            vec![broca_protocol::ContentBlock::Text {
                text: self.seed_prompt().into(),
            }],
        )
    }
}

pub(super) fn validate_thinking_off(
    case: Option<Case>,
    model: &str,
    include: bool,
) -> Result<(), &'static str> {
    if include && (case != Some(Case::History) || model != "claude-opus-5") {
        return Err("--include-thinking-off requires --removed-tool-history --model claude-opus-5; Opus 5.5 cannot disable thinking");
    }
    Ok(())
}

fn tool(name: &str, description: &str, deferred: bool) -> Value {
    let mut definition = json!({
        "name": name, "description": description,
        "input_schema": {"type": "object", "properties": {}, "additionalProperties": false}
    });
    if deferred {
        definition["defer_loading"] = json!(true);
    }
    definition
}

fn station(deferred: bool) -> Value {
    tool(A, "Look up the status of the station.", deferred)
}

fn orbit(deferred: bool) -> Value {
    tool(B, "Look up the code for the orbit.", deferred)
}

fn body(frozen: &FrozenRenderConfig, case: Case, adaptive: bool, tools: Vec<Value>) -> Value {
    let mut body = json!({
        "model": frozen.wire_model_id, "max_tokens": 2048, "stream": false,
        "thinking": if adaptive { json!({"type":"adaptive", "display":"summarized"}) }
                    else { json!({"type":"disabled"}) },
        "tool_choice": {"type":"auto"},
        "tools": tools, "messages": [{"role":"user", "content":case.seed_prompt()}],
    });
    if frozen.claude_code_persona.is_some() {
        // Use the renderer for the OAuth identity, but not for the native response blocks.
        let opts = CallOptions::new(vec![case.seed_message()]);
        let mut rendered = AnthropicMessages.shape(frozen, &opts);
        for key in ["system", "metadata"] {
            body[key] = rendered[key].take();
        }
    }
    body
}

fn continue_with(body: &mut Value, assistant: &[Value], user_content: Value) {
    body["messages"]
        .as_array_mut()
        .expect("messages array")
        .extend([
            json!({"role":"assistant", "content":assistant}),
            json!({"role":"user", "content":user_content}),
        ]);
}

fn history_body(
    frozen: &FrozenRenderConfig,
    adaptive: bool,
    assistant: Option<(&[Value], &str)>,
) -> Value {
    let mut tools = vec![station(false)];
    if assistant.is_none() {
        tools.push(orbit(false));
    }
    let mut body = body(frozen, Case::History, adaptive, tools);
    if let Some((assistant, id)) = assistant {
        continue_with(
            &mut body,
            assistant,
            json!([
                {"type":"tool_result", "tool_use_id":id, "content":"ORBIT-42"}
            ]),
        );
    }
    body
}

#[derive(Clone, Copy)]
enum ReferenceVariant {
    Search,
    Removed,
    Eager,
    Unchanged,
}

impl ReferenceVariant {
    fn name(self) -> &'static str {
        match self {
            Self::Search => "search-seed",
            Self::Removed => "removed",
            Self::Eager => "not-deferred",
            Self::Unchanged => "unchanged",
        }
    }

    fn body(self, frozen: &FrozenRenderConfig, assistant: Option<&[Value]>) -> Value {
        // The current Messages docs do not require a tool-search beta. The OAuth endpoint
        // still supplies its usual Claude Code beta headers.
        let mut tools = vec![
            json!({"type":"tool_search_tool_regex_20251119", "name":SEARCH}),
            station(true),
        ];
        match self {
            Self::Removed => {}
            Self::Eager => tools.push(orbit(false)),
            Self::Search | Self::Unchanged => tools.push(orbit(true)),
        }
        let mut body = body(frozen, Case::Reference, true, tools);
        if let Some(assistant) = assistant {
            continue_with(
                &mut body,
                assistant,
                json!(
                    "What tool name did you find? Answer with its name only; do not call a tool."
                ),
            );
        }
        body
    }
}

fn orbit_call_id(content: &[Value]) -> Option<&str> {
    let mut calls = content.iter().filter(|block| block["type"] == "tool_use");
    let call = calls.next()?;
    if call["name"] == B && calls.next().is_none() {
        call["id"].as_str().filter(|id| !id.is_empty())
    } else {
        None
    }
}

fn has_orbit_reference(content: &[Value]) -> bool {
    // A client tool call would also put a tool_use into history, confounding the reference test.
    !content.iter().any(|block| block["type"] == "tool_use")
        && content.iter().any(|block| {
            block["type"] == "tool_search_tool_result"
                && block["content"]["type"] == "tool_search_tool_search_result"
                && block["content"]["tool_references"]
                    .as_array()
                    .is_some_and(|references| {
                        references
                            .iter()
                            .any(|item| item["type"] == "tool_reference" && item["tool_name"] == B)
                    })
                && block["tool_use_id"].as_str().is_some_and(|id| {
                    content.iter().any(|call| {
                        call["type"] == "server_tool_use"
                            && call["name"] == SEARCH
                            && call["id"] == id
                    })
                })
        })
}

fn dry_reply(case: Case, adaptive: bool) -> Vec<Value> {
    match case {
        Case::History => {
            let mut blocks = Vec::new();
            if adaptive {
                blocks.push(json!({"type":"thinking", "thinking":"Find the orbit code.", "signature":"dry-run-placeholder"}));
            }
            blocks
                .push(json!({"type":"tool_use", "name":B, "id":"toolu_dry_run_orbit", "input":{}}));
            blocks
        }
        Case::Reference => vec![
            json!({"type":"server_tool_use", "name":SEARCH, "id":"srvtoolu_dry_run_search", "input":{"pattern":"^lookup_orbit_code$"}}),
            json!({"type":"tool_search_tool_result", "tool_use_id":"srvtoolu_dry_run_search", "content":{
                "type":"tool_search_tool_search_result", "tool_references":[{"type":"tool_reference", "tool_name":B}]
            }}),
            json!({"type":"text", "text":"READY"}),
        ],
    }
}

#[derive(Default)]
struct Observation {
    status: Option<u16>,
    refusal_body: Value,
    response: Value,
    diagnostic: Option<&'static str>,
}

fn refusal_body(bytes: &[u8], token: &str) -> Value {
    // Keep whitespace and the full response, changing only a credential echoed by the server.
    if let Ok(text) = std::str::from_utf8(bytes) {
        return if token.is_empty() {
            json!(text)
        } else {
            json!(text.replace(token, "[redacted]"))
        };
    }
    if !token.is_empty()
        && bytes
            .windows(token.len())
            .any(|window| window == token.as_bytes())
    {
        json!("[non-UTF-8 response withheld because it contains the credential]")
    } else {
        json!(bytes)
    }
}

fn observe(status: u16, bytes: &[u8], token: &str) -> Observation {
    let response: Value = serde_json::from_slice(bytes).unwrap_or_default();
    let refused = !(200..300).contains(&status)
        || response["stop_reason"] == "refusal"
        || response["content"].as_array().is_some_and(|content| {
            content.iter().any(|block| {
                block["type"] == "tool_search_tool_result"
                    && block["content"]["type"] == "tool_search_tool_result_error"
            })
        });
    Observation {
        status: Some(status),
        refusal_body: if refused {
            refusal_body(bytes, token)
        } else {
            Value::Null
        },
        diagnostic: if refused {
            Some("provider refused the request or the search")
        } else if !response.is_object() {
            Some("response was not a Messages JSON object")
        } else {
            None
        },
        response,
    }
}

struct Live {
    auth: AuthHandle,
    hosts: CredentialHosts,
    client: ProviderHttpClient,
}

fn wire_body(frozen: &FrozenRenderConfig, body: &Value) -> String {
    if frozen.claude_code_persona.is_some() {
        sign_body(&to_persona_json(body))
    } else {
        body.to_string()
    }
}

impl Live {
    async fn send(&self, frozen: &FrozenRenderConfig, body: &Value) -> Observation {
        let request =
            AnthropicMessages.endpoint(frozen, &self.auth, wire_body(frozen, body).into_bytes());
        if self.hosts.check(&self.auth, &request.url).is_err() {
            return Observation {
                diagnostic: Some("credential host check refused the endpoint"),
                ..Observation::default()
            };
        }
        // The streaming normalizer does not preserve the search blocks or exact refusal body.
        // Send once without streaming so both the seed transcript and refusal remain available.
        let mut builder = self
            .client
            .for_host(true)
            .post(request.url)
            .timeout(Duration::from_secs(180));
        for (name, value) in request.headers {
            builder = builder.header(name, value);
        }
        let Ok(response) = builder.body(request.body).send().await else {
            return Observation {
                diagnostic: Some("transport failed before receiving HTTP status"),
                ..Observation::default()
            };
        };
        let status = response.status().as_u16();
        let Ok(bytes) = response.bytes().await else {
            return Observation {
                status: Some(status),
                diagnostic: Some("could not read response body"),
                ..Observation::default()
            };
        };
        let AuthHandle::Bearer(token) = &self.auth else {
            unreachable!("removed-tool probes use Anthropic OAuth")
        };
        observe(status, &bytes, token)
    }
}

struct Probe<'a> {
    case: Case,
    frozen: &'a FrozenRenderConfig,
    live: Option<Live>,
    out: Option<DeferredOutput>,
}

impl Probe<'_> {
    async fn request(
        &mut self,
        variant: &str,
        seed: bool,
        body: Value,
    ) -> Result<Option<Vec<Value>>, Box<dyn std::error::Error>> {
        let mut row = json!({
            "case": self.case.name(), "variant": variant,
            "model": self.frozen.wire_model_id,
            "phase": if seed { "seed" } else { "continuation" },
            "status": null, "refusal_body": null, "usage": null,
        });
        let mut assistant = None;
        if let Some(live) = &self.live {
            let mut observed = live.send(self.frozen, &body).await;
            row["status"] = json!(observed.status);
            row["refusal_body"] = observed.refusal_body;
            row["usage"] = observed
                .response
                .get_mut("usage")
                .map(Value::take)
                .unwrap_or_default();
            row["stop_reason"] = observed.response["stop_reason"].clone();
            if seed && observed.diagnostic.is_none() {
                let content = observed.response["content"]
                    .as_array()
                    .map_or(&[][..], Vec::as_slice);
                let (stop, matched, diagnostic) = match self.case {
                    Case::History => (
                        "tool_use",
                        orbit_call_id(content).is_some(),
                        "seed did not stop after exactly one orbit-code tool call",
                    ),
                    Case::Reference => (
                        "end_turn",
                        has_orbit_reference(content),
                        "seed did not finish with an orbit-code reference and no client tool call",
                    ),
                };
                row["seed_has_thinking"] = json!(content.iter().any(|block| matches!(
                    block["type"].as_str(),
                    Some("thinking" | "redacted_thinking")
                )));
                if matched && observed.response["stop_reason"] == stop {
                    assistant = Some(content.to_vec());
                } else {
                    observed.diagnostic = Some(diagnostic);
                }
            }
            if let Some(diagnostic) = observed.diagnostic {
                row["diagnostic"] = json!(diagnostic);
            }
        } else {
            println!("{}", wire_body(self.frozen, &body));
            if seed {
                assistant = Some(dry_reply(self.case, body["thinking"]["type"] == "adaptive"));
            }
        }
        if let Some(out) = &mut self.out {
            out.row(&row)?;
        }
        Ok(assistant)
    }
}

pub(super) async fn run(
    case: Case,
    frozen: &FrozenRenderConfig,
    credentials: Option<&broca_subc::VaultToken>,
    out: Option<DeferredOutput>,
    include_thinking_off: bool,
) -> Result<String, Box<dyn std::error::Error>> {
    validate_thinking_off(Some(case), &frozen.wire_model_id, include_thinking_off)?;
    let mut probe = Probe {
        case,
        frozen,
        live: credentials.map(|secret| Live {
            auth: AuthHandle::Bearer(secret.token.clone()),
            // A devtools handle may carry no host list. The probe only ever sends to
            // Anthropic's own endpoint, so it names that host then, as the other modes do,
            // rather than refusing every send.
            hosts: CredentialHosts::from_record(Some(
                secret
                    .hosts
                    .as_deref()
                    .unwrap_or(&["api.anthropic.com".to_owned()]),
            )),
            client: build_single_attempt_http_client(),
        }),
        out,
    };
    match case {
        Case::History => {
            let variants = [("adaptive", true), ("thinking-disabled", false)];
            for (variant, adaptive) in variants
                .into_iter()
                .take(1 + usize::from(include_thinking_off))
            {
                if let Some(reply) = probe
                    .request(variant, true, history_body(frozen, adaptive, None))
                    .await?
                {
                    let id = orbit_call_id(&reply).expect("validated orbit-code call");
                    probe
                        .request(
                            variant,
                            false,
                            history_body(frozen, adaptive, Some((&reply, id))),
                        )
                        .await?;
                }
            }
        }
        Case::Reference => {
            let seed = ReferenceVariant::Search;
            if let Some(reply) = probe
                .request(seed.name(), true, seed.body(frozen, None))
                .await?
            {
                for variant in [
                    ReferenceVariant::Removed,
                    ReferenceVariant::Eager,
                    ReferenceVariant::Unchanged,
                ] {
                    probe
                        .request(variant.name(), false, variant.body(frozen, Some(&reply)))
                        .await?;
                }
            }
        }
    }
    Ok(if credentials.is_none() {
        "DRY RUN: synthetic seed replies; nothing sent.".into()
    } else {
        format!(
            "{} finished; see rows.jsonl for statuses, refusals and usage.",
            case.name()
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_replays_b_call_and_result_with_only_a_listed() {
        for (model, adaptive) in [("claude-opus-5-5", true), ("claude-opus-5", false)] {
            let frozen = broca_provider::families::anthropic_frozen_config(model);
            let seed = history_body(&frozen, adaptive, None);
            let reply = dry_reply(Case::History, adaptive);
            let id = orbit_call_id(&reply).unwrap();
            let continuation = history_body(&frozen, adaptive, Some((&reply, id)));
            assert_eq!(seed["tools"][1]["name"], "lookup_orbit_code");
            assert_eq!(continuation["tools"], json!([seed["tools"][0]]));
            assert_eq!(
                continuation["thinking"]["type"],
                if adaptive { "adaptive" } else { "disabled" }
            );
            assert_eq!(continuation["thinking"], seed["thinking"]);
            assert_eq!(continuation["messages"][1]["content"], json!(reply));
            assert_eq!(
                continuation["messages"][2]["content"][0],
                json!({
                    "type": "tool_result", "tool_use_id": "toolu_dry_run_orbit", "content": "ORBIT-42"
                })
            );
        }
    }

    #[test]
    fn reference_forks_change_only_the_definition_and_keep_the_real_search_shape() {
        let frozen = broca_provider::families::anthropic_frozen_config("claude-opus-5-5");
        let seed = ReferenceVariant::Search.body(&frozen, None);
        let reply = dry_reply(Case::Reference, true);
        assert!(has_orbit_reference(&reply));
        let unchanged = ReferenceVariant::Unchanged.body(&frozen, Some(&reply));
        assert_eq!(unchanged["tools"], seed["tools"]);
        assert_eq!(
            unchanged["tools"][0],
            json!({
                "type": "tool_search_tool_regex_20251119", "name": "tool_search_tool_regex"
            })
        );
        assert_eq!(unchanged["tools"][2]["defer_loading"], true);
        assert_eq!(unchanged["messages"][1]["content"], json!(reply));
        let mut removed = unchanged.clone();
        removed["tools"].as_array_mut().unwrap().remove(2);
        assert_eq!(
            ReferenceVariant::Removed.body(&frozen, Some(&reply)),
            removed
        );
        let mut eager = unchanged;
        eager["tools"][2]
            .as_object_mut()
            .unwrap()
            .remove("defer_loading");
        assert_eq!(ReferenceVariant::Eager.body(&frozen, Some(&reply)), eager);

        let mut with_client_call = reply;
        with_client_call.extend(dry_reply(Case::History, false));
        assert!(!has_orbit_reference(&with_client_call));
    }

    #[test]
    fn refusal_preserves_http_body_and_reports_in_band_search_errors() {
        let http = observe(
            400,
            b" {\n \"type\": \"error\", \"message\": \"no\"\n}\n",
            "secret",
        );
        assert_eq!(http.status, Some(400));
        assert_eq!(
            http.refusal_body,
            " {\n \"type\": \"error\", \"message\": \"no\"\n}\n"
        );
        let in_band = r#"{"content":[{"type":"tool_search_tool_result","content":{"type":"tool_search_tool_result_error","error_code":"unavailable"}}],"usage":{"input_tokens":12}}"#;
        let observed = observe(200, in_band.as_bytes(), "secret");
        assert_eq!(observed.refusal_body, in_band);
        assert!(observed.diagnostic.is_some());
        assert_eq!(observed.response["usage"]["input_tokens"], 12);
        assert_eq!(
            observe(400, b" echoed secret\n", "secret").refusal_body,
            " echoed [redacted]\n"
        );
    }

    #[test]
    fn thinking_off_can_only_be_added_to_an_opus_5_history_run() {
        assert!(validate_thinking_off(Some(Case::History), "claude-opus-5-5", false).is_ok());
        assert!(validate_thinking_off(Some(Case::History), "claude-opus-5-5", true).is_err());
        assert!(validate_thinking_off(Some(Case::Reference), "claude-opus-5", true).is_err());
        assert!(validate_thinking_off(Some(Case::History), "claude-opus-5", true).is_ok());
    }
}
