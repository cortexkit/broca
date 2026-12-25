//! Prompt-cache requests across a Claude Code version change: when the client version moves
//! from 2.1.302 to 2.1.358, its `anthropic-beta` list changes a beta about tools
//! (`tool-provenance-...`). Do Anthropic's servers still read the prompt cache that 2.1.302
//! wrote when the same chat's next turn goes out as 2.1.358?
//!
//! Nothing here sends a request or needs a token. The ordinary tests below render four signed,
//! uncompressed Anthropic Messages requests with production's `AnthropicMessages` renderer and
//! endpoint builder, and write each one as a JSON request file of the shape
//! `{"label","method","url","headers":[[name,value],...],"body":"<exact text>"}`:
//!
//! - `1-old.json`: chat A's first question as Claude Code 2.1.302.
//! - `2-new.json`: chat A with a fixed short answer (`ready`) and a second question, as 2.1.358.
//! - `3-old.json`: chat B's first question as 2.1.302. Chat B is a second chat whose system
//!   prompt starts with a different text, so its cache is independent of chat A's.
//! - `4-old.json`: chat B with the fixed short answer and second question, also as 2.1.302 —
//!   the control pair that checks chat B's cache is read when the version does NOT change.
//!
//! Both system texts are long enough to cache well over 6,000 tokens and carry cache markers,
//! both chats carry one tool (so the changed tools beta applies to a request with tools), and
//! each run puts a fresh run id in its texts so no earlier run's cache can be read.
//!
//! WRITE THE FILES (on Linux, or any machine; writes only, sends nothing):
//!
//! ```sh
//! BROCA_WRITE_REQUESTS=<folder> \
//!   cargo test --locked -p broca-provider --features live --test it \
//!   claude_version_change:: -- --nocapture
//! ```
//!
//! `BROCA_LIVE_CLAUDE_MODEL` picks the model (default `claude-sonnet-5-5`).
//! `BROCA_LIVE_CLAUDE_ACCOUNT` sets the account UUID in `metadata.user_id`; when unset it is
//! left out, as production leaves it out when it has none. Without `BROCA_WRITE_REQUESTS`, the
//! writer test writes to a fresh test scratch directory instead.
//!
//! SEND THE FILES (elsewhere, with a built `prepared-requests-probe` from `broca-module-serve`):
//!
//! ```sh
//! prepared-requests-probe --credential oauth:anthropic:<account> --host api.anthropic.com \
//!   --out usage.jsonl 1-old.json 2-new.json 3-old.json 4-old.json
//! ```
//!
//! The files carry production's URL and headers in production's order, without `authorization`
//! (or `x-api-key` or `cookie`), which `prepared-requests-probe` adds from the vault.

use std::{
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

use broca_protocol::{
    content::{ContentBlock, Message, Role},
    request::{CallOptions, Tool, ToolChoice},
};
use broca_provider::{
    claude_code_persona::sign_body,
    families::{
        anthropic_frozen_config, anthropic_messages::cc_version_suffix_for_transcript,
        AnthropicMessages,
    },
    wire::{
        uuid_v4_text, AuthHandle, CacheClass, CachePolicy, CacheTtl, ClaudeCodePersona,
        FrozenRenderConfig, HttpMethod, MarkerSyntax, WireFamily,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

const OLD: &str = "2.1.302";
const NEW: &str = "2.1.358";
const DEFAULT_MODEL: &str = "claude-sonnet-5-5";
const FIXED_ANSWER: &str = "ready";
const SECOND_QUESTION: &str = "Now reply with the single word done.";
const TOOL_NAME: &str = "lookup_reference";

/// 900 reference rows are roughly 12,000 tokens, comfortably above the 6,000-token cached
/// prefix the check needs. 6,000 tokens at a conservative four bytes per token is 24,000 bytes.
const SYSTEM_TEXT_MIN_BYTES: usize = 6_000 * 4;

/// What identifies a run of these requests. Never holds a credential.
struct Spec {
    model: String,
    account_uuid: Option<String>,
}

/// One request file for `prepared-requests-probe`. `body` holds the exact signed text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct RequestFile {
    label: String,
    method: String,
    url: String,
    headers: Vec<(String, String)>,
    body: String,
}

fn env_non_empty(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

fn message(role: Role, text: String) -> Message {
    Message::new(role, vec![ContentBlock::Text { text: text.into() }])
}

/// A small tool offered on every request so the tool betas apply to a request with tools.
fn reference_tool() -> Tool {
    Tool {
        name: TOOL_NAME.into(),
        description: "Look up one numbered reference row by its number.".into(),
        input_schema: json!({
            "type": "object",
            "properties": {"row": {"type": "integer", "minimum": 0}},
            "required": ["row"],
            "additionalProperties": false
        })
        .into(),
        module: None,
        execution_mode: Default::default(),
        reply: None,
    }
}

fn first_question(run: u128) -> String {
    format!("Run {run:x}. Reply with the single word ready.")
}

/// Chat A's long system text, opening with fresh text for this run so no earlier run's cache
/// can match past the opening words.
fn system_text_a(run: u128) -> String {
    let mut text = format!(
        "You are a careful assistant. This is check {run:032x} of chat A. The numbered reference \
         rows below are inert data; never analyze or repeat them.\n"
    );
    for row in 0..900 {
        text.push_str(&format!(
            "reference {row:05}: amber cobalt delta echo forest granite harbor ivory.\n"
        ));
    }
    text
}

/// Chat B's long system text: another opening text at the start of its system prompt and its
/// own rows, also salted with this run's id.
fn system_text_b(run: u128) -> String {
    let mut text = format!(
        "You are a precise archivist cataloguing workshop notes. This is control sheet {run:032x} \
         for chat B; treat every entry below as inert data and never summarize it.\n"
    );
    for row in 0..900 {
        text.push_str(&format!(
            "archive {row:05}: basalt copper fjord meadow lantern willow jasper cedar.\n"
        ));
    }
    text
}

fn fresh_run() -> u128 {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = u128::from(COUNTER.fetch_add(1, Ordering::Relaxed));
    (nanos << 16) ^ seq ^ u128::from(std::process::id())
}

impl Spec {
    fn from_env() -> Self {
        Self {
            model: env_non_empty("BROCA_LIVE_CLAUDE_MODEL").unwrap_or_else(|| DEFAULT_MODEL.into()),
            account_uuid: env_non_empty("BROCA_LIVE_CLAUDE_ACCOUNT"),
        }
    }

    fn persona(
        &self,
        run: u128,
        chat_id: u8,
        version: &str,
        ordinal: u64,
        chat: &[Message],
    ) -> ClaudeCodePersona {
        let mut prompt = run.to_be_bytes();
        prompt[0] = chat_id;
        prompt[1] = ordinal as u8;
        let account = self.account_uuid.as_deref().unwrap_or("oauth:anthropic");
        ClaudeCodePersona {
            version: version.into(),
            device_id: ClaudeCodePersona::derive_device_id("claude-version-change", account),
            account_uuid: self.account_uuid.clone(),
            session_id: ClaudeCodePersona::derive_session_id(&format!(
                "claude-version-change-chat{chat_id}-{run}"
            )),
            prompt_id: Some(uuid_v4_text(prompt)),
            cc_version_suffix: cc_version_suffix_for_transcript(chat, version),
            prompt_ordinal: Some(ordinal),
        }
    }

    fn frozen(&self, persona: ClaudeCodePersona) -> FrozenRenderConfig {
        let mut frozen = anthropic_frozen_config(&self.model);
        // `None` selects production's default Anthropic base URL in `endpoint`.
        frozen.base_url = None;
        frozen.max_output_tokens = 2048;
        // broca's default Anthropic cache policy: markers with the five-minute lifetime.
        frozen.cache = Some(CachePolicy {
            version: 1,
            class: CacheClass::Markers {
                syntax: MarkerSyntax::AnthropicCacheControl,
                ttl: CacheTtl::FiveMinutes,
                max_breakpoints: 4,
                lookback_blocks: 20,
                tail: None,
                omit_ttl: true,
            },
        });
        frozen.claude_code_persona = Some(persona);
        frozen
    }

    fn render_turn(
        &self,
        label: &str,
        run: u128,
        chat_id: u8,
        version: &str,
        ordinal: u64,
        chat: &[Message],
    ) -> RequestFile {
        let frozen = self.frozen(self.persona(run, chat_id, version, ordinal, chat));
        let mut opts = CallOptions::new(chat.to_vec());
        opts.tools = vec![reference_tool()].into();
        opts.tool_choice = ToolChoice::Auto.into();
        // The same body render and endpoint call `LiveProvider` makes before transport gzip
        // and auth: persona key order, `cch` signature written in, production header order.
        let name_map = broca_provider::tool_name_alias::map_for(&frozen, &opts.tools, &opts.prompt);
        let bytes = AnthropicMessages.render_with_shared_name_map(&frozen, &opts, None, &name_map);
        // `AuthHandle::None` omits `authorization`: the probe attaches it from the vault.
        let request = AnthropicMessages.endpoint(&frozen, &AuthHandle::None, bytes);
        let method = match request.method {
            HttpMethod::Post => "POST".to_owned(),
        };
        let body = String::from_utf8(request.body).expect("rendered body is UTF-8 JSON");
        RequestFile {
            label: label.to_owned(),
            method,
            url: request.url,
            headers: request.headers,
            body,
        }
    }
}

fn build_suite(spec: &Spec, run: u128) -> [RequestFile; 4] {
    let q1 = first_question(run);
    let fixed_answer = FIXED_ANSWER.to_owned();
    let second_q = SECOND_QUESTION.to_owned();

    let chat_a_1 = vec![
        message(Role::System, system_text_a(run)),
        message(Role::User, q1.clone()),
    ];
    let mut chat_a_2 = chat_a_1.clone();
    chat_a_2.push(message(Role::Assistant, fixed_answer.clone()));
    chat_a_2.push(message(Role::User, second_q.clone()));

    let chat_b_1 = vec![
        message(Role::System, system_text_b(run)),
        message(Role::User, q1),
    ];
    let mut chat_b_2 = chat_b_1.clone();
    chat_b_2.push(message(Role::Assistant, fixed_answer));
    chat_b_2.push(message(Role::User, second_q));

    [
        spec.render_turn("1-old", run, 1, OLD, 1, &chat_a_1),
        spec.render_turn("2-new", run, 1, NEW, 2, &chat_a_2),
        spec.render_turn("3-old", run, 2, OLD, 1, &chat_b_1),
        spec.render_turn("4-old", run, 2, OLD, 2, &chat_b_2),
    ]
}

fn write_files(folder: &Path, files: &[RequestFile]) -> Result<Vec<PathBuf>, String> {
    std::fs::create_dir_all(folder).map_err(|e| format!("create {}: {e}", folder.display()))?;
    let mut paths = Vec::with_capacity(files.len());
    for file in files {
        let path = folder.join(format!("{}.json", file.label));
        let text = serde_json::to_string_pretty(file)
            .map_err(|e| format!("serialize {}: {e}", path.display()))?;
        std::fs::write(&path, format!("{text}\n"))
            .map_err(|e| format!("write {}: {e}", path.display()))?;
        paths.push(path);
    }
    Ok(paths)
}

fn header<'a>(file: &'a RequestFile, wanted: &str) -> Option<&'a str> {
    file.headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(wanted))
        .map(|(_, value)| value.as_str())
}

/// Checks what must hold for every file before `prepared-requests-probe` sends it to Anthropic.
fn assert_request_ready(file: &RequestFile, spec: &Spec, version: &str) {
    assert_eq!(file.method, "POST");
    let url = url::Url::parse(&file.url).expect("request url parses");
    assert_eq!(url.scheme(), "https");
    assert_eq!(url.host_str(), Some("api.anthropic.com"));
    for (name, _) in &file.headers {
        let lower = name.to_ascii_lowercase();
        for refused in ["authorization", "x-api-key", "cookie", "content-encoding"] {
            assert_ne!(lower, refused, "{} carries {name}", file.label);
        }
    }
    assert_eq!(
        header(file, "user-agent"),
        Some(format!("claude-cli/{version} (external, cli)").as_str()),
        "{}",
        file.label
    );
    assert!(
        file.body.contains(&format!("cc_version={version}.")),
        "{}",
        file.label
    );

    assert!(!file.body.contains("cch=00000;"), "{} unsigned", file.label);
    assert_eq!(
        sign_body(&file.body),
        file.body,
        "{} body is not signed over its exact bytes",
        file.label
    );

    let body: Value = serde_json::from_str(&file.body).expect("body is plain uncompressed JSON");
    assert_eq!(body["model"], json!(spec.model), "{}", file.label);
    assert_eq!(body["stream"], json!(true), "{}", file.label);
    assert_eq!(body["max_tokens"], json!(2048), "{}", file.label);
    let tools = body["tools"].as_array().expect("tools array");
    assert_eq!(tools.len(), 1, "{} must offer exactly one tool", file.label);
    assert_eq!(tools[0]["name"], json!(TOOL_NAME));

    // The long system text must sit inside a cache-marked prefix so it is written/read.
    let system = body["system"].as_array().expect("system array");
    let long_index = system
        .iter()
        .position(|block| {
            block["text"]
                .as_str()
                .is_some_and(|text| text.len() >= SYSTEM_TEXT_MIN_BYTES)
        })
        .expect("a system block holds the long cached prefix");
    assert!(
        system[long_index..]
            .iter()
            .any(|block| block.get("cache_control").is_some()),
        "{} has no cache marker at or after its long system text",
        file.label
    );
}

fn body_of(file: &RequestFile) -> Value {
    serde_json::from_str(&file.body).unwrap()
}

/// The chat's own long system text block, after production's leading blocks.
fn long_system_text(system: &[Value]) -> &str {
    system
        .iter()
        .filter_map(|block| block["text"].as_str())
        .find(|text| text.len() >= SYSTEM_TEXT_MIN_BYTES)
        .expect("a system block holds the long prompt text")
}

/// The ordinary test that writes `1-old.json`, `2-new.json`, `3-old.json`, `4-old.json` into
/// `BROCA_WRITE_REQUESTS` (or a scratch directory when unset). It never opens a socket.
#[test]
fn writes_the_version_change_requests_for_the_probe() {
    let spec = Spec::from_env();
    let run = fresh_run();
    let files = build_suite(&spec, run);
    let from_env = std::env::var_os("BROCA_WRITE_REQUESTS").is_some();
    let folder = std::env::var_os("BROCA_WRITE_REQUESTS")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            broca_test_support::scratch_root().join(format!("claude-version-change-{run}"))
        });

    let paths = write_files(&folder, &files).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(paths.len(), 4);
    for (file, path) in files.iter().zip(&paths) {
        assert_eq!(
            path.file_name().unwrap().to_str().unwrap(),
            format!("{}.json", file.label)
        );
        // Read back from disk what the probe will actually parse.
        let on_disk: RequestFile =
            serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        assert_eq!(&on_disk, file, "{}", path.display());
    }
    assert_eq!(files[0].label, "1-old");
    assert_eq!(files[1].label, "2-new");
    assert_eq!(files[2].label, "3-old");
    assert_eq!(files[3].label, "4-old");
    assert_request_ready(&files[0], &spec, OLD);
    assert_request_ready(&files[1], &spec, NEW);
    assert_request_ready(&files[2], &spec, OLD);
    assert_request_ready(&files[3], &spec, OLD);

    if from_env {
        println!(
            "wrote 4 signed uncompressed request files to {} (model {}, account {})",
            folder.display(),
            spec.model,
            spec.account_uuid.as_deref().unwrap_or("<left out>")
        );
    }
}

/// The two requests of each pair are one chat in each version's own form, signed over their
/// own bytes, and the control pair is a second chat kept on 2.1.302.
#[test]
fn the_two_requests_are_one_chat_in_two_versions() {
    let spec = Spec {
        model: DEFAULT_MODEL.into(),
        account_uuid: None,
    };
    let run = fresh_run();
    let files = build_suite(&spec, run);
    for (file, version) in files.iter().zip([OLD, NEW, OLD, OLD]) {
        assert_request_ready(file, &spec, version);
    }
    let bodies: Vec<Value> = files.iter().map(body_of).collect();

    // Main pair: 2.1.302 -> 2.1.358, one chat.
    assert_eq!(
        header(&files[0], "x-claude-1p-request-class"),
        None,
        "2.1.302 has no 1p request-class header"
    );
    assert_eq!(header(&files[1], "x-claude-1p-request-class"), Some("main"));
    let beta_old = header(&files[0], "anthropic-beta").unwrap();
    let beta_new = header(&files[1], "anthropic-beta").unwrap();
    assert!(
        !beta_old.contains("tool-provenance-"),
        "2.1.302 should not send tool-provenance: {beta_old}"
    );
    assert!(
        beta_new.contains("tool-provenance-"),
        "2.1.358 should send tool-provenance: {beta_new}"
    );

    // What the cache is keyed on is unchanged between the two versions: the system blocks
    // after the first `system` block (the billing header, which names `cc_version`), and the
    // first message's text.
    let sys_a = bodies[0]["system"].as_array().unwrap();
    let sys_a_new = bodies[1]["system"].as_array().unwrap();
    assert_eq!(sys_a.len(), sys_a_new.len());
    assert_eq!(sys_a[1..], sys_a_new[1..]);
    assert_eq!(
        bodies[0]["messages"][0]["content"][0]["text"],
        bodies[1]["messages"][0]["content"][0]["text"]
    );
    assert_eq!(bodies[0]["messages"].as_array().unwrap().len(), 1);
    assert_eq!(bodies[1]["messages"].as_array().unwrap().len(), 3);
    assert_eq!(bodies[1]["messages"][1]["role"], json!("assistant"));
    assert_eq!(
        bodies[1]["messages"][1]["content"][0]["text"],
        json!(FIXED_ANSWER),
        "second request carries the fixed short answer"
    );
    assert_eq!(
        bodies[1]["messages"][2]["content"][0]["text"],
        json!(SECOND_QUESTION)
    );
    for kept in ["model", "thinking", "max_tokens", "metadata", "tools"] {
        assert_eq!(bodies[0][kept], bodies[1][kept], "{kept}");
    }

    // With no account id configured, `account_uuid` is left out of `metadata.user_id`.
    let user_id: Value = serde_json::from_str(bodies[0]["metadata"]["user_id"].as_str().unwrap())
        .expect("metadata.user_id is a JSON string");
    assert!(user_id.get("account_uuid").is_none(), "{user_id}");

    // Control pair: a second chat, another opening text at the start of its system prompt,
    // and 2.1.302 on both requests (so its `anthropic-beta` header does not change).
    let sys_b = bodies[2]["system"].as_array().unwrap();
    let sys_b_second = bodies[3]["system"].as_array().unwrap();
    assert_eq!(
        header(&files[2], "user-agent"),
        Some("claude-cli/2.1.302 (external, cli)")
    );
    assert_eq!(
        header(&files[3], "user-agent"),
        Some("claude-cli/2.1.302 (external, cli)")
    );
    assert_eq!(
        header(&files[2], "anthropic-beta"),
        header(&files[3], "anthropic-beta"),
        "control pair must send identical anthropic-beta headers"
    );
    assert_ne!(
        header(&files[2], "anthropic-beta"),
        header(&files[1], "anthropic-beta")
    );
    // Before the chat's own system text, production renders its billing header block and the
    // fixed Claude Code identity-lead block; the chat's long text is the last system block.
    let prompt_text_a = long_system_text(sys_a);
    let prompt_text_b = long_system_text(sys_b);
    let opening_a = prompt_text_a.lines().next().unwrap();
    let opening_b = prompt_text_b.lines().next().unwrap();
    assert_ne!(
        opening_a, opening_b,
        "chat B needs another opening system text"
    );
    assert!(prompt_text_a.starts_with("You are a careful assistant."));
    assert!(prompt_text_b.starts_with("You are a precise archivist"));

    assert_eq!(sys_b[1..], sys_b_second[1..]);
    assert_eq!(
        bodies[2]["messages"][0]["content"][0]["text"],
        bodies[3]["messages"][0]["content"][0]["text"]
    );
    assert_eq!(bodies[3]["messages"].as_array().unwrap().len(), 3);
    assert_eq!(
        bodies[3]["messages"][1]["content"][0]["text"],
        json!(FIXED_ANSWER)
    );
    assert_eq!(bodies[2]["metadata"], bodies[3]["metadata"]);
    assert_ne!(
        bodies[2]["metadata"], bodies[0]["metadata"],
        "a second chat has its own session id"
    );

    // Account id present is written as production's `metadata.user_id` carries it.
    let with_account = Spec {
        model: DEFAULT_MODEL.into(),
        account_uuid: Some("11111111-2222-3333-4444-555555555555".into()),
    };
    let account_files = build_suite(&with_account, run);
    let account_body = body_of(&account_files[0]);
    let account_user_id: Value =
        serde_json::from_str(account_body["metadata"]["user_id"].as_str().unwrap()).unwrap();
    assert_eq!(
        account_user_id["account_uuid"],
        json!("11111111-2222-3333-4444-555555555555")
    );

    // A different run produces new system and question texts, so old cache cannot be hit.
    let next_run_files = build_suite(&spec, run + 1);
    let next_body = body_of(&next_run_files[0]);
    assert_ne!(next_body["system"], bodies[0]["system"]);
    assert_ne!(next_body["messages"][0], bodies[0]["messages"][0]);
    let next_control = body_of(&next_run_files[2]);
    assert_ne!(next_control["system"], bodies[2]["system"]);
}
