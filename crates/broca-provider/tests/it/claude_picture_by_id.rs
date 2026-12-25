//! Files API upload with a Claude sign-in (OAuth), and whether prompt caching survives
//! changing a picture from inline base64 to an uploaded file id (and back).
//!
//! Nothing here sends a request or needs a token. The ordinary tests below render chat
//! requests with production's `AnthropicMessages` media renderer and endpoint builder, write
//! the exact signed text into `body`, and write files in the shape `prepared-requests-probe`
//! reads (`{"label","method","url","headers","body"}` for chat requests, `multipart` in place
//! of `body` for the upload, no body for the `DELETE`).
//!
//! The picture sits first in the first user message, before the question text, so production's
//! cache marker on that text block comes after the picture. By-id requests start from that
//! inline render and change only the `source` object (`{"type":"file","file_id":"..."}`), then
//! sign the body again with `sign_body`; tests assert nothing else in the body differs.
//!
//! Files written into `BROCA_WRITE_REQUESTS`:
//!
//! - `picture.png`: always written. A deterministic 1200 x 900 RGB PNG over 300 KB, the exact
//!   bytes used by every inline render and by `0-upload.json`.
//! - `0-upload.json`: `POST https://api.anthropic.com/v1/files` as `multipart/form-data` with
//!   `expires_in_seconds` `3600` and `"show":["/id","/expires_at"]`, carrying the sign-in
//!   headers that fit `/v1/files` (no `files-api-2025-04-14`, which would hide `expires_at`).
//! - `1-inline.json`: chat A, first question, picture inline as base64.
//! - `2-by-id.json`: chat A with a fixed answer (`ready`) and a second question, the picture by
//!   file id (is chat A's cache from `1-inline` read past the picture?).
//! - `3-by-id.json`: chat B, first question, picture by file id. Chat B's system prompt opens
//!   with different text, so its cache is independent of chat A's.
//! - `4-by-id.json`: chat B, second turn, picture by file id — the control that checks chat B's
//!   cache is read when the picture does not change.
//! - `5-inline.json`: chat B, third turn, the picture inline as base64 again.
//! - `6-delete.json`: `DELETE https://api.anthropic.com/v1/files/<id>`.
//!
//! Without `BROCA_PICTURE_FILE_ID`, only `picture.png` and `0-upload.json` are written, so the
//! upload can run first and its `shown["/id"]` supplies the file id.
//!
//! WRITE PHASE 1 (writes only, sends nothing):
//!
//! ```sh
//! BROCA_WRITE_REQUESTS=<folder> \
//!   cargo test --locked -p broca-provider --features live --test it \
//!   claude_picture_by_id::writes_the_picture_requests_for_the_probe -- --nocapture
//! ```
//!
//! UPLOAD (elsewhere, with a built `prepared-requests-probe`; records `/id` and `/expires_at`):
//!
//! ```sh
//! prepared-requests-probe --credential oauth:anthropic:<account> --host api.anthropic.com \
//!   --out upload.jsonl <folder>/0-upload.json
//! ```
//!
//! WRITE PHASE 2 (same folder; `picture.png` is unchanged, all 7 JSON files written):
//!
//! ```sh
//! BROCA_WRITE_REQUESTS=<folder> BROCA_PICTURE_FILE_ID=file_<from upload> \
//!   cargo test --locked -p broca-provider --features live --test it \
//!   claude_picture_by_id::writes_the_picture_requests_for_the_probe -- --nocapture
//! ```
//!
//! SEND THE CHAT SEQUENCE AND DELETE (`0-upload.json` is left out because the upload already
//! ran above and supplied the file id):
//!
//! ```sh
//! prepared-requests-probe --credential oauth:anthropic:<account> --host api.anthropic.com \
//!   --out usage.jsonl \
//!   <folder>/1-inline.json <folder>/2-by-id.json <folder>/3-by-id.json \
//!   <folder>/4-by-id.json <folder>/5-inline.json <folder>/6-delete.json
//! ```
//!
//! `BROCA_LIVE_CLAUDE_MODEL` picks the model (default `claude-opus-5-6`).
//! `BROCA_LIVE_CLAUDE_ACCOUNT` sets the account UUID in `metadata.user_id`; when unset it is
//! left out, as production leaves it out when it has none. Without `BROCA_WRITE_REQUESTS`, the
//! writer test writes to a fresh test scratch directory instead.
//!
//! All files carry production's headers without `authorization` (or `x-api-key` or `cookie`),
//! which `prepared-requests-probe` adds from the vault. None of them sets `content-type` on the
//! multipart upload or the `DELETE`.

use std::{
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        OnceLock,
    },
};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use broca_core::media_validation::validate_media;
use broca_protocol::{
    content::{ContentBlock, Message, Role},
    request::{CallOptions, Tool, ToolChoice},
    MediaKind, MediaRef,
};
use broca_provider::{
    claude_code_persona::{sign_body, CLAUDE_CODE_VERSION},
    families::{
        anthropic_frozen_config, anthropic_messages::cc_version_suffix_for_transcript,
        AnthropicMessages,
    },
    media_profile::{select_media_profile, MediaQuirk},
    media_render::InlineMedia,
    spec::{InputModalities, WireFamilyId},
    wire::{
        uuid_v4_text, AuthHandle, CacheClass, CachePolicy, CacheTtl, ClaudeCodePersona,
        FrozenRenderConfig, HttpMethod, MarkerSyntax, WireFamily,
    },
};
use flate2::{write::ZlibEncoder, Compression, Crc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

const DEFAULT_MODEL: &str = "claude-opus-5-6";
const FIXED_ANSWER: &str = "ready";
const SECOND_QUESTION: &str = "Now reply with the single word done.";
const THIRD_QUESTION: &str = "Now reply with the single word finished.";
const TOOL_NAME: &str = "lookup_reference";
const FILES_URL: &str = "https://api.anthropic.com/v1/files";
const OAUTH_BETA: &str = "oauth-2025-04-20";
const UPLOAD_FILENAME: &str = "picture.png";

const PNG_WIDTH: u32 = 1200;
const PNG_HEIGHT: u32 = 900;
const PNG_MIN_BYTES: usize = 300 * 1024;
const PNG_SIGNATURE: &[u8; 8] = b"\x89PNG\r\n\x1a\n";

/// 900 reference rows are roughly 12,000 tokens, well above the 6,000-token minimum cache
/// write size on Anthropic models so the long system prefix is cached. 6,000 tokens at a
/// conservative four bytes per token is 24,000 bytes.
const SYSTEM_TEXT_MIN_BYTES: usize = 6_000 * 4;

/// What identifies a run of these requests. Never holds a credential.
struct Spec {
    model: String,
    account_uuid: Option<String>,
    file_id: Option<String>,
}

struct Picture {
    bytes: Vec<u8>,
    reference: MediaRef,
    base64: String,
}

/// One request file for `prepared-requests-probe`. Exactly the members that are set are
/// serialized, so a chat file has `body` and no `multipart`, the upload has `multipart` and
/// `show` and no `body`, and the `DELETE` has neither body member.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestFile {
    label: String,
    method: String,
    url: String,
    headers: Vec<(String, String)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    body: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    multipart: Option<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    show: Vec<String>,
}

fn env_non_empty(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

fn message(role: Role, text: String) -> Message {
    Message::new(role, vec![ContentBlock::Text { text: text.into() }])
}

/// The picture first, before the text, so the text block's cache marker covers it.
fn picture_question(pic: &Picture, text: String) -> Message {
    Message::new(
        Role::User,
        vec![
            ContentBlock::Media(pic.reference.clone()),
            ContentBlock::Text { text: text.into() },
        ],
    )
}

/// A small tool offered on every request so the tool-related betas and tool header fields
/// match an ordinary agent request that has tools.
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

fn png_chunk(png: &mut Vec<u8>, kind: &[u8; 4], bytes: &[u8]) {
    png.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    png.extend_from_slice(kind);
    png.extend_from_slice(bytes);
    let mut crc = Crc::new();
    crc.update(kind);
    crc.update(bytes);
    png.extend_from_slice(&crc.sum().to_be_bytes());
}

/// A deterministic 1200 x 900 RGB PNG of varied pixels and well over 300 KiB. Stored (level 0)
/// zlib blocks and a fixed xorshift seed make the bytes identical on every platform and run,
/// independent of any compressor's match heuristics.
fn make_picture_png() -> Vec<u8> {
    let mut raw = Vec::with_capacity(PNG_HEIGHT as usize * (1 + PNG_WIDTH as usize * 3));
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    for y in 0..PNG_HEIGHT {
        raw.push(0); // filter byte 0: scanline stored unfiltered
        for x in 0..PNG_WIDTH {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            let noise = state.wrapping_mul(0x2545_F491_4F6C_DD1D);
            let r = ((x / 4) as u8) ^ (noise & 0xff) as u8;
            let g = ((y / 3) as u8).wrapping_add(((noise >> 8) & 0xff) as u8);
            let b = (((x + y) / 8) as u8) ^ ((noise >> 16) & 0xff) as u8;
            raw.extend_from_slice(&[r, g, b]);
        }
    }

    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::none());
    std::io::Write::write_all(&mut encoder, &raw).expect("write to memory never fails");
    let compressed = encoder.finish().expect("zlib finish in memory never fails");

    let mut png = Vec::with_capacity(compressed.len() + compressed.len() / 65_536 * 12 + 64);
    png.extend_from_slice(PNG_SIGNATURE);
    let mut ihdr = Vec::with_capacity(13);
    ihdr.extend_from_slice(&PNG_WIDTH.to_be_bytes());
    ihdr.extend_from_slice(&PNG_HEIGHT.to_be_bytes());
    ihdr.extend_from_slice(&[8, 2, 0, 0, 0]); // 8-bit RGB, deflate, adaptive filter, no interlace
    png_chunk(&mut png, b"IHDR", &ihdr);
    for part in compressed.chunks(65_536) {
        png_chunk(&mut png, b"IDAT", part);
    }
    png_chunk(&mut png, b"IEND", &[]);
    png
}

fn picture() -> &'static Picture {
    static PICTURE: OnceLock<Picture> = OnceLock::new();
    PICTURE.get_or_init(|| {
        let bytes = make_picture_png();
        let reference = validate_media(&bytes, "image/png")
            .expect("generated picture passes production media validation");
        assert_eq!(reference.kind, MediaKind::Image);
        assert_eq!(reference.mime, "image/png");
        assert_eq!(reference.width, Some(PNG_WIDTH));
        assert_eq!(reference.height, Some(PNG_HEIGHT));
        assert!(
            bytes.len() >= PNG_MIN_BYTES,
            "picture is too small: {} bytes",
            bytes.len()
        );
        let base64 = STANDARD.encode(&bytes);
        Picture {
            bytes,
            reference,
            base64,
        }
    })
}

fn validate_file_id(file_id: &str) -> Result<(), String> {
    if file_id.is_empty()
        || !file_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(format!(
            "file id must be non-empty letters, digits, '_' or '-', got {file_id:?}"
        ));
    }
    Ok(())
}

impl Spec {
    fn from_env() -> Self {
        Self {
            model: env_non_empty("BROCA_LIVE_CLAUDE_MODEL").unwrap_or_else(|| DEFAULT_MODEL.into()),
            account_uuid: env_non_empty("BROCA_LIVE_CLAUDE_ACCOUNT"),
            file_id: env_non_empty("BROCA_PICTURE_FILE_ID"),
        }
    }

    fn persona(&self, run: u128, chat_id: u8, ordinal: u64, chat: &[Message]) -> ClaudeCodePersona {
        let mut prompt = run.to_be_bytes();
        prompt[0] = chat_id;
        prompt[1] = ordinal as u8;
        let account = self.account_uuid.as_deref().unwrap_or("oauth:anthropic");
        ClaudeCodePersona {
            version: CLAUDE_CODE_VERSION.to_owned(),
            device_id: ClaudeCodePersona::derive_device_id("claude-picture-by-id", account),
            account_uuid: self.account_uuid.clone(),
            // One session id per chat, stable across that chat's turns so metadata and
            // session-id headers do not break the chat's own cache prefix.
            session_id: ClaudeCodePersona::derive_session_id(&format!(
                "claude-picture-by-id-chat{chat_id}-{run}"
            )),
            prompt_id: Some(uuid_v4_text(prompt)),
            cc_version_suffix: cc_version_suffix_for_transcript(chat, CLAUDE_CODE_VERSION),
            prompt_ordinal: Some(ordinal),
        }
    }

    fn frozen(&self, persona: ClaudeCodePersona) -> FrozenRenderConfig {
        let mut frozen = anthropic_frozen_config(&self.model);
        frozen.base_url = None;
        frozen.max_output_tokens = 2048;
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
        frozen.media = Some(select_media_profile(
            WireFamilyId::AnthropicMessages,
            Some(MediaQuirk::Anthropic),
            &self.model,
            InputModalities::from_value(&json!(["image"])),
            Some(1_000_000),
        ));
        frozen.claude_code_persona = Some(persona);
        frozen
    }

    /// The inline request as production renders it: media render (signed persona bytes) and
    /// endpoint headers with `AuthHandle::None` (no `authorization`).
    fn render_inline(
        &self,
        label: &str,
        run: u128,
        chat_id: u8,
        ordinal: u64,
        chat: &[Message],
        pic: &Picture,
    ) -> RequestFile {
        let frozen = self.frozen(self.persona(run, chat_id, ordinal, chat));
        let mut opts = CallOptions::new(chat.to_vec());
        opts.tools = vec![reference_tool()].into();
        opts.tool_choice = ToolChoice::Auto.into();
        let payloads = [InlineMedia {
            reference: &pic.reference,
            base64: &pic.base64,
            tool: false,
        }];
        let bytes = AnthropicMessages.render_with_media(&frozen, &opts, &payloads);
        let request = AnthropicMessages.endpoint(&frozen, &AuthHandle::None, bytes);
        let method = match request.method {
            HttpMethod::Post => "POST".to_owned(),
        };
        let body = String::from_utf8(request.body).expect("rendered body is UTF-8 JSON");
        assert_eq!(sign_body(&body), body, "{label} inline body is signed");
        RequestFile {
            label: label.to_owned(),
            method,
            url: request.url,
            headers: request.headers,
            body: Some(body),
            multipart: None,
            show: Vec::new(),
        }
    }
}

/// The exact `"source":{...}` text production's persona writer emits for the inline picture:
/// `media_block` writes `type`, `media_type`, `data`, which is also persona nested key order
/// (`type` ranks before `media_type` and `data` in `NESTED_KEY_ORDER`).
fn inline_source_field(pic: &Picture) -> String {
    let data = serde_json::to_string(&pic.base64).unwrap();
    [
        "\"source\":{\"type\":\"base64\",\"media_type\":\"image/png\",\"data\":",
        &data,
        "}",
    ]
    .concat()
}

/// Same persona nested key order for a file source: `type` is a listed key so it comes first,
/// then the unlisted `file_id`.
fn by_id_source_field(file_id: &str) -> String {
    let id = serde_json::to_string(file_id).unwrap();
    ["\"source\":{\"type\":\"file\",\"file_id\":", &id, "}"].concat()
}

/// Checks byte-for-byte and value-for-value that `by_id_text` differs from `inline_text` only
/// in the picture's `source` field (and the five hex digits of the `cch=` body signature that
/// production writes into the billing block to cover the whole body).
fn assert_only_source_changed(
    inline_text: &str,
    by_id_text: &str,
    old_field: &str,
    new_field: &str,
) {
    assert_eq!(
        by_id_text.matches(new_field).count(),
        1,
        "by-id body must carry the file source exactly once"
    );
    let restored = by_id_text.replacen(new_field, old_field, 1);
    assert_eq!(
        sign_body(&restored),
        inline_text,
        "replacing source back and re-signing must recover the exact inline bytes"
    );
    assert_eq!(sign_body(by_id_text), by_id_text, "by-id body is signed");

    let inline_value: Value = serde_json::from_str(inline_text).unwrap();
    let by_id_value: Value = serde_json::from_str(by_id_text).unwrap();
    assert_eq!(
        by_id_value.pointer("/messages/0/content/0/source/type"),
        Some(&json!("file")),
        "picture must be the first block of the first user message"
    );
    assert_eq!(
        by_id_value.pointer("/messages/0/content/1"),
        inline_value.pointer("/messages/0/content/1"),
        "text block and its cache_control after the picture are unchanged"
    );
    // The byte check above already proved every byte outside `source` and the body signature
    // matches.
    let mut masked_inline = inline_value.clone();
    let mut masked_by_id = by_id_value.clone();
    for value in [&mut masked_inline, &mut masked_by_id] {
        if let Some(slot) = value.pointer_mut("/system/0/text") {
            if let Some(text) = slot.as_str() {
                let masked = mask_cch(text);
                *slot = Value::String(masked);
            }
        }
    }
    *masked_by_id
        .pointer_mut("/messages/0/content/0/source")
        .unwrap() = masked_inline
        .pointer("/messages/0/content/0/source")
        .unwrap()
        .clone();
    assert_eq!(
        masked_by_id, masked_inline,
        "JSON differs beyond source and cch"
    );
}

fn mask_cch(text: &str) -> String {
    match text.find("cch=") {
        Some(at) if text.len() >= at + 10 => {
            format!("{}cch=00000;{}", &text[..at], &text[at + 10..])
        }
        Some(_) | None => text.to_owned(),
    }
}

fn by_id_request(inline: &RequestFile, file_id: &str, pic: &Picture) -> RequestFile {
    validate_file_id(file_id).expect("valid file id");
    let inline_text = inline.body.as_deref().expect("inline render has a body");
    let old_field = inline_source_field(pic);
    let new_field = by_id_source_field(file_id);
    assert_eq!(
        inline_text.matches(&old_field).count(),
        1,
        "{} must contain the inline picture source exactly once",
        inline.label
    );
    let replaced = inline_text.replacen(&old_field, &new_field, 1);
    let body = sign_body(&replaced);
    assert_only_source_changed(inline_text, &body, &old_field, &new_field);
    assert!(
        !body.contains(&pic.base64),
        "inline base64 left in by-id body"
    );
    RequestFile {
        label: inline.label.clone(),
        method: inline.method.clone(),
        url: inline.url.clone(),
        headers: inline.headers.clone(),
        body: Some(body),
        multipart: None,
        show: Vec::new(),
    }
}

/// Headers production sends on an OAuth sign-in that also fit `/v1/files`, in production's
/// order: `accept`, `user-agent`, `anthropic-beta` (only `oauth-2025-04-20`, for a sign-in
/// token; `files-api-2025-04-14` is left out so `expires_at` is returned), `anthropic-version`
/// and `x-app`. `content-type` is omitted because the probe builds the multipart content type
/// (or there is no body at all on `DELETE`).
fn files_api_headers(chat: &RequestFile) -> Vec<(String, String)> {
    let beta = chat
        .headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("anthropic-beta"))
        .map(|(_, value)| value.as_str())
        .expect("production chat headers carry anthropic-beta");
    assert!(
        beta.split(',').any(|part| part == OAUTH_BETA),
        "production OAuth beta list should include {OAUTH_BETA}: {beta}"
    );
    chat.headers
        .iter()
        .filter_map(|(name, value)| {
            let lower = name.to_ascii_lowercase();
            if lower == "anthropic-beta" {
                Some(("anthropic-beta".to_owned(), OAUTH_BETA.to_owned()))
            } else if ["accept", "user-agent", "anthropic-version", "x-app"]
                .contains(&lower.as_str())
            {
                Some((lower, value.clone()))
            } else {
                None
            }
        })
        .collect()
}

fn upload_request(headers_from: &RequestFile) -> RequestFile {
    RequestFile {
        label: "0-upload".to_owned(),
        method: "POST".to_owned(),
        url: FILES_URL.to_owned(),
        headers: files_api_headers(headers_from),
        body: None,
        multipart: Some(json!({
            "file": {
                "field": "file",
                "path": UPLOAD_FILENAME,
                "filename": UPLOAD_FILENAME,
                "content_type": "image/png",
            },
            "fields": [["expires_in_seconds", "3600"]],
        })),
        show: vec!["/id".to_owned(), "/expires_at".to_owned()],
    }
}

fn delete_request(file_id: &str, headers_from: &RequestFile) -> RequestFile {
    validate_file_id(file_id).expect("valid file id");
    RequestFile {
        label: "6-delete".to_owned(),
        method: "DELETE".to_owned(),
        url: format!("{FILES_URL}/{file_id}"),
        headers: files_api_headers(headers_from),
        body: None,
        multipart: None,
        show: Vec::new(),
    }
}

struct Chats {
    chat_a_1: Vec<Message>,
    chat_a_2: Vec<Message>,
    chat_b_1: Vec<Message>,
    chat_b_2: Vec<Message>,
    chat_b_3: Vec<Message>,
}

fn chats(run: u128, pic: &Picture) -> Chats {
    let q1 = first_question(run);
    let fixed_answer = FIXED_ANSWER.to_owned();
    let second_q = SECOND_QUESTION.to_owned();
    let third_q = THIRD_QUESTION.to_owned();

    let chat_a_1 = vec![
        message(Role::System, system_text_a(run)),
        picture_question(pic, q1.clone()),
    ];
    let mut chat_a_2 = chat_a_1.clone();
    chat_a_2.push(message(Role::Assistant, fixed_answer.clone()));
    chat_a_2.push(message(Role::User, second_q.clone()));

    let chat_b_1 = vec![
        message(Role::System, system_text_b(run)),
        picture_question(pic, q1),
    ];
    let mut chat_b_2 = chat_b_1.clone();
    chat_b_2.push(message(Role::Assistant, fixed_answer.clone()));
    chat_b_2.push(message(Role::User, second_q));
    let mut chat_b_3 = chat_b_2.clone();
    chat_b_3.push(message(Role::Assistant, fixed_answer));
    chat_b_3.push(message(Role::User, third_q));

    Chats {
        chat_a_1,
        chat_a_2,
        chat_b_1,
        chat_b_2,
        chat_b_3,
    }
}

/// The seven files in sequence order: `0-upload` through `6-delete`.
fn build_files(spec: &Spec, run: u128, file_id: &str) -> [RequestFile; 7] {
    let pic = picture();
    let chats = chats(run, pic);
    let inline_a1 = spec.render_inline("1-inline", run, 1, 1, &chats.chat_a_1, pic);
    let upload = upload_request(&inline_a1);
    let inline_a2 = spec.render_inline("2-by-id", run, 1, 2, &chats.chat_a_2, pic);
    let inline_b1 = spec.render_inline("3-by-id", run, 2, 1, &chats.chat_b_1, pic);
    let inline_b2 = spec.render_inline("4-by-id", run, 2, 2, &chats.chat_b_2, pic);
    let inline_b5 = spec.render_inline("5-inline", run, 2, 3, &chats.chat_b_3, pic);
    let by_id_a2 = by_id_request(&inline_a2, file_id, pic);
    let by_id_b1 = by_id_request(&inline_b1, file_id, pic);
    let by_id_b2 = by_id_request(&inline_b2, file_id, pic);
    let delete = delete_request(file_id, &inline_a1);
    [
        upload, inline_a1, by_id_a2, by_id_b1, by_id_b2, inline_b5, delete,
    ]
}

fn write_json_files(folder: &Path, files: &[RequestFile]) -> Result<Vec<PathBuf>, String> {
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

/// Writes `picture.png` always; with `spec.file_id` writes all seven JSON files, without it
/// writes only `0-upload.json`. Returns the JSON paths written (never deletes other files).
fn write_for_folder(folder: &Path, spec: &Spec) -> Result<Vec<PathBuf>, String> {
    std::fs::create_dir_all(folder).map_err(|e| format!("create {}: {e}", folder.display()))?;
    let pic = picture();
    let picture_path = folder.join(UPLOAD_FILENAME);
    std::fs::write(&picture_path, &pic.bytes)
        .map_err(|e| format!("write {}: {e}", picture_path.display()))?;
    let run = fresh_run();
    match spec.file_id.as_deref() {
        Some(file_id) => {
            validate_file_id(file_id)?;
            write_json_files(folder, &build_files(spec, run, file_id))
        }
        None => {
            let chats = chats(run, pic);
            let inline_a1 = spec.render_inline("1-inline", run, 1, 1, &chats.chat_a_1, pic);
            write_json_files(folder, &[upload_request(&inline_a1)])
        }
    }
}

fn header<'a>(file: &'a RequestFile, wanted: &str) -> Option<&'a str> {
    file.headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(wanted))
        .map(|(_, value)| value.as_str())
}

fn body_of(file: &RequestFile) -> Value {
    serde_json::from_str(file.body.as_deref().expect("chat file has a body")).unwrap()
}

/// Checks the host, header, signature, model and long-cache-marker rules that must hold
/// before `prepared-requests-probe` sends a chat request.
fn assert_chat_request_ready(file: &RequestFile, spec: &Spec) {
    assert_eq!(file.method, "POST", "{}", file.label);
    assert!(file.multipart.is_none(), "{}", file.label);
    assert!(file.show.is_empty(), "{}", file.label);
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
        Some(format!("claude-cli/{CLAUDE_CODE_VERSION} (external, cli)").as_str()),
        "{}",
        file.label
    );
    assert_eq!(header(file, "content-type"), Some("application/json"));

    let body_text = file.body.as_deref().unwrap();
    assert!(
        body_text.contains(&format!("cc_version={CLAUDE_CODE_VERSION}.")),
        "{}",
        file.label
    );
    assert!(!body_text.contains("cch=00000;"), "{} unsigned", file.label);
    assert_eq!(
        sign_body(body_text),
        body_text,
        "{} body is not signed over its exact bytes",
        file.label
    );

    let body = body_of(file);
    assert_eq!(body["model"], json!(spec.model), "{}", file.label);
    assert_eq!(body["stream"], json!(true), "{}", file.label);
    assert_eq!(body["max_tokens"], json!(2048), "{}", file.label);
    let tools = body["tools"].as_array().expect("tools array");
    assert_eq!(tools.len(), 1, "{} must offer exactly one tool", file.label);
    assert_eq!(tools[0]["name"], json!(TOOL_NAME));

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

fn long_system_text(body: &Value) -> &str {
    body["system"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|block| block["text"].as_str())
        .find(|text| text.len() >= SYSTEM_TEXT_MIN_BYTES)
        .expect("a system block holds the long prompt text")
}

/// System blocks after `system[0]` (the billing header block, whose `cch=` body signature
/// changes whenever the body changes).
fn system_after_billing(body: &Value) -> &[Value] {
    let system = body["system"].as_array().unwrap();
    &system[1..]
}

fn headers_except_per_request_ids(file: &RequestFile) -> Vec<&(String, String)> {
    file.headers
        .iter()
        .filter(|(name, _)| name != "x-client-request-id" && name != "x-claude-code-prompt-id")
        .collect()
}

/// Headers that are not per-HTTP-request (`x-client-request-id`) or per-prompt-turn
/// (`x-claude-code-prompt-id`) must match in production's exact order.
fn assert_headers_common(a: &RequestFile, b: &RequestFile) {
    assert_eq!(
        headers_except_per_request_ids(a),
        headers_except_per_request_ids(b),
        "headers other than client-request-id and prompt-id differ"
    );
    assert_ne!(
        header(a, "x-client-request-id"),
        header(b, "x-client-request-id"),
        "each rendered request gets its own client request id"
    );
}

/// Ordinary test that writes the files into `BROCA_WRITE_REQUESTS` (or a scratch directory
/// when unset). Never opens a socket and needs no credential.
#[test]
fn writes_the_picture_requests_for_the_probe() {
    let spec = Spec::from_env();
    let from_env = std::env::var_os("BROCA_WRITE_REQUESTS").is_some();
    let folder = std::env::var_os("BROCA_WRITE_REQUESTS")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            broca_test_support::scratch_root().join(format!("claude-picture-by-id-{}", fresh_run()))
        });

    let paths = write_for_folder(&folder, &spec).unwrap_or_else(|e| panic!("{e}"));
    let expected_json_count = if spec.file_id.is_some() { 7 } else { 1 };
    assert_eq!(paths.len(), expected_json_count);
    for path in &paths {
        assert!(path.exists(), "{}", path.display());
    }
    assert!(folder.join(UPLOAD_FILENAME).exists());
    assert_eq!(
        std::fs::read(folder.join(UPLOAD_FILENAME)).unwrap(),
        picture().bytes,
        "picture.png on disk is the exact picture bytes"
    );

    if from_env {
        match spec.file_id.as_deref() {
            Some(file_id) => println!(
                "wrote {} signed request files and picture.png to {} (model {}, file id {})",
                paths.len(),
                folder.display(),
                spec.model,
                file_id
            ),
            None => println!(
                "wrote 0-upload.json and picture.png ({} bytes) to {} (model {}); no file id given",
                picture().bytes.len(),
                folder.display(),
                spec.model
            ),
        }
    }
}

#[test]
fn picture_is_deterministic_varied_png_over_300_kb() {
    let pic = picture();
    assert_eq!(
        pic.bytes,
        make_picture_png(),
        "PNG bytes are not reproducible"
    );
    assert!(pic.bytes.starts_with(PNG_SIGNATURE));
    assert!(
        pic.bytes.len() >= PNG_MIN_BYTES,
        "{} bytes",
        pic.bytes.len()
    );
    // Anthropic's image limit is 10 MB of base64.
    assert!(pic.base64.len() < 10 * 1024 * 1024);
    assert_eq!(STANDARD.decode(&pic.base64).unwrap(), pic.bytes);
    assert_eq!(pic.reference.byte_size, pic.bytes.len() as u64);
    assert_eq!(
        pic.reference.width,
        Some(PNG_WIDTH),
        "PNG IHDR width must decode as 1200"
    );
    assert_eq!(pic.reference.height, Some(PNG_HEIGHT));

    // Decode the IDAT stream back: every scanline has filter byte 0 and full RGB pixels, and
    // pixels are not a flat fill.
    let mut idat = Vec::new();
    let mut at = PNG_SIGNATURE.len();
    while at < pic.bytes.len() {
        let len = u32::from_be_bytes(pic.bytes[at..at + 4].try_into().unwrap()) as usize;
        let kind = &pic.bytes[at + 4..at + 8];
        if kind == b"IDAT" {
            idat.extend_from_slice(&pic.bytes[at + 8..at + 8 + len]);
        }
        at += 12 + len;
    }
    let mut decoded = Vec::new();
    std::io::Read::read_to_end(&mut flate2::read::ZlibDecoder::new(&idat[..]), &mut decoded)
        .unwrap();
    assert_eq!(
        decoded.len(),
        PNG_HEIGHT as usize * (1 + PNG_WIDTH as usize * 3)
    );
    let stride = 1 + PNG_WIDTH as usize * 3;
    for row in decoded.chunks(stride) {
        assert_eq!(row[0], 0);
    }
    let first_pixel = &decoded[1..4];
    assert!(decoded[1..].chunks(3).any(|px| px != first_pixel));
}

#[test]
fn writes_only_upload_and_picture_without_id_and_everything_with_it() {
    let root =
        broca_test_support::scratch_root().join(format!("claude-picture-write-{}", fresh_run()));
    let spec = Spec {
        model: DEFAULT_MODEL.into(),
        account_uuid: None,
        file_id: None,
    };
    let first_dir = root.join("phase1");
    let paths = write_for_folder(&first_dir, &spec).unwrap();
    assert_eq!(paths.len(), 1);
    assert_eq!(
        paths[0].file_name().unwrap().to_str(),
        Some("0-upload.json")
    );
    let mut entries: Vec<String> = std::fs::read_dir(&first_dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_str().unwrap().to_owned())
        .collect();
    entries.sort();
    assert_eq!(entries, vec!["0-upload.json", "picture.png"]);

    // Phase 2 in the same folder adds the six remaining JSON files and keeps the picture.
    let file_id = "file_01TestPicture123";
    let phase2_spec = Spec {
        model: DEFAULT_MODEL.into(),
        account_uuid: None,
        file_id: Some(file_id.into()),
    };
    let paths2 = write_for_folder(&first_dir, &phase2_spec).unwrap();
    assert_eq!(paths2.len(), 7);
    let mut entries2: Vec<String> = std::fs::read_dir(&first_dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_str().unwrap().to_owned())
        .collect();
    entries2.sort();
    assert_eq!(
        entries2,
        vec![
            "0-upload.json",
            "1-inline.json",
            "2-by-id.json",
            "3-by-id.json",
            "4-by-id.json",
            "5-inline.json",
            "6-delete.json",
            "picture.png",
        ]
    );

    for path in &paths2 {
        let raw = std::fs::read_to_string(path).unwrap();
        let on_disk: RequestFile = serde_json::from_str(&raw).unwrap();
        let value: Value = serde_json::from_str(&raw).unwrap();
        match on_disk.label.as_str() {
            "0-upload" => {
                assert!(value.get("body").is_none(), "{raw}");
                assert!(value.get("multipart").is_some());
                assert_eq!(on_disk.show, vec!["/id", "/expires_at"]);
            }
            "6-delete" => {
                assert!(value.get("body").is_none(), "{raw}");
                assert!(value.get("multipart").is_none(), "{raw}");
            }
            _ => {
                assert!(value.get("body").is_some(), "{raw}");
                assert!(value.get("multipart").is_none(), "{raw}");
            }
        }
    }
    assert_eq!(
        std::fs::read(first_dir.join("picture.png")).unwrap(),
        picture().bytes,
        "picture.png bytes did not change between phases"
    );

    // A fresh empty phase-2 folder has the same set of files.
    let second_dir = root.join("phase2-fresh");
    write_for_folder(&second_dir, &phase2_spec).unwrap();
    let mut fresh_entries: Vec<String> = std::fs::read_dir(&second_dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_str().unwrap().to_owned())
        .collect();
    fresh_entries.sort();
    assert_eq!(entries2, fresh_entries);

    assert!(write_for_folder(
        &root.join("bad-id"),
        &Spec {
            model: DEFAULT_MODEL.into(),
            account_uuid: None,
            file_id: Some("file/bad?query".into()),
        }
    )
    .is_err());
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn upload_and_delete_have_production_sign_in_headers_that_fit_files_api() {
    let spec = Spec {
        model: DEFAULT_MODEL.into(),
        account_uuid: None,
        file_id: Some("file_01TestPicture123".into()),
    };
    let run = fresh_run();
    let files = build_files(&spec, run, "file_01TestPicture123");
    let upload = &files[0];
    let delete = &files[6];

    assert_eq!(upload.label, "0-upload");
    assert_eq!(upload.method, "POST");
    assert_eq!(upload.url, "https://api.anthropic.com/v1/files");
    assert!(upload.body.is_none());
    assert_eq!(
        upload.multipart,
        Some(json!({
            "file": {
                "field": "file",
                "path": "picture.png",
                "filename": "picture.png",
                "content_type": "image/png",
            },
            "fields": [["expires_in_seconds", "3600"]],
        }))
    );
    assert_eq!(upload.show, vec!["/id", "/expires_at"]);

    assert_eq!(delete.label, "6-delete");
    assert_eq!(delete.method, "DELETE");
    assert_eq!(
        delete.url,
        "https://api.anthropic.com/v1/files/file_01TestPicture123"
    );
    assert!(delete.body.is_none());
    assert!(delete.multipart.is_none());

    for file in [upload, delete] {
        let url = url::Url::parse(&file.url).unwrap();
        assert_eq!(url.scheme(), "https");
        assert_eq!(url.host_str(), Some("api.anthropic.com"));
        for (name, _) in &file.headers {
            let lower = name.to_ascii_lowercase();
            for refused in ["authorization", "x-api-key", "cookie", "content-type"] {
                assert_ne!(lower, refused, "{} must not carry {name}", file.label);
            }
        }
        assert_eq!(header(file, "accept"), Some("application/json"));
        assert_eq!(
            header(file, "user-agent"),
            Some(format!("claude-cli/{CLAUDE_CODE_VERSION} (external, cli)").as_str())
        );
        assert_eq!(header(file, "anthropic-beta"), Some(OAUTH_BETA));
        assert_eq!(
            header(file, "anthropic-version"),
            header(&files[1], "anthropic-version"),
            "anthropic-version matches production's chat requests"
        );
        assert_eq!(header(file, "x-app"), Some("cli"));
    }
}

#[test]
fn chats_change_only_picture_source_and_keep_cache_markers_after_the_picture() {
    let pic = picture();
    let spec = Spec {
        model: DEFAULT_MODEL.into(),
        account_uuid: None,
        file_id: Some("file_01TestPicture123".into()),
    };
    let run = fresh_run();
    let file_id = "file_01TestPicture123";
    let files = build_files(&spec, run, file_id);
    assert_eq!(
        files.iter().map(|f| f.label.as_str()).collect::<Vec<_>>(),
        ["0-upload", "1-inline", "2-by-id", "3-by-id", "4-by-id", "5-inline", "6-delete"]
    );
    for file in &files[1..6] {
        assert_chat_request_ready(file, &spec);
    }

    // Each by-id request is exactly its inline render with only `source` (and the `cch=` body
    // signature) changed, and its headers match what `endpoint` produces for the by-id bytes.
    let chats = chats(run, pic);
    let inline_expectations = [
        (1, 1, &chats.chat_a_1, "1-inline"),
        (1, 2, &chats.chat_a_2, "2-by-id"),
        (2, 1, &chats.chat_b_1, "3-by-id"),
        (2, 2, &chats.chat_b_2, "4-by-id"),
        (2, 3, &chats.chat_b_3, "5-inline"),
    ];
    for ((chat_id, ordinal, chat, label), file) in inline_expectations.iter().zip(&files[1..6]) {
        let inline = spec.render_inline(label, run, *chat_id, *ordinal, chat, pic);
        assert_headers_common(&inline, file);
        assert_eq!(
            header(&inline, "x-claude-code-prompt-id"),
            header(file, "x-claude-code-prompt-id"),
            "{label} keeps the same turn's prompt id in inline and by-id forms"
        );
        if file.label.ends_with("by-id") {
            let expected_by_id = by_id_request(&inline, file_id, pic);
            assert_eq!(file.body, expected_by_id.body, "{}", file.label);
            assert_eq!(file.url, inline.url);
            let by_id_text = file.body.as_deref().unwrap();
            // `endpoint` must choose the same headers for the by-id body (betas depend on the
            // body outside `messages`), except per-request `x-client-request-id`.
            let frozen = spec.frozen(spec.persona(run, *chat_id, *ordinal, chat));
            let endpoint_req = AnthropicMessages.endpoint(
                &frozen,
                &AuthHandle::None,
                by_id_text.as_bytes().to_vec(),
            );
            assert_eq!(endpoint_req.url, file.url);
            for (name, value) in &endpoint_req.headers {
                if name != "x-client-request-id" {
                    assert_eq!(header(file, name), Some(value.as_str()), "{name}");
                }
            }
        } else {
            assert_eq!(
                file.body, inline.body,
                "{label} is byte-identical to a fresh inline render"
            );
        }
    }

    let bodies: Vec<Value> = files[1..6].iter().map(body_of).collect();
    let b1_inline = &bodies[0]; // 1-inline
    let b2_by_id = &bodies[1]; // 2-by-id
    let b3_by_id = &bodies[2]; // 3-by-id
    let b4_by_id = &bodies[3]; // 4-by-id
    let b5_inline = &bodies[4]; // 5-inline

    let expected_file_source = json!({"type": "file", "file_id": file_id});
    let expected_base64_source = json!({
        "type": "base64",
        "media_type": "image/png",
        "data": pic.base64,
    });

    // Inline picture is block 0 of the first user message; text with the cache marker is
    // block 1 right after it. The picture block itself has no cache_control.
    for body in [b1_inline, b5_inline] {
        let content = body["messages"][0]["content"].as_array().unwrap();
        assert_eq!(content.len(), 2);
        assert_eq!(content[0]["type"], json!("image"));
        assert_eq!(content[0]["source"], expected_base64_source);
        assert!(content[0].get("cache_control").is_none());
        assert_eq!(content[1]["type"], json!("text"));
        assert_eq!(content[1]["text"], json!(first_question(run)));
        assert_eq!(content[1]["cache_control"], json!({"type": "ephemeral"}));
    }
    for body in [b2_by_id, b3_by_id, b4_by_id] {
        let content = body["messages"][0]["content"].as_array().unwrap();
        assert_eq!(content.len(), 2);
        assert_eq!(content[0]["type"], json!("image"));
        assert_eq!(content[0]["source"], expected_file_source);
        assert!(content[0].get("cache_control").is_none());
        assert_eq!(content[1]["text"], json!(first_question(run)));
        assert_eq!(content[1]["cache_control"], json!({"type": "ephemeral"}));
    }

    // Chat A: turn 1 inline -> turn 2 by id with fixed answer and second question. The first
    // user message is identical except for `source`, metadata and system are unchanged, and
    // session id is the same while prompt id is fresh.
    assert_eq!(b1_inline["messages"].as_array().unwrap().len(), 1);
    assert_eq!(b2_by_id["messages"].as_array().unwrap().len(), 3);
    assert_eq!(b2_by_id["messages"][1]["role"], json!("assistant"));
    assert_eq!(
        b2_by_id["messages"][1]["content"][0]["text"],
        json!(FIXED_ANSWER)
    );
    assert_eq!(
        b2_by_id["messages"][2]["content"][0]["text"],
        json!(SECOND_QUESTION)
    );
    assert_eq!(
        system_after_billing(b1_inline),
        system_after_billing(b2_by_id)
    );
    assert_eq!(b1_inline["metadata"], b2_by_id["metadata"]);
    assert_eq!(b1_inline["tools"], b2_by_id["tools"]);
    assert_eq!(b1_inline["model"], b2_by_id["model"]);
    assert_headers_common(&files[1], &files[2]);
    assert_ne!(
        header(&files[1], "x-claude-code-prompt-id"),
        header(&files[2], "x-claude-code-prompt-id")
    );
    assert_eq!(
        b1_inline["messages"][0]["content"][1], b2_by_id["messages"][0]["content"][1],
        "marked text block after the picture is unchanged in chat A turn 2"
    );

    // With no account id configured, `account_uuid` is left out of `metadata.user_id`.
    let user_id: Value = serde_json::from_str(b1_inline["metadata"]["user_id"].as_str().unwrap())
        .expect("metadata.user_id is a JSON string");
    assert!(user_id.get("account_uuid").is_none(), "{user_id}");

    // Chat B control: 3-by-id -> 4-by-id keeps `messages[0]` completely unchanged (source and
    // cache_control included), so chat B's marker on that message can be read.
    assert_eq!(b3_by_id["messages"][0], b4_by_id["messages"][0]);
    assert_eq!(
        system_after_billing(b3_by_id),
        system_after_billing(b4_by_id)
    );
    assert_eq!(b3_by_id["metadata"], b4_by_id["metadata"]);
    assert_headers_common(&files[3], &files[4]);
    assert_eq!(b4_by_id["messages"].as_array().unwrap().len(), 3);
    assert_eq!(
        b4_by_id["messages"][1]["content"][0]["text"],
        json!(FIXED_ANSWER)
    );
    assert_eq!(
        b4_by_id["messages"][2]["content"][0]["text"],
        json!(SECOND_QUESTION)
    );

    // Chat B third turn goes back to inline with the same picture bytes as 1-inline.
    assert_eq!(b5_inline["messages"].as_array().unwrap().len(), 5);
    assert_eq!(
        b5_inline["messages"][0]["content"][0]["source"],
        b1_inline["messages"][0]["content"][0]["source"],
        "5-inline carries the exact same base64 picture as 1-inline"
    );
    assert_eq!(
        b5_inline["messages"][3]["content"][0]["text"],
        json!(FIXED_ANSWER)
    );
    assert_eq!(
        b5_inline["messages"][4]["content"][0]["text"],
        json!(THIRD_QUESTION)
    );
    assert_eq!(
        system_after_billing(b5_inline),
        system_after_billing(b3_by_id)
    );
    assert_eq!(b5_inline["metadata"], b3_by_id["metadata"]);
    assert_headers_common(&files[4], &files[5]);

    // Chat B is a separate chat: own opening system text, own session id.
    assert_ne!(
        long_system_text(b1_inline).lines().next(),
        long_system_text(b3_by_id).lines().next()
    );
    assert_ne!(
        header(&files[1], "x-claude-code-session-id"),
        header(&files[3], "x-claude-code-session-id")
    );
    assert_ne!(b1_inline["metadata"], b3_by_id["metadata"]);

    // A different run salts both system texts and questions so an earlier run's cache cannot
    // be read.
    let next_files = build_files(&spec, run + 1, file_id);
    assert_ne!(body_of(&next_files[1])["system"], b1_inline["system"]);
    assert_ne!(
        body_of(&next_files[1])["messages"][0],
        b1_inline["messages"][0]
    );

    // Account UUID and a non-default model render into metadata and model as production does.
    let account_spec = Spec {
        model: "claude-opus-5-6-custom-test".into(),
        account_uuid: Some("11111111-2222-3333-4444-555555555555".into()),
        file_id: Some(file_id.into()),
    };
    let account_files = build_files(&account_spec, run, file_id);
    let account_body = body_of(&account_files[1]);
    assert_eq!(account_body["model"], json!("claude-opus-5-6-custom-test"));
    let account_user_id: Value =
        serde_json::from_str(account_body["metadata"]["user_id"].as_str().unwrap()).unwrap();
    assert_eq!(
        account_user_id["account_uuid"],
        json!("11111111-2222-3333-4444-555555555555")
    );
}
