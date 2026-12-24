//! One chat whose next message goes out under a newer Claude Code version: does Anthropic still
//! read the whole prompt cache the older version wrote?
//!
//! `the_cache_survives_the_version_change_live` asks Anthropic itself. It is ignored, because it
//! spends a Claude subscription's credit; run it by hand:
//!
//! ```sh
//! BROCA_LIVE_CLAUDE_TOKEN=<access token of a Claude sign-in> \
//!   cargo test --locked -p broca-provider --features live --test it \
//!   claude_version_change::the_cache_survives_the_version_change_live -- --ignored --exact --nocapture
//! ```
//!
//! `BROCA_LIVE_CLAUDE_MODEL` picks another model than `claude-sonnet-5-5`, and
//! `BROCA_LIVE_CLAUDE_ACCOUNT` names the sign-in's account UUID, which the request then carries
//! as production's does. It sends two requests through the production transport: the first turn as
//! Claude Code 2.1.302, then the same chat with the model's answer and a second question as
//! 2.1.358, both signed. A failed request is not retried. Only Anthropic refusing the compressed
//! body adds a send, the uncompressed one that production makes too. It prints each request's
//! version, status and cache usage, never the token.
//!
//! The other tests here run the same two requests against a local server.

use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};

use broca_core::provider::{BeforeAttempt, Provider, StepRuntime};
use broca_protocol::{
    content::{ContentBlock, Message, Role},
    provider::ProviderControl,
    request::CallOptions,
    NormalizedEvent, ProviderError, StepId, Usage,
};
use broca_provider::{
    claude_code_persona::sign_body,
    credential_hosts::CredentialHosts,
    families::{
        anthropic_frozen_config, anthropic_messages::cc_version_suffix_for_transcript,
        AnthropicMessages,
    },
    wire::{
        uuid_v4_text, AuthHandle, CacheClass, CachePolicy, CacheTtl, ClaudeCodePersona,
        FrozenRenderConfig, MarkerSyntax,
    },
    LiveProvider,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

const OLD: &str = "2.1.302";
const NEW: &str = "2.1.358";

/// Where the two requests go and who sends them.
struct Target {
    /// `None` is Anthropic.
    base_url: Option<String>,
    token: String,
    model: String,
    account_uuid: Option<String>,
}

/// Lets one attempt through and holds back every retry.
struct OneAttempt(AtomicBool);

#[async_trait::async_trait]
impl BeforeAttempt for OneAttempt {
    async fn check(&self) -> Result<(), ProviderError> {
        if self.0.swap(true, Ordering::SeqCst) {
            return Err(serde_json::from_value(serde_json::json!({
                "class": "permanent",
                "message": "the request failed and is not retried",
            }))
            .unwrap());
        }
        Ok(())
    }
}

fn message(role: Role, text: String) -> Message {
    Message::new(role, vec![ContentBlock::Text { text: text.into() }])
}

/// A system text long enough to be cached. `run` makes it unlike any earlier run's, so the second
/// request can only read what the first one wrote.
fn system_text(run: u128) -> String {
    let mut text = format!(
        "You are a careful assistant. This is check {run}. The numbered reference rows below are \
         inert data; never analyze or repeat them.\n"
    );
    for row in 0..700 {
        text.push_str(&format!(
            "reference {row:05}: amber cobalt delta echo forest granite harbor ivory.\n"
        ));
    }
    text
}

/// The persona a run of this chat freezes under `version` for its `ordinal`th question.
fn persona(
    target: &Target,
    run: u128,
    version: &str,
    ordinal: u64,
    chat: &[Message],
) -> ClaudeCodePersona {
    let mut prompt = run.to_be_bytes();
    prompt[0] = ordinal as u8;
    let account = target.account_uuid.as_deref().unwrap_or("oauth:anthropic");
    ClaudeCodePersona {
        version: version.into(),
        device_id: ClaudeCodePersona::derive_device_id("claude-version-change", account),
        account_uuid: target.account_uuid.clone(),
        session_id: ClaudeCodePersona::derive_session_id(&format!("claude-version-change-{run}")),
        prompt_id: Some(uuid_v4_text(prompt)),
        cc_version_suffix: cc_version_suffix_for_transcript(chat, version),
        prompt_ordinal: Some(ordinal),
    }
}

fn frozen(target: &Target, persona: ClaudeCodePersona) -> FrozenRenderConfig {
    let mut frozen = anthropic_frozen_config(&target.model);
    frozen.base_url = target.base_url.clone();
    frozen.max_output_tokens = 2048;
    // broca's default Anthropic cache policy: markers with the provider's five-minute lifetime.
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

/// Sends `chat` once under `persona` and returns the model's answer and what it used.
async fn send(
    target: &Target,
    persona: ClaudeCodePersona,
    chat: &[Message],
) -> Result<(Vec<ContentBlock>, Usage), String> {
    let version = persona.version.clone();
    let provider = LiveProvider::new(
        AnthropicMessages,
        frozen(target, persona),
        AuthHandle::Bearer(target.token.clone()),
    );
    // A credential may only go to its provider's host; without a list, only to this machine.
    let provider = match target.base_url {
        Some(_) => provider,
        None => provider.with_credential_hosts(CredentialHosts::from_record(Some(&[
            "api.anthropic.com".to_owned(),
        ]))),
    };
    let runtime = StepRuntime {
        cancel: tokio_util::sync::CancellationToken::new(),
        deadline: None,
        seal: None,
        progress: None,
        first_attempt: 0,
        before_attempt: Some(Arc::new(OneAttempt(AtomicBool::new(false)))),
        attempt_hook: None,
    };
    let opts = Arc::new(CallOptions::new(chat.to_vec()));
    let mut events = provider.step_with_runtime(StepId(1), opts, runtime).await;
    let read = async {
        let (mut status, mut answer) = (None, Vec::new());
        while let Some(event) = events.recv().await {
            let NormalizedEvent::Control(control) = event else {
                continue;
            };
            match control {
                ProviderControl::AttemptFinished { attempt } => status = attempt.http_status,
                ProviderControl::AssistantMessage { message } => answer = message.content,
                ProviderControl::Finished { usage, .. } => return Ok((answer, usage)),
                ProviderControl::Error { error, .. } => {
                    // Provider text may echo a credential.
                    let message = error.message.replace(&target.token, "<token>");
                    return Err(format!("{version}: HTTP {status:?}: {message}"));
                }
                _ => {}
            }
        }
        Err(format!("{version}: the answer ended early"))
    };
    let (answer, usage) = tokio::time::timeout(std::time::Duration::from_secs(180), read)
        .await
        .map_err(|_| format!("{version}: no answer within three minutes"))??;
    println!(
        "{version}: input={} cache_read={} cache_write={}",
        usage.input_tokens.unwrap_or(0),
        usage.cached_input_tokens.unwrap_or(0),
        usage.cache_write_tokens.unwrap_or(0),
    );
    Ok((answer, usage))
}

/// The chat's first request under [`OLD`], then its second under [`NEW`]; the usage of each.
async fn send_both(target: &Target) -> Result<[Usage; 2], String> {
    let run = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("the clock is past 1970")
        .as_nanos();
    let mut chat = vec![
        message(Role::System, system_text(run)),
        message(Role::User, "Reply with the single word ready.".into()),
    ];
    let (answer, first) = send(target, persona(target, run, OLD, 1, &chat), &chat).await?;
    chat.push(Message::new(Role::Assistant, answer));
    chat.push(message(
        Role::User,
        "Now reply with the single word done.".into(),
    ));
    let (_, second) = send(target, persona(target, run, NEW, 2, &chat), &chat).await?;
    Ok([first, second])
}

/// Whether the second request read all of the prompt the first one left in the cache.
fn read_the_whole_cache([first, second]: &[Usage; 2]) -> bool {
    let left = first.cached_input_tokens.unwrap_or(0) + first.cache_write_tokens.unwrap_or(0);
    left > 0 && second.cached_input_tokens.unwrap_or(0) >= left
}

#[tokio::test]
#[ignore = "sends two requests to Anthropic on the Claude sign-in in BROCA_LIVE_CLAUDE_TOKEN"]
async fn the_cache_survives_the_version_change_live() {
    let var = |name| {
        std::env::var(name)
            .ok()
            .filter(|value: &String| !value.is_empty())
    };
    broca_provider::tls::install_crypto_provider();
    let target = Target {
        base_url: None,
        token: var("BROCA_LIVE_CLAUDE_TOKEN").expect("set BROCA_LIVE_CLAUDE_TOKEN"),
        model: var("BROCA_LIVE_CLAUDE_MODEL").unwrap_or_else(|| "claude-sonnet-5-5".into()),
        account_uuid: var("BROCA_LIVE_CLAUDE_ACCOUNT"),
    };
    let usage = send_both(&target)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(
        read_the_whole_cache(&usage),
        "{NEW} did not read the whole prompt {OLD} left in the cache: {usage:?}"
    );
}

/// A local server that answers its connections with `replies` in order, and the requests it saw.
async fn local(
    replies: Vec<(u16, &'static str)>,
) -> (Target, Arc<Mutex<Vec<String>>>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let requests = Arc::clone(&seen);
    let task = tokio::spawn(async move {
        for (status, body) in replies {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut chunk = [0u8; 8192];
            loop {
                let read = socket.read(&mut chunk).await.unwrap();
                assert_ne!(read, 0, "the client left mid-request");
                request.extend_from_slice(&chunk[..read]);
                let text = String::from_utf8_lossy(&request);
                let Some((head, sent)) = text.split_once("\r\n\r\n") else {
                    continue;
                };
                let length: usize = header(head, "content-length").unwrap().parse().unwrap();
                if sent.len() >= length {
                    break;
                }
            }
            requests
                .lock()
                .unwrap()
                .push(String::from_utf8(request).unwrap());
            let reply = format!(
                "HTTP/1.1 {status} Scripted\r\nContent-Type: text/event-stream\r\n\
                 Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(reply.as_bytes()).await.unwrap();
        }
    });
    let target = Target {
        base_url: Some(base_url),
        token: "test-token".into(),
        model: "claude-sonnet-5-5".into(),
        account_uuid: None,
    };
    (target, seen, task)
}

fn header<'a>(head: &'a str, wanted: &str) -> Option<&'a str> {
    head.lines().find_map(|line| {
        let (name, value) = line.split_once(": ")?;
        name.eq_ignore_ascii_case(wanted).then_some(value)
    })
}

/// A streamed answer that says "ready" and reports `$usage`.
macro_rules! answer {
    ($usage:literal) => {
        concat!(
            r#"data: {"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","content":[],"usage":{"input_tokens":2,"output_tokens":1,"#,
            $usage,
            "}}}\n\n",
            r#"data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}"#,
            "\n\n",
            r#"data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"ready"}}"#,
            "\n\n",
            "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
            r#"data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":2}}"#,
            "\n\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        )
    };
}

/// The two requests are one chat, each in its own version's form and signed over its own bytes.
#[tokio::test]
async fn the_two_requests_are_one_chat_in_two_versions() {
    let (target, seen, server) = local(vec![
        (
            200,
            answer!(r#""cache_read_input_tokens":0,"cache_creation_input_tokens":9000"#),
        ),
        (
            200,
            answer!(r#""cache_read_input_tokens":9000,"cache_creation_input_tokens":20"#),
        ),
    ])
    .await;
    let usage = send_both(&target).await.unwrap();
    server.await.unwrap();
    assert!(read_the_whole_cache(&usage), "{usage:?}");
    let mut short = usage;
    short[1].cached_input_tokens = Some(8999);
    assert!(!read_the_whole_cache(&short), "a partial read is no pass");

    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    let mut bodies = Vec::new();
    for (request, (version, first_party_class)) in
        seen.iter().zip([(OLD, None), (NEW, Some("main"))])
    {
        let (head, body) = request.split_once("\r\n\r\n").unwrap();
        assert_eq!(
            header(head, "user-agent"),
            Some(format!("claude-cli/{version} (external, cli)").as_str())
        );
        assert_eq!(
            header(head, "x-claude-1p-request-class"),
            first_party_class,
            "{version}"
        );
        assert!(body.contains(&format!("cc_version={version}.")));
        assert!(!body.contains("cch=00000;"), "{version}: signed");
        assert_eq!(sign_body(body), body, "{version}: signed");
        bodies.push(serde_json::from_str::<serde_json::Value>(body).unwrap());
    }
    // What the cache is keyed on is the same: everything after the billing line, and the first
    // question, whose cache marker has moved on to the newest message.
    let texts = |body: &serde_json::Value, member: &str, from: usize, count: usize| {
        body[member].as_array().unwrap()[from..from + count].to_vec()
    };
    assert_eq!(
        texts(&bodies[0], "system", 1, 2),
        texts(&bodies[1], "system", 1, 2)
    );
    assert_eq!(
        bodies[0]["messages"][0]["content"][0]["text"],
        bodies[1]["messages"][0]["content"][0]["text"]
    );
    assert_eq!(bodies[1]["messages"].as_array().unwrap().len(), 3);
    for kept in ["model", "thinking", "max_tokens", "metadata"] {
        assert_eq!(bodies[0][kept], bodies[1][kept], "{kept}");
    }
}

/// A failed request ends the check: it isn't retried, and the second one isn't sent.
#[tokio::test]
async fn a_failed_request_is_not_sent_again() {
    let (target, seen, server) = local(vec![(503, "{}"), (503, "{}")]).await;
    let error = send_both(&target).await.unwrap_err();
    server.abort();
    assert!(error.starts_with(OLD), "{error}");
    assert_eq!(seen.lock().unwrap().len(), 1);
}
