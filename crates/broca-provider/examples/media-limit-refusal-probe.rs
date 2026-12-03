//! Capture one oversized synthetic-image request's refusal for offline review.
//! Live use requires a Mac, BROCA_LIVE_TESTS=1 and `--handles`: a JSON file mapping each
//! credential name (such as `oauth:anthropic`) to a short-lived vault read handle, the same
//! file `media-live-check` reads. The `--credential` flag picks another entry in it.
//! Captures may contain provider-echoed data; inspect them locally before sharing.

#[path = "media-limit-refusal/args.rs"]
mod args;
#[path = "media-limit-refusal/capture.rs"]
mod capture;
#[path = "media-live/connection.rs"]
mod connection;
#[path = "media-limit-refusal/imagery.rs"]
mod imagery;
#[cfg(test)]
#[path = "media-limit-refusal/tests.rs"]
mod tests;

use std::{path::Path, time::Duration};

use args::{Args, Mode, ProbeCase, Route};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use broca_module_serve::{
    claude_code_identity, devtools, state_root::resolve_state_root, CredentialId,
};
use broca_protocol::{CallOptions, ContentBlock, MediaKind, MediaRef, Message, Role};
use broca_provider::{
    families::frozen_config_for_family,
    media_profile::select_media_profile,
    media_render::InlineMedia,
    policy::{ReasoningPolicy, TokenLimitField},
    registry::wire_family,
    spec::{InputModalities, WireFamilyId},
    transport::build_single_attempt_http_client,
    wire::{FrozenRenderConfig, WireFamily},
};
use serde::Serialize;
use sha2::{Digest, Sha256};

const NAME: &str = "media-limit-refusal-probe";

#[derive(Clone, Copy, Serialize)]
struct ImageStats {
    image_count: usize,
    encoded_image_bytes: u64,
}

fn frozen(route: &Route, model: &str) -> FrozenRenderConfig {
    let mut frozen = frozen_config_for_family(route.family, model);
    frozen.media = Some(select_media_profile(
        route.family,
        Some(route.quirk),
        model,
        InputModalities {
            image: Some(true),
            ..InputModalities::default()
        },
        None,
    ));
    frozen.max_output_tokens = route.max_output_tokens;
    frozen.caller_max_output_tokens = Some(route.max_output_tokens);
    match route.family {
        WireFamilyId::AnthropicMessages => {
            // Anthropic requires its thinking budget to fit within max_tokens.
            // This probe requests one output token, so don't request thinking.
            frozen.reasoning = ReasoningPolicy::None;
            frozen.cache = broca_module_serve::cache_routing::default_cache_policy(
                route.family,
                route.provider,
            );
        }
        WireFamilyId::OpenAiChat => {
            // This probe targets OpenAI itself, which takes `max_completion_tokens`, not the
            // `max_tokens` field the Chat family defaults to for other compatible providers.
            frozen.token_limit_field = TokenLimitField::MaxCompletionTokens;
        }
        _ => {}
    }
    frozen
}

fn render(
    family: &dyn WireFamily,
    frozen: &FrozenRenderConfig,
    case: ProbeCase,
) -> Result<(Vec<u8>, ImageStats), &'static str> {
    let profile = frozen
        .media
        .as_ref()
        .ok_or("media profile is unavailable")?;
    let images = match case {
        ProbeCase::Count(images) => imagery::count(profile, images)?,
        ProbeCase::Bytes(bytes) => imagery::bytes(profile, bytes)?,
    };
    let media: Vec<_> = images
        .into_iter()
        .map(|png| {
            (
                MediaRef {
                    kind: MediaKind::Image,
                    mime: "image/png".into(),
                    byte_size: png.len() as u64,
                    sha256: format!("{:x}", Sha256::digest(&png)),
                    width: Some(1),
                    height: Some(1),
                },
                STANDARD.encode(png),
            )
        })
        .collect();
    let payloads: Vec<_> = media
        .iter()
        .map(|(reference, base64)| InlineMedia {
            reference,
            base64,
            tool: false,
        })
        .collect();
    let mut prompt = Vec::new();
    if frozen.family_id == WireFamilyId::OpenAiResponsesChatgpt {
        // Codex requires top-level instructions even for a single user message.
        prompt.push(Message::new(
            Role::System,
            vec![text("Reply with one word.")],
        ));
    }
    let mut user = vec![text("Reply with the single word OK.")];
    user.extend(
        media
            .iter()
            .map(|(reference, _)| ContentBlock::Media(reference.clone())),
    );
    prompt.push(Message::new(Role::User, user));
    let options = CallOptions::new(prompt);

    // The prepared-request fitter would reject the deliberately excessive request before
    // transport. Call the same family emission hook it uses, without that preflight.
    let body = family.render_with_media(frozen, &options, &payloads);
    let stats = ImageStats {
        image_count: media.len(),
        encoded_image_bytes: payloads.iter().map(|image| image.base64.len() as u64).sum(),
    };
    Ok((body, stats))
}

fn text(value: &'static str) -> ContentBlock {
    ContentBlock::Text { text: value.into() }
}

async fn live(args: Args, out: &Path) -> Result<(), &'static str> {
    let identity = connection::identity(NAME)?;
    let credential =
        CredentialId::parse(args.route.credential).ok_or("named credential is invalid")?;
    let mut frozen = frozen(&args.route, &args.model);
    let family = wire_family(args.route.family).ok_or("wire family is unavailable")?;
    let secret =
        devtools::credential_with_metadata(&credential, &connection::subc_path(), &identity)
            .await
            .map_err(|_| "named credential read failed")?;
    if args.route.family == WireFamilyId::AnthropicMessages {
        let state = resolve_state_root().map_err(|_| "install identity is unavailable")?;
        let install_id = claude_code_identity::load_or_create_install_id(&state)
            .map_err(|_| "install identity is unavailable")?;
        frozen = connection::oauth_config(
            args.route.credential,
            &frozen,
            &identity,
            &install_id,
            secret.account_id.as_deref(),
        )?;
    }
    let auth = connection::auth(
        args.route.family,
        Some(args.route.credential),
        secret.token,
        NAME,
    )?;
    let (body, stats) = render(&*family, &frozen, args.case)?;
    let request = family.endpoint(&frozen, &auth, body);
    if !request.url.starts_with("https://") {
        return Err("live endpoint must use HTTPS");
    }
    capture::prepare(out)?;
    let client = build_single_attempt_http_client();
    let observation = tokio::time::timeout(Duration::from_secs(180), async {
        let response = connection::post(&client, request).await?;
        capture::observe(response, &*family, &frozen, stats).await
    })
    .await
    .map_err(|_| "request timed out")??;
    observation.write(out)
}

fn run() -> Result<(), &'static str> {
    let args = Args::parse(std::env::args().skip(1))?;
    match &args.mode {
        Mode::DryRun => {
            let config = frozen(&args.route, &args.model);
            let family = wire_family(args.route.family).ok_or("wire family is unavailable")?;
            let (_, stats) = render(&*family, &config, args.case)?;
            println!(
                "{}",
                serde_json::to_string(&stats)
                    .map_err(|_| "image statistics could not be encoded")?
            );
            Ok(())
        }
        Mode::Live { handles, out } => {
            if std::env::consts::OS != "macos"
                || std::env::var("BROCA_LIVE_TESTS").as_deref() != Ok("1")
            {
                return Err("live capture requires a Mac operator and BROCA_LIVE_TESTS=1");
            }
            // The dev-tools loader takes its path from the environment. Set the explicit
            // override before constructing the runtime, while the probe is single-threaded.
            std::env::set_var("BROCA_DEVTOOLS_HANDLES", handles);
            let out = out.clone();
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|_| "HTTP runtime could not be started")?
                .block_on(live(args, &out))
        }
    }
}

fn main() {
    broca_provider::tls::install_crypto_provider();
    if let Err(error) = run() {
        eprintln!("{NAME}: {error}");
        std::process::exit(1);
    }
}
