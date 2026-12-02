use std::path::PathBuf;

use broca_provider::{media_profile::MediaQuirk, spec::WireFamilyId};

pub const USAGE: &str = "usage: media-limit-refusal-probe --family FAMILY --model MODEL --case count|bytes [--images N | --bytes N] [--credential NAME] [--handles FILE --out NEW_DIR | --dry-run]";

pub enum ProbeCase {
    Count(Option<u32>),
    Bytes(Option<u64>),
}

pub enum Mode {
    DryRun,
    Live { handles: PathBuf, out: PathBuf },
}

pub struct Args {
    pub route: Route,
    pub model: String,
    pub case: ProbeCase,
    pub mode: Mode,
}

pub struct Route {
    pub family: WireFamilyId,
    pub provider: &'static str,
    pub quirk: MediaQuirk,
    pub credential: &'static str,
    pub max_output_tokens: u32,
}

impl Route {
    pub fn parse(name: &str) -> Result<Self, &'static str> {
        use WireFamilyId as F;
        let (family, provider, quirk, credential) = match name {
            "anthropic_messages" => (
                F::AnthropicMessages,
                "anthropic",
                MediaQuirk::Anthropic,
                "oauth:anthropic",
            ),
            "openai_responses" => (
                F::OpenAiResponses,
                "openai",
                MediaQuirk::Openai,
                "apikey:openai",
            ),
            "openai_responses_chatgpt" => (
                F::OpenAiResponsesChatgpt,
                "openai",
                MediaQuirk::Openai,
                "chatgpt:openai",
            ),
            "gemini" => (F::Gemini, "google", MediaQuirk::Google, "apikey:google"),
            "openai_chat" => (F::OpenAiChat, "openai", MediaQuirk::Openai, "apikey:openai"),
            _ => return Err("unsupported --family"),
        };
        // Use the same low cap as production's cache-warming requests on both Responses endpoints.
        let max_output_tokens = match family {
            F::OpenAiResponses | F::OpenAiResponsesChatgpt => 16,
            _ => 1,
        };
        Ok(Self {
            family,
            provider,
            quirk,
            credential,
            max_output_tokens,
        })
    }
}

impl Args {
    pub fn parse(mut args: impl Iterator<Item = String>) -> Result<Self, &'static str> {
        let (mut route, mut model, mut case, mut images, mut bytes, mut handles, mut out) =
            (None, None, None, None, None, None, None);
        // The handle file's entry name when it isn't the family's default (a named login).
        let mut credential: Option<String> = None;
        let mut dry_run = false;
        while let Some(flag) = args.next() {
            if flag == "--dry-run" {
                dry_run = true;
                continue;
            }
            let value = args
                .next()
                .filter(|value| !value.is_empty() && !value.starts_with("--"))
                .ok_or(USAGE)?;
            match flag.as_str() {
                "--family" => route = Some(Route::parse(&value)?),
                "--model" => model = Some(value),
                "--case" => case = Some(value),
                "--images" => images = Some(value.parse().map_err(|_| "invalid --images")?),
                "--bytes" => bytes = Some(value.parse().map_err(|_| "invalid --bytes")?),
                "--handles" => handles = Some(PathBuf::from(value)),
                "--out" => out = Some(PathBuf::from(value)),
                "--credential" => credential = Some(value),
                _ => return Err(USAGE),
            }
        }
        let mut route = route.ok_or(USAGE)?;
        if let Some(credential) = credential {
            route.credential = Box::leak(credential.into_boxed_str());
        }
        let model = model.ok_or(USAGE)?;
        let model = match model.split_once('/') {
            Some((provider, label)) if provider == route.provider => label,
            Some(_) => return Err("catalog model provider does not match --family"),
            None => model.as_str(),
        };
        if model.is_empty()
            || model.len() > 200
            || !model
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_:.".contains(&b))
        {
            return Err("invalid --model label");
        }
        let case = match case.as_deref() {
            Some("count") if bytes.is_none() => ProbeCase::Count(images),
            Some("bytes") if images.is_none() => ProbeCase::Bytes(bytes),
            _ => return Err(USAGE),
        };
        let mode = if dry_run {
            Mode::DryRun
        } else {
            Mode::Live {
                handles: handles.ok_or(USAGE)?,
                out: out.ok_or(USAGE)?,
            }
        };
        Ok(Self {
            route,
            model: model.to_owned(),
            case,
            mode,
        })
    }
}
