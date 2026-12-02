use std::{collections::BTreeMap, io::Write, path::Path};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use broca_protocol::{NormalizedEvent, ProviderControl, StepId};
use broca_provider::wire::{FrozenRenderConfig, WireFamily};
use bytes::Bytes;
use reqwest::{header::HeaderMap, Response};
use serde::Serialize;

use crate::ImageStats;

#[derive(Serialize)]
#[serde(untagged)]
enum HeaderValue {
    Text(String),
    Encoded { base64: String },
}

#[derive(Serialize)]
struct Metadata {
    status: u16,
    headers: BTreeMap<String, Vec<HeaderValue>>,
    #[serde(flatten)]
    images: ImageStats,
    accepted: bool,
}

pub struct Observation {
    metadata: Metadata,
    error_body: Option<Bytes>,
}

pub fn prepare(out: &Path) -> Result<(), &'static str> {
    if let Some(parent) = out.parent().filter(|path| !path.as_os_str().is_empty()) {
        broca_owner_only::create_dir_all(parent)
            .map_err(|_| "output parent could not be created")?;
    }
    broca_owner_only::create_dir(out).map_err(|_| "--out must name a new writable directory")
}

pub async fn observe(
    response: Response,
    family: &dyn WireFamily,
    frozen: &FrozenRenderConfig,
    images: ImageStats,
) -> Result<Observation, &'static str> {
    let status = response.status();
    let headers = filtered_headers(response.headers());
    let body = response.bytes().await.map_err(|_| "response read failed")?;
    let accepted = if status.is_success() {
        let mut normalizer = family.normalizer(frozen, StepId(1));
        let events = normalizer
            .push(&body)
            .map_err(|_| "response stream could not be decoded")?;
        if events.iter().any(is_error) {
            false
        } else {
            !normalizer
                .finish()
                .map_err(|_| "response stream could not be decoded")?
                .iter()
                .any(is_error)
        }
    } else {
        false
    };
    Ok(Observation {
        metadata: Metadata {
            status: status.as_u16(),
            headers,
            images,
            accepted,
        },
        error_body: (!accepted).then_some(body),
    })
}

fn is_error(event: &NormalizedEvent) -> bool {
    matches!(
        event,
        NormalizedEvent::Control(ProviderControl::Error { .. })
    )
}

fn filtered_headers(headers: &HeaderMap) -> BTreeMap<String, Vec<HeaderValue>> {
    let mut filtered: BTreeMap<String, Vec<HeaderValue>> = BTreeMap::new();
    for (name, value) in headers {
        let name = name.as_str(); // HeaderMap normalizes names to ASCII lowercase.
        if matches!(name, "authorization" | "cookie" | "set-cookie")
            || name.contains("key")
            || name.contains("token")
        {
            continue;
        }
        let value = match value.to_str() {
            Ok(text) => HeaderValue::Text(text.to_owned()),
            Err(_) => HeaderValue::Encoded {
                base64: STANDARD.encode(value.as_bytes()),
            },
        };
        filtered.entry(name.to_owned()).or_default().push(value);
    }
    filtered
}

impl Observation {
    pub fn write(self, out: &Path) -> Result<(), &'static str> {
        if let Some(body) = self.error_body {
            write_new(&out.join("error-body.bin"), &body)?;
        }
        let metadata = serde_json::to_vec_pretty(&self.metadata)
            .map_err(|_| "response metadata could not be encoded")?;
        write_new(&out.join("response.json"), &metadata)
    }
}

fn write_new(path: &Path, contents: &[u8]) -> Result<(), &'static str> {
    broca_owner_only::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .and_then(|mut file| file.write_all(contents))
        .map_err(|_| "response capture could not be written")
}
