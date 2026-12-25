//! Send already-prepared HTTP requests one after another to one fixed host, with a credential
//! read from broca's vault, and record token usage without recording what the model said.
//!
//! Each request file is JSON of the form:
//!
//! ```json
//! {"label":"1-old","method":"POST","url":"https://api.anthropic.com/v1/messages?beta=true",
//!  "headers":[["content-type","application/json"]],"body":"{\"exact\":\"text\"}"}
//! ```
//!
//! The `body` string's UTF-8 bytes go out exactly as written, so a body signed over its bytes
//! stays valid. In place of `body`, a request file may instead carry `multipart`:
//!
//! ```json
//! {"label":"0-upload","method":"POST","url":"https://api.anthropic.com/v1/files",
//!  "headers":[["anthropic-version","2023-06-01"]],
//!  "multipart":{"file":{"field":"file","path":"picture.png","filename":"picture.png","content_type":"image/png"},
//!               "fields":[["expires_in_seconds","3600"]]},
//!  "show":["/id","/expires_at"]}
//! ```
//!
//! The tool builds the `multipart/form-data` body and its `content-type` header (with a
//! boundary that does not occur in any part) itself: `fields` are written first in listed
//! order, then the file part read from `path` (relative to the request file's folder, or an
//! absolute path). A `multipart` request must not list `content-type` in `headers`. Exactly
//! one of `body` and `multipart` must be present, except on `GET` and `DELETE`, which may
//! omit both (and send no body).
//!
//! `"show"` lists JSON pointers (each starting with `/`) into a JSON answer. Their scalar
//! values — strings, numbers and booleans of at most 200 characters — are recorded in the
//! result line's `shown` object keyed by pointer (`{"shown":{"/id":"file_..."}}`). Pointers
//! that are missing or point to anything else (null, arrays, objects, longer strings) are
//! left out. Without `"show"`, `shown` is omitted from the result line and nothing beyond
//! what is described below is recorded from an answer.
//!
//! The file's `headers` are attached in their listed order. The file must not carry
//! `authorization`, `x-api-key` or `cookie` (case-insensitively): the tool adds the
//! credential header itself (`x-api-key: <token>` for an `apikey:...` credential at
//! `api.anthropic.com`, `authorization: Bearer <token>` for every other one). A request URL must
//! use `https` and name exactly `--host`. `{account_id}` in its path stands for the account id that
//! the vault keeps with the credential, as Cloudflare's URLs need it.
//!
//! RUN.
//!   cargo run --locked -p broca-module-serve --example prepared-requests-probe -- \
//!     --credential oauth:anthropic:some-account --host api.anthropic.com --out results.jsonl \
//!     1-old.json 2-new.json 3-old.json 4-old.json
//!
//! `--dry-run` parses and validates `--credential`, `--host` and every request file (for
//! `multipart` also checking that the file is there, and naming its size in the printed
//! summary) and checks that the dev-tools handle file holds the credential's handle, then
//! prints a summary and exits. It contacts neither the subc socket nor vault nor any request
//! host, opens no network connection, and does not create `--out`.
//!
//! Sending has no retries, follows no redirects, gives each request two minutes in total
//! (connect, send and full response body), and stops at the first failure: a non-2xx HTTP
//! status, a transport error or a timeout. The failing request's line is still written and
//! printed, and the process exits non-zero.
//!
//! Each sent request appends one JSON line to `--out` and prints the same line:
//! `label`, `status` (HTTP status or null), `request_id` (the `request-id` or `x-request-id`
//! response header), `seconds` (elapsed wall time), and `usage`. For Anthropic's event stream,
//! `usage` holds `input_tokens`, `cache_read_input_tokens`, `cache_creation_input_tokens` and
//! `output_tokens`, merged across `message_start` and `message_delta` so the final output count
//! wins. For any other answer, `usage` is the answer's `usage` object as it came. On a non-2xx
//! status, `error` holds the first 600 characters of the response body; on a transport failure
//! or timeout it holds the failure description. When `"show"` was given and an HTTP body was
//! read, `shown` holds the requested scalar values. Apart from `shown` values and the error
//! preview, model text is never recorded.
//!
//! CREDENTIAL. The handle comes from `load_devtools_handle` (the dev-tools handle file, never
//! the daemon's handle file) and the token from `VaultClient::get` over subc, without forcing a
//! token refresh. Neither the token nor the handle is ever printed or written: every string
//! that reaches `--out`, stdout, or an error message is scrubbed of both, and every result line
//! is checked again before it is written.

use std::{
    io::{self, Read, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use broca_module_serve::{vault_config::load_devtools_handle, AuthMethod, CredentialId};
use broca_protocol::BindIdentity;
use clap::Parser;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Total wall-time budget for one request, including reading its whole response body.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);

/// Headers a request file may not carry: the tool alone supplies credentials.
const REFUSED_HEADERS: [&str; 3] = ["authorization", "x-api-key", "cookie"];

const REDACTED: &str = "<REDACTED>";

/// Longest string a `"show"` pointer may record, in characters.
const MAX_SHOWN_CHARS: usize = 200;

#[derive(Parser)]
#[command(about = "Send prepared requests to one host with a vault credential and record usage")]
struct Args {
    /// Credential id in the dev-tools handle file, e.g. oauth:anthropic:some-account.
    #[arg(long)]
    credential: String,
    /// The only host a request URL may name, without scheme, port or path.
    #[arg(long)]
    host: String,
    /// File that receives one JSON line per request on a live run (created or truncated).
    #[arg(long)]
    out: PathBuf,
    /// Check every input and the dev-tools handle, and open no connection.
    #[arg(long)]
    dry_run: bool,
    /// subc connection file (default: $SUBC_SOCKET or ~/.local/share/cortexkit/run/subc-connection.json).
    #[arg(long)]
    subc: Option<PathBuf>,
    /// Credentials module id on subc.
    #[arg(long, default_value = "claustrum")]
    credentials_module: String,
    /// Request JSON files, sent one after another in the order given.
    #[arg(required = true, num_args = 1..)]
    requests: Vec<PathBuf>,
}

/// One request file, before validation. `headers` is a list of `[name, value]` pairs so order
/// and repeated names survive JSON parsing.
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
    multipart: Option<MultipartSpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    show: Vec<String>,
}

/// A `multipart/form-data` body to build: `fields` first in listed order, then the one file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MultipartSpec {
    file: MultipartFileSpec,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    fields: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MultipartFileSpec {
    field: String,
    /// File path relative to the request file's folder (an absolute path is also accepted).
    path: String,
    filename: String,
    content_type: String,
}

/// A validated request. `body` holds exact bytes (untouched `body` text or built multipart).
#[derive(Debug)]
struct PreparedRequest {
    label: String,
    method: reqwest::Method,
    url: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    /// Set for `multipart` bodies; the tool's own `content-type` header.
    content_type: Option<String>,
    /// Multipart file path and byte size, kept so `--dry-run` can report them.
    multipart_file: Option<(PathBuf, u64)>,
    show: Vec<String>,
}

/// Validates `--host` as one bare host name (no scheme, port, path or credentials) and
/// lowercases it for comparison against URL host names.
fn validate_host_arg(raw: &str) -> Result<String, String> {
    let host = raw.trim();
    if host.is_empty()
        || host.contains(['/', ':', '@', '?', '#'])
        || host.chars().any(char::is_whitespace)
        || host.chars().any(char::is_control)
    {
        return Err(format!(
            "--host must be one bare host name such as api.anthropic.com, got '{raw}'"
        ));
    }
    Ok(host.to_ascii_lowercase())
}

/// Validates one parsed request file against `allowed_host` (already lowercased by
/// `validate_host_arg`) and resolves a `multipart` file against `request_dir` (the request
/// file's folder). Reads a `multipart` file so a missing or unreadable file fails here; opens
/// no connection.
fn prepare_request(
    spec: RequestFile,
    allowed_host: &str,
    request_dir: &Path,
) -> Result<PreparedRequest, String> {
    let url = url::Url::parse(&spec.url)
        .map_err(|e| format!("request '{}': invalid url: {e}", spec.label))?;
    if url.scheme() != "https" {
        return Err(format!(
            "request '{}': url must use https, got '{}'",
            spec.label,
            url.scheme()
        ));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(format!(
            "request '{}': url must not carry user info",
            spec.label
        ));
    }
    let url_host = url.host_str().unwrap_or_default().to_ascii_lowercase();
    if url_host != allowed_host {
        return Err(format!(
            "request '{}': url host '{url_host}' is not --host '{allowed_host}'",
            spec.label
        ));
    }
    let method = reqwest::Method::from_bytes(spec.method.as_bytes()).map_err(|_| {
        format!(
            "request '{}': invalid HTTP method '{}'",
            spec.label, spec.method
        )
    })?;
    let is_multipart = spec.multipart.is_some();
    for (name, value) in &spec.headers {
        let lower = name.to_ascii_lowercase();
        if REFUSED_HEADERS.contains(&lower.as_str()) {
            return Err(format!(
                "request '{}': header '{name}' is refused; the tool supplies credentials itself",
                spec.label
            ));
        }
        if lower == "content-type" && is_multipart {
            return Err(format!(
                "request '{}': header '{name}' is refused with multipart; the tool sets multipart/form-data itself",
                spec.label
            ));
        }
        reqwest::header::HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| format!("request '{}': invalid header name '{name}'", spec.label))?;
        reqwest::header::HeaderValue::from_str(value).map_err(|_| {
            format!(
                "request '{}': invalid value for header '{name}'",
                spec.label
            )
        })?;
    }
    for pointer in &spec.show {
        if !pointer.starts_with('/') {
            return Err(format!(
                "request '{}': show pointer '{pointer}' must be a JSON pointer starting with '/'",
                spec.label
            ));
        }
    }
    let (body, content_type, multipart_file) = match (spec.body, spec.multipart) {
        (Some(_), Some(_)) => {
            return Err(format!(
                "request '{}': body and multipart cannot both be given; give exactly one",
                spec.label
            ));
        }
        (None, None) => {
            if method != reqwest::Method::GET && method != reqwest::Method::DELETE {
                return Err(format!(
                    "request '{}': {method} needs exactly one of body or multipart (only GET and DELETE may omit both)",
                    spec.label
                ));
            }
            (Vec::new(), None, None)
        }
        (Some(text), None) => (text.into_bytes(), None, None),
        (None, Some(multipart)) => {
            let (file_path, file_bytes) =
                read_multipart_file(&spec.label, &multipart, request_dir)?;
            let file_size = file_bytes.len() as u64;
            let (body, content_type) = build_multipart(&multipart, &file_bytes);
            (body, Some(content_type), Some((file_path, file_size)))
        }
    };
    Ok(PreparedRequest {
        label: spec.label,
        method,
        url: spec.url,
        headers: spec.headers,
        body,
        content_type,
        multipart_file,
        show: spec.show,
    })
}

/// Refuses text that would break out of a `Content-Disposition` quoted string.
fn check_disposition_value(label: &str, what: &str, value: &str) -> Result<(), String> {
    if value.is_empty()
        || value
            .chars()
            .any(|c| c == '"' || c == '\\' || c.is_control())
    {
        return Err(format!(
            "request '{label}': multipart {what} {value:?} must be non-empty text without quotes, backslashes or control characters"
        ));
    }
    Ok(())
}

fn read_multipart_file(
    label: &str,
    multipart: &MultipartSpec,
    request_dir: &Path,
) -> Result<(PathBuf, Vec<u8>), String> {
    if multipart.file.path.is_empty() {
        return Err(format!(
            "request '{label}': multipart file path must not be empty"
        ));
    }
    check_disposition_value(label, "file.field", &multipart.file.field)?;
    check_disposition_value(label, "file.filename", &multipart.file.filename)?;
    if multipart.file.content_type.is_empty()
        || multipart.file.content_type.chars().any(char::is_control)
        || reqwest::header::HeaderValue::from_str(&multipart.file.content_type).is_err()
    {
        return Err(format!(
            "request '{label}': invalid multipart file.content_type {:?}",
            multipart.file.content_type
        ));
    }
    for (name, _) in &multipart.fields {
        check_disposition_value(label, "fields name", name)?;
    }

    let file_path = request_dir.join(&multipart.file.path);
    let metadata = std::fs::metadata(&file_path).map_err(|e| {
        format!(
            "request '{label}': multipart file {} is not readable: {e}",
            file_path.display()
        )
    })?;
    if !metadata.is_file() {
        return Err(format!(
            "request '{label}': multipart file {} is not a regular file",
            file_path.display()
        ));
    }
    let bytes = std::fs::read(&file_path).map_err(|e| {
        format!(
            "request '{label}': read multipart file {}: {e}",
            file_path.display()
        )
    })?;
    Ok((file_path, bytes))
}

/// Picks a boundary that occurs in none of the parts, so no part can look like the end of
/// another part.
fn multipart_boundary(multipart: &MultipartSpec, file_bytes: &[u8]) -> String {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    loop {
        let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let candidate = format!("broca-probe-boundary-{:x}-{n:x}", std::process::id());
        let needle = candidate.as_bytes();
        let in_file = file_bytes.windows(needle.len()).any(|w| w == needle);
        let in_parts = multipart
            .fields
            .iter()
            .any(|(k, v)| k.contains(&candidate) || v.contains(&candidate))
            || multipart.file.field.contains(&candidate)
            || multipart.file.filename.contains(&candidate);
        if !in_file && !in_parts {
            return candidate;
        }
    }
}

fn build_multipart(multipart: &MultipartSpec, file_bytes: &[u8]) -> (Vec<u8>, String) {
    let boundary = multipart_boundary(multipart, file_bytes);
    let mut body = Vec::new();
    for (name, value) in &multipart.fields {
        body.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n"
            )
            .as_bytes(),
        );
    }
    body.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"{}\"; filename=\"{}\"\r\nContent-Type: {}\r\n\r\n",
            multipart.file.field, multipart.file.filename, multipart.file.content_type
        )
        .as_bytes(),
    );
    body.extend_from_slice(file_bytes);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    (body, format!("multipart/form-data; boundary={boundary}"))
}

/// The values named by `pointers` from a JSON answer, keeping only strings, numbers and
/// booleans of at most `MAX_SHOWN_CHARS` characters. Strings are scrubbed of known secrets.
fn extract_shown(
    bytes: &[u8],
    pointers: &[String],
    secrets: &Secrets,
) -> Option<Map<String, Value>> {
    if pointers.is_empty() {
        return None;
    }
    let parsed = serde_json::from_slice::<Value>(bytes).ok();
    let mut shown = Map::new();
    for pointer in pointers {
        let Some(found) = parsed.as_ref().and_then(|value| value.pointer(pointer)) else {
            continue;
        };
        let kept = match found {
            Value::String(text) if text.chars().count() <= MAX_SHOWN_CHARS => {
                let scrubbed = secrets.scrub(text);
                if scrubbed.chars().count() > MAX_SHOWN_CHARS {
                    continue;
                }
                Value::String(scrubbed)
            }
            Value::Number(number) => Value::Number(number.clone()),
            Value::Bool(flag) => Value::Bool(*flag),
            _ => continue,
        };
        shown.insert(pointer.clone(), kept);
    }
    Some(shown)
}

/// Every secret the run has learned so far, shared so error messages and late failures are
/// scrubbed too. Replaced longest-first so a token inside a longer secret is not half-covered.
#[derive(Clone, Default)]
struct Secrets {
    values: Arc<Mutex<Vec<String>>>,
}

impl Secrets {
    fn add(&self, value: &str) {
        if value.is_empty() {
            return;
        }
        let mut values = self.values.lock().unwrap_or_else(|e| e.into_inner());
        if !values.iter().any(|known| known == value) {
            values.push(value.to_owned());
            values.sort_by_key(|v| std::cmp::Reverse(v.len()));
        }
    }

    fn scrub(&self, text: &str) -> String {
        let values = self.values.lock().unwrap_or_else(|e| e.into_inner());
        let mut out = text.to_owned();
        for secret in values.iter() {
            if out.contains(secret.as_str()) {
                out = out.replace(secret.as_str(), REDACTED);
            }
        }
        out
    }

    fn leaks(&self, text: &str) -> bool {
        let values = self.values.lock().unwrap_or_else(|e| e.into_inner());
        values.iter().any(|secret| text.contains(secret.as_str()))
    }
}

#[derive(Serialize)]
struct OutcomeLine {
    label: String,
    status: Option<u16>,
    request_id: Option<String>,
    seconds: f64,
    usage: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    shown: Option<Map<String, Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

enum Exchange {
    Http {
        status: u16,
        request_id: Option<String>,
        body: Result<Vec<u8>, String>,
    },
    Failed(String),
}

struct Sender {
    client: reqwest::Client,
    auth_name: reqwest::header::HeaderName,
    auth_value: reqwest::header::HeaderValue,
    timeout: Duration,
    secrets: Secrets,
}

impl Sender {
    fn new(
        auth_name: &str,
        auth_value: &str,
        timeout: Duration,
        secrets: Secrets,
    ) -> Result<Self, String> {
        let mut header_value = reqwest::header::HeaderValue::from_str(auth_value)
            .map_err(|_| "credential does not form a valid HTTP header value".to_owned())?;
        header_value.set_sensitive(true);
        let auth_name = reqwest::header::HeaderName::from_bytes(auth_name.as_bytes())
            .map_err(|_| format!("invalid auth header name '{auth_name}'"))?;
        // This pool never retries and never follows a redirect, and sends no Accept-Encoding
        // header of its own, so request bytes and headers stay as prepared.
        let client = broca_provider::transport::build_single_attempt_http_client()
            .without_response_decoding()
            .clone();
        Ok(Self {
            client,
            auth_name,
            auth_value: header_value,
            timeout,
            secrets,
        })
    }

    async fn execute_one(&self, request: &PreparedRequest) -> (String, bool) {
        let started = Instant::now();
        let mut builder = self
            .client
            .request(request.method.clone(), request.url.as_str())
            .timeout(self.timeout);
        for (name, value) in &request.headers {
            builder = builder.header(name.as_str(), value.as_str());
        }
        if let Some(content_type) = &request.content_type {
            builder = builder.header(reqwest::header::CONTENT_TYPE, content_type.as_str());
        }
        builder = builder.header(self.auth_name.clone(), self.auth_value.clone());
        let timeout = self.timeout;
        let body_bytes = request.body.clone();
        let omit_empty_body = body_bytes.is_empty()
            && request.content_type.is_none()
            && (request.method == reqwest::Method::GET
                || request.method == reqwest::Method::DELETE);

        let exchange = tokio::time::timeout(timeout, async move {
            let builder = if omit_empty_body {
                builder
            } else {
                builder.body(body_bytes)
            };
            let response = match builder.send().await {
                Ok(response) => response,
                Err(e) => {
                    if e.is_timeout() {
                        return Exchange::Failed(format!(
                            "no complete answer within {timeout:?} (timed out)"
                        ));
                    }
                    return Exchange::Failed(error_detail("send failed", e));
                }
            };
            let status = response.status().as_u16();
            let headers = response.headers();
            let request_id =
                header_text(headers, "request-id").or_else(|| header_text(headers, "x-request-id"));
            let content_encoding = header_text(headers, "content-encoding");
            match response.bytes().await {
                Ok(bytes) => {
                    let body = decode_body(bytes.to_vec(), content_encoding.as_deref());
                    Exchange::Http {
                        status,
                        request_id,
                        body,
                    }
                }
                Err(e) => Exchange::Http {
                    status,
                    request_id,
                    body: Err(error_detail("read response body failed", e)),
                },
            }
        })
        .await
        .unwrap_or_else(|_| {
            Exchange::Failed(format!("no complete answer within {timeout:?} (timed out)"))
        });

        let seconds = (started.elapsed().as_millis() as f64) / 1000.0;
        let (status, request_id, usage, shown, error, success) = match exchange {
            Exchange::Http {
                status,
                request_id,
                body: Ok(bytes),
            } => {
                let success = (200..300).contains(&status);
                let usage = extract_usage(&bytes);
                let shown = extract_shown(&bytes, &request.show, &self.secrets);
                let error = if success {
                    None
                } else {
                    // Scrub before cutting so the preview is at most 600 characters and still
                    // cannot contain a secret.
                    let text = String::from_utf8_lossy(&bytes);
                    Some(self.secrets.scrub(&text).chars().take(600).collect())
                };
                (Some(status), request_id, usage, shown, error, success)
            }
            Exchange::Http {
                status,
                request_id,
                body: Err(message),
            } => (
                Some(status),
                request_id,
                Value::Null,
                None,
                Some(self.secrets.scrub(&message)),
                false,
            ),
            Exchange::Failed(message) => (
                None,
                None,
                Value::Null,
                None,
                Some(self.secrets.scrub(&message)),
                false,
            ),
        };

        let record = OutcomeLine {
            label: self.secrets.scrub(&request.label),
            status,
            request_id: request_id.map(|id| self.secrets.scrub(&id)),
            seconds,
            usage,
            shown,
            error,
        };
        let line = serde_json::to_string(&record).expect("outcome record serializes");
        (self.secrets.scrub(&line), success)
    }

    /// Sends `requests` in order and writes each result line to `out` and `print` (flushed per
    /// request). Stops and returns `Err` on the first failed request.
    async fn run_sequence(
        &self,
        requests: &[PreparedRequest],
        out: &mut dyn Write,
        print: &mut dyn Write,
    ) -> Result<usize, String> {
        for (index, request) in requests.iter().enumerate() {
            let (line, success) = self.execute_one(request).await;
            if self.secrets.leaks(&line) {
                return Err("withheld a result line that still contained a secret".to_owned());
            }
            writeln!(out, "{line}")
                .and_then(|()| out.flush())
                .map_err(|e| format!("write result line {}: {e}", index + 1))?;
            writeln!(print, "{line}")
                .and_then(|()| print.flush())
                .map_err(|e| format!("print result line {}: {e}", index + 1))?;
            if !success {
                return Err(self.secrets.scrub(&format!(
                    "request '{}' failed (position {} of {}); stopped at the first failure",
                    request.label,
                    index + 1,
                    requests.len()
                )));
            }
        }
        Ok(requests.len())
    }
}

/// `reqwest::Error`'s own Display omits its cause chain, so walk `source()` explicitly with
/// the URL (and any user info in it) stripped.
fn error_detail(prefix: &str, error: reqwest::Error) -> String {
    let cleaned = error.without_url();
    let mut text = format!("{prefix}: {cleaned}");
    let mut cause = std::error::Error::source(&cleaned);
    while let Some(err) = cause {
        let piece = err.to_string();
        if !piece.is_empty() && !text.ends_with(&piece) {
            text.push_str(": ");
            text.push_str(&piece);
        }
        cause = err.source();
    }
    text
}

fn header_text(headers: &reqwest::header::HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

fn decode_body(bytes: Vec<u8>, content_encoding: Option<&str>) -> Result<Vec<u8>, String> {
    if content_encoding.is_some_and(|value| value.contains("gzip")) {
        let mut out = Vec::new();
        flate2::read::GzDecoder::new(&bytes[..])
            .read_to_end(&mut out)
            .map_err(|e| format!("decompress gzip response: {e}"))?;
        return Ok(out);
    }
    Ok(bytes)
}

fn merge_usage(target: &mut Map<String, Value>, update: &Map<String, Value>) {
    for (key, value) in update {
        if !value.is_null() {
            target.insert(key.clone(), value.clone());
        }
    }
}

/// The `usage` for a response, with no model text. Anthropic's stream is recognized by its
/// `message_start` / `message_delta` events and projected onto the four token counts; any
/// other answer returns its `usage` object verbatim.
fn extract_usage(bytes: &[u8]) -> Value {
    let text = String::from_utf8_lossy(bytes);
    let payloads: Vec<&str> = text
        .lines()
        .filter_map(|line| line.strip_prefix("data:").map(str::trim_start))
        .collect();
    if !payloads.is_empty() {
        let events: Vec<Value> = payloads
            .iter()
            .filter_map(|data| serde_json::from_str::<Value>(data).ok())
            .collect();
        let mut anthropic: Option<Map<String, Value>> = None;
        let mut other_usage: Option<Value> = None;
        for event in &events {
            match event.get("type").and_then(Value::as_str) {
                Some("message_start") => {
                    let map = anthropic.get_or_insert_with(Map::new);
                    if let Some(usage) = event.pointer("/message/usage").and_then(Value::as_object)
                    {
                        merge_usage(map, usage);
                    }
                }
                Some("message_delta") => {
                    if let Some(usage) = event.get("usage").and_then(Value::as_object) {
                        merge_usage(anthropic.get_or_insert_with(Map::new), usage);
                    }
                }
                _ => {}
            }
            if let Some(usage) = event
                .get("usage")
                .and_then(Value::as_object)
                .or_else(|| event.pointer("/response/usage").and_then(Value::as_object))
            {
                other_usage = Some(Value::Object(usage.clone()));
            }
        }
        if let Some(merged) = anthropic {
            let mut out = Map::new();
            for key in [
                "input_tokens",
                "cache_read_input_tokens",
                "cache_creation_input_tokens",
                "output_tokens",
            ] {
                out.insert(
                    key.to_owned(),
                    merged.get(key).cloned().unwrap_or(Value::Null),
                );
            }
            return Value::Object(out);
        }
        return other_usage.unwrap_or(Value::Null);
    }

    let Ok(value) = serde_json::from_slice::<Value>(bytes) else {
        return Value::Null;
    };
    value
        .get("usage")
        .filter(|usage| usage.is_object())
        .or_else(|| {
            value
                .pointer("/response/usage")
                .filter(|usage| usage.is_object())
        })
        .cloned()
        .unwrap_or(Value::Null)
}

fn default_subc_path() -> PathBuf {
    std::env::var_os("SUBC_SOCKET")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(std::env::var_os("HOME").unwrap_or_default())
                .join(".local/share/cortexkit/run/subc-connection.json")
        })
}

fn read_request_file(path: &Path) -> Result<RequestFile, String> {
    let text =
        std::fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()))?;
    serde_json::from_str(&text).map_err(|e| format!("parse {}: {e}", path.display()))
}

#[tokio::main]
async fn main() {
    broca_provider::tls::install_crypto_provider();
    let args = Args::parse();
    let stdout = io::stdout();
    let mut print = stdout.lock();
    if let Err(error) = run_with(args, load_devtools_handle, &mut print).await {
        eprintln!("prepared-requests-probe: {error}");
        std::process::exit(1);
    }
}

async fn run_with<F>(args: Args, load_handle: F, print: &mut dyn Write) -> Result<(), String>
where
    F: Fn(&CredentialId) -> Result<String, String>,
{
    let secrets = Secrets::default();
    let result = run_inner(args, load_handle, print, &secrets).await;
    result.map_err(|error| secrets.scrub(&error))
}

async fn run_inner<F>(
    args: Args,
    load_handle: F,
    print: &mut dyn Write,
    secrets: &Secrets,
) -> Result<(), String>
where
    F: Fn(&CredentialId) -> Result<String, String>,
{
    // Validate every input before fetching any secret or opening any connection.
    let host = validate_host_arg(&args.host)?;
    let credential = CredentialId::parse(&args.credential)
        .ok_or_else(|| format!("invalid --credential id '{}'", args.credential))?;
    if args.requests.is_empty() {
        return Err("pass at least one request file".to_owned());
    }
    let mut requests = Vec::with_capacity(args.requests.len());
    for path in &args.requests {
        let request_dir = path
            .parent()
            .filter(|dir| !dir.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        requests.push(prepare_request(
            read_request_file(path)?,
            &host,
            request_dir,
        )?);
    }

    let handle = load_handle(&credential)
        .map_err(|e| format!("dev-tools handle for {}: {e}", credential.to_id_string()))?;
    secrets.add(&handle);

    if args.dry_run {
        for request in &requests {
            let multipart_note = match &request.multipart_file {
                Some((file_path, size)) => {
                    format!(", multipart file {}: {size} bytes", file_path.display())
                }
                None => String::new(),
            };
            let line = format!(
                "dry-run {}: {} {} ({} body bytes, {} headers{})",
                request.label,
                request.method,
                request.url,
                request.body.len(),
                request.headers.len(),
                multipart_note
            );
            writeln!(print, "{}", secrets.scrub(&line))
                .map_err(|e| format!("write dry-run output: {e}"))?;
        }
        let summary = format!(
            "dry-run: {} requests checked for host {}; dev-tools handle present; \
             no connections opened, {} not written",
            requests.len(),
            host,
            args.out.display()
        );
        writeln!(print, "{}", secrets.scrub(&summary))
            .and_then(|()| print.flush())
            .map_err(|e| format!("write dry-run summary: {e}"))?;
        return Ok(());
    }

    let subc_path = args.subc.clone().unwrap_or_else(default_subc_path);
    let conn = broca_subc::SubcConnection::connect(&subc_path)
        .await
        .map_err(|e| format!("connect subc ({}): {e}", subc_path.display()))?;
    let cwd = std::env::current_dir().map_err(|e| format!("current dir: {e}"))?;
    let identity = BindIdentity::new(cwd, "prepared-requests-probe", "prepared-requests-probe");
    let vault = broca_subc::VaultClient::new(
        Arc::new(conn),
        &args.credentials_module,
        &identity,
        Duration::from_secs(10),
    );
    // Only read the credential; never force a refresh of a shared sign-in.
    let secret = vault
        .get(&handle, None, false)
        .await
        .result
        .map_err(|e| format!("vault credential.get: {e}"))?;
    secrets.add(&secret.token);
    if let Some(account) = secret.account_id.as_deref().filter(|id| id.len() >= 8) {
        secrets.add(account);
    }
    drop(handle);
    for request in &mut requests {
        fill_account_id(request, secret.account_id.as_deref())?;
    }

    let (auth_name, auth_value) = auth_header(
        credential.method,
        &args.host.to_ascii_lowercase(),
        &secret.token,
    );
    drop(secret);

    let sender = Sender::new(auth_name, &auth_value, REQUEST_TIMEOUT, secrets.clone())?;
    if let Some(parent) = args.out.parent().filter(|dir| !dir.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("create directory {}: {e}", parent.display()))?;
    }
    // Open the output before sending so an unwritable --out fails without spending a request.
    let mut file = std::fs::File::create(&args.out)
        .map_err(|e| format!("create {}: {e}", args.out.display()))?;
    sender.run_sequence(&requests, &mut file, print).await?;
    Ok(())
}

/// How `{account_id}` stands in a URL once it's parsed.
const ACCOUNT_ID: &str = "%7Baccount_id%7D";

fn fill_account_id(request: &mut PreparedRequest, account: Option<&str>) -> Result<(), String> {
    if !request.url.contains(ACCOUNT_ID) {
        return Ok(());
    }
    // Short ids aren't scrubbed from the output, and other characters could change the URL.
    let account = account
        .filter(|id| id.len() >= 8 && id.bytes().all(|b| b.is_ascii_alphanumeric()))
        .ok_or_else(|| {
            format!(
                "request '{}': the vault has no usable account id",
                request.label
            )
        })?;
    request.url = request.url.replace(ACCOUNT_ID, account);
    Ok(())
}

fn auth_header(method: AuthMethod, host: &str, token: &str) -> (&'static str, String) {
    if method == AuthMethod::ApiKey && host == "api.anthropic.com" {
        ("x-api-key", token.to_owned())
    } else {
        ("authorization", format!("Bearer {token}"))
    }
}

#[cfg(test)]
mod tests {
    use std::{
        net::SocketAddr,
        sync::{
            atomic::{AtomicU64, Ordering},
            Mutex,
        },
    };

    use serde_json::json;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        task::JoinHandle,
    };

    use super::*;

    static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

    fn test_dir(name: &str) -> PathBuf {
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let dir =
            broca_test_support::scratch_root().join(format!("{name}-{}-{id}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn valid_spec(url: &str) -> RequestFile {
        RequestFile {
            label: "label-1".into(),
            method: "POST".into(),
            url: url.into(),
            headers: vec![("content-type".into(), "application/json".into())],
            body: Some("{\"exact\": true}\n".into()),
            multipart: None,
            show: Vec::new(),
        }
    }

    fn write_spec(dir: &Path, name: &str, spec: &RequestFile) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, serde_json::to_string(spec).unwrap()).unwrap();
        path
    }

    fn local_request(url: String, label: &str, body: String) -> PreparedRequest {
        PreparedRequest {
            label: label.into(),
            method: reqwest::Method::POST,
            url,
            headers: vec![("content-type".into(), "application/json".into())],
            body: body.into_bytes(),
            content_type: None,
            multipart_file: None,
            show: Vec::new(),
        }
    }

    #[derive(Clone)]
    enum Reply {
        Http {
            status: u16,
            headers: Vec<(String, String)>,
            body: Vec<u8>,
        },
        CloseWithoutReply,
        Hang,
    }

    impl Reply {
        fn text(status: u16, content_type: &str, body: impl Into<Vec<u8>>) -> Self {
            Self::Http {
                status,
                headers: vec![("Content-Type".into(), content_type.into())],
                body: body.into(),
            }
        }
    }

    async fn handle_conn(
        mut socket: TcpStream,
        replies: Arc<Vec<Reply>>,
        seen: Arc<Mutex<Vec<Vec<u8>>>>,
    ) {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 8192];
        let head_end = loop {
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
            let Ok(n) = socket.read(&mut chunk).await else {
                return;
            };
            if n == 0 {
                return;
            }
            buf.extend_from_slice(&chunk[..n]);
            if buf.len() > 16 * 1024 * 1024 {
                return;
            }
        };
        let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
        let content_length = head
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                if !name.eq_ignore_ascii_case("content-length") {
                    return None;
                }
                value.trim().parse::<usize>().ok()
            })
            .unwrap_or(0);
        while buf.len() < head_end + content_length {
            let Ok(n) = socket.read(&mut chunk).await else {
                return;
            };
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
        }
        buf.truncate(head_end + content_length);
        let index = {
            let mut seen = seen.lock().unwrap();
            seen.push(buf);
            seen.len() - 1
        };

        // Unexpected extra requests get a reply rather than hanging, and are caught by `seen`.
        let reply = replies
            .get(index)
            .or_else(|| replies.last())
            .cloned()
            .unwrap_or(Reply::text(200, "application/json", "{}"));
        match reply {
            Reply::Http {
                status,
                headers,
                body,
            } => {
                let mut wire = format!(
                    "HTTP/1.1 {status} Scripted\r\nContent-Length: {}\r\nConnection: close\r\n",
                    body.len()
                );
                for (name, value) in headers {
                    wire.push_str(&format!("{name}: {value}\r\n"));
                }
                wire.push_str("\r\n");
                let mut out = wire.into_bytes();
                out.extend_from_slice(&body);
                let _ = socket.write_all(&out).await;
                let _ = socket.flush().await;
            }
            Reply::CloseWithoutReply => {}
            Reply::Hang => tokio::time::sleep(Duration::from_secs(30)).await,
        }
    }

    async fn start_server(
        replies: Vec<Reply>,
    ) -> (SocketAddr, Arc<Mutex<Vec<Vec<u8>>>>, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));
        let seen_task = Arc::clone(&seen);
        let replies = Arc::new(replies);
        let task = tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(handle_conn(
                    socket,
                    Arc::clone(&replies),
                    Arc::clone(&seen_task),
                ));
            }
        });
        (addr, seen, task)
    }

    fn split_wire(raw: &[u8]) -> (String, Vec<u8>) {
        let pos = raw
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .expect("request has header terminator");
        (
            String::from_utf8(raw[..pos].to_vec()).unwrap(),
            raw[pos + 4..].to_vec(),
        )
    }

    fn wire_header<'a>(head: &'a str, name: &str) -> Option<&'a str> {
        head.lines().skip(1).find_map(|line| {
            let (n, v) = line.split_once(':')?;
            n.eq_ignore_ascii_case(name).then(|| v.trim())
        })
    }

    fn anthropic_sse(
        input: u64,
        cache_read: u64,
        cache_create: u64,
        start_output: u64,
        delta_output: u64,
        words: &str,
    ) -> Vec<u8> {
        let words = serde_json::to_string(words).unwrap();
        format!(
            "event: message_start\ndata: {{\"type\":\"message_start\",\"message\":{{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"usage\":{{\"input_tokens\":{input},\"cache_read_input_tokens\":{cache_read},\"cache_creation_input_tokens\":{cache_create},\"output_tokens\":{start_output}}}}}}}\n\n\
             data: {{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{{\"type\":\"text_delta\",\"text\":{words}}}}}\n\n\
             data: {{\"type\":\"message_delta\",\"delta\":{{\"stop_reason\":\"end_turn\"}},\"usage\":{{\"output_tokens\":{delta_output}}}}}\n\n\
             data: {{\"type\":\"message_stop\"}}\n\n"
        )
        .into_bytes()
    }

    #[test]
    fn refuses_authorization_api_key_and_cookie_headers() {
        for name in [
            "authorization",
            "Authorization",
            "AUTHORIZATION",
            "x-api-key",
            "X-Api-Key",
            "cookie",
            "Cookie",
        ] {
            let mut spec = valid_spec("https://api.anthropic.com/v1/messages");
            spec.headers.push((name.into(), "value".into()));
            let err = prepare_request(spec, "api.anthropic.com", Path::new(".")).unwrap_err();
            assert!(err.contains(name), "{err}");
            assert!(err.contains("label-1"), "{err}");
        }

        let mut injected = valid_spec("https://api.anthropic.com/v1/messages");
        injected
            .headers
            .push(("x-note".into(), "ok\r\nauthorization: Bearer stolen".into()));
        assert!(prepare_request(injected, "api.anthropic.com", Path::new(".")).is_err());

        let mut ordered = valid_spec("https://api.anthropic.com/v1/messages");
        ordered.headers = vec![
            ("anthropic-version".into(), "2023-06-01".into()),
            ("x-b".into(), "2".into()),
            ("x-a".into(), "1".into()),
        ];
        let prepared =
            prepare_request(ordered.clone(), "api.anthropic.com", Path::new(".")).unwrap();
        assert_eq!(prepared.headers, ordered.headers);
        assert_eq!(prepared.body, ordered.body.unwrap().into_bytes());
    }

    #[test]
    fn refuses_urls_off_host_or_without_https() {
        for url in [
            "https://api.anthropic.com.evil.example/v1/messages",
            "https://other.example/v1/messages",
            "https://api.anthropic.com@other.example/v1/messages",
            "https://user:pw@api.anthropic.com/v1/messages",
            "http://api.anthropic.com/v1/messages",
            "wss://api.anthropic.com/v1/messages",
            "not a url",
        ] {
            let spec = valid_spec(url);
            assert!(
                prepare_request(spec, "api.anthropic.com", Path::new(".")).is_err(),
                "{url} should be refused"
            );
        }

        let loopback = valid_spec("http://127.0.0.1:8080/v1/messages");
        assert!(prepare_request(loopback, "127.0.0.1", Path::new(".")).is_err());

        assert!(prepare_request(
            valid_spec("https://api.anthropic.com/v1/messages?beta=true"),
            "api.anthropic.com",
            Path::new("."),
        )
        .is_ok());
        assert_eq!(
            validate_host_arg("  api.anthropic.com ").unwrap(),
            "api.anthropic.com"
        );
        for bad in [
            "",
            "api.anthropic.com:443",
            "https://api.anthropic.com",
            "a/b",
        ] {
            assert!(validate_host_arg(bad).is_err(), "{bad}");
        }
    }

    #[tokio::test]
    async fn sends_exact_body_bytes_and_headers_and_anthropic_usage() {
        let sse = anthropic_sse(42, 9000, 120, 1, 37, "model-words-never-recorded-xyzzy");
        let sse_reply = Reply::Http {
            status: 200,
            headers: vec![
                ("content-type".into(), "text/event-stream".into()),
                ("request-id".into(), "req_test_abc123".into()),
            ],
            body: sse,
        };
        let (addr, seen, server) = start_server(vec![sse_reply]).await;

        let body = "  {\n  \"model\": \"claude-sonnet-5-5\", \"padding\": \"caf\u{e9} \u{1F600} \\\\ \\\"q\\\"\\n\"\n  }\n  ".to_owned();
        let http_url = format!("http://{addr}/v1/messages?beta=true");
        // Live validation refuses plain http even when a test points the sender at loopback.
        assert!(prepare_request(valid_spec(&http_url), "127.0.0.1", Path::new(".")).is_err());

        let token = "sk-ant-oat01-TOKEN-FOR-LOCAL-SERVER-ABCDEF";
        let secrets = Secrets::default();
        secrets.add(token);
        let sender = Sender::new(
            "authorization",
            &format!("Bearer {token}"),
            Duration::from_secs(5),
            secrets,
        )
        .unwrap();

        let mut request = local_request(http_url, "exact", body.clone());
        request.headers = vec![
            ("x-order-a".into(), "first".into()),
            ("content-type".into(), "application/json".into()),
            ("x-order-b".into(), "second".into()),
        ];
        let mut file_buf = Vec::new();
        let mut print_buf = Vec::new();
        let sent = sender
            .run_sequence(&[request], &mut file_buf, &mut print_buf)
            .await
            .unwrap();
        server.abort();

        assert_eq!(sent, 1);
        assert_eq!(file_buf, print_buf);
        let printed = String::from_utf8(file_buf).unwrap();
        assert_eq!(printed.lines().count(), 1);
        assert!(printed.ends_with('\n'));
        assert!(!printed.contains("model-words-never-recorded-xyzzy"));
        assert!(!printed.contains(token));

        let record: Value = serde_json::from_str(printed.trim()).unwrap();
        assert_eq!(record["label"], "exact");
        assert_eq!(record["status"], 200);
        assert_eq!(record["request_id"], "req_test_abc123");
        assert!(record["seconds"].as_f64().unwrap() >= 0.0);
        assert_eq!(
            record["usage"],
            json!({
                "input_tokens": 42,
                "cache_read_input_tokens": 9000,
                "cache_creation_input_tokens": 120,
                "output_tokens": 37,
            })
        );
        assert!(record.get("error").is_none());

        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        let (head, got_body) = split_wire(&seen[0]);
        assert_eq!(got_body, body.as_bytes(), "body bytes changed on the wire");
        assert_eq!(
            wire_header(&head, "authorization"),
            Some(format!("Bearer {token}").as_str())
        );
        assert_eq!(wire_header(&head, "x-api-key"), None);
        assert_eq!(wire_header(&head, "cookie"), None);
        assert_eq!(wire_header(&head, "x-order-a"), Some("first"));
        assert_eq!(wire_header(&head, "x-order-b"), Some("second"));
        let names: Vec<&str> = head
            .lines()
            .skip(1)
            .filter_map(|line| line.split_once(':').map(|(n, _)| n))
            .collect();
        let position = |name: &str| {
            names
                .iter()
                .position(|n| n.eq_ignore_ascii_case(name))
                .unwrap()
        };
        assert!(position("x-order-a") < position("content-type"));
        assert!(position("content-type") < position("x-order-b"));
    }

    #[tokio::test]
    async fn secret_is_nowhere_in_written_or_printed_output() {
        let token = "sk-ant-oat01-SECRET-9876543210-token";
        let handle = "devtools-handle-SECRET-1234567890";
        let secrets = Secrets::default();
        secrets.add(token);
        secrets.add(handle);

        let error_body = format!(
            "{{\"type\":\"error\",\"error\":{{\"message\":\"echo {token} and {handle} trailing detail\"}}}}"
        );
        let (addr, seen, server) = start_server(vec![
            Reply::Http {
                status: 401,
                headers: vec![("request-id".into(), format!("req-{token}"))],
                body: error_body.into_bytes(),
            },
            Reply::text(200, "application/json", "{}"),
        ])
        .await;

        let sender = Sender::new(
            "authorization",
            &format!("Bearer {token}"),
            Duration::from_secs(5),
            secrets.clone(),
        )
        .unwrap();
        let requests = [
            local_request(
                format!("http://{addr}/one"),
                &format!("secret-label-{token}"),
                "{}".into(),
            ),
            local_request(format!("http://{addr}/two"), "second", "{}".into()),
        ];
        let mut file_buf = Vec::new();
        let mut print_buf = Vec::new();
        let err = sender
            .run_sequence(&requests, &mut file_buf, &mut print_buf)
            .await
            .unwrap_err();
        server.abort();

        assert_eq!(file_buf, print_buf);
        assert_eq!(seen.lock().unwrap().len(), 1, "second request was sent");
        let all_text = String::from_utf8(file_buf).unwrap();
        for forbidden in [token, handle, "SECRET-9876543210", "SECRET-1234567890"] {
            assert!(
                !all_text.contains(forbidden),
                "leaked {forbidden}: {all_text}"
            );
            assert!(!err.contains(forbidden), "error leaked {forbidden}: {err}");
        }
        assert!(all_text.contains(REDACTED));

        let record: Value = serde_json::from_str(all_text.trim()).unwrap();
        assert_eq!(record["label"], format!("secret-label-{REDACTED}"));
        assert_eq!(record["status"], 401);
        assert!(record["request_id"].as_str().unwrap().contains(REDACTED));
        let error = record["error"].as_str().unwrap();
        assert!(error.starts_with("{\"type\":\"error\""), "{error}");
        assert!(error.contains(REDACTED));
        assert!(error.chars().count() <= 600);
    }

    #[tokio::test]
    async fn error_status_reports_first_600_characters() {
        let body = format!(
            "{}{}{}",
            "a".repeat(598),
            "\u{e9}\u{e9}\u{e9}",
            "z".repeat(200)
        );
        let (addr, _seen, server) =
            start_server(vec![Reply::text(400, "text/plain", body.into_bytes())]).await;
        let secrets = Secrets::default();
        let sender =
            Sender::new("authorization", "Bearer t", Duration::from_secs(5), secrets).unwrap();
        let request = local_request(format!("http://{addr}/err"), "err600", "{}".into());
        let mut file_buf = Vec::new();
        let mut print_buf = Vec::new();
        assert!(sender
            .run_sequence(&[request], &mut file_buf, &mut print_buf)
            .await
            .is_err());
        server.abort();

        let line = String::from_utf8(file_buf).unwrap();
        let record: Value = serde_json::from_str(line.trim()).unwrap();
        let error = record["error"].as_str().unwrap();
        assert_eq!(error.chars().count(), 600);
        assert_eq!(
            error.len(),
            602,
            "must cut at 600 characters, not 600 bytes"
        );
        let expected = format!("{}{}", "a".repeat(598), "\u{e9}\u{e9}");
        assert_eq!(error, expected);
        assert_eq!(record["status"], 400);
    }

    #[tokio::test]
    async fn stops_mid_sequence_at_first_failure() {
        let (addr, seen, server) = start_server(vec![
            Reply::text(
                200,
                "text/event-stream",
                anthropic_sse(5, 0, 100, 1, 2, "ok"),
            ),
            Reply::text(503, "application/json", "{\"type\":\"error\"}"),
            Reply::text(
                200,
                "text/event-stream",
                anthropic_sse(5, 100, 0, 1, 2, "ok"),
            ),
        ])
        .await;
        let sender = Sender::new(
            "authorization",
            "Bearer t",
            Duration::from_secs(5),
            Secrets::default(),
        )
        .unwrap();
        let requests = [
            local_request(format!("http://{addr}/1"), "r1", "{}".into()),
            local_request(format!("http://{addr}/2"), "r2", "{}".into()),
            local_request(format!("http://{addr}/3"), "r3", "{}".into()),
        ];
        let mut file_buf = Vec::new();
        let mut print_buf = Vec::new();
        assert!(sender
            .run_sequence(&requests, &mut file_buf, &mut print_buf)
            .await
            .is_err());
        server.abort();

        assert_eq!(
            seen.lock().unwrap().len(),
            2,
            "third request must not be sent"
        );
        assert_eq!(file_buf, print_buf);
        let lines: Vec<Value> = String::from_utf8(file_buf)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0]["label"], "r1");
        assert_eq!(lines[0]["status"], 200);
        assert_eq!(lines[1]["label"], "r2");
        assert_eq!(lines[1]["status"], 503);
        assert!(lines[1]["error"].is_string());
    }

    #[tokio::test]
    async fn transport_failure_is_not_retried() {
        let (addr, seen, server) = start_server(vec![
            Reply::CloseWithoutReply,
            Reply::text(200, "application/json", "{}"),
        ])
        .await;
        let sender = Sender::new(
            "authorization",
            "Bearer t",
            Duration::from_secs(5),
            Secrets::default(),
        )
        .unwrap();
        let requests = [
            local_request(format!("http://{addr}/1"), "r1", "{}".into()),
            local_request(format!("http://{addr}/2"), "r2", "{}".into()),
        ];
        let mut file_buf = Vec::new();
        let mut print_buf = Vec::new();
        assert!(sender
            .run_sequence(&requests, &mut file_buf, &mut print_buf)
            .await
            .is_err());
        server.abort();

        assert_eq!(
            seen.lock().unwrap().len(),
            1,
            "transport failure was retried or next request sent"
        );
        let line = String::from_utf8(file_buf).unwrap();
        let record: Value = serde_json::from_str(line.trim()).unwrap();
        assert_eq!(record["status"], Value::Null);
        assert!(record["error"].is_string());
    }

    #[tokio::test]
    async fn never_follows_a_redirect() {
        let (addr_b, seen_b, server_b) =
            start_server(vec![Reply::text(200, "application/json", "{}")]).await;
        let redirect = Reply::Http {
            status: 302,
            headers: vec![("Location".into(), format!("http://{addr_b}/stolen"))],
            body: Vec::new(),
        };
        let (addr_a, seen_a, server_a) = start_server(vec![redirect]).await;

        let sender = Sender::new(
            "authorization",
            "Bearer redirect-secret-token",
            Duration::from_secs(5),
            Secrets::default(),
        )
        .unwrap();
        let request = local_request(format!("http://{addr_a}/start"), "redir", "{}".into());
        let mut file_buf = Vec::new();
        let mut print_buf = Vec::new();
        assert!(sender
            .run_sequence(&[request], &mut file_buf, &mut print_buf)
            .await
            .is_err());
        server_a.abort();
        tokio::time::sleep(Duration::from_millis(150)).await;
        server_b.abort();

        assert_eq!(seen_a.lock().unwrap().len(), 1);
        assert!(
            seen_b.lock().unwrap().is_empty(),
            "redirect target received a request"
        );
        let record: Value =
            serde_json::from_str(String::from_utf8(file_buf).unwrap().trim()).unwrap();
        assert_eq!(record["status"], 302);
    }

    #[tokio::test]
    async fn one_request_times_out() {
        assert_eq!(REQUEST_TIMEOUT, Duration::from_secs(120));
        let (addr, seen, server) = start_server(vec![Reply::Hang]).await;
        let sender = Sender::new(
            "authorization",
            "Bearer t",
            Duration::from_millis(200),
            Secrets::default(),
        )
        .unwrap();
        let request = local_request(format!("http://{addr}/slow"), "slow", "{}".into());
        let mut file_buf = Vec::new();
        let mut print_buf = Vec::new();
        let started = Instant::now();
        assert!(sender
            .run_sequence(&[request], &mut file_buf, &mut print_buf)
            .await
            .is_err());
        let elapsed = started.elapsed();
        server.abort();

        assert!(elapsed < Duration::from_secs(5), "took {elapsed:?}");
        assert_eq!(seen.lock().unwrap().len(), 1);
        let record: Value =
            serde_json::from_str(String::from_utf8(file_buf).unwrap().trim()).unwrap();
        assert_eq!(record["status"], Value::Null);
        assert!(record["error"]
            .as_str()
            .unwrap()
            .contains("no complete answer"));
    }

    #[test]
    fn other_answers_give_usage_verbatim_without_model_words() {
        let chat_json = br#"{
            "id":"chatcmpl-1",
            "choices":[{"message":{"role":"assistant","content":"model-words-not-for-output"}}],
            "usage":{"prompt_tokens":11,"completion_tokens":4,"prompt_tokens_details":{"cached_tokens":7},"extra":"kept"}
        }"#;
        assert_eq!(
            extract_usage(chat_json),
            json!({
                "prompt_tokens": 11,
                "completion_tokens": 4,
                "prompt_tokens_details": {"cached_tokens": 7},
                "extra": "kept",
            })
        );

        let responses_sse = b"data: {\"type\":\"response.output_text.delta\",\"delta\":\"model-words-not-for-output\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"output\":[],\"usage\":{\"input_tokens\":21,\"output_tokens\":3,\"total_tokens\":24}}}\n\n";
        assert_eq!(
            extract_usage(responses_sse),
            json!({"input_tokens": 21, "output_tokens": 3, "total_tokens": 24})
        );

        let sparse_anthropic = b"data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":5,\"output_tokens\":1}}}\n\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":9}}\n\n";
        assert_eq!(
            extract_usage(sparse_anthropic),
            json!({
                "input_tokens": 5,
                "cache_read_input_tokens": null,
                "cache_creation_input_tokens": null,
                "output_tokens": 9,
            })
        );
        assert_eq!(extract_usage(b"plain text with no usage"), Value::Null);
    }

    #[tokio::test]
    async fn dry_run_checks_everything_and_opens_no_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let dir = test_dir("dry-run");
        let url = format!("https://127.0.0.1:{port}/v1/messages?beta=true");
        let mut first = valid_spec(&url);
        first.label = "one".into();
        let mut second = valid_spec(&url);
        second.label = "two".into();
        second.body = Some("{\"other\":2}".into());
        let first_path = write_spec(&dir, "one.json", &first);
        let second_path = write_spec(&dir, "two.json", &second);
        let out_path = dir.join("results.jsonl");

        let args = Args {
            credential: "oauth:anthropic:test-account".into(),
            host: "127.0.0.1".into(),
            out: out_path.clone(),
            dry_run: true,
            subc: Some(dir.join("no-such-subc-connection.json")),
            credentials_module: "claustrum".into(),
            requests: vec![first_path.clone(), second_path.clone()],
        };
        let mut print = Vec::new();
        let result = run_with(
            args,
            |_| Ok("dry-run-handle-SECRET-777".to_owned()),
            &mut print,
        )
        .await;
        assert!(result.is_ok(), "{result:?}");
        assert!(!out_path.exists(), "dry run wrote --out");
        let printed = String::from_utf8(print).unwrap();
        assert!(printed.contains("2 requests checked"), "{printed}");
        assert!(printed.contains("no connections opened"), "{printed}");
        assert!(!printed.contains("dry-run-handle-SECRET-777"));
        assert!(
            tokio::time::timeout(Duration::from_millis(150), listener.accept())
                .await
                .is_err(),
            "dry run opened a TCP connection to a request URL"
        );

        second.headers.push(("x-api-key".into(), "secret".into()));
        write_spec(&dir, "two.json", &second);
        let bad_args = Args {
            credential: "oauth:anthropic:test-account".into(),
            host: "127.0.0.1".into(),
            out: out_path.clone(),
            dry_run: true,
            subc: Some(dir.join("no-such-subc-connection.json")),
            credentials_module: "claustrum".into(),
            requests: vec![first_path, second_path],
        };
        let mut bad_print = Vec::new();
        let err = run_with(
            bad_args,
            |_| panic!("handle lookup must not run before all files are validated"),
            &mut bad_print,
        )
        .await
        .unwrap_err();
        assert!(err.contains("x-api-key"), "{err}");
        assert!(!out_path.exists());
        assert!(
            tokio::time::timeout(Duration::from_millis(150), listener.accept())
                .await
                .is_err(),
            "refused dry run opened a TCP connection"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn multipart_spec(url: &str, path: &str) -> RequestFile {
        RequestFile {
            label: "upload-1".into(),
            method: "POST".into(),
            url: url.into(),
            headers: vec![("anthropic-version".into(), "2023-06-01".into())],
            body: None,
            multipart: Some(MultipartSpec {
                file: MultipartFileSpec {
                    field: "file".into(),
                    path: path.into(),
                    filename: "picture.png".into(),
                    content_type: "image/png".into(),
                },
                fields: vec![("expires_in_seconds".into(), "3600".into())],
            }),
            show: vec!["/id".into(), "/expires_at".into()],
        }
    }

    #[test]
    fn enforces_body_and_multipart_rules_and_host_and_header_rules() {
        let dir = test_dir("multipart-rules");
        std::fs::write(dir.join("picture.png"), b"\x89PNG\r\n\x1a\nbytes").unwrap();

        for method in ["GET", "DELETE"] {
            let mut spec = valid_spec("https://api.anthropic.com/v1/files");
            spec.method = method.into();
            spec.body = None;
            let prepared = prepare_request(spec.clone(), "api.anthropic.com", &dir).unwrap();
            assert!(prepared.body.is_empty());
            assert!(prepared.content_type.is_none());

            spec.body = Some("{}".into());
            assert!(prepare_request(spec.clone(), "api.anthropic.com", &dir).is_ok());

            spec.body = None;
            spec.headers = vec![("anthropic-version".into(), "2023-06-01".into())];
            spec.multipart =
                multipart_spec("https://api.anthropic.com/v1/files", "picture.png").multipart;
            assert!(prepare_request(spec.clone(), "api.anthropic.com", &dir).is_ok());

            spec.body = Some("{}".into());
            let err = prepare_request(spec, "api.anthropic.com", &dir).unwrap_err();
            assert!(err.contains("body and multipart"), "{err}");
        }

        for method in ["POST", "PUT", "PATCH"] {
            let mut spec = valid_spec("https://api.anthropic.com/v1/files");
            spec.method = method.into();
            spec.body = None;
            let err = prepare_request(spec, "api.anthropic.com", &dir).unwrap_err();
            assert!(err.contains("body or multipart"), "{err}");
        }

        let mut off_host = multipart_spec("https://other.example/v1/files", "picture.png");
        off_host.headers.clear();
        assert!(prepare_request(off_host, "api.anthropic.com", &dir).is_err());
        let plain_http = multipart_spec("http://api.anthropic.com/v1/files", "picture.png");
        assert!(prepare_request(plain_http, "api.anthropic.com", &dir).is_err());

        for name in ["authorization", "X-Api-Key", "cookie"] {
            let mut spec = multipart_spec("https://api.anthropic.com/v1/files", "picture.png");
            spec.headers.push((name.into(), "v".into()));
            assert!(prepare_request(spec, "api.anthropic.com", &dir).is_err());
        }

        let mut ct_header = multipart_spec("https://api.anthropic.com/v1/files", "picture.png");
        ct_header
            .headers
            .push(("Content-Type".into(), "multipart/form-data".into()));
        let err = prepare_request(ct_header, "api.anthropic.com", &dir).unwrap_err();
        assert!(
            err.contains("content-type") || err.contains("Content-Type"),
            "{err}"
        );

        let missing = multipart_spec("https://api.anthropic.com/v1/files", "missing.png");
        let err = prepare_request(missing, "api.anthropic.com", &dir).unwrap_err();
        assert!(err.contains("missing.png"), "{err}");
        assert!(err.contains("upload-1"), "{err}");

        let mut dir_as_file = multipart_spec("https://api.anthropic.com/v1/files", ".");
        dir_as_file.label = "dir-file".into();
        let err = prepare_request(dir_as_file, "api.anthropic.com", &dir).unwrap_err();
        assert!(err.contains("regular file"), "{err}");

        for (what, mutate) in [
            (
                "field",
                (|m: &mut MultipartSpec| m.file.field = "fi\"eld".into()) as fn(&mut MultipartSpec),
            ),
            ("filename", |m: &mut MultipartSpec| {
                m.file.filename = "a.png\r\nX-Bad: 1".into()
            }),
            ("content_type", |m: &mut MultipartSpec| {
                m.file.content_type = "image/png\r\nX-Bad: 1".into()
            }),
            ("field name quote", |m: &mut MultipartSpec| {
                m.fields = vec![("ex\"pires".into(), "3600".into())]
            }),
            ("empty path", |m: &mut MultipartSpec| {
                m.file.path = "".into()
            }),
        ] {
            let mut spec = multipart_spec("https://api.anthropic.com/v1/files", "picture.png");
            mutate(spec.multipart.as_mut().unwrap());
            assert!(
                prepare_request(spec, "api.anthropic.com", &dir).is_err(),
                "{what} should be refused"
            );
        }

        for bad_pointer in ["", "id", "expires_at/0"] {
            let mut spec = valid_spec("https://api.anthropic.com/v1/messages");
            spec.show = vec![bad_pointer.into()];
            assert!(prepare_request(spec, "api.anthropic.com", &dir).is_err());
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn multipart_sends_exact_parts_and_records_only_shown_scalars() {
        let dir = test_dir("multipart-wire");
        let reqs_dir = dir.join("reqs");
        std::fs::create_dir_all(&reqs_dir).unwrap();
        let mut png_bytes: Vec<u8> = (0..50_000u32)
            .map(|i| (i.wrapping_mul(37) % 256) as u8)
            .collect();
        png_bytes.extend_from_slice(b"\r\n--not-the-boundary\r\n\x00\xff");
        std::fs::write(reqs_dir.join("picture.png"), &png_bytes).unwrap();

        let long_201 = "l".repeat(201);
        let exact_200 = "e".repeat(200);
        let reply_json = json!({
            "id": "file_01AbCdEf",
            "expires_at": "2027-01-02T03:04:05Z",
            "size_bytes": 50_078,
            "downloadable": false,
            "nested": {"secret": "model-words-not-for-output"},
            "long": long_201,
            "exact200": exact_200,
            "nullv": null,
            "arr": [1, 2],
            "note": "model-words-not-for-output"
        });
        let (addr, seen, server) = start_server(vec![Reply::text(
            200,
            "application/json",
            reply_json.to_string(),
        )])
        .await;

        let mut spec = multipart_spec("https://api.anthropic.com/v1/files", "picture.png");
        spec.headers.clear();
        spec.show = [
            "/id",
            "/expires_at",
            "/size_bytes",
            "/downloadable",
            "/exact200",
            "/nested",
            "/long",
            "/nullv",
            "/arr",
            "/missing",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        // Validation refuses plain http; swap only the URL to loopback for the local wire test.
        let mut prepared = prepare_request(spec, "api.anthropic.com", &reqs_dir).unwrap();
        prepared.url = format!("http://{addr}/v1/files");

        let sender = Sender::new(
            "authorization",
            "Bearer multipart-test-token",
            Duration::from_secs(5),
            Secrets::default(),
        )
        .unwrap();
        let mut file_buf = Vec::new();
        let mut print_buf = Vec::new();
        assert_eq!(
            sender
                .run_sequence(
                    std::slice::from_ref(&prepared),
                    &mut file_buf,
                    &mut print_buf
                )
                .await
                .unwrap(),
            1
        );
        server.abort();

        assert_eq!(file_buf, print_buf);
        let text = String::from_utf8(file_buf).unwrap();
        assert!(!text.contains("model-words-not-for-output"), "{text}");
        let record: Value = serde_json::from_str(text.trim()).unwrap();
        assert_eq!(record["status"], 200);
        assert_eq!(record["usage"], Value::Null);
        assert_eq!(
            record["shown"],
            json!({
                "/id": "file_01AbCdEf",
                "/expires_at": "2027-01-02T03:04:05Z",
                "/size_bytes": 50_078,
                "/downloadable": false,
                "/exact200": exact_200,
            })
        );

        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        let (head, got_body) = split_wire(&seen[0]);
        let ct = wire_header(&head, "content-type").expect("content-type header on multipart");
        let boundary = ct
            .strip_prefix("multipart/form-data; boundary=")
            .expect("multipart content-type with boundary");
        assert!(!boundary.contains('"'));
        assert_eq!(
            wire_header(&head, "authorization"),
            Some("Bearer multipart-test-token")
        );

        let expected_prefix = format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"expires_in_seconds\"\r\n\r\n3600\r\n\
             --{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"picture.png\"\r\n\
             Content-Type: image/png\r\n\r\n"
        );
        assert!(
            got_body.starts_with(expected_prefix.as_bytes()),
            "bad multipart prefix"
        );
        let tail_start = expected_prefix.len();
        let expected_suffix = format!("\r\n--{boundary}--\r\n");
        assert_eq!(
            &got_body[tail_start..got_body.len() - expected_suffix.len()],
            &png_bytes[..],
            "file bytes changed inside multipart body"
        );
        assert!(got_body.ends_with(expected_suffix.as_bytes()));
        assert_eq!(
            got_body
                .windows(boundary.len())
                .filter(|w| *w == boundary.as_bytes())
                .count(),
            3,
            "boundary must appear only as the three part delimiters"
        );
        drop(seen);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn shown_is_omitted_without_show_and_scrubbed_with_secrets() {
        let token = "sk-ant-oat01-SHOWN-SECRET-99887766";
        let secrets = Secrets::default();
        secrets.add(token);
        let reply = format!("{{\"id\":\"file-{token}\",\"expires_at\":\"2027-01-01T00:00:00Z\"}}");
        let (addr, _seen, server) = start_server(vec![
            Reply::text(200, "application/json", reply.clone()),
            Reply::text(200, "application/json", reply),
        ])
        .await;
        let sender = Sender::new(
            "authorization",
            &format!("Bearer {token}"),
            Duration::from_secs(5),
            secrets,
        )
        .unwrap();

        let mut with_show = local_request(format!("http://{addr}/a"), "with-show", "{}".into());
        with_show.show = vec!["/id".into(), "/expires_at".into()];
        let without_show = local_request(format!("http://{addr}/b"), "without-show", "{}".into());
        let mut file_buf = Vec::new();
        let mut print_buf = Vec::new();
        sender
            .run_sequence(&[with_show, without_show], &mut file_buf, &mut print_buf)
            .await
            .unwrap();
        server.abort();

        assert_eq!(file_buf, print_buf);
        let text = String::from_utf8(file_buf).unwrap();
        assert!(!text.contains(token), "secret leaked through shown: {text}");
        let lines: Vec<Value> = text
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 2);
        let shown_id = lines[0]["shown"]["/id"].as_str().unwrap();
        assert!(shown_id.contains(REDACTED), "{shown_id}");
        assert_eq!(lines[0]["shown"]["/expires_at"], "2027-01-01T00:00:00Z");
        assert!(lines[1].get("shown").is_none(), "{}", lines[1]);
    }

    #[test]
    fn fills_in_the_account_id_or_refuses() {
        let url = "https://api.example.com/accounts/{account_id}/run";
        let spec = valid_spec(url);
        let prepare = || prepare_request(spec.clone(), "api.example.com", Path::new(".")).unwrap();
        let mut request = prepare();
        fill_account_id(&mut request, Some("0123456789abcdef")).unwrap();
        assert_eq!(
            request.url,
            "https://api.example.com/accounts/0123456789abcdef/run"
        );
        for unusable in [None, Some("short"), Some("0123456789/../x")] {
            let mut request = prepare();
            fill_account_id(&mut request, unusable).unwrap_err();
        }
        let mut plain = prepare();
        plain.url = "https://api.example.com/run".into();
        fill_account_id(&mut plain, None).unwrap();
    }

    #[test]
    fn only_anthropic_gets_an_api_key_in_its_own_header() {
        let header = |method, host| auth_header(method, host, "t");
        let bearer = ("authorization", "Bearer t".to_owned());
        assert_eq!(
            header(AuthMethod::ApiKey, "api.anthropic.com"),
            ("x-api-key", "t".to_owned())
        );
        assert_eq!(header(AuthMethod::Oauth, "api.anthropic.com"), bearer);
        assert_eq!(header(AuthMethod::ApiKey, "api.cloudflare.com"), bearer);
    }

    #[tokio::test]
    async fn get_and_delete_without_body_send_no_body() {
        let (addr, seen, server) = start_server(vec![
            Reply::text(200, "application/json", "{}"),
            Reply::text(200, "application/json", "{}"),
        ])
        .await;
        let mut requests = Vec::new();
        for method in ["GET", "DELETE"] {
            let mut spec = valid_spec("https://api.anthropic.com/v1/files/file_1");
            spec.method = method.into();
            spec.body = None;
            spec.headers.clear();
            let mut prepared = prepare_request(spec, "api.anthropic.com", Path::new(".")).unwrap();
            prepared.url = format!("http://{addr}/v1/files/file_1");
            requests.push(prepared);
        }
        let sender = Sender::new(
            "authorization",
            "Bearer t",
            Duration::from_secs(5),
            Secrets::default(),
        )
        .unwrap();
        let mut file_buf = Vec::new();
        let mut print_buf = Vec::new();
        sender
            .run_sequence(&requests, &mut file_buf, &mut print_buf)
            .await
            .unwrap();
        server.abort();

        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 2);
        for raw in seen.iter() {
            let (_, body) = split_wire(raw);
            assert!(body.is_empty(), "bodyless GET/DELETE sent a body: {body:?}");
        }
    }

    #[tokio::test]
    async fn dry_run_checks_multipart_file_next_to_request_file_and_names_its_size() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let dir = test_dir("multipart-dry-run");
        let nested = dir.join("nested");
        std::fs::create_dir_all(&nested).unwrap();
        std::fs::write(nested.join("picture.png"), vec![0xABu8; 4097]).unwrap();

        let spec = multipart_spec(&format!("https://127.0.0.1:{port}/v1/files"), "picture.png");
        let req_path = write_spec(&nested, "upload.json", &spec);
        let out_path = dir.join("results.jsonl");
        let make_args = |paths: Vec<PathBuf>| Args {
            credential: "oauth:anthropic:test-account".into(),
            host: "127.0.0.1".into(),
            out: out_path.clone(),
            dry_run: true,
            subc: Some(dir.join("no-such-subc-connection.json")),
            credentials_module: "claustrum".into(),
            requests: paths,
        };

        let mut print = Vec::new();
        run_with(
            make_args(vec![req_path.clone()]),
            |_| Ok("dry-run-handle-SECRET-999".to_owned()),
            &mut print,
        )
        .await
        .expect("dry run with existing relative multipart file succeeds");
        let printed = String::from_utf8(print).unwrap();
        assert!(printed.contains("multipart file"), "{printed}");
        assert!(printed.contains("4097 bytes"), "{printed}");
        assert!(!printed.contains("dry-run-handle-SECRET-999"));
        assert!(!out_path.exists(), "dry run wrote --out");

        // Both body and multipart: refused before the handle lookup.
        let mut both = spec.clone();
        both.body = Some("{}".into());
        let both_path = write_spec(&nested, "both.json", &both);
        let err = run_with(
            make_args(vec![both_path]),
            |_| panic!("handle lookup must not run before all files are validated"),
            &mut Vec::new(),
        )
        .await
        .unwrap_err();
        assert!(err.contains("body and multipart"), "{err}");

        // Missing file: refused before the handle lookup too.
        let missing = multipart_spec(
            &format!("https://127.0.0.1:{port}/v1/files"),
            "no-such-picture.png",
        );
        let missing_path = write_spec(&nested, "missing.json", &missing);
        let err = run_with(
            make_args(vec![req_path, missing_path]),
            |_| panic!("handle lookup must not run before all files are validated"),
            &mut Vec::new(),
        )
        .await
        .unwrap_err();
        assert!(err.contains("no-such-picture.png"), "{err}");
        assert!(!out_path.exists());
        assert!(
            tokio::time::timeout(Duration::from_millis(150), listener.accept())
                .await
                .is_err(),
            "multipart dry run opened a TCP connection"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
