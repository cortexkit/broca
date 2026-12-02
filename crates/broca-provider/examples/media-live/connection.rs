use std::path::PathBuf;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use broca_module_serve::claude_code_identity;
use broca_protocol::BindIdentity;
use broca_provider::{
    spec::WireFamilyId,
    wire::{AuthHandle, FrozenRenderConfig, HttpRequest},
    ProviderHttpClient,
};
use serde_json::Value;

pub fn subc_path() -> PathBuf {
    std::env::var_os("BROCA_LIVE_SUBC")
        .or_else(|| std::env::var_os("SUBC_SOCKET"))
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(std::env::var_os("HOME").unwrap_or_default())
                .join(".local/share/cortexkit/run/subc-connection.json")
        })
}

pub fn identity(probe: &'static str) -> Result<BindIdentity, &'static str> {
    Ok(BindIdentity::new(
        std::env::current_dir().map_err(|_| "working_directory_unavailable")?,
        probe,
        probe,
    ))
}

pub fn oauth_config(
    credential: &str,
    frozen: &FrozenRenderConfig,
    identity: &BindIdentity,
    install_id: &str,
    account_id: Option<&str>,
) -> Result<FrozenRenderConfig, &'static str> {
    let mut resolved = frozen.clone();
    resolved.claude_code_persona = Some(
        claude_code_identity::fresh_persona(install_id, account_id, credential, identity, None, 1)
            .map_err(|_| "oauth_persona_unavailable")?,
    );
    Ok(resolved)
}

pub fn auth(
    family: WireFamilyId,
    credential: Option<&str>,
    token: String,
    session_id: &'static str,
) -> Result<AuthHandle, &'static str> {
    if family == WireFamilyId::OpenAiResponsesChatgpt {
        let claims = token
            .split('.')
            .nth(1)
            .ok_or("invalid_chatgpt_credential")?;
        let bytes = URL_SAFE_NO_PAD
            .decode(claims)
            .map_err(|_| "invalid_chatgpt_credential")?;
        let claims: Value =
            serde_json::from_slice(&bytes).map_err(|_| "invalid_chatgpt_credential")?;
        let account = claims
            .pointer("/https:~1~1api.openai.com~1auth/chatgpt_account_id")
            .and_then(Value::as_str)
            .ok_or("chatgpt_account_missing")?;
        return Ok(AuthHandle::Headers(vec![
            ("authorization".into(), format!("Bearer {token}")),
            ("ChatGPT-Account-Id".into(), account.into()),
            ("session-id".into(), session_id.into()),
        ]));
    }
    if credential.is_some_and(|name| name.starts_with("apikey:")) {
        let header = match family {
            WireFamilyId::AnthropicMessages => Some("x-api-key"),
            WireFamilyId::Gemini => Some("x-goog-api-key"),
            _ => None,
        };
        if let Some(header) = header {
            return Ok(AuthHandle::ApiKeyHeader {
                header: header.into(),
                value: token,
            });
        }
    }
    Ok(AuthHandle::Bearer(token))
}

pub async fn post(
    client: &ProviderHttpClient,
    request: HttpRequest,
) -> Result<reqwest::Response, &'static str> {
    let url = reqwest::Url::parse(&request.url).map_err(|_| "invalid_request_url")?;
    let mut builder = client
        .for_host(url.host_str() == Some("api.anthropic.com"))
        .post(url);
    for (name, value) in &request.headers {
        builder = builder.header(name, value);
    }
    builder
        .body(request.body)
        .send()
        .await
        .map_err(|_| "transport_failed")
}
