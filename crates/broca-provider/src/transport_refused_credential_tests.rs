use super::*;
use crate::credential_refresh::{RefreshFuture, RefreshedCredential, RejectedRefresh};

// Published in https://github.com/anthropics/claude-code/issues/9635 (also 4007 and 13350).
const REVOKED_SIGN_IN_BODY: &str = r#"{"type":"error","error":{"type":"permission_error","message":"OAuth token has been revoked. Please obtain a new token."},"request_id":"req_011CUAKgUxBP9eeZPv6Bkcw2"}"#;

/// A vault that hands out `fresh` for every refresh request, recording the HTTP status it was told of.
struct RecordingRefresher {
    fresh: Option<&'static str>,
    reported: Mutex<Vec<u16>>,
    unrecovered: Mutex<Vec<u16>>,
}

impl super::super::CredentialRefresher for RecordingRefresher {
    fn refresh_rejected(&self, status: u16) -> RefreshFuture<'_, RefreshedCredential> {
        self.reported.lock().unwrap().push(status);
        Box::pin(async {
            let Some(token) = self.fresh else {
                return RejectedRefresh::NeedsReauth;
            };
            RejectedRefresh::Token(RefreshedCredential {
                hosts: Default::default(),
                account_ref: None,
                auth: AuthHandle::Bearer(token.into()),
                evidence: super::super::CredentialRefresh {
                    vault_op: "get_scoped".into(),
                    min_ttl_ms: None,
                    force_refresh: false,
                    record_version: Some(2),
                    reason: Some(super::super::CredentialRefresh::REASON_REJECTED.into()),
                },
            })
        })
    }

    fn note_unrecovered_rejection(&self, status: u16) {
        self.unrecovered.lock().unwrap().push(status);
    }
}

fn claude_provider(
    server: &ScriptedServer,
    fresh: Option<&'static str>,
) -> (LiveProvider<AnthropicMessages>, Arc<RecordingRefresher>) {
    let mut frozen = frozen_config_for_family(WireFamilyId::AnthropicMessages, "model");
    frozen.base_url = Some(server.url.clone());
    let refresher = Arc::new(RecordingRefresher {
        fresh,
        reported: Mutex::default(),
        unrecovered: Mutex::default(),
    });
    let provider = LiveProvider::new(
        AnthropicMessages,
        frozen,
        AuthHandle::Bearer("revoked-test-token".into()),
    )
    .with_credential_refresher(refresher.clone());
    (provider, refresher)
}

fn forbidden(body: &'static str) -> ScriptResponse {
    ScriptResponse::Http {
        status: 403,
        headers: Vec::new(),
        body: body.as_bytes(),
    }
}

/// The vault can't renew a sign-in that was revoked: it is told, and the step ends as a sign-in
/// failure, on which the run pauses.
#[tokio::test]
async fn a_revoked_claude_sign_in_tells_the_vault_and_asks_for_a_new_one() {
    let server = ScriptedServer::start(vec![forbidden(REVOKED_SIGN_IN_BODY)]).await;
    let (provider, refresher) = claude_provider(&server, None);
    let events = collect_step_events(&provider, CancellationToken::new(), None).await;
    let error = terminal_error(&events);
    assert_eq!(error.class, ErrorClass::Auth);
    assert_eq!(error.status, Some(403));
    assert!(
        error.message.contains("re-authenticate"),
        "{}",
        error.message
    );
    assert_eq!(*refresher.reported.lock().unwrap(), [403]);
    assert_eq!(server.request_bodies().len(), 1);
}

/// A fresh token is sent once. When that one is refused as revoked too, the step ends, and its
/// rejection is left for the run's end to report.
#[tokio::test]
async fn a_revoked_claude_token_is_replaced_once() {
    let server = ScriptedServer::start(vec![forbidden(REVOKED_SIGN_IN_BODY); 3]).await;
    let (provider, refresher) = claude_provider(&server, Some("fresh-test-token"));
    let events = collect_step_events(&provider, CancellationToken::new(), None).await;
    assert_eq!(terminal_error(&events).class, ErrorClass::Auth);
    assert_eq!(*refresher.reported.lock().unwrap(), [403]);
    assert_eq!(*refresher.unrecovered.lock().unwrap(), [403]);
    assert_eq!(server.request_bodies().len(), 2);
}

/// A 403 about what a valid sign-in may do doesn't touch the credential.
#[tokio::test]
async fn every_other_claude_403_leaves_the_sign_in_alone() {
    for body in [
        r#"{"type":"error","error":{"type":"permission_error","message":"Your API key does not have permission to use the specified resource."}}"#,
        r#"{"type":"error","error":{"type":"permission_error","message":"Request quoted: OAuth token has been revoked. Please obtain a new token."}}"#,
        r#"{"type":"error","error":{"type":"permission_error","message":"OAuth token has been revoked."}}"#,
        r#"{"type":"error","error":{"type":"forbidden","message":"OAuth token has been revoked. Please obtain a new token."}}"#,
    ] {
        let server = ScriptedServer::start(vec![forbidden(body)]).await;
        let (provider, refresher) = claude_provider(&server, Some("fresh-test-token"));
        let events = collect_step_events(&provider, CancellationToken::new(), None).await;
        assert_eq!(
            terminal_error(&events).class,
            ErrorClass::Permanent,
            "{body}"
        );
        assert!(refresher.reported.lock().unwrap().is_empty(), "{body}");
        assert_eq!(server.request_bodies().len(), 1, "{body}");
    }
}

#[test]
fn a_revoked_sign_in_needs_its_family_and_status() {
    let classify = |family, status| {
        super::super::classify_http_error_in_family(
            status,
            REVOKED_SIGN_IN_BODY,
            None,
            None,
            Some(family),
            None,
        )
    };
    let revoked = classify(WireFamilyId::AnthropicMessages, 403);
    assert!(super::super::is_rejected_token(&revoked));
    assert_eq!(revoked.provider_code.as_deref(), Some("permission_error"));
    for (family, status) in [
        (WireFamilyId::OpenAiChat, 403),
        (WireFamilyId::AnthropicMessages, 400),
        (WireFamilyId::AnthropicMessages, 404),
    ] {
        let error = classify(family, status);
        assert_eq!(error.class, ErrorClass::Permanent, "{family:?} {status}");
        assert!(!super::super::is_rejected_token(&error));
    }
}

// Published in https://github.com/droidrun/mobilerun/issues/28.
const DEEPSEEK_REFUSED_KEY_BODY: &str = r#"{"error":{"message":"Authentication Fails, Your api key: ****0000 is invalid","type":"authentication_error","param":null,"code":"invalid_request_error"}}"#;

/// A refused key ends the step as a sign-in failure, on which the run pauses until there is a new
/// key, and the vault is told about it.
#[tokio::test]
async fn a_refused_deepseek_key_tells_the_vault_and_asks_for_a_new_one() {
    let server = ScriptedServer::start(vec![ScriptResponse::Http {
        status: 401,
        headers: Vec::new(),
        body: DEEPSEEK_REFUSED_KEY_BODY.as_bytes(),
    }])
    .await;
    let mut frozen = openai_chat_frozen_config("deepseek-chat");
    frozen.base_url = Some(server.url.clone());
    let refresher = Arc::new(RecordingRefresher {
        fresh: None,
        reported: Mutex::default(),
        unrecovered: Mutex::default(),
    });
    let provider = LiveProvider::new(
        OpenAiChat,
        frozen,
        AuthHandle::Bearer("refused-test-key".into()),
    )
    .with_credential_refresher(refresher.clone());
    let events = collect_step_events(&provider, CancellationToken::new(), None).await;
    let error = terminal_error(&events);
    assert_eq!(error.class, ErrorClass::Auth);
    assert_eq!(error.status, Some(401));
    assert_eq!(error.provider_code.as_deref(), Some("authentication_error"));
    assert_eq!(*refresher.reported.lock().unwrap(), [401]);
    assert_eq!(server.request_bodies().len(), 1);
}

#[test]
fn a_generic_code_gives_way_only_to_a_refused_keys_type_and_status() {
    let classify = |status, body: &str| {
        super::super::classify_http_error_in_family(
            status,
            body,
            None,
            None,
            Some(WireFamilyId::OpenAiChat),
            None,
        )
    };
    let other_status = classify(400, DEEPSEEK_REFUSED_KEY_BODY);
    assert_eq!(other_status.class, ErrorClass::Permanent);
    let other_type = classify(
        401,
        &DEEPSEEK_REFUSED_KEY_BODY.replace("authentication_error", "invalid_request_error"),
    );
    assert_eq!(other_type.class, ErrorClass::Permanent);
    let own_code = classify(
        401,
        &DEEPSEEK_REFUSED_KEY_BODY.replace(
            r#""code":"invalid_request_error""#,
            r#""code":"billing_exhausted""#,
        ),
    );
    assert_eq!(own_code.class, ErrorClass::Permanent);
    assert_eq!(own_code.provider_code.as_deref(), Some(BILLING_EXHAUSTED));
}
