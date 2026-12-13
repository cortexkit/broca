use super::{run_outcome, terminal_reports};
use broca_core::Provider;
use broca_protocol::{
    CallOptions, ErrorClass, NormalizedEvent, ProviderControl, RunFinishReason, StepContext, StepId,
};
use broca_provider::families::{frozen_config_for_family, Gemini, GoogleCodeAssist};
use broca_provider::spec::WireFamilyId;
use broca_provider::wire::{AuthHandle, WireFamily};
use broca_provider::LiveProvider;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

fn permission_denied(details: Value) -> Value {
    json!({"error": {
        "code": 403,
        "status": "PERMISSION_DENIED",
        "message": "Access denied",
        "details": details,
    }})
}

fn policy_denial() -> Value {
    permission_denied(json!([{
        "@type": "type.googleapis.com/google.rpc.ErrorInfo",
        "reason": "TOS_VIOLATION",
        "domain": "cloudcode-pa.googleapis.com",
        "metadata": {},
    }]))
}

async fn assert_google_denial<F: WireFamily + 'static>(
    family: F,
    id: WireFamilyId,
    http_status: u16,
    body: String,
    expected_code: &str,
) {
    let (http_status_line, content_type) = if http_status == 403 {
        ("403 Forbidden", "application/json")
    } else {
        ("200 OK", "text/event-stream")
    };
    let response = format!(
        "HTTP/1.1 {http_status_line}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut frozen = frozen_config_for_family(id, "gemini-test");
    frozen.base_url = Some(format!("http://{}", listener.local_addr().unwrap()));
    frozen.project_id = Some("test-project".into());
    let requests = Arc::new(AtomicUsize::new(0));
    let served = requests.clone();
    let server = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            let mut length = 0;
            loop {
                let mut line = String::new();
                assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':') {
                    if name.eq_ignore_ascii_case("content-length") {
                        length = value.trim().parse().unwrap();
                    }
                }
            }
            stream.read_exact(&mut vec![0; length]).await.unwrap();
            served.fetch_add(1, Ordering::Relaxed);
            stream
                .get_mut()
                .write_all(response.as_bytes())
                .await
                .unwrap();
        }
    });
    let provider = LiveProvider::new(family, frozen, AuthHandle::None);
    let mut opts = CallOptions::new(Vec::new());
    opts.step_context = Some(StepContext {
        session_address: None,
        credential_id: None,
        account_ref: None,
        run_id: "google-denial".into(),
        step_index: 1,
        max_output_tokens: None,
    });
    let mut step = provider.step(StepId(1), &opts).await;
    let terminal = tokio::time::timeout(Duration::from_secs(10), async {
        let mut terminal = None;
        while let Some(event) = step.recv().await {
            if let NormalizedEvent::Control(ProviderControl::Error {
                error,
                retries_used,
            }) = event
            {
                assert!(terminal.replace((error, retries_used)).is_none());
            }
        }
        terminal
    })
    .await;
    server.abort();
    let (error, retries_used) = terminal.expect("the step ends").expect("provider error");
    assert_eq!(requests.load(Ordering::Relaxed), 1);
    assert_eq!(retries_used, 0);
    assert_eq!(error.class, ErrorClass::Permanent);
    assert_eq!(error.status, Some(403));

    let provider_code = error.provider_code.clone();
    let (method, credential_id) = if id == WireFamilyId::GoogleCodeAssist {
        ("antigravity", "antigravity:google:fixture")
    } else {
        ("apikey", "apikey:google:fixture")
    };
    let reports = terminal_reports(
        method,
        credential_id,
        "routed",
        run_outcome(RunFinishReason::Error, None),
        error,
        Some(http_status),
    )
    .await;
    let mut expected = vec!["attempt", "attempt"];
    if expected_code == "TOS_VIOLATION" {
        expected.push("credential_refused");
    }
    expected.push("run_finished");
    assert_eq!(
        reports
            .iter()
            .map(|report| report["kind"].as_str().unwrap())
            .collect::<Vec<_>>(),
        expected,
        "transport provider code: {provider_code:?}"
    );
    assert_eq!(provider_code.as_deref(), Some(expected_code));
    if expected_code == "TOS_VIOLATION" {
        assert_eq!(reports[2]["credential_id"], credential_id);
        assert_eq!(reports[2]["provider_code"], "TOS_VIOLATION");
        assert!(reports[2].get("retry_at_ms").is_none());
    }
}

#[tokio::test]
async fn http_error_reports_google_policy_refusal_but_not_plain_permission_denied() {
    let mut plain = permission_denied(json!([{
        "@type": "type.googleapis.com/google.rpc.ErrorInfo",
        "reason": "MODEL_NOT_ALLOWED",
    }, {
        "@type": "type.googleapis.com/google.rpc.DebugInfo",
        "reason": "TOS_VIOLATION",
    }]));
    plain["error"]["message"] = json!("Access denied (TOS_VIOLATION)");
    assert_google_denial(
        GoogleCodeAssist,
        WireFamilyId::GoogleCodeAssist,
        403,
        plain.to_string(),
        "PERMISSION_DENIED",
    )
    .await;
    assert_google_denial(
        GoogleCodeAssist,
        WireFamilyId::GoogleCodeAssist,
        403,
        policy_denial().to_string(),
        "TOS_VIOLATION",
    )
    .await;
}

#[tokio::test]
async fn in_band_error_reports_google_policy_refusal() {
    assert_google_denial(
        Gemini,
        WireFamilyId::Gemini,
        200,
        format!("data: {}\n\n", policy_denial()),
        "TOS_VIOLATION",
    )
    .await;
}

#[tokio::test]
async fn wrapped_in_band_error_reports_google_policy_refusal() {
    assert_google_denial(
        GoogleCodeAssist,
        WireFamilyId::GoogleCodeAssist,
        200,
        format!("data: {}\n\n", json!({"response": policy_denial()})),
        "TOS_VIOLATION",
    )
    .await;
}
