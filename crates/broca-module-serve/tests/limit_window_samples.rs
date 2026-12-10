//! Capture terminal usage-limit replies from the in-process module's serve connection.
#![cfg(all(debug_assertions, feature = "test-clock"))]

mod delivery_rig;

use broca_protocol::{NormalizedEvent, ProviderControl};
use broca_provider::spec::WireFamilyId;
use broca_provider::transport::{classify_account_limit_exhausted, classify_http_error};
use broca_provider::wire::ResponseHeaders;
use delivery_rig::{result, Rig, Step};
use serde_json::json;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};
use subc_protocol::FrameType;

const ANTHROPIC_BODY: &str = r#"{"type":"error","error":{"type":"rate_limit_error","message":"This request would exceed your account's rate limit."}}"#;
const CHATGPT_BODY: &str = r#"{"error":{"type":"usage_limit_reached","message":"The usage limit has been reached","plan_type":"pro","resets_at":1800000840}}"#;

fn capture(name: &str, bytes: &[u8]) {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/samples/limit-window-v1")
        .join(name);
    if std::env::var_os("BROCA_UPDATE_GOLDEN").is_some() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, bytes).unwrap();
    }
    assert_eq!(
        std::str::from_utf8(bytes).unwrap(),
        std::fs::read_to_string(path).unwrap(),
        "{name}"
    );
}

async fn capture_wall(
    name: &str,
    family: WireFamilyId,
    headers: &[(&str, &str)],
    body: &str,
    window: Option<&str>,
) {
    let error = classify_account_limit_exhausted(
        family,
        429,
        &ResponseHeaders::new(headers.iter().copied()),
        body,
        UNIX_EPOCH,
        classify_http_error(429, body, None, None),
    );
    assert!(error.is_account_limit_exhausted(), "{error:?}");
    let mut rig = Rig::start_with_idle_ttl(name, Duration::from_millis(100)).await;
    std::fs::write(rig.dir.join("test-clock"), br#"{"now_ms":1800000000000}"#).unwrap();
    rig.registry().set_retention_service(Arc::new(
        broca_module::retention::RetentionService::new(
            &rig.dir,
            Arc::new(broca_core::FileLeaseStore::new(rig.dir.join("leases"))),
        )
        .unwrap(),
    ));
    rig.script.push(&[Step::Text("ready")]);
    let sent = rig
        .send("bootstrap", "prepare a synthetic session", None)
        .await;
    assert_eq!(sent.header.ty, FrameType::Response);
    let bootstrap = result(&sent)["run_id"].as_str().unwrap().to_owned();
    rig.wait_idle().await;
    rig.wait_closed().await;

    rig.script
        .normalized_steps
        .lock()
        .unwrap()
        .push_back(vec![NormalizedEvent::Control(ProviderControl::Error {
            error,
            retries_used: 0,
        })]);
    let sent = rig.send(name, "synthetic question", None).await;
    assert_eq!(sent.header.ty, FrameType::Response);
    let run = result(&sent)["run_id"].as_str().unwrap().to_owned();
    rig.wait_idle().await;
    rig.wait_closed().await;
    let status = rig
        .request(7, json!({"method":"run.status","params":{"run_id":run}}))
        .await;
    let head = rig
        .request(7, json!({"method":"session.head","params":{}}))
        .await;
    assert_eq!(status.header.ty, FrameType::Response);
    assert_eq!(head.header.ty, FrameType::Response);
    let status_body = result(&status);
    let head_body = result(&head);
    rig.finish().await;

    assert_eq!(status_body["state"], "error");
    assert_eq!(head_body["last_run_state"]["run_id"], run);
    assert_eq!(head_body["last_run_state"]["state"], "error");
    let run_error = &status_body["error"];
    let head_error = &head_body["last_run_error"];
    assert_eq!(run_error["provider_code"], "account_limit_exhausted");
    for field in ["provider_code", "class", "resets_at_ms", "retry_after_secs"] {
        assert_eq!(
            run_error.get(field),
            head_error.get(field),
            "{name}: {field}"
        );
    }
    let expected = window.map(serde_json::Value::from);
    assert_eq!(
        run_error.get("limit_window"),
        expected.as_ref(),
        "{name}: run.status"
    );
    assert_eq!(
        head_error.get("limit_window"),
        expected.as_ref(),
        "{name}: session.head"
    );
    let awaits = &status_body["awaits"];
    assert_eq!(awaits, &head_body["last_run_state"]["awaits"]);
    assert_eq!(awaits["since_ms"], 1_800_000_000_000_u64);
    capture(&format!("{name}.run_status.json"), &status.body);
    let mut normalized = delivery_rig::normalize_cursor_digests(
        &head.body,
        head_body["incarnation"].as_str().unwrap(),
    );
    for field in ["lineage_id", "incarnation"] {
        if let Some(value) = head_body[field].as_str() {
            normalized = normalized.replace(value, "00000000000000000000000000000001");
        }
    }
    for (field, fixed) in [
        ("updated_at", 1_800_000_000_000_u64),
        ("history_version", 1),
    ] {
        if let Some(value) = head_body[field].as_u64().filter(|value| *value > 0) {
            normalized = normalized.replace(
                &format!("\"{field}\":{value}"),
                &format!("\"{field}\":{fixed}"),
            );
        }
    }
    normalized = normalized
        .replace(&run, "sample-limit-run")
        .replace(&bootstrap, "sample-bootstrap-run")
        .replace("@CURSOR_DIGEST@", "0000000000000000");
    capture(&format!("{name}.session_head.json"), normalized.as_bytes());
}

#[tokio::test]
async fn limit_window_reader_samples() {
    capture_wall(
        "claude-five-hour",
        WireFamilyId::AnthropicMessages,
        &[
            ("anthropic-ratelimit-unified-status", "rejected"),
            ("anthropic-ratelimit-unified-reset", "1800000840"),
            (
                "anthropic-ratelimit-unified-representative-claim",
                "five_hour",
            ),
        ],
        ANTHROPIC_BODY,
        Some("five_hour"),
    )
    .await;
    capture_wall(
        "chatgpt-seven-day",
        WireFamilyId::OpenAiResponsesChatgpt,
        &[
            ("x-codex-primary-used-percent", "100"),
            ("x-codex-primary-window-minutes", "10080"),
            ("x-codex-secondary-used-percent", "0"),
            ("x-codex-secondary-window-minutes", "0"),
        ],
        CHATGPT_BODY,
        Some("seven_day"),
    )
    .await;
}

#[tokio::test]
async fn limit_window_unknown_reply_bytes() {
    capture_wall(
        "unknown-window",
        WireFamilyId::OpenAiResponsesChatgpt,
        &[],
        CHATGPT_BODY,
        None,
    )
    .await;
}
