use std::path::{Path, PathBuf};

use cortexkit_role_llm_runner::{
    awaits::AwaitParty,
    errors::{self, causes, CatalogWithdrawnDetail},
    read::{LastRunError, LastRunState},
    run::{states, RunError, RunResult, RunStatus},
    send::{SendReply, SendState, REASON_CATALOG_WITHDRAWN},
    subscribe::SubscribeEvent,
};
use fusiform_protocol::{
    read_catalog_trust, CatalogGetResponse, CatalogTrust, CatalogTrustState, CatalogTrustStatus,
    CatalogUse, RefusalKind, StatusResponse, CODE_CATALOG_WITHDRAWN,
};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/catalog-trust")
        .join(name)
}

fn sample<T: DeserializeOwned>(name: &str) -> T {
    let bytes = std::fs::read(fixture(name)).unwrap_or_else(|err| panic!("{name}: {err}"));
    serde_json::from_slice(&bytes).unwrap_or_else(|err| panic!("{name}: {err}"))
}

fn trust_file(name: &str) -> CatalogTrust {
    read_catalog_trust(&fixture(name)).unwrap_or_else(|err| panic!("{name}: {err}"))
}

fn status_trust(name: &str) -> CatalogTrustStatus {
    sample::<StatusResponse>(name)
        .trust
        .unwrap_or_else(|| panic!("{name}: missing trust"))
}

#[test]
fn shared_catalog_trust_samples_replay_through_fusiform_protocol() {
    use CatalogTrustState::{FirstReleasePending, Verified, Withdrawn};

    let verified = trust_file("verified-file.json");
    let withdrawn = trust_file("withdrawn-file.json");
    let pending = trust_file("first-release-pending-file.json");
    let recovered = trust_file("recovered-file.json");
    let restored = trust_file("restored-file-after.json");
    let upgraded = trust_file("upgraded-file.json");
    for (record, state, status) in [
        (&verified, Verified, "verified-status.json"),
        (&withdrawn, Withdrawn, "withdrawn-status.json"),
        (
            &pending,
            FirstReleasePending,
            "first-release-pending-status.json",
        ),
        (&recovered, Verified, "recovered-status.json"),
        (&restored, Verified, "restored-status.json"),
        (&upgraded, Verified, "upgraded-status.json"),
    ] {
        assert_eq!(record.state, state, "{status}");
        assert_eq!(
            status_trust(status),
            CatalogTrustStatus {
                trust: record.clone(),
                proof_pending: false
            },
            "{status}"
        );
    }

    assert_eq!(trust_file("restored-file-before.json"), verified);
    assert_ne!(recovered.id, verified.id);
    assert_ne!(recovered.id, withdrawn.id);
    assert_ne!(restored.id, verified.id);
    assert_ne!(restored.id, recovered.id);
    assert_eq!(
        status_trust("proof-pending-status.json"),
        CatalogTrustStatus {
            trust: restored,
            proof_pending: true
        }
    );

    let reply: CatalogGetResponse = sample("catalog-get.json");
    assert_eq!(reply.trust_id.as_deref(), Some(verified.id.as_str()));
    assert_eq!(
        verified.permits(reply.trust_id.as_deref()),
        CatalogUse::Current
    );
    assert_eq!(
        recovered.permits(reply.trust_id.as_deref()),
        CatalogUse::Refresh
    );
    assert_eq!(verified.permits(None), CatalogUse::Refresh);
    assert_eq!(
        withdrawn.permits(Some(&withdrawn.id)),
        CatalogUse::Withdrawn
    );
    assert_eq!(upgraded.since_ms, 0);
    assert_eq!(upgraded.permits(None), CatalogUse::Current);
    assert_eq!(pending.permits(Some(&pending.id)), CatalogUse::Refresh);

    let refusal: Value = sample("withdrawn-catalog-get.json");
    assert_eq!(refusal["code"], CODE_CATALOG_WITHDRAWN);
    assert_eq!(
        RefusalKind::of(refusal["code"].as_str().unwrap()),
        RefusalKind::RetryWhenTrusted
    );
    let detail: fusiform_protocol::CatalogWithdrawnDetail =
        serde_json::from_value(refusal["detail"].clone()).unwrap();
    assert_eq!(detail.trust, withdrawn);
    assert_eq!(serde_json::to_value(detail).unwrap(), refusal["detail"]);
}

fn decode<T: DeserializeOwned>(name: &str, value: &Value) -> T {
    serde_json::from_value(value.clone()).unwrap_or_else(|err| panic!("{name}: {err}"))
}

fn round_trip<T: DeserializeOwned + Serialize>(name: &str, value: &Value) -> T {
    let decoded: T = decode(name, value);
    assert_eq!(&serde_json::to_value(&decoded).unwrap(), value, "{name}");
    decoded
}

#[test]
fn shared_runner_refusal_samples_use_the_published_detail_and_retry_classifier() {
    let vectors: Value = sample("catalog-withdrawn.json");
    for (group, causes) in [
        (
            "refused_sends",
            [
                None,
                Some(causes::TRUST_RECORD_UNREADABLE),
                Some(causes::MODEL_LIST_REFRESH_FAILED),
            ]
            .as_slice(),
        ),
        (
            "refused_side_questions",
            [Some(causes::MODEL_LIST_REPLACED)].as_slice(),
        ),
    ] {
        let cases = vectors[group].as_array().unwrap();
        assert_eq!(cases.len(), causes.len(), "{group}");
        for (case, expected_cause) in cases.iter().zip(causes) {
            let name = case["name"].as_str().unwrap();
            let code = case["code"].as_str().unwrap();
            assert_eq!(code, errors::CATALOG_WITHDRAWN, "{name}");
            assert!(errors::is_retryable(code), "{name}");
            assert!(!errors::is_wait(code), "{name}");
            assert_eq!(case["retryable"], errors::is_retryable(code), "{name}");
            let detail: CatalogWithdrawnDetail = round_trip(name, &case["detail"]);
            assert_eq!(detail.cause.as_deref(), *expected_cause, "{name}");
        }
    }
}

#[test]
fn shared_runner_end_samples_replay_through_the_published_readers() {
    let vectors: Value = sample("catalog-withdrawn.json");
    let runs = vectors["runs"].as_array().unwrap();
    let expected = [
        (None, false),
        (None, true),
        (Some(causes::MODEL_LIST_REPLACED), true),
        (Some(causes::TRUST_RECORD_UNREADABLE), true),
        (Some(causes::MODEL_LIST_REFRESH_FAILED), false),
    ];
    assert_eq!(runs.len(), expected.len());
    for (case, (cause, ran)) in runs.iter().zip(expected) {
        let name = case["name"].as_str().unwrap();
        let status: RunStatus = round_trip(name, &case["status"]);
        let result: RunResult = round_trip(name, &case["result"]);
        let head: LastRunState = round_trip(name, &case["head"]);
        let event: SubscribeEvent = round_trip(name, &case["subscribe"]);
        // These older summaries omit cause even when the terminal error has one.
        // Accepting them as input does not establish what a runner should emit.
        let summary: LastRunError = decode(name, &case["last_run_error"]);
        assert_eq!(summary.cause, None, "{name}");
        assert_eq!(
            summary.provider_code.as_deref(),
            Some(errors::provider_codes::CATALOG_WITHDRAWN),
            "{name}"
        );

        assert_eq!(status.state, states::ERROR, "{name}");
        assert_eq!(status.state, result.state, "{name}");
        assert!(
            status.awaits_consistent() && result.awaits_consistent(),
            "{name}"
        );
        assert_eq!(status.error, result.error, "{name}");
        assert_eq!(status.usage, result.usage, "{name}");
        assert_eq!(status.usage.is_some(), ran, "{name}");

        let error = status.error.as_ref().unwrap();
        assert_eq!(error.class, errors::TRANSIENT, "{name}");
        assert_eq!(
            error.provider_code,
            errors::provider_codes::CATALOG_WITHDRAWN,
            "{name}"
        );
        assert_eq!(error.cause.as_deref(), cause, "{name}");
        assert_eq!(
            (error.retry_after_secs, error.resets_at_ms),
            (None, None),
            "{name}"
        );
        let awaits = errors::ending_awaits(error, 1_790_000_000_000);
        assert_eq!(awaits.party, AwaitParty::Caller, "{name}");
        assert_eq!(awaits.next_ms, None, "{name}");
        assert_eq!(status.awaits, Some(awaits), "{name}");
        assert_eq!(status.awaits, result.awaits, "{name}");
        assert_eq!(status.awaits, head.awaits, "{name}");
        assert_eq!(status.awaits, event.awaits().unwrap(), "{name}");

        assert_eq!(case.get("send_status").is_some(), !ran, "{name}");
        if let Some(send_status) = case.get("send_status") {
            let reply: SendReply = round_trip(name, send_status);
            assert_eq!(reply.send_state(), SendState::NotDelivered, "{name}");
            assert_eq!(
                reply.reason.as_deref(),
                Some(REASON_CATALOG_WITHDRAWN),
                "{name}"
            );
            assert_eq!(
                reply.run_id.as_deref(),
                Some(result.run_id.as_str()),
                "{name}"
            );
            assert!(reply.delivered.is_none(), "{name}");
        }
    }
}

#[test]
fn pending_after_reset_has_distinct_wire_errors_for_frozen_and_unmarked_work() {
    // The catalog's pending samples cover only the file and status wire shape.
    // After a reset, frozen work must report replacement; work without an id
    // sees ordinary catalog unavailability instead.
    let replaced = RunError::new(
        errors::TRANSIENT,
        "The model list changed while this run was active.",
        errors::provider_codes::CATALOG_WITHDRAWN,
    )
    .with_cause(causes::MODEL_LIST_REPLACED);
    let unavailable = RunError::new(
        errors::TRANSIENT,
        "broca could not start a run for your message right now. Try again.",
        errors::TRANSIENT,
    );

    for (error, code, cause) in [
        (
            &replaced,
            errors::provider_codes::CATALOG_WITHDRAWN,
            Some(causes::MODEL_LIST_REPLACED),
        ),
        (&unavailable, errors::TRANSIENT, None),
    ] {
        let body = serde_json::to_value(error).unwrap();
        assert_eq!(body["provider_code"], code);
        assert_eq!(
            body.get("cause").map(|value| value.as_str().unwrap()),
            cause
        );
        let decoded: RunError = decode("pending after reset", &body);
        assert_eq!(&decoded, error);
        let awaits = errors::ending_awaits(&decoded, 42);
        assert_eq!(awaits.party, AwaitParty::Caller);
        assert_eq!(awaits.next_ms, None);
    }

    let summary = LastRunError::new(errors::TRANSIENT)
        .with_provider_code(errors::provider_codes::CATALOG_WITHDRAWN)
        .with_cause(causes::MODEL_LIST_REPLACED);
    let body = serde_json::to_value(&summary).unwrap();
    assert_eq!(body["cause"], causes::MODEL_LIST_REPLACED);
    assert_eq!(
        decode::<LastRunError>("replacement summary", &body),
        summary
    );

    let detail = CatalogWithdrawnDetail::new().with_cause(causes::MODEL_LIST_REPLACED);
    let body = serde_json::to_value(&detail).unwrap();
    assert_eq!(
        body,
        serde_json::json!({"cause": causes::MODEL_LIST_REPLACED})
    );
    assert_eq!(
        decode::<CatalogWithdrawnDetail>("stale fork base", &body),
        detail
    );
}
