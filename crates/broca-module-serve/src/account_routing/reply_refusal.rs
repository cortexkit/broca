use super::*;

pub(super) fn classify(
    error: ErrorBodyView,
    received_at_ms: u64,
    log_message: bool,
) -> AccountForOutcome {
    let mismatch =
        broca_protocol::error::spending_placement_changed(&error.code, error.detail.as_ref());
    // Routing can echo account or pricing information in a spending refusal or a replay.
    let log_message = log_message && !mismatch && error.code != SPEND_LIMIT_REACHED;
    tracing::info!(
        target: "accounts",
        code = %error.code,
        error_message = error.message.as_deref().filter(|_| log_message).unwrap_or("<none>"),
        "route.account_for refusal",
    );
    if mismatch {
        // Keep the opaque refusal detail, but a final refusal never tells a caller when to retry.
        let decision_id = error
            .detail
            .as_ref()
            .and_then(|detail| detail["decision_id"].as_str())
            .map(str::to_owned);
        return AccountForOutcome::Refused(AccountSelectionRefusal {
            routing_code: error.code,
            retry_after_s: None,
            resets_at_ms: None,
            routing_detail: error.detail.map(Box::new),
            decision_id,
            class: ErrorClass::Permanent,
        });
    }
    let detail = if error.code == SPEND_LIMIT_REACHED {
        // Future fields must not hide a valid limit or copy private request data to diagnostics.
        error
            .detail
            .filter(|value| value["limit"].is_object())
            .and_then(|value| broca_protocol::SpendLimitReached::deserialize(value).ok())
            .and_then(|mut limit| {
                // This reader has not requested causes on the route.
                limit.causes = None;
                serde_json::to_value(limit).ok()
            })
    } else {
        error.detail
    }
    .unwrap_or(Value::Null);
    let decision_id = detail["decision_id"].as_str().map(str::to_string);
    match error.code.as_str() {
        AUTH_REQUIRED => AccountForOutcome::AuthRequired { decision_id },
        SELECTION_DISABLED => AccountForOutcome::SelectionDisabled { decision_id },
        code => {
            let resets_at_ms = if code == "account_hold" {
                // A hold's absolute end wins over its legacy relative wait. Anchor
                // relative waits to receipt time; reset_at is diagnostic text only.
                detail["until_ms"].as_u64().or_else(|| {
                    detail["retry_after_s"]
                        .as_u64()
                        .map(|seconds| received_at_ms.saturating_add(seconds.saturating_mul(1000)))
                })
            } else {
                detail["reset_at_ms"].as_u64()
            };
            // Routing can include a margin in its relative hint. Its absolute
            // recheck wins, even if the hint would make us ask sooner.
            let retry_after_s = resets_at_ms
                .map(|at| at.saturating_sub(received_at_ms).div_ceil(1000))
                .or_else(|| asked_pause(&detail).map(|d| d.as_millis().div_ceil(1000) as u64));
            AccountForOutcome::Refused(AccountSelectionRefusal {
                routing_code: code.to_owned(),
                retry_after_s,
                resets_at_ms,
                class: classify_routing_refusal(code, &detail),
                routing_detail: (!detail.is_null()).then(|| Box::new(detail)),
                decision_id,
            })
        }
    }
}

#[test]
fn spending_placement_refusal_keeps_detail_but_never_turns_it_into_a_retry() {
    let detail = json!({"reason":"spending_placement_changed", "reset_at_ms": 2000, "retry_after_s": 30, "extra":"opaque"});
    let AccountForOutcome::Refused(refused) = super::classify_account_for_reply_at(
        Err(serde_json::to_vec(&json!({"code":"account_unservable", "detail":detail})).unwrap()),
        1_000,
    ) else {
        panic!("expected a refusal");
    };
    assert_eq!(refused.routing_detail.as_deref(), Some(&detail));
    assert_eq!(refused.class, ErrorClass::Permanent);
    assert_eq!((refused.resets_at_ms, refused.retry_after_s), (None, None));
}

#[test]
fn a_changed_spending_placement_logs_no_words_of_routing() {
    let refused = |detail: Value| {
        let body = json!({"code":"account_unservable", "message":"example words", "detail":detail});
        let logs = broca_test_support::LogCapture::new();
        logs.in_scope(|| {
            super::classify_account_for_reply_at(Err(serde_json::to_vec(&body).unwrap()), 1_000)
        });
        format!("{:?}", logs.events())
    };
    assert!(refused(json!({})).contains("example words"));
    let changed = refused(json!({"reason":"spending_placement_changed"}));
    assert!(changed.contains("route.account_for refusal"), "{changed}");
    assert!(!changed.contains("example words"), "{changed}");
}
