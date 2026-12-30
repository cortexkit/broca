use super::*;

// The live answer in https://github.com/pingdotgg/t3code/issues/49653, which arrived at
// 2026-12-05T20:04:01Z. That report shows only the message; the fields around it are those of the
// Anthropic-format answer in https://github.com/can1357/oh-my-pi/issues/17689.
const FIVE_HOUR_WRAPPED: &str = r#"{"type":"error","error":{"type":"rate_limit_error","code":"1308","message":"[1308][Usage limit reached for 5 hour. Your limit will reset at 2026-12-06 07:54:52][2026120604040026a71c6a7dc7455d]"}}"#;
const FIVE_HOUR_ARRIVED_MS: u64 = 1_796_501_041_000;
/// 07:54:52 in China is 23:54:52 UTC the day before.
const FIVE_HOUR_RESET_MS: u64 = 1_796_514_892_000;

fn answered(family: WireFamilyId, status: u16, body: &str, now_ms: u64) -> ProviderError {
    let error =
        super::super::classify_http_error_in_family(status, body, None, None, Some(family), None);
    classify_account_limit_exhausted(
        family,
        status,
        &crate::wire::ResponseHeaders::new(std::iter::empty::<(&str, &str)>()),
        body,
        UNIX_EPOCH + Duration::from_millis(now_ms),
        error,
    )
}

fn plan_body(code: &str, message: &str) -> String {
    serde_json::json!({"error": {"code": code, "message": message}}).to_string()
}

fn assert_wall(error: &ProviderError, resets_at_ms: Option<u64>, window: Option<&str>) {
    assert!(error.is_account_limit_exhausted(), "{error:?}");
    assert_eq!(error.class, ErrorClass::Transient);
    assert_eq!(error.resets_at_ms, resets_at_ms, "{error:?}");
    assert_eq!(
        error.resets_at_source.as_deref(),
        resets_at_ms.map(|_| "body")
    );
    assert_eq!(error.retry_after_secs, None);
    assert_eq!(error.limit_window.as_deref(), window, "{error:?}");
}

/// A used-up allowance ends the step after one send, with the reset the run can pause until and
/// the attempt record routing uses to choose another account for the next runs.
#[tokio::test]
async fn a_used_up_glm_allowance_is_sent_once_and_names_its_reset() {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let reset = now.as_secs() + 2 * 60 * 60;
    // China's clock shows what UTC shows eight hours later.
    let stamp = chrono::DateTime::from_timestamp(i64::try_from(reset + 8 * 60 * 60).unwrap(), 0)
        .unwrap()
        .format("%Y-%m-%d %H:%M:%S");
    let body = plan_body(
        "1308",
        &format!("Usage limit reached for 5 hour. Your limit will reset at {stamp}"),
    );
    let server = ScriptedServer::start(vec![ScriptResponse::Http {
        status: 429,
        headers: vec![("Retry-After", "30")],
        body: Box::leak(body.into_boxed_str()).as_bytes(),
    }])
    .await;
    let mut provider = retry_test_provider(&server, 0);
    let waits = use_virtual_retry_waits(&mut provider);
    let events = collect_step_events(&provider, CancellationToken::new(), None).await;
    let reset_ms = reset * 1_000;
    assert_wall(terminal_error(&events), Some(reset_ms), Some("five_hour"));
    let limit = events
        .iter()
        .find_map(|event| match event {
            NormalizedEvent::Control(ProviderControl::AttemptFinished { attempt }) => {
                attempt.account_observation.limit.as_ref()
            }
            _ => None,
        })
        .expect("the refused attempt reports the used-up allowance");
    assert_eq!(limit.resets_at_ms, Some(reset_ms));
    assert_eq!(limit.resets_at_source.as_deref(), Some("body"));
    assert_eq!(server.request_bodies().len(), 1);
    assert!(waits.lock().unwrap().is_empty());
}

#[test]
fn a_glm_reset_is_read_in_chinas_time() {
    for family in [WireFamilyId::OpenAiChat, WireFamilyId::AnthropicMessages] {
        assert_wall(
            &answered(family, 429, FIVE_HOUR_WRAPPED, FIVE_HOUR_ARRIVED_MS),
            Some(FIVE_HOUR_RESET_MS),
            Some("five_hour"),
        );
    }
    // https://github.com/yetone/magpie/issues/3013: refused 2026-10-20 09:18:43 in China.
    let weekly = plan_body(
        "1310",
        "[1310][您已达到每周/每月使用上限，您的限额将在 2026-10-24 20:44:45 重置。][20261020091843ac61fce173a347a5]",
    );
    assert_wall(
        &answered(WireFamilyId::OpenAiChat, 429, &weekly, 1_792_459_123_000),
        Some(1_792_845_885_000),
        None,
    );
}

#[test]
fn every_documented_glm_allowance_is_a_wall() {
    const RESET: &str = "2026-12-06 07:54:52";
    for (code, message, window) in [
        ("1308", format!("Usage limit reached for 5 hour. Your limit will reset at {RESET}"), Some("five_hour")),
        ("1308", format!("已达到 5 小时的使用上限。您的限额将在 {RESET} 重置。"), Some("five_hour")),
        ("1308", format!("Usage limit reached for 1 month. Your limit will reset at {RESET}"), None),
        ("1310", format!("Weekly/Monthly Limit Exhausted. Your limit will reset at {RESET}"), None),
        ("1316", format!("Usage limit reached for the past 5 hours. Insufficient balance for extra usage. Resets at {RESET}."), Some("five_hour")),
        ("1317", format!("Usage limit reached for the past 7 days. Insufficient balance for extra usage. Resets at {RESET}."), Some("seven_day")),
        ("1318", format!("Usage limit reached for the past 5 hours. Extra usage is not available due to monthly spend limit. Resets at {RESET}."), Some("five_hour")),
        ("1321", format!("已达到 7 天使用上限，且已达企业级月消费上限，无法使用超额按量付费，请联系管理员调整。您的限额将在 {RESET} 重置。"), Some("seven_day")),
    ] {
        let body = plan_body(code, &message);
        assert_wall(
            &answered(WireFamilyId::OpenAiChat, 429, &body, FIVE_HOUR_ARRIVED_MS),
            Some(FIVE_HOUR_RESET_MS),
            window,
        );
    }
}

/// The allowance is still used up when its reset can't be read, but no time is made up for it.
#[test]
fn an_unreadable_glm_reset_leaves_the_wall_without_a_time() {
    for tail in [
        "",
        " Your limit will reset at soon",
        " Your limit will reset at 2026-13-06 07:54:52",
        // Already past, and later than any five-hour window ends.
        " Your limit will reset at 2026-12-06 04:00:00",
        " Your limit will reset at 2026-12-06 15:54:52",
    ] {
        let body = plan_body("1308", &format!("Usage limit reached for 5 hour.{tail}"));
        assert_wall(
            &answered(WireFamilyId::OpenAiChat, 429, &body, FIVE_HOUR_ARRIVED_MS),
            None,
            Some("five_hour"),
        );
    }
}

#[test]
fn an_unpaid_glm_plan_is_permanent() {
    for (code, message) in [
        ("1113", "Insufficient balance or no resource package. Please recharge."),
        ("1113", "余额不足或无可用资源包,请充值。"),
        ("1309", "Your GLM Coding Plan package has expired and is temporarily unavailable. You can resume using it after renewing the subscription on the official website. https://z.ai/subscribe"),
        ("1314", "Your enterprise package has expired. Please contact your enterprise administrator."),
    ] {
        let error = answered(
            WireFamilyId::OpenAiChat,
            429,
            &plan_body(code, message),
            FIVE_HOUR_ARRIVED_MS,
        );
        assert!(error.is_billing_exhausted(), "{code}: {error:?}");
        assert_eq!(error.class, ErrorClass::Permanent);
        assert_eq!(error.resets_at_ms, None);
    }
}

/// Short rate limits keep their retries, and neither the code nor the sentence is enough alone.
#[test]
fn other_glm_429s_stay_ordinary_rate_limits() {
    let sentence = "Usage limit reached for 5 hour. Your limit will reset at 2026-12-06 07:54:52";
    let quoted = format!("quoted: {sentence}");
    for (code, message) in [
        ("1302", "Rate limit reached for requests"),
        (
            "1305",
            "The service may be temporarily overloaded, please try again later",
        ),
        ("1308", "Too many requests"),
        ("1308", quoted.as_str()),
        ("1302", sentence),
        ("1113", "Too many requests"),
    ] {
        let error = answered(
            WireFamilyId::OpenAiChat,
            429,
            &plan_body(code, message),
            FIVE_HOUR_ARRIVED_MS,
        );
        assert_eq!(error.class, ErrorClass::Transient, "{code}: {message}");
        assert_eq!(error.provider_code.as_deref(), Some(code), "{message}");
        assert_eq!(error.resets_at_ms, None);
    }
    for (family, status) in [
        (WireFamilyId::OpenAiResponses, 429),
        (WireFamilyId::OpenAiChat, 403),
        (WireFamilyId::OpenAiChat, 500),
    ] {
        let error = answered(family, status, FIVE_HOUR_WRAPPED, FIVE_HOUR_ARRIVED_MS);
        assert!(!error.is_account_limit_exhausted(), "{family:?} {status}");
    }
}
