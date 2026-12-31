//! Exact-only levels cannot step down while a run waits for spending approval.

use super::*;

/// A recheck carries no fresh auth or level. The reopened pause must supply the original routing
/// params, and only an approval for that level may turn it into a provider request.
async fn replays_only_at_the_requested_level(
    target: Target,
    http: ResumeHttpFixture,
    check_request: impl FnOnce(&CapturedResumeRequest),
) {
    let level = target.level;
    let mut rig = Rig::start_at(&format!("saved-admission-{level}"), target, http).await;
    rig.pool = Some(PRIVATE.into());
    rig.routing.answer(spend_refusal(20));
    let end = rig.run(StoreRunMode::Fresh, None, Stop::Never, false).await;
    let asked = rig.routing.asked();
    assert_eq!(asked.len(), 1, "{level}: the send asks routing once");
    let original = &asked[0];
    assert_eq!(original.1["service_tier"], level);
    assert_eq!(original.1["pool"], PRIVATE);
    assert!(rig.http.requests.lock().unwrap().is_empty());
    let records = rig.kinds().await;
    let finish = end.result.unwrap_or_else(|error| {
        panic!(
            "{level}: spending refusal should pause the run: {error:?}; run records: {records:?}"
        )
    });
    assert_eq!(finish.paused, Some(PauseReason::SpendLimit), "{level}");
    assert_eq!(records, ["start", "pause"], "{level}");

    rig.session = Rig::reopened(rig.session.backend()).await;
    rig.restart_executor().await;

    let (pause_seq, pause) = rig.latest_pause().await;
    // Reopening adds WriterOpened after the pause. Each unsuccessful recheck
    // must leave this entire reopened log unchanged.
    let reopened = rig.records().await;
    assert!(
        matches!(reopened.last(), Some((seq, Record::WriterOpened(_))) if *seq == pause_seq + 1)
    );
    assert_eq!(
        pause.spend_limit.as_ref().unwrap().question,
        SpendLimitQuestion::RoutingAdmission
    );
    let wire_mode_present = !rig.run_config().await.frozen_render_config["wire_mode"].is_null();
    assert_eq!(
        pause
            .validated_routing_admission(wire_mode_present)
            .unwrap()
            .expect("the pause saves the question routing refused")
            .params_json(),
        original.1
    );

    let answer_at = |tier: Option<&str>| {
        let mut answer = approval(OPENAI_ALIAS_KEY, tier.unwrap_or("standard"), None);
        answer["account"]["provider"] = json!(target.provider);
        if tier.is_none() {
            answer
                .as_object_mut()
                .unwrap()
                .remove("service_tier_chosen");
        }
        reply(answer)
    };
    for (index, (case, answer)) in [
        ("a different level", answer_at(Some("standard"))),
        ("no level", answer_at(None)),
        ("another spending refusal", spend_refusal(21)),
    ]
    .into_iter()
    .enumerate()
    {
        rig.routing.answer(answer);
        let end = rig.recheck(None).await;
        let asked = rig.routing.asked();
        assert_eq!(asked.len(), index + 2, "{level}: {case}");
        assert_eq!(asked.last().unwrap(), original, "{level}: {case}");
        assert_eq!(
            end.result.unwrap().paused,
            Some(PauseReason::SpendLimit),
            "{level}: {case}"
        );
        assert_eq!(rig.records().await, reopened, "{level}: {case}");
        assert!(
            rig.http.requests.lock().unwrap().is_empty(),
            "{level}: {case}"
        );
    }
    assert_eq!(rig.budget.latest().unwrap().limit.spent_nanos, 21);

    rig.routing.answer(answer_at(Some(level)));
    let end = rig.recheck(None).await;
    let asked = rig.routing.asked();
    assert_eq!(asked.len(), 5, "{level}: original and four rechecks");
    assert_eq!(
        asked.last().unwrap(),
        original,
        "{level}: matching approval"
    );
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
    {
        let requests = rig.http.requests.lock().unwrap();
        assert_eq!(requests.len(), 1, "{level}: exactly one dispatch");
        check_request(&requests[0]);
    }
    assert_eq!(rig.kinds().await, ["start", "pause", "resumed", "end"]);
    rig.close().await;
}

#[tokio::test]
async fn flex_spending_pause_replays_at_flex() {
    if !run_catalog_drift_child(
        "saved_admission::recorded::exact_levels::flex_spending_pause_replays_at_flex",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    replays_only_at_the_requested_level(
        Target {
            provider: OPENAI_ALIAS,
            vendor: "openai",
            model: "test-every-tier",
            level: "flex",
        },
        resume_http_fixture().await,
        |request| {
            let body = body(request);
            assert_eq!(body["model"], "test-every-tier");
            assert_eq!(body["service_tier"], "flex");
        },
    )
    .await;
}

#[tokio::test]
async fn priority_spending_pause_replays_at_priority() {
    if !run_catalog_drift_child(
        "saved_admission::recorded::exact_levels::priority_spending_pause_replays_at_priority",
    ) {
        return;
    }
    // OpenAI's priority field is Fast, not Priority. Use the Gemini route that sells Priority.
    let _catalog = install_catalog(tier_catalog(false, |models| {
        let mut row = models["openai/test-every-tier"].clone();
        row["wire.api"]["value"] = json!("https://gemini.example/v1beta");
        row["wire.npm"]["value"] = json!("@ai-sdk/google");
        row["wire.family"] = json!("google.generate_content");
        for role in ["input", "output"] {
            row[format!("rate.{role}.mode.priority")] = row[format!("rate.{role}")].clone();
        }
        models["google/test-all-priced"] = row;
    }));
    let http = resume_http_fixture_with_body(Some(concat!(
        "data: {\"candidates\":[{\"index\":0,\"finishReason\":\"STOP\",",
        "\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"done\"}]}}],",
        "\"usageMetadata\":{\"promptTokenCount\":3,\"candidatesTokenCount\":1,\"totalTokenCount\":4},",
        "\"service_tier\":\"priority\"}\n\n"
    )))
    .await;
    replays_only_at_the_requested_level(
        Target {
            provider: "google",
            vendor: "google",
            model: "test-all-priced",
            level: "priority",
        },
        http,
        |request| assert_eq!(body(request)["service_tier"], "priority"),
    )
    .await;
}

#[tokio::test]
async fn spot_spending_pause_replays_at_spot() {
    if !run_catalog_drift_child(
        "saved_admission::recorded::exact_levels::spot_spending_pause_replays_at_spot",
    ) {
        return;
    }
    // Fireworks sends Spot as a separate model ID, not as a service_tier field.
    let _catalog = install_catalog(fireworks_catalog(SPOT_A, true));
    replays_only_at_the_requested_level(
        Target {
            provider: FIREWORKS,
            vendor: FIREWORKS,
            model: "fixture-base",
            level: "spot",
        },
        resume_http_fixture().await,
        |request| {
            let body = body(request);
            assert_eq!(body["model"], SPOT_A);
            assert!(body.get("service_tier").is_none(), "{body}");
        },
    )
    .await;
}
