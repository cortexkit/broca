use super::*;
use broca_protocol::{
    error::MediaFailure,
    media_limits::{Fit, MediaLimit, MediaOver, MediaRefusal},
    spend_budget::{Verdict, VerdictRequest},
    BindIdentity,
};
use broca_records::record::AuthSelection;
use broca_session_loop::account_move::{AccountContinue, Answer, Wall};
use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, Question, RunBudget};
use std::sync::atomic::{AtomicBool, Ordering};

tokio::task_local! { static DECLARED: bool; }
tokio::task_local! { static RENDER_MEDIA: bool; }
tokio::task_local! { static SPEND_RENDER: Arc<SpendRender>; }

const MEDIA_HOLD: &str = "media-run-hold";

struct SpendRender {
    failed: AtomicBool,
    requests: Mutex<Vec<VerdictRequest>>,
}

#[async_trait]
impl BudgetOwner for SpendRender {
    fn needs_check(&self, selection: &AuthSelection) -> bool {
        selection.auth_method.as_deref() == Some("apikey")
    }

    fn rates(&self, _: &str, _: &str) -> Option<broca_provider::spec::CostSchedule> {
        Some(broca_provider::spec::CostSchedule {
            input: Some(1.0),
            ..Default::default()
        })
    }

    async fn verdict(
        &self,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        request: VerdictRequest,
        _: Question,
        _: tokio::time::Instant,
    ) -> BudgetReply {
        assert!(self.failed.load(Ordering::SeqCst));
        self.requests.lock().unwrap().push(request);
        BudgetReply::answer(Verdict::allow_with_hold(MEDIA_HOLD, harness_now() + 60_000))
    }

    async fn release(&self, _: broca_session_loop::spend_limit::HoldRelease<'_>) -> bool {
        true
    }
}

pub(super) struct SpendBudget(RunBudget);

#[async_trait]
impl AccountContinue<SteeringProvider> for SpendBudget {
    async fn ask(&self, _: &Wall<'_>) -> Answer<SteeringProvider> {
        unreachable!("no account wall")
    }
    fn adopted(&self, _: &AuthSelection) {}
    fn spend_budget(&self) -> Option<&RunBudget> {
        Some(&self.0)
    }
}

pub(super) fn spend_budget(bind: &BindIdentity) -> Option<SpendBudget> {
    SPEND_RENDER
        .try_with(|owner| {
            let budget = RunBudget::new(owner.clone(), bind.clone());
            budget.learn_hold(MEDIA_HOLD.to_owned());
            SpendBudget(budget)
        })
        .ok()
}

pub(super) fn spend_selection() -> AuthSelection {
    serde_json::from_value(json!({"credential_id":"example-key", "auth_method":"apikey"})).unwrap()
}

pub(super) fn spend_render_error(opts: &CallOptions) -> Option<Box<broca_protocol::ProviderError>> {
    SPEND_RENDER
        .try_with(|owner| {
            if !matches!(opts.media_fit, Fit::Check) || owner.failed.swap(true, Ordering::SeqCst) {
                return None;
            }
            assert!(owner.requests.lock().unwrap().is_empty());
            let mut error: broca_protocol::ProviderError = serde_json::from_value(json!({
                "class": "permanent", "message": "synthetic media size exceeds the local limit",
            }))
            .unwrap();
            error.media_failure = Some(Box::new(MediaFailure::BeforeSend(vec![MediaOver::new(
                MediaLimit::Count,
                Some(10),
                Some(12),
            )])));
            Some(Box::new(error))
        })
        .ok()
        .flatten()
}

pub(super) fn assert_spend_authorized(step: StepId) {
    let _ = SPEND_RENDER.try_with(|owner| {
        let requests = owner.requests.lock().unwrap();
        assert_eq!(
            requests.len(),
            1,
            "send must follow the refitted estimate's authorization"
        );
        assert_eq!(requests[0].request_id, format!("r1:step-{}", step.0));
        assert_eq!(requests[0].hold_id.as_deref(), Some(MEDIA_HOLD));
        assert!(requests[0].est_cost_nanos > 0);
    });
}

#[tokio::test]
async fn spend_limit_media_refit_checks_the_same_step_before_its_first_send() {
    let owner = Arc::new(SpendRender {
        failed: AtomicBool::new(false),
        requests: Mutex::default(),
    });
    let run = SPEND_RENDER
        .scope(owner.clone(), run_media(vec![text_step("a1", "done")]))
        .await;
    assert!(owner.failed.load(Ordering::SeqCst));
    assert_eq!(owner.requests.lock().unwrap().len(), 1);
    assert_eq!(run.requests.len(), 1);
    assert!(matches!(run.requests[0].media_fit, Fit::LastResort));
    assert_eq!(
        run.raw
            .iter()
            .filter(|record| matches!(record, Record::StepStart(_)))
            .count(),
        1
    );
}

pub(super) fn declared() -> bool {
    DECLARED.try_with(|declared| *declared).unwrap_or(false)
}

pub(super) fn rendering_enabled() -> bool {
    RENDER_MEDIA.try_with(|enabled| *enabled).unwrap_or(false)
}

pub(super) fn render(
    provider: &ScriptedProvider,
    opts: &CallOptions,
) -> Option<Result<Vec<u8>, Box<broca_protocol::ProviderError>>> {
    use broca_core::media_store::{MediaBytes, MediaReadError};
    use broca_provider::media_request::{MediaAging, MediaIndex};
    #[derive(Debug)]
    struct Empty;
    impl MediaBytes for Empty {
        fn read_verified(
            &self,
            reference: &broca_protocol::MediaRef,
        ) -> Result<Vec<u8>, MediaReadError> {
            Err(MediaReadError::Missing(reference.sha256.clone()))
        }
    }
    rendering_enabled().then(|| {
        MediaIndex::new(
            broca_core::media_request::SessionMedia::new(Empty),
            MediaAging::default(),
            None,
            true,
        )
        .render_with_provenance(&provider.frozen_blob(), opts, false, None)
    })
}

pub(super) fn of_rendered_refusal(event: &mut NormalizedEvent, body: &[u8]) {
    use sha2::Digest as _;
    if rendering_enabled() {
        if let NormalizedEvent::Control(ProviderControl::Error { error, .. }) = event {
            if let Some(MediaFailure::Refused(refusal)) = error.media_failure.as_deref_mut() {
                refusal.request_sha256 = Some(format!("{:x}", sha2::Sha256::digest(body)));
                refusal.request_body_len = Some(body.len() as u64);
            }
        }
    }
}

async fn run_media(steps: Vec<Vec<NormalizedEvent>>) -> ride_placement::Run {
    run_media_under(true, true, steps).await
}

async fn run_media_under(
    declared: bool,
    use_profile: bool,
    steps: Vec<Vec<NormalizedEvent>>,
) -> ride_placement::Run {
    let scenario = compacted_scenario(steps.clone());
    let mut frozen = cached_config();
    let mut profile = broca_provider::media_profile::select_media_profile(
        frozen.family_id,
        None,
        &frozen.wire_model_id,
        broca_provider::spec::InputModalities::from_value(&json!(["image"])),
        Some(32768),
    );
    profile.image.max_count = Some(10);
    frozen.media = use_profile.then_some(profile);
    LAYOUT
        .scope(
            Some(broca_core::compaction_v2::conditions::RECORDED_PLAN_VERSION),
            DECLARED.scope(
                declared,
                COMPACTION.scope(
                    Some(Arc::new(no_view())),
                    ride_placement::new_only(&scenario, frozen, Vec::new(), None, steps),
                ),
            ),
        )
        .await
}

fn media_error(failure: MediaFailure) -> Vec<NormalizedEvent> {
    let mut error: broca_protocol::ProviderError = serde_json::from_value(json!({
        "class": "permanent",
        "message": "too many images",
        "status": 400,
        "provider_code": "example_image_count"
    }))
    .unwrap();
    error.media_failure = Some(Box::new(failure));
    vec![NormalizedEvent::Control(ProviderControl::Error {
        error,
        retries_used: 0,
    })]
}

fn refusals() -> MediaRefusal {
    MediaRefusal {
        limits: vec![MediaOver::new(MediaLimit::Count, Some(10), Some(12))],
        ..Default::default()
    }
}

#[tokio::test]
async fn media_refusal_rides_and_resends_only_once_with_typed_terminal() {
    let first = media_error(MediaFailure::Refused(refusals()));
    let mut unclassified = first.clone();
    let NormalizedEvent::Control(ProviderControl::Error { error, .. }) = &mut unclassified[0]
    else {
        unreachable!()
    };
    error.media_failure = None;
    let baseline = run_media(vec![unclassified]).await;
    let raw = baseline
        .raw
        .iter()
        .find_map(|record| match record {
            Record::RunEnd(end) => end.error.as_ref(),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        raw.text(),
        r#"{"class":"permanent","message":"too many images","provider_code":"example_image_count","status":400}"#
    );

    let run = run_media(vec![first.clone(), first]).await;
    assert_eq!(run.requests.len(), 2);
    assert!(matches!(run.requests[0].media_fit, Fit::Check));
    assert!(matches!(run.requests[1].media_fit, Fit::Retry { .. }));
    assert_eq!(
        run.raw
            .iter()
            .filter(|record| matches!(record, Record::StepStart(_)))
            .count(),
        1
    );
    let setup = &run
        .compaction_calls
        .iter()
        .find(|(method, _)| method == "compaction.setup")
        .unwrap()
        .1;
    assert_eq!(
        setup["rules"]["media"]["count"],
        json!({"max":10,"kinds":["image"]})
    );
    assert!(setup["detects"]
        .as_array()
        .unwrap()
        .contains(&json!("media_over_limit")));
    let rides: Vec<_> = run
        .compaction_calls
        .iter()
        .filter(|(method, _)| method == "compaction.ride")
        .collect();
    assert_eq!(rides.len(), 1);
    assert_eq!(rides[0].1["causes"], json!(["media_over_limit"]));
    assert_eq!(
        rides[0].1["media_over"],
        json!([{"limit":"count","value":10,"actual":12}])
    );
    assert!(rides[0].1.get("request_tokens").is_none());
    let end = run
        .raw
        .iter()
        .find_map(|record| match record {
            Record::RunEnd(end) => Some(end),
            _ => None,
        })
        .unwrap();
    assert_eq!(end.reason, broca_protocol::RunFinishReason::Error);
    let error = end.error.as_ref().unwrap();
    assert_eq!(
        error.text(),
        r#"{"class":"permanent","detail":{"limit":"count"},"message":"too many images","provider":"stub","provider_code":"media_limit_exceeded","provider_detail_code":"example_image_count","status":400}"#
    );
}

#[tokio::test]
async fn refused_media_without_a_smaller_body_preserves_original_run_error_and_never_resends() {
    let captured =
        include_str!("../../../broca-provider/tests/fixtures/media-refusals/anthropic-bytes.json");
    let compact =
        r#"{"error":{"type":"request_too_large","message":"Request exceeds the maximum size"}}"#;
    assert_eq!(
        serde_json::from_str::<Value>(captured).unwrap(),
        serde_json::from_str::<Value>(compact).unwrap()
    );
    let original = broca_provider::transport::classify_http_error(413, compact, None, None);
    let typed = |mut error: broca_protocol::ProviderError| {
        error.media_failure = Some(Box::new(MediaFailure::Refused(MediaRefusal {
            limits: vec![MediaOver::new(MediaLimit::RequestBytes, None, None)],
            provider_detail_code: Some("request_too_large".into()),
            ..Default::default()
        })));
        vec![NormalizedEvent::Control(ProviderControl::Error {
            error,
            retries_used: 0,
        })]
    };
    let recorded_error = |run: &ride_placement::Run| {
        run.raw
            .iter()
            .find_map(|record| match record {
                Record::RunEnd(end) => {
                    assert_eq!(end.reason, broca_protocol::RunFinishReason::Error);
                    end.error.as_ref().map(|error| error.text().to_owned())
                }
                _ => None,
            })
            .unwrap()
    };
    for use_profile in [false, true] {
        let (ordinary, negotiated) = RENDER_MEDIA
            .scope(true, async {
                let ordinary =
                    run_media_under(false, use_profile, vec![typed(original.clone())]).await;
                let negotiated =
                    run_media_under(true, use_profile, vec![typed(original.clone())]).await;
                (ordinary, negotiated)
            })
            .await;
        assert_eq!(ordinary.requests.len(), 1);
        assert!(matches!(ordinary.requests[0].media_fit, Fit::Legacy));
        assert_eq!(
            negotiated.requests.len(),
            1,
            "an unchanged retry must not leave the renderer"
        );
        let before = recorded_error(&ordinary);
        let after = recorded_error(&negotiated);
        // Recorded from the same captured 413 on the pre-media-negotiation runner.
        assert_eq!(
            before,
            r#"{"class":"permanent","message":"413: {\"error\":{\"type\":\"request_too_large\",\"message\":\"Request exceeds the maximum size\"}}","provider_code":"request_too_large","status":413}"#
        );
        assert_eq!(
            serde_json::from_str::<Value>(&after).unwrap(),
            json!({
                "class":"permanent", "message":original.message, "status":413,
                "provider":"stub", "provider_code":"media_limit_exceeded",
                "provider_detail_code":"request_too_large", "detail":{"limit":"request_bytes"},
            })
        );
        if !use_profile {
            println!("media-limit-before:{before}");
            println!("media-limit-after:{after}");
        }
    }
}

#[tokio::test]
async fn media_nothing_uses_last_resort_without_another_ride_that_step() {
    let before_send = media_error(MediaFailure::BeforeSend(vec![
        MediaOver::new(MediaLimit::Count, Some(10), Some(12)),
        MediaOver::new(MediaLimit::RequestBytes, None, Some(22_000_000)),
    ]));
    let refusal = media_error(MediaFailure::Refused(refusals()));
    let run = run_media(vec![before_send, refusal, text_step("a1", "done")]).await;
    assert_eq!(run.requests.len(), 3);
    assert!(matches!(run.requests[1].media_fit, Fit::LastResort));
    assert!(matches!(run.requests[2].media_fit, Fit::Retry { .. }));
    let rides: Vec<_> = run
        .compaction_calls
        .iter()
        .filter(|(method, _)| method == "compaction.ride")
        .collect();
    assert_eq!(rides.len(), 1);
    assert_eq!(rides[0].1["causes"], json!(["media_over_limit"]));
    assert_eq!(
        rides[0].1["media_over"],
        json!([
            {"limit":"count","value":10,"actual":12},
            {"limit":"request_bytes","actual":22_000_000}
        ])
    );
}

#[tokio::test]
async fn frozen_media_step_and_account_limit_replay_use_last_resort_without_a_ride() {
    let dir =
        broca_test_support::scratch_root().join(format!("media-replay-clock-{}", rand_suffix()));
    std::fs::create_dir_all(&dir).unwrap();
    let clock = |now| {
        std::fs::write(dir.join("test-clock"), json!({"now_ms": now}).to_string()).unwrap();
        broca_core::Clock::for_state_root(&dir).unwrap()
    };
    let mut frozen = cached_config();
    let mut profile = broca_provider::media_profile::select_media_profile(
        frozen.family_id,
        None,
        &frozen.wire_model_id,
        Default::default(),
        Some(40_000),
    );
    profile.request_cap_bytes = 1;
    frozen.media = Some(profile);
    let scenario = compacted_scenario(vec![
        answer(
            "a1",
            vec![call("c1", "read", json!({"path":"a"}))],
            FinishReason::ToolCalls,
        ),
        account_limited(),
    ]);
    let account = AccountScript {
        selection: routed("acct-1"),
        wait: broca_core::SameAccountWait::default(),
        wait_for_reset: false,
    };
    let replay = async {
        let paused = ACCOUNT_CLOCK
            .scope(
                clock(1_000_000),
                COMPACTION.scope(
                    Some(Arc::new(CompactionScript {
                        context_limit: 40_000,
                        rides: vec![Ride::Nothing, Ride::Drop(1)],
                    })),
                    Box::pin(ride_placement::new_only_expect_pause(
                        &scenario,
                        frozen.clone(),
                        vec![],
                        None,
                        scenario.steps.clone(),
                        Some(broca_protocol::PauseReason::AccountLimit),
                    )),
                ),
            )
            .await;
        assert_eq!(paused.requests.len(), 2);
        assert!(matches!(paused.requests[1].media_fit, Fit::LastResort));
        let applied = paused
            .raw
            .iter()
            .rposition(|record| matches!(record, Record::ViewApplied(_)))
            .expect("second step durably applied its media ride answer");
        let limit_pause = paused
            .raw
            .iter()
            .find_map(|record| match record {
                Record::Pause(pause) => pause
                    .account_limit
                    .as_ref()
                    .map(broca_protocol::json::Json::parse),
                _ => None,
            })
            .expect("the account pause names the exact body");
        let reset = limit_pause["resume_not_before_ms"].as_u64().unwrap();

        for records in [&paused.raw[..=applied], paused.raw.as_slice()] {
            let resumed = ACCOUNT_CLOCK
                .scope(
                    clock(reset + 1),
                    COMPACTION.scope(
                        Some(Arc::new(CompactionScript {
                            context_limit: 40_000,
                            rides: vec![],
                        })),
                        Box::pin(ride_placement::new_only(
                            &scenario,
                            frozen.clone(),
                            vec![],
                            Some((records, &paused.parts)),
                            vec![text_step("a2", "done")],
                        )),
                    ),
                )
                .await;
            assert_eq!(resumed.requests.len(), 1);
            assert!(matches!(resumed.requests[0].media_fit, Fit::LastResort));
            assert!(resumed.raw.iter().any(|record| matches!(record, Record::RunEnd(end) if end.reason == broca_protocol::RunFinishReason::Completed)));
            assert!(!resumed
                .compaction_calls
                .iter()
                .any(|(_, params)| params["causes"]
                    .as_array()
                    .is_some_and(|causes| causes.contains(&json!("media_over_limit")))));
        }
    };
    LAYOUT
        .scope(
            Some(broca_core::compaction_v2::conditions::RECORDED_PLAN_VERSION),
            DECLARED.scope(
                true,
                RENDER_MEDIA.scope(true, ACCOUNT.scope(Some(account), Box::pin(replay))),
            ),
        )
        .await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn live_media_overage_still_rides_with_an_inherited_view() {
    let mut frozen = cached_config();
    let mut profile = broca_provider::media_profile::select_media_profile(
        frozen.family_id,
        None,
        &frozen.wire_model_id,
        Default::default(),
        Some(40_000),
    );
    profile.request_cap_bytes = 1;
    frozen.media = Some(profile);
    let scenario = compacted_scenario(vec![
        answer(
            "a1",
            vec![call("c1", "read", json!({"path":"a"}))],
            FinishReason::ToolCalls,
        ),
        answer(
            "a2",
            vec![call("c2", "read", json!({"path":"b"}))],
            FinishReason::ToolCalls,
        ),
        text_step("a3", "done"),
    ]);
    let run = LAYOUT
        .scope(
            Some(broca_core::compaction_v2::conditions::RECORDED_PLAN_VERSION),
            DECLARED.scope(
                true,
                RENDER_MEDIA.scope(
                    true,
                    COMPACTION.scope(
                        Some(Arc::new(CompactionScript {
                            context_limit: 40_000,
                            rides: vec![Ride::Nothing, Ride::Drop(1), Ride::Nothing],
                        })),
                        Box::pin(ride_placement::new_only(
                            &scenario,
                            frozen,
                            vec![],
                            None,
                            scenario.steps.clone(),
                        )),
                    ),
                ),
            ),
        )
        .await;
    assert_eq!(run.requests.len(), 3);
    let rides: Vec<_> = run
        .compaction_calls
        .iter()
        .filter(|(method, _)| method == "compaction.ride")
        .collect();
    assert_eq!(
        rides.len(),
        3,
        "each live step gets one opportunity before fitting"
    );
    assert_eq!(rides[2].1["causes"], json!(["media_over_limit"]));
    assert_eq!(
        rides[2].1["applied_view"]["version"], 1,
        "the third step rides from the second step's applied view"
    );
}

#[tokio::test]
async fn an_unbounded_media_refusal_does_not_resend_a_larger_body() {
    let original_message = "413: Request exceeds the maximum size";
    let mut error: broca_protocol::ProviderError = serde_json::from_value(json!({
        "class":"permanent", "message":original_message, "status":413, "provider_code":"request_too_large",
    })).unwrap();
    error.media_failure = Some(Box::new(MediaFailure::Refused(MediaRefusal {
        limits: vec![MediaOver::new(MediaLimit::RequestBytes, None, None)],
        provider_detail_code: Some("request_too_large".into()),
        ..Default::default()
    })));
    let mut measured = attempt(0, 413, "http_error");
    if let NormalizedEvent::Control(ProviderControl::AttemptFinished { attempt }) = &mut measured {
        attempt.request_body_sha256 = RENDERED.into();
    }
    let scenario = compacted_scenario(vec![
        answer(
            "a1",
            vec![call("c1", "read", json!({"path":"a"}))],
            FinishReason::ToolCalls,
        ),
        vec![
            measured,
            NormalizedEvent::Control(ProviderControl::Error {
                error,
                retries_used: 0,
            }),
        ],
        text_step("a2", "must not run"),
    ]);
    let long_output = concat!(
        "An expanded tool result would worsen the refusal. This paragraph is longer than the original read result. ",
        "It repeats the same assertion about that result so the replacement adds bytes rather than removing them. ",
        "A different digest for this expanded result does not mean the request is smaller. ",
        "The retry needs a measured reduction in the encoded body before sending another request."
    );
    let run = LAYOUT
        .scope(
            Some(broca_core::compaction_v2::conditions::RECORDED_PLAN_VERSION),
            DECLARED.scope(
                true,
                RENDER_MEDIA.scope(
                    true,
                    COMPACTION.scope(
                        Some(Arc::new(CompactionScript {
                            context_limit: 40_000,
                            rides: vec![Ride::ReplaceTool(2, long_output)],
                        })),
                        Box::pin(ride_placement::new_only(
                            &scenario,
                            cached_config(),
                            vec![],
                            None,
                            scenario.steps.clone(),
                        )),
                    ),
                ),
            ),
        )
        .await;
    assert!(
        run.raw
            .iter()
            .any(|record| matches!(record, Record::ViewApplied(_))),
        "the larger body actually takes the applied view"
    );
    assert_eq!(
        run.requests.len(),
        2,
        "the attempted retry must not leave the renderer"
    );
    let end = run
        .raw
        .iter()
        .find_map(|record| match record {
            Record::RunEnd(end) => Some(end),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        end.error.as_ref().unwrap().parse(),
        json!({"class":"permanent", "detail":{"limit":"request_bytes"}, "message":original_message, "provider":"stub", "provider_code":"media_limit_exceeded", "provider_detail_code":"request_too_large", "status":413})
    );
}
