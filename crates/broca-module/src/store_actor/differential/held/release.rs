use super::*;
use crate::actor::SendPlan;
use crate::held_slots::{HeldReleaseTransport, HeldReleases};
use broca_core::tool_plane::{HeldRelease, HeldReleaseDelivery, SteerYield};
use broca_protocol::{BindPrincipal, Delivery, DeliveryOrder, SubmissionRequest};
use broca_records::record::{FetchOutcome, FrozenProviderDeclarations, ProviderFetch};

mod refusal_orders;

pub(super) fn person(text: &str) -> SubmissionRequest {
    let mut request = request(text);
    request.tools = None;
    request.policy_allowed = Default::default();
    request.principal = Some(BindPrincipal::Reserved {
        module_id: "gateway".into(),
    });
    request
}

pub(super) fn plan() -> SendPlan {
    plan_with_yield(true)
}

fn plan_with_yield(yieldable: bool) -> SendPlan {
    let mut plan = super::super::refresh::plan("do work", &["read"], None, None);
    plan["senders"] = json!([{"module":"gateway", "person":true, "idle_start":true}]);
    plan["tool_items"][0]["provider"] = json!("tools");
    let mut manifest = super::super::refresh::manifest(&plan, "first");
    Arc::make_mut(&mut manifest.tools)[0].module = Some("tools".into());
    manifest.fetches.push(ProviderFetch {
        provider: "tools".into(),
        outcome: FetchOutcome::Answered {
            catalog_digest: "held-catalog".into(),
            tools: manifest.tools.clone(),
            text: None,
            result_ops: None,
            reply: None,
            declarations_frozen: Some(Box::new(FrozenProviderDeclarations {
                late_results: Some(true),
                result_formats: Some(
                    [(
                        "read".into(),
                        serde_json::from_value(json!("tool-result/v1")).unwrap(),
                    )]
                    .into(),
                ),
                yield_tools: yieldable.then(|| ["read".into()].into()),
                ..Default::default()
            })),
            reference_slots: None,
        },
    });
    SendPlan {
        identity: "first".into(),
        manifest: Some(Arc::new(manifest)),
        model_check: None,
    }
}

pub(super) async fn send(
    side: &Side,
    id: &str,
    request: SubmissionRequest,
    plan: Option<SendPlan>,
    ordered: bool,
) -> SendOutcome {
    let order: Option<DeliveryOrder> =
        ordered.then(|| serde_json::from_value(json!({"modes":["steer","idle_start"]})).unwrap());
    side.registry
        .route_submission(
            &side.key,
            crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId(id.into())),
                request: Box::new(request),
                kind: RunKind::FreshOrResume,
                key: SendKey::Minted,
                skip_materialization: false,
                delivery: if plan.is_some() {
                    Delivery::Queue
                } else {
                    Delivery::Steer
                },
                plan: plan.map(Box::new),
                order: order.map(Box::new),
            },
        )
        .await
        .unwrap()
}

async fn held() -> Side {
    held_on(
        Side::new(
            true,
            Cipher::None,
            vec![super::super::super::tests::read_step("m1")],
        )
        .await,
    )
    .await
}

async fn held_on(side: Side) -> Side {
    let started = send(&side, "r1", person("start"), Some(plan()), false).await;
    assert!(matches!(started, SendOutcome::Active { .. }), "{started:?}");
    side.idle().await;
    side
}

struct CheckDurable {
    runtime: Arc<crate::store_open::StoreRuntime>,
    asked: mpsc::UnboundedSender<(SteerYield, String)>,
    ordered: bool,
}

#[async_trait]
impl HeldReleaseTransport for CheckDurable {
    async fn release(
        &self,
        release: &HeldRelease,
        _: &broca_core::tool_plane::HeldReleaseGuard,
    ) -> HeldReleaseDelivery {
        // Read the stored head directly, not the actor's fold, so an unsynced send would fail.
        let view = self
            .runtime
            .current_view(&release.call.bind)
            .await
            .unwrap()
            .unwrap();
        let run = view.operations.run.as_ref().unwrap();
        assert_eq!(run.paused, Some(broca_protocol::PauseReason::ToolHeld));
        if self.ordered {
            assert!(view
                .operations
                .queue
                .iter()
                .any(|entry| entry.submission_id == "sub-steer"));
        } else {
            assert_eq!(run.pending_steers.len(), 1);
        }
        self.asked
            .send((release.reason, release.call.call_key.clone()))
            .unwrap();
        // The sender doesn't wait on the provider's answer.
        std::future::pending().await
    }
}

async fn a_held_release_follows_its_durable_steer(ordered: bool) {
    let initial = held().await;
    let side = initial.restarted().await;
    let (asked, mut seen) = mpsc::unbounded_channel();
    side.executor.slots.with_releases(HeldReleases::new(
        "broca".into(),
        Arc::new(CheckDurable {
            runtime: side.registry.store_runtime().unwrap(),
            asked,
            ordered,
        }),
        |_| panic!("a silent provider did not accept"),
    ));
    let answer = send(&side, "steer", person("after the hold"), None, ordered).await;
    if ordered {
        assert!(matches!(answer, SendOutcome::Pending { .. }), "{answer:?}");
    } else {
        assert!(
            matches!(answer, SendOutcome::Active { ref run_id, .. } if run_id.0 == "r1"),
            "{answer:?}"
        );
    }
    let (reason, key) =
        broca_test_support::wait_for("durable steer released held call", seen.recv(), || {
            "the provider was not asked".into()
        })
        .await
        .unwrap();
    assert_eq!(reason, SteerYield::PersonMessage);
    assert_eq!(side.status().await["held_calls"][0]["call_key"], key);

    let call_id = ToolCallId("c1".into());
    let synced = side.executor.slots.deposit(
        &side.key,
        &call_id,
        &key,
        ToolResult {
            tool_call_id: call_id.clone(),
            output: ToolOutput::Text {
                text: "release result".into(),
            },
            cut: None,
            provider_error_code: None,
            refused: false,
            is_error: false,
        },
    );
    side.registry
        .resume_for_late_result(&side.key)
        .await
        .unwrap();
    broca_test_support::wait_for("held release result durable", synced, || {
        "result not synced".into()
    })
    .await
    .unwrap();
    side.idle().await;
    let calls = side.executor.provider.inner.calls();
    assert_eq!(calls.len(), 1, "the held run alone continued");
    let rendered = serde_json::to_string(&calls[0].prompt).unwrap();
    assert!(
        rendered.contains("after the hold") && rendered.contains("release result"),
        "{rendered}"
    );
    assert_eq!(
        side.executor.tools.0.load(Ordering::SeqCst),
        1,
        "the original tool was never resent"
    );
}

#[tokio::test]
async fn ordered_steer_releases_a_held_call_only_after_the_send_is_durable() {
    a_held_release_follows_its_durable_steer(true).await;
}

#[tokio::test]
async fn legacy_owner_steer_joins_a_held_run_and_releases_only_after_the_steer_is_durable() {
    a_held_release_follows_its_durable_steer(false).await;
}

#[tokio::test]
async fn steer_to_a_run_waiting_on_an_untagged_held_call_logs_why_it_was_not_released() {
    let side = Side::new(
        true,
        Cipher::None,
        vec![super::super::super::tests::read_step("m1")],
    )
    .await;
    let run_id = "untagged-held-run";
    let started = send(
        &side,
        run_id,
        person("start"),
        Some(plan_with_yield(false)),
        false,
    )
    .await;
    assert!(matches!(started, SendOutcome::Active { .. }), "{started:?}");
    side.idle().await;
    let status = side
        .registry
        .run_status(&side.key, RunId(run_id.into()))
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(status).unwrap()["held_calls"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    let capture = broca_test_support::LogCapture::observe(move |event| {
        event.target == "tool_yield" && event.fields.get("run_id").is_some_and(|id| id == run_id)
    });
    let outcome = send(&side, "steer", person("private steer text"), None, false).await;
    assert!(matches!(outcome, SendOutcome::Active { run_id: id, .. } if id.0 == run_id));
    side.idle().await;
    let events = capture.events();
    let [event] = events.as_slice() else {
        panic!("expected one skipped release, got {events:?}");
    };
    assert_eq!(event.level, tracing::Level::INFO);
    assert_eq!(event.message(), "tool yield skipped");
    assert_eq!(
        event.fields["session_address"],
        broca_core::session_addr(&side.key)
    );
    assert_eq!(event.fields["call_id"], "c1");
    assert_eq!(event.fields["provider"], "tools");
    assert_eq!(event.fields["mechanism"], "held_release");
    assert_eq!(event.fields["reason"], "person_message");
    assert_eq!(event.fields["cause"], "tool_not_yieldable");
    assert!(!event
        .fields
        .values()
        .any(|value| value.contains("private steer text")));
}

/// A steer from the person that leaves its model to the session, as an owner's client sends it.
fn inheriting(text: &str) -> SubmissionRequest {
    let mut request = person(text);
    request.inherit_frozen = [broca_protocol::request::InheritedParam::Model]
        .into_iter()
        .collect();
    request
}

/// Accept a refresh whose plan is written for another model than the one `r1` froze. With
/// `chooses`, the plan also selects that model for the session's next runs.
async fn select_another_model(side: &Side, chooses: bool) {
    let pinned = super::super::refresh::manifest(
        &super::super::refresh::plan(
            "for another model",
            &["read"],
            Some(json!({"provider":"stub", "id":"m2"})),
            chooses.then(|| json!({"provider": "stub", "model": "m2"})),
        ),
        "pending-model",
    );
    let refresh = side
        .registry
        .route_session_refresh(
            &side.key,
            1,
            "immediately".into(),
            Box::new(pinned),
            Vec::new(),
            None,
        )
        .await
        .unwrap();
    assert!(
        matches!(
            refresh,
            crate::actor::SessionRefreshOutcome::Accepted { .. }
        ),
        "{refresh:?}"
    );
}

#[tokio::test]
async fn ordered_steer_into_a_held_run_does_not_apply_the_next_runs_plan() {
    let side = held().await;
    select_another_model(&side, false).await;
    let steer = send(&side, "steer", person("same run"), None, true).await;
    assert!(matches!(steer, SendOutcome::Pending { .. }), "{steer:?}");
}

#[tokio::test]
async fn legacy_steer_into_a_held_run_keeps_the_frozen_model_after_a_refresh() {
    let side = held().await;
    select_another_model(&side, true).await;
    let steer = send(&side, "steer", inheriting("same run"), None, false).await;
    assert!(
        matches!(steer, SendOutcome::Active { ref run_id, .. } if run_id.0 == "r1"),
        "{steer:?}"
    );
}

async fn keyed_ordered_steer(side: &Side, text: &str) -> SendOutcome {
    side.registry
        .route_submission(
            &side.key,
            crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId("steer-k1".into())),
                request: Box::new(inheriting(text)),
                kind: RunKind::FreshOrResume,
                key: SendKey::SendId("k1".into()),
                skip_materialization: false,
                delivery: Delivery::Steer,
                plan: None,
                order: Some(Box::new(
                    serde_json::from_value(json!({"modes":["steer","idle_start"]})).unwrap(),
                )),
            },
        )
        .await
        .unwrap()
}

/// The send is queued while `r1` runs and is retried after a restart left `r1` waiting on a
/// hold. Both admissions must resolve the model the run froze, not the refresh's selection, or
/// the retry no longer matches its queued send.
#[tokio::test]
async fn keyed_ordered_steer_retried_into_a_held_run_keeps_the_frozen_model() {
    let side = Side::new(
        true,
        Cipher::None,
        vec![super::super::super::tests::read_step("m1")],
    )
    .await;
    side.executor.tools.1.store(true, Ordering::SeqCst);
    let started = send(&side, "r1", person("start"), Some(plan()), false).await;
    assert!(matches!(started, SendOutcome::Active { .. }), "{started:?}");
    broca_test_support::wait_until("tool waiting for stop", || async {
        if side.executor.tools.0.load(Ordering::SeqCst) == 1 {
            Ok(())
        } else {
            Err("not dispatched".into())
        }
    })
    .await;
    select_another_model(&side, true).await;
    let queued = keyed_ordered_steer(&side, "while the tool runs").await;
    assert!(matches!(queued, SendOutcome::Pending { .. }), "{queued:?}");
    side.registry.begin_stop();
    side.idle().await;
    assert!(side.registry.stop_and_seal().await);
    let restarted = side.restarted().await;
    restarted
        .registry
        .route_status(&restarted.key)
        .await
        .unwrap();
    restarted.idle().await;
    assert_eq!(
        restarted.status().await["held_calls"]
            .as_array()
            .map(Vec::len),
        Some(1),
        "the restart left r1 waiting on its hold"
    );
    let retried = keyed_ordered_steer(&restarted, "while the tool runs").await;
    assert!(
        matches!(retried, SendOutcome::Pending { .. }),
        "{retried:?}"
    );
    assert!(restarted.registry.stop_and_seal().await);
}

/// A person's steer stored before a restart, while no release could be sent, is asked for once
/// the restarted actor parks the held run again.
async fn a_restart_rearms_the_release_for_a_stored_person_steer(ordered: bool) {
    let initial = held().await;
    let answer = send(
        &initial,
        "steer",
        person("before the restart"),
        None,
        ordered,
    )
    .await;
    if ordered {
        assert!(matches!(answer, SendOutcome::Pending { .. }), "{answer:?}");
    } else {
        assert!(matches!(answer, SendOutcome::Active { .. }), "{answer:?}");
    }
    let side = initial.restarted().await;
    let (asked, mut seen) = mpsc::unbounded_channel();
    side.executor.slots.with_releases(HeldReleases::new(
        "broca".into(),
        Arc::new(CheckDurable {
            runtime: side.registry.store_runtime().unwrap(),
            asked,
            ordered,
        }),
        |_| panic!("a silent provider did not accept"),
    ));
    // Boot recovery opens the held session's actor, which parks the run again.
    let sweep = side.registry.recover_store_crash_orphans().await.unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    let (reason, key) =
        broca_test_support::wait_for("reopened hold asked for release", seen.recv(), || {
            "the stored steer did not ask the provider after the restart".into()
        })
        .await
        .unwrap();
    assert_eq!(reason, SteerYield::PersonMessage);
    assert_eq!(side.status().await["held_calls"][0]["call_key"], key);
}

#[tokio::test]
async fn a_restart_rearms_the_release_for_a_stored_legacy_steer() {
    a_restart_rearms_the_release_for_a_stored_person_steer(false).await;
}

#[tokio::test]
async fn a_restart_rearms_the_release_for_a_queued_ordered_steer() {
    a_restart_rearms_the_release_for_a_stored_person_steer(true).await;
}

/// A person can have a steer still waiting from an earlier run. Recovery must not
/// ask a held call to return for a steer that cannot land on the parked run.
#[tokio::test]
async fn service_tier_controls_which_waiting_steer_rearms_a_hold() {
    use broca_session_loop::queue::{queued_send, Queued, Receipt};
    use broca_session_store::backend::{LocalBackend, SessionAddr};
    use broca_session_store::record::{DeliveryOrdered, Record};

    let side = held().await.restarted().await;
    assert!(side.registry.slot_state(&side.key).is_none());
    let runtime = side.registry.store_runtime().unwrap();
    let class = runtime.class_of(&side.key).unwrap().unwrap();
    let session = Session::load(
        LocalBackend::new(class.store_root(&side.dir)),
        SessionAddr(broca_core::session_addr(&side.key)),
        &crate::store_open::triple(&side.key),
        runtime.deployment(),
    )
    .await
    .unwrap();
    let mut parts = runtime.parts_for(class, side.cipher).clone();
    let mut actor = crate::store_actor::StoreActor::new(
        side.key.clone(),
        session,
        side.executor.clone(),
        Box::new(parts.clone()),
    );
    assert!(actor.waiting_on_hold());
    for level in ["fast", "standard"] {
        let mut request = person("while waiting");
        request.service_tier_level = Some(level.to_owned());
        let send = queued_send(
            level,
            None,
            &request,
            &Receipt::default(),
            Queued::default(),
            None,
            &mut parts,
        )
        .unwrap();
        let order = DeliveryOrdered {
            submission_id: level.into(),
            order: json!({"modes":["steer"]}),
            sent_by: Some(serde_json::to_value(request.principal.unwrap()).unwrap()),
        };
        Writer::append(
            &mut actor.session,
            &[Record::DeliveryOrdered(order), Record::QueuedSend(send)],
            true,
        )
        .await
        .unwrap();
        assert_eq!(actor.pending_person_steer().await, level == "standard");
    }
}

/// Stands in for a release still waiting out a provider reload: it reports whether its claim was
/// still open when the wait ended.
struct WaitsOutReload(mpsc::UnboundedSender<bool>);

#[async_trait]
impl HeldReleaseTransport for WaitsOutReload {
    async fn release(
        &self,
        _: &HeldRelease,
        guard: &broca_core::tool_plane::HeldReleaseGuard,
    ) -> HeldReleaseDelivery {
        self.0.send(true).unwrap();
        guard.cancel.cancelled().await;
        self.0.send(guard.is_open()).unwrap();
        HeldReleaseDelivery::Undelivered
    }
}

#[tokio::test]
async fn stopping_the_run_abandons_a_release_still_waiting_to_be_sent() {
    let initial = held().await;
    let side = initial.restarted().await;
    let (waiting, mut seen) = mpsc::unbounded_channel();
    side.executor.slots.with_releases(HeldReleases::new(
        "broca".into(),
        Arc::new(WaitsOutReload(waiting)),
        |_| panic!("an abandoned release was accepted"),
    ));
    let answer = send(&side, "steer", person("after the hold"), None, false).await;
    assert!(matches!(answer, SendOutcome::Active { .. }), "{answer:?}");
    let started = broca_test_support::wait_for("release waiting", seen.recv(), || {
        "the provider was not asked".into()
    })
    .await;
    assert_eq!(started, Some(true));
    assert_eq!(
        side.registry
            .route_cancel(&side.key, RunId("r1".into()))
            .await
            .unwrap(),
        crate::actor::CancelOutcome::Ack
    );
    let open =
        broca_test_support::wait_for("Stop reaches the waiting release", seen.recv(), || {
            "the release kept waiting after Stop".into()
        })
        .await;
    assert_eq!(open, Some(false), "the release was abandoned, not sent");
}

#[tokio::test]
async fn ordered_steer_into_a_held_run_checks_media_on_the_frozen_model() {
    let side = held().await;
    let mut steer = person("image on the held run");
    steer.model.model_id = "other-model".into();
    steer.input[0]
        .content
        .push(broca_protocol::content::ContentBlock::Media(
            broca_protocol::content::MediaRef {
                kind: broca_protocol::content::MediaKind::Image,
                mime: "image/png".into(),
                byte_size: 128,
                sha256: "a".repeat(64),
                width: Some(1),
                height: Some(1),
            },
        ));
    let answer = send(&side, "steer", steer, None, true).await;
    assert!(
        matches!(answer, SendOutcome::DeliveryRefused { code: "media_unsupported", ref message, .. }
        if message.contains("stub/m") && !message.contains("other-model")),
        "{answer:?}"
    );
}

/// A step that calls `read` twice, as `c1` and `c2`.
pub(super) fn two_reads(id: &str) -> Vec<broca_protocol::NormalizedEvent> {
    let mut step = super::super::super::tests::read_step(id);
    if let broca_protocol::NormalizedEvent::Control(
        broca_protocol::ProviderControl::AssistantMessage { message },
    ) = &mut step[0]
    {
        let mut second = message.content[0].clone();
        if let broca_protocol::content::ContentBlock::ToolCall(call) = &mut second {
            call.tool_call_id = ToolCallId("c2".into());
        }
        message.content.push(second);
    }
    step
}

/// Says which call each release asked for, and that it was sent.
struct Asked(mpsc::UnboundedSender<String>);

#[async_trait]
impl HeldReleaseTransport for Asked {
    async fn release(
        &self,
        release: &HeldRelease,
        _: &broca_core::tool_plane::HeldReleaseGuard,
    ) -> HeldReleaseDelivery {
        self.0.send(release.call.call_key.clone()).unwrap();
        HeldReleaseDelivery::Sent
    }
}

pub(super) fn held_key(side: &Side, id: &str) -> String {
    let held = side.executor.tools.3.lock().unwrap();
    held.iter()
        .find(|(call, _)| call.0 == id)
        .map(|(_, key)| key.clone())
        .unwrap()
}

/// A sibling whose reply never came closes as an unknown outcome while the batch stays parked
/// on its other hold. That hold can still be released.
#[tokio::test]
async fn a_siblings_unknown_outcome_leaves_the_surviving_hold_releasable() {
    let side = Side::new(true, Cipher::None, vec![two_reads("m1")]).await;
    side.executor.tools.2.store(true, Ordering::SeqCst);
    let started = send(&side, "r1", person("start"), Some(plan()), false).await;
    assert!(matches!(started, SendOutcome::Active { .. }), "{started:?}");
    side.idle().await;
    assert_eq!(
        side.status().await["held_calls"].as_array().map(Vec::len),
        Some(1)
    );
    let (asked, mut seen) = mpsc::unbounded_channel();
    side.executor.slots.with_releases(HeldReleases::new(
        "broca".into(),
        Arc::new(Asked(asked)),
        |_| {},
    ));
    let answer = send(&side, "steer", person("about the survivor"), None, false).await;
    assert!(matches!(answer, SendOutcome::Active { .. }), "{answer:?}");
    let key = broca_test_support::wait_for("surviving hold asked", seen.recv(), || {
        "the surviving hold was never asked for".into()
    })
    .await;
    assert_eq!(key, Some(held_key(&side, "c1")));
}

/// When a resumed batch parks again on its other held call, a person's steer that still waits
/// asks for that call too.
#[tokio::test]
async fn a_batch_parked_again_on_its_next_hold_asks_for_the_waiting_steer() {
    let side = Side::new(true, Cipher::None, vec![two_reads("m1")]).await;
    let started = send(&side, "r1", person("start"), Some(plan()), false).await;
    assert!(matches!(started, SendOutcome::Active { .. }), "{started:?}");
    side.idle().await;
    // No release service yet: the steer is stored and waits, and nothing is asked.
    let answer = send(&side, "steer", person("while both run"), None, false).await;
    assert!(matches!(answer, SendOutcome::Active { .. }), "{answer:?}");
    let (asked, mut seen) = mpsc::unbounded_channel();
    side.executor.slots.with_releases(HeldReleases::new(
        "broca".into(),
        Arc::new(Asked(asked)),
        |_| {},
    ));
    let first = ToolCallId("c1".into());
    let synced = side.executor.slots.deposit(
        &side.key,
        &first,
        &held_key(&side, "c1"),
        ToolResult {
            tool_call_id: first.clone(),
            output: ToolOutput::Text {
                text: "first done".into(),
            },
            cut: None,
            provider_error_code: None,
            refused: false,
            is_error: false,
        },
    );
    side.registry
        .resume_for_late_result(&side.key)
        .await
        .unwrap();
    broca_test_support::wait_for("first result durable", synced, || {
        "the first result was not synced".into()
    })
    .await
    .unwrap();
    side.idle().await;
    let key = broca_test_support::wait_for("next hold asked", seen.recv(), || {
        "the batch parked again without asking for its next hold".into()
    })
    .await;
    assert_eq!(key, Some(held_key(&side, "c2")));
    assert_eq!(
        side.status().await["held_calls"].as_array().map(Vec::len),
        Some(1)
    );
}

/// A send queued behind a run paused for a restart, retried after a refresh chose another
/// model, still matches its queued self: both admissions keep the paused run's frozen model.
#[tokio::test]
async fn keyed_ordered_steer_retried_into_a_restart_paused_run_keeps_the_frozen_model() {
    let side = Side::new(
        true,
        Cipher::None,
        vec![super::super::super::tests::auth_failure()],
    )
    .await;
    *side.executor.pause_as.lock().unwrap() = Some(broca_protocol::PauseReason::Restart);
    let started = send(&side, "r1", person("start"), Some(plan()), false).await;
    assert!(matches!(started, SendOutcome::Active { .. }), "{started:?}");
    side.idle().await;
    let queued = keyed_ordered_steer(&side, "while paused").await;
    assert!(matches!(queued, SendOutcome::Pending { .. }), "{queued:?}");
    select_another_model(&side, true).await;
    let retried = keyed_ordered_steer(&side, "while paused").await;
    assert!(
        matches!(retried, SendOutcome::Pending { .. }),
        "{retried:?}"
    );
}

/// Shutting the session's actor down closes a release still waiting to be sent: nothing may
/// detach a held call while broca drains.
#[tokio::test]
async fn shutdown_abandons_a_release_still_waiting_to_be_sent() {
    let initial = held().await;
    let side = initial.restarted().await;
    let (waiting, mut seen) = mpsc::unbounded_channel();
    side.executor.slots.with_releases(HeldReleases::new(
        "broca".into(),
        Arc::new(WaitsOutReload(waiting)),
        |_| panic!("an abandoned release was accepted"),
    ));
    let answer = send(&side, "steer", person("before shutdown"), None, false).await;
    assert!(matches!(answer, SendOutcome::Active { .. }), "{answer:?}");
    let started = broca_test_support::wait_for("release waiting", seen.recv(), || {
        "the provider was not asked".into()
    })
    .await;
    assert_eq!(started, Some(true));
    assert!(side.registry.stop_and_seal().await);
    let open =
        broca_test_support::wait_for("shutdown reaches the waiting release", seen.recv(), || {
            "the release kept waiting through shutdown".into()
        })
        .await;
    assert_eq!(open, Some(false), "the release was abandoned, not sent");
}

/// A person's message that waits behind a held call has the provider asked to hand the call back
/// when the chat opens, also when the chat is frozen. Only a call that waits for a person isn't asked
/// for until the thaw, because nothing could go on with the answer.
#[tokio::test]
async fn harness_freeze_asks_for_a_call_held_for_a_person_only_after_the_thaw() {
    for person in [false, true] {
        asks_for_the_held_call(person).await;
    }
}

async fn asks_for_the_held_call(for_person: bool) {
    use super::harness_freeze::{freeze, seed, thaw};
    let steps = vec![super::super::super::tests::read_step("m1")];
    let initial = held_on(if for_person {
        Side::for_person(steps).await
    } else {
        Side::new(true, Cipher::None, steps).await
    })
    .await;
    let answer = send(&initial, "steer", person("before the freeze"), None, false).await;
    assert!(matches!(answer, SendOutcome::Active { .. }), "{answer:?}");
    let frozen = initial.restarted().await;
    seed(&frozen, &[freeze()]).await;
    let thawed = frozen.restarted().await;
    seed(&thawed, &[thaw()]).await;
    for (side, asks) in [(&frozen, !for_person), (&thawed, true)] {
        let (asked, mut seen) = mpsc::unbounded_channel();
        side.executor.slots.with_releases(HeldReleases::new(
            "broca".into(),
            Arc::new(Asked(asked)),
            |_| {},
        ));
        side.registry.actor_for(&side.key).await.unwrap();
        side.idle().await;
        if asks {
            let key = broca_test_support::wait_for("the hold asked", seen.recv(), || {
                "the waiting message asked for nothing".into()
            })
            .await;
            assert_eq!(key, Some(held_key(side, "c1")));
        } else {
            // A request goes out on a task of its own, which gets its turn here.
            side.idle().await;
            assert!(
                seen.try_recv().is_err(),
                "a frozen chat asked for a person's call"
            );
        }
        assert!(side.registry.stop_and_seal().await);
    }
}
