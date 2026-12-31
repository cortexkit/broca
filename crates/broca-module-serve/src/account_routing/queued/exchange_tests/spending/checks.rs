use super::*;
use broca_protocol::{request::ModelHandle, PauseReason, RunFinishReason, Usage};
use broca_session_loop::{
    shared::{QueuedStartCheck, QueuedStartDecision},
    MemoryParts, Parts,
};
use broca_session_store::record::{
    EntryFacts, PartKind, Pause, RoutingAdmission, RunEnd, RunStart, SpendLimitQuestion, StepStart,
    ValidatedRoutingAdmission,
};

#[path = "fixtures.rs"]
mod fixtures;
use fixtures::*;

type Edit<T> = (&'static str, fn(&mut T));

#[tokio::test]
async fn both_closes_bind_the_exact_current_send_and_frozen_start() {
    for form in [Close::Pause, Close::Error, Close::Cancelled] {
        for replacement in [false, true] {
            let f = fixture(replacement, Some("standard"), None).await;
            let batch = f.batch(form);
            f.accepts(&batch);
            assert_eq!(
                f.check
                    .valid_until_ms(&f.bind, &f.pending, start(&batch), &f.parts),
                None
            );

            for other in [
                BindIdentity {
                    session: "other-session".into(),
                    ..f.bind.clone()
                },
                BindIdentity {
                    harness: "other-harness".into(),
                    ..f.bind.clone()
                },
                BindIdentity {
                    project_root: "other-project".into(),
                    ..f.bind.clone()
                },
            ] {
                assert!(matches!(
                    f.check
                        .check_batch(&other, &f.pending, start(&batch), &batch, &f.parts),
                    QueuedStartDecision::Refused
                ));
            }
            let mut pending = f.pending.clone();
            pending.account_question =
                Some(Box::new(f.edited_question(|question| {
                    question.params.initial_input_bytes += 1
                })));
            assert_eq!(
                id(pending.account_question.as_deref().unwrap()),
                id(f.pending.account_question.as_deref().unwrap())
            );
            assert!(
                matches!(
                    f.check
                        .check_batch(&f.bind, &pending, start(&batch), &batch, &f.parts),
                    QueuedStartDecision::Refused
                ),
                "a changed question with the same id"
            );

            let edits: [Edit<RunStart>; 10] = [
                ("submission", |s| s.submission_id = Some("sub-other".into())),
                ("send id", |s| s.send_id = Some("other-send".into())),
                ("sender", |s| {
                    s.run_choices.as_mut().unwrap()["record"]["sent_by"] =
                        json!(BindPrincipal::Reserved {
                            module_id: "other-sender".into()
                        })
                }),
                ("provider", |s| {
                    s.run_choices.as_mut().unwrap()["config"]["served_provider"] =
                        json!("other-provider")
                }),
                ("model", |s| s.model.model_id = "other-model".into()),
                ("decision", |s| {
                    s.route_decision_id = Some("other-decision".into())
                }),
                ("auth", |s| {
                    s.auth_selection = Some(
                        json!({"credential_id": "other-credential", "auth_method": AuthMethod::ApiKey.as_token()}),
                    )
                }),
                ("carried auth", |s| {
                    s.run_choices.as_mut().unwrap()["config"]["auth_selection"] = json!({"credential_id": "other-credential", "auth_method": AuthMethod::ApiKey.as_token()})
                }),
                ("seeded", |s| s.seeded = Some(true)),
                ("different scope", |s| {
                    s.scope.as_mut().unwrap()["ref"] = json!("other-scope")
                }),
            ];
            for (name, edit) in edits {
                let mut changed = batch.clone();
                edit(start_mut(&mut changed));
                f.refuses(&changed, name);
            }

            let mut different_run = batch.clone();
            start_mut(&mut different_run).run_id = "different-run".into();
            close_run_id(&mut different_run, "different-run");
            f.refuses(
                &different_run,
                "start and close naming the same different run",
            );
            let mut different_close = batch.clone();
            close_run_id(&mut different_close, "different-run");
            f.refuses(&different_close, "wrong run on the close only");

            let mut earlier = batch.clone();
            start_mut(&mut earlier).scope.as_mut().unwrap()["scope_epoch"] =
                json!(scope().scope_epoch - 1);
            f.refuses(&earlier, "earlier scope epoch");
            assert!(
                matches!(
                    f.check.check_batch(
                        &f.bind,
                        &f.pending,
                        start(&batch),
                        &batch,
                        &MemoryParts::default()
                    ),
                    QueuedStartDecision::Refused
                ),
                "unreadable render"
            );
        }
    }
}

#[tokio::test]
async fn both_closes_compare_saved_level_with_the_frozen_applied_level() {
    for replacement in [false, true] {
        for level in [Some("priority"), Some("flex"), Some("spot"), None] {
            let mut f = fixture(replacement, level, None).await;
            let other_render = f
                .parts
                .put(PartKind::RenderConfig, &render("fast"))
                .unwrap();
            for form in [Close::Pause, Close::Error, Close::Cancelled] {
                let batch = f.batch(form);
                assert_eq!(start(&batch).service_tier.as_deref(), Some("fast"));
                f.accepts(&batch);
                let mut changed = batch;
                start_mut(&mut changed).setup = vec![other_render.clone()];
                if level.is_some() {
                    f.refuses(
                        &changed,
                        "changed applied level despite matching requested level",
                    );
                } else {
                    f.accepts(&changed);
                }
            }
        }
    }
}

#[tokio::test]
async fn pause_requires_projected_detail_exact_marker_and_saved_evidence() {
    for replacement in [false, true] {
        let f = fixture(replacement, Some("flex"), None).await;
        let batch = f.batch(Close::Pause);
        f.accepts(&batch);
        let original = pause(&batch).spend_limit.as_ref().unwrap();
        assert_eq!(
            original.detail.card_id.as_deref(),
            Some("fixture-private-card")
        );
        assert!(original.detail.limit.held_nanos.is_none());
        assert!(original.detail.causes.is_none());
        let full = full_detail();
        let edits: [Edit<Pause>; 8] = [
            ("reason", |p| p.reason = PauseReason::AuthRequired),
            ("spending question", |p| {
                p.spend_limit.as_mut().unwrap().question = SpendLimitQuestion::BudgetOwner
            }),
            ("request id", |p| {
                p.spend_limit.as_mut().unwrap().request_id = "different-request".into()
            }),
            ("detail", |p| {
                p.spend_limit.as_mut().unwrap().detail.card_id = None
            }),
            ("missing spending detail", |p| p.spend_limit = None),
            ("missing routing evidence", |p| p.routing_admission = None),
            ("error", |p| {
                p.error = Some(json!({"kind":"pre_model"}).into())
            }),
            ("account limit", |p| {
                p.account_limit = Some(json!({"paused_at_ms": 91}).into())
            }),
        ];
        for (name, edit) in edits {
            let mut changed = batch.clone();
            edit(pause_mut(&mut changed));
            f.refuses(&changed, name);
        }
        let typed: SpendLimitReached = serde_json::from_value(full).unwrap();
        let mut held = batch.clone();
        pause_mut(&mut held)
            .spend_limit
            .as_mut()
            .unwrap()
            .detail
            .limit
            .held_nanos = typed.limit.held_nanos;
        f.refuses(&held, "submitted held amount");
        let mut causes = batch.clone();
        pause_mut(&mut causes)
            .spend_limit
            .as_mut()
            .unwrap()
            .detail
            .causes = typed.causes;
        f.refuses(&causes, "submitted causes");

        let mut changed = batch.clone();
        let record = start_mut(&mut changed).run_choices.as_mut().unwrap()["record"]
            .as_object_mut()
            .unwrap();
        if replacement {
            record.remove("queued_placement_id");
        } else {
            record.insert("queued_placement_id".into(), json!(SECOND));
        }
        f.refuses(&changed, "marker presence");
        if replacement {
            for wrong in [
                "fixture-run:aaaaaaaaaaaaaaaa",
                "another-run:0123456789abcdef",
            ] {
                let mut changed = batch.clone();
                start_mut(&mut changed).run_choices.as_mut().unwrap()["record"]
                    ["queued_placement_id"] = json!(wrong);
                f.refuses(
                    &changed,
                    "marker must equal the saved replacement, not just its prefix or suffix",
                );
            }
        }
        let saved = f
            .pending
            .account_question
            .as_deref()
            .unwrap()
            .validated(SUBMISSION, true)
            .unwrap()
            .admission;
        let mut changed = batch.clone();
        pause_mut(&mut changed).routing_admission = Some(Box::new(evidence(&saved, |e| {
            e["auth_method"] = json!(AuthMethod::ApiKey.as_token())
        })));
        f.refuses(&changed, "saved auth method on the pause");
        let mut added_base = batch.clone();
        pause_mut(&mut added_base).routing_admission = Some(Box::new(evidence(&saved, |e| {
            e["base_wire_model_id"] = json!("new-base-model")
        })));
        assert!(broca_session_store::session::compare_queued_pause(
            start(&added_base),
            pause(&added_base),
            &saved,
            &render("flex")
        )
        .is_ok());
        f.refuses(
            &added_base,
            "base model added to an otherwise valid wire-mode pause",
        );
    }
}

#[tokio::test]
async fn prepared_spending_pause_keeps_a_saved_base_and_exact_request_metadata() {
    for replacement in [false, true] {
        let f = fixture(replacement, Some("spot"), Some("fixture-base")).await;
        let batch = f.batch(Close::Pause);
        f.accepts(&batch);
        let admission = pause(&batch)
            .validated_routing_admission_for_start(start(&batch), &render("spot"))
            .unwrap()
            .unwrap();
        let question = f
            .pending
            .account_question
            .as_deref()
            .unwrap()
            .validated(SUBMISSION, true)
            .unwrap();
        assert_eq!(admission.params_json(), question.admission.params_json());
        assert_eq!(admission.auth_method, AuthMethod::Oauth);
        assert_eq!(
            admission.conversation_key_source,
            question.admission.conversation_key_source
        );
        assert_eq!(admission.pinned_credential_id.as_deref(), Some(A.1));
        assert_eq!(
            admission.base_wire_model_id.as_deref(),
            Some("fixture-base")
        );
    }
}

#[tokio::test]
async fn terminal_spending_close_must_be_unstepped_with_reason_specific_error() {
    for replacement in [false, true] {
        let f = fixture(replacement, Some("priority"), None).await;
        for form in [Close::Error, Close::Cancelled] {
            let batch = f.batch(form);
            f.accepts(&batch);
            let edits: [Edit<RunEnd>; 7] = [
                ("no time", |e| e.ts_ms = None),
                ("no usage", |e| e.usage = None),
                ("claimed model usage", |e| {
                    e.usage.as_mut().unwrap().input_tokens = Some(1)
                }),
                ("claimed retry", |e| e.retries_used = 1),
                ("interrupt reason", |e| {
                    e.interrupt_reason = Some("fixture-interrupt".into())
                }),
                ("wrong finish reason", |e| {
                    e.reason = RunFinishReason::Interrupted
                }),
                ("inconsistent error presence", |e| {
                    e.error = if e.error.is_some() {
                        None
                    } else {
                        Some(json!({"code":"unexpected"}).into())
                    }
                }),
            ];
            for (name, edit) in edits {
                let mut changed = batch.clone();
                let Record::RunEnd(end) = changed.last_mut().unwrap() else {
                    unreachable!()
                };
                edit(end);
                f.refuses(&changed, name);
            }
            let mut marked = batch.clone();
            start_mut(&mut marked).run_choices.as_mut().unwrap()["record"]["queued_placement_id"] =
                json!(SECOND);
            f.refuses(&marked, "marked terminal start");
        }
    }
}

#[tokio::test]
async fn spending_check_allows_only_start_records_before_one_final_close() {
    use broca_session_store::{
        codec::{Digest, Id128},
        record::{
            Attempt, CompactionEnrolled, EnrollmentOverlayRef, PlanNotes, RefreshApplied,
            Retention, RetentionEvent, SetupStub,
        },
    };

    let f = fixture(false, None, None).await;
    for form in [Close::Pause, Close::Error, Close::Cancelled] {
        let mut batch = f.batch(form);
        batch.insert(
            0,
            Record::SetupStub(SetupStub {
                parts: start(&batch).setup.clone(),
                model: start(&batch).model.clone(),
                tool_names: Vec::new(),
                render_key: None,
            }),
        );
        let start_body = [
            input(),
            facts(),
            Record::RefreshApplied(RefreshApplied {
                generation: 1,
                applied_by: "fixture".into(),
                manifest_digest: "fixture-manifest".into(),
                composition_digest: None,
                absent_items: Vec::new(),
                reason: None,
                at_step: None,
                removals: Vec::new(),
            }),
            Record::PlanNotes(PlanNotes {
                generation: 1,
                anchor: 1,
                notes: Vec::new(),
                refused_tools: vec!["fixture-tool".into()],
                model_key: "fixture-model".into(),
                blocks: None,
                moved_tools: Vec::new(),
            }),
            Record::CompactionEnrolled(CompactionEnrolled {
                through_ordinal: 0,
                tag_floor: 0,
                tag_high: 0,
                overlay: EnrollmentOverlayRef {
                    log: Id128([1; 16]),
                    generation: Id128([2; 16]),
                    seq: 1,
                },
            }),
            Record::Retention(Retention {
                event: RetentionEvent::Set,
                at_ms: 50,
                policy: Some(json!({})),
            }),
        ];
        batch.splice(2..2, start_body);
        f.accepts(&batch);

        let mut after = batch.clone();
        after.push(facts());
        f.refuses(&after, "facts after the close");
        let mut missing = batch.clone();
        missing.pop();
        f.refuses(&missing, "absent close");
        let mut changed = batch.clone();
        *changed.last_mut().unwrap() = facts();
        f.refuses(&changed, "changed close");

        for (name, record) in [
            ("earlier pause", f.batch(Close::Pause).pop().unwrap()),
            (
                "earlier end",
                Record::RunEnd(end(RunFinishReason::Cancelled)),
            ),
            (
                "earlier step",
                Record::StepStart(StepStart {
                    answer_check: None,
                    run_id: RUN.into(),
                    step_id: 1,
                    mid: None,
                    started_at_ms: None,
                    account_ref: None,
                    steers: Vec::new(),
                }),
            ),
            (
                "earlier attempt",
                Record::Attempt(Box::new(Attempt {
                    run_id: RUN.into(),
                    step_id: 1,
                    attempt: 1,
                    attempt_id: None,
                    outcome: "complete".into(),
                    http_status: Some(200),
                    request_body_len: 1,
                    request_body_sha256: Digest([1; 32]),
                    response_body_len: 1,
                    response_body_sha256: Digest([2; 32]),
                    ts_ms: 51,
                    sent_at_ms: None,
                    first_content_at_ms: None,
                    last_content_at_ms: None,
                    transport: Some("http".into()),
                    served_account_ref: None,
                    billing: None,
                    telemetry: None,
                    reached_cache: None,
                    requested_cache_ttl_ms: None,
                    tools_digest: None,
                    system_digest: None,
                    signed_floor: None,
                    removed_reasoning: Vec::new(),
                    stopped_usage: None,
                    estimated: Vec::new(),
                    stopped_after_start: None,
                    prepaid_refusal: None,
                })),
            ),
            ("unattached facts", facts()),
        ] {
            let mut changed = batch.clone();
            changed.insert(2, record);
            f.refuses(&changed, name);
        }
    }
}
