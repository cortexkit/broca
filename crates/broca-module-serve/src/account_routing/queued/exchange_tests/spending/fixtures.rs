use super::*;
use broca_session_store::{
    fold::operations::Pending,
    record::{Input, Placement},
};

const DECISION: &str = "fixture-routing-decision";

#[derive(Clone, Copy)]
pub(super) enum Close {
    Pause,
    Error,
    Cancelled,
}

pub(super) struct Fixture {
    pub(super) bind: BindIdentity,
    pub(super) pending: Pending,
    pub(super) parts: MemoryParts,
    pub(super) check: Arc<dyn QueuedStartCheck>,
    start: RunStart,
    pause: Pause,
    replacement: bool,
    level: Option<&'static str>,
    base: Option<&'static str>,
}

fn question(replacement: bool, level: Option<&str>, base: Option<&str>) -> AccountQuestionInput {
    let mut fresh = card_proposal(|p| {
        set_pairs(p, &[A]);
        p["admission_id"] = json!(if replacement { SECOND } else { RUN });
        p["decision_id"] = json!(DECISION);
        if let Some(level) = level {
            p["service_tier"] = json!(level);
        }
    });
    fresh.pinned_credential_id = Some(A.1.into());
    fresh.base_wire_model_id = base.map(str::to_owned);
    fresh.scope = Some(scope());
    fresh
}

pub(super) fn render(level: &str) -> Value {
    json!({"service_tier_applied": level, "wire_mode": "priority", "wire_model_id": "fixture-wire"})
}

pub(super) async fn fixture(
    replacement: bool,
    level: Option<&'static str>,
    base: Option<&'static str>,
) -> Fixture {
    let authorized = scope();
    let h = Harness::new(Cipher::None, Some(&authorized)).await;
    let mut session = h.store.create().await;
    let input = scoped_input(&h, &authorized, question(replacement, level, base));
    let router = &h.router.scoped.as_ref().unwrap().router;
    let answer = with_reply(&h, router, &mut session, input, refusal(full_detail())).await;
    let QueuedExchangeOutcome::SpendingRefused { proof, .. } = answer.outcome else {
        panic!("expected a spending proof: {answer:?}");
    };
    let (mut spend, evidence, check) = proof.prepare(true).unwrap();
    assert_eq!(
        spend.detail,
        serde_json::from_value::<SpendLimitReached>(kept_detail()).unwrap()
    );
    let pending = session.operations.queue[0].clone();
    assert_eq!(
        pending.account_question.as_deref(),
        answer.question.as_ref()
    );
    assert_eq!(spend.request_id, if replacement { SECOND } else { RUN });

    let mut parts = MemoryParts::default();
    let render = render(level.unwrap_or("spot"));
    let render_part = parts.put(PartKind::RenderConfig, &render).unwrap();
    let start = RunStart {
        run_id: RUN.into(),
        model: ModelHandle::new("fixture-wire-provider", "fixture-catalog-model"),
        setup: vec![render_part],
        renderer_version: 1,
        submission_id: Some(SUBMISSION.into()),
        send_id: Some("fixture-send".into()),
        request_identity_digest: None,
        ts_ms: Some(50),
        written_at_ms: None,
        session_class: None,
        retention_secs: None,
        title: None,
        context_limit: None,
        service_tier: Some("fast".into()),
        route_decision_id: Some(DECISION.into()),
        compaction_plan_version: None,
        auth_selection: None,
        run_choices: Some(
            json!({"config": {"served_provider": "fixture-catalog-provider"}, "record": {}}),
        ),
        origin: Some(json!({"kind": "fresh"})),
        principal: Some(json!(BindPrincipal::Direct)),
        scope: Some(json!(SessionScope {
            scope_epoch: authorized.scope_epoch + 1,
            ..authorized
        })),
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded: None,
        refusal_schedule: None,
        imported_ids: None,
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
        render_identity: None,
        model_follow: None,
        refuse_spend_limit: None,
    };
    // The stored pause omits the held amount. Remove it here without calling the production
    // projection so the test can catch a change to that projection.
    spend.detail.limit.held_nanos = None;
    let pause = Pause {
        run_id: RUN.into(),
        reason: PauseReason::SpendLimit,
        ts_ms: Some(51),
        error: None,
        account_limit: None,
        spend_limit: Some(Box::new(spend)),
        unsettled: None,
        routing_admission: Some(Box::new(evidence)),
    };
    Fixture {
        bind: h.bind.clone(),
        pending,
        parts,
        check,
        start,
        pause,
        replacement,
        level,
        base,
    }
}

impl Fixture {
    pub(super) fn edited_question(
        &self,
        edit: impl FnOnce(&mut AccountQuestionInput),
    ) -> AccountQuestion {
        let mut input = question(self.replacement, self.level, self.base);
        edit(&mut input);
        AccountQuestion::new(SUBMISSION, input).unwrap()
    }

    pub(super) fn batch(&self, form: Close) -> Vec<Record> {
        let mut start = self.start.clone();
        let close = match form {
            Close::Pause => {
                if self.replacement {
                    start.run_choices.as_mut().unwrap()["record"]["queued_placement_id"] =
                        json!(SECOND);
                }
                Record::Pause(self.pause.clone())
            }
            Close::Error => Record::RunEnd(end(RunFinishReason::Error)),
            Close::Cancelled => Record::RunEnd(end(RunFinishReason::Cancelled)),
        };
        vec![Record::RunStart(Box::new(start)), close]
    }

    pub(super) fn accepts(&self, batch: &[Record]) {
        assert!(
            matches!(self.verdict(batch), QueuedStartDecision::Blocked),
            "the current blocked start must be accepted"
        );
    }

    pub(super) fn refuses(&self, batch: &[Record], changed: &str) {
        assert!(
            matches!(self.verdict(batch), QueuedStartDecision::Refused),
            "the actor proof must refuse {changed}"
        );
    }

    fn verdict(&self, batch: &[Record]) -> QueuedStartDecision {
        self.check
            .check_batch(&self.bind, &self.pending, start(batch), batch, &self.parts)
    }
}

pub(super) fn end(reason: RunFinishReason) -> RunEnd {
    RunEnd {
        run_id: RUN.into(),
        reason,
        usage: Some(Usage::default()),
        ts_ms: Some(51),
        retries_used: 0,
        interrupt_reason: None,
        error: (reason == RunFinishReason::Error)
            .then(|| json!({"code": "pre_model_refusal"}).into()),
    }
}

pub(super) fn start(batch: &[Record]) -> &RunStart {
    batch
        .iter()
        .find_map(|r| match r {
            Record::RunStart(start) => Some(start.as_ref()),
            _ => None,
        })
        .unwrap()
}

pub(super) fn start_mut(batch: &mut [Record]) -> &mut RunStart {
    batch
        .iter_mut()
        .find_map(|r| match r {
            Record::RunStart(start) => Some(start.as_mut()),
            _ => None,
        })
        .unwrap()
}

pub(super) fn pause(batch: &[Record]) -> &Pause {
    let Record::Pause(pause) = batch.last().unwrap() else {
        panic!("expected a pause")
    };
    pause
}

pub(super) fn pause_mut(batch: &mut [Record]) -> &mut Pause {
    let Record::Pause(pause) = batch.last_mut().unwrap() else {
        panic!("expected a pause")
    };
    pause
}

pub(super) fn close_run_id(batch: &mut [Record], id: &str) {
    match batch.last_mut().unwrap() {
        Record::Pause(close) => close.run_id = id.into(),
        Record::RunEnd(close) => close.run_id = id.into(),
        _ => panic!("expected a close"),
    }
}

pub(super) fn evidence(
    saved: &ValidatedRoutingAdmission,
    edit: impl FnOnce(&mut Value),
) -> RoutingAdmission {
    let mut value = json!({
        "params": saved.params_json(),
        "auth_method": saved.auth_method.as_token(),
        "conversation_key_source": saved.conversation_key_source,
    });
    if let Some(pin) = &saved.pinned_credential_id {
        value["pinned_credential_id"] = json!(pin);
    }
    if let Some(base) = &saved.base_wire_model_id {
        value["base_wire_model_id"] = json!(base);
    }
    edit(&mut value);
    RoutingAdmission::from_json(value, &saved.params.admission_id, true).unwrap()
}

pub(super) fn input() -> Record {
    Record::Input(Input {
        run_id: RUN.into(),
        placement: Placement::RunInput,
        message: Arc::new(
            serde_json::from_value(
                json!({"role": "user", "content": [{"type": "text", "text": "queued input"}]}),
            )
            .unwrap(),
        ),
        media: Vec::new(),
        written_at_ms: Some(50),
        submission_id: None,
        notice: None,
        tags_v1: None,
        receipt_seq: None,
        pruned: Vec::new(),
    })
}

pub(super) fn facts() -> Record {
    Record::EntryFacts(
        EntryFacts {
            ordinal: 1,
            written_at_ms: Some(50),
            tag_base: 0,
            notice: None,
            usage: None,
            generated_under: None,
            native: false,
            render_tags: false,
            clean_reply: false,
            mid: "fixture-message".into(),
            run_id: Some(RUN.into()),
            created_at_ms: Some(50),
            delivery_mode: None,
            delivery_tool_call_id: None,
            client_message_id: None,
            sender: None,
            marks: None,
            no_display_facts: None,
            reasoning_summaries: Vec::new(),
            rich_ui: None,
            runner_tag_base: None,
            legacy_view_seq: None,
            notices: Vec::new(),
            named_speaker: None,
            send_id: Some("fixture-send".into()),
            kept_notice: None,
            reply_method: None,
            imported_display: None,
            changed_by: Vec::new(),
            reply_cleaning: None,
            turn_end_word: None,
        }
        .into(),
    )
}
