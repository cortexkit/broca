use super::{ask, Attempt, Instant, LoopError, Question, ResultOfCheck, RunBudget, Writer};
use broca_protocol::json::Json;
use broca_protocol::spend_budget::{CardPolicy, SpendLimit};
use broca_session_store::record::StepSpendQuestionInput;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy)]
pub(in crate::run) enum Precheck {
    Ordinary,
    Search,
    LastQuestion,
    RepeatWithoutCard,
}

pub(in crate::run) async fn last_question<W: Writer>(
    writer: &mut W,
    budget: &RunBudget,
    first: &Question,
    cancel: &CancellationToken,
    deadline: Instant,
    since: u64,
) -> Result<ResultOfCheck, LoopError> {
    let terms = first.terms();
    let mut json = serde_json::json!({"kind": terms.kind()});
    let map = json.as_object_mut().expect("terms are an object");
    for (name, value) in [
        (
            "request_id",
            terms.request_id().map(serde_json::Value::from),
        ),
        ("hold_id", terms.hold_id().map(serde_json::Value::from)),
        ("run_id", terms.run_id().map(serde_json::Value::from)),
        ("agent_id", terms.agent_id().map(serde_json::Value::from)),
        (
            "project_id",
            terms.project_id().map(serde_json::Value::from),
        ),
        (
            "est_cost_nanos",
            terms.est_cost_nanos().map(serde_json::Value::from),
        ),
    ] {
        if let Some(value) = value {
            map.insert(name.into(), value);
        }
    }
    let question = if first.terms().card().is_none() {
        first.clone()
    } else {
        Question::new(
            StepSpendQuestionInput {
                run_id: first.run_id().to_owned(),
                step_id: first.step_id(),
                placement_id: first.placement_id().to_owned(),
                issuer: first.issuer().to_owned(),
                started_at_ms: since,
                credential_id: first.credential_id().to_owned(),
                phase: first.phase(),
            },
            &json.to_string(),
        )
        .map_err(|error| LoopError::Parts(error.to_string()))?
    };
    let saved = super::run_state(writer).step_spend_question() == Some(&question);
    let owner = budget.exact_owner(deadline).await;
    ask(
        writer,
        budget,
        Attempt {
            question,
            owner,
            saved,
            persist_first: false,
            named_target: None,
            limit: None,
            deadline,
            cancel,
            gate: None,
            precheck: Precheck::LastQuestion,
        },
    )
    .await
}

impl Precheck {
    pub(in crate::run) fn enabled(self) -> bool {
        matches!(self, Self::Search)
    }

    pub(super) fn required(self) -> bool {
        !matches!(self, Self::Ordinary)
    }

    pub(super) fn saves_refusal(self) -> bool {
        matches!(self, Self::LastQuestion)
    }
}

impl Attempt<'_> {
    pub(super) fn search_refusal(&self, limit: &SpendLimit, raw: Option<Json>) -> Option<Json> {
        let initial =
            self.precheck.enabled() && self.question.terms().card() == Some(CardPolicy::Never);
        let repeat = matches!(self.precheck, Precheck::RepeatWithoutCard)
            && self.question.terms().card().is_none();
        if !initial && !repeat {
            return None;
        }
        let raw = raw.or_else(|| serde_json::to_value(limit).ok().map(Json::from))?;
        (!repeat
            || crate::key_search::classify_limit(&raw, self.question.credential_id())
                == crate::key_search::LimitKind::OwnKey)
            .then_some(raw)
    }
}

#[cfg(test)]
#[test]
fn key_search_repeat_requires_the_present_keys_own_terminal_refusal() {
    use broca_session_store::record::{StepSpendPhase, StepSpendQuestionInput};
    let question = Question::new(
        StepSpendQuestionInput {
            run_id: "run".into(),
            step_id: 2,
            placement_id: "run".into(),
            issuer: "tracker".into(),
            started_at_ms: 10,
            credential_id: "key-a".into(),
            phase: StepSpendPhase::Placement,
        },
        r#"{"est_cost_nanos":42,"kind":"model"}"#,
    )
    .unwrap();
    let cancel = CancellationToken::new();
    let attempt = Attempt {
        question,
        owner: None,
        saved: true,
        persist_first: false,
        named_target: None,
        limit: None,
        deadline: Instant::now(),
        cancel: &cancel,
        gate: None,
        precheck: Precheck::RepeatWithoutCard,
    };
    for (scope, id, reason, starts) in [
        ("sign_in", "key-a", "limit_reached", true),
        ("sign_in", "key-a", "totals_unsynced", false),
        ("sign_in", "key-a", "declined", false),
        ("sign_in", "key-b", "limit_reached", false),
        ("project", "key-a", "limit_reached", false),
    ] {
        let raw = serde_json::json!({"scope":scope,"id":id,"period":"day","limit_nanos":1,"spent_nanos":1,"resets_at_ms":100,"reason":reason});
        let limit = serde_json::from_value(raw.clone()).unwrap();
        assert_eq!(
            attempt.search_refusal(&limit, Some(raw.clone().into())),
            starts.then(|| raw.into())
        );
    }
}
