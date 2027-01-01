use super::*;
use crate::account_move::{AccountContinue, Answer, Wall};
use crate::durable::{self, Durable, SetupParts};
use crate::parts::{DeploymentParts, SharedParts};
use crate::queue::{queued_send, Queued, Receipt};
use crate::run::Seams;
use crate::spend_limit::{BudgetOwner, BudgetReply, Question, RunBudget};
use broca_core::{provider::StubProvider, stub_plane::StubToolPlane, RunControl, RunRequest};
use broca_protocol::spend_budget::{Period, Scope, SpendLimit, SpendLimitReached, VerdictRequest};
use broca_protocol::{BindIdentity, BindPrincipal, PauseReason, RunFinishReason, RunId, Usage};
use broca_records::record::{AuthSelection, ConversationKeySource};
use broca_session_store::keys::Cipher;
use broca_session_store::record::{
    AccountQuestion, AccountQuestionInput, QueuedAdmission, RoutingAdmission, SpendLimitPause,
    SpendLimitQuestion,
};
use std::sync::Arc;

const SEND: &str = "fixture-send";

struct Refused {
    pause: SpendLimitPause,
    admission: RoutingAdmission,
    budget: RunBudget,
}

#[async_trait::async_trait]
impl AccountContinue<StubProvider> for Refused {
    async fn ask(&self, _: &Wall<'_>) -> Answer<StubProvider> {
        panic!("a blocked fresh start does not ask routing again")
    }

    fn adopted(&self, _: &AuthSelection) {
        panic!("a spending refusal cannot select an account")
    }

    fn spend_budget(&self) -> Option<&RunBudget> {
        Some(&self.budget)
    }

    fn spend_at_admission(&self) -> Option<&SpendLimitPause> {
        Some(&self.pause)
    }

    fn refused_admission(&self) -> Option<&RoutingAdmission> {
        Some(&self.admission)
    }
}

struct NoSpendingCalls;

#[async_trait::async_trait]
impl BudgetOwner for NoSpendingCalls {
    fn needs_check(&self, _: &AuthSelection) -> bool {
        true
    }

    fn rates(&self, _: &str, _: &str) -> Option<broca_provider::spec::CostSchedule> {
        None
    }

    async fn verdict(
        &self,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        _: VerdictRequest,
        _: Question,
        _: tokio::time::Instant,
    ) -> BudgetReply {
        panic!("a blocked fresh start has nothing to reserve or recheck")
    }

    async fn release(&self, _: crate::spend_limit::HoldRelease<'_>) -> bool {
        panic!("a blocked fresh start has nothing to release")
    }
}

#[async_trait::async_trait]
impl broca_core::capability::ApprovalPolicy for NoSpendingCalls {
    async fn decide(
        &self,
        _: &broca_protocol::content::ToolCall,
    ) -> broca_protocol::approval::ApprovalResponse {
        panic!("a blocked fresh start cannot request tool approval")
    }
}

fn saved_params(id: &str) -> serde_json::Value {
    json!({
        "provider": "stub", "model": "m", "affinity_model": "m",
        "conversation_key": "fixture-conversation", "admission_id": id,
        "mode": "admit", "caller": {"runner": "broca"},
        "initial_input_bytes": 16, "initial_input_estimated": true, "hold_wait_max_s": 1,
        "candidates": {"view_digest": "fixture-view", "accounts": [
            {"account_id": "fixture-account", "credential_id": "fixture-key"}
        ]}
    })
}

fn question(submission: &str, id: &str, previous: Option<&str>) -> Record {
    let question = AccountQuestion::new(
        submission,
        AccountQuestionInput {
            params: serde_json::from_value(saved_params(id)).unwrap(),
            auth_method: broca_protocol::AuthMethod::from_token("apikey").unwrap(),
            conversation_key_source: ConversationKeySource::Caller,
            pinned_credential_id: None,
            base_wire_model_id: None,
            provider: "stub".into(),
            model: "m".into(),
            scope: None,
        },
    )
    .unwrap();
    Record::QueuedAdmission(QueuedAdmission {
        submission_id: submission.into(),
        previous_id: previous.map(str::to_owned),
        question: Box::new(question),
    })
}

fn close_prior_run(reason: RunFinishReason) -> Record {
    Record::RunEnd(RunEnd {
        run_id: "r".into(),
        reason,
        usage: None,
        ts_ms: Some(91),
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    })
}

async fn place_interrupted_turn(session: &mut Session<&MemoryBackend>) -> TurnFacts {
    let opening = open_records(false);
    let mut writer = placed(session);
    writer.append(&opening[..4], true).await.unwrap();
    writer.append(&opening[4..], true).await.unwrap();
    let mut closing = terminal("same", None, CallOutcome::Completed, Some(31)).to_vec();
    closing.extend(terminal(
        "same",
        Some("repeat"),
        CallOutcome::NotDispatched,
        Some(41),
    ));
    closing.extend(terminal("last", None, CallOutcome::Interrupted, Some(51)));
    closing.push(Record::BatchEnd(BatchEnd {
        run_id: "r".into(),
        batch_id: "b".into(),
    }));
    writer.append(&closing, true).await.unwrap();
    let turn = newest_turn(writer.inner.conversation()).unwrap();
    assert_eq!(turn.calls[2].unanswered, Some(Unanswered::Interrupted));
    turn
}

async fn create_session<'a>(
    backend: &'a MemoryBackend,
    key: &DeploymentKey,
) -> Session<&'a MemoryBackend> {
    Session::create(
        backend,
        SessionAddr("0123456789abcdef".into()),
        SessionTriple {
            project_root: "/synthetic".into(),
            harness: "broca".into(),
            session: "reader".into(),
        },
        key,
        false,
    )
    .await
    .unwrap()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Close {
    Pause,
    Cancelled,
    Error,
}

async fn run_blocked_start(replacement: bool, close: Close) {
    let backend = MemoryBackend::default();
    let key = DeploymentKey::new(1, &[7; 32]).creating(Cipher::None);
    let mut store = create_session(&backend, &key).await;
    let prior = if close == Close::Cancelled {
        let prior = place_interrupted_turn(&mut store).await;
        placed(&mut store)
            .append(&[close_prior_run(RunFinishReason::Interrupted)], true)
            .await
            .unwrap();
        assert_eq!(newest_turn(store.conversation()), Some(prior.clone()));
        Some(prior)
    } else {
        None
    };

    let run_id = "r".repeat(128);
    let submission_id = format!("sub-{run_id}");
    let request_id = if replacement {
        let id = broca_records::admission_id::second_admission_id(&run_id, 2);
        assert!(
            !id.starts_with(&run_id),
            "the replacement shortens the run ID"
        );
        id
    } else {
        run_id.clone()
    };
    let submission: broca_protocol::request::SubmissionRequest = serde_json::from_value(json!({
        "model": {"provider_module_id": "stub", "model_id": "m"},
        "input": [
            {"role": "user", "content": [{"type": "text", "text": "first"}]},
            {"role": "user", "content": [{"type": "text", "text": "second"}]}
        ],
        "tools": []
    }))
    .unwrap();
    let principal = BindPrincipal::Reserved {
        module_id: "fixture-sender".into(),
    };
    let mut parts = SharedParts::new(Box::new(DeploymentParts::default()));
    let storage = SetupParts {
        backend: &backend,
        key: key.setup_key_for(Cipher::None).unwrap(),
    };
    let mut queued = queued_send(
        &submission_id,
        Some(SEND),
        &submission,
        &Receipt {
            principal: Some(principal.clone()),
            ..Receipt::default()
        },
        Queued::default(),
        None,
        &mut parts,
    )
    .unwrap();
    queued.wait_for_account = Some(true);
    let expected_input = submission.input.clone();
    durable::store_unstored(&mut parts, Some(&storage))
        .await
        .unwrap();
    store
        .append(
            &[
                Record::QueuedSend(queued),
                question(&submission_id, &run_id, None),
            ],
            true,
        )
        .await
        .unwrap();
    if replacement {
        store
            .append(
                &[question(&submission_id, &request_id, Some(&run_id))],
                true,
            )
            .await
            .unwrap();
    }

    let bind = BindIdentity::new("/synthetic", "broca", "reader");
    let mut detail =
        SpendLimitReached::new(SpendLimit::new(Scope::Overall, Period::Day, 20, 19, 5))
            .with_card_id("fixture-card");
    detail.limit.held_nanos = Some(2);
    detail.causes = Some(json!(["held_amount"]));
    let refused = Refused {
        pause: SpendLimitPause {
            detail: detail.clone(),
            request_id: request_id.clone(),
            question: SpendLimitQuestion::RoutingAdmission,
        },
        admission: RoutingAdmission::from_json(
            json!({
                "params": saved_params(&request_id), "auth_method": "apikey",
                "conversation_key_source": "caller"
            }),
            &request_id,
            false,
        )
        .unwrap(),
        budget: RunBudget::new(Arc::new(NoSpendingCalls), bind.clone()),
    };
    let mut request = RunRequest::from_submission(
        submission,
        RunId(run_id.clone()),
        bind.clone(),
        broca_protocol::SubmissionId(submission_id.clone()),
    );
    request.send_id = Some(SEND.into());
    request.principal = Some(principal);
    let pre_model_error = (close == Close::Error).then(|| {
        serde_json::from_value(json!({"class":"permanent", "message":"synthetic refusal"})).unwrap()
    });
    let control = RunControl {
        pre_model_error,
        ..Default::default()
    };
    let provider = StubProvider::new(vec![]);
    let admission = crate::admit::admission(
        &mut request,
        &control,
        &provider,
        store.operations(),
        Some(1_000),
    )
    .unwrap();
    let tools = StubToolPlane::new().with_tool("read", |_| panic!("cancelled before any tool"));
    let seams = Seams {
        provider: &provider,
        tools: &tools,
        bind,
        out: None,
        ordered: None,
        cancel: Default::default(),
        stop: Default::default(),
        accepting_drain: None,
        held: None,
        approval: &NoSpendingCalls,
        hook_plane: None,
        now_ms: &|| 1_000,
        session_address: None,
        compaction_plane: None,
        compaction_session: None,
        compaction_changes: false,
        keep_warm: None,
        shutdown_seal: None,
        account_reports: None,
        max_same_account_wait: Default::default(),
        auth_selection: None,
        step_progress: None,
        model_call_ready: None,
        pause_for_auth_at_start: None,
        account_continue: Some(&refused),
        steer_yields: None,
    };
    if close != Close::Pause {
        // The pre-model refusal must still win when cancellation is also pending.
        seams.cancel.cancel();
    }
    let first = store.next_seq();
    let mut writer_parts = parts.clone();
    let mut writer = Durable {
        writer: &mut store,
        parts: &mut writer_parts,
        store: Some(&storage),
        media: None,
    };
    let finished = crate::run::run(&mut writer, &mut parts, admission, &seams)
        .await
        .unwrap();
    assert!(provider.calls().is_empty());
    assert!(store.operations().queue.is_empty());

    let batch: Vec<_> = store
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(seq, record)| (seq >= first).then_some(record))
        .collect();
    check_batch(
        &batch,
        &run_id,
        &expected_input,
        close,
        replacement.then_some(request_id.as_str()),
    );
    if let Some(prior) = prior {
        assert_eq!(newest_turn(store.conversation()), Some(prior));
    }
    match (close, batch.last().unwrap()) {
        (Close::Pause, Record::Pause(pause)) => {
            assert_eq!(finished.paused, Some(PauseReason::SpendLimit));
            assert_eq!(refused.budget.latest(), Some(detail.clone()));
            let spend = pause.spend_limit.as_deref().unwrap();
            assert_eq!(spend.request_id, request_id);
            assert_eq!(pause.routing_admission.as_deref(), Some(&refused.admission));
            detail.limit.held_nanos = None;
            detail.causes = None;
            assert_eq!(spend.detail, detail);
            assert_eq!(spend.detail.card_id.as_deref(), Some("fixture-card"));
        }
        (Close::Cancelled | Close::Error, Record::RunEnd(end)) => {
            let expected = if close == Close::Cancelled {
                RunFinishReason::Cancelled
            } else {
                RunFinishReason::Error
            };
            assert_eq!(finished.reason, expected);
            assert_eq!(finished.paused, None);
            assert_eq!(end.run_id, run_id);
            assert_eq!(end.reason, expected);
            assert_eq!(end.usage, Some(Usage::default()));
            assert_eq!(end.retries_used, 0);
            assert!(end.interrupt_reason.is_none());
            assert_eq!(
                end.error.as_ref().map(|error| error.parse()),
                control
                    .pre_model_error
                    .map(|error| serde_json::to_value(error).unwrap())
            );
        }
        _ => panic!("the requested close must be the last record"),
    }
}

fn check_batch(
    batch: &[Record],
    run_id: &str,
    wanted_input: &[Message],
    close: Close,
    replacement: Option<&str>,
) {
    let (_, body) = batch.split_last().expect("there must be a close");
    let (start, between) = match body {
        [Record::RunStart(start), between @ ..]
        | [Record::SetupStub(_), Record::RunStart(start), between @ ..] => (start, between),
        _ => panic!("the batch must begin with a fresh start"),
    };
    assert_eq!(start.run_id, run_id);
    assert!(start.auth_selection.is_none());
    assert_eq!(
        start.queued_placement_id().unwrap(),
        if close == Close::Pause {
            replacement
        } else {
            None
        }
    );
    let choices = start.run_choices.as_ref().unwrap();
    assert!(choices["config"].get("queued_placement_id").is_none());
    let mut inputs = Vec::new();
    let mut facts = Vec::new();
    for (index, record) in between.iter().enumerate() {
        match record {
            Record::Input(input) => {
                assert_eq!(input.run_id, run_id);
                assert_eq!(input.placement, Placement::RunInput);
                inputs.push((index, input.message.as_ref()));
            }
            Record::EntryFacts(entry) => {
                assert_eq!(entry.run_id.as_deref(), Some(run_id));
                assert_eq!(entry.send_id.as_deref(), Some(SEND));
                facts.push((index, entry.ordinal));
            }
            Record::RefreshApplied(_)
            | Record::PlanNotes(_)
            | Record::CompactionEnrolled(_)
            | Record::Retention(_) => {}
            other => panic!("unexpected record before the blocked start's close: {other:?}"),
        }
    }
    assert_eq!(inputs.len(), wanted_input.len());
    assert_eq!(facts.len(), wanted_input.len());
    for (((input_index, actual), expected), (facts_index, _)) in
        inputs.into_iter().zip(wanted_input).zip(&facts)
    {
        assert_eq!(actual, expected);
        assert!(input_index < *facts_index);
    }
    assert_eq!(facts[0].1 + 1, facts[1].1);
}

#[tokio::test]
async fn queued_blocked_start_pause_preserves_detail_and_exact_placement() {
    for replacement in [false, true] {
        run_blocked_start(replacement, Close::Pause).await;
    }
}

#[tokio::test]
async fn queued_blocked_start_cancel_places_input_facts_without_touching_the_prior_turn() {
    for replacement in [false, true] {
        run_blocked_start(replacement, Close::Cancelled).await;
    }
}

#[tokio::test]
async fn queued_blocked_start_pre_model_error_wins_over_the_pause_and_cancel() {
    for replacement in [false, true] {
        run_blocked_start(replacement, Close::Error).await;
    }
}

#[tokio::test]
async fn queued_blocked_start_control_ordinary_same_run_cancel_restates_its_calls() {
    let backend = MemoryBackend::default();
    let key = DeploymentKey::new(1, &[7; 32]).creating(Cipher::None);
    let mut store = create_session(&backend, &key).await;
    let mut expected = place_interrupted_turn(&mut store).await;
    placed(&mut store)
        .append(&[close_prior_run(RunFinishReason::Cancelled)], true)
        .await
        .unwrap();
    expected.calls[2].unanswered = Some(Unanswered::Cancelled);
    assert_eq!(newest_turn(store.conversation()), Some(expected));
}
