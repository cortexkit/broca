use super::*;
use broca_module::executor::StoreRunError;
use broca_module_serve::account_routing::model_placement_finished_body;
use broca_session_loop::spend_limit::ReleaseAccount;
use broca_session_store::{
    fold::operations::{RecordedSettings, SettingsAt},
    record::{ModelChangePhase, Record},
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Action {
    Finish,
    Release,
    HoldOnly,
}

struct Retirement {
    seq: u64,
    id: String,
    auth: Option<Value>,
    unanswered: Option<Box<broca_session_store::record::ModelChange>>,
    action: Action,
    before_return: bool,
}

impl Retirement {
    fn for_settings(
        seq: u64,
        settings: &SettingsAt,
        action: Action,
        before_return: bool,
    ) -> Option<Self> {
        let auth = settings
            .refrozen_auth
            .as_ref()
            .or(settings.start.auth_selection.as_ref())
            .cloned();
        let id = settings
            .model_placement
            .as_ref()
            .and_then(|placement| placement.admission_id())
            .or_else(|| {
                auth.as_ref()?
                    .pointer("/account_decision/admission_id")?
                    .as_str()
            })?
            .to_owned();
        if !broca_records::admission_id::is_of_run(&id, &settings.start.run_id) {
            return None;
        }
        Some(Self {
            seq,
            id,
            auth,
            unanswered: None,
            action,
            before_return,
        })
    }
}

fn retirements(records: &[(u64, Record)], run_id: &str) -> Vec<Retirement> {
    use ModelChangePhase::*;
    let mut settings = None;
    let mut sent = std::collections::BTreeSet::new();
    let mut asked = None;
    let mut prior = None;
    let mut pending = Vec::new();
    for (seq, record) in records {
        match record {
            Record::RunStart(start) if start.run_id == run_id => {
                settings = Some(RecordedSettings::new(*seq, start));
            }
            _ => {}
        }
        let Some(settings) = &mut settings else {
            continue;
        };
        let before = settings.at(seq.saturating_sub(1));
        match record {
            Record::Attempt(attempt)
                if attempt.run_id == run_id && attempt.sent_at_ms.is_some() =>
            {
                if let Some(current) = before.and_then(|before| {
                    Retirement::for_settings(*seq, before, Action::HoldOnly, false)
                }) {
                    sent.insert(current.id);
                }
            }
            Record::ModelChange(change) if change.run_id == run_id => match change.phase {
                Asked => {
                    asked = change
                        .validated_question(true)
                        .ok()
                        .flatten()
                        .map(|question| (question.admission.params.admission_id, change.clone()));
                    prior = None;
                }
                Sending => {
                    prior = before.and_then(|before| {
                        Retirement::for_settings(*seq, before, Action::HoldOnly, false)
                    });
                }
                Done => {
                    if let Some(mut old) = prior.take() {
                        old.seq = *seq;
                        old.action = if sent.contains(&old.id) {
                            Action::Finish
                        } else {
                            Action::Release
                        };
                        pending.push(old);
                    }
                    asked = None;
                }
                Failed if change.question.is_some() => {
                    if let Some(mut old) = prior.take() {
                        old.seq = *seq;
                        pending.push(old);
                    }
                    if let Some(trial) = before.and_then(|before| {
                        Retirement::for_settings(*seq, before, Action::Finish, true)
                    }) {
                        pending.push(trial);
                    }
                    asked = None;
                }
                Failed | Dropped => {
                    if let Some((id, asked)) = asked.take() {
                        let auth = before
                            .and_then(|before| {
                                Retirement::for_settings(*seq, before, Action::Release, false)
                            })
                            .filter(|trial| trial.id == id)
                            .and_then(|trial| trial.auth);
                        pending.push(Retirement {
                            seq: *seq,
                            id,
                            unanswered: auth.is_none().then_some(asked),
                            auth,
                            action: Action::Release,
                            before_return: false,
                        });
                    }
                    prior = None;
                }
            },
            _ => {}
        }
        settings.observe(*seq, record);
    }
    pending
}

pub(in crate::executor) async fn recover_retirements(
    executor: &LiveLoopExecutor,
    writer: &impl broca_session_loop::Writer,
    req: &RunRequest,
    return_pending: bool,
) -> Result<bool, StoreRunError> {
    let run_id = req.run_id.0.as_str();
    let records = writer
        .open_run_tail(run_id, 0)
        .await
        .map_err(|error| store_run_error(error.into()))?;
    let pending = retirements(&records, run_id);
    let last_return = pending
        .iter()
        .rev()
        .find(|retirement| retirement.before_return)
        .map(|retirement| retirement.seq);
    let mut permits_return = !return_pending;
    let history = writer.account_report_prefix();
    let scoped = executor
        .routing
        .as_ref()
        .map(|routing| routing.for_session(&executor.plane, &req.session, req.scope.as_ref()))
        .filter(|routing| req.scope.is_none() || matches!(routing, Cow::Owned(_)));
    for retired in pending {
        if let Some(asked) = retired
            .unanswered
            .as_ref()
            .filter(|_| broca_module::model_change::changes_model_in_a_run())
        {
            if let Some(question) = asked
                .validated_question(true)
                .ok()
                .flatten()
                .filter(|question| question.scope == req.scope)
            {
                super::release_unanswered(executor, &req.session, question).await;
            }
            continue;
        }
        let acknowledged = match (&scoped, retired.action) {
            (Some(routing), Action::Finish) => {
                let event = format!("{history}:{}", retired.seq);
                routing
                    .observe_model_placement_finished(model_placement_finished_body(
                        &event,
                        &retired.id,
                        run_id,
                    ))
                    .await
            }
            (Some(routing), Action::Release) => {
                routing.release_answered_with_retry(&retired.id).await
            }
            _ => false,
        };
        if return_pending && retired.before_return && last_return == Some(retired.seq) {
            permits_return = acknowledged;
        }
        if let (Some(owner), Some(auth)) = (&executor.spend_budget, retired.auth) {
            release_hold(owner.clone(), req, retired.id, auth).await;
        }
    }
    Ok(permits_return)
}

pub(super) async fn retire_recovered(
    executor: &LiveLoopExecutor,
    req: &RunRequest,
    retired: broca_session_loop::model_change::Retirement<'_>,
) {
    if !broca_records::admission_id::is_of_run(retired.admission_id, retired.run_id) {
        return;
    }
    if let Some(client) = executor.routing.as_ref() {
        let client = client.for_session(&executor.plane, &req.session, req.scope.as_ref());
        if req.scope.is_none() || matches!(client, Cow::Owned(_)) {
            if retired.used {
                client
                    .observe_model_placement_finished(model_placement_finished_body(
                        retired.event_id,
                        retired.admission_id,
                        retired.run_id,
                    ))
                    .await;
            } else {
                client.release_with_retry(retired.admission_id).await;
            }
        }
    }
    if let Some(owner) = &executor.spend_budget {
        release_hold(
            owner.clone(),
            req,
            retired.admission_id.to_owned(),
            retired.auth.clone(),
        )
        .await;
    }
}

async fn release_hold(
    owner: Arc<dyn broca_session_loop::spend_limit::BudgetOwner>,
    req: &RunRequest,
    id: String,
    auth: Value,
) {
    let budget = Arc::new(RunBudget::new(owner, req.session.clone()));
    budget.model_placement(id);
    budget.recover_placement_hold(&auth);
    let scope = req.scope.clone();
    budget
        .release(&req.run_id.0, move || {
            let scope = scope.clone();
            let selection = serde_json::from_value(auth.clone()).ok();
            async move { Ok(selection.map(|selection| ReleaseAccount { scope, selection })) }
        })
        .await;
}
