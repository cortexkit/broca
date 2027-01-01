//! A real runner, a routing peer that can refuse admission, and the HTTP requests it made.

use super::*;
use cortexkit_role_llm_runner::{head_selection::PlanModel, read::HeadModel, send::states};
use cortexkit_role_llm_runner_conformance::{
    SelectedTurnFixture, SelectedTurnOldSend, SelectedTurnStage,
};

#[cfg(all(debug_assertions, feature = "test-clock", feature = "test-hooks"))]
#[path = "selected_turn_native.rs"]
mod native;

const PREFIX: &str = "selected_turn_";
const PROVIDER: &str = "openai";

pub(super) fn session(name: &str) -> bool {
    name.starts_with("cf-selected_turn_") || name.starts_with("native-selected-turn-")
}

fn model(session: &str, name: &str) -> PlanModel {
    PlanModel::new(PROVIDER, format!("{PROVIDER}/{name}-{session}"))
}

pub(super) fn model_url(url: &str, session: &str) -> String {
    format!("{}/selected-turn/{session}/v1", url.trim_end_matches("/v1"))
}

pub(super) fn request_session(headers: &str) -> Option<String> {
    let path = headers.lines().next()?.split_ascii_whitespace().nth(1)?;
    let (session, _) = path.strip_prefix("/selected-turn/")?.split_once('/')?;
    self::session(session).then(|| session.to_owned())
}

pub(super) fn seed_catalog(catalog: &mut Value, url: &str, session: &str) {
    for name in ["selected", "other", "refused", "barrier"] {
        let id = format!("{PROVIDER}/{}", model(session, name).model);
        catalog["models"][id] = json!({
            "existence":"present", "limit.context":128000, "capability.tool_call":true,
            "capability.reasoning":false,"capability.attachment":true,
            "capability.input_modalities":["text","image"],
            "wire.npm":{"value":"@ai-sdk/openai","from":"fixture"},
            "wire.api":{"value":model_url(url, session),"from":"fixture"},
            "wire.shape":{"value":"completions","from":"fixture"}
        });
    }
}

pub(super) fn observe_model(request: &Value) -> Result<HeadModel, HarnessError> {
    let model = request["model"]
        .as_str()
        .ok_or_else(|| fail("no model on the provider request"))?;
    let (provider, _) = model
        .split_once('/')
        .ok_or_else(|| fail(format!("model {model} has no provider prefix")))?;
    Ok(HeadModel::new(provider, model))
}

#[derive(Clone, Copy)]
pub(super) enum Refusal {
    PlacementChanged,
    Selected,
}

#[derive(Default)]
pub(super) struct Routing {
    refusal: Option<Refusal>,
    refused_models: Vec<String>,
}

fn set_refusal(shared: &Shared, session: &str, refusal: Refusal) {
    shared
        .selected_turn_routing
        .lock()
        .unwrap()
        .entry(session.into())
        .or_default()
        .refusal = Some(refusal);
}

pub(super) fn routing_refusal(
    shared: &Shared,
    session: &str,
    method: &str,
    params: &Value,
) -> Option<Value> {
    if method != "route.account_for" {
        return None;
    }
    let requested = params["model"].as_str()?;
    let mut routing = shared.selected_turn_routing.lock().unwrap();
    let state = routing.entry(session.into()).or_default();
    let mode = state.refusal;
    let refusal = if requested == model(session, "barrier").model {
        json!({"code":"no_route","message":"The barrier model has no eligible route."})
    } else if requested == model(session, "refused").model {
        match mode {
            Some(Refusal::PlacementChanged) => {
                json!({"code":"account_unservable","message":"The account no longer has the spending placement.","detail":{"reason":"spending_placement_changed"}})
            }
            _ => json!({"code":"no_route","message":"The queued send has no eligible route."}),
        }
    } else if matches!(mode, Some(Refusal::Selected))
        && requested == model(session, "selected").model
    {
        json!({"code":"no_route","message":"The selected model has no eligible route."})
    } else {
        return None;
    };
    state.refused_models.push(requested.to_owned());
    Some(refusal)
}

fn fail(message: impl Into<String>) -> HarnessError {
    HarnessError::new(message.into())
}

async fn live(subject: &BrocaSubject, session: &str) -> Result<Arc<Live>, HarnessError> {
    subject
        .routed_instances
        .lock()
        .await
        .get(session)
        .and_then(std::sync::Weak::upgrade)
        .ok_or_else(|| fail(format!("no real runner for {session}")))
}

async fn owner_route(subject: &BrocaSubject, session: &str) -> Result<BrocaRoute, HarnessError> {
    let handle = live(subject, session).await?;
    subject
        .session_route(&handle, session, &subject.owner_stamp())
        .await
}

async fn ok(route: &BrocaRoute, method: &str, params: Value) -> Result<Value, HarnessError> {
    match route
        .request(method, params)
        .await
        .map_err(|error| fail(error.message))?
    {
        Reply::Response(body) => Ok(body),
        other => Err(fail(format!("{method} returned {other:?}"))),
    }
}

fn send_params(prompt: &str, send_id: &str, selected: Option<PlanModel>) -> Value {
    let mut params = json!({"prompt":prompt,"send_id":send_id,"delivery":"queue"});
    if let Some(model) = selected {
        params["model"] = json!(model);
    }
    params
}

fn opening(subject: &BrocaSubject, session: &str, script_session: &str) -> Value {
    let first = model(script_session, "selected");
    let members = json!({"model":first,"senders":[{"module":SENDER_MODULE,"idle_start":true}]});
    let fields = subject
        .send_fields_with_plan(session, true, members.as_object().unwrap())
        .unwrap();
    let mut params = Value::Object(fields);
    params["prompt"] = "Open the session on the default model.".into();
    params["send_id"] = "fixture-open".into();
    params["model"] = json!(first);
    params["auth"] = json!({"method":"apikey"});
    params
}

async fn status(route: &BrocaRoute, send_id: &str) -> Result<Value, HarnessError> {
    ok(route, "session.send_status", json!({"send_id":send_id})).await
}

async fn terminal(route: &BrocaRoute, send_id: &str) -> Value {
    broca_test_support::wait_until(&format!("terminal receipt for {send_id}"), || async {
        let receipt = status(route, send_id)
            .await
            .map_err(|error| error.to_string())?;
        match receipt["state"].as_str() {
            Some(states::FINISHED | states::NOT_DELIVERED) => Ok(receipt),
            Some(states::PAUSED) => {
                panic!("expected a terminal receipt for {send_id}, but it paused: {receipt}")
            }
            _ => Err(format!("send is not terminal: {receipt}")),
        }
    })
    .await
}

fn text_turn() -> ScriptedTurn {
    ScriptedTurn::new(vec![ScriptedPart::Text("fixture answer".into())])
}

fn bootstrap_script(shared: &Shared, session: &str, finished_error: bool) {
    let mut scripts = shared.scripts.lock().unwrap();
    let script = scripts
        .get_mut(session)
        .expect("the kit installs the script before opening");
    script.turns.insert(0, text_turn());
    if finished_error {
        script.turns.insert(
            1,
            ScriptedTurn::new(vec![]).with_model_failure(
                cortexkit_role_llm_runner::run::RunError::new(
                    "permanent",
                    "the model refused this request",
                    "invalid_request_error",
                ),
            ),
        );
    }
    shared
        .failure_turns
        .lock()
        .unwrap()
        .insert(session.into(), 0);
}

async fn refused_old_send(
    subject: &BrocaSubject,
    owner: &BrocaRoute,
    sender: &BrocaRoute,
    script_session: &str,
    old: Value,
    mode: Option<Refusal>,
) -> Result<Value, HarnessError> {
    let old_send_id = old["send_id"]
        .as_str()
        .expect("fixture old send has an ID")
        .to_owned();
    if let Some(mode) = mode {
        set_refusal(&subject.shared, script_session, mode);
    }
    subject.hold_next_model_step(script_session).await?;
    let opening = opening(subject, &owner.session.session, script_session);
    ok(owner, "session.send", opening).await?;
    subject.await_model_step(script_session).await?;
    let queued = ok(sender, "session.send", old).await?;
    if queued["state"] != states::PENDING {
        return Err(fail(format!("the original send was not queued: {queued}")));
    }
    subject.release_model_step(script_session).await?;
    let receipt = terminal(sender, &old_send_id).await;
    if receipt
        .get("delivered")
        .is_some_and(|delivery| !delivery.is_null())
    {
        return Err(fail(format!("the original send was delivered: {receipt}")));
    }
    let records = subject.call_yield_records(&owner.session.session).await?;
    if records.iter().any(|record| {
        matches!(record, Record::RunStart(start)
        if start.send_id.as_deref() == Some(old_send_id.as_str()))
    }) {
        return Err(fail(format!("the original send started: {receipt}")));
    }
    Ok(receipt)
}

pub(super) async fn fixture(
    subject: &BrocaSubject,
    session: &str,
    old_send_id: &str,
    old_send: SelectedTurnOldSend,
) -> Result<SelectedTurnFixture, HarnessError> {
    let route = owner_route(subject, session).await?;
    bootstrap_script(
        &subject.shared,
        session,
        old_send == SelectedTurnOldSend::FinishedError,
    );
    let old = send_params(
        "The original request must not reach a model.",
        old_send_id,
        Some(model(session, "refused")),
    );
    match old_send {
        SelectedTurnOldSend::Missing | SelectedTurnOldSend::FinishedError => {
            ok(&route, "session.send", opening(subject, session, session)).await?;
            terminal(&route, "fixture-open").await;
            if old_send == SelectedTurnOldSend::FinishedError {
                ok(
                    &route,
                    "session.send",
                    send_params("A real model error.", old_send_id, None),
                )
                .await?;
                let receipt = terminal(&route, old_send_id).await;
                let result = ok(&route, "run.status", json!({"run_id":receipt["run_id"]})).await?;
                if receipt["state"] != states::FINISHED || result["state"] != "error" {
                    return Err(fail(format!(
                        "expected a finished model error, got {receipt} / {result}"
                    )));
                }
            }
        }
        SelectedTurnOldSend::NotDelivered => {
            let receipt = refused_old_send(
                subject,
                &route,
                &route,
                session,
                old,
                Some(Refusal::PlacementChanged),
            )
            .await?;
            if receipt["state"] != states::NOT_DELIVERED {
                return Err(fail(format!(
                    "expected a not-delivered receipt, got {receipt}"
                )));
            }
        }
        SelectedTurnOldSend::QueuedRefusal => {
            let receipt = refused_old_send(subject, &route, &route, session, old, None).await?;
            if receipt["state"] != states::FINISHED {
                return Err(fail(format!(
                    "expected a queued admission refusal, got {receipt}"
                )));
            }
        }
        SelectedTurnOldSend::OtherSession => {
            let handle = live(subject, session).await?;
            let other = format!("other-{session}");
            let other_route = subject
                .session_route(&handle, &other, &subject.owner_stamp())
                .await?;
            bootstrap_script(&subject.shared, session, false);
            ok(&route, "session.send", opening(subject, session, session)).await?;
            terminal(&route, "fixture-open").await;
            refused_old_send(subject, &other_route, &other_route, session, old, None).await?;
        }
        SelectedTurnOldSend::OtherSender => {
            let handle = live(subject, session).await?;
            let stamp = RouteStamp {
                principal: format!("reserved:{SENDER_MODULE}"),
                scope: None,
            };
            let other = subject.session_route(&handle, session, &stamp).await?;
            refused_old_send(subject, &route, &other, session, old, None).await?;
        }
        _ => return Err(fail(format!("unknown selected-turn proof: {old_send:?}"))),
    }
    Ok(SelectedTurnFixture::new(model(session, "selected")))
}

async fn change_choice(
    subject: &BrocaSubject,
    route: &BrocaRoute,
    session: &str,
) -> Result<(), HarnessError> {
    let mut plan = opening(subject, session, session)["plan"].clone();
    let choice = model(session, "other");
    plan["model"] = json!(choice);
    let refreshed = ok(
        route,
        "session.refresh",
        json!({"plan":plan,"generation":1,"policy":"immediately"}),
    )
    .await?;
    if refreshed["accepted_generation"] != 1 {
        return Err(fail(format!(
            "the new choice was not accepted: {refreshed}"
        )));
    }
    let head = ok(route, "session.head", json!({})).await?;
    if head["model"]["model"] != choice.model {
        return Err(fail(format!(
            "the head did not take the new choice: {head}"
        )));
    }
    Ok(())
}

pub(super) async fn stage(
    subject: &BrocaSubject,
    session: &str,
    stage: SelectedTurnStage,
) -> Result<(), HarnessError> {
    let route = owner_route(subject, session).await?;
    match stage {
        SelectedTurnStage::ChangeChoice => change_choice(subject, &route, session).await,
        SelectedTurnStage::RefuseSelectedModel => {
            set_refusal(&subject.shared, session, Refusal::Selected);
            Ok(())
        }
        SelectedTurnStage::Settle => {
            // This send goes behind every accepted send, but its account can never start it.
            // A terminal receipt for it makes absence of another request observable.
            let id = "fixture-settle";
            let send = send_params(
                "This barrier must never reach the provider.",
                id,
                Some(model(session, "barrier")),
            );
            match route
                .request("session.send", send)
                .await
                .map_err(|error| fail(error.message))?
            {
                Reply::Error(error)
                    if matches!(
                        error.code.as_str(),
                        "account_selection_refused" | "account_selection_final"
                    ) =>
                {
                    Ok(())
                }
                Reply::Response(_) => {
                    let receipt = terminal(&route, id).await;
                    if receipt
                        .get("delivered")
                        .is_some_and(|delivery| !delivery.is_null())
                    {
                        return Err(fail(format!("the settlement barrier ran: {receipt}")));
                    }
                    Ok(())
                }
                other => Err(fail(format!(
                    "the settlement barrier was not refused by routing: {other:?}"
                ))),
            }?;
            let routing = subject.shared.selected_turn_routing.lock().unwrap();
            let state = routing
                .get(session)
                .ok_or_else(|| fail("routing saw no requests"))?;
            let required: &[&str] = if matches!(state.refusal, Some(Refusal::Selected)) {
                &["selected", "barrier"]
            } else {
                &["barrier"]
            };
            for name in required {
                if !state.refused_models.contains(&model(session, name).model) {
                    return Err(fail(format!("routing did not refuse the {name} model")));
                }
            }
            Ok(())
        }
        _ => Err(fail(format!("unknown selected-turn stage: {stage:?}"))),
    }
}

pub(super) async fn wrote_send(
    subject: &BrocaSubject,
    session: &str,
    send_id: &str,
) -> Result<bool, HarnessError> {
    let records = subject.call_yield_records(session).await?;
    Ok(records.iter().any(|record| match record {
        Record::QueuedSend(send) => send.send_id.as_deref() == Some(send_id),
        Record::RunStart(start) => start.send_id.as_deref() == Some(send_id),
        _ => false,
    }))
}

pub(super) fn pins() -> impl Iterator<Item = (&'static str, CaseOutcome)> {
    include_str!("../golden/llm_runner_selected_turn.applicability.txt")
        .lines()
        .map(|name| (name, CaseOutcome::Passed))
}

pub(super) fn check_cases(cases: &[cortexkit_role_llm_runner_conformance::CaseReport]) {
    let expected: Vec<_> = pins().collect();
    assert_eq!(expected.len(), 21);
    assert!(cases.iter().all(|case| case.case.starts_with(PREFIX)));
    let actual: Vec<_> = cases
        .iter()
        .map(|case| (case.case, case.outcome.clone()))
        .collect();
    assert_eq!(actual, expected);
}
