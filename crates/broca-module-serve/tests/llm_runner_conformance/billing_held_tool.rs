//! Provider-held calls can continue after a restart without dispatching the same call twice.

use super::{
    held_late_results, stored_log, BrocaSubject, HarnessError, HashMap, Mutex, Record, Script,
    ScriptedLateEntry, Shared, Value,
};

pub(super) const NATIVE_SESSION: &str = "billing-held-restart";

#[derive(Default)]
pub(super) struct HeldTools(Mutex<HashMap<String, (String, Value)>>);

pub(super) fn install(shared: &Shared, session: &str, script: &Script) {
    if session != NATIVE_SESSION {
        return;
    }
    let mut held = shared.billing_held_tools.0.lock().unwrap();
    for call in script.tool_calls().filter(|call| call.hold) {
        held_late_results::install_held_reply(shared, session, &call.arguments, "running");
        held.insert(
            call.arguments.to_string(),
            (session.into(), call.result.clone()),
        );
    }
}

pub(super) async fn await_durable(
    subject: &BrocaSubject,
    arguments: &Value,
) -> Option<Result<(), HarnessError>> {
    let (session, _) = held_reply(&subject.shared, arguments)?;
    if let Err(error) = held_late_results::await_held_reply(&subject.shared, arguments).await {
        return Some(Err(error));
    }
    let root = subject
        .shared
        .session_roots
        .lock()
        .unwrap()
        .get(&session)
        .cloned()
        .expect("the held tool has an open session route");
    let identity = subject.bind_identity(&session);
    broca_test_support::wait_until("the tool provider owns the held call across restart", || async {
        let records = stored_log::stored_records(&root, &identity).await;
        if matches!(records.last(), Some(Record::Pause(pause)) if pause.reason == broca_protocol::PauseReason::ToolHeld) {
            Ok(())
        } else {
            Err(broca_test_support::record_kinds(records.iter()))
        }
    }).await;
    Some(Ok(()))
}

pub(super) fn release(shared: &Shared, arguments: &Value) -> Option<Result<(), HarnessError>> {
    let (_, result) = held_reply(shared, arguments)?;
    Some(held_late_results::publish_late_entry(
        shared,
        arguments,
        ScriptedLateEntry::result(result),
    ))
}

fn held_reply(shared: &Shared, arguments: &Value) -> Option<(String, Value)> {
    shared
        .billing_held_tools
        .0
        .lock()
        .unwrap()
        .get(&arguments.to_string())
        .cloned()
}
