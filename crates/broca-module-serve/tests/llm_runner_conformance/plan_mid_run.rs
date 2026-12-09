//! The llm-runner conformance restart fixture: hold step two at the model server, restart
//! the daemon, and capture the resend and display rows from the same run.

use super::*;
use cortexkit_role_llm_runner::{
    baseline::Baseline,
    display::{DisplayEntry, DisplayRow},
    live::RunStarted,
};
use cortexkit_role_llm_runner_conformance::{
    PlanMidRunApplyObservation, PlanMidRunModelRequest, PlanNotesFixture,
};

pub(super) const SESSION: &str = "cf-plan_mid_run_apply_restart-broca";

fn enable_mid_run_fixture(root: &Path) -> Result<PathBuf, HarnessError> {
    let state = daemon_state_root(root);
    let switch = state.join("test-mid-run-apply");
    std::fs::create_dir_all(state)
        .and_then(|()| std::fs::write(&switch, b"enabled\n"))
        .map_err(|error| {
            HarnessError::new(format!(
                "enabling mid-run apply at {}: {error}",
                switch.display()
            ))
        })?;
    Ok(switch)
}

#[test]
fn the_upgrade_switch_is_written_where_the_daemon_opens_its_session_store() {
    let root = broca_test_support::scratch_root().join("mid-run-switch-location");
    std::fs::create_dir_all(&root).unwrap();
    let switch = enable_mid_run_fixture(&root).unwrap();
    assert_eq!(switch, root.join("broca-state/test-mid-run-apply"));
    assert!(switch.is_file());
}

pub(super) async fn observe(
    subject: &BrocaSubject,
    root: &Path,
    fixture: &PlanNotesFixture,
    script: Script,
) -> Result<PlanMidRunApplyObservation, HarnessError> {
    let fail = |message: &str| HarnessError::new(message);
    let switch = subject
        .test_mid_run_apply
        .then(|| enable_mid_run_fixture(root))
        .transpose()?;
    subject.install_script(SESSION, script).await?;
    subject.hold_next_model_step(SESSION).await?;
    let mut live = subject.start(root).await?;
    let route = subject
        .session_route(&live, SESSION, &subject.owner_stamp())
        .await?;
    let sub_route = route
        .connection
        .route_open_management("broca", &route.session)
        .await
        .map_err(|error| HarnessError::new(error.to_string()))?;
    let mut stream = route
        .connection
        .subscribe(
            &sub_route,
            br#"{"method":"session.subscribe","params":{"from":"live"}}"#.to_vec(),
        )
        .await
        .map_err(|error| HarnessError::new(error.to_string()))?;
    stream
        .next()
        .await
        .map_err(|error| HarnessError::new(error.to_string()))?
        .ok_or_else(|| fail("the live subscription ended before attachment"))?;

    let model = plan_notes::model_for_session(SESSION)
        .ok_or_else(|| fail("no Messages route for the fixture"))?;
    let mut fields = Value::Object(plan_notes::send_fields(model, true));
    fields["prompt"] = "Review the report and call the scripted tool.".into();
    fields["send_id"] = "mid-run-restart".into();
    fields["plan"]["system_text_items"][0]["params"]["mid_run_session"] = SESSION.into();
    let sent = reply(&route, "session.send", fields).await?;
    let mut observed = PlanMidRunApplyObservation::default();
    observed.session_capabilities = sent["baseline"]["session_capabilities"]
        .as_object()
        .cloned()
        .unwrap_or_default();
    if observed.session_capabilities.get("mid_run_apply") != Some(&Value::Bool(true)) {
        if let Some(switch) = switch {
            eprintln!(
                "{SESSION} on {} did not declare mid_run_apply with {} present; send baseline: {}",
                live.state_root.display(),
                switch.display(),
                sent["baseline"]
            );
        }
        return Ok(observed);
    }
    let run_id = sent["run_id"].clone();
    subject.await_model_step(SESSION).await?;
    let mut plan = Value::Object(fixture.plan.clone());
    plan["system_text_items"][0]["params"]["mid_run_session"] = SESSION.into();
    reply(&route, "session.refresh", json!({
        "plan":plan, "generation":1, "policy":"notes_until_rebuild", "system_note":fixture.system_note,
    })).await?;
    observed.baseline_before_apply = Some(baseline(&route).await?);
    replace_hold(subject)?;
    subject.await_model_step(SESSION).await?;

    observed.baseline_after_apply = Some(baseline(&route).await?);
    observed.rows_before_restart = rows(&route).await?;
    observed.requests_before_restart = requests(subject, 0)?;
    let (old, new) = stamps(subject)?;
    observed.old_plan_stamp = Some(old);
    observed.new_plan_stamp = Some(new);
    let initial = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let mut started = None;
        let mut step_two = None;
        loop {
            let bytes = stream
                .next()
                .await
                .map_err(|error| HarnessError::new(error.to_string()))?
                .ok_or_else(|| fail("live observation ended before step two"))?;
            let frame: Value = decode(&bytes)?;
            match frame["event"]["type"].as_str() {
                Some("run_started") => started = Some(decode_event(&frame)?),
                Some("rich_ui_changed") => {
                    if frame["kind"] != "control" || frame.get("unit").is_some() {
                        return Err(fail("rich_ui_changed is not an event-only control"));
                    }
                    let at = frame["cursor"]["wal_seq"]
                        .as_u64()
                        .ok_or_else(|| fail("rich_ui_changed has no replay cursor"))?;
                    if !step_two.is_some_and(|step| step < at) {
                        return Err(fail("the apply cursor did not follow step two's start"));
                    }
                    let started = started
                        .ok_or_else(|| fail("the live stream did not announce run_started"))?;
                    return Ok((started, frame["cursor"].clone()));
                }
                _ => {}
            }
            if frame["unit"]["type"] == "step_started" && frame["unit"]["step_id"] == 2 {
                step_two = frame["cursor"]["wal_seq"].as_u64();
            }
        }
    })
    .await
    .map_err(|_| fail("the live stream did not announce the applied stamp"))??;
    observed.run_started_before_restart = Some(initial.0);
    drop(stream);

    if !live.kill_all() {
        return Err(fail("no runner process was killed at the step-two ingress"));
    }
    replace_hold(subject)?;
    drop(route);
    drop(live);
    let live = subject.restart(root).await?;
    let route = subject
        .session_route(&live, SESSION, &subject.owner_stamp())
        .await?;
    subject.await_model_step(SESSION).await?;
    observed.baseline_after_restart = Some(baseline(&route).await?);
    observed.requests_after_restart = requests(subject, observed.requests_before_restart.len())?;
    subject.release_model_step(SESSION).await?;
    observed.ended = Some(from_value(completed(&route, &run_id).await?)?);
    observed.rows_after_restart = rows(&route).await?;
    if let SubscribeOutcome::Events(events) = route
        .subscribe(json!({"from":"start"}))
        .await
        .map_err(|error| HarnessError::new(format!("replay session.subscribe: {error:?}")))?
    {
        let start = events
            .iter()
            .find(|frame| frame["event"]["type"] == "run_started")
            .ok_or_else(|| fail("the replay did not contain run_started"))?;
        observed.run_started_after_restart = Some(decode_event(start)?);
        let changes: Vec<_> = events
            .iter()
            .filter(|frame| frame["event"]["type"] == "rich_ui_changed")
            .collect();
        if !matches!(changes.as_slice(), [change] if change["kind"] == "control" && change["cursor"] == initial.1)
        {
            return Err(fail(
                "replay did not serve the apply once at its original cursor",
            ));
        }
    }
    Ok(observed)
}

/// Design 57's release-3 gate: before advertising mid-run apply, prove that a declared session
/// resends the same request after restart and preserves each step's rich UI stamp. The release
/// suite tests the shipping declaration without enabling the override.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn declared_mid_run_apply_passes_restart_conformance() {
    if std::env::var("BROCA_CONFORMANCE_MID_RUN").as_deref() != Ok("1") {
        return;
    }
    for (name, env_key) in [
        ("ck-subc", "SUBC_CORE_BIN"),
        ("fake-aft-stub", "FAKE_AFT_STUB_BIN"),
    ] {
        let bin = sibling_bin(name, env_key);
        assert!(
            bin.exists(),
            "{bin:?} is required by BROCA_CONFORMANCE_MID_RUN=1"
        );
    }
    std::env::remove_var("SUBC_MODULE_ID");
    std::env::remove_var("SUBC_LAUNCH_NONCE");
    let root = broca_test_support::scratch_root().join("mid-run-restart-conformance");
    let work_dir = root.join("suite");
    std::fs::create_dir_all(&work_dir).unwrap();
    let mut subject = BrocaSubject::new(&root).await;
    subject.test_mid_run_apply = true;
    attach_notice_bus(&mut subject, &root).await;
    let shared = subject.shared.clone();
    let options = SuiteOptions::new().with_progress(move |event| {
        shared.case_evidence.lock().unwrap().progress(event);
    });
    let report = run_suite_with(&subject, &work_dir, options)
        .await
        .expect("the kit set up");
    let case = report
        .cases
        .iter()
        .find(|case| case.case == "plan_mid_run_apply_restart")
        .expect("the kit includes the mid-run apply restart case");
    assert_eq!(
        case.outcome,
        CaseOutcome::Passed,
        "{}",
        subject.failure_evidence().await
    );
}

fn replace_hold(subject: &BrocaSubject) -> Result<(), HarnessError> {
    let replaced = subject
        .shared
        .model_holds
        .lock()
        .unwrap()
        .insert(SESSION.into(), Arc::default())
        .ok_or_else(|| HarnessError::new("no provider hold to replace"))?;
    HoldGate::set(&replaced.released, &replaced.released_wake);
    Ok(())
}

fn requests(
    subject: &BrocaSubject,
    first: usize,
) -> Result<Vec<PlanMidRunModelRequest>, HarnessError> {
    let all = subject.shared.raw_bodies.lock().unwrap();
    let bodies = all
        .get(SESSION)
        .and_then(|bodies| bodies.get(first..))
        .ok_or_else(|| HarnessError::new("the provider did not capture the expected request"))?;
    bodies
        .iter()
        .map(|body| {
            let json = decode(body)?;
            Ok(PlanMidRunModelRequest::new(
                body.clone(),
                plan_notes::observe(&json),
            ))
        })
        .collect()
}

type Stamp = cortexkit_role_llm_runner::rich_ui::RichUiStamp;

fn stamps(subject: &BrocaSubject) -> Result<(Stamp, Stamp), HarnessError> {
    let all = subject.shared.mid_run_stamps.lock().unwrap();
    let values = all
        .get(SESSION)
        .ok_or_else(|| HarnessError::new("the catalog did not send any fixture stamps"))?;
    match (values.first(), values.last()) {
        (Some(old), Some(new)) if old != new => Ok((old.clone(), new.clone())),
        _ => Err(HarnessError::new(
            "the catalog did not send two distinct fixture stamps",
        )),
    }
}

async fn reply(route: &BrocaRoute, method: &str, params: Value) -> Result<Value, HarnessError> {
    match route.request(method, params).await {
        Ok(Reply::Response(reply)) => Ok(reply),
        other => Err(HarnessError::new(format!("{method}: {other:?}"))),
    }
}

async fn baseline(route: &BrocaRoute) -> Result<Baseline, HarnessError> {
    let reply = reply(route, "session.baseline", json!({})).await?;
    from_value(reply["baseline"].clone())
}

async fn rows(route: &BrocaRoute) -> Result<Vec<DisplayRow>, HarnessError> {
    let reply = reply(
        route,
        "session.history",
        json!({"form":"display", "limit":100}),
    )
    .await?;
    display_rows(reply).map_err(|error| {
        HarnessError::new(format!(
            "{SESSION} session.history (display), runner logs at {}: {error}",
            route.logs_dir.display()
        ))
    })
}

fn display_rows(reply: Value) -> Result<Vec<DisplayRow>, HarnessError> {
    let entries: Vec<DisplayEntry> = from_value(reply["messages"].clone())?;
    Ok(entries.into_iter().map(|entry| entry.row).collect())
}

#[test]
fn the_restart_observer_reads_the_row_inside_each_history_entry() {
    let rows = [
        DisplayRow::new("user", Vec::new()),
        DisplayRow::new("assistant", Vec::new()),
    ];
    let page = json!({"messages":[
        DisplayEntry::new(1, "m1", 10, rows[0].clone()),
        DisplayEntry::new(2, "m2", 11, rows[1].clone()),
    ]});
    assert_eq!(display_rows(page).unwrap(), rows);
}

fn decode_event(frame: &Value) -> Result<RunStarted, HarnessError> {
    use cortexkit_role_llm_runner::live::LiveEvent;
    match from_value(frame["event"].clone())? {
        LiveEvent::RunStarted(start) => Ok(start),
        _ => Err(HarnessError::new("expected a run_started event")),
    }
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, HarnessError> {
    serde_json::from_slice(bytes).map_err(|error| HarnessError::new(error.to_string()))
}

fn from_value<T: serde::de::DeserializeOwned>(value: Value) -> Result<T, HarnessError> {
    serde_json::from_value(value).map_err(|error| HarnessError::new(error.to_string()))
}

#[tokio::test(flavor = "multi_thread")]
async fn an_existing_session_can_gain_then_keep_the_declaration() -> Result<(), HarnessError> {
    let root = broca_test_support::scratch_root().join("mid-run-declaration-upgrade");
    std::fs::create_dir_all(&root).map_err(|error| HarnessError::new(error.to_string()))?;
    let subject = BrocaSubject::new(&root).await;
    let fixture = plan_notes::mid_run_fixture();
    let model = plan_notes::model_for_session(SESSION).expect("the fixture has a model");
    let answer = |text| ScriptedTurn::new(vec![ScriptedPart::Text(text)]);
    subject
        .install_script(
            SESSION,
            Script {
                turns: vec![
                    answer("before declaration".into()),
                    ScriptedTurn::new(vec![ScriptedPart::ToolCall(ScriptedToolCall {
                        tool_call_id: "upgrade-call".into(),
                        tool: fixture.removed_tool.clone(),
                        arguments: json!({}),
                        result: json!({"text":"the first step's result"}),
                        hold: false,
                    })]),
                    answer("applied during the run".into()),
                    answer("the declaration remains".into()),
                ],
            },
        )
        .await?;

    let fields = |first, send_id: &str| {
        let mut fields = Value::Object(plan_notes::send_fields(model, first));
        fields["prompt"] = "Review the report.".into();
        fields["send_id"] = send_id.into();
        fields
    };
    let result = |value: &Value| value["baseline"]["session_capabilities"]["mid_run_apply"] == true;
    let live = subject.start(&root).await?;
    let route = subject
        .session_route(&live, SESSION, &subject.owner_stamp())
        .await?;
    let first = reply(&route, "session.send", fields(true, "before-declaration")).await?;
    assert!(!result(&first));
    assert_eq!(
        completed(&route, &first["run_id"]).await?["state"],
        "completed"
    );
    assert!(!result(
        &reply(&route, "session.baseline", json!({})).await?
    ));

    drop(route);
    drop(live);
    let switch = enable_mid_run_fixture(&root)?;
    let live = subject.restart(&root).await?;
    let route = subject
        .session_route(&live, SESSION, &subject.owner_stamp())
        .await?;
    assert!(!result(
        &reply(&route, "session.baseline", json!({})).await?
    ));
    subject.hold_next_model_step(SESSION).await?;
    let second = reply(&route, "session.send", fields(false, "declare-now")).await?;
    subject.await_model_step(SESSION).await?;
    let upgraded = reply(&route, "session.baseline", json!({})).await?;
    assert!(
        result(&upgraded),
        "{SESSION} on {} did not gain mid_run_apply with {} present: {upgraded}",
        live.state_root.display(),
        switch.display()
    );
    reply(
        &route,
        "session.refresh",
        json!({"plan":fixture.plan,"generation":1,
        "policy":"notes_until_rebuild","system_note":fixture.system_note}),
    )
    .await?;
    replace_hold(&subject)?;
    subject.await_model_step(SESSION).await?;
    assert_eq!(baseline(&route).await?.applied_generation, 1);
    subject.release_model_step(SESSION).await?;
    assert_eq!(
        completed(&route, &second["run_id"]).await?["state"],
        "completed"
    );

    drop(route);
    drop(live);
    std::fs::remove_file(switch).map_err(|error| HarnessError::new(error.to_string()))?;
    let live = subject.restart(&root).await?;
    let route = subject
        .session_route(&live, SESSION, &subject.owner_stamp())
        .await?;
    let third = reply(&route, "session.send", fields(false, "still-declared")).await?;
    assert_eq!(
        completed(&route, &third["run_id"]).await?["state"],
        "completed"
    );
    assert!(result(&reply(&route, "session.baseline", json!({})).await?));
    Ok(())
}

async fn completed(route: &BrocaRoute, run_id: &Value) -> Result<Value, HarnessError> {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        loop {
            let result = reply(route, "run.result", json!({"run_id": run_id})).await?;
            if !matches!(result["state"].as_str(), Some("active" | "paused")) {
                return Ok(result);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .map_err(|_| HarnessError::new("the original run did not finish"))?
}
