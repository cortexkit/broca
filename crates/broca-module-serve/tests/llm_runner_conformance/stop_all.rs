//! The `cortexkit-role-llm-runner-conformance` kit exercises `session.stop_all` against the real
//! program behind the real daemon. Two scripted tool modules answer `tool.stop_session` on the
//! routes the daemon binds for them.

use super::*;
use cortexkit_role_llm_runner_conformance::{StopAllObservation, StopAllTarget};
use cortexkit_role_tool_provider::ops::TOOL_STOP_SESSION;
use cortexkit_role_tool_provider::stop_session::{check_request, SessionKey};

/// The second module of these sessions' plans. It runs beside [`TOOL_MODULE`] in every rig.
const SECOND_MODULE: &str = tool_routes::TARGET;
const SECOND_TOOL: &str = "conformance_second_tool";
/// The computer that the second module stands for in the case about two computers.
const COMPUTER: &str = "remote";

/// What the modules do for each session, and what they were asked.
#[derive(Default)]
pub(super) struct State {
    /// Whether the second module fails.
    scripted: HashMap<String, bool>,
    requests: HashMap<String, Vec<Value>>,
    replies: HashMap<String, Vec<Value>>,
    /// The sessions whose answer was kept from being stored for a moment, each with the number of the
    /// log's last record at the end of that moment.
    delayed: HashMap<String, Option<u64>>,
}

/// The kit names each session after its case.
pub(super) fn session(session: &str) -> bool {
    session.starts_with("cf-stop_all_")
}

fn on_two_computers(session: &str) -> bool {
    session.contains("stop_all_provider_on_two_computers")
}

/// Only debug builds with `test-clock` check `BROCA_TEST_HELD_ENDS` before writing a turn's
/// end. In other builds, check the kit's reason for not exercising the timeout.
pub(super) fn pins() -> impl Iterator<Item = &'static str> {
    include_str!("../golden/llm_runner_01083.applicability.txt")
        .lines()
        .map(|pin| match pin {
            "PASS stop_all_turn_not_ended_is_retryable" if !CAN_WITHHOLD => {
                "N/A stop_all_turn_not_ended_is_retryable: adapter supplies no turn end that can be withheld"
            }
            _ => pin,
        })
}

const CAN_WITHHOLD: bool = cfg!(all(debug_assertions, feature = "test-clock"));

/// The members of the plan that name its tool modules: `(tool_items, providers)`.
pub(super) fn plan_modules(session: &str) -> (Value, Value) {
    let item = |module: &str| json!({"provider": module, "preset": "stop-all", "params": {}});
    let tools = |module: &str, tool: &str| json!({"provider": module, "tools": [{"name": tool, "capabilities": []}]});
    if on_two_computers(session) {
        // The second module is the first one's counterpart on the other computer.
        let mut item = item(TOOL_MODULE);
        item["routes"] = json!({"argument": "machine", "description": "Computer to run on",
            "values": [{"value": COMPUTER, "provider": SECOND_MODULE}]});
        return (json!([item]), json!([tools(TOOL_MODULE, SCRIPTED_TOOL)]));
    }
    (
        json!([item(TOOL_MODULE), item(SECOND_MODULE)]),
        // A composition lists its providers in the order of their names.
        json!([
            tools(SECOND_MODULE, SECOND_TOOL),
            tools(TOOL_MODULE, SCRIPTED_TOOL)
        ]),
    )
}

/// Two tools of one plan can't have the same name, so the second module's has its own.
pub(super) fn name_second_tool(module: &str, request: &Value, answer: &mut Value) {
    let planned = request["arguments"]["composition"]["providers"]
        .as_array()
        .is_some_and(|all| all.iter().any(|entry| entry["provider"] == SECOND_MODULE));
    if module == SECOND_MODULE && planned {
        answer["tools"][0]["name"] = json!(SECOND_TOOL);
    }
}

/// Answers a request to stop what `module` runs for `session`, the session of the route it came on.
pub(super) async fn answer(
    shared: &Arc<Shared>,
    module: &str,
    session: &str,
    request: &Value,
) -> Option<subc_client_rs::HandlerOutcome> {
    if request["name"] != TOOL_STOP_SESSION {
        return None;
    }
    // What is stored when the request comes says whether the turn's end was stored before it.
    let root = shared.session_roots.lock().unwrap().get(session).cloned();
    let identity = shared
        .session_bindings
        .lock()
        .unwrap()
        .get(session)
        .cloned();
    let newest = match (&root, &identity) {
        (Some(root), Some(identity)) => stored_log::stored_log_records(root, identity)
            .await
            .last()
            .map(|(seq, _)| seq + 1),
        _ => None,
    };
    if let (Some(root), Some(identity)) = (root, identity) {
        if session.contains("stop_all_holds_queued_send") {
            delay_reply(shared, session, root, identity).await;
        }
    }
    let (provider, peer) = if on_two_computers(session) && module == SECOND_MODULE {
        (TOOL_MODULE, Some(COMPUTER))
    } else {
        (module, None)
    };
    let checked = serde_json::from_value(request.clone())
        .map_err(|error| error.to_string())
        .and_then(|request| {
            let key = SessionKey::new("reserved:broca", "conformance", session);
            check_request(&request, Some(&key)).map_err(|error| error.message)
        });
    let mut state = shared.stop_all.lock().unwrap();
    state
        .requests
        .entry(session.into())
        .or_default()
        .push(json!({
            "provider": provider,
            "peer": peer,
            "request_id": request["arguments"]["request_id"],
            "sequence": newest,
        }));
    let fails = state.scripted.get(session).copied().unwrap_or_default();
    if let Err(message) = checked {
        return Some(subc_client_rs::HandlerOutcome::Error {
            code: "invalid_request".into(),
            message,
        });
    }
    if fails && module == SECOND_MODULE {
        return Some(subc_client_rs::HandlerOutcome::Error {
            code: "internal_error".into(),
            message: "this module fails on purpose".into(),
        });
    }
    // The second item is of a kind that no contract names, and has a member of its own.
    let reply = json!({
        "items": [
            {"kind": "shell", "id": "s1", "label": "Tests", "outcome": "stopped"},
            {"kind": "hologram", "id": "h1", "label": module, "outcome": "folded", "colour": "red"},
        ],
        "more": 1,
    });
    state
        .replies
        .entry(session.into())
        .or_default()
        .push(json!({"provider": provider, "peer": peer, "reply": reply}));
    Some(subc_client_rs::HandlerOutcome::Response(
        serde_json::to_vec(&reply).unwrap(),
    ))
}

/// Keeps the runner from storing its answer for a moment, by writing to the same database, and notes
/// how far the session's log is by then. A runner that lets the waiting message start before its
/// answer is stored starts that turn in this moment.
async fn delay_reply(
    shared: &Arc<Shared>,
    session: &str,
    root: PathBuf,
    identity: broca_protocol::BindIdentity,
) {
    {
        let mut state = shared.stop_all.lock().unwrap();
        if state.delayed.contains_key(session) {
            return;
        }
        state.delayed.insert(session.into(), None);
    }
    let (taken, is_taken) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let path = root.join("run-index.db");
    let holding = tokio::task::spawn_blocking(move || {
        let db = rusqlite::Connection::open(path).unwrap();
        db.busy_timeout(Duration::from_secs(10)).unwrap();
        db.execute_batch("BEGIN IMMEDIATE").unwrap();
        let _ = taken.send(());
        let _ = released.recv();
        db.execute_batch("ROLLBACK").unwrap();
    });
    is_taken.await.expect("the database is held");
    let (shared, session) = (Arc::clone(shared), session.to_owned());
    tokio::spawn(async move {
        sleep(Duration::from_millis(500)).await;
        let records = stored_log::stored_log_records(&root, &identity).await;
        let newest = records.last().map(|(seq, _)| *seq);
        shared
            .stop_all
            .lock()
            .unwrap()
            .delayed
            .insert(session, newest);
        drop(release);
        holding.await.expect("the database is let go");
    });
}

pub(super) fn install(shared: &Shared, session: &str, second_fails: bool) {
    let mut state = shared.stop_all.lock().unwrap();
    state.scripted.insert(session.into(), second_fails);
}

/// The modules of a manifest's tools, each once.
fn modules(manifest: &broca_records::record::PlanManifest) -> Vec<String> {
    let modules: BTreeSet<_> = manifest
        .tools
        .iter()
        .filter_map(|tool| tool.module.clone())
        .collect();
    modules.into_iter().collect()
}

/// The modules that the tool items of a plan reach, when one of them is on another computer.
fn targets(manifest: &broca_records::record::PlanManifest) -> Vec<StopAllTarget> {
    let plan: Value = serde_json::from_str(manifest.plan.as_json_text()).unwrap();
    let mut targets = Vec::new();
    for item in plan["tool_items"].as_array().into_iter().flatten() {
        let here = StopAllTarget::new(item["provider"].as_str().unwrap());
        for value in item["routes"]["values"].as_array().into_iter().flatten() {
            targets.push(here.clone().with_peer(value["value"].as_str().unwrap()));
        }
        if !targets.is_empty() {
            targets.push(here);
        }
    }
    targets
}

impl BrocaSubject {
    pub(super) fn stop_all_on_two_computers(&self, session: &str) -> Option<Vec<StopAllTarget>> {
        if !broca_protocol::TOOL_ROUTES_SERVED && !self.test_tool_routes {
            return None;
        }
        install(&self.shared, session, false);
        let here = StopAllTarget::new(TOOL_MODULE);
        Some(vec![here.clone(), here.with_peer(COMPUTER)])
    }

    /// The folder in which a file named like a session keeps the end of its stopped turn from being
    /// stored.
    pub(super) fn held_ends(&self) -> PathBuf {
        self.project_root.with_file_name("held-ends")
    }

    pub(super) fn withhold_end(&self, session: &str, withheld: bool) -> Result<bool, HarnessError> {
        if !CAN_WITHHOLD {
            return Ok(false);
        }
        let folder = self.held_ends();
        let file = folder.join(session);
        let changed = if withheld {
            std::fs::create_dir_all(&folder).and_then(|()| std::fs::write(&file, []))
        } else if file.exists() {
            std::fs::remove_file(&file)
        } else {
            Ok(())
        };
        changed.map_err(|error| HarnessError::new(error.to_string()))?;
        Ok(true)
    }

    /// The runner's half is read from its files, the modules' half from what they were asked.
    pub(super) async fn stop_all_observation(
        &self,
        session: &str,
        request_id: &str,
    ) -> Result<StopAllObservation, HarnessError> {
        let fail = |error: String| HarnessError::new(error);
        let root = self
            .shared
            .session_roots
            .lock()
            .unwrap()
            .get(session)
            .cloned()
            .ok_or_else(|| fail(format!("no state root for session {session}")))?;
        let identity = self.bind_identity(session);
        let mut seen = StopAllObservation::default();
        {
            let state = self.shared.stop_all.lock().unwrap();
            seen.requests = state.requests.get(session).cloned().unwrap_or_default();
            seen.provider_replies = state.replies.get(session).cloned().unwrap_or_default();
        }
        let records = stored_log::stored_log_records(&root, &identity).await;
        let starts: Vec<_> = records
            .iter()
            .filter_map(|(seq, record)| match record {
                Record::RunStart(start) => Some((*seq, start.run_id.as_str())),
                _ => None,
            })
            .collect();
        // The turn that was stopped, else the latest one. A message that waited starts a later one.
        let stopped = records.iter().find_map(|(_, record)| match record {
            Record::CancelRequest(cancel) => Some(cancel.run_id.as_str()),
            _ => None,
        });
        let turn = starts
            .iter()
            .position(|(_, run_id)| Some(*run_id) == stopped)
            .unwrap_or(starts.len().saturating_sub(1));
        seen.turn_end_sequence = records.iter().find_map(|(seq, record)| match record {
            Record::RunEnd(end) if starts.get(turn).is_some_and(|run| run.1 == end.run_id) => {
                Some(*seq)
            }
            _ => None,
        });
        seen.later_turn_starts = starts.iter().skip(turn + 1).map(|(seq, _)| *seq).collect();
        // The answer was stored after this record, and any turn that starts must come after it.
        {
            let state = self.shared.stop_all.lock().unwrap();
            seen.reply_sequence = state.delayed.get(session).copied().flatten();
        }
        seen.frozen_providers = stored_log::stored_admissions(&root, &identity)
            .await
            .into_iter()
            .nth(turn)
            .and_then(|admission| admission.manifest)
            .map(|manifest| modules(&manifest))
            .unwrap_or_default();
        if let Some(applied) = stored_log::stored_current_plan(&root, &identity).await {
            seen.applied_providers = modules(&applied);
            seen.targets = targets(&applied);
        }
        seen.stored_reply = stored_reply(&root, &identity, request_id)
            .map_err(|error| fail(format!("the stored answers can't be read: {error}")))?;
        Ok(seen)
    }
}

fn stored_reply(
    root: &Path,
    identity: &broca_protocol::BindIdentity,
    request_id: &str,
) -> rusqlite::Result<Option<Value>> {
    use rusqlite::OptionalExtension;
    let db = rusqlite::Connection::open_with_flags(
        root.join("run-index.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    let reply: Option<Option<String>> = db
        .query_row(
            "SELECT reply FROM stop_all_reply WHERE address = ?1 AND request_id = ?2",
            [&broca_core::session_addr(identity), request_id],
            |row| row.get(0),
        )
        .optional()?;
    Ok(reply
        .flatten()
        .map(|reply| serde_json::from_str(&reply).expect("a stored answer is JSON")))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_kits_stop_all_cases_pass() {
    for (name, env_key) in [
        ("ck-subc", "SUBC_CORE_BIN"),
        ("fake-aft-stub", "FAKE_AFT_STUB_BIN"),
    ] {
        if !sibling_bin(name, env_key).exists() {
            assert!(!require_subc(), "{name} is missing");
            println!("SKIP: {name} is missing; BROCA_REQUIRE_SUBC=1 makes that a failure");
            return;
        }
    }
    std::env::remove_var("SUBC_MODULE_ID");
    std::env::remove_var("SUBC_LAUNCH_NONCE");
    let scratch = broca_test_support::scratch_root()
        .join(format!("broca-kit-stop-all-{}", std::process::id()));
    broca_test_support::remove_rig_dir(&scratch);
    std::fs::create_dir_all(&scratch).unwrap();
    let mut subject = BrocaSubject::new(&scratch).await;
    subject.process_kills_disabled = true;
    let work_dir = scratch.join("suite");
    std::fs::create_dir_all(&work_dir).unwrap();
    let options = SuiteOptions::new().only(|case| case.starts_with("stop_all_"));
    let report = Box::pin(run_suite_with(&subject, &work_dir, options))
        .await
        .expect("the suite set up");
    let cases: Vec<_> = report
        .cases
        .iter()
        .map(|case| (case.case, case.outcome.clone()))
        .collect();
    let expected: Vec<_> = [
        "stop_all_without_run_cancel_by_interrupt",
        "stop_all_after_durable_turn_end",
        "stop_all_request_id_replays",
        "stop_all_provider_failure_isolated",
        "stop_all_plan_union_only",
        "stop_all_interrupt_grant_required",
        "stop_all_holds_queued_send",
        "stop_all_turn_not_ended_is_retryable",
        "stop_all_same_request_id_at_once",
        "stop_all_provider_on_two_computers",
    ]
    .into_iter()
    .map(|name| {
        let outcome = if name == "stop_all_turn_not_ended_is_retryable" && !CAN_WITHHOLD {
            let reason = "adapter supplies no turn end that can be withheld".into();
            CaseOutcome::Inapplicable { reason }
        } else {
            CaseOutcome::Passed
        };
        (name, outcome)
    })
    .collect();
    assert_eq!(cases, expected);
    let pins: Vec<_> = expected_native_case_pins()
        .into_iter()
        .filter(|(name, _)| name.starts_with("stop_all_"))
        .collect();
    assert_eq!(pins, cases, "the full suite must check every stop verdict");
    // Its services still have files open in the folder, which Windows then refuses to delete.
    drop(subject);
    broca_test_support::remove_rig_dir(&scratch);
}
