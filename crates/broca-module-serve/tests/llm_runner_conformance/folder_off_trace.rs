use super::*;

const SESSION: &str = "folder-off-traffic";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follows_folder_off_preserves_a_scoped_chat_trace() {
    for (name, env) in [
        ("ck-subc", "SUBC_CORE_BIN"),
        ("fake-aft-stub", "FAKE_AFT_STUB_BIN"),
    ] {
        if !sibling_bin(name, env).is_file() {
            assert!(!require_subc(), "{name} is missing");
            println!("SKIP: {name} is missing; BROCA_REQUIRE_SUBC=1 makes that a failure");
            return;
        }
    }
    let root = broca_test_support::scratch_root().join(format!("{SESSION}-{}", std::process::id()));
    broca_test_support::remove_rig_dir(&root);
    let subject = BrocaSubject::new(&root).await;
    let daemon = root.join("runner");
    std::fs::create_dir(&daemon).unwrap();
    std::fs::write(daemon.join("folder-off-trace"), []).unwrap();
    let live = subject.start(&daemon).await.unwrap();
    let (_, stamp) = scope_fixture_stamps(PLAIN_SCOPE_REF);
    let route = subject.session_route(&live, SESSION, &stamp).await.unwrap();
    subject
        .install_script(
            SESSION,
            Script {
                turns: ["First answer.", "Second answer."]
                    .map(|text| ScriptedTurn::new(vec![ScriptedPart::Text(text.into())]))
                    .into(),
            },
        )
        .await
        .unwrap();

    let mut trace = Vec::new();
    let send = |id: &str, first| {
        let mut fields = subject.send_fields(SESSION, first);
        fields.remove("tools");
        fields.insert("send_id".into(), json!(id));
        fields.insert(
            "prompt".into(),
            json!(format!("{id} prompt. [{SESSION_MARKER}{SESSION}]")),
        );
        Value::Object(fields)
    };
    subject.hold_next_model_step(SESSION).await.unwrap();
    let first = capture(&route, &mut trace, "session.send", send("first", true)).await;
    subject.await_model_step(SESSION).await.unwrap();
    assert_eq!(first["state"], "active");
    capture(&route, &mut trace, "session.head", json!({})).await;
    let queued = send("queued", false);
    let pending = capture(&route, &mut trace, "session.send", queued.clone()).await;
    assert_eq!(pending["state"], "pending");
    capture(
        &route,
        &mut trace,
        "send.status",
        json!({"send_id":"queued"}),
    )
    .await;
    subject.release_model_step(SESSION).await.unwrap();

    broca_test_support::wait_until("the second scoped flow turn has ended", || async {
        let answer = raw(&route, "session.head", json!({})).await;
        let head = &answer["result"]["last_run_state"];
        (head["state"] == "completed" && head["run_id"] != first["run_id"])
            .then_some(())
            .ok_or_else(|| answer.to_string())
    })
    .await;
    let replay = capture(&route, &mut trace, "session.send", queued).await;
    let last = capture(&route, &mut trace, "session.head", json!({})).await;
    assert_eq!(replay["run_id"], last["last_run_state"]["run_id"]);
    capture(
        &route,
        &mut trace,
        "send.status",
        json!({"send_id":"queued"}),
    )
    .await;
    capture(
        &route,
        &mut trace,
        "run.result",
        json!({"run_id":replay["run_id"]}),
    )
    .await;
    capture(
        &route,
        &mut trace,
        "session.read",
        json!({"from_ordinal":0}),
    )
    .await;
    let mut records =
        stored_log::stored_log_records(&live.state_root, &subject.bind_identity(SESSION)).await;
    assert!(!records.is_empty());
    normalize_model_port(&mut records, &live.state_root, &subject.model_url).await;
    let asks = subject.shared.raw_bodies.lock().unwrap()[SESSION].clone();
    assert_eq!(asks.len(), 2, "the replay made no third model request");
    let asks: Vec<Value> = asks
        .iter()
        .map(|bytes| serde_json::from_slice(bytes).unwrap())
        .collect();
    let mut actual = json!({"wire":trace, "records": records, "model_requests":asks});
    normalize(&mut actual, "", &mut HashMap::new());
    let mut actual = serde_json::to_string_pretty(&actual).unwrap();
    actual.push('\n');

    if let Some(record) = std::env::var_os("BROCA_RECORD_FOLDER_OFF_TRACE") {
        std::fs::write(record, &actual).unwrap();
    } else {
        assert_eq!(
            actual,
            include_str!("../golden/llm_runner_folder_off_trace.json")
        );
    }
    drop(route);
    drop(live);
    drop(subject);
    broca_test_support::remove_rig_dir(&root);
}

async fn normalize_model_port(
    records: &mut [(u64, broca_session_store::record::Record)],
    state: &Path,
    model_url: &str,
) {
    use broca_session_store::{
        backend::LocalBackend,
        record::{PartKind, Record},
        setup::{digest, SetupKey, SetupStore},
    };

    let backend =
        LocalBackend::for_state_root(state.join(broca_records::SESSION_STORAGE_DIR), state);
    let key = SetupKey::plain();
    let setup = SetupStore::new(&backend, &key);
    let port = model_url
        .strip_prefix("http://127.0.0.1:")
        .and_then(|url| url.strip_suffix("/v1"))
        .unwrap();
    assert!(port.parse::<u16>().is_ok());
    let needle = format!("http://127.0.0.1:{port}/");
    for (_, record) in records {
        let parts = match record {
            Record::SetupStub(stub) => &mut stub.parts,
            Record::RunStart(start) => &mut start.setup,
            _ => continue,
        };
        for part in parts
            .iter_mut()
            .filter(|part| part.kind == PartKind::RenderConfig)
        {
            let bytes = setup.get(part).await.unwrap();
            let json = std::str::from_utf8(&bytes).unwrap();
            // The test server listens on a newly assigned port. Preserve every
            // other byte of the render config, not just its selected fields.
            assert!(
                json.contains(&needle),
                "render config lost the fixture model endpoint: {json}"
            );
            part.digest = digest(json.replace(&needle, "http://127.0.0.1:0/").as_bytes());
        }
    }
}

async fn raw(route: &BrocaRoute, method: &str, params: Value) -> Value {
    let bytes = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
    let terminal = route
        .connection
        .route_request_terminal(&route.route, bytes)
        .await
        .unwrap();
    let (Ok(bytes) | Err(bytes)) = terminal;
    serde_json::from_slice(&bytes).unwrap()
}

async fn capture(route: &BrocaRoute, trace: &mut Vec<Value>, method: &str, params: Value) -> Value {
    let reply = raw(route, method, params.clone()).await;
    trace.push(json!({"request":{"method":method,"params":params},"reply":reply}));
    reply
        .get("result")
        .unwrap_or_else(|| panic!("{method}: {reply}"))
        .clone()
}

fn normalize(value: &mut Value, parent: &str, names: &mut HashMap<String, usize>) {
    // Keep presence, type and relationships of minted identities and clock fields.
    // As in the session-loop differential fixture, ids are numbered on first use.
    match value {
        Value::Object(members) => {
            for (key, member) in members {
                match (key.as_str(), &mut *member) {
                    ("digest", Value::String(id)) if parent == "head" => normalize_id(id, names),
                    ("compared_to", Value::String(reference)) if parent == "cache_evidence" => {
                        if let Some((id, step)) = reference.split_once(':') {
                            let mut id = id.to_owned();
                            normalize_id(&mut id, names);
                            *reference = format!("{id}:{step}");
                        }
                    }
                    (
                        "mid" | "incarnation" | "history_version" | "session_id" | "attempt_id"
                        | "run_id" | "submission_id" | "first_kept_mid" | "through" | "generation",
                        Value::String(id),
                    ) => normalize_id(id, names),
                    (
                        "at_ms"
                        | "created_at_ms"
                        | "finished_at_ms"
                        | "started_at_ms"
                        | "seen_at_ms"
                        | "completed_at_ms"
                        | "recorded_at_ms"
                        | "updated_at_ms"
                        | "first_at_ms"
                        | "accepted_at_ms"
                        | "ts_ms"
                        | "written_at_ms"
                        | "observed_at_ms"
                        | "sent_at_ms"
                        | "first_content_at_ms"
                        | "last_content_at_ms"
                        | "elapsed_ms"
                        | "idle_gap_ms"
                        | "updated_at"
                        | "written_at",
                        Value::Number(time),
                    ) => *time = 0.into(),
                    (_, member) => normalize(member, key, names),
                }
            }
        }
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| normalize(item, parent, names)),
        _ => {}
    }
}

fn normalize_id(id: &mut String, names: &mut HashMap<String, usize>) {
    let next = names.len();
    let ordinal = names.entry(id.to_owned()).or_insert(next);
    *id = format!("fixture-id-{ordinal}");
}
