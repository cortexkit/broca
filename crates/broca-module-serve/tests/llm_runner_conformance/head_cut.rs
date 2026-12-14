use super::*;
use broca_core::LeaseStore as _;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::session::Session;

pub(super) fn uses_numbered_head(session: &str) -> bool {
    [
        "cf-tag_read_before_cut-",
        "cf-tag_read_history_below_cut-",
        "cf-read_below_host_marker-",
    ]
    .iter()
    .any(|prefix| session.starts_with(prefix))
}

pub(super) fn compaction_reply(request: &Value) -> Option<Value> {
    match request["method"].as_str()? {
        "compaction.setup" => Some(json!({"answer":"ready"})),
        "compaction.notice" => Some(json!({"answer":"received"})),
        "compaction.ride" => Some(json!({"answer":"nothing"})),
        _ => None,
    }
}

pub(super) fn send_fields(
    subject: &BrocaSubject,
    session: &str,
    first: bool,
) -> Map<String, Value> {
    let mut fields = subject
        .send_fields_with_plan(session, first, &Map::new())
        .unwrap();
    // The mock model has no catalog context window, so every send of a compaction session
    // names one; admission refuses a send without it before anything is stored.
    fields.insert("context_limit".into(), json!(32_000));
    if first {
        fields.insert("session_class".into(), json!("head"));
        let plan = fields.get_mut("plan").unwrap();
        plan["render_tags"] = json!(true);
        plan["compaction_item"] = json!({"provider":TOOL_MODULE,"preset":"head","params":{}});
        plan["composition"]["compaction"] = json!({"provider":TOOL_MODULE});
        plan["composition_digest"] = json!(
            cortexkit_role_tool_provider::catalog::composition_digest(&plan["composition"])
                .unwrap()
        );
    }
    fields
}

pub(super) async fn compact(
    subject: &BrocaSubject,
    handle: &Live,
    session: &str,
) -> Result<(), HarnessError> {
    if !uses_numbered_head(session) {
        return Err(HarnessError::new(
            "no native marker fixture for this session",
        ));
    }
    let identity = subject.bind_identity(session);
    let addr = broca_core::session_addr(&identity);
    let class = broca_records::session_storage::session_storage_class(&handle.state_root, &addr)
        .map_err(|error| HarnessError::new(error.to_string()))?
        .ok_or_else(|| HarnessError::new("the fixture session is absent"))?;
    let leases = broca_core::session_leases(&handle.state_root);
    let key = broca_core::lease_key_for(&identity);
    // The test is the host writer for this operation. Wait for the daemon's actor to release
    // its lease before publishing the marker, and leave the transcript and run script alone.
    let _lease = broca_test_support::wait_until("the fixture's session lease", || async {
        leases.acquire(&key).map_err(|error| error.to_string())
    })
    .await;
    let mut store = Session::load(
        // Sealing raises the state root's feature floor, which a bare class-store backend can't find.
        LocalBackend::for_state_root(class.store_root(&handle.state_root), &handle.state_root),
        SessionAddr(addr),
        &SessionTriple {
            project_root: identity.project_root.display().to_string(),
            harness: identity.harness.clone(),
            session: identity.session.clone(),
        },
        &DeploymentKey::unloaded(1),
    )
    .await
    .map_err(|error| HarnessError::new(format!("open cut fixture: {error:?}")))?;
    let first = store.conversation.placed;
    native_head_cut::mark(&mut store, &identity, first)
        .await
        .map_err(HarnessError::new)?;
    store
        .close()
        .await
        .map_err(|error| HarnessError::new(format!("close cut fixture: {error:?}")))
}

pub(super) async fn seed_person(
    subject: &BrocaSubject,
    handle: &Live,
    session: &str,
    marker: &str,
) -> Result<Option<(String, u32)>, HarnessError> {
    if !uses_numbered_head(session) {
        return Ok(None);
    }
    let route = subject
        .session_route(handle, session, &subject.owner_stamp())
        .await?;
    let index = subject.shared.failure_turns.lock().unwrap()[session];
    subject
        .shared
        .scripts
        .lock()
        .unwrap()
        .get_mut(session)
        .unwrap()
        .turns
        .insert(
            index,
            ScriptedTurn::new(vec![ScriptedPart::Text("Person message stored.".into())]),
        );
    // The session's plan names no model, so a later send must carry the run's model as a
    // caller does; without it admission refuses `invalid_params` before anything is stored.
    let mut send = send_fields(subject, session, false);
    send.extend([
        ("client_message_id".into(), json!(marker)),
        ("send_id".into(), json!(marker)),
        ("prompt_blocks".into(), json!(["Earlier app text.", marker])),
    ]);
    signed_floor::run_to_completion(&route, Value::Object(send)).await?;
    let page = match route
        .request(
            "session.read",
            json!({"from_ordinal":1,"include_display_facts":true}),
        )
        .await
    {
        Ok(Reply::Response(page)) => page,
        other => return Err(HarnessError::new(format!("read seeded entry: {other:?}"))),
    };
    let mid = page["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .find_map(|entry| {
            (entry["client_message_id"] == marker)
                .then(|| entry["mid"].as_str())
                .flatten()
        });
    mid.map(|mid| Some((mid.to_owned(), 1)))
        .ok_or_else(|| HarnessError::new("person send wrote no readable entry"))
}
