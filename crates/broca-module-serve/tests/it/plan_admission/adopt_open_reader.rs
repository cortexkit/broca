use super::*;
use broca_records::{floor::SESSION_ADOPTED_FEATURE, session_storage::StorageClass};
use broca_session_store::{
    backend::{LocalBackend, SessionAddr},
    head::SessionTriple,
    idindex::IdKind,
    keys::DeploymentKey,
    record::{SessionAdopted, SessionOpening},
    session::Session,
};

#[tokio::test]
async fn adopted_ledger_opens_without_a_run_and_the_first_send_inherits_the_plan() {
    let mut rig = Rig::start_with_scopes("adopted-ledger").await;
    rig.bind_with_scope(7, Some(scope_owner()), Some(scope_stamp(false)))
        .await;
    let runtime = rig.registry().store_runtime().unwrap();
    let class = StorageClass::Ordinary;
    let backend = LocalBackend::for_state_root(class.store_root(&rig.dir), &rig.dir);
    let mut parts = runtime.parts_for(class, runtime.new_sessions()).clone();
    let composition = json!({"providers":[]});
    let plan = json!({
        "tool_items":[], "system_text_items":[], "step_transform_items":[],
        "composition":composition,
        "composition_digest":cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),
    });
    let parsed =
        broca_fetch_plan::parse_plan(&plan, broca_fetch_plan::CompactionSupport::Supported)
            .unwrap();
    let mut manifest = CountingAdmitter::default()
        .admit(&parsed, &rig.session, None)
        .await
        .unwrap()
        .manifest;
    manifest.system_text = "Use the guidance stored before the first send.".into();
    let mut setup = vec![];
    let rest = broca_session_loop::run::manifest_parts(&manifest, &mut parts, &mut setup)
        .unwrap()
        .unwrap();
    let principal = json!({"kind":"reserved","module_id":"prefrontal-core"});
    let scope = json!({"owner":principal,"ref":"head-1","scope_epoch":1});
    let addr = SessionAddr(broca_core::session_addr(&rig.session));
    let deployment = DeploymentKey::new(1, &[7; 32]);
    let part_store = broca_session_loop::durable::SetupParts {
        backend: &backend,
        key: deployment.setup_key(),
    };
    broca_session_loop::durable::store_unstored(&mut parts, Some(&part_store))
        .await
        .unwrap();
    let mut ledger = Session::create(
        backend,
        addr,
        SessionTriple {
            project_root: rig.session.project_root.to_string_lossy().into_owned(),
            harness: rig.session.harness.clone(),
            session: rig.session.session.clone(),
        },
        &deployment,
        false,
    )
    .await
    .unwrap();
    let opened = Record::SessionAdopted(Box::new(SessionAdopted {
        send_id: "open".into(),
        plan_identity: parsed.identity.clone(),
        last_ordinal: None,
        opening: Some(SessionOpening {
            import_generation: None,
            principal,
            scope,
            setup,
            manifest: rest,
        }),
        retention_policy: None,
        at_ms: Some(1),
        request_plan_digest: None,
    }));
    let confirmed = Record::SessionAdopted(Box::new(SessionAdopted {
        send_id: "confirm".into(),
        plan_identity: parsed.identity.clone(),
        last_ordinal: None,
        opening: None,
        retention_policy: None,
        at_ms: Some(2),
        request_plan_digest: None,
    }));
    ledger
        .append(&[opened.clone(), confirmed.clone()], true)
        .await
        .unwrap();
    ledger.seal(None, 2).await.unwrap();
    ledger.close().await.unwrap();
    drop(runtime);

    let mut rig = rig.restart().await;
    rig.bind_with_scope(7, Some(scope_owner()), Some(scope_stamp(false)))
        .await;
    let runtime = rig.registry().store_runtime().unwrap();
    let session = runtime.current_view(&rig.session).await.unwrap().unwrap();
    assert!(session.operations.run.is_none());
    assert_eq!(session.operations.owner.episodes, 0);
    for (id, expected) in [("open", opened), ("confirm", confirmed)] {
        let matches = session.find_id(IdKind::AdoptSendId, id).await.unwrap();
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].1, expected);
    }
    drop(session);
    drop(runtime);
    let head = result(
        &rig.request(7, json!({"method":"session.head","params":{}}))
            .await,
    );
    assert!(head.get("last_ordinal").is_none());
    assert!(head.get("last_run_state").is_none());
    let page = result(
        &rig.request(7, json!({"method":"session.read","params":{}}))
            .await,
    );
    assert_eq!(page["messages"], json!([]));
    let baseline = result(
        &rig.request(7, json!({"method":"session.baseline","params":{}}))
            .await,
    );
    assert_eq!(baseline["state"], "ready");
    assert_eq!(
        baseline["baseline"]["composition_digest"],
        parsed.composition_digest
    );

    // The owner admission must not refetch the opening's plan or replace the frozen scope.
    rig.script.push(&[Step::Text("Seen.")]);
    let reply = send_plan(
        &mut rig,
        7,
        "first",
        "Read the guidance.",
        Some(&plan),
        json!({}),
    )
    .await;
    assert_eq!(result(&reply)["state"], "active");
    rig.wait_for_finished(1).await;
    let admissions = rig.admissions().await;
    assert_eq!(admissions.len(), 1);
    let admission = &admissions[0];
    assert_eq!(
        admission.manifest.as_deref().unwrap().plan_identity,
        parsed.identity
    );
    let records = rig.records().await;
    let start = records
        .iter()
        .find_map(|record| match record {
            Record::RunStart(start) => Some(start),
            _ => None,
        })
        .unwrap();
    assert_eq!(start.scope.as_ref().unwrap()["ref"], "head-1");
    assert!(
        String::from_utf8_lossy(&rig.script.rendered.lock().unwrap()[0])
            .contains("Use the guidance stored before the first send.")
    );
    rig.finish().await;
}

#[tokio::test]
async fn ordinary_owner_admission_does_not_raise_the_adoption_floor() {
    let mut rig = Rig::start("adopted-ledger-ordinary").await;
    rig.script.push(&[Step::Text("Seen.")]);
    assert_eq!(
        result(&rig.send("ordinary", "First message", None).await)["state"],
        "active"
    );
    rig.wait_for_finished(1).await;
    assert!(rig
        .records()
        .await
        .iter()
        .all(|record| !matches!(record, Record::SessionAdopted(_))));
    let floor = std::fs::read_to_string(rig.dir.join(broca_records::floor::FEATURE_FLOOR_FILENAME))
        .unwrap();
    assert!(!floor.lines().any(|name| name == SESSION_ADOPTED_FEATURE));
    rig.finish().await;
}
