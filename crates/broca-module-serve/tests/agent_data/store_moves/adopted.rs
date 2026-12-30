//! A chat that an app opened for its owner, and that moves before anybody wrote in it.
use super::*;
use broca_records::record::{OpaqueJson, PlanManifest};
use broca_session_loop::{durable, plan::first_manifest, run::manifest_parts};
use broca_session_store::record::{Record, SessionAdopted, SessionOpening};

fn manifest() -> PlanManifest {
    let plan = json!({"tool_items": [], "system_text_items": [], "step_transform_items": []});
    PlanManifest {
        route_providers: Vec::new(),
        rich_ui: None,
        plan: OpaqueJson::from_json_text(plan.to_string()).unwrap(),
        plan_identity: "plan-1".into(),
        composition_digest: "composition".into(),
        tools: Arc::new(Vec::new()),
        system_text: "Use the guidance stored before the first message.".into(),
        system_digest: "system".into(),
        join_version: 1,
        role_versions: Default::default(),
        fetches: Vec::new(),
        declarations: Vec::new(),
    }
}

/// Writes the session as the adoption that opens it does: its plan's parts, and the one record
/// that names them.
async fn adopt(rig: &Rig, session: &BindIdentity) {
    let class = StorageClass::Durable;
    let runtime = rig.registry.store_runtime().unwrap();
    let deployment = runtime.deployment();
    let backend = LocalBackend::for_state_root(class.store_root(&rig.root), &rig.root);
    let mut parts = runtime.parts_for(class, runtime.new_sessions()).clone();
    let mut setup = Vec::new();
    let rest = manifest_parts(&manifest(), &mut parts, &mut setup).unwrap();
    let stored = durable::SetupParts {
        backend: &backend,
        key: deployment.setup_key(),
    };
    durable::store_unstored(&mut parts, Some(&stored))
        .await
        .unwrap();
    let owner = json!({"kind": "reserved", "module_id": "prefrontal-core"});
    let adopted = Record::SessionAdopted(Box::new(SessionAdopted {
        send_id: "open".into(),
        plan_identity: "plan-1".into(),
        last_ordinal: None,
        opening: Some(SessionOpening {
            import_generation: None,
            principal: owner.clone(),
            scope: json!({"owner": owner, "ref": "head-1", "scope_epoch": 1}),
            setup,
            manifest: rest.unwrap(),
        }),
        retention_policy: None,
        at_ms: Some(1),
        request_plan_digest: None,
    }));
    let addr = SessionAddr(broca_core::session_addr(session));
    let mut writer = Session::create(&backend, addr, triple(session), deployment, false)
        .await
        .unwrap();
    writer.append(&[adopted], true).await.unwrap();
    writer.close().await.unwrap();
    broca_core::SessionRefIndex::record_session(
        rig.index.as_ref(),
        &broca_core::session_addr(session),
        session,
    )
    .unwrap();
}

/// The plan that the session's first run will freeze.
async fn plan_of(rig: &Rig, session: &BindIdentity) -> Option<Arc<PlanManifest>> {
    let runtime = rig.registry.store_runtime().unwrap();
    let parts = runtime.parts_for(StorageClass::Durable, runtime.new_sessions());
    let view = runtime.current_view(session).await.unwrap().unwrap();
    assert_eq!(view.operations.owner.episodes, 0);
    first_manifest(&view.operations, &parts.clone()).unwrap()
}

/// Only the adoption names the plan's parts until the first run starts. The move carries them, and
/// both computers find them when they work out what the chat answers.
#[tokio::test]
async fn a_chat_that_was_only_opened_moves_with_its_plan() {
    let door = Arc::new(FakeDoor::default());
    let source = Rig::new("adopted-source", door.clone()).await;
    let receiver = Rig::new("adopted-receiver", door.clone()).await;
    let session = source.session("adopted");
    adopt(&source, &session).await;
    assert_eq!(
        plan_of(&source, &session).await.as_deref(),
        Some(&manifest())
    );
    let params = source.params(CUT, std::slice::from_ref(&session));
    let mut from = Wire::new(&source, entorhinal(), true).await;
    from.call("prepare", params.clone()).await.unwrap();
    from.call("export", params.clone()).await.unwrap();
    door.seal(CUT);
    let mut to = Wire::new(&receiver, entorhinal(), true).await;
    to.call("import", params.clone()).await.unwrap();
    to.call("activate", params).await.unwrap();
    assert_eq!(
        plan_of(&receiver, &session).await.as_deref(),
        Some(&manifest())
    );
}
