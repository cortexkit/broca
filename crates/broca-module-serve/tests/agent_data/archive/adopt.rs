use broca_records::{record::PlanManifest, session_storage::StorageClass};
use broca_session_store::{keys::Cipher, record::Record};

use super::*;

#[tokio::test]
async fn archived_plain_chat_confirms_its_waiting_and_effective_plans() {
    archive_and_adopt(Cipher::None, "plain").await;
}

#[tokio::test]
async fn archived_encrypted_chat_confirms_its_waiting_and_effective_plans() {
    archive_and_adopt(Cipher::XChaCha20Poly1305, "encrypted").await;
}

async fn archive_and_adopt(cipher: Cipher, label: &str) {
    let rig = super::super::rig(
        root(&format!("archive-adopt-{label}")),
        Arc::new(FakeDoor::default()),
        deployment_key().creating(cipher),
    )
    .await;
    let session = BindIdentity::new(rig.root.clone(), "broca", "archived-plan");
    let (effective, effective_plan) = plan("First system text");
    let (accepted, accepted_plan) = plan("Waiting system text");
    let (other, other_plan) = plan("Unrelated system text");
    seed_plan(&rig, &session, &effective_plan).await;

    let refresh = rig
        .registry
        .route_session_refresh(
            &session,
            1,
            "on_prefix_rebuild".into(),
            Box::new(accepted_plan.clone()),
            Vec::new(),
            None,
        )
        .await
        .unwrap();
    assert!(
        matches!(
            refresh,
            broca_module::session_cmd::SessionRefreshOutcome::Accepted {
                applies_from_next_run: false,
                ..
            }
        ),
        "{refresh:?}"
    );

    let mut before = owner(&rig, &session).await;
    let baseline = before
        .management("session.baseline", json!({}))
        .await
        .unwrap();
    assert_eq!(baseline["baseline"]["accepted_generation"], 1);
    assert_eq!(baseline["baseline"]["applied_generation"], 0);
    assert_eq!(baseline["baseline"]["pending"]["generation"], 1);
    drop(before);

    let mut mover = Wire::new(&rig, entorhinal(), true).await;
    archive(&rig, &mut mover, &session).await;
    let mut reader = Wire::new(&rig, Value::Null, false).await;
    reader.bind_session(&session).await;
    assert_code(
        reader.management("session.read", json!({})).await,
        "session_held_elsewhere",
    );
    rig.door.seal(BACK);
    let restore = naming_source_cut(rig.params(BACK, std::slice::from_ref(&session)), true);
    mover.call("import", restore.clone()).await.unwrap();
    mover.call("activate", restore).await.unwrap();
    drop(reader);
    drop(mover);
    assert!(rig.registry.stop_and_seal().await);
    let state = rig.root.clone();
    let door = rig.door.clone();
    drop(rig);

    let rig = super::super::rig(state, door, deployment_key().creating(cipher)).await;
    let current = rig
        .registry
        .store_runtime()
        .unwrap()
        .current_view(&session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current.head().cipher(), cipher);
    drop(current);
    let mut owner = owner(&rig, &session).await;
    let after = owner
        .management("session.baseline", json!({}))
        .await
        .unwrap();
    assert_eq!(after, baseline);
    for (id, body, manifest) in [
        ("accepted", accepted, &accepted_plan),
        ("effective", effective, &effective_plan),
    ] {
        let reply = owner
            .management("session.adopt", json!({"send_id":id,"plan":body}))
            .await
            .unwrap();
        assert_eq!(reply["applied_plan_digest"], manifest.plan_identity);
    }
    let drift = owner
        .management("session.adopt", json!({"send_id":"unrelated","plan":other}))
        .await
        .unwrap_err();
    assert_eq!(drift["code"], "plan_drift", "{drift}");
    assert_eq!(drift["detail"]["frozen"], accepted_plan.plan_identity);
    assert_eq!(drift["detail"]["sent"], other_plan.plan_identity);
    assert_eq!(
        owner
            .management("session.baseline", json!({}))
            .await
            .unwrap(),
        baseline
    );
}

async fn owner(rig: &Rig, session: &BindIdentity) -> Wire {
    let mut wire = Wire::new(rig, Value::Null, false).await;
    wire.send(
        0,
        0,
        99,
        FrameType::Request,
        json!({
            "op":"route.bind", "route_channel":7, "epoch":1,
            "target":{"kind":"management_surface","module_id":"broca"},
            "identity":session, "principal":principal(),
        }),
    )
    .await;
    assert_eq!(wire.next().await.header.ty, FrameType::Response);
    wire
}

fn principal() -> broca_protocol::BindPrincipal {
    broca_protocol::BindPrincipal::Reserved {
        module_id: "core".into(),
    }
}

fn plan(text: &str) -> (Value, PlanManifest) {
    let body = json!({"system_text_items":[{"provider":"fixture","params":{"text":text}}]});
    let identity = broca_fetch_plan::plan_identity(&body).unwrap();
    let manifest = PlanManifest {
        route_providers: Vec::new(),
        rich_ui: None,
        plan: broca_records::record::OpaqueJson::from_json_text(body.to_string()).unwrap(),
        plan_identity: identity,
        composition_digest: "fixture".into(),
        fetches: Vec::new(),
        tools: Arc::new(Vec::new()),
        system_digest: text.into(),
        system_text: text.into(),
        join_version: 1,
        role_versions: Default::default(),
        declarations: Vec::new(),
    };
    (body, manifest)
}

/// Adds a plan to the existing finished transcript fixture. The refresh itself goes through the actor.
async fn seed_plan(rig: &Rig, session: &BindIdentity, plan: &PlanManifest) {
    let mut seed = seed_history(true);
    let mut memory = broca_session_loop::parts::MemoryParts::default();
    let mut added = Vec::new();
    let manifest = broca_session_loop::run::manifest_parts(plan, &mut memory, &mut added)
        .unwrap()
        .unwrap();
    seed.parts.extend(memory.parts);
    let mut seeded_start = false;
    for record in &mut seed.records {
        match record {
            Record::SetupStub(stub) => stub.parts.extend(added.clone()),
            Record::RunStart(start) => {
                assert!(!seeded_start);
                seeded_start = true;
                start.setup.extend(added.clone());
                start.principal = Some(serde_json::to_value(principal()).unwrap());
                let choices = start.run_choices.get_or_insert_with(|| json!({}));
                choices["manifest"] = manifest.clone();
            }
            _ => {}
        }
    }
    assert!(seeded_start);
    store_session_with(rig, session, seed, StorageClass::Durable).await;
    broca_core::SessionRefIndex::record_session(
        rig.index.as_ref(),
        &broca_core::session_addr(session),
        session,
    )
    .unwrap();
}
