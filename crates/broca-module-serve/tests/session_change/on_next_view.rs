use super::*;

#[tokio::test]
async fn send_status_reconstructs_the_admitting_baseline_rungs() {
    let (mut rig, _, _) = ready("send-status-rungs").await;
    let status = call(&mut rig, "send.status", json!({"send_id":"first"})).await;
    assert_eq!(status.header.ty, FrameType::Response, "{status:?}");
    assert_eq!(result(&status)["state"], "finished");
    assert_eq!(
        result(&status)["baseline"]["rungs"],
        baseline(&mut rig).await["rungs"]
    );
    capture("send.status.admitting.reply.json", &status);
    rig.finish().await;
}

#[tokio::test]
async fn on_next_view_is_advertised_and_accepted_by_both_refresh_calls() {
    let (mut rig, _, _) = ready("on-next-view").await;
    let rung = cortexkit_role_llm_runner::rungs::ON_NEXT_VIEW;
    let rungs = baseline(&mut rig).await;
    let supported = json!(["on_prefix_rebuild", rung, "immediately"]);
    assert_eq!(rungs["rungs"]["tools"], supported);
    assert_eq!(rungs["rungs"]["system_text"], supported);

    let accepted = refresh(&mut rig, &plan(&[], "replacement system"), rung, 1).await;
    assert_eq!(accepted.header.ty, FrameType::Response, "{accepted:?}");
    assert_eq!(
        result(&accepted),
        json!({
            "accepted_generation":1, "pending":{"generation":1,"policy":rung},
            "run_in_progress":false, "applies_from_next_run":false
        })
    );
    capture("session.refresh.accepted.json", &accepted);

    let view = call(&mut rig, "session.plan_view", json!({})).await;
    assert_eq!(view.header.ty, FrameType::Response, "{view:?}");
    assert_eq!(result(&view)["generation"], 0);
    assert_eq!(result(&view)["system"]["text"], "original system");
    assert_eq!(result(&view)["pending"]["generation"], 1);
    capture("session.plan_view.reply.json", &view);

    for (policy, send_id) in [
        ("on_prefix_rebuild", "wait-for-prefix"),
        (rung, "wait-for-view"),
    ] {
        let changed = call(
            &mut rig,
            "session.refresh_policy",
            json!({
                "generation":1, "policy":policy, "send_id":send_id
            }),
        )
        .await;
        assert_eq!(changed.header.ty, FrameType::Response, "{changed:?}");
        assert_eq!(
            result(&changed),
            json!({"pending":{"generation":1,"policy":policy}})
        );
    }

    if let Some(path) = std::env::var_os("BROCA_NEXT_VIEW_ROLLBACK_METADATA") {
        assert!(rig.registry().stop_and_seal().await);
        let store = rig.registry().store_runtime().unwrap();
        let session = store.current_view(&rig.session).await.unwrap().unwrap();
        let triple = &session.head().triple;
        let root = broca_records::session_storage::StorageClass::Ordinary.store_root(&rig.dir);
        std::fs::write(path, serde_json::to_vec(&json!({
            "root": root, "addr": session.address().0,
            "project_root": triple.project_root, "harness": triple.harness, "session": triple.session,
        })).unwrap()).unwrap();
        // Keep the fixture on disk for the rollback test instead of removing it with `finish`.
    } else {
        rig.finish().await;
    }
}
