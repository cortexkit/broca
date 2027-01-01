use super::*;

fn success(reply: Reply) -> Value {
    match reply {
        Reply::Response(body) => body,
        other => panic!("expected a successful reply: {other:?}"),
    }
}

async fn publish(root: &Path, workdir: &Path, epoch: u64) {
    let mut scopes = scope_fixture_records();
    scopes[0]["scope_epoch"] = json!(epoch);
    scopes[0]["workdir"] = json!(workdir);
    publish_scope_round(
        &root.join("owner-scopes.json"),
        &root.join("owner-scope-events.jsonl"),
        &scopes,
        epoch,
    )
    .await
    .unwrap();
}

fn send(subject: &BrocaSubject, session: &str, id: &str, first: bool) -> Value {
    let mut fields = subject.send_fields(session, first);
    fields.remove("tools");
    fields.insert("send_id".into(), json!(id));
    fields.insert(
        "prompt".into(),
        json!(format!("Start a turn. [{SESSION_MARKER}{session}]")),
    );
    Value::Object(fields)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follows_folder_native_owner_head_does_not_authorize_an_old_directory() {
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
    const SESSION: &str = "native-folder-owner-head";
    let root = broca_test_support::scratch_root().join(format!("{SESSION}-{}", std::process::id()));
    broca_test_support::remove_rig_dir(&root);
    let subject = BrocaSubject::new(&root).await;
    let rig = root.join("runner");
    std::fs::create_dir(&rig).unwrap();
    std::fs::write(rig.join("follow-folders"), []).unwrap();
    let live = subject.start(&rig).await.unwrap();
    subject
        .install_script(
            SESSION,
            Script {
                turns: vec![ScriptedTurn::new(vec![ScriptedPart::Text(
                    "First answer.".into(),
                )])],
            },
        )
        .await
        .unwrap();
    // The initial fixture has no workdir; publish the first usable folder at a new epoch.
    publish(&rig, &subject.project_root, 2).await;
    let (_, mut stamp) = scope_fixture_stamps(PLAIN_SCOPE_REF);
    stamp.scope.as_mut().unwrap().scope_epoch = 2;
    let old = subject.session_route(&live, SESSION, &stamp).await.unwrap();
    let describe = success(old.request("role.describe", json!({})).await.unwrap());
    assert!(describe["capabilities"]
        .as_array()
        .unwrap()
        .contains(&json!("follows_folder")));
    let first = success(
        old.request("session.send", send(&subject, SESSION, "first", true))
            .await
            .unwrap(),
    );
    let run_id = first["run_id"].as_str().expect("direct run ID");
    broca_test_support::wait_until("the first folder-following run ends", || async {
        let status = success(
            old.request("run.status", json!({"run_id":run_id}))
                .await
                .unwrap(),
        );
        (status["state"] == "completed")
            .then_some(())
            .ok_or_else(|| status.to_string())
    })
    .await;

    let destination = root.join("destination");
    std::fs::create_dir(&destination).unwrap();
    publish(&rig, &destination, 3).await;
    stamp.scope.as_mut().unwrap().scope_epoch = 3;
    let owner = subject.session_route(&live, SESSION, &stamp).await.unwrap();
    success(owner.request("session.head", json!({})).await.unwrap());
    std::fs::remove_dir(&destination).unwrap();
    std::fs::write(&destination, "not a directory").unwrap();
    let reply = owner
        .request("session.send", send(&subject, SESSION, "refused", false))
        .await
        .unwrap();
    let Reply::Error(error) = reply else {
        panic!("a new turn used the old directory: {reply:?}")
    };
    assert_eq!(error.code, "invalid_params");
    assert_eq!(
        error.detail,
        Some(json!({"field":"scope", "problem":"workdir_missing", "path":destination}))
    );
    assert_eq!(subject.model_invocations(SESSION).await.unwrap(), 1);
    assert!(subject.project_root.is_dir());

    drop(owner);
    drop(old);
    drop(live);
    drop(subject);
    broca_test_support::remove_rig_dir(&root);
}
