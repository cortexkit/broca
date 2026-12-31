use super::*;
use broca_records::floor::HARNESS_FREEZE_FEATURE;
use broca_session_store::record::RestoreBoundary;

#[tokio::test]
async fn an_already_restored_chat_restores_the_boundary_feature_on_disk() {
    let chat = Chat::new().await;
    let mut writer = chat.load().await;
    writer
        .append(
            &[Record::RestoreBoundary(RestoreBoundary { at_ms: AT })],
            true,
        )
        .await
        .unwrap();
    writer.close().await.unwrap();
    assert!(chat
        .current()
        .0
        .features
        .iter()
        .any(|name| name == RESTORE_BOUNDARY_FEATURE));

    let copy = super::super::original::copy(&chat.rig);
    let floor_path = copy.root.join(FEATURE_FLOOR_FILENAME);
    fs::remove_file(&floor_path).unwrap();
    let original = snapshot(&chat.rig.root);
    let (result, _) = copy.run(std::slice::from_ref(&chat.addr), plain()).await;
    let prepared = result.unwrap();
    assert_eq!(
        prepared.chats[&chat.addr].outcome,
        Outcome::Kept { repair: None }
    );
    assert!(prepared
        .required_features
        .contains(RESTORE_BOUNDARY_FEATURE));
    assert!(floor::read_floor(&floor_path)
        .unwrap()
        .contains(RESTORE_BOUNDARY_FEATURE));
    assert_eq!(snapshot(&chat.rig.root), original);
}

#[tokio::test]
async fn a_healthy_admission_head_leaves_its_feature_in_the_private_root_floor() {
    let chat = Chat::new().await;
    chat.rig.change_head(&chat.addr, &plain(), |head, _| {
        head.features.push(ROUTING_ADMISSION_FEATURE.into());
        head.features.sort_unstable();
    });
    let floor_path = chat.rig.root.join(FEATURE_FLOOR_FILENAME);
    assert!(!floor_path.exists());

    let (result, _) = chat.run().await;
    let result = result.unwrap();
    let Outcome::Kept {
        repair: Some(report),
    } = result.chats[&chat.addr].outcome
    else {
        panic!("the history is kept and only the root format marker is installed");
    };
    assert_eq!(report.from, report.to);
    assert_eq!(report.written, None);
    assert_eq!(report.cut, None);
    assert!(result.required_features.contains(ROUTING_ADMISSION_FEATURE));
    assert!(floor::read_floor(&floor_path)
        .unwrap()
        .contains(ROUTING_ADMISSION_FEATURE));
}

#[tokio::test]
async fn final_floor_is_read_after_the_last_completed_callback() {
    for remove in [RESTORE_BOUNDARY_FEATURE, ROUTING_ADMISSION_FEATURE] {
        let chat = Chat::new().await;
        chat.rig.change_head(&chat.addr, &plain(), |head, _| {
            head.features.push(ROUTING_ADMISSION_FEATURE.into());
            head.features.sort_unstable();
        });
        let floor_path = chat.rig.root.join(FEATURE_FLOOR_FILENAME);
        let mut completed = false;
        let result = prepare(
            &chat.rig.root,
            std::slice::from_ref(&chat.addr),
            Arc::new(plain()),
            AT,
            |event| {
                if matches!(event, Progress::Completed { .. }) {
                    completed = true;
                    let mut names = floor::read_floor(&floor_path).unwrap();
                    assert!(names.remove(remove));
                    let text: String = names.iter().map(|name| format!("{name}\n")).collect();
                    fs::write(&floor_path, text).unwrap();
                }
                Ok::<_, Infallible>(())
            },
        )
        .await;
        assert!(completed);
        assert_eq!(
            result,
            Err(PrepareError::UnrestorableChat),
            "removed {remove}"
        );
        assert!(!floor::read_floor(&floor_path).unwrap().contains(remove));
    }
}

#[test]
fn final_floor_requires_new_head_features_but_not_unchanged_optional_ones() {
    let mut names = BTreeSet::from([RESTORE_BOUNDARY_FEATURE.to_owned()]);
    let frozen = HARNESS_FREEZE_FEATURE.to_owned();
    let final_features = [frozen.clone(), RESTORE_BOUNDARY_FEATURE.to_owned()];
    assert_eq!(
        check_settled_floor(&names, &[], &final_features),
        Err(PrepareError::UnrestorableChat),
    );
    assert_eq!(
        check_settled_floor(&names, std::slice::from_ref(&frozen), &final_features),
        Ok(())
    );
    names.insert(frozen);
    assert_eq!(check_settled_floor(&names, &[], &final_features), Ok(()));
}

#[tokio::test]
async fn formatting_a_successful_cut_does_not_show_private_inputs_or_selection_evidence() {
    let rig = Rig::new();
    let project = "private-project-sentinel";
    let prompt = "private-prompt-sentinel";
    let key_bytes = b"private-replacement-key-sentinel";
    let key = DeploymentKey::new(1, key_bytes);
    let bind = BindIdentity::new(rig.root.join(project), "broca", "cut-report");
    let addr = rig.create(&bind, &key).await;
    let backend = LocalBackend::for_state_root(&rig.class, &rig.root);
    let mut writer = Session::load(backend, addr.clone(), &triple(&bind), &key)
        .await
        .unwrap();
    write_message(&mut writer, "a", prompt).await;
    let (log, at) = writer.open_log();
    let (record, missing) = append_missing_medium(&rig, &mut writer, &[]).await;
    let wrapped = writer.head().keys[0].wrapped.clone();
    writer.close().await.unwrap();
    fs::remove_file(&missing).unwrap();

    let (result, _) = rig.run(std::slice::from_ref(&addr), key).await;
    let shown = format!("{result:?}");
    let prepared = result.unwrap();
    let outcome = prepared.chats[&addr].outcome;
    let Outcome::Repaired(report) = outcome else {
        panic!("the missing media should cause a cut");
    };
    let cut = report.cut.unwrap();
    assert_eq!((cut.log, cut.record, cut.at), (log, record, at));
    let shown = format!("{shown} {outcome:?}");
    for private in [
        project.into(),
        prompt.into(),
        std::str::from_utf8(key_bytes).unwrap().into(),
        format!("{key_bytes:?}"),
        format!("{wrapped:?}"),
        hex(&wrapped.0),
        rig.root.display().to_string(),
        missing.file_name().unwrap().to_string_lossy().into_owned(),
        ".restore-cut-".into(),
        "ReplacementEvidence".into(),
    ] {
        assert!(
            !shown.contains(&private),
            "public formatting exposed private data"
        );
    }
}
