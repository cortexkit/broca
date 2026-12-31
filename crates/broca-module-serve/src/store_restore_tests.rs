use std::path::PathBuf;

use broca_records::session_storage::StorageClass;
use broca_session_store::backend::SessionAddr;
use broca_session_store::codec::Id128;
use broca_session_store::session::restore::{LogCut, RestoreError, Restored};

use super::Report;

fn report() -> Report {
    let mut report = Report::new(StorageClass::Durable, &SessionAddr("ab12".into()));
    report.session(&broca_protocol::BindIdentity::new(
        "/p",
        "opencode2",
        "ses_head",
    ));
    report
}

fn cut() -> LogCut {
    LogCut {
        log: Id128([0x11; 16]),
        record: 9,
        lacking: "medium 1111/a/x".into(),
        first_cut: 8,
        at: 100,
        was: 160,
        sidecar: PathBuf::from("/s/logs/ab12/11.restore-cut-42"),
    }
}

/// Each outcome reads as one line naming the session, what restore did and why, with the facts
/// behind it beside the line.
#[test]
fn each_outcome_is_reported_as_one_line_with_its_facts() {
    let kept = report().restored(Restored::Kept { version: 7 });
    assert_eq!(kept["outcome"], "kept");
    assert_eq!(kept["version"], 7);
    assert_eq!(
        kept["report"],
        "durable ab12 (ses_head): kept at version 7, everything it names is there"
    );
    assert_eq!(kept["session"]["harness"], "opencode2");

    let rolled = report().restored(Restored::Repaired {
        from: 9,
        to: 6,
        written: Some(10),
        cut: Some(cut()),
    });
    assert_eq!(rolled["outcome"], "rolled_back");
    assert_eq!(
        (
            &rolled["from_version"],
            &rolled["to_version"],
            &rolled["written_version"]
        ),
        (
            &serde_json::json!(9),
            &serde_json::json!(6),
            &serde_json::json!(10)
        )
    );
    assert_eq!(
        rolled["report"],
        "durable ab12 (ses_head): rolled back from version 9 to version 6, written as version 10; \
         log 11111111111111111111111111111111 cut at record 8, since record 9 names medium \
         1111/a/x, which the backup lacks; the 60 bytes cut are kept in \
         /s/logs/ab12/11.restore-cut-42"
    );

    let cut_only = report().restored(Restored::Repaired {
        from: 9,
        to: 9,
        written: None,
        cut: Some(cut()),
    });
    assert_eq!(cut_only["outcome"], "log_cut");
    assert_eq!(cut_only["cut"]["record"], 9);
    assert_eq!(cut_only["cut"]["sidecar"], "/s/logs/ab12/11.restore-cut-42");
    assert!(cut_only.get("written_version").is_none());

    let lost = report().restored(Restored::Unrecoverable {
        lacking: vec![(9, "log 22".into()), (8, "sealed segment 33/l".into())],
    });
    assert_eq!(lost["outcome"], "unrecoverable");
    assert_eq!(
        lost["report"],
        "durable ab12 (ses_head): unrecoverable: version 9 lacks log 22; version 8 lacks \
         sealed segment 33/l; nothing changed"
    );
    assert_eq!(lost["lacking"][1]["what"], "sealed segment 33/l");

    let refused = report().restored(Restored::Refused {
        reason: "a recovery is in progress".into(),
    });
    assert_eq!(refused["outcome"], "refused");
    assert_eq!(
        refused["report"],
        "durable ab12 (ses_head): not restored, a recovery is in progress; nothing changed"
    );

    assert_eq!(
        report().error(RestoreError::KeyUnavailable)["outcome"],
        "key_unavailable"
    );
    let newer = report().error(RestoreError::UnsupportedFormat);
    assert_eq!(newer["outcome"], "refused");
    assert_eq!(
        newer["report"],
        "durable ab12 (ses_head): not restored, a saved version of it was written by a newer \
         Model Runner; nothing changed"
    );
    assert_eq!(report().busy("run_active")["outcome"], "busy");
}

#[test]
fn routing_admission_format_repair_keeps_the_existing_restore_outcomes() {
    for (written, version) in [(None, 9), (Some(10), 10)] {
        let kept = report().restored(Restored::Repaired {
            from: 9,
            to: 9,
            written,
            cut: None,
        });
        assert_eq!(kept["outcome"], "kept");
        assert_eq!(kept["version"], version);
        assert!(kept.get("written_version").is_none());
        assert_eq!(kept["report"], format!("durable ab12 (ses_head): kept history at version {version} and restored its format protection"));
    }
    let cut = report().restored(Restored::Repaired {
        from: 9,
        to: 9,
        written: Some(10),
        cut: Some(cut()),
    });
    assert_eq!(cut["outcome"], "log_cut");
    assert_eq!(cut["cut"]["sidecar"], "/s/logs/ab12/11.restore-cut-42");
    assert_eq!(cut["written_version"], 10);
    assert_eq!(
        cut["report"],
        "durable ab12 (ses_head): published repaired head at version 10; \
         log 11111111111111111111111111111111 cut at record 8, since record 9 names medium \
         1111/a/x, which the backup lacks; the 60 bytes cut are kept in \
         /s/logs/ab12/11.restore-cut-42"
    );
}

/// A backup brings a chat's files back, but not the record that the chat needs messages in
/// another session. Its restore writes that again, so that those messages aren't deleted; also
/// for a session that was left, which is whole and stays a part of its chat.
#[tokio::test]
async fn a_restored_chat_keeps_the_messages_it_needs_in_another_session() {
    use broca_module::registry::store_restore::StoreRestorer as _;
    use broca_module::store_open::{StoreRuntimeSetup, StoreSlot, PART_STORE};
    use broca_records::move_fence::left::{write_left, Left, LeftSession};
    use broca_records::part_names;
    use broca_session_store::backend::LocalBackend;
    use broca_session_store::codec::{hex, Message as _};
    use broca_session_store::head::{EarlierPart, SessionBeginning, SessionStart, SessionTriple};
    use broca_session_store::keys::{Cipher, DeploymentKey};
    use broca_session_store::session::{PartRef, PartThrough, Session};
    use cortexkit_role_llm_runner::sealed;
    use sha2::Digest as _;
    use std::sync::Arc;
    use std::time::Duration;

    struct NoModel;
    #[async_trait::async_trait]
    impl broca_module::executor::RunExecutor for NoModel {}

    let root = broca_test_support::scratch_root()
        .join(format!("restore-part-names-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let executor = Arc::new(NoModel);
    let slot = Arc::new(StoreSlot::awaiting_key(&root, None).creating(Cipher::None));
    slot.open_without_key(&StoreRuntimeSetup {
        outgoing_receipts: None,
        state_root: root.clone(),
        run_index: None,
        executor: executor.clone(),
        idle_ttl: Duration::from_secs(600),
        import_roots: None,
        omp_agent_folders: Default::default(),
        billing: None,
        run_events: None,
        send_states: None,
        part_folders: Vec::new(),
    })
    .await
    .unwrap();
    let leases = Arc::new(broca_core::FileLeaseStore::new(root.join("leases")));
    let registry = broca_module::LineageRegistry::new(Arc::new(broca_module::DefaultOpener::new(
        leases.clone(),
        executor,
        slot.clone(),
    )));
    registry.set_retention_service(Arc::new(
        broca_module::retention::RetentionService::new(&root, leases.clone()).unwrap(),
    ));

    let key = |name: &str| broca_protocol::BindIdentity::new(root.join("project"), "runner", name);
    let triple = |name: &str| SessionTriple {
        project_root: key(name).project_root.display().to_string(),
        harness: key(name).harness,
        session: name.into(),
    };
    let addr = |name: &str| SessionAddr(broca_core::session_addr(&key(name)));
    let deployment = DeploymentKey::new(1, &[7; 32]).creating(Cipher::None);
    let durable = || LocalBackend::for_state_root(StorageClass::Durable.store_root(&root), &root);
    let leave = |name: &str, incarnation: &str| {
        let session = LeftSession {
            project_root: triple(name).project_root,
            harness: triple(name).harness,
            session: name.into(),
        };
        let mark = Left::new(session, "move-one", "leave-one", 1, incarnation, true);
        write_left(&root, &addr(name).0, &mark).unwrap();
    };
    let old = Session::create(durable(), addr("old"), triple("old"), &deployment, false)
        .await
        .unwrap();
    let incarnation = hex(&old.head().incarnation.0);
    old.close().await.unwrap();
    leave("old", &incarnation);
    let part = PartRef {
        locator: format!(
            "p1.{}.{}",
            addr("old").0,
            hex(&sha2::Sha256::digest(triple("old").encode()))
        ),
        incarnation: incarnation.clone(),
        position: "s1.9".into(),
        first: 1,
        tag_before: 0,
        through: PartThrough {
            ordinal: 5,
            mid: "m5".into(),
            tag_checkpoint: 5,
        },
    };
    let empty = LocalBackend::new(root.join("empty"));
    for name in ["chat", "left"] {
        let session = Session::create(&empty, addr(name), triple(name), &deployment, false)
            .await
            .unwrap()
            .stage_replacement(
                durable(),
                1,
                Some(SessionBeginning {
                    start: SessionStart {
                        first_ordinal: 6,
                        tag_before: 5,
                    },
                    earlier: vec![EarlierPart {
                        store: PART_STORE.into(),
                        part: part.clone(),
                    }],
                }),
            )
            .await
            .unwrap();
        if name == "left" {
            leave(name, &hex(&session.head().incarnation.0));
        }
        session.close().await.unwrap();
    }
    // The names were complete before the files of the two chats came back.
    part_names::finish(&root).unwrap();

    let restore = super::StoreRestore::new(&root, slot, leases);
    let mut names = Vec::new();
    for (name, outcome) in [("chat", "kept"), ("left", "kept")] {
        let report = restore
            .restore_from_backup(&registry, &key(name), false)
            .await
            .unwrap();
        assert_eq!(report["sessions"][0]["outcome"], outcome, "{report}");
        names.push(addr(name).0);
        names.sort();
        assert_eq!(
            part_names::list(&root, &addr("old").0).unwrap().as_ref(),
            Some(&names)
        );
    }
    let released = registry
        .release_part(
            None,
            &broca_protocol::SendScope::Internal,
            &sealed::ReleasePartRequest::new(
                sealed::PartRef::new(PART_STORE, &part.locator, &part.incarnation),
                "release-one",
            ),
        )
        .await;
    assert_eq!(
        released.map_err(|error| error.code()),
        Err("sealed_part_in_use")
    );
    assert!(durable().read_stored_head(&addr("old")).unwrap().is_some());
    assert!(registry.stop_and_seal().await);
    std::fs::remove_dir_all(&root).unwrap();
}
