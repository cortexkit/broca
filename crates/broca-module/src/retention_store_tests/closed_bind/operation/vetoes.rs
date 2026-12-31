use broca_records::move_fence::left::{left_path, write_left, Left, LeftSession};

use super::*;

fn mark(key: &BindIdentity, auth: &ClosedBindAuthorization) -> Left {
    let SessionTriple {
        project_root,
        harness,
        session,
    } = triple(key);
    Left::new(
        LeftSession {
            project_root,
            harness,
            session,
        },
        "move",
        "leave",
        ENDED_MS,
        broca_session_store::codec::hex(&auth.stored().unwrap().incarnation().0),
        true,
    )
}

#[tokio::test]
async fn closed_bind_operation_rejects_vetoes_before_policy_and_guards() {
    let rig = Rig::new("closed-bind-vetoes", Duration::from_secs(600)).await;
    let scope = stamped("owner");
    for (name, extra) in [
        ("address", None),
        ("session-id", None),
        ("principal", None),
        (
            "frozen",
            Some(Record::HarnessFrozen(HarnessFrozen {
                move_id: "move".into(),
                request_key: "freeze".into(),
            })),
        ),
        ("left", None),
        ("unreadable-left", None),
        ("unadmitted", None),
    ] {
        let key = rig.key(name);
        if name == "unadmitted" {
            let mut session = Session::create(
                rig.runtime.backend(CLASS),
                addr(&key),
                triple(&key),
                &deployment(),
                false,
            )
            .await
            .unwrap();
            let mut records = episode("first", Some(&scope), None, STARTED_MS);
            let Record::RunStart(start) = &mut records[0] else {
                unreachable!()
            };
            start.seeded = Some(true);
            session
                .append_import(
                    &records,
                    vec![],
                    vec![],
                    &ImportReceipt {
                        import_id: "import".into(),
                        digest: "digest".into(),
                        shape: "runner".into(),
                        moves: vec![],
                        imported_messages: 0,
                        dropped_system_messages: 0,
                        sealed_move: None,
                        move_id: None,
                    },
                )
                .await
                .unwrap();
            session.close().await.unwrap();
        } else {
            seed(&rig, CLASS, &key, &scope, Some(old(false)), extra).await;
        }
        let before = position(&rig, CLASS, &key).await;
        for cold in [true, false] {
            let auth = bind(&rig.registry, &key, &scope).await;
            assert_eq!(
                auth.read(),
                if name == "unadmitted" {
                    ClosedOwnerRead::AwaitingImport
                } else {
                    ClosedOwnerRead::SameOwner
                },
                "{name}, cold={cold}"
            );
            assert!(!auth.stored().unwrap().owner_lost());
            let at = left_path(&rig.root, &addr(&key).0);
            if name == "left" {
                assert!(!auth.stored().unwrap().frozen());
                write_left(&rig.root, &addr(&key).0, &mark(&key, &auth)).unwrap();
            } else if name == "unreadable-left" {
                std::fs::create_dir_all(at.parent().unwrap()).unwrap();
                std::fs::write(&at, b"unreadable").unwrap();
            }
            let mut cmd = request(&auth, &scope, linked("changed"), EVENT_HANG_GUARD);
            match name {
                "address" => cmd.identity = rig.key("unrelated"),
                "session-id" => cmd.session_id = Id128([0; 16]),
                "principal" => cmd.principal = stamped("other").scope.owner,
                _ => {}
            }
            rig.runtime.closed_payer_test.take_probes();
            assert_eq!(
                rig.registry
                    .observe_closed_owner_payer(auth, cmd, None, CancellationToken::new())
                    .await
                    .err(),
                Some(OwnerPayerReply::Refused),
                "{name}, cold={cold}"
            );
            let probes = rig.runtime.closed_payer_test.take_probes();
            assert!(!probes.contains(&Probe::Decision) && !probes.contains(&Probe::Gate));
            if matches!(name, "left" | "unreadable-left") {
                assert_eq!(probes, [Probe::OwnedTask, Probe::LeftMark]);
            } else {
                assert!(probes.is_empty());
            }
            if at.exists() {
                std::fs::remove_file(at).unwrap();
            }
            assert_eq!(position(&rig, CLASS, &key).await, before);
        }
    }
}

#[tokio::test]
async fn closed_bind_operation_rechecks_left_mark_under_gate_and_lease() {
    let rig = Rig::new("closed-bind-late-left", Duration::from_secs(600)).await;
    let key = rig.key("late-left");
    let scope = stamped("owner");
    seed(&rig, CLASS, &key, &scope, Some(old(false)), None).await;
    let before = position(&rig, CLASS, &key).await;
    let auth = bind(&rig.registry, &key, &scope).await;
    let left = mark(&key, &auth);
    let root = rig.root.clone();
    let address = addr(&key).0;
    // Install after the initial left lookup, before the observation acquires either guard.
    rig.runtime.closed_payer_test.cut(Probe::Decision, move || {
        write_left(&root, &address, &left).unwrap()
    });
    rig.runtime.closed_payer_test.take_probes();
    assert_eq!(
        submit(&rig.registry, auth, &scope, linked("changed"))
            .await
            .err(),
        Some(OwnerPayerReply::Refused)
    );
    assert_eq!(
        rig.runtime.closed_payer_test.take_probes(),
        [
            Probe::OwnedTask,
            Probe::LeftMark,
            Probe::Decision,
            Probe::WriteSlot,
            Probe::Gate,
            Probe::Lease,
            Probe::LeftMark,
            Probe::ReleaseLease
        ]
    );
    assert_eq!(position(&rig, CLASS, &key).await, before);
    assert_released(&rig.registry, &key);
}

#[tokio::test]
async fn closed_bind_operation_rejects_foreign_authorization_and_expired_lock() {
    let rig = Rig::new("closed-bind-expired-lock", Duration::from_secs(600)).await;
    let scope = stamped("owner");
    let key = rig.key("locked");
    seed(
        &rig,
        CLASS,
        &key,
        &scope,
        Some(old(false)),
        Some(Record::BillingBinding(old(false).locked_copy().unwrap())),
    )
    .await;
    let foreign = no_retention(&rig).await;
    let auth = bind(&foreign, &key, &scope).await;
    let at = position(&rig, CLASS, &key).await;
    rig.runtime.closed_payer_test.take_probes();
    assert_eq!(
        submit(
            &rig.registry,
            auth,
            &scope,
            PayerObservationKind::Unverified
        )
        .await
        .err(),
        Some(OwnerPayerReply::Refused)
    );
    let auth = bind(&rig.registry, &key, &scope).await;
    rig.runtime.closed_payer_test.take_probes();
    let cmd = request(
        &auth,
        &scope,
        PayerObservationKind::Unverified,
        EVENT_HANG_GUARD,
    );
    assert_eq!(
        rig.registry
            .observe_closed_owner_payer(auth, cmd, Some(0), CancellationToken::new())
            .await
            .err(),
        Some(OwnerPayerReply::NotAccepted)
    );
    assert!(rig.runtime.closed_payer_test.take_probes().is_empty());
    assert_eq!(position(&rig, CLASS, &key).await, at);
    assert_released(&rig.registry, &key);
}
