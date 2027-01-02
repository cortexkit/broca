use super::*;

fn no_append(rig: &Rig) {
    let probes = rig.runtime.closed_payer_test.take_probes();
    for event in [Probe::EmptyAppend, Probe::LoadWriter, Probe::DirectorySync] {
        assert!(!probes.contains(&event), "unexpected {event:?}");
    }
}

#[tokio::test]
async fn closed_bind_operation_rejects_slotless_replacement_deletion_and_position_changes() {
    let rig = Rig::new(
        "closed-bind-slotless-interference",
        Duration::from_secs(600),
    )
    .await;
    let scope = stamped("owner");
    for change in [
        "version",
        "length",
        "deleted",
        "replaced",
        "new-owner",
        "moving",
    ] {
        let key = rig.key(change);
        seed(&rig, CLASS, &key, &scope, Some(old(false)), None).await;
        let auth = bind(&rig.registry, &key, &scope).await;
        let before = auth.stored().unwrap().position();
        let backend = rig.runtime.backend(CLASS);
        match change {
            "version" => alter_head(&rig, CLASS, &key, |_| {}).await,
            "length" => {
                backend
                    .append_log(
                        &addr(&key),
                        &before.log,
                        b"torn",
                        before.len,
                        before.version,
                        false,
                    )
                    .await
                    .unwrap();
            }
            "moving" => {
                alter_head(&rig, CLASS, &key, |head| {
                    head.residence = Residence::Moving("move".into())
                })
                .await
            }
            "deleted" | "replaced" | "new-owner" => {
                assert_eq!(rig.runtime.class_of(&key).unwrap(), Some(CLASS));
                Session::delete(backend, &addr(&key), before.version)
                    .await
                    .unwrap();
                if change != "deleted" {
                    let owner = if change == "new-owner" {
                        stamped("other")
                    } else {
                        scope.clone()
                    };
                    seed(&rig, CLASS, &key, &owner, Some(old(false)), None).await;
                }
            }
            _ => unreachable!(),
        }
        let now = Session::stored_position(&rig.runtime.backend(CLASS), &addr(&key), &deployment())
            .await
            .unwrap();
        let file = head_file(&rig, CLASS, &key);
        let head = std::fs::read(&file).ok();
        assert!(auth.target().is_current(&rig.registry));
        rig.runtime.closed_payer_test.take_probes();
        assert_eq!(
            submit(&rig.registry, auth, &scope, ordinary()).await.err(),
            Some(OwnerPayerReply::Refused),
            "{change}"
        );
        no_append(&rig);
        assert_eq!(
            Session::stored_position(&rig.runtime.backend(CLASS), &addr(&key), &deployment())
                .await
                .unwrap(),
            now,
            "{change}"
        );
        assert_eq!(std::fs::read(file).ok(), head, "{change}");
        assert_released(&rig.registry, &key);
    }
}

#[tokio::test]
async fn closed_bind_operation_reports_expiry_without_accepting_an_unknown_deadline() {
    let rig = Rig::new("closed-bind-recheck-deadline", Duration::from_secs(600)).await;
    let scope = stamped("owner");
    let class = StorageClass::Ephemeral;
    let key = rig.key("deadline-crossing");
    let control = rig.root.join("test-clock");
    std::fs::write(&control, format!(r#"{{"now_ms":{ENDED_MS}}}"#)).unwrap();
    rig.service.clock.refresh().unwrap();
    seed(&rig, class, &key, &scope, Some(old(false)), None).await;
    let cold = bind(&rig.registry, &key, &scope).await;
    assert_eq!(cold.read(), ClosedOwnerRead::SameOwner);
    rig.runtime.closed_payer_test.take_probes();
    let auth = bind(&rig.registry, &key, &scope).await;
    assert!(matches!(
        auth.stored().unwrap().deadline(),
        RetentionDeadline::At {
            at_ms: DEADLINE_MS,
            released: false
        }
    ));
    assert_eq!(auth.stored().unwrap().retention_clock_believed(), None);
    assert!(!rig
        .runtime
        .closed_payer_test
        .take_probes()
        .contains(&Probe::ProjectionSlot));
    let before = position(&rig, class, &key).await;
    std::fs::write(&control, format!(r#"{{"now_ms":{DEADLINE_MS}}}"#)).unwrap();
    rig.service.clock.refresh().unwrap();
    assert_eq!(
        submit(&rig.registry, auth, &scope, ordinary()).await.err(),
        Some(OwnerPayerReply::Expired {
            expired_at_ms: DEADLINE_MS,
        })
    );
    let probes = rig.runtime.closed_payer_test.take_probes();
    assert!(probes.contains(&Probe::LogEnd));
    assert!(!probes.contains(&Probe::WriteSlot) && !probes.contains(&Probe::EmptyAppend));
    assert_eq!(position(&rig, class, &key).await, before);

    let unknown = rig.key("deadline-unknown");
    seed(
        &rig,
        class,
        &unknown,
        &scope,
        Some(old(false)),
        Some(release(ENDED_MS)),
    )
    .await;
    let mark_path = broca_records::move_fence::left::left_path(&rig.root, &addr(&unknown).0);
    std::fs::create_dir_all(mark_path.parent().unwrap()).unwrap();
    std::fs::write(&mark_path, b"unreadable").unwrap();
    let auth = bind(&rig.registry, &unknown, &scope).await;
    assert!(matches!(
        auth.stored().unwrap().deadline(),
        RetentionDeadline::Unknown
    ));
    std::fs::remove_file(mark_path).unwrap();
    assert!(rig.runtime.check_move(&unknown, true).is_ok());
    let before = position(&rig, class, &unknown).await;
    rig.runtime.closed_payer_test.take_probes();
    assert_eq!(
        submit(&rig.registry, auth, &scope, ordinary()).await.err(),
        Some(OwnerPayerReply::Refused)
    );
    no_append(&rig);
    assert_eq!(position(&rig, class, &unknown).await, before);
}

#[tokio::test]
async fn closed_bind_operation_respects_captured_unbelieved_clock_at_due_time() {
    let rig = Rig::new("closed-bind-unbelieved", Duration::from_secs(600)).await;
    let key = rig.key("unbelieved");
    let scope = stamped("owner");
    let class = StorageClass::Ephemeral;
    seed(&rig, class, &key, &scope, Some(old(false)), None).await;
    std::fs::write(
        rig.ephemeral().join("retention-clock.json"),
        format!(r#"{{"believed_ms":{ENDED_MS}}}"#),
    )
    .unwrap();
    let auth = bind(&rig.registry, &key, &scope).await;
    assert_eq!(
        auth.stored().unwrap().retention_clock_believed(),
        Some(false)
    );
    let at = position(&rig, class, &key).await;
    let ready = submit(&rig.registry, auth, &scope, ordinary())
        .await
        .unwrap();
    publish(&rig.registry, ready, OwnerPayerReply::Matched).await;
    assert_eq!(position(&rig, class, &key).await, at);
}

#[tokio::test]
async fn closed_bind_operation_torn_view_never_becomes_a_cached_complete_proof() {
    let rig = Rig::new("closed-bind-torn-view", Duration::from_secs(600)).await;
    let scope = stamped("owner");
    let key = rig.key("torn");
    seed(&rig, CLASS, &key, &scope, Some(old(false)), None).await;
    let at = position(&rig, CLASS, &key).await;
    let log = CLASS
        .store_root(&rig.root)
        .join("logs")
        .join(addr(&key).0)
        .join(broca_session_store::codec::hex(&at.log.0));
    std::fs::OpenOptions::new()
        .write(true)
        .open(log)
        .unwrap()
        .set_len(at.len - 4)
        .unwrap();
    let before = position(&rig, CLASS, &key).await;
    for kind in [ordinary(), ordinary(), linked("changed")] {
        rig.runtime.closed_payer_test.take_probes();
        let auth = bind(&rig.registry, &key, &scope).await;
        assert_eq!(
            auth.read(),
            ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::RepairDependent)
        );
        assert!(!auth.stored().unwrap().complete_tail());
        let probes = rig.runtime.closed_payer_test.take_probes();
        assert!(
            probes.contains(&Probe::ProjectionSlot)
                && probes.contains(&Probe::AuthorizationFallback)
        );
        assert_eq!(
            submit(&rig.registry, auth, &scope, kind).await.err(),
            Some(OwnerPayerReply::Refused)
        );
        no_append(&rig);
        assert_eq!(position(&rig, CLASS, &key).await, before);
    }
}

#[tokio::test]
async fn closed_bind_operation_absence_and_different_owner_publish_without_observing() {
    let rig = Rig::new("closed-bind-no-observation", Duration::from_secs(600)).await;
    let absent = rig.key("absent");
    let other = rig.key("other-owner");
    let owner = stamped("owner");
    let caller = stamped("other");
    seed(&rig, CLASS, &other, &owner, Some(old(true)), None).await;
    let existing = position(&rig, CLASS, &other).await;
    for (key, read) in [
        (&absent, ClosedOwnerRead::Absent),
        (&other, ClosedOwnerRead::DifferentOwner),
    ] {
        let auth = bind(&rig.registry, key, &caller).await;
        assert_eq!(auth.read(), read);
        let deadline = Instant::now() + EVENT_HANG_GUARD;
        assert_eq!(
            rig.registry
                .prepare_closed_bind_without_observation(
                    auth,
                    deadline,
                    Some(0),
                    CancellationToken::new()
                )
                .err(),
            Some(OwnerPayerReply::NotAccepted)
        );
        let auth = bind(&rig.registry, key, &caller).await;
        rig.runtime.closed_payer_test.take_probes();
        let prepared = rig
            .registry
            .prepare_closed_bind_without_observation(auth, deadline, None, CancellationToken::new())
            .unwrap();
        assert_eq!(prepared.payer_status(), None);
        let (replaced, receipt) = rig.registry.publish_closed_bind(prepared, || 23).unwrap();
        assert_eq!(replaced, 23);
        receipt.wait().await.unwrap();
        assert!(rig.runtime.closed_payer_test.take_probes().is_empty());
    }
    assert_eq!(rig.runtime.class_of(&absent).unwrap(), None);
    assert_eq!(position(&rig, CLASS, &other).await, existing);
}

#[tokio::test]
async fn closed_bind_operation_refuses_gate_and_slotless_lease_contention() {
    let rig = Rig::new("closed-bind-contention", Duration::from_secs(600)).await;
    let scope = stamped("owner");
    let key = rig.key("closed");
    seed(&rig, CLASS, &key, &scope, Some(old(false)), None).await;
    let at = position(&rig, CLASS, &key).await;
    let leased = rig.registry.try_recovery_lease(&key).unwrap();
    let auth = bind(&rig.registry, &key, &scope).await;
    rig.runtime.closed_payer_test.take_probes();
    assert_eq!(
        submit(&rig.registry, auth, &scope, ordinary()).await.err(),
        Some(OwnerPayerReply::NotAccepted)
    );
    assert_eq!(
        rig.runtime.closed_payer_test.take_probes(),
        [
            Probe::OwnedTask,
            Probe::LeftMark,
            Probe::Decision,
            Probe::Gate
        ]
    );
    assert!(!rig.registry.closed_payer_gate_held_for_test(&key));
    drop(leased);

    let first = bind(&rig.registry, &key, &scope).await;
    let second = bind(&rig.registry, &key, &scope).await;
    let confirmation = submit(&rig.registry, first, &scope, ordinary())
        .await
        .unwrap();
    assert_held(&rig.registry, &key);
    rig.runtime.closed_payer_test.take_probes();
    assert_eq!(
        submit(&rig.registry, second, &scope, ordinary())
            .await
            .err(),
        Some(OwnerPayerReply::NotAccepted)
    );
    assert_eq!(
        rig.runtime.closed_payer_test.take_probes(),
        [Probe::OwnedTask, Probe::LeftMark, Probe::Decision]
    );
    publish(&rig.registry, confirmation, OwnerPayerReply::Matched).await;
    assert_released(&rig.registry, &key);
    assert_eq!(position(&rig, CLASS, &key).await, at);
}
