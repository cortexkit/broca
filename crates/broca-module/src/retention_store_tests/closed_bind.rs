use std::sync::atomic::Ordering;

use broca_protocol::{BindPrincipal, BindScope, ScopeKind, SessionScope};
use broca_session_store::backend::SessionBackend;
use broca_session_store::codec::Id128;
use broca_session_store::head::{self, Residence};
use broca_session_store::record::{
    BillingBinding, HarnessFrozen, ImportReceipt, Retention, RetentionEvent,
};
use broca_session_store::session::Position;

use super::*;
use crate::registry::{
    ClosedBindAuthorization, ClosedOwnerPayerSlot, ClosedOwnerPayerTarget, ClosedOwnerRead,
    ClosedOwnerUnavailable, RetentionDeadline,
};

#[path = "closed_bind/creation.rs"]
mod creation;
#[path = "closed_bind/operation.rs"]
mod operation;

pub(super) fn stamped(owner: &str) -> BindScope {
    BindScope {
        scope: SessionScope {
            owner: BindPrincipal::Reserved {
                module_id: owner.into(),
            },
            scope_ref: "fixture-scope".into(),
            scope_epoch: 1,
            flow_id: None,
            sender: None,
            agent_id: None,
            run_id: None,
            agent_id_frozen: false,
        },
        kind: ScopeKind::Worker,
        parent: None,
        parent_state: None,
        owner_authorized: true,
    }
}

fn observe(registry: &LineageRegistry, key: &BindIdentity) -> ClosedOwnerPayerTarget {
    let ClosedOwnerPayerSlot::Closed(target) = registry.capture_closed_owner_payer_target(key)
    else {
        panic!("the fixture has no open actor");
    };
    target
}

pub(super) async fn bind(
    registry: &LineageRegistry,
    key: &BindIdentity,
    stamp: &BindScope,
) -> ClosedBindAuthorization {
    registry
        .bind_adoption_refusal_closed(key, Some(&stamp.scope.owner), stamp, observe(registry, key))
        .await
        .unwrap()
}

fn episode(run: &str, scope: Option<&BindScope>, seconds: Option<u64>, now: u64) -> [Record; 2] {
    let Record::RunStart(mut start) = store_start(run, seconds, now) else {
        unreachable!()
    };
    start.principal = scope.map(|scope| serde_json::to_value(&scope.scope.owner).unwrap());
    start.scope = scope.map(|scope| serde_json::to_value(&scope.scope).unwrap());
    [Record::RunStart(start), store_end(run, now)]
}

async fn position(rig: &Rig, class: StorageClass, key: &BindIdentity) -> Position {
    Session::stored_position(&rig.runtime.backend(class), &addr(key), &deployment())
        .await
        .unwrap()
        .unwrap()
}

async fn no_retention(rig: &Rig) -> LineageRegistry {
    let executor = Arc::new(NoRuns);
    let runtime = StoreRuntime::open(
        &rig.root,
        deployment(),
        executor.clone(),
        Duration::from_secs(600),
    )
    .await
    .unwrap();
    LineageRegistry::new(Arc::new(DefaultOpener::new(
        Arc::new(FileLeaseStore::new(rig.root.join("leases"))),
        executor,
        Arc::new(crate::store_open::StoreSlot::loaded(Arc::new(runtime))),
    )))
}

#[tokio::test]
async fn closed_bind_cold_and_cache_agree_on_exact_payer_and_veto_facts() {
    let rig = Rig::new("closed-bind-facts", Duration::from_secs(600)).await;
    let stamp = stamped("owner");
    let class = StorageClass::Ordinary;
    let billing =
        BillingBinding::initial(true, Some("payer".into()), Some("project".into()), 0).unwrap();
    // An imported chat was used before, so its first payer can only be an ordinary one.
    let ordinary =
        BillingBinding::initial(false, Some("payer".into()), Some("project".into()), 1).unwrap();
    for (name, frozen, imported) in [
        ("plain", false, false),
        ("frozen", true, false),
        ("imported", false, true),
        ("imported-with-payer", false, true),
    ] {
        let paid = name != "imported";
        let key = rig.key(name);
        let mut session = Session::create(
            rig.runtime.backend(class),
            addr(&key),
            triple(&key),
            &deployment(),
            false,
        )
        .await
        .unwrap();
        let (id, incarnation) = (session.head().session_id, session.head().incarnation);
        let mut records = episode("first", Some(&stamp), None, STARTED_MS);
        if imported {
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
                        import_id: "fixture-import".into(),
                        digest: "fixture-digest".into(),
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
            if paid {
                session
                    .append(&[Record::BillingBinding(ordinary.clone())], true)
                    .await
                    .unwrap();
            }
        } else {
            session
                .append(&[Record::BillingBinding(billing.clone())], true)
                .await
                .unwrap();
            session.append(&records, true).await.unwrap();
            session
                .append(&episode("second", Some(&stamp), None, ENDED_MS), true)
                .await
                .unwrap();
            session
                .append(
                    &[Record::BillingBinding(billing.locked_copy().unwrap())],
                    true,
                )
                .await
                .unwrap();
        }
        if frozen {
            session
                .append(
                    &[Record::HarnessFrozen(HarnessFrozen {
                        move_id: "fixture-move".into(),
                        request_key: "freeze".into(),
                    })],
                    true,
                )
                .await
                .unwrap();
        }
        session.close().await.unwrap();
        let at = position(&rig, class, &key).await;
        let before = rig.runtime.log_reads.load(Ordering::Relaxed);
        for cold in [true, false] {
            let result = bind(&rig.registry, &key, &stamp).await;
            assert_eq!(
                result.read(),
                if !paid {
                    ClosedOwnerRead::AwaitingImport
                } else {
                    ClosedOwnerRead::SameOwner
                },
                "{name}"
            );
            assert!(result.refusal().is_none());
            let stored = result.stored().unwrap();
            assert_eq!((stored.class(), stored.position()), (class, at));
            assert_eq!(
                (stored.session_id(), stored.incarnation()),
                (id, incarnation)
            );
            assert_eq!(stored.episodes(), if imported { 1 } else { 2 });
            assert_eq!(stored.frozen(), frozen);
            assert_eq!(stored.awaiting_admission(), imported);
            assert!(!stored.owner_lost());
            assert!(stored.complete_tail());
            assert_eq!(stored.ownership().scope.as_ref(), Some(&stamp.scope));
            assert!(matches!(stored.deadline(), RetentionDeadline::None));
            if !paid {
                assert!(stored.binding().is_none());
            } else if imported {
                assert_eq!(stored.binding(), Some(&ordinary));
            } else {
                assert_eq!(stored.binding(), Some(&billing.locked_copy().unwrap()));
            }
            if cold {
                assert_eq!(rig.runtime.log_reads.load(Ordering::Relaxed), before + 1);
            } else {
                assert_eq!(
                    rig.runtime.log_reads.load(Ordering::Relaxed),
                    before + 1,
                    "cache hit"
                );
            }
        }
        assert_eq!(position(&rig, class, &key).await, at);
        assert_eq!(rig.registry.slot_state(&key), None);
    }
}

fn release(at_ms: u64) -> Record {
    Record::Retention(Retention {
        event: RetentionEvent::Released,
        at_ms,
        policy: None,
    })
}

#[tokio::test]
async fn closed_bind_retains_the_deadline_and_does_not_invent_one() {
    use super::ledger_deadline::kept;
    use cortexkit_role_llm_runner::session_retention::Keep;

    let rig = Rig::new("closed-bind-deadlines", Duration::from_secs(600)).await;
    let stamp = stamped("owner");
    let no_retention = no_retention(&rig).await;
    let now = rig.service.clock.now_ms();
    let recent = episode("first", Some(&stamp), Some(SECONDS), now);
    for (name, class, extra, expected) in [
        (
            "ordinary-seconds",
            StorageClass::Ordinary,
            None,
            RetentionDeadline::None,
        ),
        (
            "ordinary-policy",
            StorageClass::Ordinary,
            Some(kept(Keep::days(1))),
            RetentionDeadline::Unknown,
        ),
        (
            "durable-release",
            StorageClass::Durable,
            Some(release(now)),
            RetentionDeadline::Unknown,
        ),
        (
            "ephemeral-seconds",
            StorageClass::Ephemeral,
            None,
            RetentionDeadline::At {
                at_ms: now + SECONDS * 1000,
                released: false,
            },
        ),
        (
            "ephemeral-kept",
            StorageClass::Ephemeral,
            Some(kept(Keep::forever())),
            RetentionDeadline::None,
        ),
        (
            "ephemeral-frozen",
            StorageClass::Ephemeral,
            Some(Record::HarnessFrozen(HarnessFrozen {
                move_id: "fixture-move".into(),
                request_key: "freeze".into(),
            })),
            RetentionDeadline::None,
        ),
        (
            "ephemeral-release",
            StorageClass::Ephemeral,
            Some(release(now + 30_000)),
            RetentionDeadline::At {
                at_ms: now + 30_000,
                released: true,
            },
        ),
    ] {
        let key = rig.key(name);
        let records: Vec<_> = recent.iter().cloned().chain(extra).collect();
        rig.seed_in(class, &key, &records, false).await;
        for _ in 0..2 {
            let answer = bind(&rig.registry, &key, &stamp).await;
            assert_eq!(answer.read(), ClosedOwnerRead::SameOwner, "{name}");
            let stored = answer.stored().unwrap();
            assert!(stored.deadline() == expected, "{name}");
            assert_eq!(
                stored.retention_clock_believed(),
                None,
                "no due time judged for {name}"
            );
        }
        let answer = bind(&no_retention, &key, &stamp).await;
        assert!(
            matches!(answer.stored().unwrap().deadline(), RetentionDeadline::None),
            "{name}"
        );
    }

    let key = rig.key("no-retention-seconds");
    rig.seed(&key, &episode("first", Some(&stamp), None, now), false)
        .await;
    let answer = bind(&rig.registry, &key, &stamp).await;
    assert!(matches!(
        answer.stored().unwrap().deadline(),
        RetentionDeadline::None
    ));

    let key = rig.key("busy");
    let [start, _] = recent;
    rig.seed(&key, &[start, kept(Keep::days(1))], false).await;
    let answer = bind(&rig.registry, &key, &stamp).await;
    assert!(matches!(
        answer.stored().unwrap().deadline(),
        RetentionDeadline::None
    ));

    // The projected deadline is due. Only its full-view recheck consults the left mark;
    // an unreadable mark there is not proof that the chat has no deadline.
    let key = rig.key("left-mark-unreadable");
    let when = now - 60_000;
    let mut records = episode("first", Some(&stamp), None, when).to_vec();
    records.push(release(when));
    rig.seed(&key, &records, false).await;
    let mark = broca_records::move_fence::left::left_path(&rig.root, &addr(&key).0);
    std::fs::create_dir_all(mark.parent().unwrap()).unwrap();
    std::fs::write(&mark, b"unreadable").unwrap();
    let answer = bind(&rig.registry, &key, &stamp).await;
    assert_eq!(answer.read(), ClosedOwnerRead::SameOwner);
    assert!(matches!(
        answer.stored().unwrap().deadline(),
        RetentionDeadline::Unknown
    ));
    std::fs::remove_file(mark).unwrap();
    assert!(rig.runtime.check_move(&key, true).is_ok());
}

#[tokio::test]
async fn closed_bind_retains_the_clock_judgment_only_when_expiry_made_one() {
    let rig = Rig::new("closed-bind-clock-judgment", Duration::from_secs(600)).await;
    let key = rig.key("due-by-unbelieved-clock");
    let stamp = stamped("owner");
    rig.seed(
        &key,
        &episode("first", Some(&stamp), Some(SECONDS), ENDED_MS),
        false,
    )
    .await;
    let clock = rig.ephemeral().join("retention-clock.json");
    std::fs::write(&clock, format!(r#"{{"believed_ms":{ENDED_MS}}}"#)).unwrap();
    let at = position(&rig, StorageClass::Ephemeral, &key).await;
    let answer = bind(&rig.registry, &key, &stamp).await;
    assert_eq!(answer.read(), ClosedOwnerRead::SameOwner);
    let stored = answer.stored().unwrap();
    assert_eq!(stored.position(), at);
    assert!(matches!(
        stored.deadline(),
        RetentionDeadline::At {
            at_ms: DEADLINE_MS,
            released: false
        }
    ));
    assert_eq!(stored.retention_clock_believed(), Some(false));

    std::fs::write(
        clock,
        format!(r#"{{"believed_ms":{}}}"#, rig.service.clock.now_ms()),
    )
    .unwrap();
    assert_eq!(
        bind(&rig.registry, &key, &stamp).await.read(),
        ClosedOwnerRead::Expired
    );
    assert_eq!(
        position(&rig, StorageClass::Ephemeral, &key).await,
        at,
        "the authorization read does not delete the due chat"
    );
}

fn head_file(rig: &Rig, class: StorageClass, key: &BindIdentity) -> PathBuf {
    broca_records::session_storage::session_storage_head(&rig.root, class, &addr(key).0)
}

async fn alter_head(
    rig: &Rig,
    class: StorageClass,
    key: &BindIdentity,
    edit: impl FnOnce(&mut head::Head),
) {
    let backend = rig.runtime.backend(class);
    let (bytes, version) = backend.read_head(&addr(key)).await.unwrap().unwrap();
    let (mut head, cipher) = head::open(&bytes, &deployment()).unwrap();
    edit(&mut head);
    backend
        .write_head(
            &addr(key),
            &head::seal(&head, &cipher),
            Some(version),
            version + 1,
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn closed_bind_requires_positive_absence_and_preserves_ordinary_refusals() {
    use broca_records::move_fence::{atomic_json, Moved, Tombstone};
    use broca_session_store::expired::{self, Marker};
    use broca_session_store::keys::Cipher;

    let rig = Rig::new("closed-bind-absence", Duration::from_secs(600)).await;
    let stamp = stamped("owner");
    let class = StorageClass::Ordinary;
    let key = rig.key("never-created");
    assert_eq!(
        bind(&rig.registry, &key, &stamp).await.read(),
        ClosedOwnerRead::Absent
    );
    let creating = rig.key("creating");
    rig.seed_in(class, &creating, &[], false).await;
    alter_head(&rig, class, &creating, |head| {
        head.residence = Residence::Creating(head.open_log.take().unwrap().change);
    })
    .await;
    assert_eq!(
        bind(&rig.registry, &creating, &stamp).await.read(),
        ClosedOwnerRead::Absent
    );

    let damaged = rig.key("no-open-log");
    rig.seed_in(class, &damaged, &[], false).await;
    alter_head(&rig, class, &damaged, |head| head.open_log = None).await;
    assert_eq!(
        bind(&rig.registry, &damaged, &stamp).await.read(),
        ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::Inconclusive)
    );

    let elsewhere = Tombstone::Moved(Moved {
        cut_id: "cut".into(),
        holder: "remote".into(),
        lineage_id: "lineage".into(),
        holder_box: None,
    });
    let now = rig.service.clock.now_ms();
    for (name, policy_deleted) in [("expired", None), ("policy-deleted", Some(true))] {
        let key = rig.key(name);
        expired::write(
            &rig.ephemeral(),
            &addr(&key),
            &Id128([5; 16]),
            Marker {
                format: 1,
                triple: triple(&key),
                expired_at_ms: now - 1,
                deleted_at_ms: None,
                seq: 1,
                next_tag: 1,
                next_notice_seq: 1,
                runs: vec![],
                history_version: None,
                policy_deleted,
            },
            Cipher::None,
            &deployment(),
        )
        .unwrap();
        assert!(rig
            .registry
            .bind_adoption_refusal_with_owner(&key, Some(&stamp.scope.owner), &stamp)
            .await
            .is_ok());
        assert_eq!(
            bind(&rig.registry, &key, &stamp).await.read(),
            if policy_deleted == Some(true) {
                ClosedOwnerRead::PolicyDeleted
            } else {
                ClosedOwnerRead::Expired
            }
        );
        // A chat of this name lives on another computer now, whatever ended here.
        atomic_json(&rig.root, &rig.runtime.moved_file(&key), &elsewhere).unwrap();
        assert_eq!(
            bind(&rig.registry, &key, &stamp).await.read(),
            ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::Inconclusive)
        );
    }

    let moved = rig.key("moved");
    atomic_json(&rig.root, &rig.runtime.moved_file(&moved), &elsewhere).unwrap();
    let without_retention = no_retention(&rig).await;
    for registry in [&rig.registry, &without_retention] {
        assert!(registry
            .bind_adoption_refusal_with_owner(&moved, Some(&stamp.scope.owner), &stamp)
            .await
            .is_ok());
        assert_eq!(
            bind(registry, &moved, &stamp).await.read(),
            ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::Inconclusive)
        );
    }

    let due = rig.key("due-in-place");
    let mut records = episode("first", Some(&stamp), None, now - 10_000).to_vec();
    records.push(release(now - 10_000));
    rig.seed(&due, &records, false).await;
    assert!(rig
        .registry
        .bind_adoption_refusal_with_owner(&due, Some(&stamp.scope.owner), &stamp)
        .await
        .is_err());
    assert_eq!(
        bind(&rig.registry, &due, &stamp).await.read(),
        ClosedOwnerRead::PolicyDeleted
    );
    assert!(rig.holds(&due));
}

#[tokio::test]
async fn closed_bind_never_promotes_a_swallowed_lookup_error_to_absence() {
    use crate::store_open::next_head_probe_for_test;

    let rig = Rig::new("closed-bind-lookup-errors", Duration::from_secs(600)).await;
    let stamp = stamped("owner");
    let without_retention = no_retention(&rig).await;
    let key = rig.key("unreadable-during-selection");
    let head = head_file(&rig, StorageClass::Ordinary, &key);
    for candidate in [false, true] {
        next_head_probe_for_test(head.clone(), || {
            Err(std::io::ErrorKind::PermissionDenied.into())
        });
        let error = if candidate {
            without_retention
                .bind_adoption_refusal_closed(
                    &key,
                    Some(&stamp.scope.owner),
                    &stamp,
                    observe(&without_retention, &key),
                )
                .await
                .err()
                .unwrap()
        } else {
            without_retention
                .bind_adoption_refusal_with_owner(&key, Some(&stamp.scope.owner), &stamp)
                .await
                .unwrap_err()
        };
        assert!(error.to_string().contains("could not locate this session"));
    }
    next_head_probe_for_test(head, || Err(std::io::ErrorKind::PermissionDenied.into()));
    assert_eq!(
        bind(&rig.registry, &key, &stamp).await.read(),
        ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::Inconclusive)
    );

    // The marker fails before store selection, which then finds a committed chat and reads it
    // successfully. A clean authorization answer can't erase the pre-check error.
    let key = rig.key("transient-marker");
    rig.seed_in(
        StorageClass::Ordinary,
        &key,
        &episode("first", Some(&stamp), None, STARTED_MS),
        false,
    )
    .await;
    let folder = rig.ephemeral().join("expired").join(addr(&key).0);
    std::fs::create_dir_all(folder.parent().unwrap()).unwrap();
    std::fs::write(&folder, b"not a marker directory").unwrap();
    let head = head_file(&rig, StorageClass::Ordinary, &key);
    next_head_probe_for_test(head, move || {
        std::fs::remove_file(folder).unwrap();
        Ok(true)
    });
    assert_eq!(
        bind(&rig.registry, &key, &stamp).await.read(),
        ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::Inconclusive)
    );
    assert_eq!(
        bind(&rig.registry, &key, &stamp).await.read(),
        ClosedOwnerRead::SameOwner
    );

    let key = rig.key("permanently-unreadable-marker");
    let folder = rig.ephemeral().join("expired").join(addr(&key).0);
    std::fs::write(folder, b"not a marker directory").unwrap();
    assert_eq!(
        bind(&rig.registry, &key, &stamp).await.read(),
        ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::Inconclusive)
    );
}

#[tokio::test]
async fn closed_bind_refuses_a_reappearing_head_replacement_and_raw_alias() {
    use crate::store_open::next_head_probe_for_test;

    let rig = Rig::new("closed-bind-replacement", Duration::from_secs(600)).await;
    let stamp = stamped("owner");
    let no_retention = no_retention(&rig).await;
    let key = rig.key("reappearing-head");
    let recent = rig.service.clock.now_ms();
    let records = episode("first", Some(&stamp), Some(SECONDS), recent);
    rig.seed_in(StorageClass::Ordinary, &key, &records, false)
        .await;
    let head = head_file(&rig, StorageClass::Ordinary, &key);
    let removed = head.with_file_name("held-for-test");
    std::fs::rename(&head, &removed).unwrap();
    next_head_probe_for_test(head.clone(), move || {
        std::fs::rename(&removed, &head).unwrap();
        Ok(false)
    });
    assert_eq!(
        bind(&no_retention, &key, &stamp).await.read(),
        ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::Raced)
    );

    let alias = BindIdentity::new(key.project_root.join("."), &key.harness, &key.session);
    assert_eq!(key, alias);
    assert_ne!(addr(&key), addr(&alias));
    let wrong = no_retention
        .bind_adoption_refusal_closed(
            &key,
            Some(&stamp.scope.owner),
            &stamp,
            observe(&no_retention, &alias),
        )
        .await
        .unwrap();
    assert_eq!(
        wrong.read(),
        ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::Raced)
    );

    let class = StorageClass::Ephemeral;
    let key = rig.key("replaced");
    rig.seed(&key, &records, false).await;
    let old_id = rig
        .runtime
        .stored_head_at(&addr(&key))
        .unwrap()
        .unwrap()
        .session_id;
    let staged_root = rig.root.join("replacement-fixture");
    let staged = LocalBackend::new(&staged_root);
    let mut writer = Session::create(staged, addr(&key), triple(&key), &deployment(), false)
        .await
        .unwrap();
    writer.append(&records, true).await.unwrap();
    let (log, _) = writer.open_log();
    writer.close().await.unwrap();
    let log_file = PathBuf::from("logs")
        .join(addr(&key).0)
        .join(broca_session_store::codec::hex(&log.0));
    std::fs::copy(
        staged_root.join(&log_file),
        class.store_root(&rig.root).join(log_file),
    )
    .unwrap();
    let replacement = staged_root.join("heads").join(addr(&key).0).join("head");
    let head = head_file(&rig, class, &key);
    next_head_probe_for_test(head.clone(), move || {
        next_head_probe_for_test(head.clone(), move || {
            std::fs::copy(replacement, &head).unwrap();
            Ok(true)
        });
        Ok(true)
    });
    let result = bind(&rig.registry, &key, &stamp).await;
    assert_eq!(
        result.read(),
        ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::Raced)
    );
    assert_ne!(
        rig.runtime
            .stored_head_at(&addr(&key))
            .unwrap()
            .unwrap()
            .session_id,
        old_id
    );
}

#[tokio::test]
async fn closed_bind_witness_refuses_absence_and_different_owner_after_a_failed_open() {
    let rig = Rig::new("closed-bind-slot-race", Duration::from_secs(600)).await;
    let stamp = stamped("owner");
    let other = stamped("other");
    for (name, existing) in [("absent", false), ("different", true)] {
        let key = rig.key(name);
        if existing {
            rig.seed_in(
                StorageClass::Ordinary,
                &key,
                &episode("first", Some(&other), None, STARTED_MS),
                false,
            )
            .await;
        }
        let target = observe(&rig.registry, &key);
        let lease = rig.service.lease(&key).unwrap();
        assert!(
            rig.registry.actor_for(&key).await.is_err(),
            "the open must fail while the lease is held"
        );
        drop(lease);
        assert_eq!(rig.registry.slot_state(&key), None);
        let result = rig
            .registry
            .bind_adoption_refusal_closed(&key, Some(&stamp.scope.owner), &stamp, target)
            .await
            .unwrap();
        assert_eq!(
            result.read(),
            ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::Raced)
        );
        assert_eq!(
            bind(&rig.registry, &key, &stamp).await.read(),
            if existing {
                ClosedOwnerRead::DifferentOwner
            } else {
                ClosedOwnerRead::Absent
            }
        );
    }
}

#[tokio::test]
async fn closed_bind_refuses_a_read_repinned_after_moved() {
    use crate::closed_view_load::{self, CAPACITY_TEST, MAX_BUILDS};

    let _capacity_test = CAPACITY_TEST.lock().await;
    let rig = Rig::new("closed-bind-repin", Duration::from_secs(600)).await;
    let key = rig.key("repinned");
    let class = StorageClass::Ordinary;
    let stamp = stamped("owner");
    rig.seed_in(
        class,
        &key,
        &episode("first", Some(&stamp), None, STARTED_MS),
        false,
    )
    .await;
    let at = position(&rig, class, &key).await;
    let mut slots = Vec::new();
    for _ in 0..MAX_BUILDS {
        slots.push(closed_view_load::acquire("fixture", "test").await);
    }
    let (registry, read_key, presented) = (rig.registry.clone(), key.clone(), stamp.clone());
    let asking = tokio::spawn(async move { bind(&registry, &read_key, &presented).await });
    broca_test_support::wait_until(
        "the authorization projection is waiting for its load slot",
        || async {
            if closed_view_load::counts().waiting == 0 {
                Err("no read is waiting".into())
            } else {
                Ok(())
            }
        },
    )
    .await;
    // Both the projection and view at the original version now meet Moved. The ordinary
    // view retries at the newer head, where ownership is still readable.
    alter_head(&rig, class, &key, |_| {}).await;
    drop(slots);
    assert_eq!(
        asking.await.unwrap().read(),
        ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::Raced)
    );
    let retry = bind(&rig.registry, &key, &stamp).await;
    assert_eq!(retry.read(), ClosedOwnerRead::SameOwner);
    assert_ne!(retry.stored().unwrap().position().version, at.version);
}

#[tokio::test]
async fn closed_bind_full_view_keeps_owner_rows_but_cannot_confirm_a_torn_tail() {
    let rig = Rig::new("closed-bind-view", Duration::from_secs(600)).await;
    let without_retention = no_retention(&rig).await;
    let owner = stamped("owner");
    let other = stamped("different");
    for (name, stamp, torn) in [
        ("ordinary-torn", Some(&owner), true),
        ("unscoped-torn", None, true),
        ("clean-view", Some(&owner), false),
        ("unscoped-view", None, false),
    ] {
        let key = rig.key(name);
        let class = StorageClass::Ephemeral;
        let bad_policy = Record::Retention(Retention {
            event: RetentionEvent::Set,
            at_ms: STARTED_MS,
            policy: Some(serde_json::json!({"keep": 7})),
        });
        let mut records = vec![bad_policy];
        if stamp.is_some() {
            let binding = BillingBinding::initial(false, Some("ordinary".into()), None, 0).unwrap();
            records.extend([
                Record::BillingBinding(binding.clone()),
                Record::BillingBinding(binding.locked_copy().unwrap()),
            ]);
        }
        records.extend(episode("first", stamp, None, STARTED_MS));
        rig.seed(&key, &records, false).await;
        if torn {
            let at = position(&rig, class, &key).await;
            let log = class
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
        }
        let at = position(&rig, class, &key).await;
        for _ in 0..2 {
            let answer = bind(&rig.registry, &key, &owner).await;
            assert_eq!(
                answer.read(),
                if torn {
                    ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::RepairDependent)
                } else if stamp.is_some() {
                    ClosedOwnerRead::SameOwner
                } else {
                    // Its policy can't be read, so it may be about to go. A route to a chat
                    // without an owner needs that answer first.
                    ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::Inconclusive)
                }
            );
            let stored = answer.stored().unwrap();
            assert_eq!(stored.complete_tail(), !torn);
            assert!(matches!(stored.deadline(), RetentionDeadline::Unknown));
            assert_eq!(stored.position(), at);
            if stamp.is_some() {
                assert!(stored.binding().unwrap().changed());
                assert_eq!(
                    bind(&rig.registry, &key, &other).await.read(),
                    if torn {
                        ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::RepairDependent)
                    } else {
                        ClosedOwnerRead::DifferentOwner
                    }
                );
            }
            assert_eq!(position(&rig, class, &key).await, at);
        }
        if !torn {
            let answer = bind(&without_retention, &key, &owner).await;
            let stored = answer.stored().unwrap();
            assert!(stored.complete_tail());
            assert!(matches!(stored.deadline(), RetentionDeadline::None));
            if stamp.is_some() {
                assert_eq!(answer.read(), ClosedOwnerRead::SameOwner);
                assert!(stored.binding().unwrap().changed());
            } else {
                assert_eq!(answer.read(), ClosedOwnerRead::NoScope);
            }
        }
    }
}

/// The source of a finished switch waits for its move. Nothing may open it, not even to repair it,
/// and without an owner it gives nobody a route.
#[tokio::test]
async fn closed_bind_neither_repairs_a_frozen_chat_nor_calls_it_free() {
    use super::ledger_deadline::kept;
    use cortexkit_role_llm_runner::session_retention::Keep;

    let rig = Rig::new("closed-bind-frozen", Duration::from_secs(600)).await;
    let class = StorageClass::Ordinary;
    let owner = stamped("owner");
    for (name, stamp, torn, expected) in [
        ("torn", Some(&owner), true, ClosedOwnerRead::SameOwner),
        (
            "unowned",
            None,
            false,
            ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::Inconclusive),
        ),
    ] {
        let key = rig.key(name);
        let mut session = Session::create(
            rig.runtime.backend(class),
            addr(&key),
            triple(&key),
            &deployment(),
            false,
        )
        .await
        .unwrap();
        let mut records = episode("first", stamp, None, STARTED_MS).to_vec();
        records.push(Record::HarnessFrozen(HarnessFrozen {
            move_id: "fixture-move".into(),
            request_key: "freeze".into(),
        }));
        session.append(&records, true).await.unwrap();
        if torn {
            session
                .append(&[kept(Keep::forever())], false)
                .await
                .unwrap();
        }
        let log = session.open_log().0;
        session.close().await.unwrap();
        if torn {
            let path = class
                .store_root(&rig.root)
                .join("logs")
                .join(addr(&key).0)
                .join(broca_session_store::codec::hex(&log.0));
            let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
            file.set_len(file.metadata().unwrap().len() - 4).unwrap();
        }
        let at = position(&rig, class, &key).await;
        let answer = bind(&rig.registry, &key, &owner).await;
        assert_eq!(answer.read(), expected, "{name}");
        let stored = answer.stored().unwrap();
        assert!(stored.frozen(), "{name}");
        assert_eq!(stored.complete_tail(), !torn, "{name}");
        assert_eq!(position(&rig, class, &key).await, at, "{name}");
    }
}

#[tokio::test]
async fn closed_bind_reports_no_scope_without_ignoring_the_reservation() {
    let rig = Rig::new("closed-bind-reservation", Duration::from_secs(600)).await;
    let key = rig.key("unscoped-history");
    let owner = stamped("owner");
    let other = stamped("different");
    std::fs::create_dir_all(&key.project_root).unwrap();
    let db = rig.root.join("reservations.db");
    let inventory = Arc::new(broca_store::SqliteStore::open(&db).unwrap());
    broca_store::session_refs::migrate(
        &db,
        &broca_store::session_refs::StoredSessions::new(&rig.root),
    )
    .unwrap();
    inventory
        .resolve_session_address(
            &key,
            Some(&key.project_root),
            Some(&broca_store::session_address::ScopeReservation {
                owner: owner.scope.owner.clone(),
                scope_ref: owner.scope.scope_ref.clone(),
            }),
        )
        .unwrap();
    rig.registry.set_session_address_inventory(inventory);
    rig.seed_in(StorageClass::Ordinary, &key, &[], false).await;
    let answer = bind(&rig.registry, &key, &owner).await;
    assert_eq!(answer.read(), ClosedOwnerRead::NoScope);
    assert!(answer.refusal().is_none());
    assert!(answer.stored().unwrap().ownership().scope.is_none());

    // A move under way fences the address without changing the stored chat.
    let fence = rig.runtime.moved_file(&key).with_extension("moving");
    let freeze = broca_records::move_fence::Freeze {
        cut_id: "cut".into(),
        end_offset: 0,
        lineage_id: "lineage".into(),
        store_head_version: None,
    };
    std::fs::create_dir_all(fence.parent().unwrap()).unwrap();
    broca_records::move_fence::atomic_json(&rig.root, &fence, &freeze).unwrap();
    assert_eq!(
        bind(&rig.registry, &key, &owner).await.read(),
        ClosedOwnerRead::Unavailable(ClosedOwnerUnavailable::Inconclusive)
    );
    std::fs::remove_file(&fence).unwrap();
    assert_eq!(
        bind(&rig.registry, &key, &owner).await.read(),
        ClosedOwnerRead::NoScope
    );

    let ordinary = rig
        .registry
        .bind_adoption_refusal_with_owner(&key, Some(&other.scope.owner), &other)
        .await
        .unwrap_err();
    let closed = rig
        .registry
        .bind_adoption_refusal_closed(
            &key,
            Some(&other.scope.owner),
            &other,
            observe(&rig.registry, &key),
        )
        .await
        .err()
        .unwrap();
    assert!(matches!(
        ordinary,
        crate::serve::ServeError::ScopeRefused(_)
    ));
    assert_eq!(ordinary.to_string(), closed.to_string());
}
