use super::*;
use crate::serve::SendRequest;
use crate::store_status::outgoing::tests::verified_named_batch;
use broca_session_store::backend::SessionBackend;
use broca_session_store::head::{self, Residence};
use broca_session_store::OpeningAgentId;

const ALIASES: [&str; 2] = ["send.status", "session.send_status"];

fn name(value: &str) -> OpeningAgentId {
    OpeningAgentId::new(value).unwrap()
}

fn at(m: &Module, session: &str) -> BindIdentity {
    BindIdentity::new(&m.key.project_root, &m.key.harness, session)
}

fn send(
    key: &BindIdentity,
    id: Option<&str>,
    opening_name: Option<&OpeningAgentId>,
) -> SendRequest {
    let mut request = request("hello");
    request.scope = SendScope::Internal;
    request.principal = Some(principal("prefrontal-core"));
    SendRequest {
        list_wait: Default::default(),
        opening_agent_id: opening_name.cloned(),
        session_class: None,
        retention: None,
        conversation_key: None,
        session: key.clone(),
        run_id: None,
        send_id: id.map(str::to_owned),
        title: None,
        request: Box::new(request),
        skip_materialization: false,
        kind: RunKind::FreshOrResume,
        delivery: broca_protocol::Delivery::Queue,
        stop_sequences_named: false,
        plan: None,
        order: None,
    }
}

async fn create(m: &Module, opening_name: Option<OpeningAgentId>) {
    Session::create_with_opening_agent_id(
        m.backend(),
        m.addr(),
        m.triple(),
        &deployment_key(),
        false,
        opening_name,
    )
    .await
    .unwrap()
    .close()
    .await
    .unwrap();
}

#[tokio::test]
async fn replaced_names_stay_request_local_on_the_same_open_actor() {
    let m = module(Vec::new()).await;
    let stored = name("agent_stored");
    let incoming = name("agent_incoming");
    let owner = principal("prefrontal-core");
    create(&m, Some(stored.clone())).await;
    let (registry, store) = reader(
        &m,
        Snapshot::new([
            verified_named_batch(
                &triple(&at(&m, "old-stored")),
                &stored,
                &[("stored", owner.clone())],
            )
            .await,
            verified_named_batch(
                &triple(&at(&m, "old-incoming")),
                &incoming,
                &[("incoming", owner.clone())],
            )
            .await,
            verified_batch(&m.triple(), &[("legacy", "prefrontal-core")]).await,
        ]),
    )
    .await;
    let actor = registry.actor_for(&m.key).await.unwrap();
    for op in ALIASES {
        // A stored name survives an unstamped read. A different incoming name cannot veto it.
        for (id, name) in [
            ("stored", None),
            ("stored", Some(&incoming)),
            ("legacy", Some(&incoming)),
        ] {
            assert!(matches!(
                named_status(&registry, &m.key, op, id, Some(&owner), name).await,
                Err(ServeError::ReplacedChatOutcomeUnknown)
            ));
        }
        for (name, hit) in [
            (Some(&incoming), true),
            (None, false),
            (Some(&incoming), true),
        ] {
            let reply = named_status(&registry, &m.key, op, "incoming", Some(&owner), name).await;
            assert!(
                if hit {
                    matches!(reply, Err(ServeError::ReplacedChatOutcomeUnknown))
                } else {
                    matches!(reply, Err(ServeError::UnknownSend))
                },
                "{reply:?}"
            );
        }
    }
    let before = store
        .current_view(&m.key)
        .await
        .unwrap()
        .unwrap()
        .position();
    let answer = Box::pin(registry.send(send(&m.key, Some("incoming"), Some(&incoming)))).await;
    assert!(
        matches!(answer, Err(ServeError::ReplacedChatOutcomeUnknown)),
        "{answer:?}"
    );
    assert_eq!(
        store
            .current_view(&m.key)
            .await
            .unwrap()
            .unwrap()
            .position(),
        before
    );
    assert_eq!(registry.slot_state(&m.key), Some("open"));
    drop(actor);
    assert!(registry.stop_and_seal().await);
}

#[tokio::test]
async fn replaced_names_absent_status_only_matches_the_attributable_original_sender() {
    let m = module(Vec::new()).await;
    let incoming = name("agent_absent");
    let owner = principal("prefrontal-core");
    let successor = principal("successor");
    let unknown = BindPrincipal::Unknown(serde_json::json!({"kind": "future"}));
    let (registry, store) = reader(
        &m,
        Snapshot::new([
            verified_named_batch(
                &m.triple(),
                &name("agent_named_reference"),
                &[("named-ref", owner.clone())],
            )
            .await,
            verified_batch(&m.triple(), &[("legacy-ref", "prefrontal-core")]).await,
            verified_named_batch(
                &triple(&at(&m, "old-name")),
                &incoming,
                &[
                    ("named", owner.clone()),
                    ("direct", BindPrincipal::Direct),
                    ("unverified", BindPrincipal::Unverified),
                ],
            )
            .await,
        ]),
    )
    .await;
    for op in ALIASES {
        for (id, stamp, who) in [
            ("named-ref", None, &owner),
            ("legacy-ref", None, &owner),
            ("named", Some(&incoming), &owner),
            ("direct", Some(&incoming), &BindPrincipal::Direct),
        ] {
            let reply = named_status(&registry, &m.key, op, id, Some(who), stamp).await;
            assert!(
                matches!(reply, Err(ServeError::ReplacedChatOutcomeUnknown)),
                "{reply:?}"
            );
        }
        for (id, who) in [
            ("named", None),
            ("named", Some(&unknown)),
            ("named", Some(&successor)),
            ("unverified", Some(&BindPrincipal::Unverified)),
            ("unseen", Some(&owner)),
        ] {
            let reply = named_status(&registry, &m.key, op, id, who, Some(&incoming)).await;
            assert!(matches!(reply, Err(ServeError::UnknownSend)), "{reply:?}");
        }
        let reply = named_status(
            &m.registry,
            &m.key,
            op,
            "named",
            Some(&owner),
            Some(&incoming),
        )
        .await;
        assert!(matches!(reply, Err(ServeError::UnknownSend)), "{reply:?}");
    }
    assert!(!store.holds(&m.key).unwrap());
}

async fn change_head(m: &Module, mutate: impl FnOnce(&mut head::Head)) {
    let backend = m.backend();
    let (bytes, version) = backend.read_head(&m.addr()).await.unwrap().unwrap();
    let (mut head, key) = head::open(&bytes, &deployment_key()).unwrap();
    mutate(&mut head);
    backend
        .write_head(
            &m.addr(),
            &head::seal(&head, &key),
            Some(version),
            version + 1,
        )
        .await
        .unwrap();
}

async fn create_draft(m: &Module) {
    create(m, None).await;
    change_head(m, |head| {
        head.residence = Residence::Creating(broca_session_store::codec::Id128([23; 16]));
        head.open_log = None;
        head.next_seq = 1;
        head.ledger_dir = None;
        head.transcript_dir = None;
        head.pending.clear();
        head.id_index = None;
    })
    .await;
}

#[tokio::test]
async fn replaced_names_absent_status_keeps_move_archive_and_retention_answers() {
    use broca_records::{
        move_fence::{Archived, Freeze, Moved},
        session_storage::StorageClass,
    };
    use broca_session_store::expired::{self, Marker};

    for no_view in [false, true] {
        let m = module(Vec::new()).await;
        let owner = principal("prefrontal-core");
        if no_view {
            create_draft(&m).await;
            assert!(m.runtime().current_view(&m.key).await.unwrap().is_none());
        }
        let (guarded, store) = reader(
            &m,
            Snapshot::new([verified_batch(&m.triple(), &[("displaced", "prefrontal-core")]).await]),
        )
        .await;
        assert_eq!(store.holds(&m.key).unwrap(), no_view);
        let fence = store.moved_file(&m.key);
        std::fs::create_dir_all(fence.parent().unwrap()).unwrap();
        let moving = fence.with_extension("moving");
        let cases = [
            (
                &moving,
                serde_json::to_vec(&Freeze {
                    cut_id: "synthetic-move".into(),
                    end_offset: 1,
                    lineage_id: "synthetic".into(),
                    store_head_version: None,
                })
                .unwrap(),
            ),
            (
                &fence,
                serde_json::to_vec(&Moved {
                    cut_id: "synthetic-move".into(),
                    holder: "synthetic-holder".into(),
                    lineage_id: "synthetic".into(),
                    holder_box: None,
                })
                .unwrap(),
            ),
            (
                &fence,
                serde_json::to_vec(&Archived {
                    cut_id: "synthetic-archive".into(),
                    archive: "synthetic-archive".into(),
                    lineage_id: "synthetic".into(),
                })
                .unwrap(),
            ),
        ];
        for (path, bytes) in cases {
            std::fs::write(path, bytes).unwrap();
            for op in ALIASES {
                let baseline = status(&m.registry, &m.key, op, "displaced", Some(&owner)).await;
                let actual = status(&guarded, &m.key, op, "displaced", Some(&owner)).await;
                assert!(baseline.is_err(), "{baseline:?}");
                assert_eq!(
                    format!("{actual:?}"),
                    format!("{baseline:?}"),
                    "{op}, {path:?}"
                );
            }
            std::fs::remove_file(path).unwrap();
        }
        if !no_view {
            let ephemeral = StorageClass::Ephemeral.store_root(&m.dir);
            expired::write(
                &ephemeral,
                &m.addr(),
                &broca_session_store::codec::Id128([37; 16]),
                Marker {
                    deleted_at_ms: None,
                    format: 1,
                    triple: m.triple(),
                    expired_at_ms: 123,
                    seq: 1,
                    next_tag: 1,
                    next_notice_seq: 1,
                    runs: Vec::new(),
                    history_version: None,
                    policy_deleted: Some(true),
                },
                deployment_key().new_sessions(),
                &deployment_key(),
            )
            .unwrap();
            for op in ALIASES {
                let baseline = status(&m.registry, &m.key, op, "displaced", Some(&owner)).await;
                let actual = status(&guarded, &m.key, op, "displaced", Some(&owner)).await;
                assert!(baseline.is_err(), "{baseline:?}");
                assert_eq!(
                    format!("{actual:?}"),
                    format!("{baseline:?}"),
                    "{op}, policy-deleted"
                );
            }
        }
        assert_eq!(store.outgoing_receipt_counts(), (0, 0));
    }
}

#[tokio::test]
async fn replaced_names_refuse_a_lost_opening_only_after_live_and_definite_hits() {
    let m = module(vec![text_step("a1", "done")]).await;
    first_send(&m, None, false).await;
    let owner = principal("prefrontal-core");
    let lost = name("agent_lost");
    let feature = broca_records::floor::OPENING_AGENT_ID_FEATURE;
    m.backend().require_features(&[feature]).unwrap();
    let build = |reference: bool| {
        let m = &m;
        let owner = owner.clone();
        let lost = lost.clone();
        async move {
            let mut batches = vec![
                verified_named_batch(
                    &triple(&at(m, "erased-name")),
                    &lost,
                    &[("lost", owner.clone()), ("live", owner)],
                )
                .await,
            ];
            if reference {
                batches.push(verified_batch(&m.triple(), &[("certain", "prefrontal-core")]).await);
            }
            reader(m, Snapshot::new(batches)).await
        }
    };
    let (legacy_registry, _) = build(false).await;
    let legacy_reply = status(&legacy_registry, &m.key, ALIASES[0], "lost", Some(&owner)).await;
    assert!(
        matches!(legacy_reply, Err(ServeError::UnknownSend)),
        "{legacy_reply:?}"
    );
    drop(legacy_registry);

    change_head(&m, |head| head.features.push(feature.into())).await;
    for reference in [false, true] {
        let (registry, store) = build(reference).await;
        for op in ALIASES {
            let live = named_status(&registry, &m.key, op, "live", Some(&owner), Some(&lost))
                .await
                .unwrap();
            assert_eq!(serde_json::to_value(live).unwrap()["run_id"], "r1");
            let damaged = status(&registry, &m.key, op, "lost", Some(&owner)).await;
            assert!(
                matches!(
                    damaged,
                    Err(ServeError::Open(
                        _,
                        Some(broca_protocol::ErrorClass::Permanent)
                    ))
                ),
                "{damaged:?}"
            );
            assert!(matches!(
                named_status(&registry, &m.key, op, "lost", Some(&owner), Some(&lost)).await,
                Err(ServeError::ReplacedChatOutcomeUnknown)
            ));
            if reference {
                assert!(matches!(
                    status(&registry, &m.key, op, "certain", Some(&owner)).await,
                    Err(ServeError::ReplacedChatOutcomeUnknown)
                ));
            }
        }
        let before = store.outgoing_receipt_counts();
        assert!(matches!(
            registry
                .read_send_status(&m.key, "certain", Some(&owner), false)
                .await,
            Err(ServeError::UnknownSend)
        ));
        assert_eq!(store.outgoing_receipt_counts(), before);
        let mut repeat = send(&m.key, Some("lost"), None);
        repeat.request.tools = None;
        let answer = Box::pin(registry.send(repeat)).await;
        assert!(
            matches!(answer, Err(ServeError::ReplacedChatOutcomeUnknown)),
            "{answer:?}"
        );
        assert!(registry.stop_and_seal().await);
    }
    for op in ALIASES {
        let (registry, _) = reader(&m, Snapshot::default()).await;
        assert!(matches!(
            status(&registry, &m.key, op, "lost", Some(&owner)).await,
            Err(ServeError::UnknownSend)
        ));
    }
}

#[tokio::test]
async fn replaced_names_allow_minted_empty_snapshot_and_legacy_sends() {
    let owner = principal("prefrontal-core");
    for (lost, evidence, keyed) in [
        (true, true, false),
        (true, false, true),
        (false, true, true),
    ] {
        let snapshot = if evidence {
            let batch = verified_named_batch(
                &SessionTriple {
                    project_root: "/old".into(),
                    harness: "store-actor".into(),
                    session: "old".into(),
                },
                &name("agent_unselectable"),
                &[("fresh", owner.clone())],
            )
            .await;
            Snapshot::new([batch])
        } else {
            Snapshot::default()
        };
        let m = module_with_runtime(
            |gate| Arc::new(executor(vec![text_step("a1", "done")], Some(gate))),
            |store| store.with_outgoing_receipts(snapshot),
        )
        .await;
        let feature = broca_records::floor::OPENING_AGENT_ID_FEATURE;
        create(&m, None).await;
        m.backend().require_features(&[feature]).unwrap();
        if lost {
            change_head(&m, |head| head.features.push(feature.into())).await;
        }
        let mut request = send(&m.key, keyed.then_some("fresh"), None);
        if !keyed {
            request.run_id = Some(RunId("minted-control".into()));
        }
        let answer = Box::pin(m.registry.send(request)).await.unwrap();
        let crate::serve::SendResponse::Active { run_id, .. } = answer else {
            panic!("{answer:?}")
        };
        m.gate.notify_one();
        m.ended(&run_id, "completed").await;
        assert_eq!(
            m.runtime().outgoing_receipt_counts(),
            (usize::from(evidence), 0)
        );
        assert!(m.registry.stop_and_seal().await);
    }
}

#[tokio::test]
async fn replaced_names_provisional_absence_yields_to_a_newly_committed_live_receipt() {
    use broca_test_support::EVENT_HANG_GUARD;
    use tokio::sync::Barrier;

    for no_view in [false, true] {
        let incoming = name("agent_provisional");
        let owner = principal("prefrontal-core");
        let snapshot = Snapshot::new([verified_named_batch(
            &SessionTriple {
                project_root: "/old".into(),
                harness: "store-actor".into(),
                session: "old".into(),
            },
            &incoming,
            &[("race", owner.clone())],
        )
        .await]);
        let m = module_with_runtime(
            |gate| Arc::new(executor(vec![text_step("a1", "done")], Some(gate))),
            |store| store.with_outgoing_receipts(snapshot),
        )
        .await;
        let runtime = m.runtime();
        if no_view {
            // A draft head is held by the store but supplies no view until creation commits.
            create_draft(&m).await;
            assert!(runtime.current_view(&m.key).await.unwrap().is_none());
        }
        assert_eq!(runtime.holds(&m.key).unwrap(), no_view);

        let hit = Arc::new(Barrier::new(2));
        let proceed = Arc::new(Barrier::new(2));
        let poll = tokio::spawn({
            let (registry, key, owner) = (m.registry.clone(), m.key.clone(), owner.clone());
            let gate = (hit.clone(), proceed.clone());
            async move {
                crate::serve::AFTER_ABSENT_STATUS_HIT
                    .scope(
                        gate,
                        named_status(
                            &registry,
                            &key,
                            ALIASES[usize::from(no_view)],
                            "race",
                            Some(&owner),
                            Some(&incoming),
                        ),
                    )
                    .await
            }
        });
        tokio::time::timeout(EVENT_HANG_GUARD, hit.wait())
            .await
            .unwrap();
        let answer = Box::pin(m.registry.send(send(&m.key, Some("race"), None)))
            .await
            .unwrap();
        let crate::serve::SendResponse::Active { run_id, .. } = answer else {
            panic!("{answer:?}")
        };
        m.gate.notify_one();
        m.ended(&run_id, "completed").await;
        let committed = status(&m.registry, &m.key, ALIASES[0], "race", Some(&owner))
            .await
            .unwrap();
        assert_eq!(serde_json::to_value(&committed).unwrap()["run_id"], run_id);
        tokio::time::timeout(EVENT_HANG_GUARD, proceed.wait())
            .await
            .unwrap();
        let answer = tokio::time::timeout(EVENT_HANG_GUARD, poll)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            serde_json::to_value(answer).unwrap(),
            serde_json::to_value(committed).unwrap()
        );
        assert!(m.registry.stop_and_seal().await);
    }
}
