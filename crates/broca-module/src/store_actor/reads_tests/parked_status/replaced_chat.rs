use super::*;
use crate::reader_admission::ReadAccess;
use crate::serve::{ServeError, ServeHandler};
use crate::store_open::{triple, StoreRuntime, StoreSlot};
use crate::store_status::outgoing::{tests::verified_batch, Snapshot};
use broca_protocol::{BindPrincipal, SendScope};
use broca_records::record::PlanManifest;
use cortexkit_role_llm_runner::directives::DirectiveName;

#[cfg(feature = "test-clock")]
mod opening_names;

fn principal(module: &str) -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: module.into(),
    }
}

async fn first_send(m: &Module, plan: Option<PlanManifest>, wake: bool) {
    let plan = plan.map(|manifest| crate::actor::SendPlan {
        identity: manifest.plan_identity.clone(),
        manifest: Some(Arc::new(manifest)),
        model_check: None,
    });
    let mut request = request("hello");
    request.principal = Some(principal("prefrontal"));
    request.directives = wake.then(|| vec![DirectiveName::Wake]);
    if plan.is_some() {
        request.tools = None;
    }
    let outcome = m
        .registry
        .route_submission(
            &m.key,
            crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId("r1".into())),
                request: Box::new(request),
                kind: RunKind::FreshOrResume,
                key: SendKey::SendId("live".into()),
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: plan.map(Box::new),
                order: None,
            },
        )
        .await
        .unwrap();
    active(outcome);
    m.gate.notify_one();
    m.ended("r1", "completed").await;
    m.close().await;
}

/// A fresh runtime has neither an actor nor memoized status facts about the installed copy.
async fn reader(m: &Module, snapshot: Snapshot) -> (LineageRegistry, Arc<StoreRuntime>) {
    assert!(m.registry.slot_state(&m.key).is_none());
    let executor: Arc<dyn RunExecutor> = Arc::new(executor(Vec::new(), None));
    let store = Arc::new(
        StoreRuntime::open(&m.dir, deployment_key(), executor.clone(), OPEN)
            .await
            .unwrap()
            .with_view_bytes_for_test(1)
            .with_outgoing_receipts(snapshot),
    );
    let registry = LineageRegistry::new(Arc::new(
        crate::opener::DefaultOpener::new(
            Arc::new(FileLeaseStore::new(m.dir.join("leases"))),
            executor,
            Arc::new(StoreSlot::loaded(store.clone())),
        )
        .with_idle_ttl(OPEN),
    ));
    (registry, store)
}

async fn status(
    registry: &LineageRegistry,
    key: &BindIdentity,
    op: &str,
    id: &str,
    caller: Option<&BindPrincipal>,
) -> Result<broca_wire::SendReplyWire, ServeError> {
    named_status(registry, key, op, id, caller, None).await
}

async fn named_status(
    registry: &LineageRegistry,
    key: &BindIdentity,
    op: &str,
    id: &str,
    caller: Option<&BindPrincipal>,
    opening_name: Option<&broca_session_store::OpeningAgentId>,
) -> Result<broca_wire::SendReplyWire, ServeError> {
    registry
        .authorize_session_read(
            key,
            &ReadAccess {
                principal: caller.cloned(),
                op: op.into(),
                send: Some((None, id.into())),
                run: None,
            },
        )
        .await?;
    registry
        .send_status_with_opening_name(key, id, caller, opening_name)
        .await
}

fn loads(store: &StoreRuntime) -> u64 {
    store.views().memory(|_| 0).loads.unwrap()
}

#[tokio::test]
async fn replaced_chat_status_preserves_live_receipts_across_actor_lifecycles() {
    let m = module(vec![text_step("a1", "done")]).await;
    first_send(&m, None, false).await;
    let owner = principal("prefrontal");
    let other = principal("unrelated-sender");
    let mut outgoing = m.triple();
    outgoing.project_root = "/previous-folder".into();
    let (registry, store) = reader(
        &m,
        Snapshot::new([verified_batch(
            &outgoing,
            &[
                ("live", "prefrontal-core"),
                ("live", "unrelated-sender"),
                ("displaced", "prefrontal-core"),
            ],
        )
        .await]),
    )
    .await;

    let exercise = |op| {
        let registry = &registry;
        let store = &store;
        let key = &m.key;
        let owner = &owner;
        let other = &other;
        async move {
            let before = store.outgoing_receipt_counts();
            let reply = status(registry, key, op, "live", Some(owner))
                .await
                .unwrap();
            assert_eq!(serde_json::to_value(reply).unwrap()["run_id"], "r1");
            assert_eq!(store.outgoing_receipt_counts(), before);

            for (id, caller) in [("displaced", owner), ("live", other)] {
                assert!(
                    matches!(
                        status(registry, key, op, id, Some(caller)).await,
                        Err(ServeError::ReplacedChatOutcomeUnknown)
                    ),
                    "{op} {id} {caller:?}"
                );
            }
            assert!(matches!(
                status(registry, key, op, "never-sent", Some(owner)).await,
                Err(ServeError::UnknownSend)
            ));
            assert_eq!(
                store.outgoing_receipt_counts(),
                (before.0 + 3, before.1 + 3)
            );
        }
    };

    assert!(registry.slot_state(&m.key).is_none(), "initially cold");
    exercise("send.status").await;
    assert!(registry.slot_state(&m.key).is_none());
    let _actor = registry.actor_for(&m.key).await.unwrap();
    exercise("session.send_status").await;

    let promoted = registry
        .promote(
            &m.key,
            crate::promote::Ask {
                principal: Some(owner.clone()),
                scope: SendScope::Internal,
                request: serde_json::from_value(serde_json::json!({
                    "send_id": "displaced",
                    "request_id": "promote-displaced",
                }))
                .unwrap(),
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        promoted,
        cortexkit_role_llm_runner::promote::PromoteReply::NotQueued
    ));

    tokio::time::pause();
    tokio::time::advance(OPEN).await;
    tokio::time::resume();
    broca_test_support::wait_until("the actor to park", || async {
        match registry.slot_state(&m.key) {
            None => Ok(()),
            Some(state) => Err(state.to_owned()),
        }
    })
    .await;
    exercise("send.status").await;
    assert!(registry.slot_state(&m.key).is_none());
    let _reopened = registry.actor_for(&m.key).await.unwrap();
    exercise("session.send_status").await;
    assert!(registry.stop_and_seal().await);
}

#[tokio::test]
async fn replaced_chat_status_preserves_projection_fallback_and_read_cost() {
    let m = module(vec![text_step("a1", "done <wake in=\"90s\"/>")]).await;
    first_send(&m, None, true).await;
    let owner = principal("prefrontal");
    let mut unguarded_reply = None;
    let mut unguarded_loads = None;
    for guarded in [false, true] {
        let snapshot = if guarded {
            Snapshot::new([verified_batch(
                &m.triple(),
                &[
                    ("live", "prefrontal-core"),
                    ("displaced", "prefrontal-core"),
                ],
            )
            .await])
        } else {
            Snapshot::default()
        };
        let (registry, store) = reader(&m, snapshot).await;
        let before = loads(&store);
        // The cold status projection has the run's receipt, but only the full read can extract
        // the directive from the final reply text. Compare otherwise identical cold readers.
        let live = registry
            .send_status(&m.key, "live", Some(&owner))
            .await
            .unwrap();
        let live = serde_json::to_value(live).unwrap();
        assert_eq!(live["state"], "finished");
        assert_eq!(live["run_id"], "r1");
        let loaded = loads(&store) - before;
        assert_eq!(loaded, 1, "the incomplete projection needs the full read");
        assert_eq!(store.outgoing_receipt_counts(), (0, 0));
        if guarded {
            assert_eq!(Some(live), unguarded_reply);
            assert_eq!(Some(loaded), unguarded_loads);
        } else {
            unguarded_reply = Some(live);
            unguarded_loads = Some(loaded);
        }

        let before = loads(&store);
        let misses = store.parked_send_status_memory().misses;
        let hits = store.parked_send_status_memory().hits;
        for _ in 0..2 {
            let reply = registry
                .send_status(&m.key, "displaced", Some(&owner))
                .await;
            assert!(match reply {
                Err(ServeError::ReplacedChatOutcomeUnknown) => guarded,
                Err(ServeError::UnknownSend) => !guarded,
                _ => false,
            });
        }
        assert_eq!(
            loads(&store),
            before,
            "a complete miss is answered without a full view"
        );
        assert_eq!(store.parked_send_status_memory().misses, misses + 1);
        assert_eq!(store.parked_send_status_memory().hits, hits + 1);
        assert_eq!(
            store.outgoing_receipt_counts(),
            if guarded { (2, 2) } else { (0, 0) }
        );
        assert!(registry.slot_state(&m.key).is_none());
    }
}

#[tokio::test]
async fn replaced_chat_status_respects_sender_succession_and_live_read_policy() {
    use broca_records::record::OpaqueJson;
    use broca_session_store::record::{QueuedSend, Retraction};
    use serde_json::json;

    for restricted in [false, true] {
        let m = module(vec![text_step("a1", "done")]).await;
        let mut plan = super::super::super::plan_view_tests::manifest("first", false);
        let mut content: Value = serde_json::from_str(plan.plan.as_json_text()).unwrap();
        content["senders"] = json!([
            {"module": "previous", "interrupt": true},
            {"module": "successor", "succeeds": "previous"},
            {"module": "next", "succeeds": "successor"},
        ]);
        if restricted {
            content["readers"] = json!(["reader"]);
        }
        plan.plan = OpaqueJson::from_json_text(content.to_string()).unwrap();
        first_send(&m, Some(plan), false).await;
        let owner = principal("prefrontal");
        let previous = principal("previous");
        let successor = principal("successor");
        let next = principal("next");
        let rejected = principal("stranger");

        // Two senders share a key but have different submissions. The successor's status
        // must still answer for the predecessor's live receipt first.
        let base = RunId("base".into());
        let qualified = crate::send_fate::qualified_sender_run_id(&base, &successor).unwrap();
        let mut writer = m.writer().await;
        for (run, who) in [(&base, &previous), (&qualified, &successor)] {
            let submission_id = format!("sub-{}", run.0);
            writer
                .append(
                    &[
                        Record::QueuedSend(QueuedSend {
                            wait_for_account: None,
                            replaces_send_id: None,
                            refuse_spend_limit: None,
                            submission_id: submission_id.clone(),
                            send_id: Some("shared".into()),
                            input: vec![],
                            setup: vec![],
                            ts_ms: None,
                            written_at_ms: None,
                            request: None,
                            receipt: Some(json!({"principal": who}).into()),
                            delivery: None,
                            message_marks: None,
                            named_speaker: None,
                            kept_notice: None,
                            media: vec![],
                        }),
                        Record::Retraction(Retraction {
                            submission_id,
                            failure: None,
                            ended: None,
                        }),
                    ],
                    true,
                )
                .await
                .unwrap();
        }
        writer.close().await.unwrap();
        let (registry, store) = reader(
            &m,
            Snapshot::new([verified_batch(
                &m.triple(),
                &[
                    ("shared", "previous"),
                    ("shared", "successor"),
                    ("inherited", "previous"),
                    ("inherited", "stranger"),
                    ("owner-displaced", "prefrontal-core"),
                ],
            )
            .await]),
        )
        .await;

        for op in ["session.send_status", "send.status"] {
            let before = store.outgoing_receipt_counts();
            let reply = status(&registry, &m.key, op, "shared", Some(&successor)).await;
            assert!(
                matches!(reply, Err(ServeError::SendRetracted { submission_id }) if submission_id == "sub-base")
            );
            assert_eq!(store.outgoing_receipt_counts(), before);

            let reply = status(&registry, &m.key, op, "inherited", Some(&successor)).await;
            if restricted {
                assert!(
                    matches!(reply, Err(ServeError::ReadAccessRefused)),
                    "{reply:?}"
                );
                let denied = status(&registry, &m.key, op, "inherited", Some(&rejected)).await;
                assert!(
                    matches!(denied, Err(ServeError::ReadAccessRefused)),
                    "{denied:?}"
                );
                assert_eq!(store.outgoing_receipt_counts(), before);
            } else {
                assert!(
                    matches!(reply, Err(ServeError::ReplacedChatOutcomeUnknown)),
                    "{reply:?}"
                );
                let one_hop = status(&registry, &m.key, op, "inherited", Some(&next)).await;
                assert!(
                    matches!(one_hop, Err(ServeError::UnknownSend)),
                    "{one_hop:?}"
                );
                assert_eq!(
                    store.outgoing_receipt_counts(),
                    (before.0 + 2, before.1 + 4)
                );
            }
            assert!(matches!(
                status(&registry, &m.key, op, "owner-displaced", Some(&owner)).await,
                Err(ServeError::ReplacedChatOutcomeUnknown)
            ));
        }
    }
}

#[tokio::test]
async fn replaced_chat_status_answers_only_attributable_absence_and_preserves_failed_reads() {
    let m = module(vec![text_step("a1", "done")]).await;
    first_send(&m, None, false).await;
    let owner = principal("prefrontal");
    let absent = BindIdentity::new(&m.key.project_root, &m.key.harness, "absent");
    let unrelated = BindIdentity::new(&m.key.project_root, &m.key.harness, "unrelated");
    let writer = Session::create(
        m.backend(),
        SessionAddr(broca_core::session_addr(&unrelated)),
        triple(&unrelated),
        &deployment_key(),
        false,
    )
    .await
    .unwrap();
    writer.close().await.unwrap();
    let (registry, store) = reader(
        &m,
        Snapshot::new([
            verified_batch(&m.triple(), &[("displaced", "prefrontal-core")]).await,
            verified_batch(&triple(&absent), &[("displaced", "prefrontal-core")]).await,
        ]),
    )
    .await;

    for op in ["send.status", "session.send_status"] {
        assert!(matches!(
            status(&registry, &absent, op, "displaced", Some(&owner)).await,
            Err(ServeError::ReplacedChatOutcomeUnknown)
        ));
        assert!(!store.holds(&absent).unwrap());
    }
    assert_eq!(store.outgoing_receipt_counts(), (2, 2));
    assert!(matches!(
        status(
            &registry,
            &unrelated,
            "send.status",
            "displaced",
            Some(&owner)
        )
        .await,
        Err(ServeError::UnknownSend)
    ));
    assert_eq!(store.outgoing_receipt_counts(), (3, 2));

    let unknown = BindPrincipal::Unknown(serde_json::json!({"kind": "future"}));
    for who in [None, Some(&unknown)] {
        // A caller whose identity cannot be attributed must not match the owner's evidence.
        assert!(matches!(
            registry.send_status(&m.key, "displaced", who).await,
            Err(ServeError::UnknownSend)
        ));
    }
    assert_eq!(store.outgoing_receipt_counts(), (5, 2));
    assert!(matches!(
        status(&registry, &m.key, "send.status", "displaced", Some(&owner)).await,
        Err(ServeError::ReplacedChatOutcomeUnknown)
    ));

    let class = store.class_of(&m.key).unwrap().unwrap();
    let path = class
        .store_root(&m.dir)
        .join("heads")
        .join(m.addr().0)
        .join("head");
    std::fs::write(&path, b"unreadable synthetic head").unwrap();
    let before = store.outgoing_receipt_counts();
    let failed = registry
        .send_status(&m.key, "displaced", Some(&owner))
        .await;
    assert!(matches!(failed, Err(ServeError::Open(..))), "{failed:?}");
    assert_eq!(store.outgoing_receipt_counts(), before);
}
