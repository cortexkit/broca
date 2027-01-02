use std::sync::atomic::{AtomicUsize, Ordering};

use broca_core::{OutputEvent, StubProvider, StubToolPlane};
use broca_module::executor::{StoreRunEnd, StoreRunError, StoreRunJob};
use broca_protocol::{
    AssistantMessage, ContentBlock, FinishReason, MessageId, NormalizedEvent, ProviderControl,
    Usage,
};
use broca_session_loop::session_payer::{decide_payer, PayerDecision};
use broca_session_store::backend::SessionBackend;
use broca_session_store::codec::{hex, Id128};
use broca_session_store::expired::{self, Marker};
use broca_session_store::record::{
    ChangeIntent, ChangeKind, HarnessFrozen, HarnessThawed, ImportReceipt,
};
use serde_json::Value;

use super::claims::store_exec;
use super::*;

struct CountedRun {
    evidence: ScopeStamp,
    provider: StubProvider,
    observed: AtomicUsize,
    spending: Arc<super::claims::Spending>,
}

impl CountedRun {
    fn new(evidence: ScopeStamp) -> Arc<Self> {
        Arc::new(Self {
            spending: Arc::new(super::claims::Spending::with_stamp(evidence.clone())),
            evidence,
            observed: AtomicUsize::new(0),
            provider: StubProvider::new(vec![vec![
                NormalizedEvent::Control(ProviderControl::AssistantMessage {
                    message: AssistantMessage {
                        message_id: MessageId("closed-bind-reply".into()),
                        content: vec![ContentBlock::Text {
                            text: "synthetic reply".into(),
                        }],
                    },
                }),
                NormalizedEvent::Control(ProviderControl::Finished {
                    usage: Usage::default(),
                    finish_reason: FinishReason::Stop,
                    retries_used: 0,
                }),
            ]]),
        })
    }
}

#[async_trait::async_trait]
impl RunExecutor for CountedRun {
    fn spend_budget(&self) -> Option<Arc<dyn broca_session_loop::spend_limit::BudgetOwner>> {
        Some(self.spending.clone())
    }

    fn head_selection_wire(
        &self,
        _: &cortexkit_role_llm_runner::head_selection::PlanModel,
    ) -> Option<String> {
        Some("openai".into())
    }

    async fn execute_on_store(
        &self,
        mut job: StoreRunJob,
        out: tokio::sync::mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        let scope = job
            .req
            .scope
            .as_ref()
            .expect("send admitted without its scope");
        assert_eq!(scope, &stored_scope());
        self.observed.fetch_add(1, Ordering::SeqCst);
        // Supply the payer service's synthetic evidence at the real writer admission boundary.
        let evidence = broca_subc::subc_plane::observe_owner_bind_payer(
            scope,
            Some(&self.evidence),
            true,
            Instant::now() + LONG_WINDOW,
        );
        match decide_payer(&mut job.writer, scope, Some(evidence))
            .await
            .unwrap()
        {
            PayerDecision::Changed => StoreRunEnd {
                parts: job.parts,
                result: Err(StoreRunError::Admission(broca_core::run::RunError::Config(
                    "the stored payer is locked".into(),
                ))),
            },
            PayerDecision::Ordinary | PayerDecision::Linked(_) => {
                store_exec::run_on_store(job, &out, &self.provider, &StubToolPlane::new(), None)
                    .await
            }
            _ => panic!("the first scoped send did not reach a comparable payer decision"),
        }
    }
}

async fn request(peer: &mut Peer, epoch: u64, corr: u64, method: &str, params: Value) -> Frame {
    peer.send(frame(
        FrameType::Request,
        ROUTE,
        epoch.try_into().unwrap(),
        corr,
        serde_json::to_vec(&json!({"method": method, "params": params})).unwrap(),
    ))
    .await;
    let reply = peer.recv().await;
    assert!(matches!(
        reply.header.ty,
        FrameType::Response | FrameType::Error
    ));
    expect_header(&reply, reply.header.ty, ROUTE, epoch as u32, corr);
    reply
}

fn send_params() -> Value {
    json!({"prompt": "synthetic bind continuation", "send_id": "new-send",
        "model": {"provider": "fixture", "model": "model"}})
}

fn plan() -> Value {
    let composition = json!({"providers": [], "step_transform_items": []});
    json!({"tool_items": [], "system_text_items": [], "step_transform_items": [],
        "model": {"provider": "fixture", "model": "model"},
        "composition": composition,
        "composition_digest": cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap()})
}

struct ImportPlan;

#[async_trait::async_trait]
impl broca_fetch_plan::PlanAdmitter for ImportPlan {
    async fn admit(
        &self,
        plan: &broca_fetch_plan::Plan,
        _: &LineageKey,
        _: Option<&SessionScope>,
    ) -> Result<broca_fetch_plan::Admitted, broca_fetch_plan::Refusal> {
        Ok(broca_fetch_plan::Admitted {
            manifest: broca_records::record::PlanManifest {
                route_providers: vec![],
                rich_ui: None,
                plan: broca_records::record::OpaqueJson::from_json_text(plan.text.clone()).unwrap(),
                plan_identity: plan.identity.clone(),
                composition_digest: plan.composition_digest.clone(),
                fetches: vec![],
                tools: Arc::default(),
                system_text: "Synthetic destination system.".into(),
                system_digest: "fixture-system".into(),
                join_version: 1,
                role_versions: Default::default(),
                declarations: vec![],
            },
        })
    }
}

async fn send_and_settle(peer: &mut Peer, rig: &Rig, params: Value) {
    let reply = request(peer, BIND, 60, "session.send", params).await;
    assert_eq!(reply.header.ty, FrameType::Response, "{}", body(&reply));
    let reply = body(&reply);
    assert!(reply["result"]["run_id"].is_string(), "{reply}");
    // Let the accepted run finish before retiring its actor and reading the stored records.
    let peer = tokio::sync::Mutex::new(peer);
    broca_test_support::wait_until("scoped send completed", || async {
        let mut peer = peer.lock().await;
        let reply = request(
            &mut peer,
            BIND,
            61,
            "session.send_status",
            json!({"send_id": "new-send"}),
        )
        .await;
        let body = body(&reply);
        if body["result"]["reason"] == "completed" {
            Ok(())
        } else {
            Err(body.to_string())
        }
    })
    .await;
    rig.retire().await;
}

async fn seed_unpaid(rig: &Rig, cipher: Cipher, imported: bool) {
    let mut stored = rig.create_with(&Rig::deployment().creating(cipher)).await;
    let mut records = episode(Some(&stored_scope()));
    let Record::RunStart(start) = &mut records[0] else {
        unreachable!()
    };
    if imported {
        start.seeded = Some(true);
        // A seed has no system prompt of its own. The import identity lets the first real
        // send install the prompt from its admitted plan.
        start.model = ModelHandle::new("import", "import");
        start.run_choices = Some(json!({"config": {"provider_options": {
            "import_request_digest": "fixture-import-digest",
        }}}));
        stored
            .append_import(
                &records,
                vec![],
                vec![],
                &ImportReceipt {
                    import_id: "fixture-import".into(),
                    digest: "fixture-import-digest".into(),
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
        assert!(stored.operations.owner.awaiting_import_admission());
    } else {
        start.scope = None;
        stored.append(&records, true).await.unwrap();
    }
    assert!(stored.operations.owner.billing_binding().is_none());
}

#[tokio::test]
async fn closed_no_scope_and_waiting_import_admit_the_first_scoped_send() {
    for cipher in Cipher::ALL {
        for imported in [false, true] {
            let mut first = stamp("incumbent");
            first.billed_to_parent = false;
            let run = CountedRun::new(first.clone());
            let rig = Rig::with_executor(
                &format!("first-scope-{imported}-{}", cipher.label()),
                None,
                run.clone(),
            )
            .await;
            seed_unpaid(&rig, cipher, imported).await;
            if imported {
                rig.registry.set_plan_admitter(Arc::new(ImportPlan));
            }
            let at = rig.position().await;
            let mut peer = Peer::connect(&rig, long_window()).await;
            peer.bind(&rig, BIND, first).await;
            acknowledged(&peer.recv().await, BIND);
            assert_eq!(rig.position().await, at);
            assert_eq!(rig.opens.load(Ordering::SeqCst), 0);
            let mut send = send_params();
            if imported {
                send["plan"] = plan();
            }
            send_and_settle(&mut peer, &rig, send).await;
            assert_eq!(run.provider.calls().len(), 1);
            let binding = BillingBinding::initial(
                false,
                Some("fixture-agent".into()),
                Some("incumbent".into()),
                1,
            )
            .unwrap();
            let stored = rig.check_records(std::slice::from_ref(&binding)).await;
            assert_eq!(
                stored.operations.owner.scope,
                Some(serde_json::to_value(stored_scope()).unwrap())
            );
            assert!(!stored.operations.owner.awaiting_import_admission());
            drop(stored);

            peer.bind(&rig, BIND + 1, stamp("changed")).await;
            acknowledged(&peer.recv().await, BIND + 1);
            peer.route_probe(BIND + 1, true).await;
            rig.records(&[binding.clone(), binding.locked_copy().unwrap()])
                .await;
            peer.finish().await;
        }
    }
}

#[tokio::test]
async fn closed_no_scope_bind_does_not_override_the_legacy_linked_payer_lock() {
    for cipher in Cipher::ALL {
        let first = stamp("new-linked-payer");
        let run = CountedRun::new(first.clone());
        let rig = Rig::with_executor(
            &format!("first-scope-linked-{}", cipher.label()),
            None,
            run.clone(),
        )
        .await;
        seed_unpaid(&rig, cipher, false).await;
        let mut peer = Peer::connect(&rig, long_window()).await;
        peer.bind(&rig, BIND, first).await;
        acknowledged(&peer.recv().await, BIND);
        let reply = request(&mut peer, BIND, 60, "session.send", send_params()).await;
        assert_eq!(reply.header.ty, FrameType::Error, "{}", body(&reply));
        let lock = BillingBinding::legacy_lock(1).unwrap();
        rig.records(&[lock]).await;
        assert_eq!(run.observed.load(Ordering::SeqCst), 1);
        assert!(run.provider.calls().is_empty());
        peer.finish().await;
    }
}

/// A chat that no parent pays for keeps the answers that it had before payers were compared: the
/// route opens, and a send under another scope or an older epoch gets its own refusal.
#[tokio::test]
async fn an_ordinary_chat_binds_under_another_scope_an_older_epoch_or_an_unknown_parent() {
    for open in [false, true] {
        let rig = Rig::new(&format!("ordinary-other-scope-{open}")).await;
        let stored = incumbent(false);
        rig.seed(Some(&stored_scope()), std::slice::from_ref(&stored), &[])
            .await;
        if open {
            rig.open().await;
        }
        let opens = rig.opens.load(Ordering::SeqCst);
        let ordinary = || {
            let mut stamp = stamp("incumbent");
            stamp.billed_to_parent = false;
            stamp
        };
        let mut older = ordinary();
        older.scope_epoch -= 1;
        let mut other = ordinary();
        other.scope_ref = "fixture-other-scope".into();
        let mut pending = ordinary();
        pending.parent_state = Some(ParentState::Pending);
        let mut peer = Peer::connect(&rig, long_window()).await;
        for (corr, stamp) in [(BIND, older), (BIND + 1, other), (BIND + 2, pending)] {
            peer.bind(&rig, corr, stamp).await;
            acknowledged(&peer.recv().await, corr);
        }
        assert_eq!(rig.opens.load(Ordering::SeqCst), opens, "open: {open}");
        rig.records(std::slice::from_ref(&stored)).await;
        peer.finish().await;
    }
}

async fn tear_log(rig: &Rig, cipher: Cipher) -> PathBuf {
    let mut stored = rig.create_with(&Rig::deployment().creating(cipher)).await;
    let mut records = vec![Record::BillingBinding(incumbent(true))];
    records.extend(episode(Some(&stored_scope())));
    stored.append(&records, true).await.unwrap();
    let (log, complete) = stored.open_log();
    stored
        .append(
            &[Record::HarnessFrozen(HarnessFrozen {
                move_id: "torn-move".into(),
                request_key: "torn-request".into(),
            })],
            false,
        )
        .await
        .unwrap();
    drop(stored);
    let path = StorageClass::Ordinary
        .store_root(&rig.root)
        .join("logs")
        .join(session_addr(&rig.key))
        .join(hex(&log.0));
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(complete + 4)
        .unwrap();
    path
}

#[tokio::test]
async fn closed_torn_tail_is_recovered_by_one_ordinary_open_even_after_the_bind_times_out() {
    for cipher in Cipher::ALL {
        for end in ["open", "timeout", "cancel"] {
            let opening = Arc::new(TestPause::default());
            let rig = Rig::with_pauses(
                &format!("frame-reopen-{end}-{}", cipher.label()),
                Some(opening.clone()),
                None,
            )
            .await;
            let path = tear_log(&rig, cipher).await;
            let before = std::fs::read(&path).unwrap();
            let timing = if end == "timeout" {
                TestTiming::default()
            } else {
                long_window()
            };
            let mut peer = Peer::connect(&rig, timing).await;
            peer.bind(&rig, BIND, stamp("incumbent")).await;
            guarded(opening.reached.notified()).await;
            assert_eq!(rig.registry.slot_state(&rig.key), Some("opening"));
            assert_eq!(
                std::fs::read(&path).unwrap(),
                before,
                "bind repaired before the opener"
            );
            peer.route_probe(BIND, false).await;
            let epoch = if end == "open" {
                opening.release.notify_one();
                BIND
            } else {
                if end == "timeout" {
                    refused(&peer.recv().await, BIND);
                } else {
                    peer.goodbye(ROUTE, BIND as u32).await;
                }
                peer.route_probe(BIND, false).await;
                assert_eq!(std::fs::read(&path).unwrap(), before);
                opening.release.notify_one();
                broca_test_support::wait_until("detached open finished", || async {
                    match rig.registry.slot_state(&rig.key) {
                        Some("open") => Ok(()),
                        slot => Err(format!("slot: {slot:?}")),
                    }
                })
                .await;
                peer.bind(&rig, BIND + 1, stamp("incumbent")).await;
                BIND + 1
            };
            acknowledged(&peer.recv().await, epoch);
            let head = request(&mut peer, epoch, 60, "session.head", json!({})).await;
            assert_eq!(head.header.ty, FrameType::Response, "{}", body(&head));
            assert_eq!(rig.opens.load(Ordering::SeqCst), 1);
            assert_ne!(
                std::fs::read(&path).ok().as_deref(),
                Some(before.as_slice())
            );
            let at = rig.position().await.unwrap();
            let view = Session::view(
                rig.backend(),
                SessionAddr(session_addr(&rig.key)),
                &triple(&rig.key),
                &Rig::deployment(),
            )
            .await
            .unwrap();
            assert_eq!(view.open_log(), (at.log, at.len));
            peer.finish().await;
        }
    }
}

#[tokio::test]
async fn closed_unfinished_store_change_is_cleaned_by_the_opener() {
    for cipher in Cipher::ALL {
        let opening = Arc::new(TestPause::default());
        let rig = Rig::with_pauses(
            &format!("frame-open-change-{}", cipher.label()),
            Some(opening.clone()),
            None,
        )
        .await;
        let change = Id128([42; 16]);
        rig.seed_with(
            &Rig::deployment().creating(cipher),
            Some(&stored_scope()),
            &[incumbent(true)],
            &[Record::ChangeIntent(ChangeIntent {
                change,
                kind: ChangeKind::LedgerSeal,
                cut: None,
            })],
        )
        .await;
        let before = rig.position().await;
        let mut peer = Peer::connect(&rig, long_window()).await;
        peer.bind(&rig, BIND, stamp("incumbent")).await;
        guarded(opening.reached.notified()).await;
        assert_eq!(rig.position().await, before);
        opening.release.notify_one();
        acknowledged(&peer.recv().await, BIND);
        let head = request(&mut peer, BIND, 60, "session.head", json!({})).await;
        assert_eq!(head.header.ty, FrameType::Response, "{}", body(&head));
        assert_eq!(rig.opens.load(Ordering::SeqCst), 1);
        let stored = rig.check_records(&[incumbent(true)]).await;
        assert_eq!(stored.operations.open_change, None);
        peer.finish().await;
    }
}

#[tokio::test]
async fn a_closed_frozen_chat_binds_unchanged_and_compares_once_the_move_is_called_off() {
    for cipher in Cipher::ALL {
        let rig = Rig::new(&format!("frame-frozen-{}", cipher.label())).await;
        let original = incumbent(true);
        rig.seed_with(
            &Rig::deployment().creating(cipher),
            Some(&stored_scope()),
            std::slice::from_ref(&original),
            &[Record::HarnessFrozen(HarnessFrozen {
                move_id: "fixture-move".into(),
                request_key: "freeze".into(),
            })],
        )
        .await;
        let before = rig.position().await;
        let mut peer = Peer::connect(&rig, long_window()).await;
        // Without this route nobody could call the move off, and the chat would stay frozen.
        peer.bind(&rig, BIND, stamp("changed")).await;
        acknowledged(&peer.recv().await, BIND);
        peer.route_probe(BIND, true).await;
        assert_eq!(rig.position().await, before);
        assert_eq!(rig.opens.load(Ordering::SeqCst), 0);

        let mut writer = rig.check_records(std::slice::from_ref(&original)).await;
        writer
            .append(
                &[Record::HarnessThawed(HarnessThawed {
                    move_id: "fixture-move".into(),
                    request_key: "abort".into(),
                })],
                true,
            )
            .await
            .unwrap();
        drop(writer);
        peer.bind(&rig, BIND + 1, stamp("changed")).await;
        acknowledged(&peer.recv().await, BIND + 1);
        let head = request(&mut peer, BIND + 1, 60, "session.head", json!({})).await;
        assert_eq!(head.header.ty, FrameType::Response, "{}", body(&head));
        rig.records(&[original.clone(), original.locked_copy().unwrap()])
            .await;
        peer.finish().await;
    }
}

#[derive(Clone, Copy, Debug)]
enum Fate {
    Left,
    Expired,
    PolicyDeleted,
}

async fn seed_fate(rig: &Rig, cipher: Cipher, fate: Fate) -> Id128 {
    let deploy = Rig::deployment().creating(cipher);
    let mut stored = rig.create_with(&deploy).await;
    let mut old = episode(Some(&stored_scope()));
    let Record::RunStart(start) = &mut old[0] else {
        unreachable!()
    };
    start.send_id = Some("previous-send".into());
    let Record::RunEnd(end) = &mut old[1] else {
        unreachable!()
    };
    end.reason = RunFinishReason::Cancelled;
    let mut records = vec![Record::BillingBinding(incumbent(true))];
    records.extend(old);
    stored.append(&records, true).await.unwrap();
    let incarnation = stored.head().incarnation;
    drop(stored);
    if matches!(fate, Fate::Left) {
        super::super::closed_admission::mark_left(rig, &incarnation.0);
    } else {
        let addr = SessionAddr(session_addr(&rig.key));
        expired::write(
            &StorageClass::Ephemeral.store_root(&rig.root),
            &addr,
            &incarnation,
            Marker {
                format: 1,
                triple: triple(&rig.key),
                expired_at_ms: 10,
                deleted_at_ms: None,
                seq: 1,
                next_tag: 1,
                next_notice_seq: 1,
                runs: vec!["fixture-run".into()],
                history_version: None,
                policy_deleted: matches!(fate, Fate::PolicyDeleted).then_some(true),
            },
            cipher,
            &deploy,
        )
        .unwrap();
        let at = rig.position().await.unwrap();
        rig.backend()
            .delete_session(&addr, at.version)
            .await
            .unwrap();
        assert_eq!(rig.position().await, None);
    }
    incarnation
}

fn request_error(reply: &Frame, code: &str) {
    assert_eq!(reply.header.ty, FrameType::Error, "{}", body(reply));
    assert_eq!(body(reply)["code"], code, "{}", body(reply));
}

#[tokio::test]
async fn closed_terminal_routes_answer_old_requests_without_model_or_payer_work() {
    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    {
        const CHILD: &str = "BROCA_TERMINAL_PAYER_TEST_CHILD";
        if let Ok(mode) = std::env::var(CHILD) {
            assert_eq!(
                broca_module::billing_owner::bills_linked_chats(),
                mode == "1"
            );
        } else {
            let (_, test) = concat!(
                module_path!(),
                "::closed_terminal_routes_answer_old_requests_without_model_or_payer_work"
            )
            .split_once("::")
            .unwrap();
            for mode in ["off", "1"] {
                let output = std::process::Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", test, "--nocapture"])
                    .env(CHILD, mode)
                    .env("BROCA_TEST_HOOKS_BILLING_OWNER_V1", mode)
                    .env("BROCA_TEST_HOOKS_SPEND_WAIT_V1", "1")
                    .output()
                    .unwrap();
                let stdout = String::from_utf8_lossy(&output.stdout);
                assert!(
                    output.status.success()
                        && stdout
                            .lines()
                            .any(|line| line.starts_with("test result: ok. 1 passed;")),
                    "expected one passing child for {test} (billing {mode})\n{stdout}\n{}",
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            return;
        }
    }
    for cipher in Cipher::ALL {
        for fate in [Fate::Left, Fate::Expired, Fate::PolicyDeleted] {
            let incoming = stamp("new-incarnation-payer");
            let run = CountedRun::new(incoming.clone());
            let rig = Rig::with_deployment(
                &format!("frame-fate-{fate:?}-{}", cipher.label()),
                None,
                run.clone(),
                Rig::deployment().creating(cipher),
            )
            .await;
            let old_incarnation = seed_fate(&rig, cipher, fate).await;
            let before = rig.position().await;
            let mut peer = Peer::connect(&rig, long_window()).await;
            peer.bind(&rig, BIND, incoming).await;
            acknowledged(&peer.recv().await, BIND);
            assert_eq!(rig.position().await, before);
            assert_eq!(rig.opens.load(Ordering::SeqCst), 0);
            let mut send = send_params();
            if !matches!(fate, Fate::Left) {
                send["notice"] = json!(true);
            }
            let reply = request(&mut peer, BIND, 60, "session.send", send).await;
            request_error(
                &reply,
                if matches!(fate, Fate::Left) {
                    "session_left"
                } else {
                    "unknown_session"
                },
            );
            let reply = request(
                &mut peer,
                BIND,
                61,
                "session.send_status",
                json!({"send_id": "previous-send"}),
            )
            .await;
            if matches!(fate, Fate::Left) {
                assert_eq!(reply.header.ty, FrameType::Response, "{}", body(&reply));
                assert_eq!(body(&reply)["result"]["reason"], "cancelled");
            } else {
                request_error(&reply, "unknown_send");
            }
            for (method, corr) in [("run.result", 62), ("run.status", 63)] {
                let reply = request(
                    &mut peer,
                    BIND,
                    corr,
                    method,
                    json!({"run_id": "fixture-run"}),
                )
                .await;
                match fate {
                    Fate::Left if method == "run.status" => request_error(&reply, "session_left"),
                    Fate::Left => {
                        assert_eq!(
                            reply.header.ty,
                            FrameType::Response,
                            "{method}: {}",
                            body(&reply)
                        );
                        assert_eq!(
                            body(&reply)["result"]["state"],
                            "cancelled",
                            "{method}: {}",
                            body(&reply)
                        );
                    }
                    Fate::Expired => request_error(&reply, broca_module::retention::EXPIRED),
                    Fate::PolicyDeleted => request_error(&reply, "unknown_session"),
                }
            }
            let released = request(&mut peer, BIND, 64, "session.release", json!({})).await;
            if matches!(fate, Fate::Left) {
                request_error(&released, "sealed_part_in_use");
            } else {
                assert_eq!(
                    released.header.ty,
                    FrameType::Response,
                    "{}",
                    body(&released)
                );
                assert_eq!(body(&released)["result"]["state"], "absent");
            }
            assert_eq!(peer.scope_lookups, 0);
            assert_eq!(run.observed.load(Ordering::SeqCst), 0);
            assert_eq!(run.spending.payer_observations(), 0);
            assert_eq!(run.spending.0.load(Ordering::SeqCst), 0);
            assert!(run.provider.calls().is_empty());
            if !matches!(fate, Fate::Left) {
                send_and_settle(&mut peer, &rig, send_params()).await;
                let fresh = BillingBinding::initial(
                    true,
                    Some("fixture-agent".into()),
                    Some("new-incarnation-payer".into()),
                    0,
                )
                .unwrap();
                let stored = rig.check_records(&[fresh]).await;
                assert_ne!(stored.head().incarnation, old_incarnation);
                assert_eq!(stored.head().cipher(), cipher);
                assert_eq!(run.provider.calls().len(), 1);
                assert_eq!(
                    run.spending.payer_observations(),
                    usize::from(broca_module::billing_owner::bills_linked_chats())
                );
            }
            peer.finish().await;
        }
    }
}

#[tokio::test]
async fn closed_no_observation_routes_do_not_publish_after_cancel_or_deadline() {
    for cipher in Cipher::ALL {
        for case in ["no-scope", "import", "left", "expired", "deleted"] {
            let rig = Rig::new(&format!("frame-cold-late-{case}-{}", cipher.label())).await;
            match case {
                "no-scope" => seed_unpaid(&rig, cipher, false).await,
                "import" => seed_unpaid(&rig, cipher, true).await,
                "left" => {
                    seed_fate(&rig, cipher, Fate::Left).await;
                }
                "expired" => {
                    seed_fate(&rig, cipher, Fate::Expired).await;
                }
                "deleted" => {
                    seed_fate(&rig, cipher, Fate::PolicyDeleted).await;
                }
                _ => unreachable!(),
            }
            let before = rig.position().await;
            for cancel in [false, true] {
                let ready = Arc::new(TestPause::default());
                let window = Duration::from_secs(10);
                let mut peer = Peer::connect(
                    &rig,
                    TestTiming {
                        window: Some(window),
                        before_result: Some(ready.clone()),
                        ..TestTiming::default()
                    },
                )
                .await;
                peer.bind(&rig, BIND, stamp("changed")).await;
                guarded(ready.reached.notified()).await;
                if cancel {
                    peer.goodbye(ROUTE, BIND as u32).await;
                    peer.health(50).await;
                } else {
                    tokio::time::pause();
                    tokio::time::advance(window).await;
                    tokio::time::resume();
                }
                ready.release.notify_one();
                guarded(ready.handled.notified()).await;
                if !cancel {
                    refused(&peer.recv().await, BIND);
                }
                peer.route_probe(BIND, false).await;
                assert_eq!(rig.position().await, before);
                assert_eq!(rig.opens.load(Ordering::SeqCst), 0);
                peer.finish().await;
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_bind_payer_write_waits_for_wal_sync_on_open_and_closed_routes() {
    for cipher in Cipher::ALL {
        for open in [false, true] {
            for lock in [false, true] {
                let rig = Rig::new(&format!(
                    "frame-sync-write-{open}-{lock}-{}",
                    cipher.label()
                ))
                .await;
                let mut expected = vec![];
                if lock {
                    expected.push(incumbent(true));
                    rig.seed_with(
                        &Rig::deployment().creating(cipher),
                        Some(&stored_scope()),
                        &expected,
                        &[],
                    )
                    .await;
                    expected.push(expected[0].locked_copy().unwrap());
                } else {
                    let mut stored = rig.create_with(&Rig::deployment().creating(cipher)).await;
                    let adoption = super::super::payers::adopt(&rig, &stored).await;
                    stored.append(&[adoption], true).await.unwrap();
                    expected.push(incumbent(true));
                }
                if open {
                    rig.open().await;
                }
                let mut peer = Peer::connect(&rig, long_window()).await;
                let mut cut = if open {
                    WalCut::arm(&rig)
                } else {
                    WalCut::arm_lock(&rig)
                };
                peer.bind(
                    &rig,
                    BIND,
                    stamp(if lock { "changed" } else { "incumbent" }),
                )
                .await;
                cut.held().await;
                peer.health(50).await;
                peer.route_probe(BIND, false).await;
                cut.release(Ok(()));
                acknowledged(&peer.recv().await, BIND);
                peer.route_probe(BIND, true).await;
                peer.finish().await;
                rig.records(&expected).await;
            }
        }
    }
}
