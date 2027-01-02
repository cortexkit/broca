use super::*;
use broca_session_store::keys::Cipher;
use serde_json::Value;
use std::path::Path;

const SEND: &str = "paid-summary";
const CASE: &str = "linked_payer_integration::ended_link::";
const OWNER: u16 = 8;
const CHAT_REPLY: &str = concat!(
    "data: {\"id\":\"summary\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"done\"},\"finish_reason\":null}]}\n\n",
    "data: {\"id\":\"summary\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":2,\"completion_tokens\":1}}\n\n",
    "data: [DONE]\n\n",
);

struct Peers {
    service: Service,
    budget: budget_request_samples::AdmissionBudget,
    vault: CapturingVaultDaemon,
    routing: Arc<OpenAiPlatformRouting>,
    http: ResumeHttpFixture,
}

impl Peers {
    async fn start(root: &Path, gate: Option<tokio::sync::oneshot::Receiver<()>>) -> Self {
        let service = Service::new(usize::MAX);
        let budget = budget_request_samples::AdmissionBudget::start_linked(
            root,
            2,
            service.describer.clone(),
        )
        .await;
        let mut row = openai_alias_row(OPENAI_ALIAS, &["openai"]);
        row["charge_basis"] = json!("metered_api");
        row["charge_basis_source"] = json!("override");
        list_rows(&budget.listing, vec![row], "linked-payment");
        let vault = CapturingVaultDaemon::start(root).await;
        let http = resume_http_fixture_with_gate(
            |headers| {
                let body = if headers.lines().next().unwrap().contains("/responses ") {
                    CHATGPT_TIER_REPLY
                } else {
                    CHAT_REPLY
                };
                Some((200, body.to_owned()))
            },
            gate,
        )
        .await;
        Self {
            service,
            budget,
            vault,
            http,
            routing: Arc::default(),
        }
    }

    fn retention(root: &Path) -> Arc<broca_module::retention::RetentionService> {
        Arc::new(
            broca_module::retention::RetentionService::new(
                root,
                Arc::new(broca_core::FileLeaseStore::new(root.join("leases"))),
            )
            .unwrap(),
        )
    }

    async fn runner(&self, root: &Path, cipher: Cipher, scope: Option<ScopeStamp>) -> TierServeRig {
        self.runner_with_retention(root, cipher, scope, Self::retention(root))
            .await
    }

    async fn runner_with_retention(
        &self,
        root: &Path,
        cipher: Cipher,
        scope: Option<ScopeStamp>,
        retention: Arc<broca_module::retention::RetentionService>,
    ) -> TierServeRig {
        let executor = alias_executor(
            root,
            &self.vault,
            self.budget.listing.clone(),
            &self.http.url,
        )
        .await
        .with_routing(Arc::new(
            broca_module_serve::account_routing::RoutingClient::new(
                self.routing.clone(),
                Default::default(),
            ),
        ))
        .with_spend_budget(self.budget.client.clone())
        .with_clock(retention.clock.clone());
        let service = Service {
            cipher,
            ..self.service.clone()
        };
        let rig = TierServeRig::start_bound_with_service(
            root,
            None,
            executor,
            None,
            None,
            scope,
            Some(retention),
            Some(service),
        )
        .await;
        rig.registry
            .set_plan_admitter(Arc::new(HeadSelectionAdmitter));
        rig
    }

    fn counts(&self) -> [usize; 3] {
        [
            self.routing.requests.lock().unwrap().len(),
            self.budget.verdicts().len(),
            self.http.requests.lock().unwrap().len(),
        ]
    }

    async fn wait_hold_released(&self) -> Vec<Vec<u8>> {
        broca_test_support::wait_until("the original summary hold was released", || async {
            let releases = self
                .budget
                .exchanges()
                .iter()
                .filter(|request| {
                    serde_json::from_slice::<Value>(request).unwrap()["method"] == "budget.release"
                })
                .count();
            (releases == 1)
                .then_some(())
                .ok_or_else(|| format!("hold releases: {releases}"))
        })
        .await;
        self.budget.exchanges()
    }

    async fn finish(self) {
        self.budget.stop_observing().await;
    }

    fn parent_state(&self, state: ParentState) {
        self.service.stamp.lock().unwrap().parent_state = Some(state);
    }

    fn child_owner(&self) -> Principal {
        self.service.stamp().owner
    }
}

async fn start_paid(rig: &mut TierServeRig) -> String {
    let mut plan = selection_plan(Some(
        json!({"provider":OPENAI_ALIAS,"model":"test-ultrafast"}),
    ));
    plan["readers"] = json!(["reserved:summary-reader", "reserved:parent-owner"]);
    plan["fork_callers"] = json!(["prefrontal"]);
    tier_run(
        &rig.call(
            "session.send",
            json!({
                "prompt":"read only the summary", "send_id":SEND, "plan":plan,
                "generation":{"max_output_tokens":100},
            }),
        )
        .await,
    )
}

fn principal(module_id: &str) -> Principal {
    Principal::Reserved {
        module_id: module_id.into(),
    }
}

async fn request(rig: &mut TierServeRig, channel: u16, method: &str, params: Value) -> Frame {
    rig.exchange(channel, json!({"method":method, "params":params}))
        .await
}

fn result(frame: Frame) -> Value {
    assert_eq!(
        frame.header.ty,
        FrameType::Response,
        "{}",
        tier_reply(&frame)
    );
    tier_reply(&frame)["result"].clone()
}

fn refused(frame: Frame, code: &str) {
    assert_eq!(frame.header.ty, FrameType::Error, "{}", tier_reply(&frame));
    assert_eq!(tier_reply(&frame)["code"], code, "{}", tier_reply(&frame));
}

async fn wait_completed(rig: &mut TierServeRig, run: &str) {
    let rig = tokio::sync::Mutex::new(rig);
    broca_test_support::wait_until(
        "summary is complete, without reading its result",
        || async {
            let state = result(
                rig.lock()
                    .await
                    .call("run.status", json!({"run_id":run}))
                    .await,
            );
            if state["state"] == "completed" {
                Ok(())
            } else {
                Err(state.to_string())
            }
        },
    )
    .await;
}

async fn readable_fate(rig: &mut TierServeRig, run: &str, receipt: &Value) {
    let answer = result(request(rig, OWNER, "run.result", json!({"run_id":run})).await);
    assert_eq!(answer["run_id"], run);
    assert_eq!(answer["state"], "completed", "{answer}");
    assert_eq!(answer["final_message"]["text"], "done", "{answer}");
    assert_eq!(answer["usage"]["input_tokens"], 2, "{answer}");
    assert_eq!(answer["usage"]["output_tokens"], 1, "{answer}");
    assert_eq!(
        result(request(rig, OWNER, "session.send_status", json!({"send_id":SEND})).await),
        *receipt
    );
}

#[tokio::test]
async fn billing_owner_unscoped_reads_only_settled_fate_after_parent_ended() {
    if !run_catalog_drift_child(&format!(
        "{CASE}billing_owner_unscoped_reads_only_settled_fate_after_parent_ended"
    )) || !broca_module::billing_owner::bills_linked_chats()
    {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    for cipher in Cipher::ALL {
        completed_summary(cipher).await;
    }
}

async fn completed_summary(cipher: Cipher) {
    let root = fresh_vault_root(&format!("ended-link-{}", cipher.label()));
    let peers = Peers::start(&root, None).await;
    peers
        .service
        .stamp
        .lock()
        .unwrap()
        .parent
        .as_mut()
        .unwrap()
        .owner = principal("parent-owner");
    let mut rig = peers
        .runner(&root, cipher, Some(peers.service.stamp()))
        .await;
    let describe = result(rig.call("role.describe", json!({})).await);
    assert!(describe["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .any(|g| g == "billing_owner"));
    let run = start_paid(&mut rig).await;
    wait_completed(&mut rig, &run).await;
    let view = rig
        .runtime
        .current_view(&rig.session)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view.head().cipher(), cipher);
    drop(view);
    let budget_before = peers.wait_hold_released().await;
    let receipt = result(
        rig.call("session.send_status", json!({"send_id":SEND}))
            .await,
    );
    assert_eq!(receipt["run_id"], run, "{receipt}");
    assert_eq!(peers.counts(), [1, 1, 1]);
    let questions = peers.budget.verdicts();
    assert!(questions
        .iter()
        .all(|q| q.agent_id.as_deref() == Some("summary-owner")
            && q.project_id.as_deref() == Some("summary-project")));
    let fork = result(rig.call("session.fork_prepare", json!({})).await);
    assert!(fork["fork_id"].is_string(), "{fork}");
    peers.parent_state(ParentState::Ended);
    rig.bind_session(OWNER, "session", Some(peers.child_owner()), None)
        .await;
    refused(
        request(
            &mut rig,
            OWNER,
            "session.fork_ask",
            json!({
                "fork_id":fork["fork_id"], "ask_id":"ask", "question":"may this fork spend?"
            }),
        )
        .await,
        "unknown_fork",
    );
    result(rig.call("session.head", json!({})).await); // The earlier stamped route keeps ordinary access.
    rig.close().await;

    let mut rig = peers.runner(&root, cipher, None).await;
    assert_eq!(rig.registry.slot_state(&rig.session), None);
    rig.bind_session(OWNER, "session", Some(peers.child_owner()), None)
        .await;
    let after_bind = peers.service.seen.load(Ordering::SeqCst);
    let before_reads = broca_module::registry::actor_opens();
    readable_fate(&mut rig, &run, &receipt).await;
    assert_eq!(rig.registry.slot_state(&rig.session), None);
    assert_eq!(broca_module::registry::actor_opens(), before_reads);
    assert_eq!(peers.service.seen.load(Ordering::SeqCst), after_bind);

    for (channel, who) in [
        (9, principal("summary-reader")),
        (10, principal("parent-owner")),
        (11, Principal::Direct),
        (12, principal("stranger")),
    ] {
        rig.bind_session(channel, "session", Some(who), None).await;
        for (method, params, code) in [
            ("run.result", json!({"run_id":run}), "scope_owner_mismatch"),
            (
                "session.send_status",
                json!({"send_id":SEND}),
                "unknown_send",
            ),
            ("session.release", json!({}), "scope_owner_mismatch"),
        ] {
            refused(request(&mut rig, channel, method, params).await, code);
        }
    }
    forbidden(&mut rig, &run).await;
    assert_eq!(peers.counts(), [1, 1, 1]);

    // Both an open and a normally parked writer answer the same stored fate.
    rig.registry.actor_for(&rig.session).await.unwrap();
    assert!(rig.registry.slot_state(&rig.session).is_some());
    readable_fate(&mut rig, &run, &receipt).await;
    broca_test_support::wait_until("summary actor parks", || async {
        rig.registry
            .slot_state(&rig.session)
            .map_or(Ok(()), |slot| Err(slot.to_owned()))
    })
    .await;
    let before_reads = broca_module::registry::actor_opens();
    readable_fate(&mut rig, &run, &receipt).await;
    assert_eq!(broca_module::registry::actor_opens(), before_reads);
    fallback_controls(&mut rig, &peers, &run).await;
    assert_eq!(peers.counts(), [1, 1, 1]);
    assert_eq!(peers.budget.exchanges(), budget_before);
    let release = result(request(&mut rig, OWNER, "session.release", json!({})).await);
    assert!(
        matches!(release["state"].as_str(), Some("pending" | "deleted")),
        "{release}"
    );
    if release["state"] == "deleted" {
        assert_eq!(
            result(request(&mut rig, OWNER, "session.release", json!({})).await),
            json!({"state":"absent"})
        );
    }
    assert_eq!(peers.counts(), [1, 1, 1]);
    assert_eq!(peers.budget.exchanges(), budget_before);
    rig.close().await;
    peers.finish().await;
    broca_test_support::remove_rig_dir(&root);
}

async fn forbidden(rig: &mut TierServeRig, run: &str) {
    for (method, params) in [
        (
            "session.send",
            json!({"send_id":"new","prompt":"do not send"}),
        ),
        ("session.read", json!({"from_ordinal":0})),
        ("session.head", json!({})),
        ("run.status", json!({"run_id":run})),
        ("session.subscribe", json!({"from":"live"})),
        ("session.warm", json!({"lineage_id":"unused"})),
        ("session.fork_prepare", json!({})),
        ("tools/call", json!({"name":"llm_complete","arguments":{}})),
        ("permissions.list", json!({})),
        ("role.describe", json!({})),
    ] {
        refused(
            request(rig, OWNER, method, params).await,
            "scope_owner_mismatch",
        );
    }
    refused(
        request(rig, OWNER, "send.status", json!({"send_id":SEND})).await,
        "unknown_send",
    );
    refused(
        request(rig, OWNER, "run.result", json!({"run_id":"not-this-run"})).await,
        "unknown_run",
    );
    refused(
        request(
            rig,
            OWNER,
            "session.send_status",
            json!({"send_id":"not-this-send"}),
        )
        .await,
        "unknown_send",
    );
}

async fn fallback_controls(rig: &mut TierServeRig, peers: &Peers, run: &str) {
    let before = peers.service.seen.load(Ordering::SeqCst);
    rig.bind_session(13, "another-chat", Some(peers.child_owner()), None)
        .await;
    refused(
        request(rig, 13, "run.result", json!({"run_id":run})).await,
        "unknown_run",
    );
    assert_eq!(peers.service.seen.load(Ordering::SeqCst), before);

    for (index, state) in [ParentState::Pending, ParentState::Linked]
        .into_iter()
        .enumerate()
    {
        let channel = 14 + index as u16;
        peers.parent_state(state);
        rig.bind_session(channel, "session", Some(peers.child_owner()), None)
            .await;
        result(request(rig, channel, "session.head", json!({})).await);
    }
    peers.parent_state(ParentState::Ended);
    for (channel, mode) in [(16, Describe::Missing), (17, Describe::Unanswered)] {
        *peers.service.describe.lock().unwrap() = mode;
        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            rig.bind_session(channel, "session", Some(peers.child_owner()), None),
        )
        .await
        .expect("bind stops waiting for the service");
        result(request(rig, channel, "session.head", json!({})).await);
    }
    assert_eq!(peers.service.seen.load(Ordering::SeqCst), before + 4);
    *peers.service.describe.lock().unwrap() = Describe::Stamp;
}

async fn wait_model(rig: &mut TierServeRig, peers: &Peers, run: &str) {
    let rig = tokio::sync::Mutex::new(rig);
    broca_test_support::wait_until("the model received the paid request", || async {
        rig.lock()
            .await
            .call("run.status", json!({"run_id":run}))
            .await;
        let count = peers.http.requests.lock().unwrap().len();
        if count == 1 {
            Ok(())
        } else {
            Err(format!("model requests: {count}"))
        }
    })
    .await;
    assert_eq!(peers.counts(), [1, 1, 1]);
}

async fn expect_revision(rig: &mut TierServeRig) -> Value {
    let head = result(rig.call("session.head", json!({})).await);
    let mut revision =
        json!({"incarnation":head["incarnation"],"history_version":head["history_version"]});
    if let Some(ordinal) = head.get("last_ordinal") {
        revision["last_ordinal"] = ordinal.clone();
    }
    revision
}

#[tokio::test]
async fn billing_owner_unscoped_release_keeps_active_run_guard() {
    if !run_catalog_drift_child(&format!(
        "{CASE}billing_owner_unscoped_release_keeps_active_run_guard"
    )) || !broca_module::billing_owner::bills_linked_chats()
    {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let root = fresh_vault_root("ended-release-guard");
    let (release, gate) = tokio::sync::oneshot::channel();
    let peers = Peers::start(&root, Some(gate)).await;
    let mut rig = peers
        .runner(&root, Cipher::None, Some(peers.service.stamp()))
        .await;
    let run = start_paid(&mut rig).await;
    wait_model(&mut rig, &peers, &run).await;
    let expect = expect_revision(&mut rig).await;
    peers.parent_state(ParentState::Ended);
    rig.bind_session(OWNER, "session", Some(peers.child_owner()), None)
        .await;
    refused(
        request(&mut rig, OWNER, "session.release", json!({"expect":expect})).await,
        "run_active",
    );
    assert_eq!(expect_revision(&mut rig).await, expect);
    release.send(()).unwrap();
    wait_completed(&mut rig, &run).await;
    peers.wait_hold_released().await;
    assert_eq!(peers.counts(), [1, 1, 1]);
    rig.close().await;
    peers.finish().await;
    broca_test_support::remove_rig_dir(&root);
}

#[cfg(all(debug_assertions, feature = "test-hooks", feature = "test-clock"))]
#[tokio::test]
async fn billing_owner_unscoped_recovery_does_not_repeat_paid_step() {
    const CRASH_ROOT: &str = "BROCA_TEST_ENDED_LINK_CRASH_ROOT";
    let name = format!("{CASE}billing_owner_unscoped_recovery_does_not_repeat_paid_step");
    if !run_catalog_drift_child_with(&name, |child| {
        child.env("BROCA_TEST_HOOKS_BILLING_OWNER_V1", "1");
        child.env("BROCA_TEST_HOOKS_SPEND_WAIT_V1", "1");
    }) {
        return;
    }
    assert!(broca_module::billing_owner::bills_linked_chats());
    let _catalog = install_queued_ultrafast_catalog();
    if let Some(root) = std::env::var_os(CRASH_ROOT) {
        let root = Path::new(&root);
        let (_release, gate) = tokio::sync::oneshot::channel();
        let peers = Peers::start(root, Some(gate)).await;
        let mut rig = peers
            .runner(root, Cipher::None, Some(peers.service.stamp()))
            .await;
        let run = start_paid(&mut rig).await;
        wait_model(&mut rig, &peers, &run).await;
        let records = rig.records().await;
        assert!(records
            .iter()
            .any(|r| matches!(r, Record::StepStart(step) if step.run_id == run)));
        assert!(!records
            .iter()
            .any(|r| matches!(r, Record::RunEnd(e) if e.run_id == run)));
        std::fs::write(root.join("run-writing"), run).unwrap();
        std::fs::rename(root.join("run-writing"), root.join("in-flight-run")).unwrap();
        // The parent kills this process while the provider still holds the first paid response.
        std::future::pending::<()>().await;
        return;
    }

    let root = fresh_vault_root("ended-link-interrupted");
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            &format!("executor::tests::{name}"),
            "--nocapture",
        ])
        .env(CRASH_ROOT, &root)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    broca_test_support::wait_until("the runner reached the charged in-flight step", || async {
        root.join("in-flight-run")
            .is_file()
            .then_some(())
            .ok_or_else(|| "still starting".to_owned())
    })
    .await;
    child.kill().await.unwrap();
    assert!(!child.wait().await.unwrap().success());
    let run = std::fs::read_to_string(root.join("in-flight-run")).unwrap();

    let peer_root = fresh_vault_root("ended-link-recovery-peers");
    let peers = Peers::start(&peer_root, None).await;
    peers.parent_state(ParentState::Ended);
    let now = broca_core::clock::epoch_millis().unwrap();
    let set_clock = |elapsed| {
        std::fs::write(
            root.join("test-clock"),
            json!({"now_ms": now + elapsed}).to_string(),
        )
        .unwrap();
    };
    set_clock(0);
    let retention = Peers::retention(&root);
    let clock = retention.clock.clone();
    let mut rig = peers
        .runner_with_retention(&root, Cipher::None, None, retention)
        .await;
    rig.bind_session(OWNER, "session", Some(peers.child_owner()), None)
        .await;
    refused(
        request(&mut rig, OWNER, "session.head", json!({})).await,
        "scope_owner_mismatch",
    );
    assert_eq!(rig.registry.slot_state(&rig.session), None);
    let opens = broca_module::registry::actor_opens();
    let rig = tokio::sync::Mutex::new(rig);
    let before = peers.service.seen.load(Ordering::SeqCst);
    // The second recovery observation can only be sent after the first started the ended-scope
    // wait. Drive the wire while waiting so the service's answers reach the recovering actor.
    broca_test_support::wait_until("the recovering run rechecks the ended scope", || async {
        let frame = request(
            &mut *rig.lock().await,
            OWNER,
            "run.result",
            json!({"run_id": run}),
        )
        .await;
        if peers.service.seen.load(Ordering::SeqCst) < before + 2 {
            return Err(tier_reply(&frame).to_string());
        }
        assert_eq!(frame.header.ty, FrameType::Error, "{}", tier_reply(&frame));
        Ok(())
    })
    .await;
    assert_eq!(peers.counts(), [0, 0, 0]);
    set_clock(60_000);
    clock.refresh().unwrap();
    broca_test_support::wait_until("the ended link settles the interrupted run", || async {
        let frame = request(
            &mut *rig.lock().await,
            OWNER,
            "run.result",
            json!({"run_id":run}),
        )
        .await;
        let reply = tier_reply(&frame);
        if reply["result"]["state"] == "error" {
            assert_eq!(reply["result"]["run_id"], run);
            assert_eq!(
                reply["result"]["error"]["provider_code"], "scope_ended",
                "{reply}"
            );
            Ok(())
        } else {
            Err(reply.to_string())
        }
    })
    .await;
    assert_eq!(broca_module::registry::actor_opens(), opens + 1);
    assert_eq!(
        peers.counts(),
        [0, 0, 0],
        "recovery cannot ask for routing, payment or a model"
    );
    rig.into_inner().close().await;
    peers.finish().await;
    broca_test_support::remove_rig_dir(&root);
    broca_test_support::remove_rig_dir(&peer_root);
}
