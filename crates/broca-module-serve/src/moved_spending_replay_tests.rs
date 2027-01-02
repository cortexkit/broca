//! Once a run switches accounts, routing can refuse its next admission at a spending limit.
//! Reopen the resulting pause and prove that the executor repeats that admission request,
//! not the first one or a new request based on the latest account list.

use super::*;
use broca_session_store::record::AuthRefrozen;

const MODEL: &str = "test-standard-only";
/// The key routing first admitted the run on.
const FIRST_KEY: &str = OPENAI_ALIAS_KEY;
/// The second key, chosen after the first key reached its quota.
const MOVED_KEY: &str = "apikey:openai:fixture-c";

/// The router must support account changes before a moved run asks for a new admission.
struct MovingRoute(Route);

#[async_trait::async_trait]
impl RoutingTransport for MovingRoute {
    async fn capability(
        &self,
        _name: &str,
    ) -> broca_module_serve::routing_capabilities::CapabilitySupport {
        broca_module_serve::routing_capabilities::CapabilitySupport::Declared
    }

    async fn service_tier_supported(&self) -> Result<bool, String> {
        Ok(true)
    }

    async fn request(&self, body: Vec<u8>) -> RoutingReply {
        self.0.request(body).await
    }
}

/// Routing's approval of the run's admission on `credential`, at no particular service tier.
fn approved(credential: &str) -> RoutingReply {
    Ok(Ok(serde_json::to_vec(&json!({"result": {
        "admission": {"id": RUN, "state": "admitted"},
        "account": {"provider": OPENAI_ALIAS, "account_id": credential,
            "credential_id": credential, "method": "apikey"},
        "pin": {"id": "approved-pin", "generation": 1, "affinity_expires_at_ms": NOW,
            "admission_valid_until_ms": NOW, "lease_valid_until_ms": NOW, "mode": "admit"},
        "reason": {"code": "headroom", "decision_id": format!("decision-{credential}"),
            "policy_version": "fixture-policy", "quota_age_band": "fresh"},
    }}))
    .unwrap()))
}
/// The stand-ins every process of the test shares: the vault, which lists both keys, routing and
/// the session's parts store.
struct MovedRig {
    root: std::path::PathBuf,
    vault: CapturingVaultDaemon,
    routing: Arc<Routing>,
    parts: broca_session_loop::parts::SharedParts,
    /// The name of the vault's view of the keys that the next process starts with. Routing gets
    /// it with the candidates of each question, so it tells questions from different processes
    /// apart.
    view: Mutex<&'static str>,
}

impl MovedRig {
    async fn start(label: &str) -> Self {
        let root = fresh_vault_root(label);
        let vault = CapturingVaultDaemon::start(&root).await;
        Self {
            root,
            vault,
            routing: Arc::new(Routing::default()),
            parts: broca_session_loop::parts::SharedParts::new(Box::new(
                broca_session_loop::parts::MemoryParts::default(),
            )),
            view: Mutex::new("before-crash-view"),
        }
    }

    /// A newly started process's executor, sending model calls to `http`.
    async fn executor(&self, http: &ResumeHttpFixture) -> LiveLoopExecutor {
        let listing = Arc::new(ListingCache::default());
        let mut moved_row = openai_alias_row(OPENAI_ALIAS, &["openai"]);
        moved_row["id"] = json!(MOVED_KEY);
        listing.store(broca_subc::vault::ScopedList {
            credentials: [openai_alias_row(OPENAI_ALIAS, &["openai"]), moved_row]
                .into_iter()
                .map(|row| serde_json::from_value(row).unwrap())
                .collect(),
            grants: 1,
            grant_tuples: vec![],
            view: (*self.view.lock().unwrap()).into(),
        });
        executor_with_vault_addressing(
            &self.root,
            &self.vault,
            Duration::from_secs(2),
            listing,
            supervised_broca_identity(),
        )
        .await
        .with_routing(Arc::new(RoutingClient::new(
            Arc::new(MovingRoute(Route {
                routing: self.routing.clone(),
                scope: None,
            })),
            Default::default(),
        )))
        .with_provider_overrides(
            broca_module_serve::provider_overrides::ProviderOverrides::parse(
                &json!({"providers": {"openai": {"base_url": http.url}}}).to_string(),
            )
            .unwrap(),
        )
    }

    fn request(&self) -> broca_core::RunRequest {
        let mut req = drift_request(&self.root);
        req.run_id = broca_protocol::RunId(RUN.into());
        req.model = broca_protocol::request::ModelHandle::new(OPENAI_ALIAS, MODEL);
        req.generation.max_output_tokens = Some(100);
        req.input = vec![broca_protocol::Message::new(
            broca_protocol::Role::User,
            vec![broca_protocol::ContentBlock::Text {
                text: "hello".into(),
            }],
        )];
        req
    }

    /// A fresh job is cut at the first durable start. Every other job runs to completion.
    async fn run(
        &self,
        session: &mut Session<&'static MemoryBackend>,
        mode: StoreRunMode,
        http: &ResumeHttpFixture,
        owner: Arc<Owner>,
    ) -> Option<StoreRunEnd> {
        let executor = self.executor(http).await;
        let req = self.request();
        let budget = Arc::new(RunBudget::new(owner, req.session.clone()));
        let backend: &'static MemoryBackend = session.backend();
        let mut index = broca_module::store_media::SessionIndex::new(&*session, Some(backend));
        index.open(session, &self.parts).await;
        let (media_sent, media) = tokio::sync::oneshot::channel();
        let _ = media_sent.send(index.for_run());
        let (writer, mut link) = broca_session_loop::shared::ActorWriter::new(session, None);
        let job = StoreRunJob {
            spend_budget: Some(budget),
            req,
            // Only the send names its method; the store actor's resumes and rechecks carry none.
            auth: (mode == StoreRunMode::Fresh).then(|| broca_protocol::AuthRequest {
                method: "apikey".into(),
                account: None,
                pool: None,
                credential_id: None,
            }),
            control: Default::default(),
            writer,
            parts: Box::new(self.parts.clone()),
            mode,
            media: Some(media),
            queued_service_tier: None,
            list_wait: None,
            keep_warm: None,
        };
        let (out, mut events) = mpsc::channel(256);
        let drain = tokio::spawn(async move { while events.recv().await.is_some() {} });
        let run = executor.execute_on_store(job, out);
        let mut own_parts = self.parts.clone();
        let actor = async {
            while let Some(request) = link.next().await {
                let mut writer = broca_session_loop::durable::Durable::<
                    _,
                    broca_session_loop::durable::SetupParts<&'static MemoryBackend>,
                > {
                    writer: &mut *session,
                    parts: &mut own_parts,
                    store: None,
                    media: None,
                };
                link.serve(&mut writer, request).await;
                // The run cannot observe the write reply until the next poll. Stop driving it
                // here so this fixture never sends a request before the simulated restart.
                if mode == StoreRunMode::Fresh
                    && session
                        .operations
                        .run
                        .as_ref()
                        .is_some_and(|run| run.start.is_some() && run.finished.is_none())
                {
                    return;
                }
            }
            std::future::pending::<()>().await;
        };
        let end = tokio::time::timeout(Duration::from_secs(60), async move {
            tokio::select! {
                end = run => Some(end),
                () = actor => None,
            }
        })
        .await
        .expect("executor completes or reaches the requested cut");
        drain.await.unwrap();
        end
    }
}

async fn reopened(backend: MemoryBackend) -> Session<&'static MemoryBackend> {
    super::Rig::reopened(Box::leak(Box::new(backend))).await
}

async fn records(session: &Session<&'static MemoryBackend>) -> Vec<(u64, Record)> {
    session.records_from(1).await.unwrap()
}

async fn latest_pause(session: &Session<&'static MemoryBackend>) -> (u64, Pause) {
    records(session)
        .await
        .into_iter()
        .rev()
        .find_map(|(seq, record)| match record {
            Record::Pause(pause) => Some((seq, pause)),
            _ => None,
        })
        .expect("the run paused")
}

/// The kinds of the session's records after `seq`, in log order.
async fn kinds_after(session: &Session<&'static MemoryBackend>, seq: u64) -> Vec<&'static str> {
    records(session)
        .await
        .into_iter()
        .filter(|(at, _)| *at > seq)
        .map(|(_, record)| match record {
            Record::RunStart(_) => "start",
            Record::Pause(_) => "pause",
            Record::Resumed(_) => "resumed",
            Record::AuthRefrozen(_) => "auth_refrozen",
            Record::StepStart(_) => "step_start",
            Record::RunEnd(_) => "end",
            _ => "other",
        })
        .collect()
}

async fn run_starts(session: &Session<&'static MemoryBackend>) -> usize {
    records(session)
        .await
        .iter()
        .filter(|(_, record)| matches!(record, Record::RunStart(_)))
        .count()
}

async fn cut_after_recorded_move(
    rig: &MovedRig,
    http: &ResumeHttpFixture,
) -> Session<&'static MemoryBackend> {
    // Freeze the first account and provider address, then drop the job before the first step.
    rig.routing.answer(approved(FIRST_KEY));
    let mut session = store_session().await;
    let cut = rig
        .run(&mut session, StoreRunMode::Fresh, http, Arc::default())
        .await;
    assert!(cut.is_none(), "the first job was cut at its durable start");
    assert!(http.requests.lock().unwrap().is_empty());
    let mut session = reopened(session.backend().snapshot()).await;
    let start = records(&session)
        .await
        .into_iter()
        .find_map(|(_, record)| match record {
            Record::RunStart(start) => Some(start),
            _ => None,
        })
        .expect("the run started");

    // An AuthRefrozen outside a Resumed batch records an account switch. Seed that state and
    // the restart pause that follows it, leaving the spending pause to the production code.
    let mut moved = start.auth_selection.clone().expect("routing chose its key");
    moved["credential_id"] = json!(MOVED_KEY);
    moved["resolved_credential_id"] = json!(MOVED_KEY);
    moved["account_ref"] = json!(MOVED_KEY);
    moved["account_decision"]["decision_id"] = json!("decision-moved");
    moved["account_decision"]["routed_ref"] = json!(
        cortexkit_role_llm_runner::step_events::account_ref(MOVED_KEY, MOVED_KEY)
    );
    broca_session_loop::writer::Writer::append(
        &mut session,
        &[Record::AuthRefrozen(AuthRefrozen {
            replaces: None,
            run_id: RUN.into(),
            ts_ms: Some(NOW),
            auth_selection: moved,
        })],
        true,
    )
    .await
    .unwrap();
    broca_session_loop::writer::Writer::append(
        &mut session,
        &[Record::Pause(Pause {
            run_id: RUN.into(),
            reason: PauseReason::Restart,
            ts_ms: Some(NOW),
            error: None,
            account_limit: None,
            spend_limit: None,
            unsettled: None,
            routing_admission: None,
        })],
        true,
    )
    .await
    .unwrap();
    session
}

#[tokio::test]
async fn spending_placement_changed_ends_the_restart_without_using_either_account() {
    if !run_catalog_drift_child("saved_admission::recorded::moved_spending_replay::spending_placement_changed_ends_the_restart_without_using_either_account") {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let rig = MovedRig::start("moved-approval-dispute").await;
    let http = resume_http_fixture().await;
    let session = cut_after_recorded_move(&rig, &http).await;
    *rig.view.lock().unwrap() = "after-restart-view";
    let mut session = reopened(session.backend().snapshot()).await;
    let first = records(&session).await.last().unwrap().0;
    let reads = rig.vault.requests().len();
    let routes = rig.routing.asked().len();
    rig.routing.answer(Ok(Err(
        br#"{"code":"account_unservable","detail":{"reason":"spending_placement_changed"}}"#
            .to_vec(),
    )));
    let owner = Arc::new(Owner::default());
    let result = rig
        .run(&mut session, StoreRunMode::Resume, &http, owner.clone())
        .await
        .unwrap()
        .result
        .unwrap();
    assert_eq!(result.reason, RunFinishReason::Error);
    assert!(result.paused.is_none());
    assert_eq!(rig.routing.asked().len(), routes + 1);
    assert!(!rig.vault.requests()[reads..]
        .iter()
        .any(|(method, _)| method == "credential.get_scoped"));
    assert!(http.requests.lock().unwrap().is_empty());
    assert!(owner.verdicts.lock().unwrap().is_empty());
    assert!(owner.released.lock().unwrap().is_empty());
    assert_eq!(kinds_after(&session, first).await, ["end"]);
    assert_eq!(
        session
            .operations
            .run
            .as_ref()
            .unwrap()
            .end_error
            .as_ref()
            .unwrap()["cause"],
        "spending_placement_changed"
    );
    rig.vault.assert_healthy();
    let _ = std::fs::remove_dir_all(&rig.root);
}

/// The account switch is fixture data. The live executor writes the spending pause itself,
/// then replays its saved request after another reopen. Only the approved account can send.
#[tokio::test]
async fn a_moved_runs_refused_readmission_is_replayed_after_a_reopen_and_sends_once() {
    if !run_catalog_drift_child(
        "saved_admission::recorded::moved_spending_replay::a_moved_runs_refused_readmission_is_replayed_after_a_reopen_and_sends_once",
    ) {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let rig = MovedRig::start("moved-spending-replay").await;
    let http = resume_http_fixture().await;
    let mut session = cut_after_recorded_move(&rig, &http).await;
    let (restart_seq, _) = latest_pause(&session).await;

    // The restarted process resumes the moved run under a newer view of the keys; routing refuses
    // its readmission.
    *rig.view.lock().unwrap() = "after-restart-view";
    let owner = Arc::new(Owner::default());
    rig.routing.answer(spend_refusal(20));
    let end = rig
        .run(&mut session, StoreRunMode::Resume, &http, owner.clone())
        .await
        .unwrap();
    assert_eq!(
        end.result.unwrap().paused,
        Some(PauseReason::SpendLimit),
        "the refused readmission parks the run"
    );
    let asked = rig.routing.asked();
    assert_eq!(asked.len(), 2, "the admission, then the readmission");
    let readmission = asked[1].1.clone();
    assert_eq!(readmission["admission_id"], RUN);
    assert_eq!(readmission["mode"], "admit");
    assert!(readmission.get("service_tier").is_none(), "{readmission}");
    assert_eq!(
        readmission["candidates"]["view_digest"], "after-restart-view",
        "the readmission is the restarted process's own question"
    );
    assert_eq!(asked[0].1["candidates"]["view_digest"], "before-crash-view");
    assert_eq!(
        kinds_after(&session, restart_seq).await,
        ["pause"],
        "the resume wrote only its pause: no start, refreeze, resume record or step"
    );
    assert_eq!(run_starts(&session).await, 1);
    let (pause_seq, pause) = latest_pause(&session).await;
    assert_eq!(pause.run_id, RUN);
    assert_eq!(pause.reason, PauseReason::SpendLimit);
    let spend = pause.spend_limit.as_ref().unwrap();
    assert_eq!(spend.question, SpendLimitQuestion::RoutingAdmission);
    assert_eq!(spend.request_id, RUN);
    assert_eq!(spend.detail.card_id.as_deref(), Some("example-card"));
    assert!(http.requests.lock().unwrap().is_empty(), "no model call");
    assert!(
        owner.verdicts.lock().unwrap().is_empty(),
        "no step was priced"
    );

    // The session reopens from storage: the pause read back keeps the refused readmission.
    let mut session = reopened(session.backend().snapshot()).await;
    let (reopened_seq, reopened_pause) = latest_pause(&session).await;
    assert_eq!(reopened_seq, pause_seq);
    assert_eq!(reopened_pause.spend_limit, pause.spend_limit);
    let saved = reopened_pause
        .validated_routing_admission(false)
        .unwrap()
        .expect("the moved run's pause keeps the refused request");
    assert_eq!(
        saved.params_json(),
        readmission,
        "exactly the readmission routing refused"
    );
    assert_eq!(saved.auth_method, AuthMethod::ApiKey);
    assert_eq!(
        saved.conversation_key_source,
        broca_records::record::ConversationKeySource::Inherited
    );

    // A new process, with a newer view of the keys again, rechecks the pause, and routing
    // approves the key the run moved to.
    *rig.view.lock().unwrap() = "recheck-view";
    let owner = Arc::new(Owner::default());
    let vault_before = rig.vault.requests().len();
    rig.routing.answer(approved(MOVED_KEY));
    let end = rig
        .run(
            &mut session,
            StoreRunMode::RecheckSpendLimit,
            &http,
            owner.clone(),
        )
        .await
        .unwrap();
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
    let asked = rig.routing.asked();
    assert_eq!(asked.len(), 3, "the recheck asked once");
    assert_eq!(
        asked[2].1, readmission,
        "the recheck replays the saved request rather than asking under its own view"
    );

    let body: Value = {
        let sent = http.requests.lock().unwrap();
        assert_eq!(sent.len(), 1, "one model call, after the approval");
        serde_json::from_slice(&sent[0].body).unwrap()
    };
    assert_eq!(body["model"], MODEL);
    assert!(
        body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["role"] == "user" && message["content"] == "hello"),
        "{body}"
    );
    let read: Vec<Value> = rig.vault.requests()[vault_before..]
        .iter()
        .filter(|(method, _)| method == "credential.get_scoped")
        .map(|(_, params)| params["credential_id"].clone())
        .collect();
    assert!(read.contains(&json!(MOVED_KEY)), "{read:?}");
    assert!(!read.contains(&json!(FIRST_KEY)), "{read:?}");

    let after = kinds_after(&session, pause_seq).await;
    assert!(
        !after.contains(&"start") && !after.contains(&"pause"),
        "no second start or pause: {after:?}"
    );
    assert_eq!(after.iter().filter(|kind| **kind == "resumed").count(), 1);
    assert_eq!(after.last(), Some(&"end"));
    assert_eq!(run_starts(&session).await, 1);
    rig.vault.assert_healthy();
    let _ = std::fs::remove_dir_all(&rig.root);
}
