//! The trust id of the model list a run's settings came from, through the production executor:
//! frozen when the run starts, never shown to the model, and never changed afterwards.

use super::*;
use broca_catalog::{CatalogCache, CatalogSource, FusiformCatalogResponse};
use broca_module::executor::{StoreRunEnd, StoreRunError, StoreRunMode};
use broca_module_serve::account_routing::{RoutingReply, RoutingTransport};
use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_store::backend::MemoryBackend;
use broca_session_store::record::{Record, RunStart};
use broca_session_store::session::Session;
use serde_json::json;

#[cfg(feature = "test-clock")]
mod requests;

const A: &str = "b5c5d3e41310b47d2bf2e7e3663c8c4f";
const B: &str = "c6d6e4f52421c58e3c03f8f4774d9d50";
const V16: &str = broca_records::floor::CATALOG_TRUST_FEATURE;

/// A list whose one model takes `output` tokens, so a request shows which list it came from.
fn list(trust_id: Option<&str>, output: u64) -> Arc<CatalogCache> {
    list_of(trust_id, "deepseek", "@ai-sdk/openai-compatible", output)
}

/// [`list`] with its model under `provider`, on the wire that `npm` names.
fn list_of(trust_id: Option<&str>, provider: &str, npm: &str, output: u64) -> Arc<CatalogCache> {
    let row = json!({
        "existence": "present",
        "wire.npm": {"value": npm, "from": "test"},
        "wire.api": {"value": "https://provider.invalid/v1", "from": "test"},
        "limit.context": 32_000,
        "limit.output": output,
        "capability.attachment": false,
        "capability.reasoning": false,
        "capability.tool_call": true,
    });
    let cache = Arc::new(CatalogCache::empty());
    cache
        .install_for_test(
            FusiformCatalogResponse {
                trust_id: trust_id.map(str::to_owned),
                source: "test".into(),
                resolved_at_ms: 1,
                catalog_version: 1,
                models: [(
                    format!("{provider}/listed"),
                    serde_json::from_value(row).unwrap(),
                )]
                .into(),
                withheld: vec![],
                uncertain: vec![],
                wire_corrections: vec![],
            },
            CatalogSource::Fusiform,
        )
        .unwrap();
    cache
}

/// Routing that chooses its provider's API key for every run. When it holds a model list, it
/// first makes that the process's list, as a refresh that ends while an admission waits would.
#[derive(Default)]
struct RefreshingRouting(Mutex<Option<Arc<CatalogCache>>>);

#[async_trait::async_trait]
impl RoutingTransport for RefreshingRouting {
    async fn request(&self, body: Vec<u8>) -> RoutingReply {
        let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
        if request["method"] != "route.account_for" {
            return Ok(Ok(br#"{"result":{}}"#.to_vec()));
        }
        if let Some(next) = self.0.lock().unwrap().take() {
            broca_catalog::install_global_catalog_cache(next);
        }
        let provider = request["params"]["provider"].as_str().unwrap();
        let key = format!("apikey:{provider}");
        Ok(Ok(serde_json::to_vec(&json!({"result": {"account": {
            "provider": provider, "account_id": key, "credential_id": key, "method": "apikey",
        }}}))
        .unwrap()))
    }
}

struct Rig {
    root: std::path::PathBuf,
    vault: CapturingVaultDaemon,
    server: ResumeHttpFixture,
    routing: Arc<RefreshingRouting>,
    executor: Arc<LiveLoopExecutor>,
    parts: SharedParts,
}

impl Rig {
    async fn start(label: &str) -> Self {
        Self::start_with(label, resume_http_fixture().await, |executor| executor).await
    }

    async fn start_with(
        label: &str,
        server: ResumeHttpFixture,
        configure: impl FnOnce(LiveLoopExecutor) -> LiveLoopExecutor,
    ) -> Self {
        let root = fresh_vault_root(label);
        let vault = CapturingVaultDaemon::start(&root).await;
        let routing = Arc::new(RefreshingRouting::default());
        let executor = executor_with_vault_addressing(
            &root,
            &vault,
            Duration::from_secs(2),
            listed_credentials([("apikey:anthropic", "apikey:anthropic")]),
            supervised_broca_identity(),
        )
        .await
        .with_provider_overrides(runtime_overrides(&server.url))
        .with_routing(Arc::new(RoutingClient::new(
            routing.clone(),
            Default::default(),
        )));
        Self {
            root,
            vault,
            server,
            routing,
            executor: Arc::new(configure(executor)),
            parts: SharedParts::new(Box::new(MemoryParts::default())),
        }
    }

    fn request(&self, run_id: &str) -> broca_core::RunRequest {
        let mut req = drift_request(&self.root);
        req.run_id = broca_protocol::RunId(run_id.into());
        req.model = broca_protocol::ModelHandle::new("deepseek", "listed");
        req.input = vec![broca_protocol::Message::new(
            broca_protocol::Role::User,
            vec![broca_protocol::ContentBlock::Text {
                text: "hello".into(),
            }],
        )];
        req
    }

    async fn run(
        &self,
        session: &mut Session<&'static MemoryBackend>,
        run_id: &str,
        mode: StoreRunMode,
    ) -> StoreRunEnd {
        let mut req = self.request(run_id);
        if mode != StoreRunMode::Fresh {
            req.input.clear();
        }
        serve_store_run(&self.executor, session, &self.parts, req, mode).await
    }

    async fn completed(&self, session: &mut Session<&'static MemoryBackend>, run_id: &str) {
        let end = self.run(session, run_id, StoreRunMode::Fresh).await;
        assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
    }

    /// The bodies the provider received since the last call.
    fn sent(&self) -> Vec<Vec<u8>> {
        std::mem::take(&mut *self.server.requests.lock().unwrap())
            .into_iter()
            .map(|request| request.body)
            .collect()
    }

    async fn close(self) {
        self.vault.assert_healthy();
        drop(self.executor);
        drop(self.vault);
        std::fs::remove_dir_all(self.root).unwrap();
    }
}

async fn starts(session: &Session<&'static MemoryBackend>) -> Vec<RunStart> {
    session
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| match record {
            Record::RunStart(start) => Some(*start),
            _ => None,
        })
        .collect()
}

fn stored_id(start: &RunStart) -> Option<&str> {
    start.run_choices.as_ref().unwrap()["config"]
        .get("trust_id")
        .map(|id| id.as_str().unwrap())
}

/// The run started under `start`, cut before its first answer as a crash would leave it.
async fn cut_before_the_first_answer(
    session: &Session<&'static MemoryBackend>,
) -> Session<&'static MemoryBackend> {
    let mut prefix = Vec::new();
    for (_, record) in session.open_log_records().await.unwrap() {
        let started = matches!(record, Record::StepStart(_));
        prefix.push(record);
        if started {
            break;
        }
    }
    assert!(matches!(prefix.last(), Some(Record::StepStart(_))));
    let mut cut = store_session().await;
    cut.append(&prefix, true).await.unwrap();
    cut
}

fn max_tokens(body: &[u8]) -> serde_json::Value {
    let body: serde_json::Value = serde_json::from_slice(body).unwrap();
    let limit = &body["max_tokens"];
    assert!(limit.is_u64(), "{body}");
    limit.clone()
}

/// The same list with and without an id gives the same request bytes and the same stored setup.
/// The run on the marked one names the id beside its render config, and only its session needs
/// a build that knows it.
#[tokio::test]
async fn a_run_stores_its_list_id_and_sends_the_same_bytes_as_without_one() {
    if !run_catalog_drift_child(
        "model_list_id::a_run_stores_its_list_id_and_sends_the_same_bytes_as_without_one",
    ) {
        return;
    }
    let rig = Rig::start("list-id-bytes").await;
    let mut seen = Vec::new();
    for trust_id in [None, Some(A)] {
        let _list = install_catalog(list(trust_id, 4096));
        let mut session = store_session().await;
        rig.completed(&mut session, "first").await;
        let [start] = &starts(&session).await[..] else {
            panic!("one run started")
        };
        assert_eq!(stored_id(start), trust_id);
        let head = session.head().features.clone();
        assert_eq!(head.iter().any(|name| name == V16), trust_id.is_some());

        // Both replay after a crash, the one without an id as records did before ids existed.
        let mut cut = cut_before_the_first_answer(&session).await;
        let end = rig.run(&mut cut, "first", StoreRunMode::Resume).await;
        assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
        let sent = rig.sent();
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[1], sent[0], "the resume sends the same request");

        let config = broca_session_loop::run::run_config_of_start(start, &rig.parts).unwrap();
        assert_eq!(config.trust_id.as_deref(), trust_id);
        seen.push((
            sent,
            start.setup.clone(),
            start.render_identity.clone(),
            config.frozen_render_config,
        ));
    }
    assert_eq!(seen[1], seen[0]);
    rig.close().await;
}

/// A list replaced while the admission waits for routing changes nothing in that run: its
/// settings and its id are the first list's. The next run takes both from the new list.
#[tokio::test]
async fn a_list_replaced_during_admission_leaves_settings_and_id_together() {
    if !run_catalog_drift_child(
        "model_list_id::a_list_replaced_during_admission_leaves_settings_and_id_together",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let rig = Rig::start("list-id-race").await;
    let mut session = store_session().await;
    *rig.routing.0.lock().unwrap() = Some(list(Some(B), 2222));
    rig.completed(&mut session, "during").await;
    assert!(
        rig.routing.0.lock().unwrap().is_none(),
        "routing replaced the list while the admission waited"
    );
    rig.completed(&mut session, "after").await;
    let ids: Vec<_> = starts(&session)
        .await
        .iter()
        .map(|start| stored_id(start).map(str::to_owned))
        .collect();
    assert_eq!(ids, [Some(A.to_owned()), Some(B.to_owned())]);
    let limits: Vec<_> = rig.sent().iter().map(|body| max_tokens(body)).collect();
    assert_eq!(limits, [1111, 2222]);
    rig.close().await;
}

/// The prompt cache lifetime a run freezes follows its own list's wire, also when the next list
/// serves the model on a wire without cache markers.
#[tokio::test]
async fn a_list_replaced_during_admission_leaves_the_cache_lifetime() {
    if !run_catalog_drift_child(
        "model_list_id::a_list_replaced_during_admission_leaves_the_cache_lifetime",
    ) {
        return;
    }
    let rig = Rig::start("list-id-cache").await;
    let mut frozen = Vec::new();
    for replaced in [false, true] {
        let _list = install_catalog(list_of(Some(A), "anthropic", "@ai-sdk/anthropic", 4096));
        let chat = list_of(Some(B), "anthropic", "@ai-sdk/openai-compatible", 4096);
        *rig.routing.0.lock().unwrap() = replaced.then_some(chat);
        let mut session = store_session().await;
        let mut req = rig.request("cached");
        req.model = broca_protocol::ModelHandle::new("anthropic", "listed");
        let auth = broca_protocol::AuthRequest {
            method: "apikey".into(),
            account: None,
            pool: None,
            credential_id: None,
        };
        let end = serve_store_run_with_control(
            &rig.executor,
            &mut session,
            &rig.parts,
            req,
            StoreRunMode::Fresh,
            Default::default(),
            Some(auth),
        )
        .await;
        assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
        assert!(rig.routing.0.lock().unwrap().is_none());
        let start = starts(&session).await.remove(0);
        let config = broca_session_loop::run::run_config_of_start(&start, &rig.parts).unwrap();
        assert_eq!(config.trust_id.as_deref(), Some(A));
        frozen.push(config.frozen_render_config["cache"].clone());
    }
    assert!(frozen[0].is_object(), "{}", frozen[0]);
    assert_eq!(frozen[1], frozen[0]);
    rig.close().await;
}

/// A first message right after a start without a saved list is refused as it always was, and
/// writes nothing. A list that arrives while an admission waits is the one that run uses.
#[tokio::test]
async fn a_first_message_without_a_list_is_refused_and_uses_the_list_that_arrives() {
    if !run_catalog_drift_child(
        "model_list_id::a_first_message_without_a_list_is_refused_and_uses_the_list_that_arrives",
    ) {
        return;
    }
    let empty = Arc::new(CatalogCache::empty());
    let unavailable = empty.snapshot().err().unwrap().to_string();
    let _list = install_catalog(empty);
    let rig = Rig::start("list-id-empty").await;
    let mut session = store_session().await;
    let end = rig.run(&mut session, "early", StoreRunMode::Fresh).await;
    match end.result {
        Err(StoreRunError::Admission(RunError::Config(message))) => {
            assert_eq!(message, unavailable);
        }
        other => panic!("a run without a list must be refused: {other:?}"),
    }
    assert!(starts(&session).await.is_empty());
    assert!(rig.sent().is_empty());

    *rig.routing.0.lock().unwrap() = Some(list(Some(A), 1111));
    rig.completed(&mut session, "arrives").await;
    let started = starts(&session).await;
    assert_eq!(started.iter().map(stored_id).collect::<Vec<_>>(), [Some(A)]);
    assert_eq!(max_tokens(&rig.sent()[0]), 1111);
    rig.close().await;
}

/// With an older catalog answering, its list has no id and other settings. A run frozen under a
/// list with an id resumes with its own bytes, and its stored start keeps the id and settings. A
/// new run then takes the older catalog's settings and stores no id.
#[tokio::test]
async fn frozen_work_keeps_its_id_and_settings_under_an_older_catalog() {
    if !run_catalog_drift_child(
        "model_list_id::frozen_work_keeps_its_id_and_settings_under_an_older_catalog",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let rig = Rig::start("list-id-legacy").await;
    let mut session = store_session().await;
    rig.completed(&mut session, "frozen").await;
    let [before] = &rig.sent()[..] else {
        panic!("one request")
    };
    let mut cut = cut_before_the_first_answer(&session).await;
    let frozen = starts(&cut).await;

    let _legacy = install_catalog(list(None, 2222));
    let end = rig.run(&mut cut, "frozen", StoreRunMode::Resume).await;
    assert_eq!(end.result.unwrap().reason, RunFinishReason::Completed);
    assert_eq!(rig.sent(), std::slice::from_ref(before));
    assert_eq!(starts(&cut).await, frozen, "the start is never rewritten");
    let run = cut.operations.run.as_ref().unwrap();
    // What a warm, a fork and the next resume read the run's settings from.
    let config = broca_session_loop::run::run_config_of_run(run, &rig.parts).unwrap();
    assert_eq!(config.trust_id.as_deref(), Some(A));
    assert_eq!(config.frozen_render_config["max_output_tokens"], 1111);

    rig.completed(&mut cut, "next").await;
    let started = starts(&cut).await;
    assert_eq!(
        started.iter().map(stored_id).collect::<Vec<_>>(),
        [Some(A), None]
    );
    assert_eq!(max_tokens(&rig.sent()[0]), 2222);
    rig.close().await;
}

/// A run already frozen may still take a lower service level, or the model id behind one, from the
/// list it was frozen under, never from another one. A run without an id is judged as before.
#[test]
fn a_frozen_run_takes_no_setting_from_another_list() {
    let mut run = broca_core::import::import_marker_config("digest", 0);
    for (loaded, frozen, may_read) in [
        (Some(A), Some(A), true),
        (Some(B), Some(A), false),
        (None, Some(A), false),
        (Some(A), None, true),
        (None, None, true),
    ] {
        let _list = install_catalog(list(loaded, 4096));
        run.trust_id = frozen.map(str::to_owned);
        let read = AdmissionList::default().for_run(&run).is_some();
        assert_eq!(read, may_read, "loaded {loaded:?}, frozen {frozen:?}");
    }
}

/// The id is no part of a send's identity: the same send records the same digest under either
/// list, and its keyed retry after the list changed is answered with the run it already started.
#[tokio::test]
async fn a_keyed_retry_after_the_list_changed_is_the_same_send() {
    use broca_module::session_cmd::{LineageCmd, LineageStatus, SendKey, SendOutcome};
    if !run_catalog_drift_child(
        "model_list_id::a_keyed_retry_after_the_list_changed_is_the_same_send",
    ) {
        return;
    }
    let rig = Rig::start("list-id-retry").await;
    let mut digests = Vec::new();
    for (first, second) in [(A, B), (B, A)] {
        let _first = install_catalog(list(Some(first), 4096));
        let actor = broca_module::store_actor::StoreActor::new(
            broca_protocol::BindIdentity::new("/project", "test", "session"),
            store_session().await,
            rig.executor.clone(),
            Box::new(rig.parts.clone()),
        );
        let (commands, receiver) = mpsc::unbounded_channel();
        let served = tokio::spawn(actor.serve(receiver));
        let send = || {
            let (reply, answer) = tokio::sync::oneshot::channel();
            commands
                .send(LineageCmd::Send {
                    send: broca_module::session_cmd::ActorSend {
                        opening_agent_id: None,
                        list_wait: Default::default(),
                        session_class: None,
                        retention: None,
                        stop_sequences_named: false,
                        conversation_key: None,
                        title: None,
                        run_id: Some(broca_protocol::RunId("keyed".into())),
                        request: Box::new(
                            serde_json::from_value(json!({
                                "model": {"provider_module_id": "deepseek", "model_id": "listed"},
                                "input": [{"role": "user",
                                    "content": [{"type": "text", "text": "hello"}]}],
                                "tools": [], "auth": {"method": "apikey"},
                            }))
                            .unwrap(),
                        ),
                        kind: broca_module::executor::RunKind::FreshOrResume,
                        key: SendKey::SendId("key".into()),
                        skip_materialization: false,
                        delivery: broca_protocol::Delivery::Queue,
                        plan: None,
                        order: None,
                    },
                    reply,
                })
                .unwrap();
            answer
        };
        let started = send().await.unwrap();
        assert!(matches!(started, SendOutcome::Active { .. }), "{started:?}");
        broca_test_support::wait_until("the keyed run ends", || async {
            let (reply, answer) = tokio::sync::oneshot::channel();
            commands.send(LineageCmd::Status { reply }).unwrap();
            match answer.await.unwrap() {
                LineageStatus::Idle => Ok(()),
                _ => Err("still active".into()),
            }
        })
        .await;

        let _second = install_catalog(list(Some(second), 2222));
        let retried = send().await.unwrap();
        assert!(
            matches!(&retried, SendOutcome::Finished { run_id, .. } if run_id.0 == "keyed"),
            "{retried:?}"
        );
        assert_eq!(rig.sent().len(), 1, "the retry sends nothing");
        drop(commands);
        let session = served.await.unwrap();
        let [start] = &starts(&session).await[..] else {
            panic!("one run started")
        };
        assert_eq!(stored_id(start), Some(first));
        digests.push(start.request_identity_digest.clone().unwrap());
    }
    assert_eq!(digests[0], digests[1]);
    rig.close().await;
}
