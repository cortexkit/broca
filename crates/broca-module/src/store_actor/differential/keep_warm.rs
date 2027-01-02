//! Keep-warm on a session kept in the session store, through the module's registry.
//!
//! The module runs a scripted model whose transport notes each request it sends on the seal its
//! run gives it, as the real transport does. The model's frozen render config is a first-party
//! Anthropic one with one-hour cache markers, so the session's cache policy allows a warm, read
//! with the provider families' own rules, as the serving layer installs them. A send whose
//! keep-warm is `auto` calls a tool, which is held while the scheduler warms: the warm re-sends
//! the request the run's transport last sent, and its record goes in the session.

use std::sync::{atomic::AtomicUsize, Arc, Mutex};

use async_trait::async_trait;
use broca_core::{FileLeaseStore, OutputEvent};
use broca_protocol::{BindIdentity, RunId};
use broca_session_store::keys::Cipher;
use broca_session_store::record::Record;
use tokio::sync::{mpsc, Notify};

use super::warm::{warmable, FamilyDeclarer};
use super::{request, IDLE};
use crate::actor::{LineageStatus, SendKey, SendOutcome};
use crate::executor::{RunExecutor, RunKind, StoreRunEnd, StoreRunJob, WarmError, WarmJob};
use crate::registry::LineageRegistry;

cipher_tests!(
    a_keep_warm_resends_the_last_request_and_records_it_alike,
    in_turn_warm_records_the_live_requests_credit_estimate,
    keep_warm_step_events_match
);

mod resumed;

/// How long after a request a warm of its cache is sent: short, so the tool wait sees one.
const WARM_AFTER_MS: u64 = 200;

/// The new loop with a provider scripted to answer one warm. Its price makes that warm consume
/// the entire `auto` budget, so a delayed tool release cannot start a second provider request.
struct Loops {
    store: crate::store_actor::tests::LoopExecutor,
    /// The bytes of each warm sent.
    sent: Arc<Mutex<Vec<Vec<u8>>>>,
    warm_timing_calls: Arc<AtomicUsize>,
    quote_after_send: Arc<Notify>,
    /// Whether every warm, once its bytes are noted in `sent`, hangs as a request still in
    /// flight.
    hangs: bool,
}

#[async_trait]
impl RunExecutor for Loops {
    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        out: mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        self.store.execute_on_store(job, out).await
    }

    fn warm_costs(
        &self,
        _config: &broca_records::record::RunConfig,
        _prefix_tokens: u64,
        _ttl_ms: u64,
    ) -> Result<broca_core::keep_warm::WarmCosts, String> {
        if !self.sent.lock().unwrap().is_empty() {
            self.quote_after_send.notify_one();
        }
        Ok(broca_core::keep_warm::WarmCosts {
            warm: 0.01,
            bust: 0.01,
        })
    }

    fn warm_after_send_ms(&self, _config: &broca_records::record::RunConfig) -> Option<u64> {
        self.warm_timing_calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Some(WARM_AFTER_MS)
    }

    async fn warm(&self, job: WarmJob) -> crate::executor::WarmResult {
        let crate::executor::WarmBase::InFlight(sent) = job.base else {
            panic!("a warm while the run waits re-sends the bytes its transport sent");
        };
        let first = {
            let mut warms = self.sent.lock().unwrap();
            warms.push(sent.bytes().to_vec());
            warms.len() == 1
        };
        if !first || self.hangs {
            std::future::pending::<()>().await;
        }
        let id = if let Some(hook) = &job.attempt_hook {
            Some(
                hook.before_send(
                    broca_core::run::PhysicalSend {
                        attempt: 0,
                        send_index: 1,
                        endpoint_host: "api.anthropic.com".into(),
                        model_sent: job.config.model.model_id.clone(),
                        request_body_bytes: sent.bytes().len() as u64,
                        compressed: false,
                        account_ref: None,
                        auth_refreshed: false,
                        speed_requested: None,
                        warm: Some(broca_core::cache_warm::WarmSendPolicy {
                            provider: None,
                            ttl_ms: Some(3_600_000),
                            auth_refreshed: false,
                        }),
                    },
                    Default::default(),
                )
                .await
                .map_err(|e| WarmError::Provider(Box::new(e)))?,
            )
        } else {
            None
        };
        let sent = broca_core::WarmSent {
            request_body_bytes: Some(sent.bytes().len() as u64),
            warm_body_sha256: broca_core::render::request_digest_hex(sent.bytes()),
            sent_at_ms: crate::actor::epoch_ms(),
            usage: broca_protocol::Usage {
                input_tokens: Some(3),
                cached_input_tokens: Some(1_000),
                ..Default::default()
            },
            provider_paid_credits: None,
            served_account_ref: None,
            ratelimit_headers: Vec::new(),
            http_status: 200,
        };
        if let (Some(hook), Some(id)) = (job.attempt_hook, id) {
            hook.warm_finished(
                id,
                broca_records::record::AttemptEnvelope {
                    sent: broca_records::record::AttemptSent::Yes,
                    outcome: broca_records::record::BillingAttemptOutcome::Complete,
                    sent_at_ms: Some(sent.sent_at_ms),
                    finished_at_ms: Some(crate::actor::epoch_ms()),
                    usage: Some(sent.usage),
                    ..Default::default()
                },
                Some(sent.clone()),
                sent.warm_body_sha256.clone(),
            )
            .await
            .map_err(|e| WarmError::Provider(Box::new(e)))?;
        }
        Ok((sent, None))
    }
}

/// One module over a scratch state root, with its session's keep-warm send held in its tool
/// call until released.
struct Side {
    dir: std::path::PathBuf,
    registry: LineageRegistry,
    runtime: Arc<crate::store_open::StoreRuntime>,
    key: BindIdentity,
    sent: Arc<Mutex<Vec<Vec<u8>>>>,
    warm_timing_calls: Arc<AtomicUsize>,
    quote_after_send: Arc<Notify>,
    /// Signalled when the tool call is dispatched, and what releases it.
    tool: (Arc<Notify>, Arc<Notify>),
}

impl Drop for Side {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// A module whose sessions the store creates in mode `cipher`.
async fn side(cipher: Cipher) -> Side {
    side_events(cipher, None).await
}

async fn side_events(cipher: Cipher, events: Option<Arc<crate::step_events::StepEvents>>) -> Side {
    side_with(cipher, events, false, None).await
}

/// [`side_events`], whose warms hang in flight when `hangs`.
async fn side_with(
    cipher: Cipher,
    events: Option<Arc<crate::step_events::StepEvents>>,
    hangs: bool,
    selection: Option<broca_records::record::AuthSelection>,
) -> Side {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let dir = broca_test_support::scratch_root().join(format!(
        "store-keep-warm-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let steps = || {
        let mut tool = crate::store_actor::tests::read_step("a1");
        if events.is_some() {
            tool.insert(0, successful_attempt(crate::actor::epoch_ms()));
        }
        vec![tool, crate::store_actor::tests::text_step("a2", "done")]
    };
    let render_config = Some(serde_json::to_value(warmable()).unwrap());
    let tool = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let planes = crate::store_actor::tests::Planes {
        tool_gate: Some(tool.clone()),
        ..Default::default()
    };
    let mut store_loop = super::executor(steps(), None);
    store_loop.provider.render_config = render_config;
    store_loop.provider.notes_sends = true;
    store_loop.planes = planes;
    store_loop.auth_selection = selection;
    let sent = Arc::default();
    let warm_timing_calls = Arc::default();
    let quote_after_send = Arc::new(Notify::new());
    let executor: Arc<dyn RunExecutor> = Arc::new(Loops {
        store: store_loop,
        sent: Arc::clone(&sent),
        warm_timing_calls: Arc::clone(&warm_timing_calls),
        quote_after_send: Arc::clone(&quote_after_send),
        hangs,
    });
    let runtime = Arc::new(
        crate::store_open::StoreRuntime::open(
            &dir,
            broca_session_store::keys::DeploymentKey::new(1, &[7; 32]).creating(cipher),
            Arc::clone(&executor),
            IDLE,
        )
        .await
        .unwrap(),
    );
    let mut opener = crate::opener::DefaultOpener::new(
        Arc::new(FileLeaseStore::new(dir.join("leases"))),
        executor,
        std::sync::Arc::new(crate::store_open::StoreSlot::loaded(Arc::clone(&runtime))),
    )
    .with_idle_ttl(IDLE);
    if let Some(events) = events {
        opener = opener.with_step_events(events);
    }
    let registry = LineageRegistry::new(Arc::new(opener));
    registry.set_cache_declarer(Arc::new(FamilyDeclarer));
    Side {
        key: BindIdentity::new(dir.join("project"), "store-actor", "s1"),
        dir,
        registry,
        runtime,
        sent,
        warm_timing_calls,
        quote_after_send,
        tool,
    }
}

fn successful_attempt(sent_at_ms: u64) -> broca_protocol::NormalizedEvent {
    let attempt = serde_json::from_value(serde_json::json!({
        "attempt": 0, "request_body_len": 10, "request_body_sha256": "0".repeat(64),
        "http_status": 200, "response_body_len": 20, "response_body_sha256": "1".repeat(64),
        "outcome": "complete", "ts_ms": sent_at_ms, "sent_at_ms": sent_at_ms,
    }))
    .unwrap();
    broca_protocol::NormalizedEvent::Control(broca_protocol::ProviderControl::AttemptFinished {
        attempt,
    })
}

fn assert_same_warm_request(
    real: &cortexkit_role_llm_runner::step_events::StepFinished,
    warm: &cortexkit_role_llm_runner::step_events::StepFinished,
) {
    assert_eq!((real.warm_up, warm.warm_up), (Some(false), Some(true)));
    assert_eq!(
        real.view_version,
        Some(0),
        "no view was applied to the request"
    );
    assert!(real.tools_digest.is_some() && real.system_digest.is_some());
    assert_eq!(
        (&warm.tools_digest, &warm.system_digest, warm.view_version),
        (&real.tools_digest, &real.system_digest, real.view_version),
        "the warm repeated the real request under the same view",
    );
}

/// What a warm's record says, the same on either storage: its trigger, run, step, the digests of
/// the request it warmed and of the warm itself, its usage and its lifetime counted from its send.
type Warm = (
    Option<String>,
    String,
    u64,
    String,
    String,
    broca_protocol::Usage,
    Option<u64>,
    Option<u64>,
);

fn hex(digest: &broca_session_store::codec::Digest) -> String {
    digest.0.iter().map(|byte| format!("{byte:02x}")).collect()
}

impl Side {
    /// Sends `r1`, whose keep-warm is `auto`, and waits until its tool call is dispatched and
    /// held.
    async fn send_auto(&self) {
        self.send_auto_with_spending_policy(false).await;
    }

    async fn send_auto_with_spending_policy(&self, refuse_spend_limit: bool) {
        let mut first = request("hello");
        first.model = broca_protocol::ModelHandle::new("anthropic", "claude-opus-4-8");
        first.cache =
            Some(serde_json::from_value(serde_json::json!({"keep_warm": "auto"})).unwrap());
        first.refuse_spend_limit = refuse_spend_limit;
        let outcome = self
            .registry
            .route_submission(
                &self.key,
                crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId("r1".into())),
                    request: Box::new(first),
                    kind: RunKind::FreshOrResume,
                    key: SendKey::Minted,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: None,
                    order: None,
                },
            )
            .await
            .unwrap();
        assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
        self.tool.0.notified().await;
    }

    /// Holds the tool until the first warm is durable and the next warm is due, then releases
    /// the tool and waits for the session to be idle.
    async fn keep_warm_once(&self) {
        self.send_auto().await;
        broca_test_support::wait_until("the run warmed while its tool call ran", || async {
            match self.warms().await.len() {
                0 => Err("no durable warm yet".to_owned()),
                _ => Ok(()),
            }
        })
        .await;
        // Exercise the next scheduling decision while the tool is still held, rather than
        // counting on the test to release the tool before a second warm is due.
        broca_test_support::wait_for(
            "the scheduler prices a second warm",
            self.quote_after_send.notified(),
            || format!("{} warm attempts", self.sent.lock().unwrap().len()),
        )
        .await;
        self.release_tool_and_wait_for_idle().await;
    }

    async fn release_tool_and_wait_for_idle(&self) {
        self.tool.1.notify_one();
        broca_test_support::wait_until("the session is idle", || async {
            match self.registry.route_status(&self.key).await {
                Ok(LineageStatus::Idle) => Ok(()),
                other => Err(format!(
                    "{other:?}; {} warm attempts",
                    self.sent.lock().unwrap().len()
                )),
            }
        })
        .await;
    }

    /// The warms the session recorded.
    async fn warms(&self) -> Vec<Warm> {
        let runtime = &self.runtime;
        let view = runtime.current_view(&self.key).await.unwrap().unwrap();
        view.open_log_records()
            .await
            .unwrap()
            .into_iter()
            .filter_map(|(_, record)| match record {
                Record::Warmed(warmed) => {
                    assert_eq!(warmed.reached_cache, Some(true));
                    Some((
                        warmed.trigger,
                        warmed.run_id,
                        warmed.step_id,
                        hex(&warmed.request_body_sha256),
                        hex(&warmed.warm_body_sha256),
                        warmed.usage,
                        warmed.ttl_ms,
                        warmed
                            .expires_at_ms
                            .map(|expires| expires - warmed.sent_at_ms),
                    ))
                }
                _ => None,
            })
            .collect()
    }
}

#[tokio::test]
async fn a_refusing_run_does_not_schedule_a_warm_while_its_tool_waits() {
    use std::sync::atomic::Ordering;

    let ordinary = side(Cipher::None).await;
    ordinary.keep_warm_once().await;
    assert!(ordinary.warm_timing_calls.load(Ordering::Relaxed) > 0);
    assert_eq!(ordinary.sent.lock().unwrap().len(), 1);
    assert!(ordinary.registry.stop_and_seal().await);

    let refusing = side(Cipher::None).await;
    refusing.send_auto_with_spending_policy(true).await;
    // The scheduler asks the provider when a warm is due before dispatching the tool.
    // Observe that call instead of relying on how long the tool has been held.
    assert_eq!(refusing.warm_timing_calls.load(Ordering::Relaxed), 0);
    refusing.release_tool_and_wait_for_idle().await;
    assert!(refusing.sent.lock().unwrap().is_empty());
    assert!(refusing.warms().await.is_empty());
    assert!(refusing.registry.stop_and_seal().await);
}

/// A run whose keep-warm is `auto` warms while its tool call runs: the warm re-sends the bytes
/// the run's transport sent for the step that called the tool, and its record names that step,
/// the request's digest, the warm's usage and the policy's lifetime counted from the warm's own
/// send. The run then goes on to its end.
async fn a_keep_warm_resends_the_last_request_and_records_it_alike(cipher: Cipher) {
    let store = side(cipher).await;
    store.keep_warm_once().await;
    broca_test_support::pin!("the same bytes warmed", *store.sent.lock().unwrap());
    let warms = store.warms().await;
    assert_eq!(warms.len(), 1, "{warms:?}");
    let (trigger, _, step_id, request, warmed, _, ttl_ms, lifetime) = &warms[0];
    assert_eq!(trigger.as_deref(), Some("keep_warm"));
    assert_eq!(*step_id, 1, "the step that called the tool");
    assert_eq!(request, warmed, "the warm re-sent the request it names");
    assert_eq!((*ttl_ms, *lifetime), (Some(3_600_000), Some(3_600_000)));
    assert!(store.registry.stop_and_seal().await);
}

async fn in_turn_warm_records_the_live_requests_credit_estimate(cipher: Cipher) {
    let selection = serde_json::from_value(serde_json::json!({
        "credential_id": "oauth:anthropic:synthetic",
        "account_ref": "synthetic",
        "account_decision": {"path": "routed", "admission_id": "r1", "paid_credits": true},
    }))
    .unwrap();
    let side = side_with(cipher, None, false, Some(selection)).await;
    side.keep_warm_once().await;
    let view = side.runtime.current_view(&side.key).await.unwrap().unwrap();
    let warm = view
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .find_map(|(_, record)| match record {
            Record::Warmed(warm) => Some(warm),
            _ => None,
        })
        .unwrap();
    assert_eq!(warm.trigger.as_deref(), Some("keep_warm"));
    assert_eq!(warm.step_id, 1);
    assert_eq!(
        broca_records::PaidCreditDetails::from_billing(warm.billing.as_ref()),
        broca_records::PaidCreditDetails {
            paid_credits: Some(broca_records::PaidCredits),
            provider_paid_credits: None
        }
    );
    assert!(side.registry.stop_and_seal().await);
}

async fn keep_warm_step_events_match(cipher: Cipher) {
    use super::step_events::{normalized, sample, Capture};
    use crate::step_events::StepEvents;
    use cortexkit_role_llm_runner::step_events::decode_step_finished;
    let (calls, mut inbox) = mpsc::unbounded_channel();
    let events = Arc::new(
        StepEvents::start("fixture", "broca", Arc::new(Capture { calls, fail: false })).unwrap(),
    );
    let side = side_events(cipher, Some(events)).await;
    side.keep_warm_once().await;
    assert!(side.registry.stop_and_seal().await);
    let (subject, body) = broca_test_support::wait_for("real step event", inbox.recv(), || {
        "waiting for the real step".to_owned()
    })
    .await
    .unwrap();
    let real_step = decode_step_finished(&subject, &body).unwrap();
    let (subject, body) =
        broca_test_support::wait_for("durable keep-warm event", inbox.recv(), || {
            "waiting for the keep-warm step".to_owned()
        })
        .await
        .unwrap();
    assert_eq!(subject, "ck.fixture.live.broca.step.finished.v1");
    let event = decode_step_finished(&subject, &body).unwrap();
    assert_same_warm_request(&real_step, &event);
    assert_eq!(event.runner, "broca");
    assert_eq!(event.message_id, None);
    assert!(serde_json::from_slice::<serde_json::Value>(&body)
        .unwrap()
        .get("message_id")
        .is_none());
    assert_eq!(event.harness, side.key.harness);
    assert_eq!(event.session, side.key.session);
    assert_eq!(event.session_ref, broca_core::agent_session_ref(&side.key));
    assert_eq!(event.input_tokens, Some(3));
    assert_eq!(event.cached_input_tokens, Some(1_000));
    assert_eq!(
        serde_json::to_value(&event.cache).unwrap(),
        serde_json::json!({"ttl_ms":3_600_000,"warming":{"on":true}})
    );
    assert_eq!(
        event.request_body_bytes,
        Some(side.sent.lock().unwrap()[0].len() as u64)
    );
    {
        let runtime = &side.runtime;
        let view = runtime.current_view(&side.key).await.unwrap().unwrap();
        let warms: Vec<_> = view
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .filter_map(|(seq, record)| match record {
                Record::Warmed(warmed) => Some((seq, warmed)),
                _ => None,
            })
            .collect();
        assert_eq!(warms.len(), 1);
        let (seq, warmed) = &warms[0];
        assert_eq!(event.seq, *seq);
        assert_eq!(event.attempt_id, warmed.attempt_id);
        assert_eq!(event.started_at_ms, warmed.sent_at_ms);
        assert_eq!(
            Some(event.finished_at_ms),
            warmed.billing.as_ref().unwrap().parse()["finished_at_ms"].as_u64()
        );
        let incarnation: String = view
            .head()
            .incarnation
            .0
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_eq!(event.log_incarnation, incarnation);
    }
    tokio::task::yield_now().await;
    assert!(inbox.try_recv().is_err(), "a warm published twice");
    let mode = if cipher == Cipher::None {
        "plain"
    } else {
        "encrypted"
    };
    sample(&format!("keep-warm-store-{mode}.json"), &body);
    if cipher == Cipher::None {
        if let Some(dir) = std::env::var_os("BROCA_STEP_MESSAGE_ID_SAMPLES_DIR") {
            let dir = std::path::PathBuf::from(dir);
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("warm-up.json"), &body).unwrap();
        }
    }
    broca_test_support::pin!("alike", normalized(&body));
}

/// A graceful stop while a keep-warm request is in flight during the run's tool wait records no
/// model attempt for the run: the warm goes through the warm path, which never takes the step's
/// shutdown seal, so nothing is in flight on the seal and nothing is handed over, though the
/// step's seal is keep-warm's (the warm re-sends the bytes the step noted on it). The warm cut in
/// flight leaves no record and so is not billed.
#[tokio::test]
async fn a_graceful_stop_during_a_warm_records_no_attempt_for_the_step() {
    let side = side_with(Cipher::None, None, true, None).await;
    side.send_auto().await;
    broca_test_support::wait_until("a warm is in flight while the tool call runs", || async {
        match side.sent.lock().unwrap().len() {
            0 => Err("no warm sent yet".to_owned()),
            _ => Ok(()),
        }
    })
    .await;
    assert!(
        side.registry
            .stop_and_seal_with_budget(
                std::time::Duration::ZERO,
                std::time::Duration::from_secs(20)
            )
            .await
    );
    let view = side.runtime.current_view(&side.key).await.unwrap().unwrap();
    let records = view.open_log_records().await.unwrap();
    let attempts: Vec<_> = records
        .iter()
        .filter(|(_, record)| matches!(record, Record::Attempt(_)))
        .collect();
    assert!(attempts.is_empty(), "{attempts:?}");
    assert!(side.warms().await.is_empty(), "the warm cut in flight");
    let run = view.operations.run.as_ref().unwrap();
    assert_eq!(
        run.finished,
        Some(broca_protocol::RunFinishReason::Interrupted),
        "the open tool batch closes as before"
    );
}
