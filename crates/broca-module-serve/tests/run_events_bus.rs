//! Private JetStream tests. No production daemon, credentials, or installed ck-* binaries.
//!
//! Most tests here record run events in the outbox and drive the publisher directly.
//! `real_daemon_turn_publishes_*` instead runs the real `ck-broca` under the real `ck-subc` daemon,
//! with run events always enabled, and checks that one ordinary turn reaches the
//! stream with nothing but the process's own wiring in between. The ck-bus credential service is
//! a stand-in registered from this process; it mints user credentials from the private broker's
//! own trust chain.
#[path = "common/bus_fixture.rs"]
mod bus_fixture;
#[path = "run_events_bus/module_fetch.rs"]
mod module_fetch;
#[path = "common/routing_fixture.rs"]
mod routing_fixture;
#[path = "common/stored_log.rs"]
mod stored_log;

use broca_module_serve::{bus_events::now_ms, bus_events_nats::NatsPublisher};
use broca_protocol::run_events::{RunEvent, RunEventDetail};
use broca_protocol::{BindIdentity, PauseReason, RunFinishReason};
use broca_store::{
    bus_events::{BusPublisher, DrainResult, Publication, RunEventStore as _},
    SqliteStore,
};
use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_nats::NatsConnection;
use cortexkit_bus_testkit::{BusOptions, BusServer};
use cortexkit_bus_trait::{ContentDigest, DurableOwner, Stream, StreamCursor};
use serde_json::json;

struct NoActor;
#[async_trait::async_trait]
impl broca_module::registry::LineageOpener for NoActor {
    /// A session store whose runtime never opens: this opener keeps no sessions.
    fn store_slot(&self) -> &std::sync::Arc<broca_module::store_open::StoreSlot> {
        static SLOT: std::sync::OnceLock<std::sync::Arc<broca_module::store_open::StoreSlot>> =
            std::sync::OnceLock::new();
        SLOT.get_or_init(|| {
            std::sync::Arc::new(broca_module::store_open::StoreSlot::awaiting_key(
                std::path::Path::new("/nonexistent-broca-test-store"),
                1,
            ))
        })
    }
    async fn open(
        &self,
        _key: &broca_module::LineageKey,
        _gen: u64,
        _registry: broca_module::registry::RegistryHandle,
    ) -> Result<broca_module::registry::ActorHandle, broca_module::registry::OpenError> {
        panic!("run.event.get must not open an actor");
    }
}
use std::{sync::Arc, time::Duration};

struct Scratch(std::path::PathBuf);
impl Scratch {
    fn path(&self) -> &std::path::Path {
        &self.0
    }
}
fn scratch() -> Scratch {
    // A clock reading alone can repeat for tests starting together, so a counter keeps names unique.
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let path = broca_test_support::scratch_root().join(format!(
        "run-events-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&path).unwrap();
    Scratch(path)
}

async fn fixture() -> Option<(BusServer, NatsConnection, AccountNames, String)> {
    bus_fixture::fixture(&scratch().path().join("broker")).await
}

async fn provision(conn: &NatsConnection, names: &AccountNames) -> NatsPublisher {
    let stream = bus_fixture::event_stream(conn, names).await;
    stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some(AccountNames::module_consumer_name("prefrontal-core").unwrap()),
            // This test cursor decodes claim checks. Inline messages, including Broca's
            // own revoke confirmations, don't carry the digest it needs.
            filter_subjects: vec![
                format!("ck.{}.event.broca.run.>", names.account()),
                findings_subject(names),
            ],
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .unwrap();
    NatsPublisher {
        stream: conn.stream(names.streams().event.clone()),
        account: names.clone(),
        connection: conn.clone(),
    }
}

fn findings_subject(names: &AccountNames) -> String {
    names
        .event_subject(
            "broca",
            broca_store::findings_events::FINDINGS_EVENT,
            broca_store::findings_events::FINDINGS_VERSION,
        )
        .unwrap()
}

/// The events a store session's writer hands the outbox for one run: it started, a steer it
/// took was consumed at its first step, it paused for a restart, and it ended. The seqs are its
/// records' seqs, as the writer's projection gives them (the steer's own record is seq 2).
fn run_events(session: &BindIdentity, run_id: &str) -> Vec<RunEvent> {
    let event = |seq, detail| RunEvent {
        v: 1,
        session_ref: broca_core::session_refs::agent_session_ref(session),
        run_id: run_id.into(),
        seq,
        at_ms: now_ms(),
        detail,
    };
    vec![
        event(
            1,
            RunEventDetail::Started {
                session: None,
                start_mid: None,
                system_mid: None,
            },
        ),
        event(
            3,
            RunEventDetail::SteerConsumed {
                step: 1,
                consumed: 1,
                send_ids: vec!["steer-a".into()],
                truncated: false,
            },
        ),
        event(
            4,
            RunEventDetail::Paused {
                pause_reason: PauseReason::Restart,
                spend_limit: None,
            },
        ),
        event(
            5,
            RunEventDetail::Ended {
                terminal: RunFinishReason::Completed,
                error_class: None,
                structured_output: None,
            },
        ),
    ]
}

/// Records `events` in `store`'s outbox, as the store writer's sink does once their records are
/// durable.
fn record(store: &SqliteStore, session: &BindIdentity, mut events: Vec<RunEvent>) {
    assert!(
        store
            .record_run_events(session, "0123456789abcdef", &mut events, now_ms())
            .unwrap(),
        "the outbox records events once the bus account is known"
    );
}

#[tokio::test]
async fn real_bus_headers_digest_sequence_and_ack_retention() {
    use broca_module::serve::ServeHandler;
    let Some((_bus, conn, names, _)) = fixture().await else {
        return;
    };
    let bus = provision(&conn, &names).await;
    // Both inline messages are on the stream before the first run claim check, so
    // this exercises the run cursor's subject filter without relying on task timing.
    async_nats::jetstream::new(conn.client())
        .publish(
            names
                .event_subject_with_reader("cingulate", "grant_revoke", 1, "broca")
                .unwrap(),
            br#"{"revoke_id":"revoke-1","module":"broca","grant_id":"grant-1","requested_at_ms":1000}"#
                .as_slice()
                .into(),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    let confirmation = bus
        .publish(&Publication {
            event_key: "broca:grant_revoke_applied:revoke-1".into(),
            subject: names
                .event_subject_with_reader("broca", "grant_revoke_applied", 1, "cingulate")
                .unwrap(),
            headers: Default::default(),
            body: serde_json::to_vec(&json!({
                "revoke_id": "revoke-1",
                "grant_id": "grant-1",
                "outcome": "revoked",
                "applied_at_ms": 1001,
            }))
            .unwrap(),
            digest: None,
            inline: true,
        })
        .await
        .unwrap();
    assert!(!confirmation.duplicate());
    let temp = scratch();
    let session = BindIdentity::new("/test", "test", "events");
    let store = Arc::new(SqliteStore::open(temp.path().join("run-index.db")).unwrap());
    store.enable_bus_events(names.account()).unwrap();
    record(&store, &session, run_events(&session, "bus-run"));
    let registry = broca_module::LineageRegistry::new_with_run_index(
        Arc::new(NoActor),
        Some(store.clone()),
        &[],
    );
    let mut cursor = bus
        .stream
        .consumer(DurableOwner::Module("prefrontal-core"))
        .await
        .unwrap();
    for (seq, kind) in [
        (1, "run.started"),
        (3, "run.steer_consumed"),
        (4, "run.paused"),
        (5, "run.ended"),
    ] {
        let event = store.pending_bus_event().unwrap().unwrap();
        assert_eq!(
            store.drain_bus_event(&bus, now_ms()).await.unwrap(),
            DrainResult::Published
        );
        let delivery = tokio::time::timeout(Duration::from_secs(5), cursor.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(delivery.message.id, event.event_key);
        assert_eq!(delivery.message.headers.len(), 6);
        assert_eq!(delivery.message.headers["session"], session.session);
        assert_eq!(delivery.message.headers["seq"], seq.to_string());
        assert_eq!(delivery.message.headers["kind"], kind);
        assert_eq!(delivery.message.headers["run_id"], "bus-run");
        assert_eq!(
            delivery.message.headers["session_ref"],
            broca_core::session_refs::agent_session_ref(&session)
        );
        let broca_wire::RunEventGetResponse::Found { event_key, jcs } = registry
            .run_event_get(&session, &delivery.message.id, None)
            .await
            .unwrap()
        else {
            panic!("published claim-check missing")
        };
        assert_eq!(event_key, delivery.message.id);
        let body = jcs.into_bytes();
        assert_eq!(delivery.message.digest, ContentDigest::of_bytes(&body));
        assert_eq!(body, event.body);
        let decoded: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(serde_jcs::to_vec(&decoded).unwrap(), body);
        assert_eq!(decoded["seq"], seq);
        cursor.ack().await.unwrap();
        // Replaying the identical claim-check is a JetStream duplicate, with the original sequence.
        let retry = bus.publish(&event).await.unwrap();
        assert!(retry.duplicate());
        assert_eq!(retry.stream_sequence(), delivery.stream_seq);
    }
    assert!(store.pending_bus_event().unwrap().is_none());
}

/// A send state notice reaches its sender's subscriber with the notice itself as the payload,
/// and its message id names the change, so publishing it again is a JetStream duplicate. An
/// empty payload carrying only a digest, as run events are sent, would put no notice in the
/// message, since a send state notice has no `run.event.get`. Read with a raw async-nats
/// consumer, not broca's `Stream` cursor (which decodes claim checks), so the check sees the
/// bytes on the wire.
#[tokio::test]
async fn real_bus_send_state_notice_is_its_own_payload() {
    use broca_protocol::send_states::SendStateNotice;
    use futures::StreamExt as _;
    let Some((_bus, conn, names, _)) = fixture().await else {
        return;
    };
    let bus = provision(&conn, &names).await;
    let temp = scratch();
    let store = Arc::new(SqliteStore::open(temp.path().join("run-index.db")).unwrap());
    store.enable_bus_events(names.account()).unwrap();
    let notice = SendStateNotice {
        v: 1,
        session_ref: "0123456789abcdef0123456789abcdef".into(),
        send_id: "aft:bash:bash-1".into(),
        seq: 7,
        state: "pending",
    };
    let body = notice.to_bytes().unwrap();
    assert!(store
        .record_send_states(&[("aft".into(), notice.clone())], now_ms())
        .unwrap());
    let js = async_nats::jetstream::new(conn.client());
    let consumer = js
        .get_stream(names.streams().event.clone())
        .await
        .unwrap()
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some(AccountNames::module_consumer_name("aft").unwrap()),
            filter_subject: notice.subject(&names, "aft").unwrap(),
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .unwrap();
    let event = store.pending_bus_event().unwrap().unwrap();
    assert_eq!(
        store.drain_bus_event(&bus, now_ms()).await.unwrap(),
        DrainResult::Published
    );
    let mut messages = consumer.messages().await.unwrap();
    let message = tokio::time::timeout(Duration::from_secs(5), messages.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(message.payload.as_ref(), body.as_slice());
    let decoded: serde_json::Value = serde_json::from_slice(&message.payload).unwrap();
    assert_eq!(decoded["state"], "pending");
    let headers = message.headers.as_ref().unwrap();
    assert_eq!(
        headers
            .get(async_nats::header::NATS_MESSAGE_ID)
            .unwrap()
            .as_str(),
        notice.message_id("aft")
    );
    message.ack().await.unwrap();
    let retry = bus.publish(&event).await.unwrap();
    assert!(
        retry.duplicate(),
        "the same notice published again is a duplicate"
    );
    // JetStream deduplicates across subjects on the same stream.
    assert!(store
        .record_send_states(&[("occipital".into(), notice.clone())], now_ms())
        .unwrap());
    let other = store.pending_bus_event().unwrap().unwrap();
    assert_eq!(other.subject, notice.subject(&names, "occipital").unwrap());
    assert_eq!(other.body, body);
    let receipt = bus.publish(&other).await.unwrap();
    assert!(
        !receipt.duplicate(),
        "a different sender needs its own notice"
    );
    store
        .acknowledge_bus_event(&other, receipt, now_ms())
        .unwrap();
    assert!(store.pending_bus_event().unwrap().is_none());
}

#[tokio::test]
async fn real_bus_outage_queues_then_reconnect_resumes_identical_event() {
    let Some((broker, conn, names, account_public)) = fixture().await else {
        return;
    };
    let publisher = provision(&conn, &names).await;
    let session = BindIdentity::new("/test", "test", "outage");
    let store = SqliteStore::open_in_memory().unwrap();
    store.enable_bus_events(names.account()).unwrap();
    let directory = broker.dir.clone();
    let trust = broker.trust.clone();
    broker.stop().await;
    record(
        &store,
        &session,
        run_events(&session, "bus-run")[..1].to_vec(),
    );
    let event = store.pending_bus_event().unwrap().unwrap();
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(10),
            store.drain_bus_event(&publisher, now_ms())
        )
        .await
        .unwrap()
        .unwrap(),
        DrainResult::Retry
    );
    assert_eq!(
        store.pending_bus_event().unwrap().unwrap().event_key,
        event.event_key
    );
    drop(publisher);
    drop(conn);
    let broker = BusServer::start(BusOptions {
        directory: Some(directory),
        trust: Some(trust),
        ..Default::default()
    })
    .await
    .unwrap();
    let conn = bus_fixture::fixture_connection(&broker, &account_public).await;
    let publisher = NatsPublisher {
        stream: conn.stream(names.streams().event.clone()),
        account: names,
        connection: conn.clone(),
    };
    assert_eq!(
        store.drain_bus_event(&publisher, now_ms()).await.unwrap(),
        DrainResult::Published
    );
    let mut cursor = publisher
        .stream
        .consumer(DurableOwner::Module("prefrontal-core"))
        .await
        .unwrap();
    let delivery = tokio::time::timeout(Duration::from_secs(5), cursor.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(delivery.message.id, event.event_key);
    assert_eq!(delivery.message.digest, event.digest());
    cursor.ack().await.unwrap();
}

// ---- one turn through the real daemon -----------------------------------------------------------

const GEMINI_MODEL: &str = "gemini-2.5-flash";

/// One Gemini SSE chunk carrying a short answer and its usage, for every model request.
const GEMINI_TEXT_SSE: &str = concat!(
    "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"done\"}],\"role\":\"model\"},",
    "\"finishReason\":\"STOP\",\"index\":0}],\"usageMetadata\":{\"promptTokenCount\":5,",
    "\"candidatesTokenCount\":1}}\n\n",
);

async fn serve_gemini() -> String {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut reader = tokio::io::BufReader::new(stream);
                let mut length = 0usize;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    if line == "\r\n" || line == "\n" {
                        break;
                    }
                    if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        length = value.trim().parse().unwrap_or(0);
                    }
                }
                let mut body = vec![0u8; length];
                if reader.read_exact(&mut body).await.is_err() {
                    return;
                }
                let mut stream = reader.into_inner();
                let head = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    GEMINI_TEXT_SSE.len()
                );
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.write_all(GEMINI_TEXT_SSE.as_bytes()).await;
                let _ = stream.shutdown().await;
            });
        }
    });
    url
}

struct DaemonRig {
    daemon: tokio::process::Child,
    dir: std::path::PathBuf,
}

impl Drop for DaemonRig {
    fn drop(&mut self) {
        broca_test_support::kill_and_reap_tree(&mut self.daemon);
        broca_test_support::dump_rig_process_logs_on_failure(&self.dir, "daemon");
        broca_test_support::remove_rig_dir(&self.dir);
    }
}

fn outbox_rows(db: &std::path::Path, run_id: &str) -> Result<Vec<(String, Option<i64>)>, String> {
    let conn =
        rusqlite::Connection::open_with_flags(db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(|e| e.to_string())?;
    let mut statement = conn
        .prepare("SELECT subject, published_ms FROM bus_event_outbox WHERE run_id=?1 ORDER BY seq")
        .map_err(|e| e.to_string())?;
    let rows = statement
        .query_map([run_id], |row| Ok((row.get(0)?, row.get(1)?)))
        .map_err(|e| e.to_string())?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string());
    rows
}

/// One ordinary turn on a module must put its `run.started` and `run.ended` on the account's
/// event stream, acknowledged, with no test code between the
/// session store and the broker. The publisher's health block must also count the event batches
/// the run recorded in the store's outbox, which is what tells an operator an armed publisher is
/// actually working.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn real_daemon_turn_publishes_run_started_and_run_ended() {
    use std::time::Instant;
    let subc_source = broca_test_support::subc_bin("ck-subc", "SUBC_CORE_BIN");
    if !subc_source.exists() {
        assert!(
            std::env::var_os("BROCA_REQUIRE_SUBC").is_none_or(|value| value.is_empty()),
            "run_events_bus: {subc_source:?} is missing, but BROCA_REQUIRE_SUBC requires it"
        );
        println!("SKIP real_daemon_turn_publishes_run_started_and_run_ended: {subc_source:?} is missing; set BROCA_REQUIRE_SUBC=1 to require it");
        return;
    }
    let Some((bus, conn, names, account_public)) = fixture().await else {
        return;
    };
    let publisher = provision(&conn, &names).await;
    let js = async_nats::jetstream::new(conn.client());
    let stream = js.get_stream(&names.streams().event).await.unwrap();
    let revokes = bus_fixture::event_reader(&stream, &names, "m_broca_revokes").await;
    let confirmations = bus_fixture::event_reader(&stream, &names, "m_cingulate_revokes").await;
    let revoke_subject = names
        .event_subject_with_reader("cingulate", "grant_revoke", 1, "broca")
        .unwrap();
    let backlog: [&[u8]; 2] = [
        b"not JSON",
        br#"{"revoke_id":"offline-revoke","module":"broca","grant_id":"offline-grant","requested_at_ms":1500000}"#,
    ];
    for body in backlog {
        js.publish(revoke_subject.clone(), body.into())
            .await
            .unwrap()
            .await
            .unwrap();
    }
    // A notice that belongs to no run, ahead of the turn's events, the way a `findings_changed`
    // lands when a finding appears while the rig starts. The reader below must step over it.
    let receipt = publisher
        .stream
        .publish(
            &findings_subject(&names),
            "findings-before-the-turn",
            ContentDigest::of_bytes(b"{}"),
            Default::default(),
        )
        .await
        .unwrap();
    assert!(
        !receipt.duplicate(),
        "the notice must be stored ahead of the turn"
    );
    let model_url = serve_gemini().await;
    let subc = broca_test_support::ckdev_binary(&subc_source, broca_test_support::scratch_root());
    std::env::remove_var("SUBC_MODULE_ID");
    std::env::remove_var("SUBC_LAUNCH_NONCE");

    let dir = scratch().path().join("rig");
    let config_home = dir.join("config");
    let runtime_dir = dir.join("runtime");
    let state_root = dir.join("broca-state");
    let project = dir.join("project");
    for path in [&runtime_dir, &project, &state_root.join("catalog")] {
        std::fs::create_dir_all(path).unwrap();
    }
    let grants = seed_offline_grant(&state_root);
    let project = project.canonicalize().unwrap();
    std::fs::write(
        state_root.join("catalog/fusiform-lkg.json"),
        serde_json::to_vec_pretty(&routing_fixture::with_served_routing(json!({
            "source": "run-events-bus",
            "resolved_at_ms": 1,
            "catalog_version": 1,
            "models": {
                format!("google/{GEMINI_MODEL}"): {
                    "existence": "present",
                    "capability.attachment": false,
                    "capability.reasoning": false,
                    "capability.tool_call": true,
                    "limit.context": 1000000,
                    "limit.output": 8192
                }
            }
        })))
        .unwrap(),
    )
    .unwrap();
    broca_test_support::save_verified_model_list(&dir.join("data-home"), &state_root);
    // Run events are always on; the module reads the rest of its own config file as in production.
    let broca_config = dir.join("broca.jsonc");
    std::fs::write(
        &broca_config,
        "{\n  // no deployment-key vault here: sessions are stored plain\n  \"session_storage\": {\"encryption\": \"off\"},\n}\n",
    )
    .unwrap();
    let subc_config = config_home.join("cortexkit/subc.jsonc");
    std::fs::create_dir_all(subc_config.parent().unwrap()).unwrap();
    std::fs::write(
        &subc_config,
        serde_json::to_vec_pretty(&json!({
            "version": 1,
            "modules": {
                "broca": {
                    "program": broca_test_support::ckdev_binary(
                        env!("CARGO_BIN_EXE_ck-broca"),
                        broca_test_support::scratch_root(),
                    ),
                    "args": [],
                    "env": {
                        "BROCA_STATE_ROOT": state_root,
                        "BROCA_CONFIG_PATH": broca_config,
                        "BROCA_PROVIDER_BASE_URL": model_url,
                        "BROCA_TOOL_MODULE": "unused-tools",
                        "XDG_DATA_HOME": dir.join("data-home"),
                    },
                    "enabled": true
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();
    let daemon = broca_test_support::retry_executable_file_busy(|| {
        broca_test_support::tokio_rig_command(&subc, &dir, "daemon")?
            .env("XDG_CONFIG_HOME", &config_home)
            .env("XDG_RUNTIME_DIR", &runtime_dir)
            .env("XDG_DATA_HOME", dir.join("data-home"))
            .env_remove("BROCA_STATE_ROOT")
            .env("SUBC_PORT", "0")
            .env_remove("SUBC_LAUNCH_NONCE")
            .env_remove("SUBC_LAUNCH_NONCE_FD")
            .env_remove("SUBC_MODULE_ID")
            .kill_on_drop(true)
            .spawn()
    })
    .expect("spawn ck-subc");
    let rig = DaemonRig {
        daemon,
        dir: dir.clone(),
    };
    let connection_file = runtime_dir.join("subc-connection.json");
    broca_test_support::wait_until("the daemon's connection file", || async {
        if connection_file.exists() {
            Ok(())
        } else {
            Err("not published yet".to_string())
        }
    })
    .await;
    let ckbus = bus_fixture::serve_ckbus(&connection_file, &bus, &account_public, &names).await;

    // Events a run records before the publisher learns its account wait in memory until it does.
    // Send the turn once ck-bus has issued the credential, so this test watches events published
    // as the run records them.
    broca_test_support::wait_until("broca's ckbus.credential request", || async {
        let seen = ckbus.methods.lock().unwrap().clone();
        if seen.iter().any(|method| method == "ckbus.credential") {
            Ok(())
        } else {
            Err(format!("{seen:?}"))
        }
    })
    .await;
    assert_offline_grant_revoked(&names, &revokes, &confirmations, &grants).await;
    // The handle keeps `grants.db` open inside the rig folder. Windows refuses to delete an open
    // file, so close it before the rig removes the folder.
    drop(grants);

    // One ordinary turn.
    let caller = broca_subc::SubcConnection::connect(&connection_file)
        .await
        .unwrap();
    let session = BindIdentity::new(&project, "runner", "bus-turn");
    let route = caller
        .route_open_management_within(
            "broca",
            &session,
            broca_subc::RouteOpenRetry::within(Duration::from_secs(30), Duration::from_millis(100)),
        )
        .await
        .expect("open broca");
    caller
        .route_request(
            &route,
            serde_json::to_vec(&json!({"method": "session.send", "params": {
                "prompt": "hello",
                "send_id": "bus-turn-send",
                "tools": [],
                "model": {"provider": "google", "model": GEMINI_MODEL},
            }}))
            .unwrap(),
        )
        .await
        .expect("session.send");
    let sent = Instant::now();
    // The route carries no scope, so the daemon keys the session under the unscoped root,
    // whatever folder the bind named.
    let stored_as = BindIdentity::new(
        broca_protocol::session::UNSCOPED_SESSION_ROOT,
        "runner",
        "bus-turn",
    );
    let run_id = broca_test_support::wait_until("the turn's run end", || async {
        use broca_session_store::record::Record;
        let records = stored_log::stored_records(&state_root, &stored_as).await;
        let run_id = records.iter().find_map(|record| match record {
            Record::RunStart(start) => Some(start.run_id.clone()),
            _ => None,
        });
        match run_id {
            Some(run_id)
                if records
                    .iter()
                    .any(|record| matches!(record, Record::RunEnd(_))) =>
            {
                Ok(run_id)
            }
            _ => Err(format!("{records:?}")),
        }
    })
    .await;

    println!("turn finished {:?} after the send", sent.elapsed());
    // Both lifecycle events reach the broker, read back from the stream itself.
    let mut cursor = publisher
        .stream
        .consumer(DurableOwner::Module("prefrontal-core"))
        .await
        .unwrap();
    let mut kinds = Vec::new();
    // A live run's events are due within seconds of its terminal. A publisher that walked every
    // historical session at startup took about 18 s here on an Apple laptop before the turn's
    // events went out, so the deadline also holds startup work to what this period needs.
    let stream_deadline = Instant::now() + Duration::from_secs(STREAM_DEADLINE_S);
    while !(kinds.contains(&"run.started".to_string()) && kinds.contains(&"run.ended".to_string()))
    {
        let remaining = stream_deadline.saturating_duration_since(Instant::now());
        let delivery = match tokio::time::timeout(remaining, cursor.next()).await {
            Ok(Ok(Some(delivery))) => delivery,
            // A pull that expires with nothing to deliver; ask again until the deadline.
            Ok(Ok(None)) if !remaining.is_zero() => continue,
            other => {
                let last = match other {
                    Err(_) | Ok(Ok(_)) => "timed out".into(),
                    Ok(Err(error)) => format!("consumer error: {error}"),
                };
                let db = state_root.join("run-index.db");
                panic!(
                    "the turn's run events never reached the stream (got {kinds:?}, then {last}); \
                     outbox rows: {:?}; broca health: {}\n{}",
                    outbox_rows(&db, &run_id),
                    broca_metrics(&connection_file).await,
                    bus_log_lines(&dir.join("data-home/cortexkit/broca/logs")),
                );
            }
        };
        // The consumer also admits `findings_changed` notices, which don't belong to a run.
        // Only this turn's run events count. If either lifecycle event is missing its `run_id`
        // header, it never counts and the deadline above fails the test.
        let headers = &delivery.message.headers;
        match headers.get("run_id") {
            Some(id) => {
                assert_eq!(id, &run_id);
                kinds.push(headers["kind"].clone());
            }
            None => println!(
                "skipped {} (no run_id header): {headers:?}",
                delivery.message.subject
            ),
        }
        cursor.ack().await.unwrap();
    }
    assert_eq!(kinds.first().map(String::as_str), Some("run.started"));
    println!(
        "both events on the stream {:?} after the send",
        sent.elapsed()
    );

    // The outbox records each lifecycle event as acknowledged by the broker.
    let db = state_root.join("run-index.db");
    let rows = broca_test_support::wait_until("both outbox rows acknowledged", || async {
        match outbox_rows(&db, &run_id) {
            Ok(rows)
                if rows
                    .iter()
                    .any(|(s, p)| s.ends_with(".run.started.v1") && p.is_some())
                    && rows
                        .iter()
                        .any(|(s, p)| s.ends_with(".run.ended.v1") && p.is_some()) =>
            {
                Ok(rows)
            }
            other => Err(format!("{other:?}")),
        }
    })
    .await;
    assert!(
        rows.iter().all(|(_, published)| published.is_some()),
        "{rows:?}"
    );

    // Health shows the pipeline armed and moving, not just enabled.
    let metrics = broca_metrics(&connection_file).await;
    let events = &metrics["bus_events"];
    assert_eq!(events["enabled"], true, "{metrics}");
    assert_eq!(
        events["bus_account_known"], true,
        "health must say the publisher knows its account: {events}"
    );
    assert!(
        events["bus_events_published"].as_u64() >= Some(2),
        "{events}"
    );
    assert_eq!(events["bus_outbox_depth"], 0, "{events}");
    assert!(
        events["bus_store_batches_recorded"].as_u64() >= Some(1),
        "health must count the turn's recorded event batches: {events}"
    );
    assert_eq!(events["bus_store_batches_waiting"], 0, "{events}");
    assert!(
        events["bus_loop_pass_age_ms"]
            .as_u64()
            .is_some_and(|age| age < 5_000),
        "the publisher loop must still be making passes: {events}"
    );

    assert_eq!(events["bus_outbox_dropped"], 0, "{events}");
    assert_eq!(events["bus_store_batches_dropped"], 0, "{events}");
    drop(rig);
}

fn seed_offline_grant(state_root: &std::path::Path) -> broca_store::grants::GrantsStore {
    use broca_store::grants::{Card, CardAnswer, CardState, Decision, GrantsStore, ScopeIdentity};
    let grants = GrantsStore::open(state_root.join("grants.db")).unwrap();
    let scope = ScopeIdentity {
        owner: "direct".into(),
        scope_ref: "run".into(),
        scope_epoch: 1,
    };
    grants
        .put_card(&Card {
            dedup_key: "seed".into(),
            scope: scope.clone(),
            agent_id: "agent".into(),
            project_id: Some("project".into()),
            provider: "provider".into(),
            content: "{}".into(),
            card_id: None,
            state: CardState::Filing,
        })
        .unwrap();
    grants
        .apply_answer(
            &scope,
            CardAnswer {
                dedup_key: "seed".into(),
                card_id: "offline-grant".into(),
                decision: Decision::AllowAlways,
                run_live: false,
                answered_at_ms: None,
            },
            1_000_000,
        )
        .unwrap();
    grants
}

async fn assert_offline_grant_revoked(
    names: &AccountNames,
    revokes: &async_nats::jetstream::consumer::PullConsumer,
    confirmations: &async_nats::jetstream::consumer::PullConsumer,
    grants: &broca_store::grants::GrantsStore,
) {
    use futures::StreamExt;
    let confirmed = broca_test_support::wait_until("offline grant revoke confirmation", || async {
        confirmations
            .fetch()
            .max_messages(1)
            .expires(Duration::from_secs(1))
            .messages()
            .await
            .map_err(|error| error.to_string())?
            .next()
            .await
            .ok_or_else(|| "no confirmation available".to_owned())?
            .map_err(|error| error.to_string())
    })
    .await;
    assert_eq!(
        confirmed.subject.as_str(),
        names
            .event_subject_with_reader("broca", "grant_revoke_applied", 1, "cingulate",)
            .unwrap()
    );
    let payload: serde_json::Value = serde_json::from_slice(&confirmed.payload).unwrap();
    assert_eq!(payload["revoke_id"], "offline-revoke");
    assert_eq!(payload["grant_id"], "offline-grant");
    assert_eq!(payload["outcome"], "revoked");
    assert!(payload["applied_at_ms"].as_i64().unwrap() >= 1_500_000);
    confirmed.ack().await.unwrap();
    assert!(grants.grants().unwrap().is_empty());
    broca_test_support::wait_until("revoke durable acknowledged", || async {
        let info = revokes
            .get_info()
            .await
            .map_err(|error| error.to_string())?;
        (info.num_pending == 0 && info.num_ack_pending == 0)
            .then_some(())
            .ok_or_else(|| format!("revoke still pending: {info:?}"))
    })
    .await;
}

/// Seconds from a turn's terminal to both of its lifecycle events on the stream.
const STREAM_DEADLINE_S: u64 = 5;

/// The module's own run event log lines, without the per-session notice that recovered history
/// was too old to publish, which the seeded history repeats thousands of times.
fn bus_log_lines(logs: &std::path::Path) -> String {
    let mut lines = Vec::new();
    for entry in std::fs::read_dir(logs).into_iter().flatten().flatten() {
        let text = std::fs::read_to_string(entry.path()).unwrap_or_default();
        lines.extend(
            text.lines()
                .filter(|line| line.contains("bus") && !line.contains("older than 24 hours"))
                .map(str::to_string),
        );
    }
    lines.join("\n")
}

async fn broca_metrics(connection_file: &std::path::Path) -> serde_json::Value {
    let conn = broca_subc::SubcConnection::connect(connection_file)
        .await
        .unwrap();
    conn.supervisor_health_probe("broca")
        .await
        .expect("broca health")
        .metrics
        .unwrap_or_default()
}
