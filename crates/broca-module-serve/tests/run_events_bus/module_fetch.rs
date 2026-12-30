use super::{now_ms, record, run_events, scratch, NoActor};
use broca_module::LineageRegistry;
use broca_store::{bus_events::Publication, session_refs, SqliteStore};
use broca_test_support::LogCapture;
use cortexkit_bus_trait::PublishReceipt;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use subc_protocol::session::ModuleControlRequest;
use subc_protocol::{
    BindIdentity, Flags, Frame, FrameType, ModuleHelloAckBody, Principal, Priority, RouteTarget,
    PROTOCOL_VERSION,
};
use subc_transport::{read_frame, write_frame};
use tokio::io::DuplexStream;

struct DaemonLink {
    stream: DuplexStream,
    corr: u64,
}

impl DaemonLink {
    async fn handshake(stream: DuplexStream) -> Self {
        let mut link = Self { stream, corr: 0 };
        let hello = link.read().await;
        assert_eq!(hello.header.ty, FrameType::Hello);
        let ack = ModuleHelloAckBody {
            resume_token: None,
            negotiated_ver: PROTOCOL_VERSION,
            subc_ops: vec![],
            subc_capabilities: vec![],
            storage: None,
            machine_id: None,
        };
        let frame = Frame::build(
            FrameType::HelloAck,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            hello.header.corr,
            serde_json::to_vec(&ack).unwrap(),
        )
        .unwrap();
        write_frame(&mut link.stream, &frame).await.unwrap();
        link
    }

    async fn read(&mut self) -> Frame {
        tokio::time::timeout(Duration::from_secs(10), read_frame(&mut self.stream))
            .await
            .expect("serve replies")
            .unwrap()
            .unwrap()
    }

    async fn request(&mut self, channel: u16, body: Value) -> Frame {
        self.request_raw(channel, serde_json::to_vec(&body).unwrap())
            .await
    }

    async fn request_raw(&mut self, channel: u16, body: Vec<u8>) -> Frame {
        self.corr += 1;
        let frame = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Interactive, false),
            channel,
            u32::from(channel != 0),
            self.corr,
            body,
        )
        .unwrap();
        write_frame(&mut self.stream, &frame).await.unwrap();
        let reply = self.read().await;
        assert_eq!(reply.header.corr, self.corr);
        reply
    }

    async fn bind(&mut self, channel: u16, session: &str, principal: Option<Principal>) {
        let bind = ModuleControlRequest::RouteBind {
            route_channel: channel,
            epoch: 1,
            target: RouteTarget::ManagementSurface {
                module_id: "broca".into(),
            },
            identity: BindIdentity::new("test", session),
            principal,
            consumer_capabilities: None,
            admission_facts: None,
            scope: None,
            role_versions: None,
            call_mode: None,
        };
        let reply = self.request(0, serde_json::to_value(bind).unwrap()).await;
        assert_eq!(reply.header.ty, FrameType::Response, "{}", body(&reply));
    }

    async fn fetch(&mut self, channel: u16, event_key: &str) -> Frame {
        self.fetch_params(channel, json!({"event_key": event_key}))
            .await
    }

    async fn fetch_params(&mut self, channel: u16, params: Value) -> Frame {
        self.request(
            channel,
            json!({"method": "run.event.get", "params": params}),
        )
        .await
    }
}

fn body(reply: &Frame) -> Value {
    serde_json::from_slice(&reply.body).unwrap()
}

fn expect_body(reply: &Frame, event: &Publication) {
    assert_eq!(reply.header.ty, FrameType::Response, "{}", body(reply));
    assert_eq!(
        body(reply),
        json!({"result": {
            "state": "found",
            "event_key": event.event_key,
            "jcs": std::str::from_utf8(&event.body).unwrap(),
        }}),
        "{}",
        event.subject,
    );
}

#[tokio::test(flavor = "current_thread")]
async fn run_event_get_uses_stamped_module_and_stored_subject_after_session_check() {
    let serving_thread = std::thread::current().id();
    let logs = LogCapture::observe(move |event| {
        event.target == "run_event_fetch" && std::thread::current().id() == serving_thread
    });
    let temp = scratch();
    let db = temp.path().join("run-index.db");
    let store = Arc::new(SqliteStore::open(&db).unwrap());
    session_refs::migrate(&db, &session_refs::StoredSessions::new(temp.path())).unwrap();
    let owner = store
        .resolve_session_address(
            &broca_protocol::BindIdentity::new("", "test", "synthetic-owner"),
            None,
            None,
        )
        .unwrap();
    store.enable_bus_events("box_samples").unwrap();
    record(&store, &owner, run_events(&owner, "synthetic-run"));
    let publication = |seq| {
        let event = store.pending_bus_event().unwrap().unwrap();
        store
            .acknowledge_bus_event(&event, PublishReceipt::new(seq, false), now_ms())
            .unwrap();
        event
    };
    let started = publication(1);
    let malformed = publication(2);
    let paused = publication(3);
    let ended = publication(4);
    assert_eq!(started.subject, "ck.box_samples.event.broca.run.started.v1");
    assert_eq!(paused.subject, "ck.box_samples.event.broca.run.paused.v1");
    assert_eq!(ended.subject, "ck.box_samples.event.broca.run.ended.v1");
    // Use a subject Astrocyte could read if it had the account prefix.
    let fixture_writer = rusqlite::Connection::open(&db).unwrap();
    assert_eq!(
        fixture_writer
            .execute(
                "UPDATE bus_event_outbox SET subject = ?1 WHERE event_key = ?2",
                (&"event.broca.run.started.v1", &malformed.event_key),
            )
            .unwrap(),
        1
    );
    drop(fixture_writer);

    let registry = Arc::new(LineageRegistry::new_with_run_index(
        Arc::new(NoActor),
        Some(store.clone()),
        &[],
    ));
    registry.set_session_address_inventory(store);
    let (client, server) = tokio::io::duplex(64 * 1024);
    let (reader, writer) = tokio::io::split(server);
    let serving = registry.clone();
    let serve = tokio::spawn(async move {
        broca_module_serve::serve_connection(
            reader,
            writer,
            "broca",
            serving.clone(),
            serving,
            broca_module_serve::serve::VaultGauge::not_in_use(),
        )
        .await
        .unwrap();
    });
    let mut daemon = DaemonLink::handshake(client).await;
    let reserved = |module_id: &str| {
        Some(Principal::Reserved {
            module_id: module_id.into(),
        })
    };
    let unrelated = "synthetic-unrelated";
    // Replay the daemon's exact bind for the Spending Tracker rather than re-encoding it.
    let claim_bind = br#"{"op":"route.bind","route_channel":1,"epoch":1,"target":{"kind":"management_surface","module_id":"broca"},"identity":{"project_root":"/","harness":"astrocyte","session":"runs-reader"},"principal":{"kind":"reserved","module_id":"astrocyte"}}"#;
    let reply = daemon.request_raw(0, claim_bind.to_vec()).await;
    assert_eq!(reply.header.ty, FrameType::Response, "{}", body(&reply));
    daemon.bind(2, unrelated, reserved("not-a-reader")).await;
    daemon.bind(3, &owner.session, reserved("astrocyte")).await;
    daemon.bind(4, unrelated, Some(Principal::Direct)).await;
    daemon.bind(5, unrelated, Some(Principal::Unverified)).await;
    daemon.bind(6, unrelated, None).await;
    daemon.bind(7, unrelated, reserved("magic-context")).await;

    // The existing bind protocol can reserve an address without making a session. Observe
    // commits after the binds to ensure claim-check reads don't write to the run index.
    let observer =
        rusqlite::Connection::open_with_flags(db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let data_version = || -> i64 {
        observer
            .pragma_query_value(None, "data_version", |row| row.get(0))
            .unwrap()
    };
    let before_reads = data_version();

    let start_reply = daemon.fetch(1, &started.event_key).await;
    expect_body(&start_reply, &started);
    let end_reply = daemon.fetch(1, &ended.event_key).await;
    expect_body(&end_reply, &ended);

    let missing = daemon.fetch(1, &"0".repeat(64)).await;
    assert_eq!(missing.header.ty, FrameType::Response);
    assert_eq!(body(&missing), json!({"result": {"state": "absent"}}));
    let unlisted_reply = daemon.fetch(1, &paused.event_key).await;
    let unknown_module_reply = daemon.fetch(2, &started.event_key).await;
    let malformed_subject_reply = daemon.fetch(1, &malformed.event_key).await;
    let repeat_missing = daemon.fetch(1, &"1".repeat(64)).await;
    for reply in [
        &unlisted_reply,
        &unknown_module_reply,
        &malformed_subject_reply,
        &repeat_missing,
    ] {
        assert_eq!(reply.header.ty, missing.header.ty);
        assert_eq!(reply.body, missing.body);
    }
    for channel in [4, 5, 6, 7] {
        let reply = daemon.fetch(channel, &started.event_key).await;
        assert_eq!(reply.header.ty, missing.header.ty);
        assert_eq!(reply.body, missing.body);
    }
    expect_body(&daemon.fetch(7, &ended.event_key).await, &ended);

    for (channel, params) in [
        (
            2,
            json!({"event_key": started.event_key, "module_id": "astrocyte"}),
        ),
        (
            1,
            json!({"event_key": paused.event_key, "event_subject": "event.broca.run.started.v1"}),
        ),
    ] {
        let reply = daemon.fetch_params(channel, params).await;
        assert_eq!(reply.header.ty, FrameType::Error, "{}", body(&reply));
        assert_eq!(body(&reply)["code"], "invalid_params");
    }

    // The same Astrocyte principal can read a non-listed kind on its owning session.
    expect_body(&daemon.fetch(3, &paused.event_key).await, &paused);
    expect_body(&daemon.fetch(3, &malformed.event_key).await, &malformed);
    assert_eq!(data_version(), before_reads, "claim checks write nothing");
    assert_eq!(registry.slot_counts().open, 0);

    drop(daemon);
    serve.await.unwrap();
    let expected_logs = [
        (
            "not_stored",
            "reserved",
            Some("astrocyte"),
            None,
            "000000000000",
        ),
        (
            "module_not_listed",
            "reserved",
            Some("astrocyte"),
            Some("event.broca.run.paused.v1"),
            &paused.event_key[..12],
        ),
        (
            "module_not_listed",
            "reserved",
            Some("not-a-reader"),
            Some("event.broca.run.started.v1"),
            &started.event_key[..12],
        ),
        (
            "subject_missing_account_prefix",
            "reserved",
            Some("astrocyte"),
            None,
            &malformed.event_key[..12],
        ),
        (
            "non_reserved_caller",
            "direct",
            None,
            None,
            &started.event_key[..12],
        ),
        (
            "non_reserved_caller",
            "unverified",
            None,
            None,
            &started.event_key[..12],
        ),
        (
            "non_reserved_caller",
            "none",
            None,
            None,
            &started.event_key[..12],
        ),
        (
            "module_not_listed",
            "reserved",
            Some("magic-context"),
            Some("event.broca.run.started.v1"),
            &started.event_key[..12],
        ),
    ]
    .map(|(reason, kind, module, subject, prefix)| {
        let mut log = json!({
            "message": "run.event.get returned absent",
            "reason": reason,
            "principal_kind": kind,
            "event_key_prefix": prefix,
            "count": "1",
        });
        if let Some(module) = module {
            log["caller_module"] = json!(module);
        }
        if let Some(subject) = subject {
            log["account_relative_subject"] = json!(subject);
        }
        log
    });
    let actual_logs: Vec<_> = logs
        .events()
        .into_iter()
        .map(|event| {
            assert_eq!(event.level, tracing::Level::INFO);
            json!(event.fields)
        })
        .collect();
    assert_eq!(actual_logs, expected_logs);
    write_samples([
        ("astrocyte-run-started.json", start_reply),
        ("astrocyte-run-ended.json", end_reply),
        ("astrocyte-unlisted-kind.json", unlisted_reply),
        ("unknown-module.json", unknown_module_reply),
    ]);
}

fn write_samples(samples: [(&str, Frame); 4]) {
    use std::{fmt::Write, path::PathBuf};

    let Some(dir) = std::env::var_os("BROCA_RUN_EVENT_MODULE_SAMPLE_DIR").map(PathBuf::from) else {
        return;
    };
    std::fs::create_dir_all(&dir).unwrap();
    let mut sums = String::new();
    for (name, frame) in samples {
        writeln!(sums, "{:x}  {name}", Sha256::digest(&frame.body)).unwrap();
        std::fs::write(dir.join(name), frame.body).unwrap();
    }
    std::fs::write(dir.join("SHA256SUMS"), sums).unwrap();
}
