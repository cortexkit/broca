use std::{
    collections::BTreeMap,
    num::NonZeroU128,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use broca_core::FileLeaseStore;
use broca_module::{
    retention::RetentionService,
    store_open::{StoreRuntimeSetup, StoreSlot},
    DefaultOpener, LineageRegistry,
};
use broca_session_store::keys::{Cipher, DeploymentKey};
use serde_json::{json, Value};
use subc_protocol::{
    scope::{ScopeAttributes, ScopeKind, ScopeStamp, CAP_SCOPES_V1},
    session::ModuleControlRequest,
    BindIdentity, Flags, Frame, FrameType, ModuleHelloAckBody, Principal, Priority, RouteTarget,
    PROTOCOL_VERSION,
};
use subc_transport::{read_frame, write_frame};
use tokio::{
    io::{DuplexStream, ReadHalf, WriteHalf},
    task::JoinHandle,
};

use crate::{
    serve::{serve_connection, ServeEnd, ServeIoError, VaultGauge},
    state_root_lock::{acquire, StateRootLock},
    store_replacement::evidence::load_send_checkpoint,
};

use super::{
    diagnose,
    samples::Sample,
    script::{self, Script},
};

pub(super) fn key(cipher: Cipher) -> DeploymentKey {
    DeploymentKey::new(1, &[7; 32]).creating(cipher)
}

pub(super) struct Wire {
    pub checkpoint: Option<NonZeroU128>,
    pub trace: Option<Vec<Value>>,
    root: PathBuf,
    chats: BTreeMap<u16, String>,
    reader: ReadHalf<DuplexStream>,
    writer: WriteHalf<DuplexStream>,
    serve: JoinHandle<Result<ServeEnd, ServeIoError>>,
    registry: Arc<LineageRegistry>,
    retention: Arc<RetentionService>,
    _lock: StateRootLock,
    next_channel: u16,
    corr: u64,
}

impl Wire {
    pub async fn start(root: &Path, cipher: Cipher, script: &Arc<Script>) -> Self {
        Self::start_with_key(root, key(cipher), script).await
    }

    pub async fn start_with_key(root: &Path, key: DeploymentKey, script: &Arc<Script>) -> Self {
        crate::serve::initialize_session_readers();
        let lock = acquire(root).unwrap();
        let outgoing = load_send_checkpoint(&lock).unwrap();
        let checkpoint = outgoing.as_ref().map(|list| list.exchange_id());
        let executor = Arc::new(script::Executor(script.clone()));
        let setup = StoreRuntimeSetup {
            state_root: root.to_owned(),
            run_index: None,
            outgoing_receipts: outgoing.map(Arc::new),
            executor: executor.clone(),
            idle_ttl: Duration::from_secs(60),
            import_roots: None,
            omp_agent_folders: Default::default(),
            billing: None,
            run_events: None,
            send_states: None,
            part_folders: Vec::new(),
        };
        let runtime = match key.new_sessions() {
            Cipher::None => setup.open_without_key(None, Cipher::None).await,
            _ => setup.open(key).await,
        }
        .unwrap();
        let leases = Arc::new(FileLeaseStore::new(root.join("leases")));
        let retention = Arc::new(RetentionService::new(root, leases.clone()).unwrap());
        let opener = DefaultOpener::new(
            leases,
            executor,
            Arc::new(StoreSlot::loaded(Arc::new(runtime))),
        )
        .with_backup_classes(vec!["head".into(), "worker".into()]);
        let registry = Arc::new(LineageRegistry::new(Arc::new(opener)));
        let index = root.join("run-index.db");
        let store = Arc::new(broca_store::SqliteStore::open(&index).unwrap());
        broca_store::session_refs::migrate(
            &index,
            &broca_store::session_refs::StoredSessions::new(root),
        )
        .unwrap();
        registry.set_session_address_inventory(store);
        registry.set_retention_service(retention.clone());
        registry.set_plan_admitter(script.clone());

        let (client, server) = tokio::io::duplex(64 * 1024);
        let (mut reader, mut writer) = tokio::io::split(client);
        let (server_read, server_write) = tokio::io::split(server);
        let handler = registry.clone();
        let serve = tokio::spawn(async move {
            serve_connection(
                server_read,
                server_write,
                "broca",
                handler.clone(),
                handler,
                VaultGauge::not_in_use(),
            )
            .await
        });
        let hello = read_frame(&mut reader).await.unwrap().unwrap();
        assert_eq!(hello.header.ty, FrameType::Hello);
        let ack = ModuleHelloAckBody {
            resume_token: None,
            negotiated_ver: PROTOCOL_VERSION,
            subc_ops: vec![],
            subc_capabilities: vec![CAP_SCOPES_V1.to_owned()],
            storage: None,
            machine_id: None,
        };
        write_frame(
            &mut writer,
            &frame(FrameType::HelloAck, 0, hello.header.corr, &ack),
        )
        .await
        .unwrap();
        registry.recover_store_crash_orphans().await.unwrap();
        Self {
            checkpoint,
            trace: None,
            root: root.into(),
            chats: BTreeMap::new(),
            reader,
            writer,
            serve,
            registry,
            retention,
            _lock: lock,
            next_channel: 1,
            corr: 1,
        }
    }

    pub fn advance(&self, root: &Path, now_ms: u64) {
        set_clock(root, now_ms);
        assert!(self.retention.clock.refresh().unwrap());
    }

    pub async fn sweep(&self, now_ms: u64) {
        self.registry.sweep_once(now_ms).await.unwrap();
    }

    pub async fn close(self) {
        drop(self.reader);
        drop(self.writer);
        self.serve.await.unwrap().unwrap();
        assert!(self.registry.stop_and_seal().await);
    }

    pub async fn bind(&mut self, chat: &str, owner: bool) -> u16 {
        self.bind_as(
            chat,
            if owner { "prefrontal-core" } else { "stranger" },
            owner,
        )
        .await
    }

    pub async fn bind_as(&mut self, chat: &str, sender: &str, owner: bool) -> u16 {
        let (channel, reply) = self.bind_attempt(chat, sender, owner).await;
        assert_eq!(
            reply.header.ty,
            FrameType::Response,
            "bind {chat}: {}",
            String::from_utf8_lossy(&reply.body)
        );
        self.chats.insert(channel, chat.to_owned());
        channel
    }

    pub async fn bind_refusal(&mut self, chat: &str) -> Value {
        let (_, reply) = self.bind_attempt(chat, "prefrontal-core", true).await;
        assert_eq!(
            reply.header.ty,
            FrameType::Error,
            "bind {chat} unexpectedly passed"
        );
        serde_json::from_slice(&reply.body).unwrap()
    }

    async fn bind_attempt(&mut self, chat: &str, sender: &str, owner: bool) -> (u16, Frame) {
        let channel = self.next_channel;
        self.next_channel += 1;
        let principal = |module_id: &str| Principal::Reserved {
            module_id: module_id.into(),
        };
        let kind = if chat == "worker" {
            ScopeKind::Worker
        } else {
            ScopeKind::Head
        };
        let mut attributes = ScopeAttributes::new();
        if matches!(chat, "fonso" | "worker" | "switching" | "switched") {
            let agent = if chat == "worker" { "fonso" } else { chat };
            attributes = attributes.with_agent_id(Some(format!("agent-{agent}")));
        }
        let scope = ScopeStamp::new(
            principal("prefrontal-core"),
            format!("scope-{chat}"),
            1,
            kind,
        )
        .with_attributes(attributes)
        .with_owner_authorized(owner);
        let scope = if chat == "worker" {
            let mut stamp = serde_json::to_value(scope).unwrap();
            stamp["parent"] = serde_json::to_value(subc_protocol::scope::ScopeParent::new(
                principal("prefrontal-core"),
                "scope-fonso",
                1,
            ))
            .unwrap();
            stamp["parent_state"] = json!("linked");
            serde_json::from_value(stamp).unwrap()
        } else {
            scope
        };
        let bind = ModuleControlRequest::RouteBind {
            route_channel: channel,
            epoch: 1,
            target: RouteTarget::ManagementSurface {
                module_id: "broca".into(),
            },
            identity: BindIdentity::new("broca", chat),
            principal: Some(principal(sender)),
            consumer_capabilities: None,
            admission_facts: None,
            scope: Some(scope),
            role_versions: None,
            call_mode: None,
        };
        (channel, self.exchange(0, &bind).await)
    }

    pub async fn call(
        &mut self,
        channel: u16,
        caller: &'static str,
        case: &'static str,
        method: &'static str,
        params: Value,
    ) -> Sample {
        let request = json!({"method": method, "params": params});
        let before = self
            .trace
            .as_ref()
            .and_then(|_| self.chats.get(&channel))
            .map(|chat| (chat.clone(), diagnose::footprint(&self.root, chat)));
        let reply = self.exchange(channel, &request).await;
        let reply = Sample::from_frame(case, caller, method, params, reply);
        if let (Some((chat, before)), Some(trace)) = (before, &mut self.trace) {
            trace.extend(diagnose::before_after(&self.root, &chat, before, &reply));
        }
        reply
    }

    async fn exchange(&mut self, channel: u16, body: &impl serde::Serialize) -> Frame {
        let corr = self.send_frame(channel, body).await;
        self.reply(corr).await
    }

    pub async fn send_frame(&mut self, channel: u16, body: &impl serde::Serialize) -> u64 {
        self.corr += 1;
        write_frame(
            &mut self.writer,
            &frame(FrameType::Request, channel, self.corr, body),
        )
        .await
        .unwrap();
        self.corr
    }

    pub async fn reply(&mut self, corr: u64) -> Frame {
        loop {
            let reply = broca_test_support::wait_for(
                "restore wire reply",
                read_frame(&mut self.reader),
                || format!("correlation {corr}"),
            )
            .await
            .unwrap()
            .unwrap();
            if reply.header.corr == corr {
                return reply;
            }
            assert!(matches!(
                reply.header.ty,
                FrameType::StreamData | FrameType::StreamEnd
            ));
        }
    }

    pub async fn cursor(&mut self, chat: &str) -> Value {
        let channel = self.bind(chat, true).await;
        let corr = self
            .send_frame(
                channel,
                &json!({"method":"session.subscribe", "params":{"from":"start"}}),
            )
            .await;
        let mut last = None;
        loop {
            let frame = self.reply(corr).await;
            assert_eq!(
                frame.header.ty,
                FrameType::StreamData,
                "subscribe {chat}: {}",
                String::from_utf8_lossy(&frame.body)
            );
            match broca_wire::decode_subscribe_event(&frame.body).unwrap() {
                broca_wire::SubscribeEvent::Control { cursor, .. } => last = Some(cursor),
                broca_wire::SubscribeEvent::Display(broca_protocol::DisplayEvent::DisplayReset) => {
                    return serde_json::to_value(last.expect("the completed turn has a cursor"))
                        .unwrap();
                }
                _ => {}
            }
        }
    }
}

pub(super) fn set_clock(root: &Path, now_ms: u64) {
    std::fs::create_dir_all(root).unwrap();
    std::fs::write(
        root.join("test-clock"),
        json!({"now_ms": now_ms}).to_string(),
    )
    .unwrap();
}

fn frame(kind: FrameType, channel: u16, corr: u64, body: &impl serde::Serialize) -> Frame {
    Frame::build(
        kind,
        Flags::new(false, Priority::Interactive, false),
        channel,
        u32::from(channel != 0),
        corr,
        serde_json::to_vec(body).unwrap(),
    )
    .unwrap()
}
