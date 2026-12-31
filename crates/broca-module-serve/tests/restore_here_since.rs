//! Restore inventory over the served management route and the stopped program.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use broca_core::FileLeaseStore;
use broca_module::executor::RunExecutor;
use broca_module::store_open::{StoreRuntime, StoreSlot};
use broca_module::{DefaultOpener, LineageRegistry};
use broca_module_serve::state_root::STATE_ROOT_ENV;
use broca_records::{move_fence::left, session_storage::StorageClass};
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::codec::hex;
use broca_session_store::head::{self, Head};
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::session::moves::{freeze, release, release_to_archive};
use broca_session_store::{expired, session::Session};
use cortexkit_restore::run::{HereReply, HereSinceRequest};
use serde_json::{json, Value};
use subc_protocol::manifest::ProviderRole;
use subc_protocol::scope::{ScopeKind, ScopeStamp, CAP_SCOPES_V1};
use subc_protocol::session::ModuleControlRequest;
use subc_protocol::{
    BindIdentity, Flags, Frame, FrameType, ModuleHelloAckBody, ModuleHelloBody, Principal,
    Priority, RouteTarget, PROTOCOL_VERSION,
};
use subc_transport::{read_frame, write_frame};

#[path = "common/address_inventory.rs"]
mod address_inventory;

const OLD: u64 = 10_000;
const SINCE: u64 = 20_000;
const NEW: u64 = 30_000;

struct NoRuns;

#[async_trait::async_trait]
impl RunExecutor for NoRuns {}

struct Rig {
    state: PathBuf,
    peer: tokio::io::DuplexStream,
    task: Option<tokio::task::JoinHandle<()>>,
    corr: u64,
}

impl Drop for Rig {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
        broca_test_support::remove_rig_dir(&self.state);
    }
}

impl Rig {
    async fn start(tag: &str) -> Self {
        let state = broca_test_support::scratch_root()
            .join(format!("here-since-{}-{tag}", std::process::id()));
        broca_test_support::remove_rig_dir(&state);
        fs::create_dir_all(&state).unwrap();
        let executor: Arc<dyn RunExecutor> = Arc::new(NoRuns);
        let runtime = StoreRuntime::open_without_key(
            &state,
            None,
            Cipher::None,
            executor.clone(),
            Duration::from_secs(60),
        )
        .await
        .unwrap();
        let registry = Arc::new(address_inventory::test_registry(LineageRegistry::new(
            Arc::new(DefaultOpener::new(
                Arc::new(FileLeaseStore::new(state.join("leases"))),
                executor,
                Arc::new(StoreSlot::loaded(Arc::new(runtime))),
            )),
        )));
        let (mut peer, server) = tokio::io::duplex(128 * 1024);
        let (read, write) = tokio::io::split(server);
        let task = tokio::spawn(async move {
            broca_module_serve::serve_connection(
                read,
                write,
                "broca",
                registry.clone(),
                registry,
                broca_module_serve::serve::VaultGauge::not_in_use(),
            )
            .await
            .unwrap();
        });
        let hello = read_frame(&mut peer).await.unwrap().unwrap();
        assert_eq!(hello.header.ty, FrameType::Hello);
        let manifest = serde_json::from_slice::<ModuleHelloBody>(&hello.body)
            .unwrap()
            .manifest;
        let release: Value =
            serde_json::from_str(include_str!("../../../release-manifest.json")).unwrap();
        assert!(release.get("restore").is_none());
        let operations = manifest
            .provides
            .into_iter()
            .find_map(|role| match role {
                ProviderRole::ManagementSurface { operations, .. } => Some(operations),
                _ => None,
            })
            .expect("broca has a management surface");
        assert!(operations
            .iter()
            .all(|op| !op.name.starts_with("restore.here")));
        let ack = ModuleHelloAckBody {
            resume_token: None,
            negotiated_ver: PROTOCOL_VERSION,
            subc_ops: vec![],
            subc_capabilities: vec![CAP_SCOPES_V1.into()],
            storage: None,
            machine_id: None,
        };
        let ack = Frame::build(
            FrameType::HelloAck,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            hello.header.corr,
            serde_json::to_vec(&ack).unwrap(),
        )
        .unwrap();
        write_frame(&mut peer, &ack).await.unwrap();
        let mut rig = Self {
            state,
            peer,
            task: Some(task),
            corr: 1,
        };
        rig.bind(1, Principal::Direct).await;
        rig
    }

    async fn request(&mut self, channel: u16, body: Value) -> (FrameType, Value) {
        self.corr += 1;
        let frame = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Interactive, false),
            channel,
            u32::from(channel != 0),
            self.corr,
            serde_json::to_vec(&body).unwrap(),
        )
        .unwrap();
        write_frame(&mut self.peer, &frame).await.unwrap();
        let reply =
            broca_test_support::wait_for("restore reply", read_frame(&mut self.peer), String::new)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(reply.header.corr, self.corr);
        (
            reply.header.ty,
            serde_json::from_slice(&reply.body).unwrap(),
        )
    }

    async fn bind(&mut self, channel: u16, principal: Principal) {
        self.bind_in(channel, principal, None).await;
    }

    async fn bind_in(&mut self, channel: u16, principal: Principal, scope: Option<ScopeStamp>) {
        let bind = ModuleControlRequest::RouteBind {
            route_channel: channel,
            epoch: 1,
            target: RouteTarget::ManagementSurface {
                module_id: "broca".into(),
            },
            identity: BindIdentity::new("runner", "restore-inventory"),
            principal: Some(principal),
            consumer_capabilities: None,
            admission_facts: None,
            scope,
            role_versions: None,
            call_mode: None,
        };
        let (kind, body) = self.request(0, serde_json::to_value(bind).unwrap()).await;
        assert_eq!(kind, FrameType::Response, "{body}");
    }

    async fn query(&mut self, since_ms: u64) -> Value {
        let params = HereSinceRequest::new(since_ms);
        let (kind, body) = self
            .request(
                1,
                json!({"method": HereSinceRequest::METHOD, "params": params}),
            )
            .await;
        assert_eq!(kind, FrameType::Response, "{body}");
        HereReply::from_value(body.clone()).unwrap();
        body["result"].clone()
    }

    async fn expect(&mut self, since_ms: u64, rows: Value) {
        assert_eq!(self.query(since_ms).await, json!({"here_now": rows}));
    }

    fn class(&self, class: StorageClass) -> PathBuf {
        class.store_root(&self.state)
    }

    async fn stop(mut self) {
        let frame = Frame::build(
            FrameType::Goodbye,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            0,
            vec![],
        )
        .unwrap();
        write_frame(&mut self.peer, &frame).await.unwrap();
        self.task.take().unwrap().await.unwrap();
    }
}

struct Chat {
    root: PathBuf,
    addr: SessionAddr,
    key: DeploymentKey,
}

impl Chat {
    async fn start(root: PathBuf, name: &str, cipher: Cipher) -> (Self, Session<LocalBackend>) {
        let bind = broca_protocol::BindIdentity::new("/fixture/project", "broca", name);
        let addr = SessionAddr(broca_core::session_addr(&bind));
        let key = DeploymentKey::new(9, &[17; 32]).creating(cipher);
        let session = Session::create(
            LocalBackend::new(&root),
            addr.clone(),
            broca_module::store_open::triple(&bind),
            &key,
            false,
        )
        .await
        .unwrap();
        (Self { root, addr, key }, session)
    }

    async fn create(root: PathBuf, name: &str, cipher: Cipher) -> Self {
        let (chat, writer) = Self::start(root, name, cipher).await;
        writer.close().await.unwrap();
        chat
    }

    fn head(&self) -> PathBuf {
        self.root.join("heads").join(&self.addr.0).join("head")
    }

    fn stored_head(&self) -> (Head, u64) {
        let (bytes, version) = LocalBackend::new(&self.root)
            .read_stored_head(&self.addr)
            .unwrap()
            .unwrap();
        (head::open(&bytes, &self.key).unwrap().0, version)
    }

    fn open_log(&self) -> broca_session_store::codec::Id128 {
        self.stored_head().0.open_log.unwrap().change
    }

    fn log(&self) -> PathBuf {
        LocalBackend::new(&self.root).log_path(&self.addr, &self.open_log())
    }

    fn times(&self, head: u64, log: u64) {
        mtime(&self.head(), head);
        mtime(&self.log(), log);
    }
}

fn mtime(path: &Path, time: u64) {
    fs::OpenOptions::new()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(UNIX_EPOCH + Duration::from_millis(time))
        .unwrap();
}

fn chats(count: u64) -> Value {
    json!([{"what":"chats", "count":count}])
}

#[tokio::test]
async fn counts_only_open_chats_changed_or_begun_since_the_cutoff() {
    let mut rig = Rig::start("cutoff").await;
    let root = rig.class(StorageClass::Durable);
    let mut saved = Vec::new();
    for name in ["one", "two", "three"] {
        let chat = Chat::create(root.clone(), name, Cipher::None).await;
        chat.times(OLD, OLD);
        saved.push(chat);
    }
    saved[1].times(SINCE, OLD);
    rig.expect(SINCE, chats(1)).await;
    saved[1].times(OLD, OLD);
    rig.expect(SINCE, json!([])).await;
    Chat::create(root, "begun-afterwards", Cipher::None).await;
    rig.expect(SINCE, chats(1)).await;
    rig.stop().await;
}

#[tokio::test]
async fn either_current_file_counts_and_cipher_does_not_change_the_answer() {
    let mut rig = Rig::start("files").await;
    let root = rig.class(StorageClass::Durable);
    for (name, cipher) in [
        ("plain", Cipher::None),
        ("encrypted", Cipher::XChaCha20Poly1305),
    ] {
        let chat = Chat::create(root.clone(), name, cipher).await;
        for (head_time, log_time) in [(NEW, OLD), (OLD, NEW), (NEW, NEW)] {
            chat.times(head_time, log_time);
            rig.expect(SINCE, chats(1)).await;
        }
        chat.times(OLD, OLD);
        rig.expect(SINCE, json!([])).await;
    }
    rig.stop().await;
}

#[tokio::test]
async fn left_moved_archived_expired_and_unexchanged_chats_do_not_count() {
    let mut rig = Rig::start("closed").await;
    let root = rig.class(StorageClass::Durable);
    let left_chat = Chat::create(root.clone(), "left", Cipher::None).await;
    let changed = left_chat.stored_head().0;
    left::write_left(
        &rig.state,
        &left_chat.addr.0,
        &left::Left::new(
            left::LeftSession {
                project_root: changed.triple.project_root,
                harness: changed.triple.harness,
                session: changed.triple.session,
            },
            "changed-program",
            "request",
            NEW,
            hex(&changed.incarnation.0),
            false,
        ),
    )
    .unwrap();
    left_chat.times(NEW, NEW);

    for name in ["moved", "archived"] {
        let chat = Chat::create(root.clone(), name, Cipher::None).await;
        chat.times(NEW, NEW);
        let backend = LocalBackend::new(&root);
        freeze(&backend, &chat.addr, chat.stored_head().1, name, &chat.key)
            .await
            .unwrap();
        if name == "moved" {
            release(
                &backend,
                &chat.addr,
                name,
                "other-computer",
                None,
                &chat.key,
            )
            .await
            .unwrap();
        } else {
            release_to_archive(
                &backend,
                &chat.addr,
                name,
                "00112233445566778899aabbccddeeff",
                &chat.key,
            )
            .await
            .unwrap();
        }
        mtime(&chat.head(), NEW);
    }

    let expired = Chat::create(root, "expired", Cipher::XChaCha20Poly1305).await;
    let head = expired.stored_head().0;
    expired::write(
        &rig.class(StorageClass::Ephemeral),
        &expired.addr,
        &head.session_id,
        expired::Marker {
            format: 1,
            triple: head.triple,
            expired_at_ms: NEW,
            seq: 1,
            next_tag: 1,
            next_notice_seq: 1,
            runs: vec![],
            history_version: None,
            policy_deleted: None,
            deleted_at_ms: Some(NEW),
        },
        Cipher::XChaCha20Poly1305,
        &expired.key,
    )
    .unwrap();
    expired.times(NEW, NEW);
    for class in [StorageClass::Ordinary, StorageClass::Ephemeral] {
        Chat::create(rig.class(class), "not-exchanged", Cipher::None)
            .await
            .times(NEW, NEW);
    }
    rig.expect(SINCE, json!([])).await;
    rig.expect(u64::MAX, json!([])).await;
    rig.stop().await;
}

#[tokio::test]
async fn missing_log_unreadable_head_and_clock_before_cutoff_count_conservatively() {
    let mut rig = Rig::start("unknown-times").await;
    let root = rig.class(StorageClass::Durable);
    let unknown = Chat::create(root.clone(), "missing-log", Cipher::None).await;
    unknown.times(OLD, OLD);
    fs::remove_file(unknown.log()).unwrap();
    let old = Chat::create(root.clone(), "old", Cipher::None).await;
    old.times(OLD, OLD);
    rig.expect(SINCE, chats(1)).await;
    let broken = Chat::create(root, "bad-head", Cipher::None).await;
    broken.times(OLD, OLD);
    fs::write(broken.head(), b"unreadable head").unwrap();
    mtime(&broken.head(), OLD);
    rig.expect(SINCE, chats(2)).await;
    rig.expect(u64::MAX, chats(3)).await;
    // A readable head that belongs to another address says nothing about the chat stored here.
    let misplaced = SessionAddr("0123456789abcdef".into());
    let head = old.root.join("heads").join(&misplaced.0).join("head");
    fs::create_dir(head.parent().unwrap()).unwrap();
    fs::copy(old.head(), &head).unwrap();
    mtime(&head, OLD);
    let logs = LocalBackend::new(&old.root).log_path(&misplaced, &old.open_log());
    fs::create_dir_all(logs.parent().unwrap()).unwrap();
    fs::copy(old.log(), &logs).unwrap();
    mtime(&logs, OLD);
    rig.expect(SINCE, chats(3)).await;
    rig.stop().await;
}

#[tokio::test]
async fn exchange_or_undo_refuses_and_unlistable_store_gets_its_own_row() {
    let mut rig = Rig::start("exchange").await;
    let sentinel = rig.state.join("state-format");
    fs::write(&sentinel, b"broca-restore-pending/v1:fixture").unwrap();
    let expected = json!({"here_now": [], "refused": {"code": "here_unreadable", "values": {}}});
    assert_eq!(rig.query(SINCE).await, expected);
    fs::remove_file(sentinel).unwrap();

    // The presence of return.json blocks the scan even before its contents can be verified.
    let undo = rig.state.join("restore-transaction-fixture");
    fs::create_dir(&undo).unwrap();
    fs::write(undo.join("return.json"), b"{}").unwrap();
    assert_eq!(rig.query(SINCE).await, expected);
    fs::remove_dir_all(undo).unwrap();

    let heads = rig.class(StorageClass::Durable).join("heads");
    fs::create_dir_all(heads.parent().unwrap()).unwrap();
    if heads.exists() {
        fs::remove_dir(&heads).unwrap();
    }
    fs::write(heads, b"not a directory").unwrap();
    rig.expect(SINCE, json!([{"what":"unreadable"}])).await;
    let since = SINCE.to_string();
    let answer = command(&rig.state, &["--here", "--since", &since, "--json"]).await;
    let answer: Value = serde_json::from_slice(&answer.stdout).unwrap();
    assert_eq!(
        answer["sentence"],
        "The chat store on this computer could not be read."
    );
    rig.stop().await;
}

#[derive(Debug, PartialEq, Eq)]
struct FileState {
    size: u64,
    modified: SystemTime,
    created: Option<SystemTime>,
    bytes: Option<Vec<u8>>,
}

fn snapshot(root: &Path) -> BTreeMap<PathBuf, FileState> {
    let mut entries = BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(path) = pending.pop() {
        let meta = fs::symlink_metadata(&path).unwrap();
        if meta.is_dir() {
            pending.extend(
                fs::read_dir(&path)
                    .unwrap()
                    .map(|entry| entry.unwrap().path()),
            );
        }
        entries.insert(
            path.strip_prefix(root).unwrap().into(),
            FileState {
                size: meta.len(),
                modified: meta.modified().unwrap(),
                created: meta.created().ok(),
                bytes: meta.is_file().then(|| fs::read(&path).unwrap()),
            },
        );
    }
    entries
}

#[tokio::test]
async fn served_inventory_changes_no_files_with_an_open_writer_and_held_root_lock() {
    let mut rig = Rig::start("read-only").await;
    let (_chat, writer) = Chat::start(
        rig.class(StorageClass::Durable),
        "writer-held",
        Cipher::None,
    )
    .await;
    // Include the lock file in the snapshots without opening a second handle while it is held.
    drop(broca_module_serve::state_root_lock::acquire(&rig.state).unwrap());
    let before = snapshot(&rig.state);
    let lock = broca_module_serve::state_root_lock::acquire(&rig.state).unwrap();
    rig.expect(0, chats(1)).await;
    drop(lock);
    assert_eq!(snapshot(&rig.state), before);
    writer.close().await.unwrap();
    rig.stop().await;
}

#[tokio::test]
async fn invalid_since_params_and_non_direct_callers_are_refused() {
    let mut rig = Rig::start("bad-params").await;
    for params in [
        json!({}),
        json!({"since_ms": -1}),
        json!({"since_ms": "yesterday"}),
    ] {
        let (kind, body) = rig
            .request(
                1,
                json!({"method": HereSinceRequest::METHOD, "params": params}),
            )
            .await;
        assert_eq!(kind, FrameType::Error, "{body}");
        assert_eq!(body["code"], "invalid_params", "{body}");
    }
    let module = Principal::Reserved {
        module_id: "another-module".into(),
    };
    rig.bind(2, module.clone()).await;
    // Under a scope the route belongs to an agent's work, not to the person.
    let scope = ScopeStamp::new(module, "head", 1, ScopeKind::Head);
    rig.bind_in(3, Principal::Direct, Some(scope)).await;
    for channel in [2, 3] {
        let (kind, body) = rig
            .request(
                channel,
                json!({"method": HereSinceRequest::METHOD, "params": {"since_ms": SINCE}}),
            )
            .await;
        assert_eq!(kind, FrameType::Error, "{channel}: {body}");
        assert_eq!(body["code"], "operator_required", "{channel}");
    }
    rig.stop().await;
}

async fn command(state: &Path, args: &[&str]) -> std::process::Output {
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_ck-broca"));
    command
        .env(STATE_ROOT_ENV, state)
        .arg("restore")
        .args(args)
        .kill_on_drop(true);
    broca_test_support::wait_for("restore program", command.output(), String::new)
        .await
        .unwrap()
}

#[tokio::test]
async fn cli_here_is_unchanged_and_here_since_matches_the_running_module() {
    let mut rig = Rig::start("cli").await;
    let root = rig.class(StorageClass::Durable);
    Chat::create(root, "changed-here", Cipher::None)
        .await
        .times(OLD, NEW);
    let served = rig.query(SINCE).await;
    assert_eq!(served["here_now"], chats(1));
    let cutoff = SINCE.to_string();
    let with_since = command(&rig.state, &["--here", "--since", &cutoff, "--json"]).await;
    assert!(with_since.status.success(), "{:?}", with_since);
    let since: Value = serde_json::from_slice(&with_since.stdout).unwrap();
    assert_eq!(since["here_now"], served["here_now"]);
    assert_eq!(
        since["sentence"],
        "Some chats have changed since the backup."
    );

    let plain = command(&rig.state, &["--here", "--json"]).await;
    assert!(plain.status.success(), "{:?}", plain);
    let parsed: cortexkit_restore::answer::Answer = serde_json::from_slice(&plain.stdout).unwrap();
    assert_eq!(
        parsed.result,
        cortexkit_restore::answer::AnswerResult::Nothing
    );
    assert_eq!(parsed.sentence, "No chats will be deleted.");
    assert!(parsed.here_now.is_empty());

    for args in [
        &["--here", "--since"][..],
        &["--here", "--since", "-1", "--json"],
        &["--here", "--since", "yesterday", "--json"],
        &["backup", "--check", "--since", "1", "--json"],
    ] {
        let wrong = command(&rig.state, args).await;
        assert_eq!(wrong.status.code(), Some(2), "{args:?}: {wrong:?}");
        assert!(wrong.stdout.is_empty());
        assert!(String::from_utf8_lossy(&wrong.stderr).contains("--since"));
    }
    rig.stop().await;
}
