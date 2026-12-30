//! Record exact frame bodies from serve using only synthetic import sources.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use broca_core::compaction_v2::protocol::wire::Refusal;
use broca_core::FileLeaseStore;
use broca_module::executor::RunExecutor;
use broca_module::fanout::Delivery;
use broca_module::reader_admission::ReadAccess;
use broca_module::serve::{
    CancelResponse, RetractResponse, RunStatusResponse, SendRequest, SendResponse, ServeError,
    ServeHandler, SessionReadRequest, SessionReadResponse, StatusResponse, SubscribeFrom,
};
use broca_module::store_entries::HistoryHead;
use broca_module::store_import::{
    ImportRoots, MoveSetup, OmpAgentFolders, StoreCommand, StoreOutcome,
};
use broca_module::store_open::{StoreRuntime, StoreSlot};
use broca_module::{DefaultOpener, LineageKey, LineageRegistry};
use broca_protocol::{BindPrincipal, BindScope, RunId, SubmissionId};
use broca_wire::head_import::{MoveListPageReply, SealMoveList};
use serde_json::value::RawValue;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_protocol::scope::{ScopeKind, ScopeStamp, CAP_SCOPES_V1};
use subc_protocol::session::ModuleControlRequest;
use subc_protocol::{
    BindIdentity, Flags, Frame, FrameType, ModuleHelloAckBody, Principal, Priority, RouteTarget,
    PROTOCOL_VERSION,
};
use subc_transport::{read_frame, write_frame};

const ROOT: &str = "/tmp/broca-omp-samples";
const NOW_MS: u64 = 1_735_689_700_000;
const IMAGE: &str = "5e3d382db4dd83d59aa5742793ad6b7903409e865c83bcbc54835049f043bc15";
const OMP_01: &str = "00000000-0000-4000-8000-000000000065";

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../ck-session-import/tests/fixtures/omp-19.4.9")
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

struct ImportExecutor;

#[async_trait::async_trait]
impl RunExecutor for ImportExecutor {
    async fn move_setup(
        &self,
        request: &SealMoveList,
    ) -> Result<MoveSetup, broca_module::executor::ModelFactsError> {
        use broca_core::compaction_v2::{conditions, protocol::setup::ModelRef};
        let facts = conditions::conditions(
            ModelRef::new(&request.model.provider, &request.model.model),
            200_000,
            0,
            false,
        );
        Ok(MoveSetup {
            runner: "broca".into(),
            context_window: facts.context_window,
            output_reserve: facts.output_reserve,
            rules: facts.rules,
        })
    }
}

/// Keeps the import timestamp fixed across builds, without changing how serve handles
/// requests or how the registry builds, persists and pages the sealed list.
struct FixedImportTime(Arc<LineageRegistry>);

#[async_trait::async_trait]
impl ServeHandler for FixedImportTime {
    fn import_roots(&self) -> Option<Arc<ImportRoots>> {
        self.0.import_roots()
    }

    async fn store_command(
        &self,
        session: &LineageKey,
        mut command: StoreCommand,
    ) -> Result<StoreOutcome, ServeError> {
        if let StoreCommand::Import(import) = &mut command {
            import.now_ms = NOW_MS;
        }
        self.0.store_command(session, command).await
    }

    async fn compaction_runner(
        &self,
        session: &LineageKey,
        caller: Option<String>,
        method: String,
        params: Box<RawValue>,
    ) -> Result<Box<RawValue>, Refusal> {
        self.0
            .compaction_runner(session, caller, method, params)
            .await
    }

    async fn bind_adoption_refusal(
        &self,
        session: &LineageKey,
        principal: Option<&BindPrincipal>,
        scope: &BindScope,
    ) -> Result<Option<broca_core::AdoptionRefusal>, ServeError> {
        self.0
            .bind_adoption_refusal(session, principal, scope)
            .await
    }

    async fn check_migration(&self, session: &LineageKey, write: bool) -> Result<(), ServeError> {
        self.0.check_migration(session, write).await
    }

    async fn authorize_session(
        &self,
        session: &LineageKey,
        principal: Option<&BindPrincipal>,
    ) -> Result<(), ServeError> {
        self.0.authorize_session(session, principal).await
    }

    async fn authorize_session_read(
        &self,
        session: &LineageKey,
        access: &ReadAccess,
    ) -> Result<(), ServeError> {
        self.0.authorize_session_read(session, access).await
    }

    async fn store_history_head(
        &self,
        session: &LineageKey,
        mid: Option<&str>,
    ) -> Result<Option<HistoryHead>, ServeError> {
        self.0.store_history_head(session, mid).await
    }

    async fn head(&self, session: &LineageKey) -> Result<broca_wire::HeadResponse, ServeError> {
        self.0.head(session).await
    }

    async fn read(&self, req: SessionReadRequest) -> Result<SessionReadResponse, ServeError> {
        self.0.read(req).await
    }

    async fn send(&self, req: SendRequest) -> Result<SendResponse, ServeError> {
        self.0.send(req).await
    }

    async fn retract(
        &self,
        session: &LineageKey,
        submission_id: SubmissionId,
    ) -> Result<RetractResponse, ServeError> {
        self.0.retract(session, submission_id).await
    }

    async fn subscribe(
        &self,
        session: &LineageKey,
        from: SubscribeFrom,
        sink: tokio::sync::mpsc::Sender<Delivery>,
    ) -> Result<(), ServeError> {
        self.0.subscribe(session, from, sink).await
    }

    async fn cancel(
        &self,
        session: &LineageKey,
        run_id: RunId,
    ) -> Result<CancelResponse, ServeError> {
        self.0.cancel(session, run_id).await
    }

    async fn status(&self, session: &LineageKey) -> Result<StatusResponse, ServeError> {
        ServeHandler::status(self.0.as_ref(), session).await
    }

    async fn run_status(
        &self,
        session: &LineageKey,
        run_id: RunId,
    ) -> Result<RunStatusResponse, ServeError> {
        self.0.run_status(session, run_id).await
    }
}

struct FixtureRoot;

impl FixtureRoot {
    fn create() -> Self {
        // Never reuse or remove a preexisting directory at the fixed recording path.
        fs::create_dir(ROOT).expect("the dedicated sample root must not exist");
        Self
    }
}

impl Drop for FixtureRoot {
    fn drop(&mut self) {
        broca_test_support::remove_rig_dir(Path::new(ROOT));
    }
}

struct Rig {
    session: &'static str,
    home: PathBuf,
    agent: PathBuf,
    reader: tokio::io::ReadHalf<tokio::io::DuplexStream>,
    writer: tokio::io::WriteHalf<tokio::io::DuplexStream>,
    task: tokio::task::JoinHandle<()>,
    corr: u64,
    registry: Arc<LineageRegistry>,
    _root: FixtureRoot,
}

impl Drop for Rig {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Rig {
    // Aborting a Tokio task only schedules its cleanup. On the single test thread that
    // cleanup cannot run while the fixture waits for the database files to close.
    async fn finish(mut self) {
        use tokio::io::AsyncWriteExt as _;
        self.writer.shutdown().await.unwrap();
        (&mut self.task).await.unwrap();
        assert!(self.registry.stop_and_seal().await);
    }

    async fn start(session: &'static str) -> Self {
        let root = FixtureRoot::create();
        let state = Path::new(ROOT).join("state");
        let home = Path::new(ROOT).join("home");
        let agent = home.join(".omp/agent");
        fs::create_dir_all(agent.join("sessions/fixture")).unwrap();
        fs::create_dir_all(agent.join("blobs")).unwrap();
        fs::create_dir(&state).unwrap();
        let executor: Arc<dyn RunExecutor> = Arc::new(ImportExecutor);
        let runtime = StoreRuntime::open(
            &state,
            broca_session_store::keys::DeploymentKey::new(1, &[7; 32]),
            Arc::clone(&executor),
            Duration::from_secs(60),
        )
        .await
        .unwrap()
        .with_import_roots(Some(vec![home.clone()]))
        .with_omp_agent_folders(OmpAgentFolders::from_home(
            Some(&home),
            Some(&home.join(".local/share")),
        ));
        let opener = DefaultOpener::new(
            Arc::new(FileLeaseStore::new(state.join("leases"))),
            executor,
            Arc::new(StoreSlot::loaded(Arc::new(runtime))),
        );
        let registry = LineageRegistry::new(Arc::new(opener));
        let db_path = state.join("store.db");
        let inventory = broca_store::SqliteStore::open(&db_path).unwrap();
        broca_store::session_refs::migrate(
            &db_path,
            &broca_store::session_refs::StoredSessions::new(&state),
        )
        .unwrap();
        registry.set_session_address_inventory(Arc::new(inventory));
        let registry = Arc::new(registry);

        let (client, server) = tokio::io::duplex(128 * 1024);
        let (mut reader, mut writer) = tokio::io::split(client);
        let (server_read, server_write) = tokio::io::split(server);
        let serving = registry.clone();
        let task = tokio::spawn(async move {
            broca_module_serve::serve_connection(
                server_read,
                server_write,
                "broca",
                Arc::new(FixedImportTime(serving.clone())),
                serving,
                broca_module_serve::serve::VaultGauge::not_in_use(),
            )
            .await
            .unwrap();
        });
        let hello = read_frame(&mut reader).await.unwrap().unwrap();
        let ack = Frame::build(
            FrameType::HelloAck,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            hello.header.corr,
            serde_json::to_vec(&ModuleHelloAckBody {
                resume_token: None,
                negotiated_ver: PROTOCOL_VERSION,
                subc_ops: vec![],
                subc_capabilities: vec![CAP_SCOPES_V1.to_owned()],
                storage: None,
                machine_id: None,
            })
            .unwrap(),
        )
        .unwrap();
        write_frame(&mut writer, &ack).await.unwrap();
        let mut rig = Self {
            session,
            home,
            agent,
            reader,
            writer,
            task,
            corr: 1,
            registry,
            _root: root,
        };
        rig.bind(1, session, "prefrontal-core", true, false).await;
        rig.bind(3, session, "magic-context", false, false).await;
        rig
    }

    async fn request(&mut self, channel: u16, body: Vec<u8>) -> Frame {
        self.corr += 1;
        let request = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Interactive, false),
            channel,
            u32::from(channel != 0),
            self.corr,
            body,
        )
        .unwrap();
        write_frame(&mut self.writer, &request).await.unwrap();
        let reply = tokio::time::timeout(Duration::from_secs(20), read_frame(&mut self.reader))
            .await
            .expect("serve replies to the request")
            .unwrap()
            .unwrap();
        assert_eq!(reply.header.corr, self.corr);
        reply
    }

    async fn bind(
        &mut self,
        channel: u16,
        session: &str,
        module: &str,
        scoped: bool,
        reader: bool,
    ) {
        let owner = Principal::Reserved {
            module_id: "prefrontal-core".into(),
        };
        let scope = scoped.then(|| {
            ScopeStamp::new(owner, "head", 1, ScopeKind::Head).with_owner_authorized(true)
        });
        let bind = ModuleControlRequest::RouteBind {
            route_channel: channel,
            epoch: 1,
            target: RouteTarget::ManagementSurface {
                module_id: "broca".into(),
            },
            identity: BindIdentity::new("runner", session),
            principal: Some(Principal::Reserved {
                module_id: module.into(),
            }),
            consumer_capabilities: None,
            admission_facts: None,
            scope,
            role_versions: reader.then(|| [("compaction-runner".into(), "v1".into())].into()),
            call_mode: None,
        };
        let reply = self.request(0, serde_json::to_vec(&bind).unwrap()).await;
        assert_eq!(
            reply.header.ty,
            FrameType::Response,
            "{}",
            String::from_utf8_lossy(&reply.body)
        );
    }

    fn copy_journal(&self, fixture: &str, name: &str) -> PathBuf {
        let file = format!("{fixture}.jsonl");
        let path = self
            .agent
            .join("sessions/fixture")
            .join(format!("{name}.jsonl"));
        fs::copy(fixtures().join("sessions/fixture").join(file), &path).unwrap();
        path
    }

    fn copy_image(&self) {
        let path = Path::new("blobs").join(IMAGE);
        fs::copy(fixtures().join(&path), self.agent.join(path)).unwrap();
    }

    async fn capture(
        &mut self,
        set: &Path,
        name: &str,
        channel: u16,
        method: &str,
        params: Value,
        expected: FrameType,
    ) -> Frame {
        let body = serde_json::to_vec(&json!({"method":method, "params":params})).unwrap();
        let reply = self.request(channel, body.clone()).await;
        assert_eq!(
            reply.header.ty,
            expected,
            "{}",
            String::from_utf8_lossy(&reply.body)
        );
        fs::write(set.join(format!("{name}.request.json")), body).unwrap();
        fs::write(set.join(format!("{name}.reply.json")), &reply.body).unwrap();
        reply
    }
}

fn set(name: &str) -> PathBuf {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/samples")
        .join(name);
    assert!(path.join("README.md").is_file());
    path
}

fn checksum_set(path: &Path) {
    let mut files: Vec<_> = fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|file| file.file_name().unwrap() != "SHA256SUMS")
        .collect();
    files.sort();
    let sums: String = files
        .iter()
        .map(|file| {
            format!(
                "{}  {}\n",
                digest(&fs::read(file).unwrap()),
                file.file_name().unwrap().to_str().unwrap()
            )
        })
        .collect();
    fs::write(path.join("SHA256SUMS"), sums).unwrap();
}

fn body(frame: &Frame) -> Value {
    serde_json::from_slice(&frame.body).unwrap()
}

#[tokio::test]
#[ignore = "records Linux wire samples; run the recorders serially"]
async fn record_import_list_sources_omp() {
    let path = set("import-list-sources-omp-v1");
    let mut rig = Rig::start("synthetic-omp-discovery").await;
    rig.copy_journal("01-compaction", "01-chat");
    rig.copy_journal("fork", "02-fork");
    rig.copy_journal("refuse-block", "03-unknown-block");
    rig.copy_journal("refuse-header", "04-invalid-header");
    rig.copy_journal("02-compaction-then-clear", "05-next-chat");
    rig.copy_image();

    let first = rig
        .capture(
            &path,
            "page-01",
            3,
            "import.list_sources",
            json!({"harness":"omp", "limit":4}),
            FrameType::Response,
        )
        .await;
    let first = &body(&first)["result"];
    let chats = first["chats"].as_array().unwrap();
    assert_eq!(chats.len(), 4);
    assert_eq!(chats[0]["supported"], true);
    assert_eq!(chats[0]["session"], OMP_01);
    assert_eq!(chats[1]["subagent"], "maybe");
    assert_eq!(chats[2]["unsupported"]["code"], "unknown_block");
    assert_eq!(chats[3]["unsupported"]["code"], "header_invalid");
    assert_eq!(first["next_after"], chats[3]["path"]);
    let second = rig
        .capture(
            &path,
            "page-02",
            3,
            "import.list_sources",
            json!({"harness":"omp", "limit":4, "after":first["next_after"]}),
            FrameType::Response,
        )
        .await;
    let second = &body(&second)["result"];
    let chats = second["chats"].as_array().unwrap();
    assert_eq!(chats.len(), 1);
    assert!(chats[0]["path"]
        .as_str()
        .unwrap()
        .ends_with("/05-next-chat.jsonl"));
    assert!(second.get("next_after").is_none());
    rig.finish().await;
    checksum_set(&path);
}

fn omp_params(path: &Path, import_id: &str) -> Value {
    let bytes = fs::read(path).unwrap();
    let header = bytes
        .split(|byte| *byte == b'\n')
        .take(2)
        .filter_map(|line| serde_json::from_slice::<Value>(line).ok())
        .find(|row| row["type"] == "session")
        .unwrap();
    json!({
        "import_id":import_id,
        "source":{"harness":"omp", "session":header["id"], "path":path, "sha256":digest(&bytes)},
        "origin":{"kind":"import", "source_ref":"omp:synthetic-fixture"},
        "tag_floor":40,
    })
}

fn add_dropped_blocks(path: &Path) {
    let mut journal: Vec<Value> = fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let deviations: Vec<Value> =
        fs::read_to_string(fixtures().join("sessions/fixture/08-dropped.jsonl"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
    let mut abandoned = journal.pop().unwrap();
    let mut developer = deviations[2].clone();
    developer["id"] = json!("00000008");
    developer["parentId"] = abandoned["activeLeafId"].clone();
    let mut assistant = deviations[5].clone();
    assistant["id"] = json!("00000009");
    assistant["parentId"] = developer["id"].clone();
    // Keep the redacted block and text reply, without adding the separate fallback case.
    assistant["message"]["content"] = json!([
        assistant["message"]["content"][0],
        assistant["message"]["content"][3],
    ]);
    abandoned["activeLeafId"] = assistant["id"].clone();
    journal.extend([developer, assistant, abandoned]);
    let mut bytes = Vec::new();
    for row in journal {
        serde_json::to_writer(&mut bytes, &row).unwrap();
        bytes.push(b'\n');
    }
    fs::write(path, bytes).unwrap();
}

#[tokio::test]
#[ignore = "records Linux wire samples; run the recorders serially"]
async fn record_import_omp() {
    let path = set("import-omp-v1");
    let mut rig = Rig::start("synthetic-omp-import").await;
    let journal = rig.copy_journal("01-compaction", "compaction-with-drops");
    add_dropped_blocks(&journal);
    rig.copy_image();
    let missing = rig.copy_journal("refuse-blob-missing", "refuse-blob-missing");
    let unknown = rig.copy_journal("refuse-block", "refuse-block");
    let outside = rig.home.join("outside-agent.jsonl");
    fs::copy(fixtures().join("outside.jsonl"), &outside).unwrap();
    for (name, source, code, entry) in [
        ("blob-missing", missing, "blob_missing", Some("00000003")),
        ("unknown-block", unknown, "unknown_block", Some("00000002")),
        ("outside-agent", outside, "import_path_refused", None),
    ] {
        let reply = rig
            .capture(
                &path,
                name,
                1,
                "session.import",
                omp_params(&source, name),
                FrameType::Error,
            )
            .await;
        let reply = body(&reply);
        assert_eq!(reply["code"], code);
        assert_eq!(reply["detail"]["field"], "source.path");
        assert_eq!(
            reply["detail"].get("entry"),
            entry.map(|id| json!(id)).as_ref()
        );
    }
    let success = rig
        .capture(
            &path,
            "success",
            1,
            "session.import",
            omp_params(&journal, "compaction-with-drops"),
            FrameType::Response,
        )
        .await;
    assert_eq!(body(&success)["result"]["imported_messages"], 5);
    assert_eq!(body(&success)["result"]["dropped_system_messages"], 1);
    let history = rig
        .capture(
            &path,
            "imported-history",
            1,
            "session.history",
            json!({"from_ordinal":1, "limit":100, "media":"blocks"}),
            FrameType::Response,
        )
        .await;
    let history = std::str::from_utf8(&history.body).unwrap();
    for kept in [
        "Synthetic context summary.",
        "Kept image",
        IMAGE,
        "Kept text",
    ] {
        assert!(history.contains(kept), "missing {kept}: {history}");
    }
    for dropped in [
        "Drop developer instructions.",
        "\"opaque\"",
        "redactedThinking",
    ] {
        assert!(
            !history.contains(dropped),
            "unexpected {dropped}: {history}"
        );
    }
    rig.finish().await;
    checksum_set(&path);
}

fn seal() -> Value {
    json!({"reader":"magic-context", "preset":"head", "model":{"provider":"stub", "model":"m"}})
}

fn opencode2_params(home: &Path) -> Value {
    let export = json!({
        "info":{"id":"synthetic-export"},
        "messages":[
            {"id":"msg_u1", "type":"user", "time":{"created":1000}, "text":"Look."},
            {"id":"msg_a1", "type":"assistant", "time":{"created":2000, "completed":3000},
                "content":[{"type":"reasoning", "text":"Read it first."}, {"type":"text", "text":"Done."}]},
            {"id":"msg_u2", "type":"user", "time":{"created":4000}, "text":"Thanks."},
        ],
    });
    let map = json!({
        "source":{"harness":"claude-code", "session":"synthetic-old-session"},
        "rows":[
            {"id":"msg_u1", "source_mid":"old_u1", "source_entry":1},
            {"id":"msg_a1", "source_mid":"old_a1", "source_entry":2},
            {"id":"msg_u2", "source_mid":"old_u2", "source_entry":3},
        ],
    });
    let write = |name: &str, value: &Value| {
        let path = home.join(name);
        let bytes = serde_json::to_vec(value).unwrap();
        fs::write(&path, &bytes).unwrap();
        (path, digest(&bytes))
    };
    let (export_path, export_sha) = write("export.json", &export);
    let (map_path, map_sha) = write("source-map.json", &map);
    let mut move_list = seal();
    move_list["source_map"] = json!({"path":map_path, "sha256":map_sha});
    json!({
        "import_id":"synthetic-opencode2-move",
        "source":{"harness":"opencode2", "session":"synthetic-export", "path":export_path, "sha256":export_sha},
        "origin":{"kind":"import", "source_ref":"opencode2:synthetic-export"},
        "tag_floor":40,
        "move_list":move_list,
    })
}

async fn capture_move(rig: &mut Rig, path: &Path, name: &str, params: Value) -> Vec<u8> {
    const LIMIT: usize = 512;
    let imported = rig
        .capture(
            path,
            &format!("{name}.import"),
            1,
            "session.import",
            params,
            FrameType::Response,
        )
        .await;
    let list = &body(&imported)["result"]["list"];
    rig.bind(2, rig.session, "magic-context", true, true).await;
    let mut bytes = Vec::new();
    for index in 1.. {
        let reply = rig
            .capture(
                path,
                &format!("{name}.page-{index:02}"),
                2,
                "harness_move.list_page",
                json!({"list_id":list["id"], "offset":bytes.len(), "limit":LIMIT}),
                FrameType::Response,
            )
            .await;
        let page: MoveListPageReply = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(json!(page.list_id), list["id"]);
        assert_eq!(page.offset, bytes.len() as u64);
        let chunk = STANDARD.decode(page.data_base64).unwrap();
        assert!(!chunk.is_empty() && chunk.len() <= LIMIT);
        bytes.extend(chunk);
        match page.next_offset {
            Some(next) => assert_eq!(next, bytes.len() as u64),
            None => break,
        }
    }
    assert!(bytes.len() > LIMIT, "the fixture must span pages");
    assert_eq!(json!(bytes.len()), list["bytes"]);
    assert_eq!(json!(digest(&bytes)), list["sha256"]);
    fs::write(path.join(format!("{name}.sealed.json")), &bytes).unwrap();
    bytes
}

fn without_writer_fields(sealed: &[u8]) -> String {
    #[derive(serde::Deserialize)]
    struct Sealed<'a> {
        #[serde(borrow)]
        messages: &'a RawValue,
    }

    let original = std::str::from_utf8(sealed).unwrap();
    let raw = serde_json::from_str::<Sealed<'_>>(original)
        .unwrap()
        .messages
        .get();
    let rows: Vec<&RawValue> = serde_json::from_str(raw).unwrap();
    let legacy: Vec<_> = rows
        .iter()
        .map(|row| {
            let row = row.get();
            // Both additions are trailing members of each compact row. Keep the legacy
            // bytes in their original order rather than round-tripping through a JSON map.
            let Some(end) = [r#","numbers":"#, r#","parts":"#]
                .iter()
                .filter_map(|member| row.find(member))
                .min()
            else {
                return row.to_owned();
            };
            let tail: serde_json::Map<String, Value> =
                serde_json::from_str(&format!("{{{}", &row[end + 1..])).unwrap();
            assert!(tail
                .keys()
                .all(|member| matches!(member.as_str(), "numbers" | "parts")));
            format!("{}}}", &row[..end])
        })
        .collect();
    original.replacen(raw, &format!("[{}]", legacy.join(",")), 1)
}

fn omp_parts_params(rig: &Rig) -> Value {
    let source = rig.copy_journal("07-cleanup", "move-parts");
    // Isolate the answered call from the fixture's later cleanup cases.
    let mut journal: Vec<Value> = fs::read_to_string(&source)
        .unwrap()
        .lines()
        .take(6)
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let content = &mut journal[3]["message"]["content"];
    *content = json!([
        {"type":"redactedThinking","data":"synthetic-redaction"},
        content[0],
        content[2],
    ]);
    journal[4]["message"]["content"] = json!([{"type":"text","text":"Synthetic result."}]);
    journal[5]["message"]["content"] = json!([{"type":"text","text":""}]);
    let mut bytes = Vec::new();
    for row in journal {
        serde_json::to_writer(&mut bytes, &row).unwrap();
        bytes.push(b'\n');
    }
    fs::write(&source, bytes).unwrap();

    let mut params = omp_params(&source, "synthetic-omp-parts-move");
    params["move_list"] = seal();
    params
}

async fn record_move_omp_parts(path: &Path) {
    let mut rig = Rig::start("synthetic-omp-parts-destination").await;
    let params = omp_parts_params(&rig);
    let bytes = capture_move(&mut rig, path, "omp-parts", params).await;
    let sealed: Value = serde_json::from_slice(&bytes).unwrap();
    let [_, call, result, empty] = sealed["messages"].as_array().unwrap().as_slice() else {
        panic!("expected a user message, assistant call, tool result and empty assistant reply");
    };
    assert_eq!(call["source_parts"], json!([1, 2]));
    assert_eq!(
        call["parts"],
        json!([{"part":"0","kind":"text"}, {"part":"1","kind":"tool_call","call_id":"answered"}])
    );
    assert_eq!(result["parts"], json!([{"part":"0","kind":"tool_result"}]));
    assert_eq!(
        empty["parts"],
        json!([{"part":"0","kind":"text","empty":true}])
    );
    assert!(empty.get("numbers").is_none());
    rig.finish().await;
}

#[tokio::test]
#[ignore = "records Linux wire samples; run the recorders serially"]
async fn record_move_row_numbers() {
    let before = std::env::var_os("BROCA_OMP_SAMPLES_BEFORE_NUMBERS").is_some();
    if let Some(output) = std::env::var_os("BROCA_OMP_SAMPLES_ONLY_PARTS") {
        assert!(!before, "record omp-parts on the writer build only");
        let output = Path::new(&output);
        assert!(
            output.join("README.md").is_file(),
            "copy the sample set to the recording directory"
        );
        record_move_omp_parts(output).await;
        checksum_set(output);
        return;
    }
    let path = set("move-row-numbers-v1");
    let mut rig = Rig::start("synthetic-opencode2-destination").await;
    let params = opencode2_params(&rig.home);
    let variant = if before { "before" } else { "after" };
    let bytes = capture_move(&mut rig, &path, variant, params).await;
    let sealed: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(sealed["now"], NOW_MS);
    if before {
        assert_eq!(
            without_writer_fields(&bytes).as_bytes(),
            bytes,
            "use the build from before the writer"
        );
        rig.finish().await;
    } else {
        assert_eq!(
            sealed["messages"][1]["numbers"],
            json!([{"part":1,"number":42}])
        );
        assert_eq!(
            sealed["messages"][1]["parts"],
            json!([{"part":"0","kind":"reasoning"},{"part":"1","kind":"text"}])
        );
        let baseline = fs::read_to_string(path.join("before.sealed.json")).unwrap();
        assert_eq!(
            without_writer_fields(&bytes),
            baseline,
            "legacy sealed bytes changed"
        );
        rig.finish().await;

        let mut rig = Rig::start("synthetic-omp-destination").await;
        let source = rig.copy_journal("01-compaction", "compaction");
        rig.copy_image();
        let mut params = omp_params(&source, "synthetic-omp-move");
        params["move_list"] = seal();
        let bytes = capture_move(&mut rig, &path, "omp", params).await;
        let sealed: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(sealed["source_harness"], "omp");
        assert_eq!(sealed["source_session"], OMP_01);
        assert_eq!(sealed["messages"][0]["source_mid"], "00000005");
        rig.finish().await;
        record_move_omp_parts(&path).await;
    }
    checksum_set(&path);
}

const MOVE_ROW_CASES: [(&str, &str); 3] = [
    ("after", "synthetic-opencode2-destination"),
    ("omp", "synthetic-omp-destination"),
    ("omp-parts", "synthetic-omp-parts-destination"),
];

async fn capture_move_case(path: &Path, name: &str, session: &'static str) -> Vec<u8> {
    let mut rig = Rig::start(session).await;
    let params = match name {
        "after" => opencode2_params(&rig.home),
        "omp-parts" => omp_parts_params(&rig),
        "omp" => {
            let source = rig.copy_journal("01-compaction", "compaction");
            rig.copy_image();
            let mut params = omp_params(&source, "synthetic-omp-move");
            params["move_list"] = seal();
            params
        }
        _ => panic!("unknown move sample: {name}"),
    };
    let bytes = capture_move(&mut rig, path, name, params).await;
    rig.finish().await;
    bytes
}

#[tokio::test]
#[ignore = "records Linux wire samples; run the recorders serially"]
async fn record_move_row_numbers_v2() {
    #[derive(serde::Deserialize)]
    struct JournalRows<'a> {
        #[serde(borrow)]
        messages: Vec<JournalRow<'a>>,
    }
    #[derive(serde::Deserialize)]
    struct JournalRow<'a> {
        #[serde(borrow)]
        pi: Option<&'a RawValue>,
    }

    let path = set("move-row-numbers-v2");
    let legacy = set("move-row-numbers-v1");
    for (name, session) in MOVE_ROW_CASES {
        let bytes = capture_move_case(&path, name, session).await;
        let sealed: Value = serde_json::from_slice(&bytes).unwrap();
        let parts = sealed["messages"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|row| row["parts"].as_array().into_iter().flatten());
        // Remove just the new member bytes so every other byte can be compared with v1.
        let mut stripped = String::from_utf8(bytes).unwrap();
        let mut editable = 0;
        for part in parts {
            if part["kind"] == "tool_result" || part["empty"] == true {
                assert!(part.get("edit_id").is_none() && part.get("digest").is_none());
                continue;
            }
            assert_eq!(part["edit_id"], part["part"], "{part}");
            assert!(part["digest"].is_string(), "{part}");
            let added = format!(
                r#","edit_id":{},"digest":{}"#,
                part["edit_id"], part["digest"]
            );
            assert!(stripped.contains(&added));
            stripped = stripped.replacen(&added, "", 1);
            editable += 1;
        }
        assert!(editable > 0);
        // The v1 Oh My Pi recordings predate the journal-entry metadata on these rows.
        let journal_metadata: Vec<_> = serde_json::from_str::<JournalRows<'_>>(&stripped)
            .unwrap()
            .messages
            .into_iter()
            .filter_map(|row| row.pi.map(|pi| format!(r#","pi":{pi}"#)))
            .collect();
        for added in journal_metadata {
            assert_eq!(sealed["source_harness"], "omp");
            assert!(stripped.contains(&added));
            stripped = stripped.replacen(&added, "", 1);
        }
        assert_eq!(
            stripped,
            fs::read_to_string(legacy.join(format!("{name}.sealed.json"))).unwrap(),
            "{name}: unwinding the added members must recover the v1 sealed bytes"
        );
    }
    checksum_set(&path);
}

#[tokio::test]
#[ignore = "records Linux wire samples; run the recorders serially"]
async fn record_move_row_numbers_v3() {
    let path = set("move-row-numbers-v3");
    let v2 = set("move-row-numbers-v2");
    for (name, session) in MOVE_ROW_CASES {
        let bytes = capture_move_case(&path, name, session).await;
        let sealed: Value = serde_json::from_slice(&bytes).unwrap();
        // Remove the trailing member in place so the comparison checks all remaining bytes.
        let mut stripped = String::from_utf8(bytes).unwrap();
        for row in sealed["messages"].as_array().unwrap() {
            let source_text = sealed["source_harness"] == "omp"
                && row["pi"]["type"] == "message"
                && matches!(row["pi"]["role"].as_str(), Some("user" | "assistant"));
            for part in row["parts"].as_array().into_iter().flatten() {
                if source_text && part["kind"] == "text" {
                    let ordinal = part["text_ordinal"].as_u64().expect("source text ordinal");
                    let tail = format!(r#","text_ordinal":{ordinal}}}"#);
                    assert!(stripped.contains(&tail));
                    stripped = stripped.replacen(&tail, "}", 1);
                } else {
                    assert!(part.get("text_ordinal").is_none(), "{row}");
                }
            }
        }
        assert_eq!(
            stripped,
            fs::read_to_string(v2.join(format!("{name}.sealed.json"))).unwrap(),
            "{name}: removing text_ordinal must recover the v2 sealed bytes"
        );
    }
    checksum_set(&path);
}

#[tokio::test]
#[ignore = "records Linux wire samples; run the recorders serially"]
async fn record_move_row_numbers_v3_1() {
    let path = set("move-row-numbers-v3.1");
    let mut rig = Rig::start("synthetic-omp-text-ordinals-destination").await;
    let source = rig.agent.join("sessions/fixture/text-ordinals.jsonl");
    fs::copy(path.join("source.jsonl"), &source).unwrap();
    rig.copy_image();
    let mut params = omp_params(&source, "synthetic-omp-text-ordinals-move");
    params["move_list"] = seal();

    let bytes = capture_move(&mut rig, &path, "omp-text-ordinals", params).await;
    rig.finish().await;
    let sealed: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(sealed["source_harness"], "omp");
    let [plain, thinking, image] = sealed["messages"].as_array().unwrap().as_slice() else {
        panic!("expected exactly three sealed rows: {sealed}");
    };
    let check = |row: &Value, mid: &str, expected: &[(&str, Option<u64>)]| {
        assert_eq!(row["source_mid"], mid);
        let parts = row["parts"].as_array().unwrap();
        assert_eq!(parts.len(), expected.len(), "{row}");
        for (index, (part, (kind, ordinal))) in parts.iter().zip(expected).enumerate() {
            assert_eq!(part["part"], index.to_string(), "{row}");
            assert_eq!(part["kind"], *kind, "{row}");
            assert_eq!(
                part.get("text_ordinal").cloned(),
                ordinal.map(Value::from),
                "{row}"
            );
        }
    };
    check(plain, "plain", &[("text", Some(0))]);
    check(
        thinking,
        "thinking",
        &[
            ("reasoning", None),
            ("text", Some(0)),
            ("text", Some(1)),
            ("text", Some(2)),
        ],
    );
    check(image, "image", &[("file", None), ("text", Some(0))]);
    let empty = &thinking["parts"][2];
    assert_eq!(empty["empty"], true);
    assert!(
        empty.get("edit_id").is_none() && empty.get("digest").is_none(),
        "{empty}"
    );
    checksum_set(&path);
}
