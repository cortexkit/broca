//! Oh My Pi imports over a scoped serve connection, into the real session store.
//! The test supplies the scoped owner on each bind, and configures the agent folders
//! without changing the process environment.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use broca_core::FileLeaseStore;
use broca_module::executor::RunExecutor;
use broca_module::store_import::{default_import_folder, MoveSetup, OmpAgentFolders};
use broca_module::store_open::{StoreRuntime, StoreSlot};
use broca_module::{DefaultOpener, LineageRegistry};
use broca_wire::head_import::{MoveListPageReply, SealMoveList};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_protocol::scope::{ScopeKind, ScopeStamp, CAP_SCOPES_V1};
use subc_protocol::session::ModuleControlRequest;
use subc_protocol::{
    BindIdentity, Flags, Frame, FrameType, ModuleHelloAckBody, Principal, Priority, RouteTarget,
    PROTOCOL_VERSION,
};
use subc_transport::{read_frame, write_frame};

#[path = "common/address_inventory.rs"]
mod address_inventory;

const FIXTURE_ONE: &str = "01-compaction";
const FIXTURE_ONE_SESSION: &str = "00000000-0000-4000-8000-000000000065";
const IMAGE: &str = "5e3d382db4dd83d59aa5742793ad6b7903409e865c83bcbc54835049f043bc15";

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../ck-session-import/tests/fixtures/omp-19.4.9")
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

struct Rig {
    root: PathBuf,
    home: PathBuf,
    agent: PathBuf,
    reader: tokio::io::ReadHalf<tokio::io::DuplexStream>,
    writer: tokio::io::WriteHalf<tokio::io::DuplexStream>,
    task: tokio::task::JoinHandle<()>,
    corr: u64,
}

impl Drop for Rig {
    fn drop(&mut self) {
        self.task.abort();
        broca_test_support::remove_rig_dir(&self.root);
    }
}

impl Rig {
    async fn start(tag: &str) -> Self {
        let root = broca_test_support::scratch_root()
            .join(format!("omp-import-{}-{tag}", std::process::id()));
        broca_test_support::remove_rig_dir(&root);
        let state = root.join("state");
        // Make the agent folder eligible for legacy deletion. The persistence test must
        // distinguish skipping Oh My Pi sources from merely rejecting them as not deletable.
        let home = default_import_folder(&state);
        let agent = home.join(".omp/agent");
        fs::create_dir_all(agent.join("sessions/fixture")).unwrap();
        fs::create_dir_all(agent.join("blobs")).unwrap();
        let folders = OmpAgentFolders::from_home(Some(&home), Some(&root.join("xdg")));
        let executor: Arc<dyn RunExecutor> = Arc::new(ImportExecutor);
        let runtime = StoreRuntime::open(
            &state,
            broca_session_store::keys::DeploymentKey::new(1, &[7; 32]),
            Arc::clone(&executor),
            Duration::from_secs(60),
        )
        .await
        .unwrap()
        .with_omp_agent_folders(folders);
        let opener = DefaultOpener::new(
            Arc::new(FileLeaseStore::new(state.join("leases"))),
            executor,
            Arc::new(StoreSlot::loaded(Arc::new(runtime))),
        );
        let registry = Arc::new(address_inventory::test_registry(LineageRegistry::new(
            Arc::new(opener),
        )));
        let (client, server) = tokio::io::duplex(128 * 1024);
        let (mut reader, mut writer) = tokio::io::split(client);
        let (server_read, server_write) = tokio::io::split(server);
        let task = tokio::spawn(async move {
            broca_module_serve::serve_connection(
                server_read,
                server_write,
                "broca",
                registry.clone(),
                registry,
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
            root,
            home,
            agent,
            reader,
            writer,
            task,
            corr: 1,
        };
        rig.bind(1, false).await;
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
        write_frame(&mut self.writer, &frame).await.unwrap();
        let reply = tokio::time::timeout(Duration::from_secs(20), read_frame(&mut self.reader))
            .await
            .expect("serve replies to the request")
            .unwrap()
            .unwrap();
        assert_eq!(reply.header.corr, self.corr);
        (
            reply.header.ty,
            serde_json::from_slice(&reply.body).unwrap(),
        )
    }

    async fn bind(&mut self, channel: u16, compactor: bool) {
        let owner = Principal::Reserved {
            module_id: "prefrontal-core".into(),
        };
        let scope =
            ScopeStamp::new(owner.clone(), "head", 1, ScopeKind::Head).with_owner_authorized(true);
        let reader = Principal::Reserved {
            module_id: "magic-context".into(),
        };
        let bind = ModuleControlRequest::RouteBind {
            route_channel: channel,
            epoch: 1,
            target: RouteTarget::ManagementSurface {
                module_id: "broca".into(),
            },
            identity: BindIdentity::new("runner", "omp-import"),
            principal: Some(if compactor { reader } else { owner }),
            consumer_capabilities: None,
            admission_facts: None,
            scope: Some(scope),
            role_versions: compactor.then(|| [("compaction-runner".into(), "v1".into())].into()),
            call_mode: None,
        };
        let (kind, body) = self.request(0, serde_json::to_value(bind).unwrap()).await;
        assert_eq!(kind, FrameType::Response, "{body}");
    }

    fn copy_journal(&self, fixture: &str) -> PathBuf {
        let name = format!("sessions/fixture/{fixture}.jsonl");
        let dest = self.agent.join(&name);
        fs::copy(fixtures().join(name), &dest).unwrap();
        dest
    }

    fn copy_image(&self) -> PathBuf {
        let name = Path::new("blobs").join(IMAGE);
        let dest = self.agent.join(&name);
        fs::copy(fixtures().join(name), &dest).unwrap();
        dest
    }

    async fn sealed_request(&mut self, list: &Value) -> Value {
        self.bind(2, true).await;
        let (kind, page) = self
            .request(
                2,
                json!({
                    "method": "harness_move.list_page",
                    "params": {"list_id": list["id"], "offset": 0, "limit": 1048576},
                }),
            )
            .await;
        assert_eq!(kind, FrameType::Response, "{page}");
        let page: MoveListPageReply = serde_json::from_value(page).unwrap();
        assert!(page.next_offset.is_none());
        let bytes = STANDARD.decode(page.data_base64).unwrap();
        assert_eq!(digest(&bytes), list["sha256"].as_str().unwrap());
        assert_eq!(bytes.len(), list["bytes"].as_u64().unwrap() as usize);
        serde_json::from_slice(&bytes).unwrap()
    }

    async fn refused(&mut self, params: Value, code: &str, field: &str, entry: Option<&str>) {
        let (kind, body) = self
            .request(1, json!({"method":"session.import", "params":params}))
            .await;
        assert_eq!(kind, FrameType::Error, "{body}");
        assert_eq!(body["code"], code, "{body}");
        assert_eq!(body["detail"]["field"], field, "{body}");
        assert_eq!(
            body["detail"].get("entry"),
            entry.map(|id| json!(id)).as_ref(),
            "{body}"
        );
    }
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

#[test]
fn omp_oracle_fixture_blobs_pass_the_import_media_validator() {
    const OUTSIDE_LINK: &str = "0000000000000000000000000000000000000000000000000000000000000000";
    let mut count = 0;
    for blob in fs::read_dir(fixtures().join("blobs")).unwrap() {
        let blob = blob.unwrap();
        // This digest is the deliberate out-of-directory symlink, not an image fixture.
        if blob.file_name() == OUTSIDE_LINK {
            continue;
        }
        assert!(blob.file_type().unwrap().is_file());
        let bytes = fs::read(blob.path()).unwrap();
        let media = broca_core::media_validation::validate_media(&bytes, "image/png")
            .unwrap_or_else(|error| panic!("{}: {error:?}", blob.path().display()));
        assert_eq!(media.sha256, blob.file_name().to_str().unwrap());
        assert_eq!(media.kind, broca_protocol::MediaKind::Image);
        count += 1;
    }
    assert!(count > 0);
}

fn import_request(path: &Path, session: &str, sha256: &str) -> Value {
    json!({
        "import_id": "omp-import",
        "source": {"harness":"omp", "path":path, "session":session, "sha256":sha256},
        "origin": {"kind":"import", "source_ref":"omp:fixture"},
        "tag_floor": 40,
    })
}

fn journal_request(path: &Path) -> Value {
    let bytes = fs::read(path).unwrap();
    let parsed = |line: &[u8]| serde_json::from_slice::<Value>(line).unwrap_or_default();
    let mut lines = bytes.split(|byte| *byte == b'\n');
    let mut header = parsed(lines.next().unwrap());
    if header["type"] == "title" {
        header = parsed(lines.next().unwrap());
    }
    import_request(
        path,
        header["id"].as_str().unwrap_or("malformed-header"),
        &digest(&bytes),
    )
}

fn seal_request() -> Value {
    json!({"reader":"magic-context", "preset":"head", "model":{"provider":"stub", "model":"m"}})
}

macro_rules! journal_refusal {
    ($name:ident, $fixture:literal, $code:literal, $entry:expr) => {
        #[tokio::test]
        async fn $name() {
            let mut rig = Rig::start($fixture).await;
            let path = rig.copy_journal($fixture);
            rig.refused(journal_request(&path), $code, "source.path", $entry)
                .await;
        }
    };
}

journal_refusal!(
    omp_refuses_a_missing_blob,
    "refuse-blob-missing",
    "blob_missing",
    Some("00000003")
);
journal_refusal!(
    omp_refuses_a_malformed_blob_ref,
    "refuse-blob-malformed",
    "unknown_block",
    Some("00000003")
);
journal_refusal!(
    omp_refuses_an_unknown_block,
    "refuse-block",
    "unknown_block",
    Some("00000002")
);
journal_refusal!(
    omp_refuses_an_unknown_entry,
    "refuse-entry",
    "unknown_entry",
    Some("00000002")
);
journal_refusal!(
    omp_refuses_a_path_cycle,
    "refuse-cycle",
    "unknown_entry",
    Some("00000002")
);
journal_refusal!(
    omp_refuses_an_invalid_header,
    "refuse-header",
    "header_invalid",
    None
);

#[tokio::test]
async fn omp_refuses_a_journal_one_byte_above_the_metadata_limit() {
    let mut rig = Rig::start("large-journal").await;
    let path = rig.copy_journal(FIXTURE_ONE);
    fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len((1 << 30) + 1)
        .unwrap();
    // Digest validation cannot run until after admission by size. Do not read the sparse file
    // to prepare the request: the oversized file has no digest from discovery either.
    let params = import_request(
        &path,
        FIXTURE_ONE_SESSION,
        &digest(b"not the oversized file"),
    );
    rig.refused(params, "too_large", "source.path", None).await;
}

#[tokio::test]
async fn omp_refuses_an_oversized_blob() {
    let mut rig = Rig::start("large-blob").await;
    let path = rig.copy_journal(FIXTURE_ONE);
    let blob = rig.copy_image();
    fs::OpenOptions::new()
        .write(true)
        .open(blob)
        .unwrap()
        .set_len(
            broca_core::media_validation::store_max_bytes(broca_protocol::MediaKind::Image) + 1,
        )
        .unwrap();
    rig.refused(
        journal_request(&path),
        "too_large",
        "source.path",
        Some("00000003"),
    )
    .await;
}

#[tokio::test]
async fn omp_imports_a_profile_in_an_xdg_agent_created_after_setup() {
    let mut rig = Rig::start("late-xdg").await;
    let profile = rig.root.join("xdg/omp/profiles/late");
    let journal = profile.join("sessions/fixture/01-compaction.jsonl");
    fs::create_dir_all(journal.parent().unwrap()).unwrap();
    fs::copy(
        fixtures().join("sessions/fixture/01-compaction.jsonl"),
        &journal,
    )
    .unwrap();
    fs::create_dir_all(profile.join("blobs")).unwrap();
    let image = Path::new("blobs").join(IMAGE);
    fs::copy(fixtures().join(&image), profile.join(image)).unwrap();

    let (kind, body) = rig
        .request(
            1,
            json!({"method":"session.import", "params":journal_request(&journal)}),
        )
        .await;
    assert_eq!(kind, FrameType::Response, "{body}");
    assert_eq!(body["result"]["imported_messages"], 4);
}

#[tokio::test]
async fn omp_refuses_a_journal_outside_its_agent_even_under_import_roots() {
    let mut rig = Rig::start("outside").await;
    let path = rig.home.join("sessions/fixture/outside.jsonl");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::copy(
        fixtures().join("sessions/fixture/01-compaction.jsonl"),
        &path,
    )
    .unwrap();
    rig.refused(
        journal_request(&path),
        "import_path_refused",
        "source.path",
        None,
    )
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn omp_refuses_a_journal_symlink_outside_its_agent() {
    let mut rig = Rig::start("alias-outside").await;
    let target = rig.home.join("sessions/fixture/outside.jsonl");
    fs::create_dir_all(target.parent().unwrap()).unwrap();
    fs::copy(
        fixtures().join("sessions/fixture/01-compaction.jsonl"),
        &target,
    )
    .unwrap();
    let alias = rig.agent.join("sessions/fixture/alias-outside.jsonl");
    std::os::unix::fs::symlink(target, &alias).unwrap();
    rig.refused(
        journal_request(&alias),
        "import_path_refused",
        "source.path",
        None,
    )
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn omp_refuses_a_journal_symlink_to_a_task_child() {
    let mut rig = Rig::start("alias-child").await;
    let child = "sessions/fixture/01-compaction/task-child.jsonl";
    let target = rig.agent.join(child);
    fs::create_dir_all(target.parent().unwrap()).unwrap();
    fs::copy(fixtures().join(child), &target).unwrap();
    let alias = rig.agent.join("sessions/fixture/alias-child.jsonl");
    std::os::unix::fs::symlink(target, &alias).unwrap();
    rig.refused(
        journal_request(&alias),
        "import_path_refused",
        "source.path",
        None,
    )
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn omp_refuses_a_blob_symlink_outside_blobs() {
    let mut rig = Rig::start("alias-blob").await;
    let path = rig.copy_journal(FIXTURE_ONE);
    let target = rig.agent.join(IMAGE);
    fs::copy(fixtures().join("blobs").join(IMAGE), &target).unwrap();
    std::os::unix::fs::symlink(target, rig.agent.join("blobs").join(IMAGE)).unwrap();
    rig.refused(
        journal_request(&path),
        "import_path_refused",
        "source.path",
        Some("00000003"),
    )
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn omp_refuses_a_dangling_blob_symlink() {
    let mut rig = Rig::start("alias-missing-blob").await;
    let path = rig.copy_journal(FIXTURE_ONE);
    std::os::unix::fs::symlink(
        rig.agent.join("missing"),
        rig.agent.join("blobs").join(IMAGE),
    )
    .unwrap();
    rig.refused(
        journal_request(&path),
        "import_path_refused",
        "source.path",
        Some("00000003"),
    )
    .await;
}

#[tokio::test]
async fn omp_refuses_a_session_mismatch_before_checking_blobs() {
    let mut rig = Rig::start("session-mismatch").await;
    let path = rig.copy_journal(FIXTURE_ONE);
    // Leave the image blob absent to distinguish a header check from a late mismatch after replay.
    let mut params = journal_request(&path);
    params["source"]["session"] = json!("another-session");
    rig.refused(params, "import_source_unreadable", "source.session", None)
        .await;
}

#[tokio::test]
async fn omp_refuses_a_digest_mismatch_before_replay() {
    let mut rig = Rig::start("digest-mismatch").await;
    let path = rig.copy_journal(FIXTURE_ONE);
    let mut params = journal_request(&path);
    params["source"]["sha256"] = json!(digest(b"different journal"));
    rig.refused(params, "import_digest_mismatch", "source.sha256", None)
        .await;
}

#[tokio::test]
async fn omp_refuses_a_supplied_source_map() {
    let mut rig = Rig::start("unexpected-map").await;
    let path = rig.copy_journal(FIXTURE_ONE);
    rig.copy_image();
    let mut params = journal_request(&path);
    params["move_list"] = seal_request();
    params["move_list"]["source_map"] = json!({"path":"/unused-map.json", "sha256":"unused"});
    rig.refused(params, "invalid_params", "move_list.source_map", None)
        .await;
}

#[tokio::test]
async fn opencode2_refuses_a_seal_without_a_source_map() {
    let mut rig = Rig::start("missing-map").await;
    let path = rig.home.join("export.json");
    let bytes = br#"{"info":{"id":"export-id"},"messages":[{"id":"msg_1","type":"user","time":{"created":1000},"text":"Hello"}]}"#;
    fs::write(&path, bytes).unwrap();
    let mut params = import_request(&path, "export-id", &digest(bytes));
    params["source"]["harness"] = json!("opencode2");
    params["move_list"] = seal_request();
    rig.refused(params, "invalid_params", "move_list.source_map", None)
        .await;
}

#[tokio::test]
async fn omp_seals_fixture_one_including_its_compaction_entry_and_keeps_all_sources() {
    let mut rig = Rig::start("sealed-compaction").await;
    let journal = rig.copy_journal(FIXTURE_ONE);
    let blob = rig.copy_image();
    let calls = ck_session_import::head::calls_path(&journal);
    let sends = ck_session_import::head::sends_path(&journal);
    fs::write(&calls, b"not an import calls file").unwrap();
    fs::write(&sends, b"not an import sends file").unwrap();
    let paths = [journal.as_path(), &blob, &calls, &sends];
    let before = paths.map(|path| fs::read(path).unwrap());
    let mut params = journal_request(&journal);
    params["move_list"] = seal_request();

    // The pinned fixture's abandoned branch contains a future block and a missing blob ref.
    let request = json!({"method":"session.import", "params":params});
    let (kind, body) = rig.request(1, request.clone()).await;
    assert_eq!(kind, FrameType::Response, "{body}");
    assert_eq!(body["result"]["imported_messages"], 4);
    assert_eq!(body["result"]["moves"]["shape"], "runner");
    let list = &body["result"]["list"];
    assert_eq!(list["messages"], 4);
    assert_eq!(
        rig.request(1, request).await,
        (FrameType::Response, body.clone())
    );

    let sealed = rig.sealed_request(list).await;
    assert_eq!(sealed["source_harness"], "omp");
    assert_eq!(sealed["source_session"], FIXTURE_ONE_SESSION);
    let triples: Vec<_> = sealed["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["source_mid"].as_str().unwrap(),
                row["source_entry"].as_u64().unwrap(),
                row["entry"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        triples,
        [
            ("00000005", 4, 1),
            ("00000003", 2, 2),
            ("00000004", 3, 3),
            ("00000006", 5, 4),
        ]
    );
    assert_eq!(paths.map(|path| fs::read(path).unwrap()), before);
    for row in sealed["messages"].as_array().unwrap() {
        assert!(row.get("source_parts").is_none(), "{row}");
    }
}

#[tokio::test]
async fn omp_seals_original_journal_types_roles_and_source_parts() {
    let mut rig = Rig::start("source-parts").await;
    rig.copy_image();
    let path = rig.agent.join("sessions/fixture/source-parts.jsonl");
    let journal = [
        json!({"type":"session", "id":"source-parts", "version":3}),
        json!({"type":"message", "id":"user", "parentId":null,
            "message":{"role":"user", "content":"Open a file."}}),
        json!({"type":"compaction", "id":"summary", "parentId":"user",
            "firstKeptEntryId":"user", "summary":"Context so far."}),
        json!({"type":"message", "id":"assistant", "parentId":"summary",
        "message":{"role":"assistant", "content":[
            {"type":"redactedThinking", "data":"omitted"},
            {"type":"thinking", "thinking":"Check the file."},
            {"type":"text", "text":"Opening it."},
            {"type":"image", "mimeType":"image/png", "data":format!("blob:sha256:{IMAGE}")},
            {"type":"toolCall", "id":"call-1", "name":"read", "arguments":{}},
        ]}}),
        json!({"type":"message", "id":"tool", "parentId":"assistant",
        "message":{"role":"toolResult", "toolCallId":"call-1", "content":[
            {"type":"fallback"}, {"type":"text", "text":"File read."},
        ]}}),
        json!({"type":"custom_message", "id":"rendered", "parentId":"tool", "content":[
            {"type":"fallback"}, {"type":"text", "text":"Rendered custom message."},
        ]}),
        json!({"type":"branch_summary", "id":"branch", "parentId":"rendered",
            "summary":"Context from another branch."}),
        json!({"type":"message", "id":"bash", "parentId":"branch",
            "message":{"role":"bashExecution", "command":"pwd", "output":"/work"}}),
    ];
    let bytes = journal
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    fs::write(&path, bytes).unwrap();
    let mut params = journal_request(&path);
    params["move_list"] = seal_request();
    let (kind, body) = rig
        .request(1, json!({"method":"session.import", "params":params}))
        .await;
    assert_eq!(kind, FrameType::Response, "{body}");
    let sealed = rig.sealed_request(&body["result"]["list"]).await;
    let rows = sealed["messages"].as_array().unwrap();
    let expected = [
        ("summary", json!({"type":"compaction"})),
        ("user", json!({"type":"message", "role":"user"})),
        ("assistant", json!({"type":"message", "role":"assistant"})),
        (
            "tool",
            json!({"type":"message", "role":"toolResult", "has_tool_call_id":true}),
        ),
        ("rendered", json!({"type":"custom_message"})),
        ("branch", json!({"type":"branch_summary"})),
        ("bash", json!({"type":"message", "role":"bashExecution"})),
    ];
    assert_eq!(rows.len(), expected.len(), "{sealed}");
    for (row, (mid, pi)) in rows.iter().zip(expected) {
        assert_eq!(row["source_mid"], mid);
        assert_eq!(row["pi"], pi, "{row}");
        if mid == "assistant" {
            assert_eq!(row["source_parts"], json!([1, 2, 3, 4]));
        } else {
            assert!(row.get("source_parts").is_none(), "{row}");
        }
    }
}

#[cfg(unix)]
#[test]
fn omp_agent_candidates_are_canonical_and_include_profiles() {
    let root =
        broca_test_support::scratch_root().join(format!("omp-candidates-{}", std::process::id()));
    broca_test_support::remove_rig_dir(&root);
    let home = root.join("home");
    let legacy = home.join(".omp/agent");
    let xdg = root.join("xdg");
    let profiles = xdg.join("omp/profiles");
    let profile = profiles.join("synthetic");
    let fallback = home.join(".local/share");
    let outside = root.join("outside");
    for path in [&legacy, &profile, &fallback, &outside.join("moved")] {
        fs::create_dir_all(path).unwrap();
    }
    std::os::unix::fs::symlink(xdg.join("omp"), fallback.join("omp")).unwrap();
    std::os::unix::fs::symlink(&profile, profiles.join("alias")).unwrap();
    std::os::unix::fs::symlink(&outside, legacy.join("profiles")).unwrap();
    let folders = OmpAgentFolders::from_home(Some(&home), Some(&xdg));
    let mut expected = [legacy, xdg.join("omp"), profile].map(|path| path.canonicalize().unwrap());
    expected.sort();
    assert_eq!(folders.snapshot().paths(), &expected);
    broca_test_support::remove_rig_dir(root);
}

#[test]
fn opencode2_seal_keeps_its_original_payload_digest() {
    // The byte string is the compact serialization of the pre-optional source_map request.
    let original = concat!(
        r#"{"import_id":"move-1","source":{"harness":"opencode2","path":"/fixture/export.json","session":"ses_1","sha256":"ab"},"#,
        r#""origin":{"kind":"import","source_ref":"thalamus:ses_1"},"tag_floor":42,"#,
        r#""move_list":{"reader":"magic-context","preset":"head","model":{"provider":"stub","model":"m"},"#,
        r#""source_map":{"path":"/fixture/map.json","sha256":"cd"}}}"#,
    );
    let params: broca_wire::head_import::FileImportParams = serde_json::from_str(original).unwrap();
    assert_eq!(serde_json::to_string(&params).unwrap(), original);
    assert_eq!(
        broca_module::store_import::payload_digest(&params),
        "7926d1a0269bdbfb7a2fe1c7202e66d3145aa691b40bbd2b86f3f3788596bb33",
    );
}
