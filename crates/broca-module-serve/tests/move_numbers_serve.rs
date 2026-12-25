//! The `numbers` and `parts` members of sealed move-list rows, read the way Magic Context reads
//! them: paged through `harness_move.list_page` after a real `session.import` over serve, and
//! checked against the `tag_checkpoint` that `session.install_view` accepts.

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

/// Every import here starts its numbers above this floor.
const FLOOR: u64 = 40;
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
    /// Broca's own import folder, where OpenCode 2 exports and source maps are admitted.
    home: PathBuf,
    /// The Oh My Pi agent folder the store admits journals from.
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
            .join(format!("move-numbers-{}-{tag}", std::process::id()));
        broca_test_support::remove_rig_dir(&root);
        let state = root.join("state");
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

    /// Binds `channel` as the scoped owner, or as Magic Context reading the sealed list.
    async fn bind(&mut self, channel: u16, reader: bool) {
        let owner = Principal::Reserved {
            module_id: "prefrontal-core".into(),
        };
        let scope =
            ScopeStamp::new(owner.clone(), "head", 1, ScopeKind::Head).with_owner_authorized(true);
        let magic_context = Principal::Reserved {
            module_id: "magic-context".into(),
        };
        let bind = ModuleControlRequest::RouteBind {
            route_channel: channel,
            epoch: 1,
            target: RouteTarget::ManagementSurface {
                module_id: "broca".into(),
            },
            identity: BindIdentity::new("runner", "move-numbers"),
            principal: Some(if reader { magic_context } else { owner }),
            consumer_capabilities: None,
            admission_facts: None,
            scope: Some(scope),
            role_versions: reader.then(|| [("compaction-runner".into(), "v1".into())].into()),
            call_mode: None,
        };
        let (kind, body) = self.request(0, serde_json::to_value(bind).unwrap()).await;
        assert_eq!(kind, FrameType::Response, "{body}");
    }

    /// Imports with `params` and returns the sealed list's handle from the reply.
    async fn import(&mut self, params: Value) -> Value {
        let (kind, body) = self
            .request(1, json!({"method":"session.import", "params":params}))
            .await;
        assert_eq!(kind, FrameType::Response, "{body}");
        body["result"]["list"].clone()
    }

    /// Reads the sealed list in small pages, as Magic Context pages a large one.
    async fn sealed(&mut self, list: &Value) -> Value {
        self.bind(2, true).await;
        let mut bytes = Vec::new();
        loop {
            let (kind, page) = self
                .request(
                    2,
                    json!({
                        "method": "harness_move.list_page",
                        "params": {"list_id": list["id"], "offset": bytes.len(), "limit": 256},
                    }),
                )
                .await;
            assert_eq!(kind, FrameType::Response, "{page}");
            let page: MoveListPageReply = serde_json::from_value(page).unwrap();
            bytes.extend(STANDARD.decode(page.data_base64).unwrap());
            match page.next_offset {
                Some(next) => assert_eq!(next, bytes.len() as u64),
                None => break,
            }
        }
        assert!(bytes.len() > 256, "the list must span pages");
        assert_eq!(digest(&bytes), list["sha256"].as_str().unwrap());
        serde_json::from_slice(&bytes).unwrap()
    }

    /// Checks that `session.install_view` refuses any checkpoint but `expected` and then
    /// accepts it.
    async fn install_checkpoint(&mut self, expected: u64) {
        let view = serde_json::to_value(broca_core::compaction_v2::protocol::view::View::seal(
            1,
            Vec::new(),
        ))
        .unwrap();
        let (kind, refused) = self
            .request(
                1,
                json!({"method":"session.install_view",
                    "params":{"view":view, "tag_checkpoint":expected + 1}}),
            )
            .await;
        assert_eq!(kind, FrameType::Error, "{refused}");
        assert_eq!(refused["code"], "tag_checkpoint_mismatch", "{refused}");
        assert_eq!(refused["detail"]["expected"], expected, "{refused}");
        let (kind, installed) = self
            .request(
                1,
                json!({"method":"session.install_view",
                    "params":{"view":view, "tag_checkpoint":expected}}),
            )
            .await;
        assert_eq!(kind, FrameType::Response, "{installed}");
    }

    /// Writes an Oh My Pi journal of `lines` into the agent folder and returns its import
    /// request, with a sealed list requested.
    fn omp_journal(&self, name: &str, lines: &[Value]) -> Value {
        let path = self.agent.join(format!("sessions/fixture/{name}.jsonl"));
        let bytes = lines
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        fs::write(&path, &bytes).unwrap();
        json!({
            "import_id": name,
            "source": {"harness":"omp", "path":path, "session":lines[0]["id"],
                "sha256":digest(bytes.as_bytes())},
            "origin": {"kind":"import", "source_ref":"omp:fixture"},
            "tag_floor": FLOOR,
            "move_list": seal_request(),
        })
    }

    fn copy_image(&self) {
        let name = Path::new("blobs").join(IMAGE);
        fs::copy(fixtures().join(&name), self.agent.join(name)).unwrap();
    }
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn seal_request() -> Value {
    json!({"reader":"magic-context", "preset":"head", "model":{"provider":"stub", "model":"m"}})
}

fn rows(sealed: &Value) -> &Vec<Value> {
    sealed["messages"].as_array().unwrap()
}

fn part_descriptions(row: &Value) -> Value {
    let mut parts = row["parts"].clone();
    for part in parts.as_array_mut().unwrap() {
        let members = part.as_object_mut().unwrap();
        members.remove("edit_id");
        members.remove("digest");
    }
    parts
}

/// The highest number on the list, or the floor when no row is numbered.
fn highest(sealed: &Value) -> u64 {
    rows(sealed)
        .iter()
        .flat_map(|row| {
            row.get("numbers")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
        })
        .map(|number| number["number"].as_u64().unwrap())
        .max()
        .unwrap_or(sealed["tag_floor"].as_u64().unwrap())
}

#[tokio::test]
async fn omp_numbers_count_only_placed_text_and_calls_and_skip_tool_rows() {
    let mut rig = Rig::start("omp").await;
    rig.copy_image();
    let params = rig.omp_journal(
        "numbers",
        &[
            json!({"type":"session", "id":"move-numbers", "version":3}),
            json!({"type":"message", "id":"user", "parentId":null,
                "message":{"role":"user", "content":"Open a file."}}),
            json!({"type":"message", "id":"assistant", "parentId":"user",
            "message":{"role":"assistant", "content":[
                {"type":"redactedThinking", "data":"omitted"},
                {"type":"thinking", "thinking":"Check the file."},
                {"type":"text", "text":"Opening it."},
                {"type":"image", "mimeType":"image/png", "data":format!("blob:sha256:{IMAGE}")},
                {"type":"toolCall", "id":"call-1", "name":"read", "arguments":{}},
            ]}}),
            json!({"type":"message", "id":"tool", "parentId":"assistant",
            "message":{"role":"toolResult", "toolCallId":"call-1", "content":[
                {"type":"text", "text":"File read."},
            ]}}),
            json!({"type":"message", "id":"reply", "parentId":"tool",
            "message":{"role":"assistant", "content":[{"type":"text", "text":"Done."}]}}),
        ],
    );
    let list = rig.import(params).await;
    let sealed = rig.sealed(&list).await;
    let rows = rows(&sealed);
    let mids: Vec<_> = rows.iter().map(|row| row["source_mid"].clone()).collect();
    assert_eq!(mids, ["user", "assistant", "tool", "reply"], "{sealed}");

    // The user's one text part takes the first number above the floor, so the assistant's
    // entry starts from b = FLOOR + 1.
    assert_eq!(rows[0]["numbers"], json!([{"part":0, "number":FLOOR + 1}]));
    let b = FLOOR + 1;
    // The redacted thinking is dropped; the placed content is thinking, text, image, call.
    assert_eq!(
        rows[1]["numbers"],
        json!([{"part":1, "number":b + 1}, {"part":3, "number":b + 2}])
    );
    assert_eq!(
        part_descriptions(&rows[1]),
        json!([
            {"part":"0", "kind":"reasoning"},
            {"part":"1", "kind":"text", "text_ordinal":0},
            {"part":"2", "kind":"file"},
            {"part":"3", "kind":"tool_call", "call_id":"call-1"},
        ])
    );
    assert!(rows[2].get("numbers").is_none(), "{}", rows[2]);
    let tool_parts = rows[2]["parts"].as_array().unwrap();
    assert!(!tool_parts.is_empty());
    assert!(tool_parts.iter().all(|part| part["kind"] == "tool_result"));
    assert_eq!(rows[3]["numbers"], json!([{"part":0, "number":b + 3}]));

    assert_eq!(highest(&sealed), b + 3);
    rig.install_checkpoint(b + 3).await;
}

#[tokio::test]
async fn omp_move_list_text_ordinals_count_source_text_including_empty_blocks() {
    let mut rig = Rig::start("omp-text-ordinals").await;
    rig.copy_image();
    let params = rig.omp_journal(
        "text-ordinals",
        &[
            json!({"type":"session", "id":"move-numbers", "version":3}),
            json!({"type":"message", "id":"plain", "parentId":null,
                "message":{"role":"user", "content":"Open a file."}}),
            json!({"type":"message", "id":"thinking", "parentId":"plain",
            "message":{"role":"assistant", "content":[
                {"type":"thinking", "thinking":"Check the file."},
                {"type":"text", "text":"First."},
                {"type":"text", "text":""},
                {"type":"text", "text":"Last."},
            ]}}),
            json!({"type":"message", "id":"image", "parentId":"thinking",
            "message":{"role":"user", "content":[
                {"type":"image", "mimeType":"image/png", "data":format!("blob:sha256:{IMAGE}")},
                {"type":"text", "text":"What about this?"},
            ]}}),
            json!({"type":"custom_message", "id":"custom", "parentId":"image",
                "customType":"context", "content":[{"type":"text", "text":"A custom note."}]}),
        ],
    );
    let list = rig.import(params).await;
    let sealed = rig.sealed(&list).await;
    let [plain, thinking, image, custom] = rows(&sealed).as_slice() else {
        panic!("expected four placed rows: {sealed}");
    };
    let check = |row: &Value, mid, expected: &[(&str, Option<u64>)]| {
        assert_eq!(row["source_mid"], mid);
        let parts = row["parts"].as_array().unwrap();
        assert_eq!(parts.len(), expected.len(), "{row}");
        for (part, (kind, ordinal)) in parts.iter().zip(expected) {
            assert_eq!(part["kind"], *kind, "{row}");
            assert_eq!(
                part.get("text_ordinal").cloned(),
                ordinal.map(|n| json!(n)),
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
    assert_eq!(thinking["parts"][2]["empty"], true);
    check(image, "image", &[("file", None), ("text", Some(0))]);
    check(custom, "custom", &[("text", None)]);
}

#[tokio::test]
async fn opencode2_move_list_numbers_match_its_install_checkpoint() {
    let mut rig = Rig::start("opencode2").await;
    let export = json!({
        "info": {"id": "ses_head"},
        "messages": [
            {"id": "msg_u1", "type": "user", "time": {"created": 1000}, "text": "Look."},
            {"id": "msg_a1", "type": "assistant", "time": {"created": 2000, "completed": 3000},
             "content": [
                {"type": "reasoning", "text": "Read it first."},
                {"type": "text", "text": "Reading the file."},
                {"type": "tool", "id": "call_1", "name": "read",
                 "state": {"status": "completed", "input": {"path": "a"},
                           "content": [{"type": "text", "text": "contents"}]}}
             ]},
            {"id": "msg_a2", "type": "assistant", "time": {"created": 4000, "completed": 4500},
             "content": [{"type": "text", "text": "Done."}]}
        ]
    });
    let map = json!({
        "source": {"harness":"claude-code", "session":"synthetic-old-session"},
        "rows": [
            {"id":"msg_u1", "source_mid":"old_u1", "source_entry":1},
            {"id":"msg_a1", "source_mid":"old_a1", "source_entry":2},
            {"id":"msg_a2", "source_mid":"old_a2", "source_entry":3},
        ],
    });
    let write = |name: &str, value: &Value| {
        let path = rig.home.join(name);
        let bytes = serde_json::to_vec(value).unwrap();
        fs::write(&path, &bytes).unwrap();
        (path, digest(&bytes))
    };
    let (export_path, export_sha) = write("export.json", &export);
    let (map_path, map_sha) = write("source-map.json", &map);
    let mut move_list = seal_request();
    move_list["source_map"] = json!({"path":map_path, "sha256":map_sha});
    let list = rig
        .import(json!({
            "import_id": "opencode2-numbers",
            "source": {"harness":"opencode2", "path":export_path, "session":"ses_head",
                "sha256":export_sha},
            "origin": {"kind":"import", "source_ref":"thalamus:ses_head"},
            "tag_floor": FLOOR,
            "move_list": move_list,
        }))
        .await;
    let sealed = rig.sealed(&list).await;
    let described: Vec<_> = rows(&sealed)
        .iter()
        .map(|row| {
            (
                row["entry"].clone(),
                row.get("numbers").cloned(),
                part_descriptions(row),
            )
        })
        .collect();
    assert_eq!(
        described,
        [
            (
                json!(1),
                Some(json!([{"part":0, "number":FLOOR + 1}])),
                json!([{"part":"0", "kind":"text"}]),
            ),
            (
                json!(2),
                Some(json!([{"part":1, "number":FLOOR + 2}, {"part":2, "number":FLOOR + 3}])),
                json!([
                    {"part":"0", "kind":"reasoning"},
                    {"part":"1", "kind":"text"},
                    {"part":"2", "kind":"tool_call", "call_id":"call_1"},
                ]),
            ),
            // The tool results broca split off the assistant row take no number.
            (json!(3), None, json!([{"part":"0", "kind":"tool_result"}])),
            (
                json!(4),
                Some(json!([{"part":0, "number":FLOOR + 4}])),
                json!([{"part":"0", "kind":"text"}]),
            ),
        ],
        "{sealed}"
    );
    assert_eq!(rows(&sealed)[2]["added"], true);
    assert_eq!(highest(&sealed), FLOOR + 4);
    rig.install_checkpoint(FLOOR + 4).await;
}

#[tokio::test]
async fn a_list_with_no_numbered_part_gives_the_floor() {
    let mut rig = Rig::start("floor").await;
    let thinking = |id: &str, parent: Value| {
        json!({"type":"message", "id":id, "parentId":parent,
        "message":{"role":"assistant", "content":[
            {"type":"thinking", "thinking":format!("Thinking {id}, with enough text to fill the pages.")},
        ]}})
    };
    let params = rig.omp_journal(
        "floor",
        &[
            json!({"type":"session", "id":"move-floor", "version":3}),
            thinking("first", Value::Null),
            thinking("second", json!("first")),
        ],
    );
    let list = rig.import(params).await;
    let sealed = rig.sealed(&list).await;
    assert_eq!(rows(&sealed).len(), 2, "{sealed}");
    for row in rows(&sealed) {
        assert!(row.get("numbers").is_none(), "{row}");
        assert_eq!(
            part_descriptions(row),
            json!([{"part":"0", "kind":"reasoning"}])
        );
    }
    assert_eq!(highest(&sealed), FLOOR);
    rig.install_checkpoint(FLOOR).await;
}
