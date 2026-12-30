//! Oh My Pi discovery over the management surface, using an isolated agent tree.

use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use broca_core::FileLeaseStore;
use broca_module::executor::RunExecutor;
use broca_module::store_import::OmpAgentFolders;
use broca_module::store_open::{StoreRuntime, StoreSlot};
use broca_module::{DefaultOpener, LineageRegistry};
use broca_wire::import_list_sources::OP;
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

const FIXTURE_ID: &str = "00000000-0000-4000-8000-000000000065";
const FIXTURE_IMAGE: &str = "5e3d382db4dd83d59aa5742793ad6b7903409e865c83bcbc54835049f043bc15";

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../ck-session-import/tests/fixtures/omp-19.4.9")
}

struct ImportExecutor;

#[async_trait::async_trait]
impl RunExecutor for ImportExecutor {}

struct Rig {
    root: PathBuf,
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
            .join(format!("omp-list-sources-{}-{tag}", std::process::id()));
        broca_test_support::remove_rig_dir(&root);
        let state = root.join("state");
        let home = root.join("home");
        let agent = home.join(".local/share/omp");
        fs::create_dir_all(agent.join("sessions/fixture")).unwrap();
        fs::create_dir_all(agent.join("blobs")).unwrap();
        let xdg_alias = home.join(".local/share/../share");
        let folders = OmpAgentFolders::from_home(Some(&home), Some(&xdg_alias));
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
        let registry = Arc::new(address_inventory::test_registry(LineageRegistry::new(
            Arc::new(DefaultOpener::new(
                Arc::new(FileLeaseStore::new(state.join("leases"))),
                executor,
                Arc::new(StoreSlot::loaded(Arc::new(runtime))),
            )),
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
        Self {
            root,
            agent: agent.canonicalize().unwrap(),
            reader,
            writer,
            task,
            corr: 1,
        }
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

    async fn bind(&mut self, channel: u16, principal: Option<Principal>, scoped: bool) {
        let scope = scoped.then(|| {
            ScopeStamp::new(principal.clone().unwrap(), "head", 1, ScopeKind::Head)
                .with_owner_authorized(true)
        });
        let bind = ModuleControlRequest::RouteBind {
            route_channel: channel,
            epoch: 1,
            target: RouteTarget::ManagementSurface {
                module_id: "broca".into(),
            },
            identity: BindIdentity::new("runner", "omp-list-sources"),
            principal,
            consumer_capabilities: None,
            admission_facts: None,
            scope,
            role_versions: None,
            call_mode: None,
        };
        let (kind, body) = self.request(0, serde_json::to_value(bind).unwrap()).await;
        assert_eq!(kind, FrameType::Response, "{body}");
    }

    async fn list(&mut self, channel: u16, params: Value) -> Value {
        let (kind, body) = self
            .request(channel, json!({"method":OP,"params":params}))
            .await;
        assert_eq!(kind, FrameType::Response, "{body}");
        body["result"].clone()
    }

    fn journal(&self, name: &str) -> PathBuf {
        self.agent
            .join("sessions/fixture")
            .join(format!("{name}.jsonl"))
    }

    fn copy_journal(&self, fixture: &str, name: &str) -> PathBuf {
        let dest = self.journal(name);
        fs::copy(
            fixtures().join(format!("sessions/fixture/{fixture}.jsonl")),
            &dest,
        )
        .unwrap();
        dest
    }
}

fn reserved(module_id: &str) -> Option<Principal> {
    Some(Principal::Reserved {
        module_id: module_id.into(),
    })
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

#[tokio::test]
async fn lists_two_pages_and_imports_the_same_snapshot() {
    let mut rig = Rig::start("pages").await;
    let main = rig.copy_journal("01-compaction", &format!("01-{FIXTURE_ID}"));
    let fork = rig.copy_journal("fork", "02-fork");
    let invalid = rig.copy_journal("refuse-header", "03-invalid");
    let image = Path::new("blobs").join(FIXTURE_IMAGE);
    fs::copy(fixtures().join(&image), rig.agent.join(image)).unwrap();
    let tasks = main.with_extension("");
    fs::create_dir(&tasks).unwrap();
    fs::copy(
        fixtures().join("sessions/fixture/01-compaction/task-child.jsonl"),
        tasks.join("task-child.jsonl"),
    )
    .unwrap();

    let large = rig.journal("04-large");
    let mut f = File::create(&large).unwrap();
    writeln!(
        f,
        "{}",
        json!({
            "type": "session", "version": 3, "id": "large", "title": "Large",
            "timestamp": "2025-01-01T00:00:00.000Z", "cwd": "/synthetic/omp-fixture"
        })
    )
    .unwrap();
    f.set_len((1 << 30) + 1).unwrap();
    drop(f);

    rig.bind(1, reserved("magic-context"), false).await;
    rig.bind(2, reserved("prefrontal"), true).await;
    let page = rig.list(1, json!({"harness":"omp", "limit":2})).await;
    let rows = page["chats"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    let main_bytes = fs::read(&main).unwrap();
    assert_eq!(
        rows[0],
        json!({
            "path": main, "bytes": main_bytes.len(), "sha256": digest(&main_bytes),
            "session": FIXTURE_ID, "folder": "/synthetic/omp-fixture",
            "created_at_ms": 1_735_689_600_000_u64, "updated_at_ms": 1_735_689_607_000_u64,
            "writer_version": "19.4.9", "subagent": "no", "supported": true, "message_count": 4,
        })
    );
    assert_eq!(rows[1]["path"], json!(fork));
    assert_eq!(rows[1]["subagent"], "maybe");
    assert_eq!(page["next_after"], rows[1]["path"]);

    let last = rig
        .list(
            1,
            json!({"harness":"omp", "after":page["next_after"], "limit":2}),
        )
        .await;
    let invalid_bytes = fs::read(&invalid).unwrap();
    assert_eq!(
        last,
        json!({"chats": [
            {"path":invalid, "bytes":invalid_bytes.len(), "sha256":digest(&invalid_bytes),
                "supported":false, "subagent":"no", "unsupported":{"code":"header_invalid"}},
            {"path":large, "bytes":(1_u64 << 30) + 1, "session":"large", "title":"Large",
                "folder":"/synthetic/omp-fixture", "created_at_ms":1_735_689_600_000_u64,
                "updated_at_ms":1_735_689_600_000_u64, "supported":false, "subagent":"no",
                "unsupported":{"code":"too_large"}}
        ]})
    );

    let (kind, body) = rig.request(2, json!({"method":"session.import", "params":{
        "import_id":"listed-omp-session",
        "source":{"harness":"omp", "session":rows[0]["session"], "path":rows[0]["path"], "sha256":rows[0]["sha256"]},
        "origin":{"kind":"import", "source_ref":"omp:fixture"},
    }})).await;
    assert_eq!(kind, FrameType::Response, "{body}");
    let placed = body["result"]["moves"]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["entry"].is_u64() && row["added"] != true)
        .count();
    assert_eq!(rows[0]["message_count"], placed);
    assert_eq!(fs::read(main).unwrap(), main_bytes);
}

#[tokio::test]
async fn list_refreshes_folders_and_import_refuses_a_moved_profile() {
    let mut rig = Rig::start("fresh-folders").await;
    rig.bind(1, reserved("magic-context"), false).await;
    rig.bind(2, reserved("prefrontal"), true).await;
    assert_eq!(
        rig.list(1, json!({"harness":"omp"})).await,
        json!({"chats":[]})
    );

    let legacy = rig.root.join("home/.omp/agent");
    let profile = rig.agent.join("profiles/synthetic");
    let mut expected = Vec::new();
    for (folder, id) in [
        (&rig.agent, "base"),
        (&legacy, "legacy"),
        (&profile, "profile"),
    ] {
        let sessions = folder.join("sessions/fixture");
        fs::create_dir_all(&sessions).unwrap();
        let journal = sessions.join(format!("{id}.jsonl"));
        fs::write(
            &journal,
            json!({"type":"session", "id":id}).to_string() + "\n",
        )
        .unwrap();
        expected.push(journal.canonicalize().unwrap());
    }
    expected.sort();
    let first = rig.list(1, json!({"harness":"omp"})).await;
    let rows = first["chats"].as_array().unwrap();
    assert_eq!(
        Value::Array(rows.iter().map(|row| row["path"].clone()).collect()),
        json!(expected)
    );
    let profile_row = rows.iter().find(|row| row["session"] == "profile").unwrap();

    let retired = rig.root.join("retired-profile");
    fs::rename(&profile, &retired).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(&retired, &profile).unwrap();
    broca_test_support::remove_rig_dir(&legacy);

    let moved_journal = retired
        .join("sessions/fixture/profile.jsonl")
        .canonicalize()
        .unwrap();
    for path in [profile_row["path"].clone(), json!(moved_journal)] {
        let (kind, body) = rig.request(2, json!({"method":"session.import", "params":{
            "import_id":"moved-omp-profile",
            "source":{"harness":"omp", "session":profile_row["session"], "path":path, "sha256":profile_row["sha256"]},
            "origin":{"kind":"import", "source_ref":"omp:fixture"},
        }})).await;
        assert_eq!(kind, FrameType::Error, "{body}");
        assert_eq!(body["code"], "import_path_refused", "{body}");
        assert_eq!(body["detail"]["field"], "source.path", "{body}");
    }

    let refreshed = rig.list(1, json!({"harness":"omp"})).await;
    let base_row = rows.iter().find(|row| row["session"] == "base").unwrap();
    assert_eq!(refreshed, json!({"chats":[base_row]}));
}

#[tokio::test]
async fn session_filter_confirms_header_id_and_pages_matches() {
    let mut rig = Rig::start("session-filter").await;
    let expected = rig.copy_journal("01-compaction", &format!("02-{FIXTURE_ID}"));
    rig.copy_journal("fork", &format!("01-{FIXTURE_ID}-different"));
    rig.copy_journal("refuse-header", &format!("03-{FIXTURE_ID}"));
    let image = Path::new("blobs").join(FIXTURE_IMAGE);
    fs::copy(fixtures().join(&image), rig.agent.join(image)).unwrap();

    rig.bind(1, reserved("prefrontal"), false).await;
    let page = rig
        .list(1, json!({"harness":"omp", "session":FIXTURE_ID, "limit":1}))
        .await;
    let rows = page["chats"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["path"], json!(expected));
    assert_eq!(rows[0]["session"], FIXTURE_ID);
    assert_eq!(rows[0]["sha256"], digest(&fs::read(&expected).unwrap()));
    assert!(page.get("next_after").is_none());

    assert_eq!(
        rig.list(1, json!({"harness":"omp", "session":"not-a-session"}))
            .await,
        json!({"chats": []})
    );
    assert_eq!(
        rig.list(
            1,
            json!({"harness":"omp", "session":FIXTURE_ID, "after":expected})
        )
        .await,
        json!({"chats": []})
    );
}

#[tokio::test]
async fn list_sources_validates_principal_and_params() {
    let mut rig = Rig::start("admission").await;
    for (channel, principal) in [(1, reserved("other")), (2, None)] {
        rig.bind(channel, principal, false).await;
        let (kind, body) = rig
            .request(channel, json!({"method":OP,"params":{"harness":"omp"}}))
            .await;
        assert_eq!(kind, FrameType::Error, "{body}");
        assert_eq!(body["code"], "op_not_allowed");
    }
    for (channel, principal) in [(3, Some(Principal::Direct)), (4, reserved("cingulate"))] {
        rig.bind(channel, principal, false).await;
        assert_eq!(
            rig.list(channel, json!({"harness":"omp"})).await,
            json!({"chats":[]})
        );
    }
    for params in [
        json!({"harness":"omp", "limit":0}),
        json!({"harness":"pi"}),
        json!({"harness":"unknown"}),
    ] {
        let (kind, body) = rig.request(3, json!({"method":OP,"params":params})).await;
        assert_eq!(kind, FrameType::Error, "{body}");
        assert_eq!(body["code"], "invalid_params");
    }
}

#[tokio::test]
async fn list_sources_defaults_to_200_and_caps_the_page_at_1000() {
    let mut rig = Rig::start("limits").await;
    for index in (0..1001).rev() {
        fs::write(
            rig.journal(&format!("{index:04}")),
            b"{\"type\":\"session\",\"id\":\"example\"}\n",
        )
        .unwrap();
    }
    rig.bind(1, reserved("magic-context"), false).await;
    let default = rig.list(1, json!({"harness":"omp"})).await;
    assert_eq!(default["chats"].as_array().unwrap().len(), 200);
    assert_eq!(default["next_after"], json!(rig.journal("0199")));
    let capped = rig
        .list(1, json!({"harness":"omp", "limit":u64::MAX}))
        .await;
    assert_eq!(capped["chats"].as_array().unwrap().len(), 1000);
    assert_eq!(capped["next_after"], json!(rig.journal("0999")));
}

#[tokio::test]
async fn session_lookup_refreshes_a_same_size_journal_when_its_mtime_changes() {
    let mut rig = Rig::start("mtime").await;
    let journal = rig.journal("recheck");
    let before = b"{\"type\":\"session\",\"id\":\"recheck\",\"title\":\"Before\"}\n";
    let after = b"{\"type\":\"session\",\"id\":\"recheck\",\"title\":\"Edited\"}\n";
    fs::write(&journal, before).unwrap();
    let modified = fs::metadata(&journal).unwrap().modified().unwrap();
    rig.bind(1, reserved("prefrontal"), false).await;

    let lookup = json!({"harness":"omp", "session":"recheck"});
    let first = rig.list(1, lookup.clone()).await;
    assert_eq!(first["chats"][0]["sha256"], digest(before));
    assert_eq!(rig.list(1, lookup.clone()).await, first);

    let mut changed = File::create(&journal).unwrap();
    changed.write_all(after).unwrap();
    changed
        .set_modified(modified - Duration::from_secs(10))
        .unwrap();
    drop(changed);
    let refreshed = rig.list(1, lookup).await;
    assert_eq!(refreshed["chats"][0]["bytes"], first["chats"][0]["bytes"]);
    assert_eq!(refreshed["chats"][0]["sha256"], digest(after));
    assert_eq!(refreshed["chats"][0]["title"], "Edited");
}

#[test]
fn manifest_declares_list_sources_as_a_management_query() {
    let manifest = broca_module_serve::manifest::manifest("broca");
    let wire = serde_json::to_value(manifest).unwrap();
    let ops: Vec<_> = wire["provides"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|role| role["operations"].as_array())
        .flatten()
        .filter(|op| op["name"] == OP)
        .collect();
    assert_eq!(ops.len(), 1);
    assert_eq!(ops[0]["kind"], "query");
    assert!(wire["flow_operations"]
        .as_array()
        .unwrap()
        .contains(&json!(OP)));
}
