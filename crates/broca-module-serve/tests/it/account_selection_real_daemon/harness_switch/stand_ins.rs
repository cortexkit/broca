//! The modules around the moved chat: the runner it comes from, and its compaction provider.

use super::*;
use std::collections::HashMap;
use subc_client_rs::{BindDecision, HandlerOutcome, ModuleHandler, RequestCtx, RouteBindRequest};
use subc_protocol::manifest::{CapabilityDeclarations, Concurrency, ModuleManifest, ProviderRole};

/// The runner that the chat comes from.
pub(super) const SOURCE: &str = "source-runner";
/// The chat's compaction provider.
pub(super) const COMPACTOR: &str = "example-compactor";

const PACKAGE: &str = "package-1";
/// Short, so that the package and its file have several pages.
const PAGE: usize = 1_500;

/// A sealed session that the other module wrote, with what that module reads from it. The key in
/// it is a published test key.
const RECORDED: &str =
    include_str!("../../../../../broca-module/tests/fixtures/sealed-pairs/claude-code.json");

/// The file that a message in use shows.
pub(super) fn document() -> Vec<u8> {
    let mut bytes = b"%PDF-1.7\n".to_vec();
    bytes.extend((0..2_000u32).flat_map(u32::to_le_bytes));
    bytes
}

/// The bytes of a package with `lines`, which the contract's own reader takes.
fn lines<'a>(lines: impl Iterator<Item = &'a Value>) -> Vec<u8> {
    let mut package = Vec::new();
    for line in lines {
        package.extend(serde_json::to_vec(line).unwrap());
        package.push(b'\n');
    }
    let mut decoder = Decoder::new(&package[..]).expect("a package of the contract");
    while decoder
        .next_entry()
        .expect("an entry of the contract")
        .is_some()
    {}
    decoder.finish().expect("a whole package");
    package
}

/// The digest of the picture in the chat's first message.
pub(super) fn old_picture(messages: &[Value]) -> String {
    let blocks = messages[0]["message"]["content"].as_array().unwrap();
    let picture = blocks.iter().find(|block| block["type"] == "media_ref");
    picture.unwrap()["sha256"].as_str().unwrap().to_owned()
}

/// The reference and the digest of every file that a package's entries show.
pub(super) fn files_in(entries: &[Value]) -> Vec<(String, String)> {
    let mut files = std::collections::BTreeMap::new();
    let mut open: Vec<&Value> = entries.iter().collect();
    while let Some(value) = open.pop() {
        if let (Some(named), Some(digest)) = (value["media_ref"].as_str(), value["sha256"].as_str())
        {
            files.insert(named.to_owned(), digest.to_owned());
        }
        match value {
            Value::Array(items) => open.extend(items),
            Value::Object(members) => open.extend(members.values()),
            _ => {}
        }
    }
    files.into_iter().collect()
}

/// A plan whose compaction is [`COMPACTOR`]'s.
pub(super) fn plan() -> Value {
    plan_with(&[])
}

/// [`plan`] with the one tool of each of `providers`, as `(module, tool)`.
pub(super) fn plan_with(providers: &[(&str, &str)]) -> Value {
    let tools_of = |(module, tool): &(&str, &str)| {
        json!({"provider": module,
            "tools": [{"name": tool, "capabilities": [format!("{module}:{tool}/v1")]}]})
    };
    let mut named = vec![json!({"provider": COMPACTOR, "tools": []})];
    named.extend(providers.iter().map(tools_of));
    let composition = json!({"providers": named,
        "compaction": {"provider": COMPACTOR}, "step_transform_items": []});
    let digest = cortexkit_role_tool_provider::catalog::composition_digest(&composition);
    let item =
        |(module, _): &(&str, &str)| json!({"provider": module, "preset": "chat", "params": {}});
    let items: Vec<_> = providers.iter().map(item).collect();
    json!({"tool_items": items, "system_text_items": [], "step_transform_items": [],
        "compaction_item": {"provider": COMPACTOR, "preset": "head", "params": {}},
        "composition_digest": digest.unwrap(), "composition": composition})
}

/// Registers `handler` as the module `manifest` describes.
pub(super) async fn register(
    connection_file: &Path,
    manifest: ModuleManifest,
    handler: impl ModuleHandler + 'static,
) -> tokio::task::JoinHandle<()> {
    let (_, serve) = subc_client_rs::serve_with_handle(connection_file, manifest, handler)
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = serve.await;
    })
}

/// A package, and the files it names by their references.
struct Package {
    bytes: Vec<u8>,
    files: HashMap<String, Vec<u8>>,
}

/// Serves packages and their files on the runner's role, as a runner that exported a chat does.
pub(super) struct SourceRunner {
    recorded: Value,
    /// The key that the recorded files are locked with, as the vault keeps it.
    pub(super) key: String,
    packages: Mutex<HashMap<String, Package>>,
    /// Who opened a route to it, and for which roles.
    pub(super) binds: Mutex<Vec<Value>>,
}

impl SourceRunner {
    pub(super) fn recorded() -> Self {
        let recorded: Value = serde_json::from_str(RECORDED).unwrap();
        let part = &recorded["part"];
        let border = part["through"]["ordinal"].as_u64().unwrap();
        let file = document();
        let digest = sha256(&file);
        let shown = json!({"kind": "file", "media_ref": digest, "mime": "application/pdf",
            "bytes": file.len(), "sha256": digest, "name": "report.pdf"});
        let with_id = |id: &str| {
            let mut file = shown.clone();
            file["id"] = json!(id);
            file
        };
        let text = |text: &str| json!({"kind": "text", "id": "0", "text": text});
        let call = |call_id: &str, output: &str| {
            json!({"kind": "tool", "id": "1", "call_id": call_id, "name": "echo",
                "input": {"for": call_id}, "status": "completed", "output_format": "text",
                "output": output, "output_bytes": output.len()})
        };
        let mut second = call("call-2", "in use result two");
        second["attachments"] = json!([with_id("2")]);
        let messages = [
            ("user", json!([text("a first question in use")])),
            (
                "assistant",
                json!([text("I look it up"), call("call-1", "in use result one")]),
            ),
            ("assistant", json!([text("a first reply in use")])),
            (
                "user",
                json!([text("a second question in use"), with_id("1")]),
            ),
            ("assistant", json!([text("I look again"), second])),
            ("assistant", json!([text("a second reply in use")])),
        ];
        let entries: Vec<Value> = (1u64..)
            .zip(messages)
            .map(|(n, (role, parts))| {
                json!({"source_entry": border + n, "source_mid": format!("in-use-{n}"),
                    "role": role, "parts": parts, "at_ms": 1_000 + n})
            })
            .collect();
        let last = entries.last().unwrap();
        let header = json!({
            "format": "harness-move/v1", "package_id": PACKAGE,
            "source": {"runner_module": SOURCE, "harness": "claude-code",
                "session_ref": "source-chat", "session": "ses-source-chat",
                "model": {"provider": "anthropic", "model": MODEL}},
            "through": {"mid": last["source_mid"], "source_entry": last["source_entry"]},
            "entries": entries.len(), "media": {"count": 1, "bytes": file.len()},
            "created_at_ms": 1, "sealed": {"parts": [part]}, "tag_floor": 40,
            "compaction": {"provider": COMPACTOR, "preset": "head"},
        });
        let package = Package {
            bytes: lines(std::iter::once(&header).chain(&entries)),
            files: HashMap::from([(digest, file)]),
        };
        Self {
            key: recorded["key"]["key"].as_str().unwrap().to_owned(),
            recorded,
            packages: Mutex::new(HashMap::from([(PACKAGE.to_owned(), package)])),
            binds: Mutex::default(),
        }
    }

    /// Writes the recorded files to `folder`, where this module looks for the other one's.
    pub(super) fn store_parts(&self, folder: &Path) {
        for (path, bytes) in self.recorded["files"].as_object().unwrap() {
            let path = folder.join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            let bytes = STANDARD.decode(bytes.as_str().unwrap()).unwrap();
            std::fs::write(path, bytes).unwrap();
        }
    }

    /// The number of the last message in the recorded files.
    pub(super) fn border(&self) -> u64 {
        self.recorded["part"]["through"]["ordinal"]
            .as_u64()
            .unwrap()
    }

    /// The messages in the recorded files, as their own module read them.
    pub(super) fn recorded_messages(&self) -> Vec<Value> {
        let read = &self.recorded["answers"]["read"];
        read["messages"].as_array().unwrap().clone()
    }

    /// The request that takes the chat into `session`.
    pub(super) fn import(&self, session: &str) -> Value {
        self.request(PACKAGE, session, json!([self.recorded["part"]]))
    }

    fn request(&self, id: &str, session: &str, parts: Value) -> Value {
        let packages = self.packages.lock().unwrap();
        let package = &packages[id].bytes;
        json!({
            "package": {"runner_module": SOURCE, "package_id": id,
                "bytes": package.len(), "sha256": sha256(package)},
            "move_id": MOVE_IN, "to": "broca",
            "model": {"provider": "anthropic", "model": MODEL},
            "session_name": session, "request_key": "take it in",
            "sealed": {"parts": parts},
        })
    }

    /// Takes over the chat that `chat` hands over, a package's lines, with its `files`. It has a
    /// turn here and is handed on. Gives the request that takes it into `session`.
    pub(super) fn go_on_with(
        &self,
        mut chat: Vec<Value>,
        files: HashMap<String, Vec<u8>>,
        session: &str,
    ) -> Value {
        const BACK: &str = "package-2";
        let newest = chat[0]["through"]["source_entry"].as_u64().unwrap();
        for (n, role, text) in [
            (1, "user", "a question in the other harness"),
            (2, "assistant", "a reply in the other harness"),
        ] {
            chat.push(
                json!({"source_entry": newest + n, "source_mid": format!("elsewhere-{n}"),
                "role": role, "parts": [{"kind": "text", "id": "0", "text": text}],
                "at_ms": 5_000 + n}),
            );
        }
        let entries = chat.len() - 1;
        let last = chat[entries].clone();
        let header = &mut chat[0];
        header["package_id"] = json!(BACK);
        header["source"] = json!({"runner_module": SOURCE, "harness": "claude-code",
            "session_ref": "the-chat-elsewhere", "session": "ses-elsewhere",
            "model": {"provider": "anthropic", "model": MODEL}});
        header["through"] =
            json!({"mid": last["source_mid"], "source_entry": last["source_entry"]});
        header["entries"] = json!(entries);
        let parts = header["sealed"]["parts"].clone();
        let bytes = lines(chat.iter());
        let package = Package { bytes, files };
        let mut packages = self.packages.lock().unwrap();
        packages.insert(BACK.to_owned(), package);
        drop(packages);
        self.request(BACK, session, parts)
    }

    pub(super) async fn serve(
        self: &Arc<Self>,
        connection_file: &Path,
    ) -> tokio::task::JoinHandle<()> {
        let pages = [ops::HARNESS_MOVE_PACKAGE_PAGE, ops::HARNESS_MOVE_MEDIA_PAGE];
        let mut manifest = management_manifest(SOURCE, &pages);
        manifest.capabilities = Some(CapabilityDeclarations {
            provides: vec![cortexkit_role_llm_runner::PROVIDES.to_owned()],
            requires: Vec::new(),
            must_never_reach: Vec::new(),
        });
        let served = Served(Arc::clone(self));
        register(connection_file, manifest, served).await
    }
}

struct Served(Arc<SourceRunner>);

#[async_trait]
impl ModuleHandler for Served {
    async fn on_bind(&self, request: &RouteBindRequest) -> BindDecision {
        let bind = json!({"principal": request.principal, "roles": request.role_versions});
        self.0.binds.lock().unwrap().push(bind);
        BindDecision::accept()
    }

    async fn handle(&self, _: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        let request: Value = serde_json::from_slice(&body).unwrap();
        let params = &request["params"];
        let packages = self.0.packages.lock().unwrap();
        let package = &packages[params["package_id"].as_str().unwrap()];
        let mut answer = json!({"package_id": params["package_id"]});
        let bytes = match request["method"].as_str() {
            Some(ops::HARNESS_MOVE_PACKAGE_PAGE) => &package.bytes,
            Some(ops::HARNESS_MOVE_MEDIA_PAGE) => {
                answer["media_ref"] = params["media_ref"].clone();
                &package.files[params["media_ref"].as_str().unwrap()]
            }
            other => panic!("a reader asks for pages only: {other:?}"),
        };
        let from = params["offset"].as_u64().unwrap() as usize;
        let limit = params["limit"].as_u64().unwrap() as usize;
        let to = (from + PAGE.min(limit)).min(bytes.len());
        answer["offset"] = json!(from);
        answer["data_base64"] = json!(STANDARD.encode(&bytes[from..to]));
        answer["sha256"] = json!(sha256(&bytes[from..to]));
        answer["next_offset"] = json!((to < bytes.len()).then_some(to));
        let reply = json!({ "result": answer });
        HandlerOutcome::Response(serde_json::to_vec(&reply).unwrap())
    }
}

/// A compaction provider that is ready and never has anything to change.
pub(super) struct Compactor;

impl Compactor {
    pub(super) async fn serve(connection_file: &Path) -> tokio::task::JoinHandle<()> {
        let manifest = ModuleManifest::builder(COMPACTOR, env!("CARGO_PKG_VERSION"))
            .provides(vec![ProviderRole::ToolProvider {
                tools: vec![],
                identity_scope: vec![],
                concurrency: Concurrency::ModuleManaged,
                emits_push: false,
                sub_supervises: false,
            }])
            .capabilities(Some(CapabilityDeclarations {
                provides: ["compaction-provider/v2", "compaction-sealed-history/v1"]
                    .map(str::to_owned)
                    .to_vec(),
                requires: Vec::new(),
                must_never_reach: Vec::new(),
            }))
            .build();
        register(connection_file, manifest, Self).await
    }
}

#[async_trait]
impl ModuleHandler for Compactor {
    async fn handle(&self, _: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        let request: Value = serde_json::from_slice(&body).unwrap();
        let answer = match request["method"].as_str() {
            Some("role.describe") => {
                let recorded: Value = serde_json::from_str(include_str!(
                    "../../../../../broca-subc/tests/fixtures/compaction-provider-v1/role-describe.json"
                ))
                .unwrap();
                recorded["canonical"][0]["answer"].clone()
            }
            Some("compaction.setup") => json!({"answer": "ready"}),
            Some("compaction.notice") => json!({"answer": "received"}),
            Some("compaction.ride") => json!({"answer": "nothing"}),
            _ => panic!("unexpected compaction request: {request}"),
        };
        HandlerOutcome::Response(serde_json::to_vec(&answer).unwrap())
    }
}
