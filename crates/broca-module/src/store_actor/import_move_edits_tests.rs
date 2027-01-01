use std::fs;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use broca_wire::head_import::{MoveListPageReply, SealMoveList};
use serde_json::{json, value::to_raw_value, Value};

use super::*;
use crate::executor::RunExecutor;
use crate::store_entries::{serve_compaction, EntryAttribution};
use crate::store_import::{MoveSetup, OmpAgentFolders};

#[path = "import_split_render_tests.rs"]
mod split_render;

const READER: &str = "magic-context";
const TYPE_OPENCODE: &str = "opencode2";
type Actor = StoreActor<&'static MemoryBackend>;

pub(super) struct MoveExecutor;

#[async_trait::async_trait]
impl RunExecutor for MoveExecutor {
    async fn move_setup(
        &self,
        request: &SealMoveList,
    ) -> Result<MoveSetup, crate::executor::ModelFactsError> {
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

fn seal() -> Value {
    json!({"reader":READER, "preset":"head", "model":{"provider":"stub", "model":"m"}})
}

pub(super) fn opencode2() -> (Source, FileImportParams) {
    let export = include_bytes!(
        "../../../ck-session-import/tests/fixtures/thalamus-export-v1/opencode2/export.json"
    );
    let sends = include_bytes!(
        "../../../ck-session-import/tests/fixtures/thalamus-export-v1/opencode2/export.sends.json"
    );
    let source = Source::of(TYPE_OPENCODE, export.to_vec(), Some(sends.to_vec()));
    let export: Value = serde_json::from_slice(export).unwrap();
    let session = export["info"]["id"].as_str().unwrap();
    let rows: Vec<_> = export["messages"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .map(|(i, row)| json!({"id":row["id"], "source_mid":row["id"], "source_entry":i + 1}))
        .collect();
    let map = json!({"source":{"harness":TYPE_OPENCODE, "session":session}, "rows":rows});
    let bytes = serde_json::to_vec(&map).unwrap();
    let path = source.dir.join("source-map.json");
    fs::write(&path, &bytes).unwrap();
    let mut list = seal();
    list["source_map"] =
        json!({"path":path, "sha256":format!("{:x}", sha2::Sha256::digest(&bytes))});
    let mut params = source.params("sealed-opencode2-edits");
    params.source.session = session.into();
    params.move_list = Some(serde_json::from_value(list).unwrap());
    (source, params)
}

fn omp() -> (Source, FileImportParams) {
    let journal = include_bytes!(
        "../../../ck-session-import/tests/fixtures/omp-19.4.9/sessions/fixture/07-cleanup.jsonl"
    );
    let mut source = Source::of("omp", journal.to_vec(), None);
    let agent = source.dir.join(".omp/agent");
    let path = agent.join("sessions/fixture/07-cleanup.jsonl");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, journal).unwrap();
    let blobs = agent.join("blobs");
    fs::create_dir_all(&blobs).unwrap();
    fs::write(
        blobs.join("5e3d382db4dd83d59aa5742793ad6b7903409e865c83bcbc54835049f043bc15"),
        include_bytes!("../../../ck-session-import/tests/fixtures/omp-19.4.9/blobs/5e3d382db4dd83d59aa5742793ad6b7903409e865c83bcbc54835049f043bc15"),
    )
    .unwrap();
    source.roots = Arc::new(
        (*source.roots)
            .clone()
            .with_omp_agent_folders(OmpAgentFolders::from_home(Some(&source.dir), None)),
    );
    let mut params = source.params("sealed-omp-edits");
    params.source.harness = ImportHarness::Omp;
    params.source.path = path.display().to_string();
    params.source.session = "00000000-0000-4000-8000-00000000006f".into();
    params.move_list = Some(serde_json::from_value(seal()).unwrap());
    (source, params)
}

async fn request(actor: &Actor, method: &str, params: Value) -> Value {
    let body = serve_compaction(
        &actor.parts,
        Some(&actor.session),
        &bind(),
        Some(READER),
        method,
        &to_raw_value(&params).unwrap(),
        &EntryAttribution::Known(false),
        None,
    )
    .await
    .unwrap_or_else(|refused| panic!("{method}: {refused:?}"));
    serde_json::from_str(body.get()).unwrap()
}

fn name_compaction_provider(actor: &mut Actor) {
    let plan = json!({"compaction_item":{"provider":READER, "preset":"head"}});
    let manifest = serde_json::from_value(json!({
        "plan":plan.to_string(),
        "plan_identity":"plan", "composition_digest":"composition", "tools":[],
        "system_text":"", "system_digest":"system", "join_version":1, "role_versions":{},
        "fetches":[], "declarations":[]
    }))
    .unwrap();
    // Give the seeded run a plan for the read's normal admission without starting a new run,
    // which would make the imported session ineligible for install_view.
    let start = actor
        .session
        .operations
        .run
        .as_mut()
        .unwrap()
        .start
        .as_mut()
        .unwrap();
    let rest =
        broca_session_loop::run::manifest_parts(&manifest, &mut actor.parts, &mut start.setup)
            .unwrap();
    start.run_choices = Some(json!({"manifest":rest}));
}

fn assert_part_parity(rows: &[Value], page: &Value, needs_reasoning: bool) {
    let entries = page["entries"].as_array().unwrap();
    let mut editable = std::collections::BTreeSet::new();
    let mut results = 0;
    for row in rows {
        let Some(parts) = row["parts"].as_array() else {
            continue;
        };
        let served = entries
            .iter()
            .find(|entry| entry["mid"] == row["mid"])
            .and_then(|entry| entry["parts"].as_array())
            .map_or(&[][..], Vec::as_slice);
        let mut matched = 0;
        for part in parts {
            if let Some(entry_part) = served.iter().find(|p| p["id"] == part["part"]) {
                assert_eq!(
                    part["edit_id"], entry_part["id"],
                    "missing or wrong edit_id: {row}"
                );
                assert_eq!(part["digest"], entry_part["digest"], "wrong digest: {row}");
                assert!(part["digest"].is_string(), "{row}");
                if part["kind"] == "reasoning" {
                    assert!(part.get("signed").is_none(), "{row}");
                }
                editable.insert(part["kind"].as_str().unwrap());
                matched += 1;
            } else {
                assert!(
                    part["kind"] == "tool_result" || part["empty"] == true,
                    "{row}"
                );
                assert!(
                    part.get("edit_id").is_none() && part.get("digest").is_none(),
                    "{row}"
                );
                results += usize::from(part["kind"] == "tool_result");
            }
        }
        assert_eq!(served.len(), matched, "{row}");
    }
    assert!(editable.contains("text") && editable.contains("tool_call"));
    assert!(!needs_reasoning || editable.contains("reasoning"));
    assert!(results > 0);
}

fn list_view(rows: &[Value], wrong_expect: bool) -> View {
    let mut text = rows.iter().flat_map(|row| {
        row["parts"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|part| {
                (part["kind"] == "text" && part["edit_id"].is_string())
                    .then_some((&row["mid"], part))
            })
    });
    let (drop_mid, dropped) = text.next().expect("editable text for Drop");
    let (replace_mid, replace_part) = text.next().expect("editable text for Replace");
    assert_ne!(dropped["digest"], replace_part["digest"]);
    let expect = if wrong_expect {
        &dropped["digest"]
    } else {
        &replace_part["digest"]
    };
    view_of(
        1,
        vec![
            (
                1,
                drop_part(
                    drop_mid.as_str().unwrap(),
                    dropped["edit_id"].as_str().unwrap(),
                ),
            ),
            (
                1,
                EditOp::Replace {
                    mid: replace_mid.as_str().unwrap().into(),
                    part: replace_part["edit_id"].as_str().unwrap().into(),
                    field: "text".into(),
                    value: json!("Shortened."),
                    expect: serde_json::from_value(expect.clone()).unwrap(),
                },
            ),
        ],
    )
}

/// Seals a list of what the import of `built` moved, and checks it against the session's entries.
async fn check_import(built: fn() -> (Source, FileImportParams), needs_reasoning: bool) {
    let (source, params) = built();
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let mut actor = StoreActor::new(
        bind(),
        create(backend).await.unwrap(),
        Arc::new(MoveExecutor),
        Box::<MemoryParts>::default(),
    )
    .with_import_staging(Arc::new(
        crate::store_import_stage::MemoryImportStaging::new(backend, deployment()),
    ));
    let list = imported(actor.store_command(source.import(params)).await.0)
        .list
        .expect("import sealed the list");

    // The reader can page the list even before a plan admits it to session.entries.
    let mut bytes = Vec::new();
    loop {
        let page: MoveListPageReply = serde_json::from_value(
            request(
                &actor,
                "harness_move.list_page",
                json!({"list_id":list.id, "offset":bytes.len(), "limit":512}),
            )
            .await,
        )
        .unwrap();
        bytes.extend(STANDARD.decode(page.data_base64).unwrap());
        match page.next_offset {
            Some(next) => assert_eq!(next, bytes.len() as u64),
            None => break,
        }
    }
    assert_eq!(format!("{:x}", sha2::Sha256::digest(&bytes)), list.sha256);
    let sealed: Value = serde_json::from_slice(&bytes).unwrap();
    let rows = sealed["messages"].as_array().unwrap();
    let select = json!({"select":{"by":"after"}, "detail":"full"});

    name_compaction_provider(&mut actor);
    let before = request(&actor, "session.entries", select.clone()).await;
    assert!(
        before["next_after"].is_null(),
        "the fixture fits in one entries page"
    );
    assert_part_parity(rows, &before, needs_reasoning);

    let wrong = list_view(rows, true);
    let (outcome, _) = actor.store_command(install_view(&wrong)).await;
    let StoreOutcome::Refused(refusal) = outcome else {
        panic!("wrong expect: {outcome:?}")
    };
    assert_eq!(refusal.code, "invalid_params");
    assert!(
        refusal
            .message
            .contains("do not match the imported conversation"),
        "{refusal:?}"
    );

    let view = list_view(rows, false);
    let (outcome, _) = actor.store_command(install_view(&view)).await;
    let StoreOutcome::ViewInstalled(installed) = outcome else {
        panic!("list-only view: {outcome:?}")
    };
    assert_eq!(installed.checksum, view.checksum.to_string());
    let after = request(&actor, "session.entries", select).await;
    assert_part_parity(rows, &after, needs_reasoning);
}

#[tokio::test]
async fn sealed_omp_edit_metadata_matches_admitted_entries_before_and_after_install() {
    crate::chat_start::at_each_start(|| check_import(omp, true)).await;
}

#[tokio::test]
async fn sealed_opencode2_edit_metadata_matches_admitted_entries_before_and_after_install() {
    check_import(opencode2, false).await;
}
