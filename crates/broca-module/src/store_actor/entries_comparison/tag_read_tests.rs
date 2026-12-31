//! `session.read {tag, call_key}` (llm-runner `tag_read`) over a session kept in the session
//! store, through the module's registry: a number the model cites in a call resolves to the
//! part the request that made the call showed under it, and to nothing else.

use std::collections::BTreeSet;

use broca_session_store::record::{Placement, Record, TagRange};
use cortexkit_role_llm_runner::errors::{UNKNOWN_CALL, UNKNOWN_TAG};
use cortexkit_role_llm_runner::tag_read::{TagReadAnswer, TagReadRequest, TagWindow};

use super::tag_map_tests::{
    closed, entry_of, later_run, map_rows, noted_session, owned, prompt_at, seal_before_second_run,
    shown_numbers, writer, OWNER,
};
use super::*;
use crate::serve::ServeError;

/// The session as stored, read through the module's store wherever it keeps it.
pub(super) async fn stored(
    side: &Side,
) -> Arc<crate::store_read::StoredView<broca_session_store::backend::LocalBackend>> {
    let store = side
        .registry
        .store_holding(&side.key)
        .unwrap()
        .expect("the session is kept in the new storage");
    store
        .current_view(&side.key)
        .await
        .unwrap()
        .expect("the session was written")
}

/// The registry's answer to a tag read of `tag` in call `call_key`'s request, from the session's
/// owner on an unstamped route.
pub(super) async fn tag_read(
    side: &Side,
    tag: u64,
    call_key: &str,
) -> Result<TagReadAnswer, ServeError> {
    tag_read_as_owner(side, TagReadRequest::new(tag, call_key)).await
}

async fn tag_read_as_owner(
    side: &Side,
    request: TagReadRequest,
) -> Result<TagReadAnswer, ServeError> {
    let owner = broca_protocol::BindPrincipal::Reserved {
        module_id: OWNER.into(),
    };
    serve_tag_read(
        side,
        &request,
        &owner,
        &broca_protocol::SendScope::Unstamped,
    )
    .await
}

/// [`tag_read`] from `principal` on a route stamped `scope`.
async fn read_as(
    side: &Side,
    tag: u64,
    call_key: &str,
    principal: &broca_protocol::BindPrincipal,
    scope: &broca_protocol::SendScope,
) -> Result<TagReadAnswer, ServeError> {
    serve_tag_read(side, &TagReadRequest::new(tag, call_key), principal, scope).await
}

pub(super) async fn serve_tag_read(
    side: &Side,
    request: &TagReadRequest,
    principal: &broca_protocol::BindPrincipal,
    scope: &broca_protocol::SendScope,
) -> Result<TagReadAnswer, ServeError> {
    let request = chat_start::asked(serde_json::to_value(request).unwrap());
    let request = serde_json::from_value(request).unwrap();
    crate::serve::ServeHandler::tag_read(
        &side.registry,
        &side.key,
        &request,
        Some(principal),
        scope,
    )
    .await
    .map(|answer| {
        let answer = answer.expect("the session is kept in the new storage");
        serde_json::from_value(chat_start::value(serde_json::to_value(answer).unwrap())).unwrap()
    })
}

/// The code a refused tag read answers with.
pub(super) fn refusal_code(result: Result<TagReadAnswer, ServeError>) -> &'static str {
    match result {
        Err(ServeError::TagReadRefused { code, .. }) => code,
        other => panic!("expected a tag read refusal, got {other:?}"),
    }
}

/// The key of the session's one dispatched call, and the part numbers its batch's start recorded.
pub(super) async fn the_call(side: &Side) -> (String, BTreeSet<u64>) {
    // An import's seeded run dispatched nothing, so the first intent is the run's own call.
    let records = stored(side).await.records_from(1).await.unwrap();
    let (at, intent) = records
        .iter()
        .find_map(|(seq, record)| match record {
            Record::ToolIntent(intent) => Some((*seq, intent.clone())),
            _ => None,
        })
        .expect("the tool turn's call was dispatched");
    let key = intent.call_key.expect("the call has a key");
    let shown = records
        .iter()
        .filter(|(seq, _)| *seq < at)
        .find_map(|(_, record)| match record {
            Record::BatchStart(batch) if batch.batch_id == intent.batch_id => {
                Some(batch.shown_tags.clone())
            }
            _ => None,
        })
        .expect("the call's batch start");
    (key, expand(&shown))
}

/// Every number `ranges` hold.
fn expand(ranges: &[TagRange]) -> BTreeSet<u64> {
    ranges
        .iter()
        .flat_map(|range| range.first..=range.last)
        .map(chat_start::tag)
        .collect()
}

/// The batch of a call records exactly the numbers its request showed; each resolves
/// to the message and part the session's tag map names for it, served as `session.read` serves
/// the message, display facts included.
#[tokio::test]
async fn each_number_the_calls_request_showed_resolves_to_its_part() {
    chat_start::at_each_start(|| {
        Box::pin(each_number_the_calls_request_showed_resolves_to_its_part_at())
    })
    .await;
}

async fn each_number_the_calls_request_showed_resolves_to_its_part_at() {
    let side = noted_session(vec![text_step("a4", "Noted.")]).await;
    // r1's step is the provider's first call; r2's tool turn its second.
    let shown_in_request = shown_numbers(&prompt_at(&side, 1));
    let (key, recorded) = the_call(&side).await;
    assert!(!recorded.is_empty(), "the request showed numbers");
    assert_eq!(
        recorded, shown_in_request,
        "the batch recorded what its request showed"
    );
    let rows = map_rows(&side).await;
    for tag in &recorded {
        let row = rows
            .iter()
            .find(|row| row.tag == *tag)
            .expect("the session numbers every number a request showed");
        let answer = tag_read(&side, *tag, &key)
            .await
            .expect("a shown number resolves");
        assert_eq!(
            (
                answer.entry.ordinal,
                answer.entry.mid.as_str(),
                u64::from(answer.part)
            ),
            (row.ordinal, row.mid.as_str(), row.part),
            "number {tag}"
        );
        assert!(!answer.host, "broca writes no host parts");
        let mut read = crate::serve::SessionReadRequest::new(
            side.key.clone(),
            Some(chat_start::asked_ordinal(row.ordinal)),
            Some(1),
        );
        read.include_display_facts = true;
        let page = crate::serve::ServeHandler::read(&side.registry, read)
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(&answer.entry).unwrap(),
            chat_start::value(serde_json::to_value(&page.messages[0]).unwrap()),
            "number {tag}'s message, as session.read serves it with display facts"
        );
    }
}

/// A tag read always serves display facts, so the part of a call that ended tells its end there
/// as it does on a `session.read` that asks for them, and one that doesn't ask is told nothing.
#[tokio::test]
async fn a_number_on_an_ended_call_tells_its_end_as_the_page_does() {
    chat_start::at_each_start(|| {
        Box::pin(a_number_on_an_ended_call_tells_its_end_as_the_page_does_at())
    })
    .await;
}

async fn a_number_on_an_ended_call_tells_its_end_as_the_page_does_at() {
    let side = noted_session(vec![tool_step("a4"), text_step("a5", "Same again.")]).await;
    later_run(&side, "r3", "read a again").await;
    let records = stored(&side).await.records_from(1).await.unwrap();
    let keys: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::ToolIntent(intent) => intent.call_key.clone(),
            _ => None,
        })
        .collect();
    let [first, citing] = keys.as_slice() else {
        panic!("two steps made a call each: {keys:?}");
    };
    let mut page = crate::serve::SessionReadRequest::new(side.key.clone(), Some(1), None);
    let plain = crate::serve::ServeHandler::read(&side.registry, page.clone())
        .await
        .unwrap();
    page.include_display_facts = true;
    let opted = crate::serve::ServeHandler::read(&side.registry, page)
        .await
        .unwrap();
    let at = opted
        .messages
        .iter()
        .position(|message| !message.tool_times.is_empty())
        .expect("the first call's message is served");
    let row = map_rows(&side)
        .await
        .into_iter()
        .find(|row| row.ordinal == chat_start::ordinal(opted.messages[at].ordinal))
        .expect("the message has a numbered part");
    let answer = tag_read(&side, row.tag, citing).await.unwrap();
    let answered = serde_json::to_value(&answer.entry).unwrap();
    assert_eq!(
        answered,
        chat_start::value(serde_json::to_value(&opted.messages[at]).unwrap())
    );
    assert_eq!(
        answered["tool_times"],
        json!([{
            "tool_call_id": "c1", "call_key": first, "started_at": 1, "finished_at": 1,
            "outcome": "ok", "output_bytes": 13,
        }])
    );
    let plain = serde_json::to_string(&plain.messages[at]).unwrap();
    for member in ["tool_times", "finished_at", "outcome", "output_bytes"] {
        assert!(!plain.contains(member), "{member}: {plain}");
    }
}

/// A number the session gives a part the call's request didn't show is refused, as is one no
/// part has: a citation can only name what the model read in that request.
#[tokio::test]
async fn a_number_the_calls_request_did_not_show_is_unknown_tag() {
    chat_start::at_each_start(|| {
        Box::pin(a_number_the_calls_request_did_not_show_is_unknown_tag_at())
    })
    .await;
}

async fn a_number_the_calls_request_did_not_show_is_unknown_tag_at() {
    let side = noted_session(vec![text_step("a4", "Noted.")]).await;
    let (key, shown) = the_call(&side).await;
    let rows = map_rows(&side).await;
    let later = rows
        .iter()
        .map(|row| row.tag)
        .find(|tag| !shown.contains(tag))
        .expect("the reply after the call takes a number the call's request never showed");
    assert_eq!(
        refusal_code(tag_read(&side, later, &key).await),
        UNKNOWN_TAG
    );
    let beyond = rows.iter().map(|row| row.tag).max().unwrap() + 100;
    assert_eq!(
        refusal_code(tag_read(&side, beyond, &key).await),
        UNKNOWN_TAG
    );
}

#[tokio::test]
async fn history_resolves_a_tag_below_the_citing_calls_cut() {
    chat_start::at_each_start(history_resolves_a_tag_below_the_citing_calls_cut_at).await;
}

async fn history_resolves_a_tag_below_the_citing_calls_cut_at() {
    let side = side(
        vec![
            text_step("a1", "First reply."),
            text_step("a2", "Second reply."),
            tool_step("a3"),
            text_step("a4", "Read it."),
        ],
        false,
        true,
    )
    .await;
    for (run, text, manifest) in [
        ("r1", "remember this", Some(compacting_manifest(true))),
        ("r2", "read a", None),
        ("r3", "cite the earlier part", None),
    ] {
        if run == "r3" {
            assert_eq!(seal_before_second_run(&side).await, 3);
        }
        let outcome = side
            .send_request(run, owned(text), Some(planned("plan-1", manifest)))
            .await;
        assert!(
            matches!(
                outcome,
                SendOutcome::Active { .. } | SendOutcome::Pending { .. }
            ),
            "{outcome:?}"
        );
        side.settled(run).await;
        side.assert_completed(run).await;
    }
    let (key, shown) = the_call(&side).await;
    let old = &map_rows(&side).await[0];
    assert_eq!((old.ordinal, old.part), (1, 0));
    assert!(shown_numbers(&prompt_at(&side, 1)).contains(&old.tag));
    assert!(!shown.contains(&old.tag));
    let request = TagReadRequest::new(old.tag, key);
    let answer = tag_read_as_owner(&side, request.clone().with_window(TagWindow::History))
        .await
        .expect("a history read resolves below the cut");
    assert_eq!((answer.entry.ordinal, answer.part), (1, 0));
    assert_eq!(answer.entry.mid, old.mid);
    assert!(answer.entry.message.to_string().contains("remember this"));
    for request in [request.clone(), request.with_window(TagWindow::Request)] {
        assert_eq!(
            refusal_code(tag_read_as_owner(&side, request).await),
            UNKNOWN_TAG
        );
    }
}

#[tokio::test]
async fn history_refuses_numbers_not_assigned_when_the_call_was_rendered() {
    chat_start::at_each_start(|| {
        Box::pin(history_refuses_numbers_not_assigned_when_the_call_was_rendered_at())
    })
    .await;
}

async fn history_refuses_numbers_not_assigned_when_the_call_was_rendered_at() {
    let side = noted_session(vec![text_step("a4", "Noted.")]).await;
    let (key, shown) = the_call(&side).await;
    let rows = map_rows(&side).await;
    let later = rows.last().unwrap().tag;
    assert!(later > *shown.last().unwrap());
    for tag in [later, later + 1] {
        let request = TagReadRequest::new(tag, &key).with_window(TagWindow::History);
        assert_eq!(
            refusal_code(tag_read_as_owner(&side, request).await),
            UNKNOWN_TAG
        );
    }
}

/// A key no call of the session has names no request.
#[tokio::test]
async fn a_key_no_call_has_is_unknown_call() {
    chat_start::at_each_start(a_key_no_call_has_is_unknown_call_at).await;
}

async fn a_key_no_call_has_is_unknown_call_at() {
    let side = noted_session(vec![text_step("a4", "Noted.")]).await;
    let (_, shown) = the_call(&side).await;
    let tag = *shown.iter().next().unwrap();
    assert_eq!(
        refusal_code(tag_read(&side, tag, "no-such-call").await),
        UNKNOWN_CALL
    );
}

/// A session the store doesn't hold has no call, so a tag read of it names none, and a
/// request dump of any run of it names no run.
#[tokio::test]
async fn a_session_never_written_has_no_call_and_no_run() {
    let mut side = side(Vec::new(), false, false).await;
    side.key = BindIdentity::new("/project", "test", "never-written");
    assert_eq!(
        refusal_code(tag_read(&side, 1, "any-call").await),
        UNKNOWN_CALL
    );
    match crate::serve::ServeHandler::request_dump(&side.registry, &side.key, "any-run").await {
        Err(ServeError::UnknownRun(run)) => assert_eq!(run, "any-run"),
        other => panic!("expected unknown_run, got {other:?}"),
    }
}

/// A revert that removes the call's message removes the call from the session's history: its
/// numbers no longer resolve, though its records stay in the log.
#[tokio::test]
async fn a_call_a_revert_removed_is_unknown_call() {
    chat_start::at_each_start(a_call_a_revert_removed_is_unknown_call_at).await;
}

async fn a_call_a_revert_removed_is_unknown_call_at() {
    let side = noted_session(vec![text_step("a4", "Noted.")]).await;
    let (key, shown) = the_call(&side).await;
    let tag = *shown.iter().next().unwrap();
    assert!(tag_read(&side, tag, &key).await.is_ok());

    // Revert to r2's input, which drops r2's tool turn; r9 resends it, left unfinished.
    closed(&side).await;
    let mut session = writer(&side).await;
    let records = session.records_from(1).await.unwrap();
    let (target_ordinal, target, _) = entry_of(&session, "read a").await;
    let high =
        broca_session_loop::entries::lifetime_tag_high(&session.conversation, &session.operations)
            .unwrap();
    let mut start = session
        .operations
        .run
        .as_ref()
        .and_then(|run| run.start.clone())
        .expect("the latest run's start");
    start.run_id = "r9".into();
    start.send_id = Some("s9".into());
    let input = records
        .iter()
        .find_map(|(_, record)| match record {
            Record::Input(input)
                if input.run_id == "r2" && input.placement == Placement::RunInput =>
            {
                let mut input = input.clone();
                input.run_id = "r9".into();
                Some(input)
            }
            _ => None,
        })
        .unwrap();
    let facts = records
        .iter()
        .find_map(|(_, record)| match record {
            Record::EntryFacts(facts) if facts.ordinal == target_ordinal => {
                let mut facts = (**facts).clone();
                facts.run_id = Some("r9".into());
                facts.tag_base = high;
                Some(facts)
            }
            _ => None,
        })
        .unwrap();
    session
        .revert(
            &target,
            vec![
                Record::RunStart(Box::new(start)),
                Record::Input(input),
                Record::EntryFacts(std::sync::Arc::new(facts)),
            ],
            Some(high),
            2,
        )
        .await
        .unwrap();
    session.close().await.unwrap();
    assert_eq!(refusal_code(tag_read(&side, tag, &key).await), UNKNOWN_CALL);
}

/// The principal and scope Prefrontal moves a head under.
pub(super) fn mover() -> (broca_protocol::BindPrincipal, broca_protocol::SessionScope) {
    let owner = broca_protocol::BindPrincipal::Reserved {
        module_id: "prefrontal-core".into(),
    };
    let scope = broca_protocol::SessionScope {
        owner: owner.clone(),
        scope_ref: "agent:a1".into(),
        scope_epoch: 1,
        flow_id: None,
        sender: None,
        agent_id: None,
        run_id: None,
        agent_id_frozen: false,
    };
    (owner, scope)
}

/// A chat of another harness as a file, and what its import needs beside it.
pub(super) struct Exported {
    harness: broca_wire::head_import::ImportHarness,
    session: String,
    export: Vec<u8>,
    /// The files beside the export, by the ending that replaces its own.
    beside: Vec<(&'static str, Vec<u8>)>,
    /// The highest part number that the chat gave before.
    floor: u64,
}

/// Thalamus's published export in `folder` of the fixtures.
fn published(folder: &std::path::Path) -> Exported {
    use broca_wire::head_import::ImportHarness;
    let read = |name: &str| std::fs::read(folder.join(name)).ok();
    let (harness, export) = match read("export.json") {
        Some(export) => (ImportHarness::OpenCode2, export),
        None => (ImportHarness::Pi, read("export.jsonl").unwrap()),
    };
    // An OpenCode export is one value, a Pi export a line for each entry after the session's own.
    let first = serde_json::Deserializer::from_slice(&export)
        .into_iter::<Value>()
        .next();
    let first = first.unwrap().unwrap();
    let session = first["info"]["id"].as_str().or(first["id"].as_str());
    let reply = read("reply.json");
    let reply: Option<Value> = reply.map(|reply| serde_json::from_slice(&reply).unwrap());
    let beside = ["sends.json", "calls.json"];
    Exported {
        harness,
        session: session.unwrap().to_owned(),
        beside: beside
            .into_iter()
            .filter_map(|ending| Some((ending, read(&format!("export.{ending}"))?)))
            .collect(),
        export,
        // The exports of calls come without a reply. Without a floor the numbers that a test asks
        // for would be ones that a run gave after a cut, which count from the cut in a chat that
        // begins at message 1, and from the chat's highest number in any other.
        floor: reply.map_or(40, |reply| reply["tag_floor"].as_u64().unwrap()),
    }
}

/// Thalamus's published OpenCode 2 export, its side file, and the part number its import starts
/// above.
fn published_export() -> Exported {
    published(&super::head_import_input().join("opencode2"))
}

/// Every export that Thalamus published, by the name of its folder.
pub(super) fn published_exports() -> Vec<(String, Exported)> {
    let fixtures = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../ck-session-import/tests/fixtures");
    let mut exports = Vec::new();
    for kind in ["thalamus-export-v1", "thalamus-export-calls-v1"] {
        for harness in ["opencode2", "pi"] {
            let folder = fixtures.join(kind).join(harness);
            exports.push((format!("{kind}/{harness}"), published(&folder)));
        }
    }
    exports
}

/// An OpenCode 2 export of questions and answers.
pub(super) fn plain_export() -> Exported {
    let said = |at: u64| {
        let (id, times) = (format!("msg_{at}"), json!({"created": 1_000 * at}));
        if at % 2 == 1 {
            return json!({"id": id, "type": "user", "time": times, "text": format!("Ask {at}.")});
        }
        let content = json!([{"type": "text", "text": format!("Answer {at}.")}]);
        json!({"id": id, "type": "assistant", "time": times, "content": content})
    };
    let messages: Vec<Value> = (1..=6).map(said).collect();
    let export = json!({"info": {"id": "ses_plain"}, "messages": messages});
    Exported {
        harness: broca_wire::head_import::ImportHarness::OpenCode2,
        session: "ses_plain".into(),
        export: serde_json::to_vec(&export).unwrap(),
        beside: Vec::new(),
        floor: 40,
    }
}

/// An empty session, and the command that imports `export` into it, with the files beside
/// it and the part number it starts above, which can be given again. The session's runs answer with `steps`.
pub(super) async fn session_to_import(
    steps: Vec<Vec<NormalizedEvent>>,
    exported: Exported,
) -> (Side, impl Fn() -> crate::store_import::StoreCommand) {
    use broca_wire::head_import::{FileImportParams, ImportOrigin, ImportSource};
    use sha2::Digest as _;
    let Exported {
        harness,
        session: session_id,
        export,
        beside,
        floor,
    } = exported;
    let side = side(steps, false, true).await;
    let source = side.dir.join("import-source");
    std::fs::create_dir_all(&source).unwrap();
    let path = source.join("head.json");
    std::fs::write(&path, &export).unwrap();
    for (ending, bytes) in beside {
        std::fs::write(source.join(format!("head.{ending}")), bytes).unwrap();
    }
    let (principal, scope) = mover();
    let params = FileImportParams {
        import_id: "imp-1".into(),
        source: ImportSource {
            harness,
            path: path.display().to_string(),
            session: session_id.clone(),
            sha256: format!("{:x}", sha2::Sha256::digest(&export)),
        },
        origin: ImportOrigin {
            kind: "import".into(),
            source_ref: format!("thalamus:{session_id}"),
        },
        tag_floor: Some(floor + chat_start::current().tag_before),
        retention: None,
        moves_from: None,
        move_list: None,
    };
    let roots = Arc::new(crate::store_import::ImportRoots::new(
        vec![source.clone()],
        Some(source),
    ));
    let command = move || {
        crate::store_import::StoreCommand::Import(Box::new(crate::store_import::ImportCommand {
            params: params.clone(),
            principal: principal.clone(),
            scope: Some(scope.clone()),
            roots: Arc::clone(&roots),
            now_ms: 9_000,
        }))
    };
    (side, command)
}

/// Runs `text` as `run_id` for the owner of an imported session, whose first run carries `plan`.
pub(super) async fn movers_run(
    side: &Side,
    run_id: &str,
    text: &str,
    plan: Option<broca_records::record::PlanManifest>,
) {
    let (owner, scope) = mover();
    let mut request = untooled(text);
    request.principal = Some(owner);
    request.scope = broca_protocol::SendScope::Stamped(broca_protocol::BindScope {
        scope,
        owner_authorized: true,
        kind: broca_protocol::ScopeKind::Head,
        parent: None,
        parent_state: None,
    });
    let outcome = side
        .send_request(run_id, request, Some(planned("plan-1", plan)))
        .await;
    assert!(
        matches!(
            outcome,
            SendOutcome::Active { .. } | SendOutcome::Pending { .. }
        ),
        "{outcome:?}"
    );
    side.settled(run_id).await;
    side.assert_completed(run_id).await;
}

/// A session that imported `export`, then ran one turn on the
/// compaction contract, rendering part numbers, whose model called a tool. The number of
/// messages the import placed.
async fn imported_session(export: Exported) -> (Side, u64) {
    let steps = vec![tool_step("b1"), text_step("b2", "Read it.")];
    let (side, import) = session_to_import(steps, export).await;
    match side
        .registry
        .route_store_command(&side.key, import())
        .await
        .unwrap()
    {
        crate::store_import::StoreOutcome::Imported(_) => {}
        other => panic!("the import was refused: {other:?}"),
    }
    let imported = side.registry.store_holding(&side.key).unwrap().is_some();
    assert!(imported, "the imported session is kept in the new storage");
    movers_run(&side, "r1", "read a", Some(compacting_manifest(true))).await;
    let placed = stored(&side)
        .await
        .import_receipt()
        .await
        .unwrap()
        .expect("the session kept its import's receipt")
        .imported_messages;
    (side, placed)
}

/// Numbers the request showed on imported messages are the source runner's, never resolved;
/// a number the request showed on a message this runner placed after the import resolves.
#[tokio::test]
async fn a_number_on_an_imported_message_is_unknown_tag() {
    Box::pin(a_number_on_an_imported_message_is_unknown_tag_in(
        published_export(),
    ))
    .await;
    chat_start::at_each_start(|| a_number_on_an_imported_message_is_unknown_tag_in(plain_export()))
        .await;
}

async fn a_number_on_an_imported_message_is_unknown_tag_in(export: Exported) {
    let (side, placed) = imported_session(export).await;
    let (key, shown) = the_call(&side).await;
    let rows = map_rows(&side).await;
    let ordinal_of = |tag: u64| {
        rows.iter()
            .find(|row| row.tag == tag)
            .map(|row| row.ordinal)
    };
    let imported = shown
        .iter()
        .copied()
        .find(|tag| ordinal_of(*tag).is_some_and(|ordinal| ordinal <= placed))
        .expect("the request showed a number on an imported message");
    assert_eq!(
        refusal_code(tag_read(&side, imported, &key).await),
        UNKNOWN_TAG
    );
    let history = TagReadRequest::new(imported, &key).with_window(TagWindow::History);
    assert_eq!(
        refusal_code(tag_read_as_owner(&side, history).await),
        UNKNOWN_TAG
    );
    let native = shown
        .iter()
        .copied()
        .find(|tag| ordinal_of(*tag).is_some_and(|ordinal| ordinal > placed))
        .expect("the request showed a number on the run's own input");
    let answer = tag_read(&side, native, &key).await.unwrap();
    assert_eq!(Some(answer.entry.ordinal), ordinal_of(native));
}

/// Writes reader samples for `tag_read` when `BROCA_TAG_READ_SAMPLES` names a folder: the reply
/// bodies the serve layer sends for an owner's resolved tag (`{"result": answer}`) and for each
/// refusal, each body built by the serializers the serve layer uses.
#[tokio::test]
async fn tag_read_reader_samples() {
    let Some(folder) = std::env::var_os("BROCA_TAG_READ_SAMPLES") else {
        return;
    };
    let folder = std::path::PathBuf::from(folder);
    std::fs::create_dir_all(&folder).unwrap();
    let side = noted_session(vec![text_step("a4", "Noted.")]).await;
    let (key, shown) = the_call(&side).await;
    let rows = map_rows(&side).await;
    let write = |name: &str, body: Vec<u8>| std::fs::write(folder.join(name), body).unwrap();
    // The person's own words, and the model's tool call, as a citation names each.
    for (name, role) in [
        ("answer-user.json", "user"),
        ("answer-assistant.json", "assistant"),
    ] {
        let tag = rows
            .iter()
            .find(|row| shown.contains(&row.tag) && serde_json::to_value(row.role).unwrap() == role)
            .map(|row| row.tag)
            .unwrap();
        let answer = tag_read(&side, tag, &key).await.unwrap();
        write(
            name,
            serde_json::to_vec(&json!({ "result": answer })).unwrap(),
        );
    }
    let refusal = |result: Result<TagReadAnswer, ServeError>| match result {
        Err(error @ ServeError::TagReadRefused { code, .. }) => {
            serde_json::to_vec(&subc_protocol::ErrorBody::new(code, error.to_string())).unwrap()
        }
        other => panic!("expected a refusal, got {other:?}"),
    };
    let later = rows
        .iter()
        .map(|row| row.tag)
        .find(|tag| !shown.contains(tag))
        .unwrap();
    write(
        "refused-unknown-tag.json",
        refusal(tag_read(&side, later, &key).await),
    );
    write(
        "refused-unknown-call.json",
        refusal(tag_read(&side, *shown.iter().next().unwrap(), "no-such-call").await),
    );
    let stranger = broca_protocol::BindPrincipal::Reserved {
        module_id: "occipital".into(),
    };
    let unstamped = broca_protocol::SendScope::Unstamped;
    write(
        "refused-scope-owner-mismatch.json",
        refusal(read_as(&side, later, &key, &stranger, &unstamped).await),
    );
}

/// Only the session's owner, on a plain route, reads a tag: another principal, and the owner on
/// a flow's or an agent run's route, are refused before any lookup, even for a number the call's
/// request showed.
#[tokio::test]
async fn anyone_but_the_owner_on_a_plain_route_is_refused() {
    use cortexkit_role_llm_runner::errors::SCOPE_OWNER_MISMATCH;
    let side = noted_session(vec![text_step("a4", "Noted.")]).await;
    let (key, shown) = the_call(&side).await;
    let tag = *shown.iter().next().unwrap();
    assert!(tag_read(&side, tag, &key).await.is_ok());
    let stranger = broca_protocol::BindPrincipal::Reserved {
        module_id: "occipital".into(),
    };
    let unstamped = broca_protocol::SendScope::Unstamped;
    let refused = read_as(&side, tag, &key, &stranger, &unstamped).await;
    assert_eq!(refusal_code(refused), SCOPE_OWNER_MISMATCH);
    let owner = broca_protocol::BindPrincipal::Reserved {
        module_id: OWNER.into(),
    };
    for (flow_id, run_id) in [(Some("flow-1"), None), (None, Some("run-1"))] {
        let stamp = broca_protocol::SendScope::Stamped(broca_protocol::BindScope {
            scope: broca_protocol::SessionScope {
                owner: owner.clone(),
                scope_ref: "agent:a1".into(),
                scope_epoch: 1,
                flow_id: flow_id.map(str::to_owned),
                sender: None,
                agent_id: None,
                run_id: run_id.map(str::to_owned),
                agent_id_frozen: false,
            },
            owner_authorized: true,
            kind: broca_protocol::ScopeKind::Head,
            parent: None,
            parent_state: None,
        });
        let refused = read_as(&side, tag, &key, &owner, &stamp).await;
        assert_eq!(
            refusal_code(refused),
            SCOPE_OWNER_MISMATCH,
            "{flow_id:?} {run_id:?}"
        );
    }
}

/// The module the person's app messages arrive through, which the plan lists as carrying the
/// person's own words.
const APP: &str = "occipital";

/// A session the [`OWNER`] created, whose plan lists [`APP`] as a sender carrying the person's
/// words, then a message the person typed in the app, sent through [`APP`] with its app message
/// id `app-msg-1` and a send id, whose run's model called a tool and then answered.
async fn app_message_session() -> Side {
    let side = side(
        vec![
            text_step("a1", "Ready."),
            tool_step("a2"),
            text_step("a3", "It says file contents."),
        ],
        false,
        true,
    )
    .await;
    let mut manifest = compacting_manifest(true);
    manifest.plan = broca_records::record::OpaqueJson::from_json_text(
        json!({
            "compaction_item": {"provider": "ck-mc", "preset": "default"},
            "render_tags": true,
            "senders": [{"module": APP, "person": true, "idle_start": true}],
        })
        .to_string(),
    )
    .unwrap();
    let mut first = untooled("first");
    first.principal = Some(broca_protocol::BindPrincipal::Reserved {
        module_id: OWNER.into(),
    });
    let outcome = side
        .send_request("r1", first, Some(planned("plan-1", Some(manifest))))
        .await;
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    side.settled("r1").await;
    side.assert_completed("r1").await;
    let mut typed = untooled("please read a");
    typed.principal = Some(broca_protocol::BindPrincipal::Reserved {
        module_id: APP.into(),
    });
    typed.client_message_id = Some("app-msg-1".into());
    // Keyed by its send id, as the app's sends are: the key's identity record keeps the app
    // message id.
    let key = SendKey::SendId("app-send-1".into());
    let outcome = side
        .registry
        .route_submission(
            &side.key,
            crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId("r2".into())),
                request: Box::new(side.caller.shape("r2", &key, typed)),
                kind: RunKind::FreshOrResume,
                key,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: Some(Box::new(planned("plan-1", None))),
                order: None,
            },
        )
        .await
        .expect("the session opens");
    assert!(
        matches!(
            outcome,
            SendOutcome::Active { .. } | SendOutcome::Pending { .. }
        ),
        "{outcome:?}"
    );
    side.settled("r2").await;
    side.assert_completed("r2").await;
    side
}

/// A number on a message the person typed in the app resolves to that message with its app
/// message id and the module that carried it, as `session.read` serves them, so a citation
/// reader can tell the person's own words from a message a module wrote.
#[tokio::test]
async fn a_number_on_an_app_message_keeps_its_app_message_id() {
    chat_start::at_each_start(
        || Box::pin(a_number_on_an_app_message_keeps_its_app_message_id_at()),
    )
    .await;
}

async fn a_number_on_an_app_message_keeps_its_app_message_id_at() {
    let side = app_message_session().await;
    let (key, shown) = the_call(&side).await;
    let rows = map_rows(&side).await;
    let typed = rows
        .iter()
        .filter(|row| row.role == broca_protocol::content::Role::User && shown.contains(&row.tag))
        .max_by_key(|row| row.ordinal)
        .expect("the request showed the typed message's number");
    let answer = tag_read(&side, typed.tag, &key).await.unwrap();
    assert_eq!(answer.entry.client_message_id.as_deref(), Some("app-msg-1"));
    assert_eq!(answer.entry.sender.as_deref(), Some(APP));
    assert!(!answer.entry.notice);
    assert!(answer.entry.message.to_string().contains("please read a"));
    if let Some(folder) = std::env::var_os("BROCA_TAG_READ_SAMPLES") {
        let body = serde_json::to_vec(&json!({ "result": answer })).unwrap();
        std::fs::write(
            std::path::Path::new(&folder).join("answer-app-user.json"),
            body,
        )
        .unwrap();
    }
}
