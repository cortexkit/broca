//! The list of a moved chat names the session that the chat leaves by the words that the chat's
//! compaction provider was told in that session's Setup. Under them it finds what it knows.

use super::*;
use crate::store_entries::{serve_compaction, EntryAttribution};
use broca_protocol::{BindScope, ScopeKind, SendScope};
use cortexkit_role_compaction::move_list::MoveList;
use cortexkit_role_llm_runner::harness_move::Model;
use cortexkit_role_llm_runner::sealed::{ExportRequest, ImportPackage, ImportRequest, SealedParts};

/// Takes the frozen chat of `module`, of which `answer` tells, into the session `to`, and returns
/// the list that its compaction provider reads.
async fn list_of_the_move(module: &Module, answer: &FreezeAnswer, to: &BindIdentity) -> MoveList {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    let (registry, owner) = (&module.registry, core());
    let through = answer.through.clone().unwrap().mid;
    let runtime = registry.store_runtime().unwrap();
    let runner = runtime.executor().runner_module().to_owned();
    let mut export = ExportRequest::new(
        "move-one".into(),
        through,
        runner.clone(),
        "export-one".into(),
    );
    export.sealed = true;
    let exported =
        registry.export_session(&module.key, Some(&owner), &SendScope::Unstamped, &export);
    let exported = exported.await.unwrap();
    let (id, bytes) = (exported.package_id, exported.bytes);
    let mut import = ImportRequest::new(
        ImportPackage::new(runner, id, bytes, exported.sha256),
        "move-one".into(),
        "broca".into(),
        Model::new("openai".into(), "gpt".into()),
        "import-one".into(),
    );
    import.session_name = Some(to.session.clone());
    import.sealed = Some(SealedParts::new(parts(answer).to_vec()));
    let scope = SendScope::Stamped(BindScope {
        scope: crate::store_actor::import_tests::scope(),
        kind: ScopeKind::Head,
        parent: None,
        parent_state: None,
        owner_authorized: true,
    });
    let taken = registry.move_in(to, Some(&owner), &scope, None, import);
    let reply = Box::pin(taken).await.unwrap();

    let list = reply.list.unwrap();
    let view = runtime.current_view(to).await.unwrap().unwrap();
    let class = runtime.class_of(to).unwrap().unwrap();
    let page = serde_json::json!({"list_id": list.id, "offset": 0, "limit": 1 << 20});
    let page = serde_json::value::to_raw_value(&page).unwrap();
    let setup = runtime.parts_for(class, view.head().cipher()).clone();
    let page = serve_compaction(
        &setup,
        Some(&*view),
        to,
        Some("z-compactor"),
        "harness_move.list_page",
        &page,
        &EntryAttribution::Known(false),
        None,
    )
    .await
    .unwrap();
    let page: serde_json::Value = serde_json::from_str(page.get()).unwrap();
    assert!(page["next_offset"].is_null());
    let bytes = STANDARD.decode(page["data_base64"].as_str().unwrap());
    serde_json::from_slice(&bytes.unwrap()).unwrap()
}

#[test]
fn the_list_names_the_session_that_the_setup_named() {
    crate::store_actor::entries_comparison::on_a_large_stack(
        "the_list_names_the_session_that_the_setup_named",
        named_as_in_setup,
    );
}

async fn named_as_in_setup() {
    let (mut module, view, _) = again::three_turns().await;
    let chat = Serving::open(&module, Vec::new()).await;
    accept_view(&chat.commands, &view).await;
    let answer = freeze(&chat.commands, sealed("one", None)).await;
    drop(chat.close().await);
    next_process(&mut module, claude(Vec::new())).await;
    let to = BindIdentity::new(&module.key.project_root, "broca", "s2");
    let list = list_of_the_move(&module, &answer, &to).await;
    // A Setup goes out on a route that is bound to the session's own key.
    let key = &module.key;
    assert_eq!(
        (&list.source_harness, &list.source_session),
        (&key.harness, &key.session)
    );
    assert_eq!(list.session.session, "s2");
    assert_eq!(list.messages.len(), 4);
    assert_eq!(list.sealed_through.ordinal, 2);
}
