//! The coordinator froze the chat, had it summarized because it didn't fit the next model, and asks
//! for the same move again with another key.

use super::*;
use crate::registry::exporting::PackageError;
use cortexkit_role_llm_runner::sealed::ExportRequest;

/// Three finished turns, six messages, and two views: one cuts after the first turn, the later one
/// after the second.
pub(super) async fn three_turns() -> (Module, View, View) {
    let (module, view) = two_turns().await;
    let chat = Serving::open(&module, vec![confirmed(text_step("a3", "done"))]).await;
    let queue = broca_protocol::Delivery::Queue;
    waiting::send(&chat.commands, "third", queue, None).await;
    let later = cut_after(&chat.close().await, 4, 2).await;
    (module, view, later)
}

/// The request of the move `one` under another key.
pub(super) fn again(key: &str) -> FreezeRequest {
    let mut request = sealed("one", None);
    request.request_key = key.into();
    request
}

/// A view that comes after the parts were named is applied as well. The key that froze the chat
/// doesn't seal its cut, so whoever repeats it hears the border it knows. Another key seals it and
/// names the later border, which every key hears from then on.
#[tokio::test]
async fn only_another_key_moves_the_border_to_a_later_view() {
    let (module, view, later) = three_turns().await;
    let chat = Serving::open(&module, Vec::new()).await;
    accept_view(&chat.commands, &view).await;
    let answer = freeze(&chat.commands, sealed("one", None)).await;
    assert_eq!(parts(&answer)[0].through.ordinal, 2);
    // Another key alone changes nothing.
    assert_eq!(freeze(&chat.commands, again("two")).await, answer);

    accept_view(&chat.commands, &later).await;
    let repeated = freeze(&chat.commands, sealed("one", None)).await;
    assert_eq!(parts(&repeated), parts(&answer));
    let session = chat.close().await;
    let applied = session.operations.view_applied.as_ref().unwrap();
    assert_eq!(applied.view.version, 2);
    drop(session);
    assert_eq!(seals(&all_records(&module).await).len(), 1);

    let chat = Serving::open(&module, Vec::new()).await;
    let moved = freeze(&chat.commands, again("two")).await;
    let [part] = parts(&moved) else {
        panic!("the chat has one closed part: {moved:?}")
    };
    assert_eq!(part.through.ordinal, 4);
    holds_what_it_names(&module, part).await;
    for request in [again("two"), sealed("one", None)] {
        assert_eq!(freeze(&chat.commands, request).await, moved);
    }
    let session = chat.close().await;
    let kept = session.operations.harness_freeze.as_ref().unwrap();
    assert_eq!(kept.request_key(), "freeze-one", "no other key is recorded");
    drop(session);
    let records = all_records(&module).await;
    assert_eq!(seals(&records).len(), 2);
    let freezes = |record: &Record| matches!(record, Record::HarnessFrozen(_));
    assert_eq!(count(&records, freezes), 1);
}

/// A package holds the messages after the border it was made at. Once the border moved, its pages
/// are gone, from memory too, and the next export holds what lies behind the later border.
#[tokio::test]
async fn an_export_from_before_the_border_moved_is_gone() {
    use crate::store_import::{ApplyViewCommand, StoreCommand, StoreOutcome};
    let (mut module, view, later) = three_turns().await;
    let mut executor = claude(Vec::new());
    executor.planes.compaction = Some(Arc::new(in_place::Compactor));
    next_process(&mut module, executor).await;
    let (registry, key, owner) = (&module.registry, &module.key, core());
    let scope = broca_protocol::SendScope::Unstamped;
    let accept = async |view: &View| {
        let command = StoreCommand::ApplyView(Box::new(ApplyViewCommand {
            view: serde_json::value::to_raw_value(view).unwrap(),
            caller: Some("z-compactor".into()),
        }));
        let answer = registry.route_store_command(key, command).await.unwrap();
        assert!(matches!(answer, StoreOutcome::ViewApplied(_)), "{answer:?}");
    };
    let freeze = async |request: FreezeRequest| {
        let request = MoveRequest::Freeze(request);
        match registry
            .route_harness_move(key, coordinator(), request)
            .await
        {
            Ok(MoveAnswer::Freeze(answer)) if answer.idle => answer,
            other => panic!("{other:?}"),
        }
    };
    let export = async |answer: &FreezeAnswer, request_key: &str| {
        let through = answer.through.clone().unwrap().mid;
        let reader = "other-runner".into();
        let mut request =
            ExportRequest::new("move-one".into(), through, reader, request_key.into());
        request.sealed = true;
        let exported = registry.export_session(key, Some(&owner), &scope, &request);
        exported.await.unwrap()
    };
    let page = async |package_id: &str| {
        let page = registry.package_page(Some(&owner), &scope, package_id, 0, 1 << 20);
        page.await
    };
    let holds = async |package_id: &str| {
        let (header, entries) = crate::move_package::tests::decoded(&page(package_id).await?.bytes);
        let numbers: Vec<_> = entries.iter().map(|entry| entry.source_entry).collect();
        Ok::<_, PackageError>((header, numbers))
    };

    accept(&view).await;
    let first = freeze(sealed("one", None)).await;
    let before = export(&first, "export-one").await;
    assert_eq!(holds(&before.package_id).await.unwrap().1, [3, 4, 5, 6]);
    accept(&later).await;
    // Nothing applied the view yet, so the package is still the session's.
    holds(&before.package_id).await.unwrap();

    let moved = freeze(again("two")).await;
    assert_eq!(registry.packages().kept(), 1, "the package is in memory");
    for _ in 0..2 {
        assert_eq!(page(&before.package_id).await, Err(PackageError::Gone));
    }
    // Its request still answers what it did, and the coordinator exports with another key.
    assert_eq!(export(&moved, "export-one").await, before);
    let after = export(&moved, "export-two").await;
    let (header, numbers) = holds(&after.package_id).await.unwrap();
    assert_eq!(numbers, [5, 6]);
    let named = serde_json::json!(moved.sealed.as_ref().unwrap().parts);
    assert_eq!(header["sealed"]["parts"], named);
    assert_eq!(named[0]["through"]["ordinal"], 4);
    assert_eq!(header["compaction"]["view"]["version"], 2);
    assert_eq!(page(&before.package_id).await, Err(PackageError::Gone));
}

/// A view with the chat's first cut arrives after the freeze named no parts. Without a border the
/// cut couldn't be told, so the first key still seals it, once. A later view needs another key.
#[tokio::test]
async fn a_first_cut_after_the_freeze_is_sealed_under_its_first_key() {
    let (module, view, later) = three_turns().await;
    let chat = Serving::open(&module, Vec::new()).await;
    let none = freeze(&chat.commands, sealed("one", None)).await;
    assert!(none.sealed.unwrap().parts.is_empty());
    for view in [&view, &later] {
        accept_view(&chat.commands, view).await;
        let answer = freeze(&chat.commands, sealed("one", None)).await;
        assert_eq!(parts(&answer)[0].through.ordinal, 2);
    }
    let named = freeze(&chat.commands, again("two")).await;
    assert_eq!(parts(&named)[0].through.ordinal, 4);
    drop(chat.close().await);
}
