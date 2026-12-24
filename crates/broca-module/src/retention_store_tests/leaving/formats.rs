//! What a chat's head and its freeze say of the formats that another runner has to know, against
//! what the move then really writes.

use super::nothing_sealed::frozen;
use super::*;
use broca_records::floor::{
    HARNESS_EXPORT_FEATURE, HARNESS_FREEZE_FEATURE, ROUTED_CONTEXT_WINDOW_FEATURE,
    ROUTING_ADMISSION_FEATURE, SEALED_IMPORT_FEATURE, SESSION_STORAGE_FEATURE,
};
use broca_session_store::backend::SessionBackend as _;
use cortexkit_role_llm_runner::sealed::{ExportRequest, Formats};

async fn said(rig: &Rig, key: &BindIdentity) -> Option<Formats> {
    rig.registry.head(key).await.unwrap().sealed_formats
}

fn named_in_the_head(rig: &Rig, key: &BindIdentity) -> Vec<String> {
    let head = rig.runtime.stored_head_at(&addr(key)).unwrap().unwrap();
    head.features
}

/// Adds `name` to what the head of the closed session `key` needs.
async fn add_name(rig: &Rig, key: &BindIdentity, name: &str) {
    let addr = addr(key);
    let backend = LocalBackend::for_state_root(CLASS.store_root(&rig.root), &rig.root);
    let (stored, version) = backend.read_head(&addr).await.unwrap().unwrap();
    let (mut head, data_key) = broca_session_store::head::open(&stored, &deployment()).unwrap();
    head.features.push(name.into());
    head.features.sort_unstable();
    let stored = broca_session_store::head::seal(&head, &data_key);
    let written = backend.write_head(&addr, &stored, Some(version), version + 1);
    written.await.unwrap();
}

async fn exported(rig: &Rig, key: &BindIdentity, through: &str) {
    let mut request =
        ExportRequest::new(MOVE.into(), through.into(), "broca".into(), "export".into());
    request.sealed = true;
    let scope = SendScope::Internal;
    rig.registry
        .export_session(key, Some(&owner()), &scope, &request)
        .await
        .unwrap();
}

/// A chat of one session needs what its head names and what the move adds. The freeze says the
/// same as the head before it, and nothing else is in the head after the export.
#[tokio::test]
async fn a_chat_names_its_formats_before_it_moves() {
    let rig = Rig::new("formats-plain", Duration::from_secs(600)).await;
    let key = rig.key("chat");
    seed_chat(&rig, &key, &[]).await;
    add_name(&rig, &key, ROUTED_CONTEXT_WINDOW_FEATURE).await;
    assert_eq!(said(&rig, &key).await, None, "no chat can move");

    let switch = crate::sealed_history::offer::HarnessSwitch::reading(&[]);
    rig.registry.offer_harness_switch(switch);
    let before = said(&rig, &key).await.unwrap();
    let mut names = [
        HARNESS_FREEZE_FEATURE,
        HARNESS_EXPORT_FEATURE,
        ROUTED_CONTEXT_WINDOW_FEATURE,
    ];
    names.sort_unstable();
    let expected = names.map(str::to_owned).to_vec();
    assert_eq!(before, Formats::from([("broca".into(), expected.clone())]));

    let answer = frozen(&rig, &key).await;
    assert_eq!(answer.sealed.unwrap().formats.as_ref(), Some(&before));
    assert_eq!(said(&rig, &key).await.as_ref(), Some(&before), "frozen");
    exported(&rig, &key, "m4").await;
    assert_eq!(named_in_the_head(&rig, &key), expected);
    assert_eq!(said(&rig, &key).await.as_ref(), Some(&before), "exported");

    // Nobody wrote the session of that name, so nothing is said of it.
    assert_eq!(said(&rig, &rig.key("nowhere")).await, None);
}

/// A part that this module holds adds the names of its own session's head to the module's list,
/// which has one list for the chat's session and that part.
#[tokio::test]
async fn a_part_in_this_store_adds_its_formats() {
    let rig = Rig::new("formats-part", Duration::from_secs(600)).await;
    let (first, second) = (rig.key("first"), rig.key("second"));
    let part = seed_chat(&rig, &first, &[freeze()]).await;
    add_name(&rig, &first, ROUTED_CONTEXT_WINDOW_FEATURE).await;
    seed_continuing(&rig, &second, &part).await;
    let switch = crate::sealed_history::offer::HarnessSwitch::reading(&[]);
    rig.registry.offer_harness_switch(switch);

    let before = said(&rig, &second).await.unwrap();
    let mut names = [
        HARNESS_FREEZE_FEATURE,
        HARNESS_EXPORT_FEATURE,
        ROUTED_CONTEXT_WINDOW_FEATURE,
        SEALED_IMPORT_FEATURE,
    ];
    names.sort_unstable();
    let expected = names.map(str::to_owned).to_vec();
    assert_eq!(before, Formats::from([("broca".into(), expected)]));
    let answer = frozen(&rig, &second).await;
    let sealed = answer.sealed.unwrap();
    assert_eq!(sealed.parts.len(), 1);
    assert_eq!(sealed.formats.as_ref(), Some(&before));
    exported(&rig, &second, "m3").await;
    let written = named_in_the_head(&rig, &second);
    assert!(written.iter().all(|name| before["broca"].contains(name)));
    assert!(!written
        .iter()
        .any(|name| name == ROUTED_CONTEXT_WINDOW_FEATURE));
}

/// A part whose head names no format still needs a reader of the format that every session is
/// stored in, and the head and the freeze both say so.
#[tokio::test]
async fn a_part_that_names_no_format_needs_the_stores_own() {
    let rig = Rig::new("formats-none", Duration::from_secs(600)).await;
    let (first, second) = (rig.key("first"), rig.key("second"));
    let part = seed_chat(&rig, &first, &[]).await;
    assert!(named_in_the_head(&rig, &first).is_empty());
    seed_continuing(&rig, &second, &part).await;
    let switch = crate::sealed_history::offer::HarnessSwitch::reading(&[]);
    rig.registry.offer_harness_switch(switch);

    let before = said(&rig, &second).await.unwrap();
    let storage = SESSION_STORAGE_FEATURE.to_owned();
    assert!(before["broca"].contains(&storage), "{before:?}");
    let answer = frozen(&rig, &second).await;
    assert_eq!(answer.sealed.unwrap().formats.as_ref(), Some(&before));
}

/// The formats of earlier parts are kept for the session that names the parts. Another session made
/// later under the same name goes on after other parts, and its head names the formats of those.
#[tokio::test]
async fn a_session_made_anew_names_the_formats_of_its_own_parts() {
    let rig = Rig::new("formats-anew", Duration::from_secs(600)).await;
    let (first, other, chat) = (rig.key("first"), rig.key("other"), rig.key("chat"));
    let part = seed_chat(&rig, &first, &[]).await;
    add_name(&rig, &first, ROUTED_CONTEXT_WINDOW_FEATURE).await;
    let other_part = seed_chat(&rig, &other, &[]).await;
    add_name(&rig, &other, ROUTING_ADMISSION_FEATURE).await;
    let switch = crate::sealed_history::offer::HarnessSwitch::reading(&[]);
    rig.registry.offer_harness_switch(switch);

    let named = async || {
        let said = said(&rig, &chat).await.unwrap();
        [ROUTED_CONTEXT_WINDOW_FEATURE, ROUTING_ADMISSION_FEATURE]
            .map(|name| said["broca"].iter().any(|said| said == name))
    };
    seed_continuing(&rig, &chat, &part).await;
    assert_eq!(named().await, [true, false]);

    let backend = LocalBackend::for_state_root(CLASS.store_root(&rig.root), &rig.root);
    let (_, version) = backend.read_head(&addr(&chat)).await.unwrap().unwrap();
    backend.delete_session(&addr(&chat), version).await.unwrap();
    // `seed_continuing` builds a session in this folder first, and it still holds the deleted one.
    std::fs::remove_dir_all(rig.root.join("empty")).unwrap();
    seed_continuing(&rig, &chat, &other_part).await;
    assert_eq!(named().await, [false, true]);
}
