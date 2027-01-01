//! Which formats a chat with earlier parts needs, as its head and its freeze name them.

use std::collections::BTreeSet;
use std::sync::atomic::Ordering;

use broca_records::floor::{
    placement_features, HARNESS_EXPORT_FEATURE, HARNESS_FREEZE_FEATURE,
    ROUTED_CONTEXT_WINDOW_FEATURE, ROUTING_ADMISSION_FEATURE, SEALED_IMPORT_FEATURE,
    SEALED_IMPORT_FEATURE_V2,
};
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{LocalBackend, SessionAddr, SessionBackend as _};
use broca_session_store::head::{self, EarlierPart};
use broca_session_store::session::{PartError, PartSession, SealedPart};
use cortexkit_role_llm_runner::harness_move::Model;
use cortexkit_role_llm_runner::sealed::{
    check_formats, FreezeDestination, FreezeRequest, FreezeSealedAnswer, FreezeSealedRequest,
};

use super::unreadable::broken;
use super::*;
use crate::chat_parts::formats::KEEPS_REPLY_TEXT;
use crate::harness_move::{MoveAnswer, MoveCaller, MoveRefusal, MoveRequest};

const THEIRS: &str = "thalamus-harness";

async fn head_of(side: &Side, key: &BindIdentity) -> Value {
    json!(side.registry.head(key).await.unwrap())
}

/// The backend of the store that holds `part`.
fn store_of(chat: &Chat, part: &EarlierPart) -> LocalBackend {
    match part.store.as_str() {
        THEIRS => LocalBackend::new(chat.archives()),
        _ => chat.store().backend(StorageClass::Ordinary),
    }
}

/// The format names in the head of `part`'s session, as `change` leaves them there.
async fn names_in(
    chat: &Chat,
    part: &EarlierPart,
    change: impl FnOnce(&mut Vec<String>),
) -> BTreeSet<String> {
    let backend = store_of(chat, part);
    let session = PartSession::of(&part.part.locator, &part.part.incarnation).unwrap();
    let addr = session.addr();
    let (stored, version) = backend.read_head(addr).await.unwrap().unwrap();
    let (mut stored, key) = head::open(&stored, &chat::deployment()).unwrap();
    let before = stored.features.clone();
    change(&mut stored.features);
    if stored.features != before {
        let bytes = head::seal(&stored, &key);
        let written = backend.write_head(addr, &bytes, Some(version), version + 1);
        written.await.unwrap();
    }
    stored.features.into_iter().collect()
}

/// The names of `store` in `said`, which has each of them once.
fn list(said: &Value, store: &str) -> BTreeSet<String> {
    let names: Vec<String> = serde_json::from_value(said[store].clone()).unwrap();
    let distinct: BTreeSet<String> = names.iter().cloned().collect();
    assert_eq!(distinct.len(), names.len(), "{said}");
    distinct
}

async fn frozen(side: &Side, key: &BindIdentity) -> Result<FreezeSealedAnswer, MoveRefusal> {
    let to = FreezeDestination::new("opencode2", Model::new("openai".into(), "gpt".into()));
    let mut request = FreezeRequest::new("move-one", "freeze-one");
    request.sealed = Some(FreezeSealedRequest::new(to, None));
    let caller = MoveCaller {
        principal: Some(chat::owner()),
        scope: broca_protocol::SendScope::Internal,
    };
    let request = MoveRequest::Freeze(request);
    match side
        .registry
        .route_harness_move(key, caller, request)
        .await?
    {
        MoveAnswer::Freeze(answer) => Ok(answer.sealed.expect("the chat's parts are named")),
        other => panic!("{other:?}"),
    }
}

/// Every store has one list: this module's holds the names of the chat's session, of the part here
/// and of the move itself, the other one those of both parts there. The head of a part is read
/// once, and not at all while the part is open.
#[test]
fn a_head_and_a_freeze_name_the_formats_of_every_part() {
    on_a_large_stack("a_head_and_a_freeze_name_the_formats", || async {
        let mut chat = chat(vec![]).await;
        let parts = chat.parts.clone();
        let again = chat::started(&mut chat, &parts, "again").await;
        let (side, key) = (&chat.side, &chat.side.key);
        let mut theirs = names_in(&chat, &parts[1], |names| {
            names.push(ROUTED_CONTEXT_WINDOW_FEATURE.into());
        })
        .await;
        theirs.extend(
            names_in(&chat, &parts[2], |names| {
                names.push(ROUTED_CONTEXT_WINDOW_FEATURE.into());
                names.push(ROUTING_ADMISSION_FEATURE.into());
            })
            .await,
        );
        let mut ours = names_in(&chat, &parts[0], |_| {}).await;
        let addr = SessionAddr(broca_core::session_addr(key));
        ours.extend(
            chat.store()
                .stored_head_at(&addr)
                .unwrap()
                .unwrap()
                .features,
        );
        assert!(!ours.contains(ROUTING_ADMISSION_FEATURE), "{ours:?}");
        ours.extend([HARNESS_FREEZE_FEATURE, HARNESS_EXPORT_FEATURE].map(str::to_owned));

        let reads = Arc::clone(&chat.store().chat_parts.reads);
        chat.store().chat_parts.opened.forget();
        reads.store(0, Ordering::Relaxed);
        let now = head_of(side, key).await;
        // One in each folder of this module's store until the part is found, and one for each other
        // part.
        let read = reads.swap(0, Ordering::Relaxed);
        assert!((3..=StorageClass::ALL.len() + 2).contains(&read), "{read}");
        assert_eq!(head_of(side, key).await, now);
        let said = now["sealed_formats"].clone();
        check_formats(&serde_json::from_value(said.clone()).unwrap()).unwrap();
        assert_eq!(said.as_object().unwrap().len(), 2, "{said}");
        assert_eq!(list(&said, "broca"), ours);
        assert_eq!(list(&said, THEIRS), theirs);
        assert_eq!(head_of(side, key).await["sealed_formats"], said);
        assert_eq!(reads.load(Ordering::Relaxed), 0, "read once");

        for part in &parts {
            read_one(side, &again, part.part.first).await;
        }
        reads.store(0, Ordering::Relaxed);
        let open = head_of(side, &again).await;
        assert_eq!(list(&open["sealed_formats"], THEIRS), theirs);
        assert_eq!(reads.load(Ordering::Relaxed), 0, "the parts are open");

        let answer = frozen(side, key).await.unwrap();
        assert_eq!(answer.parts.len(), 3);
        assert_eq!(json!(answer.formats), said);
        // The actor holds the session now, and the head it builds says the same.
        assert!(side.registry.open_handle(key).is_some());
        assert_eq!(head_of(side, key).await["sealed_formats"], said);
        chat.side.key = chat.old.clone();
    });
}

/// While the head of one part can't be read, no list is told, not even the others: the chat could
/// need more than they say. Everything else of the head is as ever, and once the part is back the
/// next head tells. A freeze asks to come again.
#[test]
fn a_part_whose_head_cant_be_read_leaves_no_formats() {
    on_a_large_stack("a_part_whose_head_cant_be_read", || async {
        let mut chat = chat(vec![]).await;
        let mut lost = Vec::new();
        for broken in broken(&chat).await {
            // What is wrong with the others isn't in the head.
            if matches!(broken.name, "missing" | "damaged-head" | "other-key") {
                lost.push((broken.name, broken.part));
            }
        }
        let mut later = chat.parts[1].clone();
        later.store = "a-later-store".into();
        lost.push(("a-later-store", later));
        assert_eq!(lost.len(), 4);
        let mut chats = Vec::new();
        for (name, part) in lost {
            let parts = [chat.parts[0].clone(), part];
            let key = chat::started(&mut chat, &parts, name).await;
            let before = head_of(&chat.side, &key).await;
            assert!(before.get("sealed_formats").is_none(), "{name}");
            chats.push((name, key, before));
        }
        let parts = chat.parts.clone();
        let away = chat::started(&mut chat, &parts, "away").await;
        let side = &chat.side;
        for (name, key, before) in chats {
            assert_eq!(head_of(side, &key).await, before, "{name}");
            let refused = frozen(side, &key).await.unwrap_err();
            assert_eq!(refused.code(), "transient", "{name}: {refused:?}");
        }

        let aside = side.dir.join("aside");
        std::fs::rename(chat.archives(), &aside).unwrap();
        chat.store().chat_parts.opened.forget();
        let unread = head_of(side, &away).await;
        assert_eq!(unread.get("sealed_formats"), None);
        std::fs::rename(&aside, chat.archives()).unwrap();
        let back = head_of(side, &away).await;
        assert!(!list(&back["sealed_formats"], THEIRS).is_empty());
        chat.side.key = chat.old.clone();
    });
}

/// `role.describe` names exactly what a part may need to be opened here: with all its names a part
/// opens, and with any other name it doesn't.
#[test]
fn the_described_formats_are_those_a_part_opens_with() {
    on_a_large_stack("the_described_formats", || async {
        let chat = chat(vec![]).await;
        let role = broca_wire::broca_role_describe("test").role;
        let described = chat
            .side
            .registry
            .history_stores()
            .declare(role)
            .sealed_history
            .unwrap();
        described.check().unwrap();
        let formats = described.formats.unwrap();
        assert_eq!(formats.len(), 2);
        for part in [&chat.parts[0], &chat.parts[2]] {
            let own = part.store != THEIRS;
            // Only a session that begins after another one's messages may name these.
            let of_archives = [SEALED_IMPORT_FEATURE, SEALED_IMPORT_FEATURE_V2];
            // Of the import and not of the files, so no part names it.
            let of_files = |name: &&String| *name != KEEPS_REPLY_TEXT;
            let described: Vec<String> = formats[&part.store]
                .iter()
                .filter(of_files)
                .cloned()
                .collect();
            let possible = |name: &String| !own || !of_archives.contains(&name.as_str());
            let all: Vec<String> = described.iter().filter(|n| possible(n)).cloned().collect();
            let open = async || {
                let backend = store_of(&chat, part);
                let opened = SealedPart::open(backend, &chat::deployment(), &part.part).await;
                opened.err()
            };
            names_in(&chat, part, |names| names.clone_from(&all)).await;
            assert_eq!(open().await, None, "{}", part.store);
            let others = placement_features().chain(["record-fields/v9999"]);
            for name in others.filter(|name| !described.iter().any(|known| known == name)) {
                names_in(&chat, part, |names| {
                    names.clone_from(&all);
                    names.push(name.into());
                })
                .await;
                assert_eq!(open().await, Some(PartError::Unsupported), "{name}");
            }
        }
    });
}
