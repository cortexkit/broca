//! What the rebuild of a lost late-results store, and the intake beside it, may take as settled.

use super::*;
use broca_records::move_fence::left::{left_path, write_left, Left, LeftSession};
use broca_records::session_storage::{session_storage_head, StorageClass};
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::keys::DeploymentKey;
use std::path::PathBuf;

/// An empty state root and the session store over it.
async fn chats(name: &str) -> (PathBuf, Arc<crate::store_open::StoreRuntime>) {
    let root = rig_root(name);
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let runtime = session_store(&root).await;
    (root, runtime)
}

fn address(bind: &BindIdentity) -> SessionAddr {
    SessionAddr(broca_core::session_addr(bind))
}

fn head_of(root: &Path, bind: &BindIdentity) -> PathBuf {
    session_storage_head(root, StorageClass::Ordinary, &address(bind).0)
}

fn mark_as_left(root: &Path, bind: &BindIdentity, incarnation: String) {
    let session = LeftSession {
        project_root: bind.project_root.display().to_string(),
        harness: bind.harness.clone(),
        session: bind.session.clone(),
    };
    let mark = Left::new(session, "move-one", "leave-one", 1, incarnation, true);
    write_left(root, &address(bind).0, &mark).unwrap();
}

/// Puts a folder where a chat's head file is, so that the head is there but can't be read, and is
/// no file either for whoever only asks for that.
fn hide_head(root: &Path, bind: &BindIdentity) {
    let head = head_of(root, bind);
    std::fs::rename(&head, head.with_extension("aside")).unwrap();
    std::fs::create_dir(&head).unwrap();
}

fn show_head(root: &Path, bind: &BindIdentity) {
    let head = head_of(root, bind);
    std::fs::remove_dir(&head).unwrap();
    std::fs::rename(head.with_extension("aside"), &head).unwrap();
}

fn registered(store: &LateResultsStore) -> Vec<String> {
    let calls = store.registrations().unwrap();
    calls.into_iter().map(|call| call.call_key).collect()
}

async fn durable_held_chat(root: &Path, bind: &BindIdentity, call: &str) -> LocalBackend {
    let backend = LocalBackend::for_state_root(StorageClass::Durable.store_root(root), root);
    let key = DeploymentKey::new(1, &[7; 32]);
    let mut chat = Session::create(
        &backend,
        address(bind),
        crate::store_open::triple(bind),
        &key,
        false,
    )
    .await
    .unwrap();
    chat.append(&held_records(call, "tools"), true)
        .await
        .unwrap();
    chat.close().await.unwrap();
    backend
}

#[tokio::test]
async fn a_registration_for_a_marked_chat_stops_needing_its_feed() {
    let bind = session("closed");
    let call = "closed:4";
    let rig = Rig::new(
        "closed-feed",
        None,
        vec![registration(call, "tools", &bind)],
    )
    .await;
    let backend = durable_held_chat(&rig.root, &bind, call).await;
    assert!(rig.intake.module_needs_feed("tools").await.unwrap());

    backend.mark_restore_key_absent(&address(&bind)).unwrap();
    rig.feed.replies(vec![reply(
        vec![entry(kinds::RESULT, call, "ev-1")],
        1,
        false,
    )]);
    assert!(!rig.intake.round_for_test("tools").await);
    assert!(rig.feed.pulls().is_empty());
    assert!(registered(&rig.store).is_empty());
    assert!(rig.delivery.delivered.lock().unwrap().is_empty());
}

#[tokio::test]
async fn rebuilding_late_results_skips_marked_chats_without_reporting_them_unreadable() {
    let rig = Rig::new("closed-rebuild", None, Vec::new()).await;
    let marked = session("closed");
    let backend = durable_held_chat(&rig.root, &marked, "closed:4").await;
    backend.mark_restore_key_absent(&address(&marked)).unwrap();
    durable_held_chat(&rig.root, &session("readable"), "readable:4").await;

    let mut report = RebuildReport::default();
    rebuild_store_from_sessions_with_progress(
        &rig.store,
        &rig.root,
        Some(&rig.runtime),
        &mut report,
        |_| {},
    )
    .await
    .unwrap();
    assert!(report.unreadable.is_empty(), "{report:?}");
    assert_eq!(registered(&rig.store), ["readable:4"]);
}

/// A chat waits for its provider's answer, and one look at it fails while the lost store is
/// rebuilt. The chat counts as unread, whatever the look was for: the answer to a call that nobody
/// registered would be acknowledged, and the provider keeps it no longer than that.
#[tokio::test]
async fn a_chat_that_cannot_be_looked_at_is_unread_and_not_absent() {
    type Change = fn(&Path, &BindIdentity);
    let damage_mark: Change = |root, bind| {
        let mark = left_path(root, &address(bind).0);
        std::fs::create_dir_all(mark.parent().unwrap()).unwrap();
        std::fs::write(mark, b"{").unwrap();
    };
    let remove_mark: Change =
        |root, bind| std::fs::remove_file(left_path(root, &address(bind).0)).unwrap();
    // The mark is about a chat that was here before this one, which only the head can tell.
    let hide_head_behind_an_old_mark: Change = |root, bind| {
        mark_as_left(root, bind, "0".repeat(32));
        hide_head(root, bind);
    };
    let changes: [(&str, Change, Change); 3] = [
        ("mark", damage_mark, remove_mark),
        ("head", hide_head, show_head),
        ("old-mark", hide_head_behind_an_old_mark, show_head),
    ];
    for (name, damage, repair) in changes {
        let (root, runtime) = chats(&format!("rebuild-unread-{name}")).await;
        let bind = session("held");
        seed_root(&root, &bind, &held_records("lineage:4", "tools")).await;
        let store = LateResultsStore::open(&root.join("late-results.db")).unwrap();
        damage(&root, &bind);
        let mut report = RebuildReport::default();
        rebuild_store_from_sessions_with_progress(
            &store,
            &root,
            Some(&runtime),
            &mut report,
            |_| {},
        )
        .await
        .unwrap();
        assert_eq!(report.unreadable, [head_of(&root, &bind)], "{name}");
        assert!(registered(&store).is_empty(), "{name}");
        repair(&root, &bind);
        assert_eq!(
            rebuilt_keys(&store, &root, &runtime).await,
            ["lineage:4"],
            "{name}"
        );
    }
}

/// The chat at an address where an earlier one was left can't be read for a moment. Its call keeps
/// its registration, and the answer waits for the chat instead of being dropped.
#[tokio::test]
async fn a_chat_behind_an_old_mark_keeps_its_call_while_its_head_cannot_be_read() {
    let call_key = "lineage:4";
    let bind = session("held");
    let rig = Rig::new(
        "old-mark",
        Some((call_key, "tools", bind.clone())),
        vec![registration(call_key, "tools", &bind)],
    )
    .await;
    mark_as_left(&rig.root, &bind, "0".repeat(32));
    let _puller = rig.puller("tools");
    let answer = || reply(vec![entry(kinds::RESULT, call_key, "ev-1")], 1, false);

    hide_head(&rig.root, &bind);
    assert_eq!(rig.intake.sweep_registrations().await.unwrap(), 0);
    rig.feed.replies(vec![answer()]);
    rig.intake.tick("tools").await.unwrap();
    assert!(rig.feed.acks().is_empty());
    assert_eq!(registered(&rig.store), [call_key]);

    show_head(&rig.root, &bind);
    rig.feed.replies(vec![answer()]);
    rig.intake.tick("tools").await.unwrap();
    assert_eq!(
        *rig.delivery.delivered.lock().unwrap(),
        [(call_key.to_owned(), "ev-1".to_owned())]
    );
    assert_eq!(rig.feed.acks(), vec![cursor(1)]);
}

/// Two of three chats can't be read while the lost store is rebuilt. Only those two are left to
/// read, and only for their calls a missing registration proves nothing. One of them is read once
/// that is possible, and the other, deleted meanwhile, counts as read.
#[tokio::test]
async fn only_the_chats_that_could_not_be_read_are_read_again() {
    let rig = Rig::new("rebuild-again", None, Vec::new()).await;
    let binds = ["read", "unread", "deleted"].map(session);
    for bind in &binds {
        let call_key = format!("{}:4", bind.session);
        rig.seed(bind, &held_records(&call_key, "tools")).await;
    }
    let [read, unread, deleted] = &binds;
    for bind in [unread, deleted] {
        hide_head(&rig.root, bind);
    }
    let mut report = RebuildReport::default();
    let mut left = rebuild_store_from_sessions_with_progress(
        &rig.store,
        &rig.root,
        Some(&rig.runtime),
        &mut report,
        |_| {},
    )
    .await
    .unwrap();
    assert_eq!((left.len(), report.registered), (2, 1), "{report:?}");
    rig.intake.set_unread(&left);
    assert!(rig.intake.is_rebuilding());
    assert_eq!(
        rig.intake.registered_calls(read),
        Some(vec!["read:4".to_owned()])
    );
    assert_eq!(rig.intake.registered_calls(unread), None);

    // The chat that was read isn't looked at again: it couldn't be read now.
    hide_head(&rig.root, read);
    std::fs::remove_dir_all(head_of(&rig.root, deleted).parent().unwrap()).unwrap();
    for readable in [false, true] {
        if readable {
            show_head(&rig.root, unread);
        }
        let calls = rebuild_unread_chats(
            &rig.store,
            &rig.root,
            Some(&rig.runtime),
            &mut left,
            &mut report,
        )
        .await;
        let calls: Vec<_> = calls.into_iter().map(|call| call.call_key).collect();
        if readable {
            assert_eq!(calls, ["unread:4"]);
            assert!(
                left.is_empty() && report.unreadable.is_empty(),
                "{report:?}"
            );
        } else {
            assert!(calls.is_empty(), "{calls:?}");
            assert_eq!(report.unreadable, [head_of(&rig.root, unread)]);
        }
    }
    assert_eq!(report.registered, 2);
    assert_eq!(registered(&rig.store), ["read:4", "unread:4"]);
}

/// Registers a call and ends the rebuild while the first entry of a page is delivered, so after the
/// registrations for that page were read.
struct EndsTheRebuild {
    intake: std::sync::OnceLock<Arc<LateResultsIntake>>,
    found: LateResultRegistration,
    delivered: Mutex<Vec<String>>,
}

#[async_trait]
impl HeldDelivery for EndsTheRebuild {
    async fn deliver_outcome(
        &self,
        call: &LateResultRegistration,
        _: &ToolCallId,
        _: LateAnswer<'_>,
    ) -> Result<HeldDeliveryOutcome, String> {
        self.delivered.lock().unwrap().push(call.call_key.clone());
        let intake = self.intake.get().unwrap();
        intake
            .store
            .register_calls(std::slice::from_ref(&self.found))?;
        intake.set_rebuilding(false);
        Ok(HeldDeliveryOutcome::Delivered)
    }
}

/// The rebuild registers the last missing call and ends just while a page of the feed is settled
/// that holds the call's answer. The answer isn't acknowledged as nobody's: it is delivered when
/// the feed is read again.
#[tokio::test]
async fn an_answer_is_not_dropped_when_the_rebuild_ends_while_its_page_is_settled() {
    let (known, found) = (session("known"), session("found"));
    let rig = Rig::new(
        "rebuild-ends",
        Some(("known:4", "tools", known.clone())),
        vec![registration("known:4", "tools", &known)],
    )
    .await;
    rig.seed(&found, &held_records("found:4", "tools")).await;
    let delivery = Arc::new(EndsTheRebuild {
        intake: Default::default(),
        found: registration("found:4", "tools", &found),
        delivered: Mutex::default(),
    });
    let intake = LateResultsIntake::new(
        rig.store.clone(),
        "broca",
        delivery.clone(),
        rig.feed.clone(),
    );
    intake.set_session_store(rig.runtime.clone());
    intake.set_rebuilding(true);
    assert!(delivery.intake.set(intake.clone()).is_ok());

    let first = || entry(kinds::RESULT, "known:4", "ev-1");
    let second = || entry(kinds::RESULT, "found:4", "ev-2");
    rig.feed.replies(vec![
        reply(vec![first(), second()], 2, false),
        // The settled entry before the pin is read once more for the cursor to ack.
        reply(vec![first()], 1, false),
    ]);
    intake.tick_for_test("tools").await.unwrap();
    assert_eq!(*delivery.delivered.lock().unwrap(), ["known:4"]);
    assert_eq!(rig.feed.acks(), vec![cursor(1)]);

    rig.feed.replies(vec![reply(vec![second()], 2, false)]);
    intake.tick_for_test("tools").await.unwrap();
    assert_eq!(*delivery.delivered.lock().unwrap(), ["known:4", "found:4"]);
    assert_eq!(rig.feed.acks(), vec![cursor(1), cursor(2)]);
}
