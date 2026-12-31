//! `session.release` of a session that is held elsewhere: the copy that stayed here goes, and the
//! name stays held until the session comes back.
use super::*;
use broca_core::ExportIndex as _;
use broca_module::retention::RetentionService;

const ARCHIVE: &str = "11112222333344445555666677778888";
const BOX: &str = "0123456789abcdef0123456789abcdef";
const AGAIN: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

/// A computer whose sessions can be deleted, as every broca's can.
async fn computer(path: PathBuf, door: Arc<FakeDoor>) -> Rig {
    let rig = rig_exporting(path, door, deployment_key(), true).await;
    let leases = Arc::new(broca_core::FileLeaseStore::new(rig.root.join("leases")));
    rig.registry
        .set_retention_service(Arc::new(RetentionService::new(&rig.root, leases).unwrap()));
    rig
}

async fn new_computer(tag: &str) -> Rig {
    computer(root(tag), Arc::new(FakeDoor::default())).await
}

/// The same computer after broca started again.
async fn restarted(rig: Rig) -> Rig {
    let (root, door) = (rig.root.clone(), rig.door.clone());
    drop(rig);
    computer(root, door).await
}

/// A session in a project folder that exists, which a send needs.
fn chat_in(rig: &Rig, name: &str) -> BindIdentity {
    BindIdentity::new(rig.root.clone(), "broca", name)
}

/// The chat every test here moves: a tool turn, then a picture.
async fn seed_chat(rig: &Rig, session: &BindIdentity) {
    begin(rig, session).await;
    let start = first_start(&open(rig, session).await).await;
    say(rig, session, &start, "look at this", true).await;
}

fn reserved(module: &str) -> Value {
    json!({"kind": "reserved", "module_id": module})
}

/// A connection of `principal` with a route to `session`.
async fn route(rig: &Rig, session: &BindIdentity, principal: Value) -> Wire {
    let mut wire = Wire::new(rig, Value::Null, false).await;
    let bind = json!({"op": "route.bind", "route_channel": 7, "epoch": 1,
        "target": {"kind": "management_surface", "module_id": "broca"},
        "identity": session, "principal": principal});
    wire.send(0, 0, 99, FrameType::Request, bind).await;
    assert_eq!(wire.next().await.header.ty, FrameType::Response);
    wire
}

/// What the session's owner is answered when it asks for `method`.
async fn ask(
    rig: &Rig,
    session: &BindIdentity,
    method: &str,
    params: Value,
) -> Result<Value, Value> {
    let mut wire = route(rig, session, reserved(OWNER)).await;
    wire.management(method, params).await
}

async fn release(rig: &Rig, session: &BindIdentity) -> Result<Value, Value> {
    ask(rig, session, "session.release", json!({})).await
}

fn refusal(answer: Result<Value, Value>, code: &str) -> Value {
    let error = answer.unwrap_err();
    assert_eq!(error["code"], code, "{error}");
    error
}

/// What each operation on `session`, which is held elsewhere, is refused with, by its name. All of
/// them say so, with `detail`.
async fn refusals(
    rig: &Rig,
    session: &BindIdentity,
    detail: &Value,
) -> BTreeMap<&'static str, Value> {
    let send = json!({"prompt": "hi", "model": {"provider": "stub", "model": "m"}});
    let run = json!({"run_id": "r1"});
    let mut refused = BTreeMap::new();
    for (method, params) in [
        ("session.send", send),
        ("session.read", json!({})),
        ("session.head", json!({})),
        ("session.history", json!({"after_ordinal": 0})),
        ("session.baseline", json!({})),
        ("session.subscribe", json!({})),
        ("session.warm", json!({})),
        ("session.retract", json!({"submission_id": "s1"})),
        ("session.flush_prefix", json!({"send_id": "f1"})),
        ("session.send_status", json!({"send_id": "s1"})),
        ("run.status", run.clone()),
        ("run.result", run.clone()),
        ("run.tool_calls", run.clone()),
        ("run.admission", run.clone()),
        ("run.cancel", run),
        (
            "session.media_read",
            json!({"sha256": "0", "offset": 0, "length": 0}),
        ),
        ("session.promote", json!({"submission_id": "s1"})),
        ("session.stop_all", json!({"request_id": "stop"})),
        (
            "session.refresh_policy",
            json!({"generation": 1, "policy": "next_view", "send_id": "p1"}),
        ),
        (
            "session.upload_begin",
            json!({"byte_size": 1, "mime": "image/png"}),
        ),
        ("session.adopt", json!({"send_id": "a1"})),
    ] {
        let error = ask(rig, session, method, params).await.unwrap_err();
        assert_eq!(error["code"], "session_held_elsewhere", "{method}: {error}");
        assert_eq!(&error["detail"], detail, "{method}: {error}");
        refused.insert(method, error);
    }
    assert!(rig.registry.actor_for(session).await.is_err());
    refused
}

/// Everything that is left of `session` in the store, except the marker of its deletion, which
/// holds no content.
fn left_over(rig: &Rig, session: &BindIdentity) -> Vec<PathBuf> {
    let expired = StorageClass::Ephemeral
        .store_root(&rig.root)
        .join("expired");
    let mut files: Vec<_> = rig.stored(session).into_keys().collect();
    files.retain(|path| !path.starts_with(&expired));
    let address = addr(session).0;
    let stream = rig.root.join("session-store-moves/streams").join(&address);
    files.extend(stream.exists().then_some(stream));
    files
}

fn fence_file(rig: &Rig, session: &BindIdentity) -> PathBuf {
    rig.fence(session).with_extension("moved")
}

fn fence_says(rig: &Rig, session: &BindIdentity) -> Value {
    serde_json::from_slice(&std::fs::read(fence_file(rig, session)).unwrap()).unwrap()
}

/// Takes `session` out of `rig` with every step up to its release, which `target` completes.
async fn depart(rig: &Rig, session: &BindIdentity, cut: &str, target: Value) -> Value {
    let mut mover = Wire::new(rig, entorhinal(), true).await;
    let params = rig.params(cut, std::slice::from_ref(session));
    mover.call("prepare", params.clone()).await.unwrap();
    mover.call("export", params.clone()).await.unwrap();
    rig.door.seal(cut);
    let mut release = params.clone();
    for (name, value) in target.as_object().unwrap() {
        release[name] = value.clone();
    }
    mover.call("release", release).await.unwrap();
    params
}

async fn archive(rig: &Rig, session: &BindIdentity) {
    depart(rig, session, CUT, json!({"archive": ARCHIVE})).await;
}

/// Brings `session` to `rig` in the cut `cut` that the door serves.
async fn arrive(rig: &Rig, session: &BindIdentity, cut: &str) {
    let mut mover = Wire::new(rig, entorhinal(), true).await;
    let params = rig.params(cut, std::slice::from_ref(session));
    let diverged = mover.call("diverged", params.clone()).await.unwrap();
    assert_eq!(diverged["refs"][0]["state"], "at_cut", "{diverged}");
    mover.call("import", params.clone()).await.unwrap();
    mover.call("activate", params).await.unwrap();
}

/// The messages of `session`, read by its owner.
async fn said(rig: &Rig, session: &BindIdentity) -> Value {
    ask(rig, session, "session.read", json!({})).await.unwrap()["messages"].clone()
}

/// That `session` is served again as any session here: it holds `messages` and its picture, it can
/// move again, and a send to it ends where one to a session that never moved does.
async fn assert_usable(rig: &Rig, session: &BindIdentity, messages: &Value) {
    assert!(!fence_file(rig, session).exists());
    assert_eq!(&said(rig, session).await, messages);
    assert_eq!(picture(rig, session).await, PHOTO);
    let mut mover = Wire::new(rig, entorhinal(), true).await;
    let params = rig.params(AGAIN, std::slice::from_ref(session));
    mover.call("prepare", params.clone()).await.unwrap();
    mover.call("abort", params).await.unwrap();
    drop(mover);
    let other = chat_in(rig, "never moved");
    if rig.stored(&other).is_empty() {
        begin(rig, &other).await;
    }
    let send = || json!({"prompt": "hi", "model": {"provider": "stub", "model": "m"}});
    assert_eq!(
        ask(rig, session, "session.send", send()).await,
        ask(rig, &other, "session.send", send()).await,
    );
}

#[tokio::test]
async fn an_archived_session_is_deleted_stays_held_and_comes_back_from_the_archive() {
    let rig = new_computer("released-archive").await;
    let session = chat_in(&rig, "chat");
    seed_chat(&rig, &session).await;
    let messages = said(&rig, &session).await;
    archive(&rig, &session).await;
    let detail = json!({"archive": ARCHIVE});
    let before = refusals(&rig, &session, &detail).await;
    let fence = fence_says(&rig, &session);
    assert!(!left_over(&rig, &session).is_empty());

    assert_eq!(
        release(&rig, &session).await.unwrap(),
        json!({"state": "deleted"})
    );
    assert_eq!(left_over(&rig, &session), Vec::<PathBuf>::new());
    assert_eq!(fence_says(&rig, &session), fence);
    assert_eq!(refusals(&rig, &session, &detail).await, before);
    assert_eq!(
        release(&rig, &session).await.unwrap(),
        json!({"state": "absent"})
    );

    let rig = restarted(rig).await;
    rig.registry.sweep_once(u64::MAX / 2).await.unwrap();
    assert_eq!(refusals(&rig, &session, &detail).await, before);
    assert_eq!(
        release(&rig, &session).await.unwrap(),
        json!({"state": "absent"})
    );
    assert!(rig
        .stored(&session)
        .keys()
        .all(|path| path.to_string_lossy().contains("expired")));

    rig.door.seal(BACK);
    arrive(&rig, &session, BACK).await;
    let rig = restarted(rig).await;
    rig.registry.sweep_once(1).await.unwrap();
    assert_usable(&rig, &session, &messages).await;
}

/// The other computer's box id is in the head that is deleted, so the fence takes it over.
#[tokio::test]
async fn a_session_that_moved_away_is_deleted_stays_held_and_moves_back() {
    let home = new_computer("released-move-home").await;
    let away = computer(root("released-move-away"), home.door.clone()).await;
    let session = chat_in(&home, "chat");
    seed_chat(&home, &session).await;
    depart(
        &home,
        &session,
        CUT,
        json!({"holder": "the other computer", "holderBox": BOX}),
    )
    .await;
    arrive(&away, &session, CUT).await;
    let detail = json!({"holder": BOX});
    refusals(&home, &session, &detail).await;
    let mut fence = fence_says(&home, &session);
    assert_eq!(fence.get("holderBox"), None);

    assert_eq!(
        release(&home, &session).await.unwrap(),
        json!({"state": "deleted"})
    );
    assert_eq!(left_over(&home, &session), Vec::<PathBuf>::new());
    fence["holderBox"] = json!(BOX);
    assert_eq!(fence_says(&home, &session), fence);
    refusals(&home, &session, &detail).await;
    // The mover's own repeat of its last step is still answered.
    let params = home.params(CUT, std::slice::from_ref(&session));
    let mut mover = Wire::new(&home, entorhinal(), true).await;
    let again = json!({"cutId": CUT, "refs": params["refs"],
        "holder": "the other computer", "holderBox": BOX});
    assert_eq!(
        mover.call("release", again).await.unwrap(),
        json!({"enforced": true})
    );
    drop(mover);
    let home = restarted(home).await;
    refusals(&home, &session, &detail).await;

    let start = first_start(&open(&away, &session).await).await;
    say(&away, &session, &start, "said away", false).await;
    let messages = said(&away, &session).await;
    depart(&away, &session, BACK, json!({"holder": "home"})).await;
    arrive(&home, &session, BACK).await;
    assert_usable(&home, &session, &messages).await;
    refusals(&away, &session, &json!({})).await;
    assert_eq!(
        release(&away, &session).await.unwrap(),
        json!({"state": "deleted"})
    );
    refusals(&away, &session, &json!({})).await;
}

/// Everything under the state root that says what `session` is and where.
fn state_of(rig: &Rig, session: &BindIdentity) -> (BTreeMap<PathBuf, Vec<u8>>, Vec<u8>) {
    let fence = std::fs::read(fence_file(rig, session)).unwrap();
    (rig.stored(session), fence)
}

#[tokio::test]
async fn only_the_first_sender_deletes_the_copy_of_a_session_held_elsewhere() {
    let rig = new_computer("released-owner").await;
    let session = chat_in(&rig, "chat");
    seed_chat(&rig, &session).await;
    archive(&rig, &session).await;
    let before = state_of(&rig, &session);
    for principal in [
        Value::Null,
        reserved("somebody-else"),
        json!({"kind": "direct"}),
    ] {
        let mut other = route(&rig, &session, principal).await;
        let refused = refusal(
            other.management("session.release", json!({})).await,
            "scope_owner_mismatch",
        );
        assert_eq!(
            refused["detail"]["first"],
            format!("reserved:{OWNER}"),
            "{refused}"
        );
    }
    // Basal is held to its own sessions before any other check, but this one's owner can't be read
    // there.
    let mut basal = route(&rig, &session, reserved("basal")).await;
    refusal(
        basal.management("session.release", json!({})).await,
        "scope_owner_mismatch",
    );
    assert_eq!(state_of(&rig, &session), before);

    // A session whose first send named nobody belongs only to a caller without a name.
    let unowned = chat_in(&rig, "unowned");
    let mut seeded = seed_history(true);
    for record in &mut seeded.records {
        if let Record::RunStart(start) = record {
            start.principal = None;
        }
    }
    store_session_with(&rig, &unowned, seeded, StorageClass::Durable).await;
    broca_core::SessionRefIndex::record_session(rig.index.as_ref(), &addr(&unowned).0, &unowned)
        .unwrap();
    depart(&rig, &unowned, BACK, json!({"archive": ARCHIVE})).await;
    let before = state_of(&rig, &unowned);
    let refused = release(&rig, &unowned).await.unwrap_err();
    assert!(
        refused["message"]
            .as_str()
            .unwrap()
            .contains("recorded no principal"),
        "{refused}"
    );
    assert_eq!(state_of(&rig, &unowned), before);
    let mut nobody = route(&rig, &unowned, Value::Null).await;
    assert_eq!(
        nobody
            .management("session.release", json!({}))
            .await
            .unwrap(),
        json!({"state": "deleted"})
    );
}

/// A move that isn't finished may still give the session back, or need the copy.
#[tokio::test]
async fn a_session_that_is_only_frozen_for_a_move_is_not_deleted() {
    let rig = new_computer("released-frozen").await;
    let session = chat_in(&rig, "chat");
    seed_chat(&rig, &session).await;
    let mut mover = Wire::new(&rig, entorhinal(), true).await;
    let params = rig.params(CUT, std::slice::from_ref(&session));
    mover.call("prepare", params.clone()).await.unwrap();
    let before = rig.stored(&session);
    refusal(release(&rig, &session).await, "session_moving");
    assert_eq!(rig.stored(&session), before);
    mover.call("export", params.clone()).await.unwrap();
    refusal(release(&rig, &session).await, "session_moving");
    assert_eq!(rig.stored(&session), before);
    rig.door.seal(CUT);
    let mut last = params;
    last["archive"] = json!(ARCHIVE);
    mover.call("release", last).await.unwrap();

    // The fence is written, and a crash came before the move's own record of that.
    let cut = broca_module::cut_state::CutStore::new(&rig.root).path(CUT);
    let finished: Value = serde_json::from_slice(&std::fs::read(&cut).unwrap()).unwrap();
    let before = state_of(&rig, &session);
    for op in ["release", "activate"] {
        let mut pending = finished.clone();
        pending["intent"] = json!({"op": op, "request": {}});
        broca_records::move_fence::atomic_json(&rig.root, &cut, &pending).unwrap();
        refusal(release(&rig, &session).await, "session_moving");
        assert_eq!(state_of(&rig, &session), before);
    }
    broca_records::move_fence::atomic_json(&rig.root, &cut, &finished).unwrap();
    assert_eq!(
        release(&rig, &session).await.unwrap(),
        json!({"state": "deleted"})
    );
}

#[tokio::test]
async fn the_copy_is_compared_with_the_revision_its_releaser_read() {
    let rig = new_computer("released-expect").await;
    let session = chat_in(&rig, "chat");
    seed_chat(&rig, &session).await;
    let head = ask(&rig, &session, "session.head", json!({}))
        .await
        .unwrap();
    archive(&rig, &session).await;
    let before = state_of(&rig, &session);
    let expect = json!({
        "incarnation": head["incarnation"],
        "history_version": head["history_version"],
        "last_ordinal": head["last_ordinal"],
    });
    let mut other = expect.clone();
    other["last_ordinal"] = json!(1);
    let refused = refusal(
        ask(&rig, &session, "session.release", json!({"expect": other})).await,
        "revision_changed",
    );
    assert_eq!(
        refused["detail"]["head"]["incarnation"],
        head["incarnation"]
    );
    assert_eq!(
        refused["detail"]["head"]["last_ordinal"],
        head["last_ordinal"]
    );
    assert_eq!(state_of(&rig, &session), before);
    let released = ask(&rig, &session, "session.release", json!({"expect": expect})).await;
    assert_eq!(released.unwrap(), json!({"state": "deleted"}));
}

/// The usage facts that wait in the export.
fn waiting(rig: &Rig) -> Vec<String> {
    let page = rig.index.read_page(None, 100).unwrap();
    page.facts.iter().map(|fact| format!("{fact:?}")).collect()
}

/// What an archived session's runs spent is known nowhere else once its copy is gone, so it is
/// written to the export first and waits there. A session that moved takes that debt along.
#[tokio::test]
async fn what_the_runs_spent_waits_in_the_export_after_the_copy_is_gone() {
    let rig = new_computer("released-usage").await;
    let archived = chat_in(&rig, "archived");
    seed_chat(&rig, &archived).await;
    archive(&rig, &archived).await;
    assert_eq!(waiting(&rig), Vec::<String>::new());
    assert_eq!(
        release(&rig, &archived).await.unwrap(),
        json!({"state": "deleted"})
    );
    let facts = waiting(&rig);
    assert!(facts.iter().any(|fact| fact.contains("r1")));

    let moved = chat_in(&rig, "moved");
    seed_chat(&rig, &moved).await;
    depart(&rig, &moved, BACK, json!({"holder": "the other computer"})).await;
    release(&rig, &moved).await.unwrap();
    let rig = restarted(rig).await;
    assert_eq!(waiting(&rig), facts);
}

/// Setup parts are named by what they hold, and another session may name the same.
#[tokio::test]
async fn setup_parts_that_another_session_shares_stay() {
    let rig = new_computer("released-setup").await;
    let (session, other) = (chat_in(&rig, "chat"), chat_in(&rig, "other"));
    seed_chat(&rig, &session).await;
    seed_chat(&rig, &other).await;
    let setup = || {
        let folder = StorageClass::Durable.store_root(&rig.root).join("setup");
        let mut names: Vec<_> = std::fs::read_dir(folder)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        names.sort();
        names
    };
    let (parts, messages) = (setup(), said(&rig, &other).await);
    assert!(!parts.is_empty());
    archive(&rig, &session).await;
    release(&rig, &session).await.unwrap();
    assert_eq!(setup(), parts);
    let rig = restarted(rig).await;
    assert_usable(&rig, &other, &messages).await;
}

/// The chat's older part lived here before it moved away, so its copy is here when the chat comes
/// back with it. Until it is in place nobody can tell who needs it; then the chat does.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_part_that_a_chat_needs_is_not_deleted_with_the_copy_it_replaces() {
    let mut chat = switched("released-part").await;
    let door = chat.door.clone();
    chat.home = computer(chat.home.root.clone(), door).await;
    chat.home.registry.complete_part_names().await;
    let params = chat.seal().await;
    let mut to = Wire::new(&chat.home, entorhinal(), true).await;
    to.call("import", params.clone()).await.unwrap();
    broca_session_store::session::moves::stops::after(&chat.home.root, Some(6));
    to.call("activate", params.clone()).await.unwrap_err();
    broca_session_store::session::moves::stops::after(&chat.home.root, None);
    drop(to);
    chat.home = computer(chat.home.root.clone(), chat.door.clone()).await;
    let refused = release(&chat.home, &chat.lived).await.unwrap_err();
    assert!(
        ["session_moving", "sealed_part_in_use"].contains(&refused["code"].as_str().unwrap()),
        "{refused}"
    );
    let mut to = Wire::new(&chat.home, entorhinal(), true).await;
    to.call("activate", params).await.unwrap();
    refusal(release(&chat.home, &chat.lived).await, "sealed_part_in_use");
    assert_eq!(picture(&chat.home, &chat.now).await, PHOTO);
}

/// A deletion between a restore's `import` and its `activate` takes nothing the restore needs.
#[tokio::test]
async fn a_restore_under_way_survives_the_deletion_of_the_old_copy() {
    let rig = new_computer("released-between").await;
    let session = chat_in(&rig, "chat");
    seed_chat(&rig, &session).await;
    let messages = said(&rig, &session).await;
    archive(&rig, &session).await;
    rig.door.seal(BACK);
    let mut mover = Wire::new(&rig, entorhinal(), true).await;
    let params = rig.params(BACK, std::slice::from_ref(&session));
    mover.call("import", params.clone()).await.unwrap();
    assert_eq!(
        release(&rig, &session).await.unwrap(),
        json!({"state": "deleted"})
    );
    mover.call("activate", params).await.unwrap();
    assert_usable(&rig, &session, &messages).await;
}

/// A deletion was cut short after the head was gone, and the session comes back. Retention finishes
/// deletions by itself, and must not take what arrives for what was left.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn an_arrival_that_is_cut_short_keeps_its_files_from_an_older_deletion() {
    use broca_session_store::session::moves::stops;
    let mut stopped = 0;
    for steps in 1.. {
        let rig = new_computer(&format!("released-arrival-{steps}")).await;
        let session = chat_in(&rig, "chat");
        seed_chat(&rig, &session).await;
        let messages = said(&rig, &session).await;
        archive(&rig, &session).await;
        let (root, door) = (rig.root.clone(), rig.door.clone());
        // Windows changes no file that is still open.
        drop(rig);
        let durable = StorageClass::Durable.store_root(&root);
        let heads = durable.join("heads").join(addr(&session).0);
        std::fs::create_dir_all(durable.join("retained")).unwrap();
        std::fs::write(durable.join("retained").join(addr(&session).0), b"").unwrap();
        std::fs::rename(heads.join("head"), heads.join("head.deleting")).unwrap();

        let rig = computer(root, door).await;
        rig.door.seal(BACK);
        let params = rig.params(BACK, std::slice::from_ref(&session));
        let mut mover = Wire::new(&rig, entorhinal(), true).await;
        mover.call("import", params.clone()).await.unwrap();
        stops::after(&rig.root, Some(steps));
        let activated = mover.call("activate", params.clone()).await;
        stops::after(&rig.root, None);
        drop(mover);
        let rig = restarted(rig).await;
        rig.registry.sweep_once(1).await.unwrap();
        if activated.is_err() {
            stopped += 1;
            let mut mover = Wire::new(&rig, entorhinal(), true).await;
            mover.call("activate", params).await.unwrap();
        }
        assert_usable(&rig, &session, &messages).await;
        if activated.is_ok() {
            break;
        }
    }
    assert!(stopped > 3, "{stopped}");
}

/// Waits until `users` requests hold the session's gate or wait for it. Fails when the release was
/// answered before that, which `answered` tells: then it never waited.
#[cfg(feature = "test-clock")]
async fn at_the_gate(
    rig: &Rig,
    session: &BindIdentity,
    users: usize,
    answered: &std::cell::Cell<bool>,
) {
    broca_test_support::wait_until("the requests to wait at the gate", || async {
        assert!(!answered.get(), "the release didn't wait at the gate");
        match rig.registry.cut_gate_users_for_test(session) {
            now if now == users => Ok(()),
            now => Err(format!("{now} at the gate")),
        }
    })
    .await;
}

/// The names of the setup parts, which the copy shares with other sessions.
#[cfg(feature = "test-clock")]
fn setup_names(rig: &Rig) -> std::collections::BTreeSet<std::ffi::OsString> {
    let folder = StorageClass::Durable.store_root(&rig.root).join("setup");
    let entries = std::fs::read_dir(folder).unwrap();
    entries.map(|entry| entry.unwrap().file_name()).collect()
}

/// Whoever holds the gate of a session may be moving it, so a release waits for them.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_release_deletes_nothing_while_somebody_holds_the_gate() {
    let rig = new_computer("released-gate").await;
    let session = chat_in(&rig, "chat");
    seed_chat(&rig, &session).await;
    archive(&rig, &session).await;
    let before = state_of(&rig, &session);
    let gate = rig
        .registry
        .lock_move_sessions(std::slice::from_ref(&session), false)
        .await
        .unwrap();
    let answered = std::cell::Cell::new(false);
    let (released, ()) = tokio::join!(
        async {
            let released = release(&rig, &session).await;
            answered.set(true);
            released
        },
        async {
            at_the_gate(&rig, &session, 2, &answered).await;
            assert_eq!(state_of(&rig, &session), before);
            drop(gate);
        }
    );
    assert_eq!(released.unwrap(), json!({"state": "deleted"}));
}

/// A release was let in, and waits at the gate behind a move that brings the session back. The
/// move is cut short at each of its steps, so it isn't finished when the release gets its turn. In
/// the last round it does finish, and then the session lives here again and is no longer a copy.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn a_release_refuses_when_a_move_back_began_while_it_waited() {
    use broca_session_store::session::moves::stops;
    for steps in 0.. {
        let rig = new_computer(&format!("released-overtaken-{steps}")).await;
        let session = chat_in(&rig, "chat");
        seed_chat(&rig, &session).await;
        let messages = said(&rig, &session).await;
        archive(&rig, &session).await;
        rig.door.seal(BACK);
        let mut mover = Wire::new(&rig, entorhinal(), true).await;
        let params = rig.params(BACK, std::slice::from_ref(&session));
        mover.call("import", params.clone()).await.unwrap();
        let (copy, fence) = state_of(&rig, &session);
        let setup = setup_names(&rig);

        stops::after(&rig.root, Some(steps));
        let gate = rig
            .registry
            .lock_move_sessions(std::slice::from_ref(&session), false)
            .await
            .unwrap();
        let answered = std::cell::Cell::new(false);
        let (activated, released, ()) = tokio::join!(
            mover.call("activate", params.clone()),
            async {
                at_the_gate(&rig, &session, 2, &answered).await;
                let released = release(&rig, &session).await;
                answered.set(true);
                released
            },
            async {
                at_the_gate(&rig, &session, 3, &answered).await;
                drop(gate);
            }
        );
        stops::after(&rig.root, None);
        match &activated {
            Ok(_) => {
                refusal(released, "transient");
            }
            Err(stopped) => {
                let stopped = stopped.to_string();
                assert!(stopped.contains("stopped by a test"), "{stopped}");
                let refused = refusal(released, "session_moving");
                assert_eq!(refused["detail"], json!({"cutId": BACK}), "{refused}");
            }
        }
        let now = rig.stored(&session);
        for path in copy.keys() {
            assert!(
                now.contains_key(path),
                "{steps}: {} is gone",
                path.display()
            );
        }
        // The fence goes last, once the session's own files are in place.
        if let Ok(still) = std::fs::read(fence_file(&rig, &session)) {
            assert_eq!(still, fence);
        }
        assert!(setup_names(&rig).is_superset(&setup));

        mover.call("activate", params).await.unwrap();
        assert_usable(&rig, &session, &messages).await;
        if activated.is_ok() {
            assert!(steps > 5, "{steps}");
            break;
        }
    }
}

/// That `session` is refused as held on the computer it moved to, whatever is left of it here.
async fn assert_held(rig: &Rig, session: &BindIdentity, state: &str) {
    let send = json!({"prompt": "hi", "model": {"provider": "stub", "model": "m"}});
    for (method, params) in [
        ("session.send", send),
        ("session.read", json!({})),
        ("run.status", json!({"run_id": "r1"})),
    ] {
        let error = ask(rig, session, method, params).await.unwrap_err();
        assert_eq!(error["code"], "session_held_elsewhere", "{state}: {error}");
        assert_eq!(error["detail"], json!({"holder": BOX}), "{state}: {error}");
    }
}

fn remove(path: &std::path::Path) {
    if path.is_dir() {
        broca_test_support::remove_rig_dir(path);
    } else {
        let _ = std::fs::remove_file(path);
    }
}

/// Every state the files go through while a copy is deleted, each found by a broca that starts
/// again. The copy is whole and hidden, or it is gone; the name is held in each; a repeat finishes
/// what was begun; and the session can come back, whether or not anybody repeated it.
#[tokio::test]
async fn a_deletion_cut_at_any_step_leaves_the_name_held_and_is_finished_by_a_repeat() {
    const STEPS: [&str; 10] = [
        "nothing",
        "the fence names the box",
        "the marker of the deletion written",
        "retention's mark written",
        "the cached stream gone",
        "the head gone",
        "the logs gone",
        "the objects gone",
        "the head folder gone",
        "retention's mark gone",
    ];
    for (reached, state) in STEPS.iter().enumerate() {
        for repeated in [true, false] {
            let rig = new_computer(&format!("released-cut-{reached}-{repeated}")).await;
            let session = chat_in(&rig, "chat");
            seed_chat(&rig, &session).await;
            let messages = said(&rig, &session).await;
            depart(
                &rig,
                &session,
                CUT,
                json!({"holder": "the other computer", "holderBox": BOX}),
            )
            .await;
            let address = addr(&session).0;
            let (stored, _) = store(&rig)
                .read_stored_head(&addr(&session))
                .unwrap()
                .unwrap();
            let (head, _) = broca_session_store::head::open(&stored, &deployment_key()).unwrap();
            let (mut fence, fence_path) = (fence_says(&rig, &session), fence_file(&rig, &session));
            let (root, door) = (rig.root.clone(), rig.door.clone());
            // Windows changes no file that is still open.
            drop(rig);
            let durable = StorageClass::Durable.store_root(&root);
            let heads = durable.join("heads").join(&address);
            let mark = durable.join("retained").join(&address);
            for step in 1..=reached {
                match step {
                    1 => {
                        fence["holderBox"] = json!(BOX);
                        std::fs::write(&fence_path, serde_json::to_vec(&fence).unwrap()).unwrap();
                    }
                    2 => {
                        broca_session_store::expired::write(
                            &StorageClass::Ephemeral.store_root(&root),
                            &addr(&session),
                            &head.session_id,
                            broca_session_store::expired::Marker {
                                format: 1,
                                triple: triple(&session),
                                expired_at_ms: 1,
                                seq: 0,
                                next_tag: 1,
                                next_notice_seq: 1,
                                runs: vec!["r1".into()],
                                history_version: Some(0),
                                policy_deleted: Some(true),
                                deleted_at_ms: None,
                            },
                            head.cipher(),
                            &deployment_key(),
                        )
                        .unwrap();
                    }
                    3 => {
                        std::fs::create_dir_all(mark.parent().unwrap()).unwrap();
                        std::fs::write(&mark, b"").unwrap();
                    }
                    4 => remove(&root.join("session-store-moves/streams").join(&address)),
                    5 => std::fs::rename(heads.join("head"), heads.join("head.deleting")).unwrap(),
                    6 => remove(&durable.join("logs").join(&address)),
                    7 => remove(&durable.join("objects").join(&address)),
                    8 => remove(&heads),
                    9 => remove(&mark),
                    _ => unreachable!("one step for each state"),
                }
            }
            let rig = computer(root, door).await;
            let whole = reached < 5;
            assert_held(&rig, &session, state).await;
            if repeated {
                let answers = if whole {
                    ["deleted", "absent"]
                } else {
                    ["absent", "absent"]
                };
                for answer in answers {
                    assert_eq!(
                        release(&rig, &session).await.unwrap(),
                        json!({ "state": answer }),
                        "{state}"
                    );
                }
                assert_eq!(left_over(&rig, &session), Vec::<PathBuf>::new(), "{state}");
                assert_held(&rig, &session, state).await;
            }
            rig.door.seal(BACK);
            arrive(&rig, &session, BACK).await;
            // A pass of retention finds nothing left to finish that it could take.
            rig.registry.sweep_once(1).await.unwrap();
            assert_usable(&rig, &session, &messages).await;
        }
    }
}
