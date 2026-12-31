//! What a cut does with a part of a chat where it leaves: it takes a hold on the files, sends a
//! copy of them, and lets go. The session itself stays as it is.
use super::*;
use broca_records::move_fence::hold;
use cortexkit_role_llm_runner::sealed::ReleasePartRequest;

/// Not the cut that took the chat away in the first place.
const FIRST_CUT: &str = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
const OTHER_CUT: &str = "cccccccccccccccccccccccccccccccc";

pub(super) fn only(cut: &str, session: &BindIdentity) -> Value {
    json!({"cutId": cut, "refs": [part_ref(session)]})
}

pub(super) fn stream(session: &BindIdentity) -> String {
    let named = part_ref(session);
    contract::stream_ref(&named.ref_kind, &named.r#ref)
}

/// Lets the rig delete what is released.
pub(super) fn deletes(rig: &Rig) {
    let leases = Arc::new(broca_core::FileLeaseStore::new(rig.root.join("leases")));
    let retention = broca_module::retention::RetentionService::new(&rig.root, leases).unwrap();
    rig.registry.set_retention_service(Arc::new(retention));
}

/// What its owner is told who releases `part`.
pub(super) async fn release(rig: &Rig, part: &EarlierPart) -> Result<bool, &'static str> {
    let request: ReleasePartRequest = serde_json::from_value(json!({
        "request_key": "release", "part": {"store": "broca", "locator": part.part.locator,
            "incarnation": part.part.incarnation},
    }))
    .unwrap();
    let owner = broca_protocol::BindPrincipal::Reserved {
        module_id: OWNER.into(),
    };
    let scope = broca_protocol::SendScope::Unstamped;
    let released = rig.registry.release_part(Some(&owner), &scope, &request);
    released.await.map_err(|refusal| refusal.code())
}

pub(super) fn holder(rig: &Rig, session: &BindIdentity) -> Option<String> {
    let held = hold::read_hold(&rig.root, &addr(session).0).unwrap();
    held.map(|hold| hold.cut_id)
}

fn keeps_copy(rig: &Rig, cut: &str, session: &BindIdentity) -> bool {
    hold::part_copy_path(&rig.root, &addr(session).0, cut).exists()
}

/// The files of the session that holds a part, its mark, and that it wasn't frozen or moved.
fn untouched(rig: &Rig, session: &BindIdentity) -> (BTreeMap<PathBuf, Vec<u8>>, Option<Left>) {
    for fence in ["moving", "moved"] {
        assert!(!rig.fence(session).with_extension(fence).exists());
    }
    let mark = left::read_left(&rig.root, &addr(session).0).unwrap();
    (rig.stored(session), mark)
}

async fn step(wire: &mut Wire, params: &Value) -> Value {
    let status = wire.call("status", params.clone()).await.unwrap();
    status["step"].clone()
}

/// The last whole copy in `stream`, which ends where the stream does.
fn last_copy<'a>(stream: &'a [u8], copy: &[u8]) -> &'a [u8] {
    &stream[stream.len() - copy.len()..]
}

/// From `prepare` to `release` the part's files stay, for its owner as well, and the session goes
/// on answering that it was left.
#[tokio::test]
async fn a_part_is_held_until_its_move_is_over_and_stays_as_it_was() {
    let chat = switched("part-leaves").await;
    let mut rig = chat.away;
    deletes(&rig);
    let (session, part) = (&chat.lived, &chat.parts[0]);
    let before = untouched(&rig, session);
    let copy = part::export(&rig.registry.store_runtime().unwrap(), session)
        .await
        .unwrap();
    let params = only(FIRST_CUT, session);
    let mut mover = Wire::new(&rig, entorhinal(), true).await;
    let prepared = mover.call("prepare", params.clone()).await.unwrap();
    let item = &prepared["items"][0];
    assert_eq!(item["ref_kind"], "broca-sealed-part");
    assert_eq!(item["ref"], locator_of(session));
    assert_eq!(item["sessionRef"], stream(session));
    assert_eq!(item["endOffset"], copy.len());
    assert_eq!(item["digest"], broca_records::move_fence::digest(&copy));
    assert_eq!(item["frozen"], true);
    assert_format_as_described(&mut mover, &prepared).await;
    // Nothing went to the door yet, and a repeat is told the same.
    assert!(!chat
        .door
        .streams
        .lock()
        .unwrap()
        .contains_key(&stream(session)));
    let again = mover.call("prepare", params.clone()).await.unwrap();
    assert_eq!(again, prepared);

    for restarted in [false, true] {
        if restarted {
            drop(mover);
            rig = rig.reopen().await;
            deletes(&rig);
            rig.service.reconcile_boot().await.unwrap();
            mover = Wire::new(&rig, entorhinal(), true).await;
        }
        assert_eq!(step(&mut mover, &params).await, "prepared");
        assert_eq!(holder(&rig, session).as_deref(), Some(FIRST_CUT));
        assert_eq!(release(&rig, part).await, Err("transient"));
        let other = mover.call("prepare", only(OTHER_CUT, session)).await;
        let refusal = assert_code(other, "busy");
        let named = &refusal["detail"]["refs"][0];
        assert_eq!(named["reason_code"], "moving");
        assert_eq!(named["ref_kind"], "broca-sealed-part");
        assert!(!keeps_copy(&rig, OTHER_CUT, session));
        let busy = mover.call("busy", json!({"refs": params["refs"]})).await;
        assert_eq!(busy.unwrap()["refs"][0]["reason_code"], "moving");
        assert!(matches!(
            rig.registry.check_move(session, false),
            Err(OpenError::SessionLeft)
        ));
        assert_eq!(untouched(&rig, session), before);
    }

    for _ in 0..2 {
        let exported = mover.call("export", params.clone()).await.unwrap();
        assert_eq!(
            exported,
            json!({"items": [{"sessionRef": stream(session), "endOffset": copy.len()}]})
        );
    }
    assert_eq!(chat.door.streams.lock().unwrap()[&stream(session)], copy);
    chat.door.seal(FIRST_CUT);
    let mut done = params.clone();
    done["holder"] = json!("the other computer");
    let evidence = folder_evidence::plant(&rig, session);
    let observation = folder_evidence::read(&rig, &evidence);
    for _ in 0..2 {
        let released = mover.call("release", done.clone()).await.unwrap();
        assert_eq!(released, json!({"enforced": true}));
    }
    assert_eq!(holder(&rig, session), None);
    assert!(!keeps_copy(&rig, FIRST_CUT, session));
    assert_eq!(untouched(&rig, session), before);
    assert_eq!(folder_evidence::read(&rig, &evidence), observation);
    let idle = mover.call("busy", json!({"refs": params["refs"]})).await;
    assert_eq!(idle.unwrap(), json!({"refs": [{"state": "idle"}]}));

    // The other computer's cut can have it now, and calling that off ends the hold as well.
    let other = only(OTHER_CUT, session);
    mover.call("prepare", other.clone()).await.unwrap();
    assert_eq!(holder(&rig, session).as_deref(), Some(OTHER_CUT));
    for _ in 0..2 {
        mover.call("abort", other.clone()).await.unwrap();
        assert_eq!(holder(&rig, session), None);
    }
    assert!(!keeps_copy(&rig, OTHER_CUT, session));
    assert_eq!(untouched(&rig, session), before);
}

/// Only a part of this store is given away: a session that was left, with messages that its chat
/// names, for as long as it is here.
#[tokio::test]
async fn what_is_no_part_here_is_not_prepared() {
    let chat = switched("part-unknown").await;
    let mut mover = Wire::new(&chat.away, entorhinal(), true).await;
    let mut refused = async |named: contract::refs::Ref| {
        let params = json!({"cutId": FIRST_CUT, "refs": [named]});
        let refusal = assert_code(mover.call("prepare", params.clone()).await, "unknown_ref");
        assert_eq!(refusal["detail"], json!(named));
        assert_code(mover.call("export", params).await, "cut_unknown");
    };
    let nowhere = BindIdentity::new("/same/project", "broca", "nowhere");
    refused(part_ref(&nowhere)).await;
    refused(contract::refs::Ref::new("broca-sealed-part", "p9.unknown")).await;
    // The session that the chat runs in, and one whose messages nothing names.
    refused(part_ref(&chat.now)).await;
    let mark = left::left_path(&chat.away.root, &addr(&chat.lived).0);
    let kept = std::fs::read(&mark).unwrap();
    let mut unnamed: Value = serde_json::from_slice(&kept).unwrap();
    unnamed["own_part"] = json!(false);
    std::fs::write(&mark, serde_json::to_vec(&unnamed).unwrap()).unwrap();
    refused(part_ref(&chat.lived)).await;
    // The mark of another session that was at the address says nothing about this one.
    unnamed["own_part"] = json!(true);
    unnamed["incarnation"] = json!("0".repeat(32));
    std::fs::write(&mark, serde_json::to_vec(&unnamed).unwrap()).unwrap();
    refused(part_ref(&chat.lived)).await;
    assert_eq!(holder(&chat.away, &chat.lived), None);
    std::fs::write(&mark, &kept).unwrap();
    mover
        .call("prepare", only(FIRST_CUT, &chat.lived))
        .await
        .unwrap();
}

/// A part whose owner releases it while it is read for a move is gone, and no copy of it leaves.
#[tokio::test]
async fn a_part_that_goes_while_it_is_prepared_is_not_sent() {
    let chat = switched("part-goes-meanwhile").await;
    let away = &chat.away;
    deletes(away);
    away.registry.complete_part_names().await;
    // Nobody needs the parts any more: the chat is gone, and then its second part.
    for file in away.stored(&chat.now).into_keys() {
        std::fs::remove_file(file).unwrap();
    }
    assert_eq!(release(away, &chat.parts[1]).await, Ok(true));

    let (came, comes) = tokio::sync::oneshot::channel();
    let (go, go_on) = tokio::sync::oneshot::channel();
    *chat.door.pause.lock().unwrap() = Some(Pause { came, go_on });
    let mut mover = Wire::new(away, entorhinal(), true).await;
    let params = only(FIRST_CUT, &chat.lived);
    let (prepared, ()) = tokio::join!(mover.call("prepare", params), async {
        comes.await.unwrap();
        assert_eq!(release(away, &chat.parts[0]).await, Ok(true));
        go.send(()).unwrap();
    });
    assert_code(prepared, "unknown_ref");
    assert_eq!(holder(away, &chat.lived), None);
    assert!(!keeps_copy(away, FIRST_CUT, &chat.lived));
}

/// A session that is kept with a retention stays on this computer, also as a part.
#[tokio::test]
async fn a_part_with_a_retention_is_not_sent() {
    let chat = switched("part-with-retention").await;
    keep_in(&chat.away, &chat.lived, StorageClass::Ephemeral);
    let before = untouched(&chat.away, &chat.lived);
    let calls = chat.door.calls.load(Ordering::SeqCst);
    let mut mover = Wire::new(&chat.away, entorhinal(), true).await;
    let prepared = mover.call("prepare", only(FIRST_CUT, &chat.lived)).await;
    assert_code(prepared, "not_exportable");
    assert_eq!(chat.door.calls.load(Ordering::SeqCst), calls);
    assert_eq!(holder(&chat.away, &chat.lived), None);
    assert!(!keeps_copy(&chat.away, FIRST_CUT, &chat.lived));
    assert_eq!(untouched(&chat.away, &chat.lived), before);
}

/// The stream of a part is filled again for every move. What an earlier one left is discarded as
/// soon as the door allows it, and passed over where it doesn't.
#[tokio::test]
async fn an_import_takes_only_the_newest_copy_of_a_part() {
    let chat = switched("part-stream-again").await;
    let door = &chat.door;
    let session = &chat.lived;
    let copy = part::export(&chat.away.registry.store_runtime().unwrap(), session)
        .await
        .unwrap();
    let mut from = Wire::new(&chat.away, entorhinal(), true).await;
    let mut to = Wire::new(&chat.home, entorhinal(), true).await;
    let end = || door.streams.lock().unwrap()[&stream(session)].len() as u64;

    // Called off after a part of the copy was sent, in a cut that the door keeps.
    let params = only(FIRST_CUT, session);
    from.call("prepare", params.clone()).await.unwrap();
    door.streams
        .lock()
        .unwrap()
        .insert(stream(session), copy[..200].to_vec());
    door.seal(FIRST_CUT);
    from.call("abort", params).await.unwrap();
    assert_eq!(hold::used_part_streams(&chat.away.root).unwrap().len(), 1);

    let mut starts = Vec::new();
    for (cut, over) in [(OTHER_CUT, false), (BACK, true)] {
        if over {
            // The mover is done with the earlier cuts.
            door.end_cut(FIRST_CUT);
            door.end_cut(OTHER_CUT);
        }
        let started = end();
        let params = only(cut, session);
        let prepared = from.call("prepare", params.clone()).await.unwrap();
        let item = prepared["items"][0].clone();
        assert_eq!(item["endOffset"], started + copy.len() as u64);
        assert_eq!(door.floor(&stream(session)), if over { started } else { 0 });
        // Stopped after some of it was sent: the rest follows, and nothing twice.
        {
            let mut streams = door.streams.lock().unwrap();
            let sent = streams.get_mut(&stream(session)).unwrap();
            sent.extend_from_slice(&copy[..100]);
        }
        from.call("export", params.clone()).await.unwrap();
        let sent = door.copies.lock().unwrap().last().cloned();
        assert_eq!(sent, Some((stream(session), started + 100)));
        let whole = door.streams.lock().unwrap()[&stream(session)].clone();
        assert_eq!(last_copy(&whole, &copy), copy);
        assert_eq!(item["digest"], broca_records::move_fence::digest(&whole));
        door.seal(cut);
        starts.push(started);

        // In small pages, so that copies and pages end in different places.
        door.read_limit.store(777, Ordering::SeqCst);
        let imported = to.call("import", params.clone()).await.unwrap();
        assert_eq!(imported["items"][0]["digest"], item["digest"]);
        assert_eq!(imported["items"][0]["endOffset"], item["endOffset"]);
        door.read_limit.store(0, Ordering::SeqCst);
        to.call("activate", params.clone()).await.unwrap();
        let mut done = params;
        done["holder"] = json!("the other computer");
        from.call("release", done).await.unwrap();
        let kept = |file: &PathBuf| {
            let kind = |name: std::path::Component| {
                ["heads", "logs", "objects"]
                    .iter()
                    .any(|kind| name.as_os_str() == *kind)
            };
            file.components().any(kind)
        };
        for file in chat.away.stored(session).into_keys().filter(kept) {
            let file = file.strip_prefix(&chat.away.root).unwrap();
            assert!(chat.home.root.join(file).exists(), "{}", file.display());
        }
    }
    assert_eq!(starts, [200, 200 + copy.len() as u64]);

    // Both computers let the door throw away what the last move needed.
    door.end_cut(BACK);
    for rig in [&chat.away, &chat.home] {
        rig.service.reconcile_boot().await.unwrap();
        broca_test_support::wait_until("the part's stream is discarded", async || {
            match hold::used_part_streams(&rig.root).unwrap() {
                waiting if waiting.is_empty() => Ok(()),
                waiting => Err(format!("{waiting:?}")),
            }
        })
        .await;
    }
    assert_eq!(door.floor(&stream(session)), end());
}

/// Bytes in the door that aren't the ones that the cut announced are never sealed over.
#[tokio::test]
async fn an_export_stops_when_the_stream_isnt_the_one_prepared() {
    let chat = switched("part-stream-changed").await;
    let session = &chat.between;
    let mut from = Wire::new(&chat.away, entorhinal(), true).await;
    let params = only(FIRST_CUT, session);
    from.call("prepare", params.clone()).await.unwrap();
    chat.door
        .streams
        .lock()
        .unwrap()
        .insert(stream(session), b"something else".to_vec());
    let refusal = assert_code(from.call("export", params.clone()).await, "unavailable");
    assert_eq!(refusal["detail"]["reason"], "door_prefix_changed");
    let mut damaged = std::fs::OpenOptions::new()
        .append(true)
        .open(hold::part_copy_path(
            &chat.away.root,
            &addr(session).0,
            FIRST_CUT,
        ))
        .unwrap();
    std::io::Write::write_all(&mut damaged, b"x").unwrap();
    drop(damaged);
    let refusal = assert_code(from.call("export", params.clone()).await, "unavailable");
    assert_eq!(refusal["detail"]["reason"], "move_stream_lost");
    from.call("abort", params).await.unwrap();
    assert_eq!(holder(&chat.away, session), None);
}

/// Wherever `prepare`, `release` or `abort` of a part stops, the part is there and unchanged, and
/// the operation, asked for again after a restart, ends as if nothing had happened.
#[cfg(feature = "test-clock")]
#[tokio::test]
async fn an_operation_on_a_part_that_stops_anywhere_is_finished_later() {
    use broca_session_store::session::moves::stops;
    let chat = switched("part-stops").await;
    let session = &chat.lived;
    let before = untouched(&chat.away, session);
    let copy = part::export(&chat.away.registry.store_runtime().unwrap(), session)
        .await
        .unwrap();
    let params = only(FIRST_CUT, session);
    for (op, done_before) in [
        ("prepare", &[][..]),
        ("release", &["prepare", "export"][..]),
        ("abort", &["prepare"]),
        ("abort", &["prepare", "export"]),
    ] {
        let mut request = params.clone();
        if op == "release" {
            request["holder"] = json!("the other computer");
        }
        let mut stop = 0;
        loop {
            let here = root("part-stops-at");
            copy_tree(&chat.away.root, &here);
            let mut rig = rig(here, chat.door.clone(), deployment_key()).await;
            deletes(&rig);
            let stopped = {
                let mut mover = Wire::new(&rig, entorhinal(), true).await;
                for earlier in done_before {
                    mover.call(earlier, params.clone()).await.unwrap();
                }
                stops::after(&rig.root, Some(stop));
                let answer = mover.call(op, request.clone()).await;
                stops::after(&rig.root, None);
                answer.is_err()
            };
            let at = format!("{op} after {done_before:?}, step {stop}");
            if stopped {
                let moved = rig.fence(session).with_extension("moved").exists();
                assert!(!moved, "{at}");
                assert_eq!(untouched(&rig, session).1, before.1, "{at}");
                if holder(&rig, session).is_some() {
                    assert_eq!(
                        release(&rig, &chat.parts[0]).await,
                        Err("transient"),
                        "{at}"
                    );
                }
                rig = rig.reopen().await;
                deletes(&rig);
                rig.service.reconcile_boot().await.unwrap();
                let mut mover = Wire::new(&rig, entorhinal(), true).await;
                mover
                    .call(op, request.clone())
                    .await
                    .unwrap_or_else(|refusal| panic!("{at}: {refusal}"));
            }
            assert_eq!(untouched(&rig, session).1, before.1, "{at}");
            assert_eq!(rig.stored(session).len(), before.0.len(), "{at}");
            let mut mover = Wire::new(&rig, entorhinal(), true).await;
            if op == "prepare" {
                assert_eq!(holder(&rig, session).as_deref(), Some(FIRST_CUT), "{at}");
                mover.call("export", params.clone()).await.unwrap();
                let sent = chat.door.streams.lock().unwrap()[&stream(session)].clone();
                assert_eq!(last_copy(&sent, &copy), copy, "{at}");
            } else {
                assert_eq!(holder(&rig, session), None, "{at}");
                assert!(!keeps_copy(&rig, FIRST_CUT, session), "{at}");
                // Another cut can have it.
                let other = only(OTHER_CUT, session);
                mover.call("prepare", other).await.unwrap();
            }
            drop(mover);
            remove(rig).await;
            if !stopped {
                break;
            }
            stop += 1;
        }
        assert!(stop >= 3, "{op}: {stop} steps");
    }
}
