use super::{
    handoff::{check_with_service, pending, preflight, ConfirmationError, Placement, StartBlocked},
    Rig, SESSIONS_FORMAT,
};
use cortexkit_restore::{
    answer::codes,
    call::Call,
    folder::{FolderEntry, Handoff, Restored, RestoredStatus, REFUSED_NAME, RESTORED_NAME},
    run::RestoreRunReply,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::fs;
use std::time::Duration;
use subc_client_rs::SubcConsumer;
use subc_protocol::{Frame, FrameType};

#[path = "../../../tests/common/ungated_daemon.rs"]
#[allow(dead_code)] // The shared stub also exposes controls used by integration tests.
mod ungated_daemon;

#[path = "typed_handoff_checks.rs"]
mod typed;

const RUN: &str = "rr_example";
const ENTRY: &str = "broca/session-store-durable";

fn setup(rig: &Rig) -> (Call, Value, Handoff) {
    let folder = rig.entry.parent().unwrap();
    let undo = rig.base.join("undo");
    fs::create_dir(&undo).unwrap();
    let call = Call::parse([folder.to_str().unwrap(), "--check", "--run", RUN, "--json"]).unwrap();
    let mut entry = FolderEntry::new(ENTRY, "portable-chats");
    entry.to = Some("session-store-durable".into());
    entry.to_is = Some("folder".into());
    entry.formats.insert("sessions".into(), SESSIONS_FORMAT);
    fs::write(rig.entry.join("sample"), b"chat").unwrap();
    let line = format!("{:x}  sample\n", Sha256::digest(b"chat"));
    entry.digest = Some(format!("{:x}", Sha256::digest(line.as_bytes())));
    let handoff = Handoff::new("broca", vec![entry])
        .with_restore_run(RUN)
        .with_run("a".repeat(32))
        .with_undo(undo.to_str().unwrap());
    let plan = json!({
        "schema":"cortexkit.restore-plan/v1", "this_computer":false,
        "here":{"machine_id":"new-computer"}, "joined":true,
        "backup":{"account_id":"owner", "device":"other", "manifest_id":"a-different-id",
                  "commit_hash":"b".repeat(64), "made_at_ms":100},
        "modules":[{"module":"broca", "version":env!("CARGO_PKG_VERSION"),
                    "how":"command", "entries":[ENTRY]}], "space":[]
    });
    let mut response = json!({
        "op":"restore.run", "state":"running", "run":RUN, "confirmed_at_ms":200,
        "plan":plan, "step":{"module":"broca", "phase":"check", "folder":folder,"undo":undo,
          "storage":{"module_id":"broca", "storage_namespace":"default", "isolation":{"kind":"module"},
                     "backend":{"backend":"sqlite", "path":rig.state.join("store.db")}}}
    });
    bind_plan(&mut response);
    bind_folder(rig, &handoff, &mut response);
    (call, response, handoff)
}

fn bind_plan(reply: &mut Value) {
    let raw = serde_jcs::to_vec(&reply["plan"]).unwrap();
    reply["plan_sha256"] = json!(format!("{:x}", Sha256::digest(raw)));
}

fn bind_folder(rig: &Rig, handoff: &Handoff, reply: &mut Value) {
    let folder = rig.entry.parent().unwrap();
    handoff.write(folder).unwrap();
    let bytes = fs::read(folder.join("restore.json")).unwrap();
    reply["step"]["document_sha256"] = json!(format!("{:x}", Sha256::digest(bytes)));
}

fn answer(reply: &Value) -> RestoreRunReply {
    RestoreRunReply::decode(&serde_json::to_vec(reply).unwrap()).unwrap()
}

#[test]
fn restore_source_must_agree_at_check_place_and_first_start() {
    let origin = Some("origin");
    let here = Some("new-computer");
    let unreadable = Err(codes::FOLDER_UNREADABLE);
    for (plan_id, folder_id, plan_here, folder_here, expected) in [
        (None, None, false, false, Ok(())),
        (origin, origin, false, false, Ok(())),
        (None, origin, false, false, unreadable),
        (origin, None, false, false, unreadable),
        (origin, Some("other"), false, false, unreadable),
        (Some(""), Some(""), false, false, unreadable),
        (None, here, true, true, Ok(())),
        (here, here, true, true, Ok(())),
        (None, None, true, true, Ok(())),
        (origin, here, true, true, Ok(())),
        (here, here, true, false, unreadable),
        (here, here, false, true, unreadable),
    ] {
        let rig = Rig::new();
        let (check, mut reply, mut handoff) = setup(&rig);
        if let Some(id) = plan_id {
            reply["plan"]["lost"] = json!({"machine_id":id});
        }
        handoff.computer = Some(cortexkit_restore::folder::Computer {
            name: Some("A display name is not an identity".into()),
            machine_id: folder_id.map(str::to_owned),
            ..Default::default()
        });
        handoff.this_computer = folder_here;
        reply["plan"]["this_computer"] = json!(plan_here);
        // Both documents have the exact digests the service confirmed, even when they
        // disagree about the source. Neither digest alone catches that disagreement.
        bind_plan(&mut reply);
        bind_folder(&rig, &handoff, &mut reply);
        let folder = rig.entry.parent().unwrap();
        let place = Call::parse([folder.to_str().unwrap(), "--run", RUN, "--json"]).unwrap();
        let preview = preflight(&check, &answer(&reply)).map(|_| ());
        reply["step"]["phase"] = json!("place");
        let placement = preflight(&place, &answer(&reply)).map(|_| ());

        // Simulate a placement saved without checking the source. Startup must
        // verify the saved document even when the input folder is gone.
        let original = fs::read(folder.join("restore.json")).unwrap();
        let evidence = Placement {
            run: RUN.into(),
            destination: rig.state.clone(),
            plan_sha256: reply["plan_sha256"].as_str().unwrap().into(),
            document_sha256: reply["step"]["document_sha256"].as_str().unwrap().into(),
        };
        fs::remove_dir_all(folder).unwrap();
        let lock = crate::state_root_lock::acquire(&rig.state).unwrap();
        Restored::write(&rig.state, &handoff, 300).unwrap();
        let storage = reply["step"]["storage"].take();
        reply["step"] = json!({"module":"broca", "phase":"start", "storage":storage});
        let start = evidence
            .confirm_start(&lock, &original, &answer(&reply))
            .map(|_| ());
        assert_eq!(
            [preview, placement, start],
            [expected; 3],
            "plan: {plan_id:?} ({plan_here}), folder: {folder_id:?} ({folder_here})"
        );
    }
}

#[tokio::test]
async fn the_stopped_command_asks_again_before_placing_the_same_backup() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    let rig = Rig::new();
    let (check, reply, _) = setup(&rig);
    let file = rig.base.join("connection.json");
    let calls = Arc::new(AtomicUsize::new(0));
    let daemon = ungated_daemon::spawn_with_requests(&file, {
        let calls = calls.clone();
        move |channel, body| {
            let mut answer = reply.clone();
            let index = calls.fetch_add(1, Ordering::SeqCst);
            async move {
                assert_eq!(channel, 0);
                assert_eq!(
                    serde_json::from_slice::<Value>(&body).unwrap(),
                    json!({"op":"restore.run", "run":RUN})
                );
                if index == 1 {
                    answer["state"] = json!("stopped");
                    answer["step"]["phase"] = json!("place");
                }
                (FrameType::Response, serde_json::to_vec(&answer).unwrap())
            }
        }
    })
    .await;
    let service = SubcConsumer::connect(&file, Default::default())
        .await
        .unwrap();
    let timeout = broca_test_support::EVENT_HANG_GUARD;
    let checked = check_with_service(&check, &service, timeout).await.unwrap();
    assert_eq!(checked.source, rig.entry);
    drop(checked);
    let folder = rig.entry.parent().unwrap().to_str().unwrap();
    let place = Call::parse([folder, "--run", RUN, "--json"]).unwrap();
    assert_eq!(
        check_with_service(&place, &service, timeout)
            .await
            .unwrap_err(),
        ConfirmationError::Refused(codes::RUN_UNKNOWN)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    service.close().await;
    daemon.abort();
}

#[tokio::test]
async fn an_older_service_cannot_authorize_reading_the_folder() {
    let rig = Rig::new();
    let (call, _, _) = setup(&rig);
    fs::remove_dir_all(rig.entry.parent().unwrap()).unwrap();
    let file = rig.base.join("connection.json");
    let daemon = ungated_daemon::spawn(&file).await;
    let service = SubcConsumer::connect(&file, Default::default())
        .await
        .unwrap();
    let error = check_with_service(&call, &service, broca_test_support::EVENT_HANG_GUARD)
        .await
        .unwrap_err();
    assert_eq!(error, ConfirmationError::Refused(codes::RUN_UNKNOWN));
    assert!(!rig.state.exists());
    service.close().await;
    daemon.abort();
}

#[tokio::test]
async fn the_registered_runner_checks_the_same_run_before_readiness() {
    use crate::{module_connection::ModuleConnection, settings::gate::Gate};
    use subc_transport::{read_frame, write_frame};
    let rig = Rig::new();
    let (_, mut reply, handoff) = setup(&rig);
    let folder = rig.entry.parent().unwrap();
    let call = Call::parse([folder.to_str().unwrap(), "--run", RUN, "--json"]).unwrap();
    reply["step"]["phase"] = json!("place");
    let evidence = preflight(&call, &answer(&reply))
        .unwrap()
        .placement
        .unwrap();
    let original = fs::read(folder.join("restore.json")).unwrap();
    let lock = crate::state_root_lock::acquire(&rig.state).unwrap();
    Restored::write(&rig.state, &handoff, 300).unwrap();
    let storage = reply["step"]["storage"].take();
    reply["step"] = json!({"module":"broca", "phase":"start", "storage":storage});
    let (module, mut daemon) = tokio::io::duplex(8192);
    let connection = ModuleConnection::new(
        Box::new(module),
        Gate::ungated(subc_protocol::PROTOCOL_VERSION),
    );
    let service = async move {
        for state in ["stopped", "running"] {
            let request = read_frame(&mut daemon).await.unwrap().unwrap();
            assert_eq!(request.header.channel, 0);
            assert_eq!(
                serde_json::from_slice::<Value>(&request.body).unwrap(),
                json!({"op":"restore.run", "run":RUN})
            );
            reply["state"] = json!(state);
            let frame = Frame::build(
                FrameType::Response,
                request.header.flags,
                0,
                0,
                request.header.corr,
                serde_json::to_vec(&reply).unwrap(),
            )
            .unwrap();
            write_frame(&mut daemon, &frame).await.unwrap();
        }
        // Keep the connection open until the startup reader has taken the second answer.
        daemon
    };
    let startup = async {
        let check = |timeout| evidence.check_at_start(&connection, &lock, &original, timeout);
        assert_eq!(
            check(broca_test_support::EVENT_HANG_GUARD)
                .await
                .unwrap_err(),
            ConfirmationError::Refused(codes::RUN_UNKNOWN)
        );
        let marker = check(broca_test_support::EVENT_HANG_GUARD).await.unwrap();
        assert_eq!(marker.handoff.restore_run.as_deref(), Some(RUN));
        assert_eq!(
            check(Duration::from_millis(10)).await.unwrap_err(),
            ConfirmationError::NoAnswer
        );
        assert_eq!(
            Restored::status(&rig.state).unwrap(),
            RestoredStatus::Pending { progress: None }
        );
    };
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        tokio::join!(startup, service)
    })
    .await
    .unwrap();
}

#[test]
fn a_pending_restore_is_not_an_ordinary_start_or_an_accepted_restore() {
    let rig = Rig::new();
    let (_, _, handoff) = setup(&rig);
    let lock = crate::state_root_lock::acquire(&rig.state).unwrap();
    assert!(pending(&lock).unwrap().is_none());
    Restored::write(&rig.state, &handoff, 300).unwrap();
    let path = rig.state.join(RESTORED_NAME);
    let bytes = fs::read(&path).unwrap();
    for _ in 0..2 {
        let marker = pending(&lock).unwrap().unwrap();
        assert_eq!(marker.handoff.restore_run.as_deref(), Some(RUN));
        assert_eq!(marker.handoff.entries, handoff.entries);
        assert_eq!(fs::read(&path).unwrap(), bytes);
        assert_eq!(
            Restored::status(&rig.state).unwrap(),
            RestoredStatus::Pending { progress: None }
        );
    }
}

#[test]
fn a_refusal_survives_another_start_even_if_the_handoff_changes() {
    for other in [false, true] {
        let rig = Rig::new();
        let (_, _, handoff) = setup(&rig);
        let lock = crate::state_root_lock::acquire(&rig.state).unwrap();
        let path = rig.state.join(RESTORED_NAME);
        let code = if other {
            let mut foreign = handoff.clone();
            foreign.module = "somewhere_else".into();
            Restored::write(&rig.state, &foreign, 300).unwrap();
            codes::OTHER_MODULE
        } else {
            fs::write(&path, b"{").unwrap();
            codes::FOLDER_UNREADABLE
        };
        let before = fs::read(&path).unwrap();
        assert_eq!(pending(&lock).unwrap_err(), StartBlocked::Refused(code));
        assert_eq!(fs::read(&path).unwrap(), before);
        assert_eq!(
            Restored::status(&rig.state).unwrap(),
            RestoredStatus::Refused { code: code.into() }
        );
        let refused = rig.state.join(REFUSED_NAME);
        let saved = fs::read(&refused).unwrap();
        fs::remove_file(&path).unwrap();
        assert_eq!(pending(&lock).unwrap_err(), StartBlocked::AlreadyRefused);
        Restored::write(&rig.state, &handoff, 400).unwrap();
        assert_eq!(pending(&lock).unwrap_err(), StartBlocked::AlreadyRefused);
        assert_eq!(fs::read(&refused).unwrap(), saved);
        fs::write(&refused, b"bad refusal").unwrap();
        assert_eq!(pending(&lock).unwrap_err(), StartBlocked::AlreadyRefused);
        assert_eq!(fs::read(&refused).unwrap(), b"bad refusal");
    }
}

#[test]
fn the_current_step_names_the_store_and_the_checked_folder() {
    let rig = Rig::new();
    let (call, mut reply, _) = setup(&rig);
    let checked = preflight(&call, &answer(&reply)).unwrap();
    assert!(checked.placement.is_none());
    assert_eq!(checked.source, rig.entry);
    assert_eq!(checked.format, Some(SESSIONS_FORMAT));
    assert!(checked.checked.addresses.is_empty());
    assert!(rig.state.is_dir());
    assert!(!rig.state.join("store.db").exists());
    assert_eq!(
        preflight(&call, &answer(&reply)).unwrap_err(),
        codes::IN_USE
    );
    drop(checked);

    let folder = rig.entry.parent().unwrap().to_str().unwrap();
    let place = Call::parse([folder, "--run", RUN, "--json"]).unwrap();
    assert_eq!(
        preflight(&place, &answer(&reply)).unwrap_err(),
        codes::RUN_UNKNOWN
    );
    reply["step"]["phase"] = json!("place");
    assert!(preflight(&place, &answer(&reply)).is_ok());
    assert!(Call::parse([folder, "--replace", "--run", RUN]).is_err());
    let manual = Call::parse([folder, "--replace"]).unwrap();
    assert_eq!(
        preflight(&manual, &answer(&reply)).unwrap_err(),
        codes::RUN_UNKNOWN
    );
    fs::write(rig.entry.join("sample"), b"changed").unwrap();
    assert_eq!(
        preflight(&place, &answer(&reply)).unwrap_err(),
        codes::FOLDER_UNREADABLE
    );
}

#[test]
fn first_start_requires_the_placed_document_and_a_live_matching_service_step() {
    let rig = Rig::new();
    let (_, mut reply, mut handoff) = setup(&rig);
    let folder = rig.entry.parent().unwrap();
    let place = Call::parse([folder.to_str().unwrap(), "--run", RUN, "--json"]).unwrap();
    handoff.extra.insert("future".into(), json!({"value": 4}));
    let original = serde_json::to_vec_pretty(&handoff).unwrap();
    fs::write(folder.join("restore.json"), &original).unwrap();
    reply["step"]["phase"] = json!("place");
    reply["step"]["document_sha256"] = json!(format!("{:x}", Sha256::digest(&original)));
    let evidence = preflight(&place, &answer(&reply))
        .unwrap()
        .placement
        .unwrap();
    let saved = serde_json::to_vec(&evidence).unwrap();
    let evidence: Placement = serde_json::from_slice(&saved).unwrap();
    // The prepared folder is not an input at start. The local marker is written from
    // the decoded handoff, not by copying the original JSON formatting.
    fs::remove_dir_all(folder).unwrap();
    let lock = crate::state_root_lock::acquire(&rig.state).unwrap();
    Restored::write(&rig.state, &handoff, 300).unwrap();
    let check = |reply: &Value, bytes: &[u8]| {
        evidence
            .confirm_start(&lock, bytes, &answer(reply))
            .map(|_| ())
    };
    assert_eq!(check(&reply, &original), Err(codes::RUN_UNKNOWN));
    let storage = reply["step"]["storage"].take();
    reply["step"] = json!({"module":"broca", "phase":"start", "storage":storage});
    assert_eq!(check(&reply, &original), Ok(()));
    // Both the service and the lock now point to a different root. The plan
    // digest alone cannot distinguish the copied marker from the original.
    let elsewhere = rig.base.join("elsewhere");
    let other_lock = crate::state_root_lock::acquire(&elsewhere).unwrap();
    Restored::write(&elsewhere, &handoff, 300).unwrap();
    let mut moved = reply.clone();
    moved["step"]["storage"]["backend"]["path"] = json!(elsewhere.join("store.db"));
    assert_eq!(
        evidence
            .confirm_start(&other_lock, &original, &answer(&moved))
            .unwrap_err(),
        codes::NO_DESTINATION,
    );
    assert_eq!(
        check(&reply, &serde_json::to_vec(&handoff).unwrap()),
        Err(codes::PLAN_CHANGED)
    );
    for (field, value, code) in [
        ("/step/module", json!("other"), codes::RUN_UNKNOWN),
        ("/state", json!("stopped"), codes::RUN_UNKNOWN),
        ("/run", json!("rr_other"), codes::RUN_UNKNOWN),
        (
            "/step/storage/backend/path",
            json!(rig.base.join("elsewhere/store.db")),
            codes::NO_DESTINATION,
        ),
        (
            "/plan/backup/manifest_id",
            json!("different-backup"),
            codes::PLAN_CHANGED,
        ),
    ] {
        let mut other = reply.clone();
        *other.pointer_mut(field).unwrap() = value;
        bind_plan(&mut other);
        assert_eq!(check(&other, &original), Err(code), "{field}");
    }
    fs::remove_file(rig.state.join(RESTORED_NAME)).unwrap();
    assert_eq!(check(&reply, &original), Err(codes::PLAN_CHANGED));
    handoff.extra.remove("future");
    Restored::write(&rig.state, &handoff, 301).unwrap();
    assert_eq!(check(&reply, &original), Err(codes::PLAN_CHANGED));
    Restored::refuse_in(&rig.state, codes::UPDATE_REQUIRED).unwrap();
    assert_eq!(check(&reply, &original), Err(codes::HERE_UNREADABLE));
    assert_eq!(
        Restored::status(&rig.state).unwrap(),
        RestoredStatus::Refused {
            code: codes::UPDATE_REQUIRED.into()
        }
    );
}

#[test]
fn another_run_step_plan_or_destination_cannot_create_a_store() {
    let rig = Rig::new();
    let (call, reply, _) = setup(&rig);
    for (field, value, code) in [
        ("/state", json!("stopped"), codes::RUN_UNKNOWN),
        ("/run", json!("rr_other"), codes::RUN_UNKNOWN),
        ("/step/module", json!("other"), codes::RUN_UNKNOWN),
        ("/step/folder", json!(rig.base), codes::RUN_UNKNOWN),
        ("/step/undo", json!(rig.state), codes::NO_DESTINATION),
        (
            "/step/undo",
            json!(rig.base.join("other-undo")),
            codes::PLAN_CHANGED,
        ),
        (
            "/step/storage/module_id",
            json!("other"),
            codes::NO_DESTINATION,
        ),
        (
            "/step/storage/backend/path",
            json!("store.db"),
            codes::NO_DESTINATION,
        ),
        (
            "/step/storage/backend/path",
            json!(rig.entry.join("store.db")),
            codes::NO_DESTINATION,
        ),
        (
            "/step/document_sha256",
            json!("a".repeat(64)),
            codes::PLAN_CHANGED,
        ),
        ("/plan_sha256", json!("a".repeat(64)), codes::RUN_UNKNOWN),
        ("/plan/modules/0/how", json!("copy"), codes::PLAN_CHANGED),
        (
            "/plan/modules/0/entries",
            json!(["broca/session-store"]),
            codes::PLAN_CHANGED,
        ),
        ("/plan/modules", json!([]), codes::PLAN_CHANGED),
        (
            "/plan/modules",
            json!([reply["plan"]["modules"][0], reply["plan"]["modules"][0]]),
            codes::PLAN_CHANGED,
        ),
    ] {
        let mut changed = reply.clone();
        *changed.pointer_mut(field).unwrap() = value;
        if field.starts_with("/plan/") {
            bind_plan(&mut changed);
        }
        assert_eq!(
            preflight(&call, &answer(&changed)).unwrap_err(),
            code,
            "{field}"
        );
        assert!(!rig.state.exists());
    }
}

#[test]
fn a_confirmed_document_still_needs_the_portable_entry_and_its_digest() {
    let rig = Rig::new();
    let (call, mut reply, original) = setup(&rig);
    for (case, expected) in [
        ("other-run", codes::PLAN_CHANGED),
        ("other-id", codes::PLAN_CHANGED),
        ("missing-digest", codes::FOLDER_UNREADABLE),
        ("file", codes::NO_DESTINATION),
        ("other-folder", codes::NO_DESTINATION),
        ("newer", codes::UPDATE_REQUIRED),
    ] {
        let mut document = original.clone();
        let entry = &mut document.entries[0];
        match case {
            "other-run" => document.restore_run = Some("rr_other".into()),
            "other-id" => entry.id = "broca/leases".into(),
            "missing-digest" => entry.digest = None,
            "file" => entry.to_is = Some("file".into()),
            "other-folder" => entry.to = Some("leases".into()),
            "newer" => *entry.formats.get_mut("sessions").unwrap() += 1,
            _ => unreachable!(),
        }
        bind_folder(&rig, &document, &mut reply);
        assert_eq!(
            preflight(&call, &answer(&reply)).unwrap_err(),
            expected,
            "{case}"
        );
        assert!(!rig.state.exists());
    }
}
