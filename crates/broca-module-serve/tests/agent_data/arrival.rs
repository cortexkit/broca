//! A chat that comes to a computer for the first time, where its project lies in another folder
//! than on the computer it was created on. Its address is made from the folder there, and nothing
//! that happens here before it is in place may give it a second one.
use super::*;
use broca_store::session_address::{InventoryUnavailable, SessionAddressError};
use std::path::Path;

/// The folder of the project on the receiving computer.
const HERE: &str = "/this/computer/project";

/// A chat that lives in `source`, whose computer has the project in another folder. That folder
/// exists, because a send checks it before a test could see what a move does to the send.
async fn chat(source: &Rig, name: &str) -> BindIdentity {
    let project = root("arrival-other-project");
    std::fs::create_dir_all(&project).unwrap();
    let session = BindIdentity::new(project, "broca", name);
    source.seed(&session, true).await;
    session
}

/// Sends `session` from `source` in the cut `cut`, as far as the door, and unfreezes it there. The
/// cut's params are returned.
async fn send_cut(source: &Rig, session: &BindIdentity, cut: &str) -> Value {
    let params = source.params(cut, std::slice::from_ref(session));
    let mut from = Wire::new(source, entorhinal(), true).await;
    from.call("prepare", params.clone()).await.unwrap();
    from.call("export", params.clone()).await.unwrap();
    source.door.seal(cut);
    from.call("abort", params.clone()).await.unwrap();
    params
}

/// The address that a bind of `session`'s name gets on `rig`, whose scope works in [`HERE`].
async fn bound(rig: &Rig, session: &BindIdentity) -> Result<BindIdentity, SessionAddressError> {
    let claim = BindIdentity::new("", &session.harness, &session.session);
    rig.registry
        .resolve_session_address(&claim, Some(Path::new(HERE)), None)
        .await
}

async fn said(rig: &Rig, session: &BindIdentity) -> Value {
    let mut reader = Wire::new(rig, Value::Null, false).await;
    reader.bind_session(session).await;
    reader.management("session.read", json!({})).await.unwrap()["messages"].clone()
}

/// The coordinator opens a route to a chat whose import waits for its activation. It finds the
/// chat's own address, can't write to it yet, and finds the chat there afterwards.
#[tokio::test]
async fn a_chat_that_waits_for_its_activation_is_bound_to_its_own_address() {
    let door = Arc::new(FakeDoor::default());
    let source = Rig::new("arrival-source", door.clone()).await;
    let receiver = Rig::new("arrival-receiver", door).await;
    let session = chat(&source, "arrives").await;
    let params = send_cut(&source, &session, CUT).await;
    let mut to = Wire::new(&receiver, entorhinal(), true).await;
    to.call("import", params.clone()).await.unwrap();

    assert_eq!(bound(&receiver, &session).await, Ok(session.clone()));
    let mut client = Wire::new(&receiver, Value::Null, false).await;
    client.bind_session(&session).await;
    let send = json!({"prompt": "hi", "model": {"provider": "stub", "model": "m"}});
    let refused = client.management("session.send", send).await.unwrap_err();
    assert_eq!(refused["code"], "session_moving", "{refused}");
    assert_eq!(refused["detail"]["cutId"], CUT, "{refused}");
    // The mover hears of the chat what it heard before the import: it isn't here.
    let refs = json!({"refs": params["refs"]});
    assert_code(to.call("busy", refs).await, "unknown_ref");

    to.call("activate", params).await.unwrap();
    assert_eq!(bound(&receiver, &session).await, Ok(session.clone()));
    receiver.registry.check_move(&session, true).unwrap();
    assert_eq!(
        said(&receiver, &session).await,
        said(&source, &session).await
    );
}

/// A move that is called off leaves nothing behind that a chat which begins here under the same
/// name would run into. The chat can still come later, although an address was reserved here in the
/// meantime.
#[tokio::test]
async fn a_first_arrival_that_is_called_off_leaves_no_address() {
    let door = Arc::new(FakeDoor::default());
    let source = Rig::new("arrival-aborted-source", door.clone()).await;
    let receiver = Rig::new("arrival-aborted-receiver", door).await;
    let session = chat(&source, "called-off").await;
    let params = send_cut(&source, &session, CUT).await;
    let mut to = Wire::new(&receiver, entorhinal(), true).await;
    to.call("import", params.clone()).await.unwrap();
    to.call("abort", params).await.unwrap();

    let here = BindIdentity::new(HERE, &session.harness, &session.session);
    assert_eq!(bound(&receiver, &session).await, Ok(here.clone()));
    for name in [&here, &session] {
        receiver.registry.check_move(name, true).unwrap();
        assert!(receiver.stored(name).is_empty());
    }
    drop(to);
    let receiver = receiver.reopen().await;
    let reference = contract::session_ref(&session.harness, HERE, &session.session);
    let known = receiver
        .index
        .session_refs([reference.as_str()].into_iter())
        .unwrap();
    assert!(known.complete);
    assert_eq!(known.sessions[&reference].1, here);

    let params = send_cut(&source, &session, BACK).await;
    let mut to = Wire::new(&receiver, entorhinal(), true).await;
    assert_eq!(
        to.call("diverged", params.clone()).await.unwrap()["refs"][0]["state"],
        "at_cut"
    );
    to.call("import", params.clone()).await.unwrap();
    assert_eq!(
        bound(&receiver, &session).await,
        Err(SessionAddressError::Unavailable(
            InventoryUnavailable::SessionMoving
        ))
    );
    to.call("activate", params).await.unwrap();
    assert_eq!(bound(&receiver, &session).await, Ok(session.clone()));
}

/// An import can wait without an address, when an older version made it before an update: the
/// coordinator's route waits instead of reserving this computer's folder. The client retries the
/// refusal by its code.
#[tokio::test]
async fn a_bind_waits_for_a_chat_whose_import_left_no_address() {
    let door = Arc::new(FakeDoor::default());
    let source = Rig::new("arrival-older-source", door.clone()).await;
    let receiver = Rig::new("arrival-older-receiver", door).await;
    let session = chat(&source, "older-import").await;
    let params = send_cut(&source, &session, CUT).await;
    let mut to = Wire::new(&receiver, entorhinal(), true).await;
    to.call("import", params.clone()).await.unwrap();
    rusqlite::Connection::open(receiver.root.join("run-index.db"))
        .unwrap()
        .execute_batch("DELETE FROM agent_data_session_ref; DELETE FROM agent_data_session_ref_v2;")
        .unwrap();

    let mut client = Wire::new(&receiver, Value::Null, false).await;
    client
        .send(
            0,
            0,
            98,
            FrameType::Request,
            json!({"op": "route.bind", "route_channel": 8, "epoch": 1,
                "target": {"kind": "management_surface", "module_id": "broca"},
                "identity": session, "principal": null}),
        )
        .await;
    let frame = client.next().await;
    assert_eq!(frame.header.ty, FrameType::Error);
    let refused: Value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(refused["code"], "session_address_unavailable", "{refused}");
    assert_eq!(
        refused["detail"],
        json!({"class": "transient", "reason": "session_moving"}),
        "{refused}"
    );
    to.call("activate", params).await.unwrap();
    assert_eq!(bound(&receiver, &session).await, Ok(session.clone()));
}

/// A computer on which a chat already got a second address opens it again by itself, for a route
/// and for the next move.
#[tokio::test]
async fn a_chat_that_already_has_a_second_address_opens_and_moves_again() {
    for by_move in [false, true] {
        let tag = format!("arrival-healed-{by_move}");
        let rig = Rig::new(&tag, Arc::new(FakeDoor::default())).await;
        let session = chat(&rig, "two-addresses").await;
        let empty = BindIdentity::new(HERE, &session.harness, &session.session);
        broca_core::SessionRefIndex::record_session(
            rig.index.as_ref(),
            &broca_core::session_addr(&empty),
            &empty,
        )
        .unwrap();
        if by_move {
            let params = rig.params(CUT, std::slice::from_ref(&session));
            let mut from = Wire::new(&rig, entorhinal(), true).await;
            from.call("prepare", params.clone()).await.unwrap();
            from.call("abort", params).await.unwrap();
        }
        assert_eq!(bound(&rig, &session).await, Ok(session.clone()));
        assert!(!said(&rig, &session).await.as_array().unwrap().is_empty());
    }
}
