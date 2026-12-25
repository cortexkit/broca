//! A cut that would copy only a part of a chat is refused: the copy would lose the messages that
//! are in the chat's other sessions.

use super::*;
use broca_records::move_fence::left::{write_left, Left, LeftSession};
use broca_session_store::codec::hex;
use broca_session_store::head::{EarlierPart, SessionBeginning, SessionStart};
use broca_session_store::session::{PartRef, PartThrough};

const NOT_CARRIED: &str = "sealed_history_not_carried";

/// The part holding a chat's first five messages.
fn earlier_part() -> EarlierPart {
    EarlierPart {
        store: "broca".into(),
        part: PartRef {
            locator: format!("p1.0123456789abcdef.{}", "a".repeat(64)),
            incarnation: "b".repeat(32),
            position: "s1.9".into(),
            first: 1,
            tag_before: 0,
            through: PartThrough {
                ordinal: 5,
                mid: "m5".into(),
                tag_checkpoint: 5,
            },
        },
    }
}

/// Gives the stored session of `session` earlier parts.
async fn continue_a_chat(rig: &Rig, session: &BindIdentity, class: StorageClass) {
    let deployment = rig.registry.store_runtime().unwrap();
    let deployment = deployment.deployment();
    let addr = SessionAddr(broca_core::session_addr(session));
    let live = LocalBackend::new(rig.root.join("empty"));
    let empty = Session::create(&live, addr, triple(session), deployment, false)
        .await
        .unwrap();
    let staged = empty
        .stage_replacement(
            LocalBackend::for_state_root(class.store_root(&rig.root), &rig.root),
            1,
            Some(SessionBeginning {
                start: SessionStart {
                    first_ordinal: 6,
                    tag_before: 5,
                },
                earlier: vec![earlier_part()],
            }),
        )
        .await
        .unwrap();
    staged.close().await.unwrap();
}

/// Marks the stored session of `session` as left.
fn leave(rig: &Rig, session: &BindIdentity, class: StorageClass) {
    let runtime = rig.registry.store_runtime().unwrap();
    let addr = SessionAddr(broca_core::session_addr(session));
    let (stored, _) = LocalBackend::new(class.store_root(&rig.root))
        .read_stored_head(&addr)
        .unwrap()
        .unwrap();
    let (head, _) = broca_session_store::head::open(&stored, runtime.deployment()).unwrap();
    write_left(
        &rig.root,
        &addr.0,
        &Left::new(
            LeftSession {
                project_root: head.triple.project_root.clone(),
                harness: head.triple.harness.clone(),
                session: head.triple.session.clone(),
            },
            "move-one",
            "leave-one",
            1,
            hex(&head.incarnation.0),
            true,
        ),
    )
    .unwrap();
}

fn assert_not_carried(answer: Result<Value, Value>) {
    let refusal = assert_code(answer, "participant_failed");
    assert_eq!(refusal["detail"], json!({"reason": NOT_CARRIED}));
}

/// A chat with parts isn't busy, since only a cut can tell whether it holds them all. A session
/// that was left is, for whoever asks for it as one that goes on.
#[tokio::test]
async fn a_chat_without_its_parts_and_a_session_that_was_left_are_never_prepared() {
    let door = Arc::new(FakeDoor::default());
    let source = rig(
        root("store-sealed-history"),
        door.clone(),
        DeploymentKey::new(7, &[4; 32]),
    )
    .await;
    let mut from = Wire::new(&source, entorhinal(), true).await;
    for (name, class, left) in [
        ("continued", StorageClass::Durable, false),
        ("left", StorageClass::Durable, true),
        ("left-ephemeral", StorageClass::Ephemeral, true),
    ] {
        let session = source.session(name);
        if left {
            store_session_in(&source, &session, true, false, class).await;
            leave(&source, &session, class);
        } else {
            continue_a_chat(&source, &session, class).await;
        }
        let addr = SessionAddr(broca_core::session_addr(&session));
        broca_core::SessionRefIndex::record_session(source.index.as_ref(), &addr.0, &session)
            .unwrap();
        let params = source.params(CUT, std::slice::from_ref(&session));
        let busy = from
            .call("busy", json!({"refs":params["refs"]}))
            .await
            .unwrap();
        if left {
            assert_eq!(busy["refs"][0]["state"], "busy", "{name}: {busy}");
            assert_eq!(
                busy["refs"][0]["reason_code"], NOT_CARRIED,
                "{name}: {busy}"
            );
        } else {
            assert_eq!(busy, json!({"refs": [{"state": "idle"}]}), "{name}");
        }
        // The part under another kind, or another part, is not the one that the chat needs.
        let part = earlier_part().part.locator;
        for others in [
            None,
            Some(json!([])),
            Some(json!([{"ref_kind": "thalamus-sealed-part", "ref": part}])),
            Some(json!([{"ref_kind": "broca-sealed-part", "ref": part.replace('a', "c")}])),
        ] {
            let mut params = params.clone();
            if let Some(others) = others {
                params["others"] = others;
            }
            assert_not_carried(from.call("prepare", params).await);
        }
        assert!(!source.fence(&session).with_extension("moving").exists());
        assert!(!source
            .root
            .join("session-store-moves/streams")
            .join(&addr.0)
            .exists());
    }
    assert!(!broca_module::cut_state::CutStore::new(&source.root)
        .path(CUT)
        .exists());
    assert_eq!(door.calls.load(Ordering::SeqCst), 0);
}

/// The check that every step of a cut passes finds it too, and undoing the cut still works.
#[tokio::test]
async fn a_cut_under_way_stops_at_a_session_that_was_left() {
    let door = Arc::new(FakeDoor::default());
    let source = rig(
        root("store-sealed-history-export"),
        door.clone(),
        DeploymentKey::new(7, &[4; 32]),
    )
    .await;
    let mut from = Wire::new(&source, entorhinal(), true).await;
    let session = source.session("prepared");
    seed(&source, &session, true).await;
    let params = source.params(CUT, std::slice::from_ref(&session));
    from.call("prepare", params.clone()).await.unwrap();
    let class = source
        .registry
        .store_runtime()
        .unwrap()
        .class_of(&session)
        .unwrap()
        .unwrap();
    leave(&source, &session, class);
    assert_not_carried(from.call("export", params.clone()).await);
    from.call("abort", params).await.unwrap();
    assert!(!source.fence(&session).with_extension("moving").exists());
}
