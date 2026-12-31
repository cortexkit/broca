//! Repeating a freeze and an abort, and who may ask.

use super::*;

async fn frozen_for(module: &Module) -> Option<String> {
    let session = module.load().await;
    let freeze = session.operations.harness_freeze.as_ref();
    freeze.map(|freeze| freeze.move_id().to_owned())
}

fn abort(name: &str, key: &str) -> MoveRequest {
    MoveRequest::Abort(AbortRequest {
        move_id: format!("move-{name}"),
        request_key: key.into(),
    })
}

/// While no new view arrives, the same move is answered the same under any key. Another move is refused, and a restart
/// changes neither.
#[tokio::test]
async fn one_move_holds_the_chat_before_and_after_a_restart() {
    let (module, view) = two_turns().await;
    let chat = Serving::open(&module, Vec::new()).await;
    accept_view(&chat.commands, &view).await;
    let answer = freeze(&chat.commands, sealed("one", None)).await;
    drop(chat.close().await);
    for restarted in [false, true] {
        let chat = Serving::open(&module, Vec::new()).await;
        assert_eq!(freeze(&chat.commands, sealed("one", None)).await, answer);
        let mut other_key = sealed("one", None);
        other_key.request_key = "again".into();
        assert_eq!(try_freeze(&chat.commands, other_key).await.unwrap(), answer);

        let other_move = try_freeze(&chat.commands, sealed("two", None)).await;
        assert_eq!(other_move, Err(MoveRefusal::Conflict));
        let mut same_key = sealed("two", None);
        same_key.request_key = "freeze-one".into();
        let reused = try_freeze(&chat.commands, same_key).await;
        assert_eq!(reused, Err(MoveRefusal::KeyReused));

        // Nothing of the other move exists here, so there is nothing to abort.
        try_abort(&chat.commands, "two").await.unwrap();
        let reused = ask_as(&chat.commands, coordinator(), abort("one", "freeze-one")).await;
        assert_eq!(reused, Err(MoveRefusal::KeyReused));
        drop(chat.close().await);
        assert_eq!(
            frozen_for(&module).await.as_deref(),
            Some("move-one"),
            "{restarted}"
        );
    }
    let records = all_records(&module).await;
    assert_eq!(
        count(&records, |record| matches!(
            record,
            Record::HarnessFrozen(_)
        )),
        1
    );
}

/// An abort is answered the same however often it comes. A freeze request that arrives late, after
/// its move was aborted, doesn't freeze the chat again: nobody would lift that freeze.
#[tokio::test]
async fn a_late_freeze_of_an_aborted_move_is_refused() {
    let (module, _) = two_turns().await;
    let chat = Serving::open(&module, Vec::new()).await;
    freeze(&chat.commands, plain("one")).await;
    try_abort(&chat.commands, "one").await.unwrap();
    try_abort(&chat.commands, "one").await.unwrap();
    drop(chat.close().await);
    for _ in 0..2 {
        let chat = Serving::open(&module, Vec::new()).await;
        try_abort(&chat.commands, "one").await.unwrap();
        for key in ["freeze-one", "abort-one"] {
            let mut late = plain("one");
            late.request_key = key.into();
            assert_eq!(
                try_freeze(&chat.commands, late).await,
                Err(MoveRefusal::KeyReused)
            );
        }
        drop(chat.close().await);
        assert_eq!(frozen_for(&module).await, None);
    }
    let chat = Serving::open(&module, Vec::new()).await;
    freeze(&chat.commands, plain("two")).await;
    drop(chat.close().await);
    assert_eq!(frozen_for(&module).await.as_deref(), Some("move-two"));
    let records = all_records(&module).await;
    assert_eq!(
        count(&records, |record| matches!(
            record,
            Record::HarnessThawed(_)
        )),
        1
    );
}

/// Only the module that owns the chat may ask. Another caller hears nothing about the chat: not
/// even whether its request was well formed.
#[tokio::test]
async fn only_the_owner_moves_a_chat() {
    let (module, _) = two_turns().await;
    let chat = Serving::open(&module, Vec::new()).await;
    let strangers = [
        None,
        Some(broca_protocol::BindPrincipal::Reserved {
            module_id: "z-compactor".into(),
        }),
    ];
    for principal in strangers {
        let caller = MoveCaller {
            principal,
            scope: broca_protocol::SendScope::Unstamped,
        };
        for request in [
            MoveRequest::Freeze(plain("one")),
            MoveRequest::Freeze(FreezeRequest::new("", "")),
            abort("one", "abort-one"),
        ] {
            let refused = ask_as(&chat.commands, caller.clone(), request).await;
            assert_eq!(refused, Err(MoveRefusal::NotPermitted));
        }
    }
    drop(chat.close().await);
    assert_eq!(frozen_for(&module).await, None);
}

#[tokio::test]
async fn names_have_the_contracts_lengths() {
    let (module, _) = two_turns().await;
    let chat = Serving::open(&module, Vec::new()).await;
    for (move_id, key, field) in [
        ("", "k", "move_id"),
        (&"é".repeat(129) as &str, "k", "move_id"),
        ("m", "", "request_key"),
        ("m", &"é".repeat(257), "request_key"),
    ] {
        let refused = try_freeze(&chat.commands, FreezeRequest::new(move_id, key)).await;
        assert_eq!(refused, Err(MoveRefusal::InvalidParams { field }));
    }
    let longest = FreezeRequest::new("é".repeat(128), "é".repeat(256));
    assert!(freeze(&chat.commands, longest).await.idle);
    drop(chat.close().await);
}

/// Leaves the mark of a move to another computer, which keeps every actor of the chat closed.
pub(super) fn held_by_another_move(module: &Module) -> std::path::PathBuf {
    let fence = module
        .dir
        .join("session-store-moves/fences")
        .join(broca_core::session_addr(&module.key))
        .with_extension("moving");
    std::fs::create_dir_all(fence.parent().unwrap()).unwrap();
    let held = serde_json::json!({"cutId": "cut-1", "endOffset": 0, "lineage_id": "lineage"});
    std::fs::write(&fence, serde_json::to_vec(&held).unwrap()).unwrap();
    fence
}

/// Nobody can lift the freeze of a chat that a move to another computer holds. The coordinator
/// hears so: told that the move is aborted, it would leave the chat frozen for good.
#[tokio::test]
async fn an_abort_never_claims_to_have_lifted_a_freeze_it_cant_reach() {
    let (module, _) = two_turns().await;
    let chat = Serving::open(&module, Vec::new()).await;
    freeze(&chat.commands, plain("one")).await;
    drop(chat.close().await);

    let fence = held_by_another_move(&module);
    let lift = || {
        let request = abort("one", "abort-one");
        module
            .registry
            .route_harness_move(&module.key, coordinator(), request)
    };
    assert_eq!(lift().await, Err(MoveRefusal::Conflict));
    std::fs::remove_file(&fence).unwrap();
    assert_eq!(frozen_for(&module).await.as_deref(), Some("move-one"));
    assert_eq!(lift().await, Ok(MoveAnswer::Aborted));
}

/// A move to another computer and a move to another harness exclude each other. A frozen chat is
/// busy for the first, and the second is refused while the first holds the chat. The refusal is
/// the owner's: another caller learns nothing.
#[tokio::test]
async fn a_move_to_another_computer_excludes_a_freeze() {
    let (module, _) = two_turns().await;
    let chat = Serving::open(&module, Vec::new()).await;
    freeze(&chat.commands, plain("one")).await;
    let (reply, answer) = oneshot::channel();
    let lock = LineageCmd::CutLock {
        reply,
        mode: crate::registry::CutLockMode::Mutate,
    };
    assert!(chat.commands.send(lock).await.is_ok());
    let busy = guarded(answer).await.unwrap().busy;
    assert_eq!(
        busy.as_deref(),
        Some(crate::move_files::store::HARNESS_FREEZE_BUSY)
    );
    try_abort(&chat.commands, "one").await.unwrap();
    drop(chat.close().await);

    let fence = held_by_another_move(&module);
    let ask = |caller, request| {
        module
            .registry
            .route_harness_move(&module.key, caller, request)
    };
    let freeze_two = || MoveRequest::Freeze(plain("two"));
    assert_eq!(
        ask(coordinator(), freeze_two()).await,
        Err(MoveRefusal::Conflict)
    );
    let nothing_to_lift = ask(coordinator(), abort("two", "abort-two")).await;
    assert_eq!(nothing_to_lift, Ok(MoveAnswer::Aborted));
    let stranger = MoveCaller {
        principal: None,
        scope: broca_protocol::SendScope::Unstamped,
    };
    assert_eq!(
        ask(stranger, freeze_two()).await,
        Err(MoveRefusal::NotPermitted)
    );

    std::fs::remove_file(&fence).unwrap();
    assert!(matches!(
        ask(coordinator(), freeze_two()).await,
        Ok(MoveAnswer::Freeze(answer)) if answer.idle
    ));
}
