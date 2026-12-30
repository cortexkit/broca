//! Cancelling a transfer before the new session starts and finishing a transfer after restart.

use super::*;
use crate::harness_move::{AbortRequest, MoveAnswer, MoveCaller, MoveRefusal, MoveRequest};
use broca_session_store::record::HarnessThawed;
use cortexkit_role_llm_runner::ops;

impl Rig {
    async fn abort_as(
        &self,
        key: &BindIdentity,
        principal: BindPrincipal,
        move_id: &str,
    ) -> Result<MoveAnswer, MoveRefusal> {
        let caller = MoveCaller {
            principal: Some(principal),
            scope: scope(),
        };
        let request = MoveRequest::Abort(AbortRequest {
            move_id: move_id.into(),
            request_key: "abort-one".into(),
        });
        let answer = self.registry.route_harness_move(key, caller, request);
        Box::pin(answer).await
    }

    async fn abort(&self, key: &BindIdentity) -> Result<MoveAnswer, MoveRefusal> {
        self.abort_as(key, owner(), MOVE).await
    }

    /// What the wire answers to `method`: its result or its code, or `None` for a method that
    /// this module doesn't know.
    async fn asked(
        &self,
        key: &BindIdentity,
        principal: &BindPrincipal,
        method: &str,
        params: serde_json::Value,
    ) -> Option<Result<serde_json::Value, &'static str>> {
        let scope = scope();
        let answer = ServeHandler::sealed_history(
            &self.registry,
            key,
            Some(principal),
            &scope,
            None,
            method,
            &params,
        );
        answer
            .await
            .map(|answer| answer.map_err(|error| error.code()))
    }
}

/// The session goes as if it had never been, and with it the need for the part.
#[tokio::test]
async fn aborting_a_move_deletes_the_session_it_brought_the_chat_to() {
    let chat = Move::new("abort-arrived").await;
    let (rig, second) = (&chat.rig, &chat.second);
    let mut request = chat.request.clone();
    request.move_id = MOVE.into();
    chat.ask(rig, &request).await.unwrap();
    assert_eq!(
        rig.abort_as(second, module("somebody-else"), MOVE).await,
        Err(MoveRefusal::NotPermitted)
    );
    // Another move than the one that brought the chat has nothing here to undo.
    let other = rig.abort_as(second, owner(), "move-two").await;
    assert_eq!(other, Ok(MoveAnswer::Aborted));
    assert_eq!(chat.held(rig).await, 1);

    assert_eq!(rig.abort(second).await, Ok(MoveAnswer::Dropped));
    assert!(!rig.stored(second));
    assert_eq!(rig.abort(second).await, Ok(MoveAnswer::Aborted));
    let restarted = chat.restarted().await;
    assert_eq!(restarted.abort(second).await, Ok(MoveAnswer::Aborted));
    assert!(!restarted.stored(second));
    restarted.leave(&chat.first).await.unwrap();
    assert_eq!(restarted.release_part(&chat.part).await, Ok(true));
    assert!(!chat.named());
}

/// The answer says that the session is gone, so it doesn't come while the deletion still waits.
#[tokio::test]
async fn an_abort_is_answered_once_the_session_is_deleted() {
    let chat = Move::new("abort-waits").await;
    let (rig, second) = (&chat.rig, &chat.second);
    let mut request = chat.request.clone();
    request.move_id = MOVE.into();
    chat.ask(rig, &request).await.unwrap();
    // A deletion reads the session, and only two closed sessions are read at a time.
    let one = crate::closed_view_load::acquire("one", "test").await;
    let two = crate::closed_view_load::acquire("two", "test").await;
    let mut abort = std::pin::pin!(rig.abort(second));
    let early = tokio::time::timeout(Duration::from_millis(200), &mut abort).await;
    assert!(early.is_err(), "{early:?}");
    assert!(rig.stored(second));
    drop((one, two));
    assert_eq!(abort.await, Ok(MoveAnswer::Dropped));
    assert!(!rig.stored(second));
}

/// The chat is frozen for its next move, which the abort of the one before must not end.
#[tokio::test]
async fn a_chat_that_already_moves_on_is_not_dropped() {
    let chat = Move::new("abort-frozen").await;
    let mut request = chat.request.clone();
    request.move_id = MOVE.into();
    chat.ask(&chat.rig, &request).await.unwrap();
    let rig = chat.restarted().await;
    let frozen = Record::HarnessFrozen(HarnessFrozen {
        move_id: "move-two".into(),
        request_key: "freeze-two".into(),
    });
    rig.append(&chat.second, frozen).await;
    assert_eq!(rig.abort(&chat.second).await, Err(MoveRefusal::Conflict));
    let view = rig.runtime.current_view(&chat.second).await.unwrap();
    assert!(view.unwrap().operations.harness_freeze.is_some());
}

/// A session with one message that a file brought, not a move.
async fn seed_file_import(rig: &Rig, key: &BindIdentity) {
    let backend = LocalBackend::for_state_root(CLASS.store_root(&rig.root), &rig.root);
    let mut session = Session::create(&backend, addr(key), triple(key), &deployment(), false)
        .await
        .unwrap();
    let Record::RunStart(mut start) = started("r1", None) else {
        unreachable!("`started` builds a run's start");
    };
    start.seeded = Some(true);
    let mut records = vec![Record::RunStart(start)];
    records.extend(user_message(1, 0));
    records.push(store_end("r1", ENDED_MS));
    let receipt = broca_session_store::record::ImportReceipt {
        import_id: "file".into(),
        digest: "fixture".into(),
        shape: "runner".into(),
        moves: Vec::new(),
        imported_messages: 1,
        dropped_system_messages: 0,
        sealed_move: None,
        move_id: None,
    };
    let ids = vec![("source-message".into(), 1)];
    session
        .append_import(&records, Vec::new(), ids, &receipt)
        .await
        .unwrap();
    session.close().await.unwrap();
}

/// Once the chat has gone on in the new session, dropping it would lose what was said there. A
/// message that still waits counts.
#[tokio::test]
async fn a_chat_that_goes_on_is_not_dropped() {
    let Record::QueuedSend(mut queued) = store_queued(None, ENDED_MS) else {
        unreachable!("`store_queued` builds a queued send");
    };
    queued.submission_id = "sub-r2".into();
    // It waits for a run to ride on, so opening the session doesn't start one for it. The order of
    // its delivery is recorded before the message.
    let waits = Record::DeliveryOrdered(broca_session_store::record::DeliveryOrdered {
        submission_id: "sub-r2".into(),
        order: json!({"modes": ["tool_result"]}),
        sent_by: None,
    });
    for (name, records) in [
        ("queued", vec![waits, Record::QueuedSend(queued)]),
        ("ran", vec![started("r2", None)]),
    ] {
        let chat = Move::new(&format!("abort-{name}")).await;
        let mut request = chat.request.clone();
        request.move_id = MOVE.into();
        chat.ask(&chat.rig, &request).await.unwrap();
        // The module before gave the session up, so the test can write it.
        let rig = chat.restarted().await;
        for record in records {
            rig.append(&chat.second, record).await;
        }
        assert_eq!(
            rig.abort(&chat.second).await,
            Err(MoveRefusal::Started),
            "{name}"
        );
        assert!(rig.stored(&chat.second), "{name}");
    }
}

/// The module ends after the release is recorded, or after the session's head is gone. Both a
/// repeated abort and retention finish it, and the part is free then.
#[tokio::test]
async fn an_abort_stopped_at_any_step_is_finished() {
    for head_gone in [false, true] {
        for by_retention in [false, true] {
            let name = format!("abort-kill-{head_gone}-{by_retention}");
            let chat = Move::new(&name).await;
            let mut request = chat.request.clone();
            request.move_id = MOVE.into();
            chat.ask(&chat.rig, &request).await.unwrap();
            let rig = chat.restarted().await;
            let second = &chat.second;
            let released = Record::Retention(broca_session_store::record::Retention {
                event: broca_session_store::record::RetentionEvent::Released,
                at_ms: ENDED_MS,
                policy: None,
            });
            let marks = CLASS.store_root(&rig.root);
            crate::retention::store::marks::mark(&marks, &addr(second)).unwrap();
            rig.append(second, released).await;
            if head_gone {
                let heads = marks.join("heads").join(addr(second).0);
                std::fs::rename(heads.join("head"), heads.join("head.deleting")).unwrap();
            }
            assert_eq!(rig.stored(second), !head_gone, "{name}");
            if by_retention {
                let service = &rig.service;
                // The import wrote the session at today's time, long after these tests' own.
                let later = crate::actor::epoch_ms() + 1_000;
                service.sweep_store(&rig.runtime, later, true).await;
            } else {
                // Opening the session may already delete it.
                let answer = rig.abort(second).await;
                let done = [Ok(MoveAnswer::Aborted), Ok(MoveAnswer::Dropped)];
                assert!(done.contains(&answer), "{name}: {answer:?}");
            }
            assert!(!rig.stored(second), "{name}");
            rig.leave(&chat.first).await.unwrap();
            assert_eq!(rig.release_part(&chat.part).await, Ok(true), "{name}");
        }
    }
}

/// If the destination cannot apply the initial view, the coordinator can prepare the same frozen chat again.
/// A delayed abort of the first destination must not delete the second one.
#[tokio::test]
async fn a_second_import_after_abort_is_independent_of_the_first_destination() {
    let chat = Move::new("second-import").await;
    let rig = &chat.rig;
    let mut request = chat.request.clone();
    request.move_id = MOVE.into();
    chat.ask(rig, &request).await.unwrap();
    assert_eq!(chat.held(rig).await, 1);
    assert_eq!(rig.abort(&chat.second).await, Ok(MoveAnswer::Dropped));
    assert!(!rig.stored(&chat.second));
    let retry = rig.key("retry");
    request.session_name = Some(retry.session.clone());
    request.request_key = "second-import".into();
    let imported = take(rig, &retry, &request).await.unwrap();
    assert_eq!(rig.abort(&chat.second).await, Ok(MoveAnswer::Aborted));
    assert!(rig.stored(&retry));
    assert_eq!(take(rig, &retry, &request).await.unwrap(), imported);
    let view = rig.runtime.current_view(&retry).await.unwrap().unwrap();
    assert_eq!(view.head().earlier()[0].part, chat.part);
    let source = rig
        .runtime
        .current_view(&chat.first)
        .await
        .unwrap()
        .unwrap();
    assert!(source.operations.harness_freeze.is_some());
}

/// The session owner can finish a transfer after a restart. Another caller cannot.
#[tokio::test]
async fn only_the_owner_can_finish_a_move_after_restart() {
    let chat = Move::new("after-restart").await;
    let (first, second) = (&chat.first, &chat.second);
    let mut request = chat.request.clone();
    request.move_id = MOVE.into();
    chat.ask(&chat.rig, &request).await.unwrap();
    let rig = &chat.restarted().await;
    let (me, stranger) = (owner(), module("somebody-else"));
    let plain = rig.key("plain");
    seed_chat(rig, &plain, &[]).await;
    let from_a_file = rig.key("from-a-file");
    seed_file_import(rig, &from_a_file).await;
    let ending = json!({"move_id": MOVE, "request_key": "end"});
    let release = serde_json::to_value(release_request(&chat.part)).unwrap();

    let denied = Some(Err("harness_move_not_permitted"));
    for method in [ops::HARNESS_MOVE_ABORT, ops::SEALED_HISTORY_LEAVE] {
        for key in [first, second] {
            let answer = rig.asked(key, &stranger, method, ending.clone()).await;
            assert_eq!(answer, denied, "{method}");
        }
    }
    for key in [&plain, &from_a_file, &rig.key("nowhere"), second] {
        let answer = rig
            .asked(key, &me, ops::SEALED_HISTORY_LEAVE, ending.clone())
            .await;
        assert_eq!(answer, Some(Err("session_not_frozen")));
    }
    assert!(rig.stored(&plain) && rig.stored(&from_a_file));
    let dropped = rig.asked(second, &me, ops::HARNESS_MOVE_ABORT, ending.clone());
    assert_eq!(dropped.await, Some(Ok(json!({}))));
    assert!(!rig.stored(second));

    let wrong = json!({"move_id": MOVE, "request_key": "end", "later": 1});
    let refused = rig.asked(first, &me, ops::HARNESS_MOVE_ABORT, wrong).await;
    assert_eq!(refused, Some(Err("invalid_params")));
    // The freeze is lifted, and a repeat of the request answers the same.
    for _ in 0..2 {
        let lifted = rig.asked(first, &me, ops::HARNESS_MOVE_ABORT, ending.clone());
        assert_eq!(lifted.await, Some(Ok(json!({}))));
    }
    let view = rig.runtime.current_view(first).await.unwrap().unwrap();
    assert!(view.operations.harness_freeze.is_none());
    rig.registry.stop_and_seal().await;

    // Frozen again, it is left and its part released.
    let rig = &rig.restarted().await;
    rig.append(
        first,
        Record::HarnessFrozen(HarnessFrozen {
            move_id: MOVE.into(),
            request_key: "freeze-two".into(),
        }),
    )
    .await;
    for _ in 0..2 {
        let left = rig.asked(first, &me, ops::SEALED_HISTORY_LEAVE, ending.clone());
        assert_eq!(left.await, Some(Ok(json!({}))));
    }
    let method = ops::SEALED_HISTORY_RELEASE_PART;
    let refused = rig.asked(&plain, &stranger, method, release.clone()).await;
    assert_eq!(refused, denied);
    let mut elsewhere = release.clone();
    elsewhere["part"]["store"] = json!("thalamus-harness");
    assert_eq!(
        rig.asked(&plain, &me, method, elsewhere).await,
        Some(Err("invalid_params"))
    );
    let released = rig.asked(&plain, &me, method, release.clone()).await;
    assert_eq!(released, Some(Ok(json!({"released": true}))));
}

/// Every transfer method checks its own parameters, even on a newly started runner.
#[tokio::test]
async fn every_transfer_operation_is_answered() {
    let chat = Move::new("offered").await;
    let rig = &chat.rig;
    for method in crate::sealed_history::offer::operations() {
        let me = owner();
        let answer = rig.asked(&chat.first, &me, method, json!({"later": 1}));
        assert_eq!(answer.await, Some(Err("invalid_params")), "{method}");
    }
}

/// An import into a session of somebody else says nothing about the session: not that it is
/// there, nor what brought its chat, nor that the chat has gone on elsewhere.
#[tokio::test]
async fn an_import_into_somebody_elses_session_is_not_permitted() {
    let chat = Move::new("import-foreign").await;
    let rig = &chat.rig;
    chat.ask(rig, &chat.request).await.unwrap();
    let stranger = module("somebody-else");
    let mut theirs = scope();
    if let SendScope::Stamped(stamped) = &mut theirs {
        stamped.scope.owner = stranger.clone();
        stamped.scope.scope_ref = "theirs".into();
    }
    let ask = async |rig: &Rig, key: &BindIdentity, request: &ImportRequest| {
        let taken = rig
            .registry
            .move_in(key, Some(&stranger), &theirs, None, request.clone());
        Box::pin(taken).await.unwrap_err().code()
    };
    let mut other = chat.request.clone();
    other.request_key = "another".into();
    let mut into_first = chat.request.clone();
    into_first.session_name = Some(chat.first.session.clone());
    let refused = "harness_move_not_permitted";
    // The very request that brought the chat, another one, and one for a session of the module.
    assert_eq!(ask(rig, &chat.second, &chat.request).await, refused);
    assert_eq!(ask(rig, &chat.second, &other).await, refused);
    assert_eq!(ask(rig, &chat.first, &into_first).await, refused);
    rig.leave(&chat.first).await.unwrap();
    assert_eq!(ask(rig, &chat.first, &into_first).await, refused);
    let mine = take(rig, &chat.first, &into_first).await.unwrap_err();
    assert_eq!(mine.code(), "session_left");
}

/// A thaw leaves nothing to undo, and the session stays.
#[tokio::test]
async fn an_abort_on_a_session_no_move_brought_deletes_nothing() {
    let rig = Rig::new("abort-own", Duration::from_secs(600)).await;
    let key = rig.key("chat");
    let thawed = Record::HarnessThawed(HarnessThawed {
        move_id: MOVE.into(),
        request_key: "abort-zero".into(),
    });
    seed_chat(&rig, &key, &[freeze(), thawed]).await;
    assert_eq!(rig.abort(&key).await, Ok(MoveAnswer::Aborted));
    assert!(rig.stored(&key));
}
