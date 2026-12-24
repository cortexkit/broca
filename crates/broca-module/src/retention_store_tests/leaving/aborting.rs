//! Aborting a move in the session it brought the chat to, and ending moves in a module that doesn't
//! offer them any more.

use super::*;
use crate::harness_move::{AbortRequest, MoveAnswer, MoveCaller, MoveRefusal, MoveRequest};
use crate::sealed_history::offer::HarnessSwitch;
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

/// A module that doesn't offer to move chats still ends what a move began: it lifts a freeze,
/// drops a session that a move brought, leaves one, and releases its part. To anybody else, for
/// any other chat and for every other operation the methods are unknown.
#[tokio::test]
async fn without_the_offer_only_the_ends_of_a_move_are_answered() {
    let chat = Move::new("unoffered").await;
    let (first, second) = (&chat.first, &chat.second);
    let mut request = chat.request.clone();
    request.move_id = MOVE.into();
    chat.ask(&chat.rig, &request).await.unwrap();
    let rig = &chat.restarted().await;
    let (me, stranger) = (owner(), module("somebody-else"));
    let plain = rig.key("plain");
    seed_chat(rig, &plain, &[]).await;
    let ending = json!({"move_id": MOVE, "request_key": "end"});
    let release = serde_json::to_value(release_request(&chat.part)).unwrap();

    for method in crate::sealed_history::offer::operations() {
        let params = match method {
            ops::SEALED_HISTORY_RELEASE_PART => release.clone(),
            _ => ending.clone(),
        };
        // Neither a chat that no move touched, nor a session that isn't there, nor a caller who
        // may not ask. The part's session wasn't left yet.
        for key in [&plain, &rig.key("nowhere")] {
            let answer = rig.asked(key, &me, method, params.clone()).await;
            assert_eq!(answer, None, "{method}");
        }
        for key in [first, second] {
            let answer = rig.asked(key, &stranger, method, params.clone()).await;
            assert_eq!(answer, None, "{method}");
        }
        if !matches!(method, ops::HARNESS_MOVE_ABORT | ops::SEALED_HISTORY_LEAVE) {
            let answer = rig.asked(first, &me, method, params).await;
            assert_eq!(answer, None, "{method}");
        }
    }
    // A chat that a move brought and none has frozen can only have that move aborted.
    let leave = rig.asked(second, &me, ops::SEALED_HISTORY_LEAVE, ending.clone());
    assert_eq!(leave.await, None);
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
    assert_eq!(refused, None);
    let released = rig.asked(&plain, &me, method, release.clone()).await;
    assert_eq!(released, Some(Ok(json!({"released": true}))));
}

/// With the offer every operation answers, whoever asks, and says itself who may.
#[tokio::test]
async fn with_the_offer_every_operation_is_answered() {
    let chat = Move::new("offered").await;
    let rig = &chat.rig;
    rig.registry
        .offer_harness_switch(HarnessSwitch::reading(&[]));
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
