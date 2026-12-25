//! Moves that don't go through at once: the coordinator gives up or loses its connection, or a
//! runner is killed. The chat is then whole, and in one runner only.

use super::super::stops::kill_module;
use super::journey::{assert_whole, said, Moved, Served};
use super::*;

impl Both {
    /// Gives the move of `from` into `to` up, as the coordinator does before the compaction
    /// provider has moved anything.
    async fn abort(&self, from: &Chat, to: &Chat, id: &str) {
        for chat in [to, from] {
            let abort = json!({"move_id": id, "request_key": format!("{id}/abort")});
            let aborted = self.answer(chat, ops::HARNESS_MOVE_ABORT, abort).await;
            assert_eq!(aborted, json!({}));
        }
    }

    /// The chat goes on in `chat`, and all that was said before is still there, once.
    async fn assert_goes_on(&self, chat: &Chat, before: &Served, prompt: &str) {
        self.turn(chat, prompt, vec![]).await;
        let after = self.served(chat).await;
        assert_whole(&after);
        let (old, new) = (said(before), said(&after));
        assert_eq!(new[..old.len()], old);
        assert_eq!(
            new.len(),
            old.len() + 2,
            "a question and its answer: {new:?}"
        );
    }

    /// The chat left `chat`: no message can go there, and none is shown.
    async fn assert_left(&self, chat: &Chat) {
        let read = json!({"from_ordinal": 1, "include_sealed": true});
        let send = json!({"prompt": "Too late", "send_id": format!("late-in-{}", chat.session),
            "model": chat.runner.model()});
        for (method, params) in [("session.read", read), ("session.send", send)] {
            let refused = self.ask(chat, method, params).await;
            assert_eq!(code(&refused), errors::SESSION_LEFT, "{method}");
        }
    }

    /// Nothing is left of the session that a given-up move had made. A runner may answer for a
    /// session it doesn't know with an empty page.
    async fn assert_gone(&self, chat: &Chat) {
        let read = json!({"from_ordinal": 1, "include_sealed": true});
        match self.ask(chat, "session.read", read).await {
            Ok(page) => assert_eq!(page["messages"], json!([]), "{chat:?}"),
            Err(refusal) => assert_eq!(refusal["code"], errors::UNKNOWN_SESSION),
        }
    }

    async fn import(&self, to: &Chat, request: &Value) -> Value {
        self.answer(to, ops::HARNESS_MOVE_IMPORT, request.clone())
            .await
    }
}

/// The coordinator goes back after the import, once in each direction.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_aborted_move_leaves_the_chat_where_it_was() {
    let Some(both) = Both::start().await else {
        return;
    };
    let mut from = Chat::new(OPENCODE, FIRST_OF_OPENCODE);
    both.first_turns(&from, true).await;
    let mut kept = json!([]);
    for to in [MODEL_RUNNER, OPENCODE] {
        let before = both.served(&from).await;
        let given_up = Chat::new(to, &format!("given-up-in-{}", to.named));
        let id = format!("given-up-in-{}", to.named);
        both.bring(&from, &given_up, &id, &kept).await;
        both.abort(&from, &given_up, &id).await;
        both.assert_gone(&given_up).await;
        let question = format!("Tell me about elderberries before {}", to.named);
        both.assert_goes_on(&from, &before, &question).await;

        // The same chat can go later.
        let before = both.served(&from).await;
        let there = Chat::new(to, &format!("moved-to-{}", to.named));
        let id = format!("to-{}", to.named);
        let moved = both.switch(&from, &there, &id, &kept).await;
        kept = moved.parts().clone();
        both.assert_left(&from).await;
        // The same words under the same id would be the message that came along.
        let question = format!("Tell me about figs in {}", to.named);
        both.assert_goes_on(&there, &before, &question).await;
        from = there;
    }
    both.finish();
}

/// The coordinator loses its connection between the export and the import, and once more while the
/// import runs. It asks again, and gets what it would have got.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_coordinator_that_was_cut_off_goes_on_with_the_move() {
    let Some(both) = Both::start().await else {
        return;
    };
    let mut from = Chat::new(OPENCODE, FIRST_OF_OPENCODE);
    both.first_turns(&from, true).await;
    for to in [MODEL_RUNNER, OPENCODE] {
        let before = both.served(&from).await;
        let there = Chat::new(to, &format!("moved-to-{}", to.named));
        let id = format!("to-{}", to.named);
        let frozen = both.freeze(&from, &id, to).await;
        let exported = both.export(&from, &id, &frozen, to).await;
        both.reconnect().await;
        assert_eq!(both.freeze(&from, &id, to).await, frozen);
        assert_eq!(both.export(&from, &id, &frozen, to).await, exported);

        let request = Both::import_request(&from, &there, &id, &frozen, &exported);
        let import = both.import(&there, &request);
        // Long enough for the request to go out, and not for its answer.
        let cut = tokio::time::timeout(Duration::from_millis(15), import).await;
        eprintln!("the import was answered before the cut: {}", cut.is_ok());
        both.reconnect().await;
        let taken = both.import(&there, &request).await;
        assert_eq!(both.import(&there, &request).await, taken);
        let moved = Moved { id, frozen, taken };
        both.start_moved(&from, &there, &moved).await;
        both.assert_left(&from).await;
        // The same words under the same id would be the message that came along.
        let question = format!("Tell me about figs in {}", to.named);
        both.assert_goes_on(&there, &before, &question).await;
        from = there;
    }
    both.finish();
}

/// The runner that the chat leaves is killed after the export, and the one that takes it right
/// after the import, in each direction.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_goes_on_after_a_runner_was_killed() {
    let Some(both) = Both::start().await else {
        return;
    };
    let mut from = Chat::new(OPENCODE, FIRST_OF_OPENCODE);
    both.first_turns(&from, true).await;
    for to in [MODEL_RUNNER, OPENCODE] {
        let before = both.served(&from).await;
        let there = Chat::new(to, &format!("moved-to-{}", to.named));
        let id = format!("to-{}", to.named);
        let frozen = both.freeze(&from, &id, to).await;
        let exported = both.export(&from, &id, &frozen, to).await;
        kill_module(&both.rig, from.runner.module);
        let request = Both::import_request(&from, &there, &id, &frozen, &exported);
        let taken = both.import(&there, &request).await;
        kill_module(&both.rig, to.module);
        assert_eq!(both.import(&there, &request).await, taken);
        let moved = Moved { id, frozen, taken };
        both.start_moved(&from, &there, &moved).await;
        both.assert_left(&from).await;
        // The same words under the same id would be the message that came along.
        let question = format!("Tell me about figs in {}", to.named);
        both.assert_goes_on(&there, &before, &question).await;
        from = there;
    }
    both.finish();
}
