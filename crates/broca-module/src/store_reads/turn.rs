//! Giving a session's turn back while a read of it goes on.
//!
//! A session's requests take turns in the order they were sent, and each used to keep its turn
//! until it was answered: a read that loaded a long session, or waited for its busy actor, held up
//! every later request of that session, even one that needed neither. A read depends only on what
//! came before it, so it keeps the turn just until it has taken its place: its command is in the
//! actor's queue, ahead of every later request's, or no actor holds the session and the read is
//! about to load it as stored.
//!
//! So a read sees everything sent before it, and nothing sent after it waits for it. An open
//! session's read also comes before everything sent after it. A read of a session no actor holds
//! may see a request sent after it and before its own answer, as it may see any other writer's.

use std::any::Any;
use std::cell::RefCell;
use std::future::Future;

tokio::task_local! {
    static TURN: RefCell<Option<Box<dyn Any + Send>>>;
}

/// Runs `read` holding `turn`, which is dropped as soon as the read has taken its place, or when
/// it ends without having said so.
pub async fn giving_back<F: Future>(turn: impl Send + 'static, read: F) -> F::Output {
    TURN.scope(RefCell::new(Some(Box::new(turn))), read).await
}

/// Tells that the read running in this task has taken its place, so its turn passes on. Nothing
/// happens in a task that holds none, or gave it back already.
pub async fn place_taken() {
    let turn = TURN
        .try_with(|turn| turn.borrow_mut().take())
        .ok()
        .flatten();
    if turn.is_some() {
        drop(turn);
        // The request the turn went to was woken on this worker thread, where no other thread can
        // take it over, and a read of storage doesn't yield until it is done: let it start first.
        tokio::task::yield_now().await;
    }
}
