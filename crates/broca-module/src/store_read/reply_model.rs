//! Which model wrote each reply of a page.

use std::collections::{BTreeMap, BTreeSet};

use cortexkit_role_llm_runner::read::ReplyModel;

/// Whether reads say it ([`broca_protocol::REPLY_MODEL_SERVED`]). A package that a chat moves in
/// takes its facts from a read, so this decides for both. Tests ask for either answer.
fn served() -> bool {
    #[cfg(test)]
    if let Some(asked) = tests::ASKED.get() {
        return asked;
    }
    broca_protocol::REPLY_MODEL_SERVED
}

/// Puts `models`, by the messages' numbers, beside the messages of `response`. `withheld` are the
/// positions, one less than the number, of messages that are served without display facts. Rows
/// that another module wrote keep what is put here, so every kind of row says it in one way.
pub(super) fn attach(
    response: &mut broca_wire::SessionReadResponse,
    mut models: BTreeMap<u64, ReplyModel>,
    withheld: &BTreeSet<u64>,
) {
    if !served() {
        return;
    }
    for entry in &mut response.messages {
        if !withheld.contains(&(entry.ordinal - 1)) {
            entry.reply_model = models.remove(&entry.ordinal);
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::cell::Cell;

    thread_local! {
        pub(super) static ASKED: Cell<Option<bool>> = const { Cell::new(None) };
    }

    /// Until it is dropped, reads on this thread do or don't say which model wrote a reply,
    /// whatever the shipping switch says.
    pub(crate) struct Served(Option<bool>);

    impl Served {
        pub(crate) fn set(served: bool) -> Self {
            Self(ASKED.replace(Some(served)))
        }
    }

    impl Drop for Served {
        fn drop(&mut self) {
            ASKED.set(self.0);
        }
    }
}
