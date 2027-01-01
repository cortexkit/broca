//! Chat transfer operations and the stores this runner can read.

use broca_session_store::session::readable_features;
use cortexkit_role_llm_runner::capabilities::{self, group_ops};
use cortexkit_role_llm_runner::describe::RoleDescribe;
use cortexkit_role_llm_runner::harness_move::HarnessMove;
use cortexkit_role_llm_runner::sealed::{Formats, SealedHistory};

use crate::chat_parts::formats::KEEPS_REPLY_TEXT;
use crate::chat_parts::PartFolder;
use crate::move_package::HARNESS;
use crate::store_open::PART_STORE;

/// The two groups of operations that belong to a move.
const GROUPS: [&str; 2] = [capabilities::HARNESS_MOVE, capabilities::SEALED_HISTORY];

/// The operations that a move adds, which are answered and declared together.
pub(crate) fn operations() -> impl Iterator<Item = &'static str> {
    let ops = GROUPS.into_iter().filter_map(group_ops);
    ops.flat_map(|ops| ops.iter().copied())
}

/// The stores and formats available to a chat changing runners.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryStores {
    /// The stores whose parts this module reads, its own first.
    reads: Vec<String>,
}

impl HistoryStores {
    /// The offer of a module that reads other modules' parts in `folders`.
    pub fn reading(folders: &[PartFolder]) -> Self {
        let others = folders.iter().map(|folder| folder.store);
        Self {
            reads: [PART_STORE]
                .into_iter()
                .chain(others)
                .map(String::from)
                .collect(),
        }
    }

    /// The format names that this build reads in a part of each store. One reader opens the parts
    /// of every store, so the lists are the same. The import of a package is the same for each of
    /// them, too, and it keeps a reply's text once new replies are cleaned by the newer rule.
    fn formats(&self) -> Formats {
        let keeps_text = broca_session_loop::compaction::writes_reply_cleaning_6();
        let names: Vec<String> = readable_features()
            .iter()
            .copied()
            .chain(keeps_text.then_some(KEEPS_REPLY_TEXT))
            .map(Into::into)
            .collect();
        let stores = self.reads.iter().cloned();
        stores.map(|store| (store, names.clone())).collect()
    }

    /// Adds both groups, their members and their operations to `describe`.
    pub fn declare(&self, mut describe: RoleDescribe) -> RoleDescribe {
        describe.capabilities.extend(GROUPS.map(String::from));
        for major in &mut describe.majors {
            major.ops.extend(operations().map(String::from));
        }
        let harness = || vec![HARNESS.to_owned()];
        describe
            .with_harness_move(HarnessMove::new(harness(), harness()))
            .with_sealed_history(
                SealedHistory::new(PART_STORE, self.reads.clone()).with_formats(self.formats()),
            )
    }
}
