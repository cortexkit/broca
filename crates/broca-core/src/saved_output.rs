//! The files that hold the whole text of tool results that were cut (llm-runner §11.3.1, "The
//! saved output").
//!
//! The shared [`SavedOutputs`] writes, names and removes them. What is decided here is only which
//! session a file belongs to. A tool opens a file for a call on the route it was saved for, so the
//! folder is named after the harness and session of that tool's route, which needn't be the chat's
//! own harness.

use std::path::PathBuf;
use std::time::SystemTime;
use std::{collections::BTreeSet, io};

use broca_protocol::BindIdentity;
use cortexkit_role_llm_runner::saved_output::{SavedOutput, SavedOutputs};
use cortexkit_role_llm_runner::session_retention::{Keep, RetentionPolicy};

/// This runner's module id, which names its folder among those of other runners.
const RUNNER_MODULE: &str = "broca";

/// The harness names a tool's route can carry instead of the chat's own.
const TOOL_ROUTE_HARNESSES: [&str; 2] = ["broca", "runner"];

/// The runner's folder of saved outputs.
#[derive(Clone, Debug)]
pub struct OutputFolder {
    data_folder: PathBuf,
}

impl OutputFolder {
    /// `data_folder` is the CortexKit data folder, which the tools that open the files know too.
    /// An error when it isn't an absolute path. Nothing is written yet.
    pub fn new(data_folder: impl Into<PathBuf>) -> io::Result<Self> {
        let folder = Self {
            data_folder: data_folder.into(),
        };
        folder.outputs("")?;
        Ok(folder)
    }

    fn outputs(&self, harness: &str) -> io::Result<SavedOutputs> {
        SavedOutputs::new(&self.data_folder, RUNNER_MODULE, harness)
    }

    /// Saves for the session `session` of the tool route whose harness is `harness`.
    pub fn for_route(&self, harness: &str, session: &str) -> OutputSaver {
        OutputSaver {
            outputs: self.outputs(harness).expect("checked when it was made"),
            session: session.to_owned(),
        }
    }

    /// Removes every file saved for the chat `session`, which is being deleted. A folder that can't
    /// be removed doesn't stop that: its files go once they are too old ([`Self::clean`]).
    pub fn forget(&self, session: &BindIdentity) {
        let mut harnesses = BTreeSet::from(TOOL_ROUTE_HARNESSES);
        harnesses.insert(&session.harness);
        for harness in harnesses {
            let removed = self
                .outputs(harness)
                .and_then(|outputs| outputs.forget(&session.session));
            if let Err(error) = removed {
                tracing::warn!(target: "saved_output", %error,
                    "a deleted session's saved tool outputs couldn't be removed; they go within seven days");
            }
        }
    }

    /// Removes the files that are too old at `now`, and the oldest ones when all of them take too
    /// much room.
    pub fn clean(&self, now: SystemTime) {
        match self.outputs("") {
            Ok(outputs) => clean(&outputs, now),
            Err(error) => log_not_cleaned(&error),
        }
    }
}

fn clean(outputs: &SavedOutputs, now: SystemTime) {
    if let Err(error) = outputs.clean(now) {
        log_not_cleaned(&error);
    }
}

fn log_not_cleaned(error: &io::Error) {
    tracing::warn!(target: "saved_output", %error,
        "old saved tool outputs couldn't be removed; tried again later");
}

/// Whether a session with the storage policy `policy` may have files at all: not when its starter
/// asked that nothing of it is kept, nor under a policy this version can't read.
pub fn may_save(policy: Option<&serde_json::Value>) -> bool {
    policy.is_none_or(|policy| {
        RetentionPolicy::from_value(policy).is_ok_and(|policy| policy.keep != Keep::None)
    })
}

/// Saves the whole text of one session's cut results.
#[derive(Clone, Debug)]
pub struct OutputSaver {
    outputs: SavedOutputs,
    session: String,
}

impl OutputSaver {
    /// Writes `text` as the output of the call `call_key`. `None` when that failed, for example
    /// because the disk is full: the result goes on without a file. It blocks on the disk, so it
    /// belongs on a thread for blocking work.
    pub(crate) fn save(&self, call_key: &str, text: &str) -> Option<SavedOutput> {
        match self.outputs.save(&self.session, call_key, text) {
            Ok(saved) => {
                // On a thread of its own, because the call waits for this one.
                let outputs = self.outputs.clone();
                tokio::task::spawn_blocking(move || clean(&outputs, SystemTime::now()));
                Some(saved)
            }
            Err(error) => {
                tracing::warn!(target: "saved_output", %error,
                    "a cut tool result's whole text couldn't be saved; its note names no file");
                None
            }
        }
    }
}
