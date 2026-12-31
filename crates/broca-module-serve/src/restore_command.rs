//! The stopped program reports progress and one final result on stdout. It
//! needs neither the runner's settings nor a registration with the service.

use std::io::{self, Write};
use std::process::ExitCode;
use std::time::Duration;

use broca_module_serve::{
    bus_events,
    store_replacement::{command, CheckError},
};
use cortexkit_causes::{Cause, Causes, StaticCauseDefinition, StaticCauseList};
use cortexkit_restore::{
    answer::{codes, progress_json_bytes, Answer, ProgressStatus},
    call::Call,
};

pub(super) const CAUSES: StaticCauseList = StaticCauseList::new("broca", &[
    StaticCauseDefinition::new("chat_address_in_use", "input", "This computer already has a chat with the same identity. The restore stopped to keep both copies."),
    command::UNDO_MOVED,
    command::UNDO_DELETION,
    command::UNDO_NEWER_RESTORE,
]);

fn refusal(code: &'static str) -> Answer {
    if let Some(definition) = CAUSES.causes.iter().find(|row| row.code == code) {
        let causes = Causes::new(vec![Cause::new(code, definition.group)]).expect("one cause");
        return Answer::refused(code, definition.about).with_causes(&causes);
    }
    let sentence = match code {
        codes::NO_DESTINATION => "The folder for the chats is not available.",
        codes::UPDATE_REQUIRED => "Update the software before restoring these chats.",
        codes::IN_USE => "The chats are still open on this computer.",
        codes::PLAN_CHANGED => "The restore plan or its files have changed.",
        codes::RUN_UNKNOWN => "The service did not confirm this restore step.",
        codes::OTHER_MODULE => "The backup is for another program.",
        codes::FOLDER_UNREADABLE => "The chat files in the backup could not be verified.",
        codes::HERE_UNREADABLE => "The chat files on this computer could not be verified.",
        codes::NO_ROOM => "There is not enough space to restore the chats.",
        _ => "The chats could not be restored.",
    };
    Answer::refused(code, sentence)
}

fn progress(status: &ProgressStatus) -> io::Result<()> {
    let mut line = progress_json_bytes(status).map_err(|_| io::ErrorKind::InvalidData)?;
    line.push(b'\n');
    let mut out = io::stdout().lock();
    out.write_all(&line)?;
    out.flush()
}

pub(super) async fn run(call: &Call, since_ms: Option<u64>) -> ExitCode {
    let result = command::receive_with_since(
        call,
        since_ms,
        Duration::from_secs(10),
        bus_events::now_ms(),
        &mut progress,
    )
    .await;
    let answer = match result {
        Ok(answer) => answer,
        Err(CheckError::Refused(code)) => refusal(code),
        // A missing reply or a failed write is not a refusal. Keep the journal
        // and undo receipt so a retry can identify any completed renames.
        Err(CheckError::NotFinished) => {
            eprintln!("The chat restore step did not finish.");
            return ExitCode::from(3);
        }
    };
    match answer.write_to(&mut io::stdout().lock()) {
        Ok(0) => ExitCode::SUCCESS,
        Ok(_) => ExitCode::FAILURE,
        Err(_) => ExitCode::from(3),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restore_cause_registry_includes_every_own_refusal_code() {
        let list = CAUSES.to_list();
        list.check().unwrap();
        for code in [
            "chat_address_in_use",
            "chat_moved_since",
            "chat_deletion_unfinished",
            "newer_restore",
        ] {
            list.allows(&Cause::new(code, "input")).unwrap();
        }
    }

    #[test]
    fn a_conflicting_chat_is_not_an_unreadable_or_an_empty_backup() {
        let list = CAUSES.to_list();
        list.check().unwrap();
        let code = broca_module_serve::store_replacement::Refusal::AddressInUse.code();
        let answer = refusal(code);
        let mut bytes = Vec::new();
        assert_eq!(answer.write_to(&mut bytes).unwrap(), 1);
        let parsed: Answer = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(parsed.code, code);
        let causes: Causes = serde_json::from_value(parsed.extra["causes"].clone()).unwrap();
        assert_eq!(causes.as_slice().len(), 1);
        list.allows(&causes.as_slice()[0]).unwrap();
        assert!(parsed.comes_back.is_empty() && parsed.here_now.is_empty());
    }
}
