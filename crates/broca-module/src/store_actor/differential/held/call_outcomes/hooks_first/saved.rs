//! The files with the whole text of cut results, for every way an answer takes into the chat.

use std::path::PathBuf;

use broca_core::saved_output::OutputFolder;
use cortexkit_role_llm_runner::saved_output::{file_name, folder};

use super::*;

/// A chat whose tool answers with a [`long_text`] on every way, and the data folder of its files.
async fn saving() -> (Masked, PathBuf) {
    let long = long_text();
    let masked = Masked::new(
        &[
            ("answered", Answer::Text(long)),
            ("yielded", Answer::Yielded(long)),
            ("held", Answer::Held),
        ],
        &["held"],
    )
    .await;
    // Beside the chat's own files, which the tests search on their own.
    let data = masked.side.dir.with_extension("outputs");
    std::fs::create_dir_all(&data).unwrap();
    *masked.hook().outputs.lock().unwrap() = Some(OutputFolder::new(&data).unwrap());
    (masked, data)
}

impl Masked {
    /// The file of the call `id`.
    fn file(&self, data: &std::path::Path, id: &str) -> PathBuf {
        folder(data, "broca", "broca", &self.side.key.session)
            .unwrap()
            .join(file_name(&self.registration(id).call_key))
    }
}

#[tokio::test]
async fn every_cut_result_names_a_file_with_the_text_its_hook_left() {
    let (masked, data) = saving().await;
    masked.send().await;
    masked.side.idle().await;
    let hidden = long_text().replace(KEY, MASK);
    for id in ["answered", "yielded"] {
        assert!(
            std::fs::read_to_string(masked.file(&data, id)).unwrap() == hidden,
            "{id}"
        );
    }
    assert!(!masked.file(&data, "held").exists());

    // Saved with the late result, before the chat's own record of it.
    let actor = masked.freeze().await;
    assert!(matches!(
        masked.answers_late("held").await,
        Ok(HeldDeliveryOutcome::Saved)
    ));
    assert!(std::fs::read_to_string(masked.file(&data, "held")).unwrap() == hidden);
    let named = |text: &str, id: &str| {
        let path = masked.file(&data, id);
        let place = format!("The output is saved in {} until", path.display());
        assert!(text.contains(&place), "{id}: {}", &text[text.len() - 300..]);
    };
    let saved = masked.saved().await[0].result.output.model_text();
    named(&saved, "held");

    masked.side.registry.enable_restart_resumes();
    thaw_parked(&masked.side, &actor).await;
    masked.completed().await;
    let results = masked.side.records().await.into_iter();
    let results: Vec<ToolResult> = results
        .filter_map(|record| match record {
            Record::ToolReply(reply) => Some(reply.result),
            _ => None,
        })
        .collect();
    assert_eq!(results.len(), 3);
    for result in &results {
        named(&result.output.model_text(), &result.tool_call_id.0);
    }

    // The final answer of the call that was handed back takes the place of what it said before.
    *masked.late.lock().unwrap() = ToolOutput::Text {
        text: "last\n".repeat(3_000).into(),
    };
    let registration = masked.registration("yielded");
    let call = YieldedCall {
        tool_call_id: ToolCallId("yielded".into()),
        tool_name: "read".into(),
    };
    let entry = late_entry(&registration.call_key);
    let noticed = masked
        .delivery
        .notice(
            &registration,
            &call,
            crate::late_results_puller::LateAnswer::Matched(&entry),
        )
        .await;
    assert!(matches!(noticed, Ok(NoticeOutcome::Delivered)));
    let notice = masked.resumer.notices.lock().unwrap()[0].text.clone();
    named(&notice, "yielded");
    let last = std::fs::read_to_string(masked.file(&data, "yielded")).unwrap();
    assert!(last == "last\n".repeat(3_000));
    assert!(masked.side.registry.stop_and_seal().await);
    std::fs::remove_dir_all(data).unwrap();
}

/// Nobody could open the file of a chat that keeps nothing once the chat is gone, and nothing of
/// it may stay.
#[tokio::test]
async fn a_chat_that_keeps_nothing_saves_no_output() {
    use cortexkit_role_llm_runner::session_retention::{Keep, RetentionPolicy};
    let (masked, data) = saving().await;
    // A chat with a storage policy starts only where something carries the policy out.
    let leases = Arc::new(broca_core::session_leases(&masked.side.dir));
    let retention = crate::retention::RetentionService::new(&masked.side.dir, leases).unwrap();
    masked
        .side
        .registry
        .set_retention_service(Arc::new(retention));
    masked
        .send_with(|request| {
            request.retention_policy = Some(RetentionPolicy::new(Keep::none(), 0, false, false));
        })
        .await;
    masked.side.idle().await;
    masked.freeze().await;
    assert!(matches!(
        masked.answers_late("held").await,
        Ok(HeldDeliveryOutcome::Saved)
    ));
    assert_eq!(masked.hook().count(), 3);
    assert!(std::fs::read_dir(&data).unwrap().next().is_none());
    let saved = masked.saved().await[0].result.output.model_text();
    assert!(
        saved.ends_with("were left out.]"),
        "{}",
        &saved[saved.len() - 200..]
    );
    assert!(masked.side.registry.stop_and_seal().await);
    std::fs::remove_dir_all(data).unwrap();
}
