use super::*;
use crate::durable::{Durable, PartStore};
use crate::parts::{DeploymentParts, Parts, SharedParts};
use crate::shared::ActorWriter;
use broca_session_store::record::{PartKind, PartRef, RunEnd};

struct RefuseSetup;

impl PartStore for RefuseSetup {
    async fn store(&self, _: &PartRef, _: &[u8]) -> Result<(), SessionError> {
        Err(SessionError::Backend(BackendError::Io(
            std::io::Error::other("setup not stored"),
        )))
    }
}

async fn refused_batch(bad_watermark: bool) {
    let (_, mut session, _) = paused_open_turn().await;
    let before = session.open_log();
    let first = session.next_seq();
    let mut parts = SharedParts::new(Box::new(DeploymentParts::default()));
    let mut records = Vec::new();
    if bad_watermark {
        let mut outcome = session
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .find_map(|(_, record)| match record {
                Record::ToolOutcome(outcome) if outcome.display_fact.is_some() => Some(outcome),
                _ => None,
            })
            .unwrap();
        outcome.activity_watermark_ms = None;
        outcome.display_fact.as_mut().unwrap().finished_at_ms = None;
        records.push(Record::ToolOutcome(outcome));
    } else {
        parts.put(PartKind::Tools, &serde_json::json!([])).unwrap();
        assert_eq!(parts.unstored().len(), 1);
    }
    records.push(Record::RunEnd(RunEnd {
        run_id: RUN.into(),
        reason: RunFinishReason::Cancelled,
        usage: None,
        ts_ms: Some(END_AT),
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    }));

    let (mut run, mut link) = ActorWriter::new(&session, None);
    let mut owner = RecordingWriter {
        session: &mut session,
        appends: Vec::new(),
        refuse_end: false,
        marks_spend_resumes: false,
    };
    let mut durable = Durable {
        writer: &mut owner,
        parts: &mut parts,
        store: Some(&RefuseSetup),
        media: None,
    };
    let mut builds = 0;
    let (result, ()) = tokio::join!(
        async {
            run.append_with(
                &mut |_, _, _| {
                    builds += 1;
                    records.clone()
                },
                false,
            )
            .await
        },
        async {
            let request = link.next().await.unwrap();
            link.serve(&mut durable, request).await;
        }
    );
    assert_eq!(builds, 1);
    if bad_watermark {
        assert!(
            matches!(result, Err(SessionError::Fold(message)) if message == "new display fact lacks a finish time")
        );
    } else {
        assert!(
            matches!(result, Err(SessionError::Backend(BackendError::Io(error))) if error.to_string() == "setup not stored")
        );
    }
    assert_eq!(owner.session.open_log(), before);
    assert_eq!(owner.session.next_seq(), first);
    assert_eq!(
        owner.appends.len(),
        1,
        "the session owner never saw the refused end"
    );
    let attempt = &owner.appends[0];
    assert_eq!(attempt.first, first);
    assert!(attempt.barrier);
    assert_eq!(attempt.records, records);
}

#[tokio::test]
async fn a_held_end_rejected_at_watermark_stamping_reaches_the_owner() {
    refused_batch(true).await;
}

#[tokio::test]
async fn a_held_end_rejected_by_setup_storage_reaches_the_owner() {
    refused_batch(false).await;
}
