use super::*;
use broca_records::floor::SPEND_RESUME_FEATURE;

mod agreement;
mod paths;

use broca_session_store::{
    backend::{MemoryBackend, SessionAddr, SessionBackend},
    head::SessionTriple,
    keys::{Cipher, DeploymentKey},
    session::Session,
    synthetic::{Runs, Shape},
};

const RUN: &str = "trial";
const OTHER: &str = "another-run";
const NOW: u64 = 1_800_000_000_000;

fn names_mark_feature(session: &Session<impl SessionBackend>) -> bool {
    session
        .head()
        .features
        .iter()
        .any(|name| name == SPEND_RESUME_FEATURE)
}

fn addr() -> SessionAddr {
    SessionAddr("5e55105e55105e55".into())
}

fn triple() -> SessionTriple {
    SessionTriple {
        project_root: "/synthetic".into(),
        harness: "spend-resume".into(),
        session: "trial".into(),
    }
}

fn key(cipher: Cipher) -> DeploymentKey {
    DeploymentKey::new(1, &[7; 32]).creating(cipher)
}

async fn empty(store: &MemoryBackend, cipher: Cipher) -> Session<&MemoryBackend> {
    Session::create(store, addr(), triple(), &key(cipher), false)
        .await
        .unwrap()
}

fn spending_pause() -> Pause {
    Pause {
        run_id: RUN.into(),
        reason: PauseReason::SpendLimit,
        ts_ms: Some(NOW),
        error: None,
        account_limit: None,
        spend_limit: Some(
            serde_json::from_value(serde_json::json!({
                "detail": {
                    "limit": {"scope": "project", "id": "synthetic", "period": "day",
                        "limit_nanos": 20, "spent_nanos": 19, "resets_at_ms": NOW + 100},
                    "card_id": "synthetic-card"
                },
                "request_id": "synthetic-continuation",
                "question": {"kind": "routing_continuation", "wall_attempt_seq": 12}
            }))
            .unwrap(),
        ),
        unsettled: None,
        routing_admission: None,
    }
}

fn resume(run_id: &str) -> Record {
    Record::Resumed(Resumed {
        run_id: run_id.into(),
        resumed_from_seq: 0,
        messages: 0,
        model_steps: 0,
        tool_results: 0,
        redone: vec![],
        indeterminate: vec![],
        terminal_batch: None,
    })
}

fn steer() -> Record {
    Record::Steer(broca_session_store::record::Steer {
        input: vec![Message::new(
            Role::User,
            vec![broca_protocol::content::ContentBlock::Text {
                text: "later".into(),
            }],
        )],
        written_at_ms: None,
        tags_v1: None,
        receipt: None,
        media: vec![],
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
    })
}

async fn started(store: &MemoryBackend, cipher: Cipher) -> (Session<&MemoryBackend>, Runs) {
    let mut session = empty(store, cipher).await;
    let mut runs = Runs::new(&Shape::production(4), 0);
    for batch in runs.start(RUN) {
        session.append(&batch, true).await.unwrap();
    }
    (session, runs)
}

async fn saved_spend_pause(session: &mut Session<&MemoryBackend>) {
    session
        .append(&[Record::Pause(spending_pause())], true)
        .await
        .unwrap();
    assert!(!session.operations.run_going);
    assert_eq!(
        session.operations.run.as_ref().unwrap().paused,
        Some(PauseReason::SpendLimit)
    );
}
