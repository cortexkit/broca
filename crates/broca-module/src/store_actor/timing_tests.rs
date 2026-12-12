use std::sync::Arc;
use std::time::Duration;

use broca_core::compaction_v2::{protocol::view::View, state::State};
use broca_session_loop::parts::MemoryParts;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_test_support::LogCapture;
use tokio::sync::{mpsc, oneshot};

use super::tests::{bind, deployment, executor, status, triple};
use super::{
    send_preview::{HistoryPhases, PreviewPhases, SendPhases},
    Commands, LineageCmd, StoreActor,
};
use crate::registry::CutLockMode;
use crate::store_import::{ApplyViewCommand, StoreCommand, StoreOutcome};

async fn timing_actor(address: &str) -> StoreActor<MemoryBackend> {
    let session = broca_session_store::session::Session::create(
        MemoryBackend::default(),
        SessionAddr(address.into()),
        triple(),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    StoreActor::new(
        bind(),
        session,
        Arc::new(executor(Vec::new(), None)),
        Box::<MemoryParts>::default(),
    )
}

#[tokio::test(start_paused = true)]
async fn actor_hold_timing_logs_once_after_one_second_and_samples_queued_commands() {
    let address = "actor-hold-timing";
    let actor = timing_actor(address).await;
    let capture = LogCapture::new();
    let (commands, receiver) = mpsc::unbounded_channel();
    let served = tokio::spawn(capture.scope_future(actor.serve(receiver)));
    for millis in [1_000, 1_001] {
        let (reply, lock) = oneshot::channel();
        commands
            .send(LineageCmd::CutLock {
                reply,
                mode: CutLockMode::Inspect,
            })
            .unwrap();
        let lock = lock.await.unwrap();
        let (reply, queued) = oneshot::channel();
        commands.send(LineageCmd::Status { reply }).unwrap();
        tokio::time::advance(Duration::from_millis(millis)).await;
        assert!(capture
            .events()
            .iter()
            .all(|event| event.message() != "slow store actor hold"));
        drop(lock.release);
        queued.await.unwrap();
    }
    drop(commands);
    served.await.unwrap();
    let events = capture.events();
    let holds: Vec<_> = events
        .iter()
        .filter(|event| event.message() == "slow store actor hold")
        .collect();
    assert_eq!(holds.len(), 1, "{events:?}");
    let hold = holds[0];
    assert_eq!(hold.level, tracing::Level::WARN);
    assert_eq!(hold.fields["session_address"], address);
    assert_eq!(hold.fields["kind"], "CutLock");
    assert_eq!(hold.fields["hold_ms"], "1001");
    assert_eq!(hold.fields["queued_commands"], "1");
}

#[tokio::test(start_paused = true)]
async fn slow_send_timing_names_the_phases_but_does_not_count_preview_wait_as_a_hold() {
    let actor = timing_actor("send-timing").await;
    let (_commands, receiver) = mpsc::unbounded_channel();
    let commands = Commands::from(receiver);
    let started = tokio::time::Instant::now();
    tokio::time::advance(Duration::from_secs(2)).await;
    let capture = LogCapture::new();
    let mut phases = SendPhases {
        plan: Duration::from_millis(1700),
        preview: PreviewPhases {
            total: Duration::from_millis(1650),
            wait: Duration::from_millis(1600),
            readable_wait: Duration::from_millis(1600),
            history: HistoryPhases {
                snapshot: Duration::from_millis(50),
                replay: Duration::from_millis(200),
                render: Duration::from_millis(1300),
                ..Default::default()
            },
        },
        hooks: Duration::from_millis(100),
        recovery: Duration::from_millis(25),
        setup: Duration::from_millis(75),
        ..Default::default()
    };
    phases.details.requested_delivery = Some("steer");
    phases.details.delivery = Some("ordered");
    phases.details.branch = Some("ordered_idle_start");
    phases.details.note(
        super::timing::SendPhase::Retention,
        Duration::from_micros(500),
    );
    capture
        .scope_future(async {
            actor.report_event_hold(Some(("Send", started)), &commands, &phases);
        })
        .await;
    let events = capture.events();
    assert_eq!(events.len(), 1);
    let phase = &events[0];
    assert_eq!(phase.message(), "slow send preparation");
    for (field, value) in [
        ("elapsed_ms", "2000"),
        ("hold_ms", "400"),
        ("requested_delivery", "steer"),
        ("delivery", "ordered"),
        ("branch", "ordered_idle_start"),
        ("phase_us", "{\"retention\": 500}"),
        ("preview_wait_ms", "1600"),
        ("preview_readable_ms", "1600"),
        ("plan_ms", "1700"),
        ("preview_ms", "1650"),
        ("snapshot_ms", "50"),
        ("replay_ms", "200"),
        ("render_ms", "1300"),
        ("hook_ms", "100"),
        ("recovery_ms", "25"),
        ("run_setup_ms", "75"),
    ] {
        assert_eq!(phase.fields[field], value, "{field}");
    }
}

#[tokio::test(start_paused = true)]
async fn preview_without_a_readable_mailbox_still_holds_the_send_actor() {
    let actor = timing_actor("send-timing").await;
    let (_commands, receiver) = mpsc::unbounded_channel();
    let commands = Commands::from(receiver);
    let started = tokio::time::Instant::now();
    tokio::time::advance(Duration::from_secs(2)).await;
    let capture = LogCapture::new();
    capture
        .scope_future(async {
            actor.report_event_hold(
                Some(("Send", started)),
                &commands,
                &SendPhases {
                    preview: PreviewPhases {
                        total: Duration::from_secs(2),
                        wait: Duration::from_secs(2),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            );
        })
        .await;
    let events = capture.events();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].message(), "slow store actor hold");
    assert_eq!(events[0].fields["hold_ms"], "2000");
}

#[tokio::test(start_paused = true)]
async fn slow_riding_refresh_timing_reports_the_preview_and_its_phases() {
    let actor = timing_actor("refresh-timing").await;
    let (_commands, receiver) = mpsc::unbounded_channel();
    let commands = Commands::from(receiver);
    let started = tokio::time::Instant::now();
    tokio::time::advance(Duration::from_secs(2)).await;
    let capture = LogCapture::new();
    capture
        .scope_future(async {
            actor.report_event_hold(
                Some(("RunRequest::RidingRefresh", started)),
                &commands,
                &SendPhases {
                    preview: PreviewPhases {
                        total: Duration::from_millis(1600),
                        wait: Duration::from_millis(1500),
                        readable_wait: Duration::from_millis(1500),
                        history: HistoryPhases {
                            snapshot: Duration::from_millis(300),
                            replay: Duration::from_millis(800),
                            render: Duration::from_millis(400),
                            ..Default::default()
                        },
                    },
                    ..Default::default()
                },
            );
        })
        .await;
    let events = capture.events();
    assert_eq!(events.len(), 1);
    let phase = &events[0];
    assert_eq!(phase.level, tracing::Level::WARN);
    assert_eq!(phase.message(), "slow mid-run refresh preview");
    for (field, value) in [
        ("kind", "RunRequest::RidingRefresh"),
        ("elapsed_ms", "2000"),
        ("hold_ms", "500"),
        ("preview_wait_ms", "1500"),
        ("preview_ms", "1600"),
        ("snapshot_ms", "300"),
        ("replay_ms", "800"),
        ("render_ms", "400"),
    ] {
        assert_eq!(phase.fields[field], value, "{field}");
    }
}

#[tokio::test(start_paused = true)]
async fn apply_view_timing_logs_pending_time_without_calling_it_an_actor_hold() {
    let address = "apply-view-timing";
    let actor = timing_actor(address).await;
    let compaction = Arc::clone(&actor.compaction_session);
    compaction.restore(State::default()).await;
    let capture = LogCapture::new();
    let (commands, receiver) = mpsc::unbounded_channel();
    let served = tokio::spawn(capture.scope_future(actor.serve(receiver)));
    for millis in [1_000, 1_001] {
        let held = compaction.state.lock().await;
        let (reply, mut answer) = oneshot::channel();
        commands
            .send(LineageCmd::Store {
                command: StoreCommand::ApplyView(Box::new(ApplyViewCommand {
                    view: serde_json::value::to_raw_value(&View::seal(1, Vec::new())).unwrap(),
                    caller: Some("not-in-logs".into()),
                })),
                reply,
            })
            .unwrap();
        status(&commands).await;
        assert!(matches!(
            answer.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        tokio::time::advance(Duration::from_millis(millis)).await;
        assert!(capture
            .events()
            .iter()
            .all(|event| event.message() != "slow apply_view phases"));
        drop(held);
        status(&commands).await;
        // The empty session has no frozen run configuration, so the apply finishes with an error.
        assert!(matches!(answer.await.unwrap(), StoreOutcome::Refused(_)));
        status(&commands).await;
    }
    drop(commands);
    served.await.unwrap();
    let events = capture.events();
    assert!(events
        .iter()
        .all(|event| event.message() != "slow store actor hold"));
    let applies: Vec<_> = events
        .iter()
        .filter(|event| event.message() == "slow apply_view phases")
        .collect();
    assert_eq!(applies.len(), 1, "{events:?}");
    let apply = applies[0];
    assert_eq!(apply.level, tracing::Level::WARN);
    assert_eq!(apply.fields["session_address"], address);
    assert_eq!(apply.fields["operation"], "session.apply_view");
    assert_eq!(apply.fields["total_ms"], "1001");
    assert_eq!(apply.fields["pending_ms"], "1001");
    for phase in [
        "restore_live_ms",
        "parse_ms",
        "load_config_ms",
        "prepare_entries_ms",
        "accept_ms",
        "journal_write_ms",
    ] {
        assert_eq!(apply.fields[phase], "0", "{phase}");
    }
    assert!(apply
        .fields
        .values()
        .all(|value| !value.contains("not-in-logs")));
}
